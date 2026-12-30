# ADR 0001: Ingestion API における DB 保存と Cloud Pub/Sub 発行のトランザクショナル整合性（Transactional Outbox パターン）

- **ステータス**: Accepted
- **決定日**: 2026-12-30
- **関連 Issue**: #1（設計）、#55（Ingestion API 実装）、#2（Conversion Worker 信頼性・べき等性・DLQ）、#3（署名付き URL・Quarantine バケット・Virus Scan Worker）、#32（Phase 1 Ingestion API 実装）、#43（動画変換・任意タイミング再変換・型追加）
- **対象コンポーネント**: `services/ingestion-api` (Spring Boot), Cloud SQL (PostgreSQL), Cloud Pub/Sub

---

## 1. 背景と課題 (Context & Problem Statement)

`AGENTS.md` のアーキテクチャ不変ルールにより、Cloud SQL (PostgreSQL) への Write 責務は **Ingestion API (Spring Boot)** のみに集約され、Conversion Worker (Rust) や Virus Scan Worker 等の非同期ワーカーは DB へ直接書き込まず、結果イベントを Cloud Pub/Sub 経由で Ingestion API へ返却する構成を採用している。

現行の `services/ingestion-api`（`ObjectIngestionService#uploadImage`）では、以下の処理を直列に実行している。

1. Cloud Storage (GCS) の Verified バケットへ元画像をアップロードする
2. `TransactionTemplate` で Cloud SQL (PostgreSQL) に `objects` および `object_types`（`original=ready`, `thumbnail_png=pending`）を INSERT してコミットする
3. **DB トランザクション外で** `pubSubClient.publishJson(...)` を呼び出し、Cloud Pub/Sub（`cosm-conversion-jobs`）へ変換ジョブを発行する
4. 例外発生時は `catch` 節でベストエフォートに `objectRepository.markTypeFailed(...)` を呼び出し、`ConversionJobPublishException` を送出する

この実装は Cloud SQL (PostgreSQL) と Cloud Pub/Sub という独立した 2 つの外部システムへ別々に書き込むため、以下の **Dual Write 問題** が残存している。

1. **孤児 `pending` レコードの永久滞留**
   - DB コミット直後〜Cloud Pub/Sub Publish 完了前にプロセス異常終了（GKE Pod 再起動・OOM 等）が発生した場合、または Publish 失敗かつ補償 DB 更新（`markTypeFailed`）も DB 一時断等で失敗した場合、Cloud Pub/Sub にジョブが存在しないまま `object_types.status = 'pending'` が残留する。
2. **HTTP 読取タイムアウト時の状態競合**
   - Cloud Pub/Sub 側で Publish が受理された直後にネットワーク読み取りタイムアウト（現行 `GcpRestPubSubClient` の読取タイムアウトは 15 秒）が発生すると、Conversion Worker が変換を実行する一方で、`catch` 節の補償処理 `markTypeFailed` が `failed` へ遷移させようとする競合リスクがある。
3. **一時障害時の同期エラーと自動再送の欠如**
   - Cloud Pub/Sub の一時的な瞬断でもアップロード API 全体が 5xx エラーとなり、すでに Cloud Storage (GCS) と Cloud SQL (PostgreSQL) に保存された元画像に対してジョブの自動再送が行われない。

さらに Phase 2（`phase:2-media`）では以下の機能拡張が予定されており、すべての「DB 保存・更新 ＋ Cloud Pub/Sub 発行」境界を共通かつ確実に保護する仕組みが不可欠である。

- **#3（署名付き URL・隔離バケット・非同期ウイルスチェック）**: Virus Scan 完了（`Clean`）イベント受信後の DB 状態更新と変換ジョブ発行
- **#43（動画変換・任意タイミング再変換・型追加）**: 既存 `Object` に対する再変換・新規 `Type` 追加 API（**Cloud Storage (GCS) への新規ファイルアップロードを伴わない** DB 更新と Cloud Pub/Sub 発行）

---

## 2. 検討した候補方式と比較評価 (Considered Options)

| 観点 | 方式 A: Transactional Outbox（Spring Boot 内蔵ポーリングリレー型） | 方式 B: Transactional Outbox（CDC / Debezium ログテーリング型） | 方式 C: Cloud Storage (GCS) イベントトリガー単体 | 方式 D: `object_types (status='pending')` 定期スキャン補償単体 |
| :--- | :--- | :--- | :--- | :--- |
| **DB と発行の原子性** | ◎ 同一 Cloud SQL (PostgreSQL) トランザクションで保証 | ◎ 同一 Cloud SQL (PostgreSQL) トランザクションで保証 | × DB 上の `job_id`・変換パラメータと原子的に連携不可 | △ 未発行ジョブの判定根拠がなく推測依存 |
| **#43 再変換・型追加への対応** | ◎ 新規ファイル PUT なしでも利用可能 | ◎ 新規ファイル PUT なしでも利用可能 | × 新規オブジェクト作成が発生しないため起動不可 | △ 長時間待機中・変換中ジョブと誤認しやすい |
| **#3 スキャン後連携への対応** | ◎ スキャン結果反映と同一 Tx で Outbox 記録 | ◎ スキャン結果反映と同一 Tx で Outbox 記録 | △ Quarantine→スキャン起動には最適だが変換発行の汎用解には不十分 | △ 状態判別が困難 |
| **追加インフラ / 運用コスト** | ◎ 不要（既存 Spring Boot + Cloud SQL (PostgreSQL) のみ） | × Debezium / Kafka Connect 等の運用基盤が必要 | ○ Cloud Pub/Sub 通知設定が必要 | ◎ 不要 |
| **GKE マルチレプリカ耐性** | ◎ `FOR UPDATE SKIP LOCKED` + リース期限で安全に並列動作 | ○ コネクタ側での単一リーダー/冗長構成管理が必要 | ◎ Cloud Storage (GCS) 側でイベント生成 | × 重複再投入が大量発生するリスク |
| **配信レイテンシ** | ○ 数百 ms〜数秒（ポーリング間隔・即時 Wakeup ヒントで調整可） | ◎ ミリ秒〜サブ秒 | ○ サブ秒〜数秒 | × タイムアウト閾値待ち（分単位） |
| **採否** | **採用** | 不採用 | 不採用（変換発行の汎用対策として） | 不採用 |

### 各方式の評価詳細

- **方式 A（採用）: Transactional Outbox パターン（Spring Boot 内蔵ポーリングリレー型）**
  - `objects` / `object_types` の保存・更新と同一の Cloud SQL (PostgreSQL) トランザクションで `outbox_events` テーブルへイベントを記録し、Spring Boot 内蔵の `@Scheduled` ポーリングリレーが非同期に Cloud Pub/Sub へ Publish する。
  - 追加ミドルウェアを導入せずにローカル開発環境（Docker Compose）と本番環境（GKE）で同一ロジックを動作させられ、`README.md` の基本方針（「ポータビリティと開発効率」）および `AGENTS.md` のアーキテクチャ方針に合致する。
- **方式 B（不採用）: Transactional Outbox パターン（CDC / Debezium ログテーリング型）**
  - Cloud SQL (PostgreSQL) の WAL を Debezium 等で購読する方式は低レイテンシだが、CDC 基盤・レプリケーションスロット監視・スキーマ変更追従の運用負荷が過大であり、現時点のメディア変換（非同期数秒〜数分スケール）要件に対して過剰設計である。
- **方式 C（不採用）: Cloud Storage (GCS) イベントトリガー単体**
  - オブジェクト作成イベント（Cloud Storage (GCS) の Cloud Pub/Sub 通知等）は、#3 の「Quarantine バケットへの直接 PUT → Virus Scan Worker 起動」には適している。しかし、Cloud Storage (GCS) への新規 PUT を伴わない #43（任意タイミングでの再変換・型追加）を起動できず、DB 上の `job_id` や変換パラメータと原子的に同期することもできないため、変換ジョブ発行の汎用 Dual Write 対策としては不採用とする。
- **方式 D（不採用）: `object_types (status='pending')` 定期スキャン補償単体**
  - Outbox テーブルを持たずに長時間 `pending` の行を再 Publish する場合、「まだ Publish されていない `pending`」と「Publish 済みで Cloud Pub/Sub キュー待機中、あるいは動画変換で長時間処理中の `pending`」を区別できない。結果として高負荷時や長時間変換時に不要な重複ジョブを大量投入してしまうため不採用とする。

---

## 3. 採用設計の詳細 (Decision Outcome & Detailed Design)

**Transactional Outbox パターン（Cloud SQL (PostgreSQL) 同一トランザクションでの Outbox 保存 ＋ Spring Boot 内蔵ポーリングリレー）** を採用する。

### 3.1 Outbox テーブルスキーマ案 (`outbox_events`)

Flyway マイグレーション（#55 にて追加）で以下のテーブルとインデックスを作成する。

```sql
CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    job_id UUID REFERENCES object_types(job_id) ON UPDATE SET NULL ON DELETE SET NULL,
    payload JSONB NOT NULL,
    attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
    status VARCHAR(32) NOT NULL CHECK (status IN ('pending', 'processing', 'published', 'failed')),
    attempt_count INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INT NOT NULL DEFAULT 10 CHECK (max_attempts >= 1),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 1. 未送信イベントの定期ポーリング用（スケジュール順取得）
CREATE INDEX IF NOT EXISTS idx_outbox_events_pending_schedule
    ON outbox_events (next_attempt_at ASC, created_at ASC)
    WHERE status = 'pending';

-- 2. Pod クラッシュ等でリース期限切れになった処理中イベントの回収用
CREATE INDEX IF NOT EXISTS idx_outbox_events_processing_lease
    ON outbox_events (locked_until ASC)
    WHERE status = 'processing';

-- 3. 送信済みレコードの保持期間超過クリーンアップ用
CREATE INDEX IF NOT EXISTS idx_outbox_events_published_cleanup
    ON outbox_events (published_at ASC)
    WHERE status = 'published';

-- 4. object_types 削除・job_id 更新時の外部キー参照整合チェック（Seq Scan 防止）および旧ジョブ整理用
CREATE INDEX IF NOT EXISTS idx_outbox_events_job_id
    ON outbox_events (job_id);
```

#### 設計上のポイント

- **`job_id` 外部キーの `ON UPDATE SET NULL ON DELETE SET NULL` と外部キーインデックス**:
  - `objects` の物理削除（カスケード削除）や #43 での再変換時の `object_types.job_id` 更新を Outbox レコードが阻害しないようにする。
  - 再変換時に `ON UPDATE CASCADE` を使うと、旧ジョブ（`old_job_id`）の Outbox 行まで `new_job_id` に書き換わってしまい、旧行がリトライ上限超過した際に新ジョブの `object_types` を誤って `failed` に遷移させる競合や、`payload` 内の `jobId` との履歴不整合を招く。`ON UPDATE SET NULL` により旧 Outbox 行を現行 `object_types` から安全に切り離す（元の `jobId` は `payload` / `attributes` 内に不変証跡として残る）。
  - Cloud SQL (PostgreSQL) は参照元外部キー列に自動インデックスを作成しないため、`ON UPDATE SET NULL` / `ON DELETE SET NULL` 発火時のテーブルフルスキャン（`Seq Scan`）を防ぐ `idx_outbox_events_job_id` を付与する。
  - 現行ジョブの最大試行回数超過時には `object_types.status = 'failed'` へ連動更新する紐付けキーとして機能し、将来 `object_types` に紐付かない汎用ドメインイベントを発行するケースでも `job_id IS NULL` を許容できる。
- **部分インデックス（Partial Index）の活用**:
  - 大半の履歴データである `published` 行をポーリング用インデックスから除外し、高頻度のポーリングクエリを常に軽量に保つ。

### 3.2 状態遷移 (`outbox_events.status`)

```mermaid
stateDiagram-v2
    [*] --> pending : 業務トランザクションでINSERT
    pending --> processing : Tx-Claimでロック取得
    processing --> published : Publish成功
    processing --> pending : 一時失敗でバックオフ再待機
    processing --> processing : リース期限切れ再取得
    processing --> failed : 最大試行回数に到達
    published --> [*] : 保持期間経過後にバッチ削除
    failed --> [*] : 調査のため保持
```

### 3.3 2 フェーズ短時間トランザクション＋リース排他制御リレー

外部 HTTP I/O（Cloud Pub/Sub REST API `:publish`）の実行中に DB 行ロックや HikariCP コネクションを保持すると、Cloud Pub/Sub 遅延時にコネクションプールが枯渇し、Ingestion API 全体の可用性が損なわれる。そのため、**Tx-Claim（短時間） → 外部 Publish（Tx 外） → Tx-Finalize（短時間）** の 2 フェーズ構成とする。

```mermaid
sequenceDiagram
    participant Client as Web UI
    participant API as Ingestion API Request Thread
    participant DB as Cloud SQL PostgreSQL
    participant Relay as Outbox Relay Poller
    participant PS as Cloud Pub/Sub
    participant Worker as Conversion Worker

    Client->>API: POST upload or re-convert
    API->>DB: Tx-Enqueue INSERT objects / object_types / outbox_events
    DB-->>API: COMMIT
    API-->>Client: 202 / 201 受付完了

    loop 定期ポーリング
        Relay->>DB: Tx-Claim SELECT FOR UPDATE SKIP LOCKED and UPDATE processing
        DB-->>Relay: COMMIT Claimed Batch
        Note over Relay,PS: DBトランザクション外でHTTP実行
        Relay->>PS: Publish raw JSON payload and attributes
        alt Publish 成功
            PS-->>Relay: 200 OK
            Relay->>DB: Tx-Finalize UPDATE outbox_events status=published
            DB-->>Relay: COMMIT
        else Publish 失敗またはタイムアウト
            PS-->>Relay: Error / Timeout
            alt 試行回数上限未満
                Relay->>DB: Tx-Finalize UPDATE status=pending and next_attempt_at
            else 最大試行回数に到達
                Relay->>DB: Tx-Finalize UPDATE outbox_events=failed and object_types=failed
            end
            DB-->>Relay: COMMIT
        end
    end

    PS-->>Worker: Pull ジョブ
```

#### 各フェーズの処理仕様

1. **Tx-Enqueue（業務トランザクション）**
   - `objects` / `object_types` の INSERT または更新と同一トランザクション内で、`outbox_events` へ `status = 'pending'`, `attempt_count = 0`, `next_attempt_at = NOW()` を INSERT する。
   - リクエストスレッド内での直接 `pubSubClient.publishJson(...)` 呼び出しは廃止する。
2. **Tx-Claim（短時間バッチ取得トランザクション）**
   - GKE の複数レプリカ（複数 Pod）が同時ポーリングしても同一行を取り合わないよう、`FOR UPDATE SKIP LOCKED` を使用する。

```sql
WITH candidates AS (
    SELECT id
    FROM outbox_events
    WHERE (status = 'pending' AND next_attempt_at <= :now)
       OR (status = 'processing' AND locked_until <= :now)
    ORDER BY next_attempt_at ASC, created_at ASC
    LIMIT :batchSize
    FOR UPDATE SKIP LOCKED
)
UPDATE outbox_events AS e
SET status = 'processing',
    locked_until = :leaseUntil,
    attempt_count = e.attempt_count + 1,
    updated_at = :now
FROM candidates
WHERE e.id = candidates.id
RETURNING e.id, e.event_type, e.topic, e.job_id, e.payload::text AS payload,
          e.attributes::text AS attributes, e.attempt_count, e.max_attempts;
```

   - **`attempt_count` の一貫管理とフェンシングトークンとしての役割**:
     - `Tx-Claim` 時点で `attempt_count = attempt_count + 1` をインクリメントすることで、Pod が HTTP Publish 前後や `Tx-Finalize` 前にクラッシュしてリース期限切れ（`locked_until <= :now`）から再回収された場合も確実に試行回数が消費され、無限ループを防止できる。また、単調増加する `attempt_count` は後続 `Tx-Finalize` で旧リース保持 Pod からの遅延書き込みを弾く**フェンシングトークン**として機能する。
     - **終端回収の安全性**: もし最終試行（`attempt_count = max_attempts`）中に Pod クラッシュ等でリース期限切れとなり再回収された場合、`Tx-Claim` 後の値は `attempt_count = max_attempts + 1`（`> max_attempts`）となる。追加の無制限リトライに陥らないよう、`Tx-Claim` 直後に `attempt_count > max_attempts` を検知した行は外部 Publish を行わず、そのまま `Tx-Finalize` の終端 `failed` 遷移（`last_error` 未設定時はリース期限切れメッセージを補完）へ倒す（実際の外部 Publish 試行は `attempt_count <= max_attempts` の最大 `max_attempts` 回までに制限される）。
3. **外部 I/O（DB トランザクション外）**
   - 取得した各イベント（`attempt_count <= max_attempts`）について Cloud Pub/Sub REST API（`:publish`）を呼び出す。
4. **Tx-Finalize（短時間結果反映トランザクション）**
   - **フェンシング条件（全分岐共通）**:
     - すべての `outbox_events` 更新には `WHERE id = :id AND status = 'processing' AND attempt_count = :claimedAttemptCount` を付与する。GC 停止やネットワーク遅延でリース期限を超過し、別 Pod がすでに再 Claim（`attempt_count` 加算）していた場合は更新件数が `0` となるため、後続の `markTypeFailed` 等を一切実行せず警告ログのみ出力して終了する。
   - **成功時**:
     - `status = 'published'`, `published_at = :now`, `locked_until = NULL`, `last_error = NULL`, `updated_at = :now` に更新する。
   - **失敗時（`attempt_count < max_attempts`）**:
     - 指数バックオフで次回試行時刻を算出する（シフト演算のオーバーフロー防止のため指数に上限を設ける）。
     - `delayMs = min(maxBackoffMs, initialBackoffMs * 2^(min(attemptCount - 1, 30)))`
     - `status = 'pending'`, `locked_until = NULL`, `next_attempt_at = :now + delayMs`, `last_error = :errorMessage`, `updated_at = :now` に更新する。
   - **最大試行回数到達時（`attempt_count >= max_attempts`）**:
     - **同一トランザクション内**で以下を実行し、`object_types.status = 'pending'` の永久滞留を防ぐ。
       1. 上記フェンシング条件付きで `outbox_events` を `status = 'failed'`, `locked_until = NULL`, `last_error = :errorMessage`, `updated_at = :now` に更新する。
       2. 手順 1 の更新件数が `1` かつ `job_id IS NOT NULL` の場合、`CosmObjectRepository#markTypeFailed(jobId, ...)`（`WHERE job_id = :jobId AND status NOT IN ('ready', 'failed')` ガード付き）を呼び出し、対象 `object_types.status` を `failed` に遷移させる。
       3. すでに Conversion Worker からの結果反映で `ready` / `failed` の終端状態に到達している場合や、#43 の再変換で `object_types.job_id` が新ジョブへ更新済みの場合は、`WHERE job_id = :jobId AND status NOT IN ('ready', 'failed')` 条件により状態を上書きしない。

### 3.4 設定プロパティ設計案 (`application.yaml` / `CosmProperties`)

```yaml
cosm:
  pubsub:
    outbox-poller:
      enabled: ${COSM_PUBSUB_OUTBOX_POLLER_ENABLED:true}
      fixed-delay-ms: ${COSM_PUBSUB_OUTBOX_POLLER_DELAY_MS:500}
      batch-size: ${COSM_PUBSUB_OUTBOX_POLLER_BATCH_SIZE:20}
      lease-duration-ms: ${COSM_PUBSUB_OUTBOX_LEASE_DURATION_MS:60000}
      max-attempts: ${COSM_PUBSUB_OUTBOX_MAX_ATTEMPTS:10}
      initial-backoff-ms: ${COSM_PUBSUB_OUTBOX_INITIAL_BACKOFF_MS:1000}
      max-backoff-ms: ${COSM_PUBSUB_OUTBOX_MAX_BACKOFF_MS:60000}
    outbox-cleanup:
      enabled: ${COSM_PUBSUB_OUTBOX_CLEANUP_ENABLED:true}
      fixed-delay-ms: ${COSM_PUBSUB_OUTBOX_CLEANUP_DELAY_MS:3600000}
      retention-hours: ${COSM_PUBSUB_OUTBOX_RETENTION_HOURS:168}
      batch-size: ${COSM_PUBSUB_OUTBOX_CLEANUP_BATCH_SIZE:1000}
```

- **低遅延最適化（任意）**:
  - 通常の画像アップロード等でポーリング間隔（デフォルト 500ms）の待ち時間をさらに短縮したい場合は、Spring の `TransactionSynchronization#afterCommit` から非同期スレッドでポーラーを即時 Wakeup するヒントを併用してよい。ただし信頼性の正本は常に `@Scheduled` ポーリングとする。

### 3.5 送信済みレコードの保持・クリーンアップ方針

- `status = 'published'` かつ `published_at < :cutoff`（`NOW() - retentionHours`、デフォルト 168 時間 = 7 日）のレコードを、テーブル肥大化防止のため定期バッチ削除する。Cloud SQL (PostgreSQL) では `DELETE ... LIMIT` 構文を直接記述できないため、`idx_outbox_events_published_cleanup` と `FOR UPDATE SKIP LOCKED`（複数 Pod 同時実行時のロック競合回避）を用いた以下の CTE バッチ削除クエリ（デフォルト 1000 件単位）を使用する。

```sql
WITH expired AS (
    SELECT id
    FROM outbox_events
    WHERE status = 'published'
      AND published_at < :cutoff
    ORDER BY published_at ASC
    LIMIT :batchSize
    FOR UPDATE SKIP LOCKED
)
DELETE FROM outbox_events AS e
USING expired
WHERE e.id = expired.id;
```

- `status = 'failed'` のレコードは障害原因調査・手動リカバリ判断の証跡とするため、自動削除の対象外とする。

---

## 4. 現行 `services/ingestion-api` 実装との連携上の注意点 (Implementation Pitfalls)

#55 での実装時に特に注意すべき落とし穴を以下にまとめる。

### 4.1 HTTP タイムアウトとリース期限の不変条件

現行 `GcpRestPubSubClient` は以下のタイムアウト設定を持つ。

- `connectTimeout`: **5 秒**
- `readTimeout`: **15 秒**
- 1 リクエストあたりの最大所要時間: **約 20 秒**

リース期限（`lease-duration-ms`、デフォルト 60 秒）が HTTP タイムアウト以下だと、応答待ち中の正常なリレー処理を別 Pod がリース期限切れと誤認して二重 Claim してしまう。そのため、起動時の設定バリデーションで以下を強制する。

- **必須条件**: `leaseDurationMs > connectTimeoutMs + readTimeoutMs`（目安として **3 倍以上**）
- バッチ内の全イベントを直列 HTTP Publish する場合、`batchSize` が大きいと後続イベントが処理される前にリース期限切れとなる可能性がある。そのため、1 件あたりの最大タイムアウトと `batchSize` を踏まえて、**並列度制御・バッチサイズ制限・またはリース期限の十分な余裕確保**を行うこと（デフォルト `batchSize=20` でも接続断や遅延時は直列処理で `20 × 20s = 400s` に達しうるため、バッチごとの時間予算チェックまたは個別 Claim / 制限付き並列実行の採用を #55 の実装設計で確定させる）。

### 4.2 JSONB 文字列の二重シリアライズ回避

現行の `PubSubClient#publishJson(String topic, Object payload)` は内部で `objectMapper.writeValueAsBytes(payload)` を実行する。Cloud SQL (PostgreSQL) の `JSONB` カラムから文字列として取得した JSON をそのまま `publishJson` に渡すと、**JSON 文字列リテラルとして二重にエスケープ・シリアライズ**されてしまい、Rust 製 Conversion Worker の `serde_json::from_str::<ConversionJobMessage>` でデシリアライズ失敗（Poison Message として破棄）となる。

そのため、`PubSubClient` / `GcpRestPubSubClient` には、シリアライズ済み JSON 文字列と任意の `attributes`（例: `outboxEventId`, `eventType`, `jobId`）をそのまま UTF-8 バイト列 → Base64 エンコードして送信する `publishRawJson(String topic, String rawJsonPayload, Map<String, String> attributes)` 相当のメソッドを追加する。

### 4.3 Cloud Storage (GCS) アップロードと DB トランザクションの境界

Phase 1 の直接アップロード経路では、`ObjectIngestionService#uploadImage` が Cloud Storage (GCS) の Verified バケットへ元画像を PUT した後に DB トランザクションを実行している。

- **DB コミットが成功した場合**: 変換ジョブの Cloud Pub/Sub 発行責任は Outbox が負う。
- **DB トランザクション自体が失敗した場合**: Cloud Storage (GCS) 上に未参照オブジェクトが残る可能性があるため、ベストエフォートの補償削除（またはバケットのライフサイクルポリシー）を考慮する。なお、#3 で署名付き URL ＋ Quarantine バケット分離へ移行した後は、スキャン完了イベント後の変換ジョブ発行に本 Outbox が適用される。

---

## 5. At-least-once 配信保証と関連 Issue との責務境界

Outbox リレーは、以下の理由から **At-least-once（少なくとも 1 回配信）** の配送特性を持つ。

- HTTP Publish が Cloud Pub/Sub 側で受理された直後〜`Tx-Finalize` コミット前に Pod がクラッシュした場合、リース期限切れ後に同一イベントが再 Publish される。
- Cloud Pub/Sub 自体が仕様として At-least-once 配信である。

これに基づく各関連 Issue との責務境界を以下に定義する。

| Issue | コンポーネント | 本 ADR との責務境界 |
| :--- | :--- | :--- |
| **#55** | Ingestion API (Spring Boot) | 本 ADR で定義した `outbox_events` テーブル・2 フェーズリレー・`publishRawJson`・クリーンアップ処理・Testcontainers 統合テストの実装を担う。 |
| **#2** | Conversion Worker (Rust) | 重複配信を前提とした信頼性設計を担う。現行 Worker も不変 ID パス（`/{space_id}/{object_id}/{type_name}/{job_id}/<filename>`）への上書き出力であり、`ConversionResultService` も終端状態ガード（`NOT IN ('ready', 'failed')`）を持つため短時間画像変換では結果整合が保たれる。長時間動画変換時の Ack Deadline 延長（Lease 管理）、`job_id` による事前重複排除、Worker 側リトライ上限と DLQ（Dead Letter Topic）は #2 のスコープとする。 |
| **#3** | Virus Scan Worker / Ingestion API | Quarantine バケットへの直接 PUT → Virus Scan Worker 起動は Cloud Storage (GCS) のイベント通知が担う。Ingestion API がスキャン結果（`Clean`）イベントを Cloud Pub/Sub から受信した際は、**「DB 状態更新 ＋ `outbox_events` INSERT」を単一トランザクションでコミットした後にのみ**スキャン結果メッセージを Ack する。 |
| **#43** | Ingestion API / Conversion Worker / Web UI | Cloud Storage (GCS) への新規アップロードを伴わない任意タイミング再変換・型追加 API では、**「旧 `job_id` に紐付く未送信（`status = 'pending'`）の `outbox_events` が残っていれば削除したうえで、`object_types`（新 `job_id`, `status = 'pending'`）更新/追加 ＋ 新 `outbox_events` INSERT」を単一トランザクションで実行**するだけで、共通の Outbox リレーをそのまま安全に再利用できる（`object_types.job_id` 更新に伴い、旧 Outbox 履歴行の `job_id` は `ON UPDATE SET NULL` で自動的に切り離される）。 |

---

## 6. 後続アクション (Follow-up Actions)

- **#55**: `[Task]: Ingestion API への Transactional Outbox パターン実装（DB保存とPub/Sub発行の整合性担保）`
  - 本 ADR を設計の正本として、`services/ingestion-api` への実装・単体/統合テスト・4 サービス E2E 回帰検証を行う。
