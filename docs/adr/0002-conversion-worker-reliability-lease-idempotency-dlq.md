# ADR 0002: Conversion Worker における長時間変換の信頼性設計（Ack 期限延長・べき等性・DLQ）

- **ステータス**: Accepted
- **決定日**: 2026-12-30
- **関連 Issue**: #2（設計）、#59（Ingestion API・ローカル基盤実装）、#60（Conversion Worker 実装）、#1 / #55（Transactional Outbox 設計・実装）、#3（署名付き URL・Quarantine バケット・Virus Scan Worker）、#32 / #33（Phase 1 実装）、#43（動画変換・任意タイミング再変換・型追加）、#57（Blue/Green 再変換データモデル設計）
- **対象コンポーネント**: `services/conversion-worker` (Rust), `services/ingestion-api` (Spring Boot), `infra/local`, Cloud Pub/Sub, Cloud Storage (GCS), Cloud SQL (PostgreSQL)

---

## 1. 背景と課題 (Context & Problem Statement)

`AGENTS.md` のアーキテクチャ不変ルールにより、Cloud SQL (PostgreSQL) への Write 責務は **Ingestion API (Spring Boot)** のみに集約され、**Conversion Worker (Rust)** は DB へ直接アクセスせず、Cloud Pub/Sub の Pull 型サブスクリプションからジョブを取得し、結果イベントを Cloud Pub/Sub 経由で Ingestion API へ返却する。また、[ADR 0001](./0001-transactional-outbox-for-pubsub.md) の採用により、変換ジョブの配信特性は **At-least-once（少なくとも 1 回配信）** を前提としている。

現行のローカル基盤・Conversion Worker・Ingestion API を点検すると、以下の 4 つの信頼性課題が残存している。

1. **長時間変換時の Ack Deadline 切れと多重変換**
   - `infra/local/scripts/init-emulators.sh` はサブスクリプション `cosm-conversion-jobs-worker` をデフォルト設定（`ackDeadlineSeconds = 10` 秒、`deadLetterPolicy` / `retryPolicy` 未設定）で作成している。
   - `services/conversion-worker/src/pubsub.rs` の `GcpHttpPubSubClient` は `pull` / `publish_json` / `acknowledge` のみを提供し、`modifyAckDeadline`（Lease 延長・明示的 Nack）や `deliveryAttempt` の取得に未対応である。
   - Phase 2 の動画変換（#43 FFmpeg / HLS）のように 10 秒を超える処理では、変換完了前に Cloud Pub/Sub が別レプリカへ同一ジョブを再配信し、高負荷な重複変換や複数ファイル出力の競合が生じる。
2. **重複配信時の事前スキップ欠如と `processing` 状態遷移の未実装**
   - 現行の `ConversionWorker`（`src/worker.rs`）はプロセス内の実行中 `job_id` 排他や Cloud Storage (GCS) 上の出力オブジェクト存在確認を行わないため、アップロード完了直後〜Ack 前のクラッシュで再配信された場合にも全変換処理を再実行してしまう。
   - Cloud SQL (PostgreSQL) スキーマ（`V1__init_cosm_schema.sql`）の `object_types.status` には `'processing'` が定義されているが、Worker からの開始通知と Ingestion API 側の状態遷移が未実装である。
3. **無限リトライと `pending` 永久滞留リスク**
   - 一時障害（Cloud Storage (GCS) 5xx / タイムアウト、結果 Publish 失敗、タスク panic）や Worker Pod の OOM クラッシュが繰り返された場合、`deadLetterPolicy` が存在しないためメッセージ保持期間にわたり無限に再配信される。
   - とくに Worker が OOM キルで自ら `failed` イベントを Publish できない場合、`object_types.status` は永久に終端状態（`ready` / `failed`）へ到達しない。
4. **Poison メッセージの無言破棄と Ingestion API の Base64 デコード脆弱性**
   - 現行 `ConversionWorker` は Base64 / UTF-8 デコード不能・JSON パース不能・必須 ID 欠落のメッセージを DLQ に保全せず即座に Ack 破棄している。
   - 現行 `services/ingestion-api` の `GcpRestPubSubClient#pull` は 1 件でも不正な Base64 データが混入すると `Base64.getDecoder().decode(...)` が例外を投げ、バッチ全体の Pull が失敗する構造になっている。

---

## 2. 検討した候補方式と比較評価 (Considered Options)

### 2.1 Ack Deadline 延長（Lease 管理）方式

| 観点 | 方式 A: 定期 `modifyAckDeadline` ハートビート ＋ 最大リース上限（採用） | 方式 B: 固定長 `ackDeadlineSeconds = 600` 単体 | 方式 C: gRPC `StreamingPull` への全面移行 |
| :--- | :--- | :--- | :--- |
| **10 分超の動画変換への対応** | ◎ ハートビート延長により対応可能 | × 上限 600 秒で再配信発生 | ◎ クライアントライブラリが自動延長 |
| **クラッシュ時の再配信迅速性** | ◎ 短いリース（例: 60 秒）切れで迅速回収 | × クラッシュ時も最大 10 分間停滞 | ○ ストリーム切断時に回収 |
| **ハング・暴走の抑止** | ◎ 最大リース上限（タイムアウト強制中断）で防止 | △ タイムアウトを別途組む必要あり | △ ライブラリ任せで上限設計が必要 |
| **既存 REST 構成・ローカル互換性** | ◎ 現行 `GcpHttpPubSubClient` とエミュレータで完結 | ◎ 設定値変更のみ | × gRPC / Protobuf / TLS 依存が増大 |
| **採否** | **採用** | 不採用 | 不採用（Phase 3 以降で再評価） |

### 2.2 DB 非アクセス制約下での Worker べき等性方式

| 観点 | 方式 A: プロセス内 `job_id` 排他 ＋ Cloud Storage (GCS) 出力メタデータ事前確認 ＋ Ingestion API 単調状態ガード（採用） | 方式 B: 外部 Redis / Memorystore 分散ロック | 方式 C: Worker から Cloud SQL (PostgreSQL) を直接参照 |
| :--- | :--- | :--- | :--- |
| **`AGENTS.md` 不変ルール適合** | ◎ Worker は DB 直接アクセスなし | ○ DB には触れないが新規ミドルウェア増 | × DB アクセス責務分離ルールに違反 |
| **追加インフラ / 運用コスト** | ◎ 不要（既存 Cloud Storage (GCS) のみ） | × Redis の構築・監視・障害設計が必要 | ◎ 不要（ただし規約違反） |
| **Upload 後〜Ack 前クラッシュ時の再変換回避** | ◎ 出力先オブジェクトメタデータ確認でスキップ | △ ロック TTL 切れ後は再変換される | ○ DB 確認でスキップ可能 |
| **採否** | **採用** | 不採用 | 不採用 |

### 2.3 リトライ上限超過・終端 `failed` 収束方式

| 観点 | 方式 A: Cloud Pub/Sub `deadLetterPolicy` ＋ Ingestion API DLQ 購読自動 `failed` 反映（採用） | 方式 B: DLQ 保全・監視のみ（手動リカバリ） | 方式 C: DB 経過時間タイムアウトによる一括 `failed` バッチ |
| :--- | :--- | :--- | :--- |
| **OOM 繰り返し時の自動収束** | ◎ `maxDeliveryAttempts` 到達で自動 `failed` 遷移 | × 運用者が介入するまで `pending`/`processing` 滞留 | △ 正常な長時間動画変換を誤って `failed` にする恐れ |
| **Poison メッセージの証跡保全** | ◎ DLQ 受信時に構造化ログ記録・調査可能 | ◎ DLQ サブスクリプションに滞留 | × 原因メッセージと紐付かない |
| **Cloud Pub/Sub ネイティブ統合** | ◎ `deadLetterPolicy` と `retryPolicy` を標準活用 | ◎ 標準活用 | × 独自ポーリング設計が必要 |
| **採否** | **採用** | 不採用 | 不採用 |

---

## 3. 採用設計の詳細 (Decision Outcome & Detailed Design)

### 3.1 Cloud Pub/Sub トポロジ・サブスクリプション設定と本番 IAM 要件

| 種別 | リソース名（デフォルト） | 用途 | 主な設定 / 購読者 |
| :--- | :--- | :--- | :--- |
| Topic | `cosm-conversion-jobs` | 変換ジョブ投入 | Publisher: Ingestion API（Outbox リレー） |
| Subscription | `cosm-conversion-jobs-worker` | 変換ジョブ取得 | Subscriber: Conversion Worker（`ackDeadlineSeconds=60`, `deadLetterPolicy`, `retryPolicy`） |
| Topic | `cosm-conversion-jobs-dlq` | 変換ジョブ Dead Letter Topic | Publisher: Cloud Pub/Sub Service Agent |
| Subscription | `cosm-conversion-jobs-dlq-ingestion` | DLQ 退避ジョブの自動 `failed` 反映 | Subscriber: Ingestion API（`ConversionJobDlqPoller`） |
| Topic | `cosm-conversion-results` | 変換進捗・結果イベント（`processing` / `ready` / `failed`） | Publisher: Conversion Worker |
| Subscription | `cosm-conversion-results-ingestion` | 結果イベント反映 | Subscriber: Ingestion API（`ConversionResultPoller`） |

`cosm-conversion-jobs-worker` の作成/更新 JSON 設定（ローカル初期化・本番 IaC 共通方針）:

```json
{
  "topic": "projects/<PROJECT_ID>/topics/cosm-conversion-jobs",
  "ackDeadlineSeconds": 60,
  "deadLetterPolicy": {
    "deadLetterTopic": "projects/<PROJECT_ID>/topics/cosm-conversion-jobs-dlq",
    "maxDeliveryAttempts": 5
  },
  "retryPolicy": {
    "minimumBackoff": "10s",
    "maximumBackoff": "300s"
  }
}
```

- **数値制約**: Cloud Pub/Sub の `deadLetterPolicy.maxDeliveryAttempts` は **`5`〜`100`** の範囲のみ許可される（最小値 `5` をデフォルトとする）。`ackDeadlineSeconds` は **`10`〜`600`** 秒。
- **初期化順序と冪等更新（`infra/local/scripts/init-emulators.sh`）**: `deadLetterPolicy` 付きサブスクリプション作成時の `404 NOT_FOUND` およびサブスクリプション未接続状態の DLQ トピックへの転送消失を防ぐため、必ず **`cosm-conversion-jobs-dlq` トピック → `cosm-conversion-jobs-dlq-ingestion` サブスクリプション → `cosm-conversion-jobs-worker` サブスクリプション** の順で初期化する。また、起動済みエミュレータへの再実行時に `PUT` が `409 Conflict` を返した場合も設定変更が反映されるよう `PATCH`（`updateMask=ackDeadlineSeconds,deadLetterPolicy,retryPolicy`）等で冪等に同期する。
- **本番 GCP / GKE IAM 要件**: Cloud Pub/Sub がデッドレター転送を行うには、対象プロジェクトの **Cloud Pub/Sub Service Agent**（`service-<PROJECT_NUMBER>@gcp-sa-pubsub.iam.gserviceaccount.com`）に対し、以下の IAM ロールを付与する必要がある。
  - `cosm-conversion-jobs-dlq` トピックへの `roles/pubsub.publisher`
  - `cosm-conversion-jobs-worker` サブスクリプションへの `roles/pubsub.subscriber`

### 3.2 Ack Deadline 自動延長（Lease Heartbeat）・タイムアウト強制キャンセル・Graceful Shutdown

Conversion Worker はジョブ実行中、バックグラウンドのハートビートタスクで `POST /v1/projects/{project}/subscriptions/{sub}:modifyAckDeadline`（`{ "ackIds": [ack_id], "ackDeadlineSeconds": lease_extension_secs }`）を定期送信してリースを延長する。

#### 起動時バリデーションで強制する不変条件

| 不変条件 | デフォルト例 | 目的 |
| :--- | :--- | :--- |
| `10 <= lease_extension_secs <= 600` | `60` | Cloud Pub/Sub API の有効範囲遵守 |
| `renew_interval_secs * 3 <= lease_extension_secs` | `20`（`60 / 3`） | 1〜2 回の連続ネットワーク瞬断でもリース切れを防ぐ |
| `modify_deadline_timeout_secs < renew_interval_secs` | `10`（`< 20`） | 1 回の延長 HTTP タイムアウトが次周期に重ならないようにする（現行 `GcpHttpPubSubClient` の共通タイムアウト `20` 秒を `:modifyAckDeadline` リクエスト単位の `RequestBuilder::timeout` で上書き適用） |
| `max_lease_duration_secs >= lease_extension_secs` | `1800`（30 分） | 無限にリースを延長し続けるハング・暴走を防止 |

#### 実行・停止・異常系の制御ルール

1. **最大リース上限（ハング・無限処理防止）**:
   - ジョブ変換全体（ダウンロード〜FFmpeg/画像変換〜アップロード）を `tokio::time::timeout(max_lease_duration, ...)` で包む。
   - #43 で FFmpeg 等の外部子プロセスを起動する際は必ず **`kill_on_drop(true)`**（および必要に応じてプロセスグループ終了）を指定し、タイムアウトやシャットダウン時の孤児プロセス残留を防ぐ。
   - 最大リース上限超過時は **ハートビートを停止したうえで明示的 Nack（`ackDeadlineSeconds = 0`）** を行う。ノードの一時的な高負荷によるスタベーションであれば次回再配信（最大 `maxDeliveryAttempts` 回）で救済され、恒常的にハングする壊れた入力ファイルであれば上限到達後に DLQ へ退避され Ingestion API で `failed` に収束する。
2. **ハートビート停止順序の不変条件（競合防止）**:
   - 正常完了（Ack）または一時失敗（Nack）を呼び出す前に、**必ずハートビートタスクをキャンセル（`CancellationToken` / `watch` または `abort()`）し、`JoinHandle::await` で停止完了を待機してから** `:acknowledge` または `:modifyAckDeadline(0)` を送信する。
   - これにより、Nack 後に遅延した延長リクエストが到着して再配信が遅れる競合や、Ack 後の無駄な `modifyAckDeadline` 通信を防ぐ。
3. **Graceful Shutdown（`SIGTERM` / `Ctrl+C`）**:
   - GKE の `terminationGracePeriodSeconds`（デフォルト 30 秒）より十分に短い `shutdown_grace_secs`（例: 20 秒）の猶予内は新規 Pull を停止し、Lease ハートビートを維持したまま実行中ジョブの完了を待機する。
   - 猶予時間内に完了できない場合は、ハートビートを停止・待機し、変換タスクを中断したうえで `SIGKILL` 到達前に完了できるよう短いタイムアウト（`shutdown_grace_secs + nack_timeout < terminationGracePeriodSeconds`、例: 上限 5 秒）でベストエフォートに明示的 Nack（`ackDeadlineSeconds = 0`）を送信し、別レプリカへ即座に引き継げるようにする。

### 3.3 DB 非依存の 3 層べき等性制御と HLS コミットマーカー規約

Worker から Cloud SQL (PostgreSQL) へ直接アクセスせず、以下の 3 層で重複配信・二重変換・状態破壊を防ぐ。

1. **第 1 層: プロセス内の実行中 `job_id` 排他（`ActiveJobGuard`）**
   - Worker 内に現在処理中の `job_id` を管理する `Arc<Mutex<HashSet<String>>>` と RAII `Drop` ガード（panic・タイムアウト・シャットダウン中断時も確実に解放）を保持する。
   - **重要（誤 Ack・スピン防止）**: バッチ Pull や並列ジョブ実行時に、同一プロセス内で既に処理中の `job_id` を別メッセージ（別 `ack_id`）として重複受信した場合、**即座に Ack してはならない**（元タスクの直後に Pod がクラッシュするとジョブが消失する）。また、`ackDeadlineSeconds = 0` で即時 Nack するとホットループ（スピン）を引き起こす。そのため重複受信側は **Ack も即時 Nack もせず放置（または 1 回だけ短くリース延長して自然再配信待ち）** とする。
2. **第 2 層: Cloud Storage (GCS) 不変 ID パス出力オブジェクト事前確認（再変換スキップ）**
   - 変換処理および `processing` 通知の直前に、`GET /storage/v1/b/{encodedBucket}/o/{encodedTargetKey}`（メタデータ取得のみ、本体ダウンロードなし）で不変 ID パス（`/{space_id}/{object_id}/{type_name}/{job_id}/<filename>`）上の最終成果物が既に存在するか確認する。
   - 出力アップロード時には `uploadType=multipart`（`multipart/related`）を用い、カスタムメタデータ（`cosmJobId`, `cosmWidth`, `cosmHeight`, `cosmOutputFilename`, `cosmTotalSizeBytes` — いずれも文字列値）を付与して保存する。
   - 事前確認で `200 OK` かつ `metadata.cosmJobId == job.job_id` を確認できた場合は、**再ダウンロード・再変換を完全にスキップし**、メタデータ（`contentType`・単一ファイル時の `size` は Cloud Storage (GCS) 標準メタデータをフォールバック利用、`cosmWidth` / `cosmHeight` 欠損時は `None`）から `ConversionResultMessage::ready` を再構築して `cosm-conversion-results` へ Publish → Ack する。一方、ローリングアップデート中の旧 Worker 出力等で `metadata.cosmJobId` 自体が欠損しているオブジェクトは未コミット扱いとし、通常変換で同一不変 ID パスへ安全に上書きする。
   - **HLS 等の複数ファイル出力（#43）におけるコミットマーカー規約**:
     - `.ts` / `.m4s` セグメント群およびサブプレイリストを先にアップロードし、**ジョブ契約の `target_object_key`（マスターマニフェスト `.m3u8`）を必ず最後にアップロード**する。
     - 途中のセグメントのみが存在する不完全状態では `target_object_key` が存在しないため（`404 Not Found`）、再配信時に安全に上書き変換をやり直せる。マスターマニフェストが存在する時点をもって全セグメント出力完了（コミット済み）とみなす。
3. **第 3 層: クロス Pod 競合の安全収束**
   - 仮にネットワーク分断で複数 Pod が同時に同一 `job_id` を変換した場合でも、出力先が不変 `{job_id}` パス配下であり同一決定論的変換となるため他ジョブの成果物を破壊しない。最終的な DB 反映は Ingestion API の単調状態遷移ガードが 1 度だけ受理する。

### 3.4 `processing` 開始通知と単調状態遷移（Monotonic State Machine）

Conversion Worker はバリデーション通過かつ Cloud Storage (GCS) 未出力確認後に、変換開始を通知する `status = "processing"` イベントを `cosm-conversion-results` へ **ベストエフォート発行** する（一時的な Publish 失敗時は警告ログのみ残し、変換処理を継続する）。

```mermaid
stateDiagram-v2
    [*] --> pending : Ingestion API Tx-EnqueueでINSERT
    pending --> processing : processing受信かつstatus=pending
    pending --> ready : ready受信（スキップ時または順序逆転）
    pending --> failed : failed受信 / DLQ自動反映 / Outbox終端失敗
    processing --> ready : ready受信（未終端ガード通過）
    processing --> failed : failed受信 / DLQ自動反映
    ready --> ready : 遅延processing / 重複イベントは無視
    failed --> failed : 遅延processing / 重複イベントは無視
    ready --> [*]
    failed --> [*]
```

#### Ingestion API の SQL ガード条件

- **`processing` 遷移（`CosmObjectRepository#markTypeProcessing`）**:
  - `UPDATE object_types SET status = 'processing', updated_at = NOW() WHERE job_id = :jobId AND status = 'pending'`
  - **重要**: `ready` / `failed` だけでなく、既に `processing` の行に対する重複更新も `0` 行更新となり、順序逆転（`ready` 反映後に遅延 `processing` が到着）による終端状態破壊を構造的に防ぐ。
- **`ready` / `failed` 遷移（既存 `markTypeReady` / `markTypeFailed`）**:
  - `WHERE job_id = :jobId AND status NOT IN ('ready', 'failed')`（`pending` / `processing` のいずれからも終端状態へ原子的に遷移可能）。

#### 順序逆転・重複イベント遷移マトリクス

| 現在の DB 状態 | 受信イベント | DB 更新結果 | Cloud Pub/Sub Ack |
| :--- | :--- | :--- | :--- |
| `pending` | `processing` | `processing` へ更新 | Ack |
| `pending` | `ready` / `failed` | 終端状態へ更新（`processing` 未到着・スキップ可） | Ack |
| `processing` | `processing`（重複） | 変更なし（0 行更新） | Ack |
| `processing` | `ready` / `failed` | 終端状態へ更新 | Ack |
| `ready` / `failed` | `processing`（遅延） | 変更なし（終端ガードで無視） | Ack |
| `ready` / `failed` | `ready` / `failed`（重複） | 変更なし（終端ガードで無視） | Ack |
| `ready` / `failed` | DLQ 到達イベント | 変更なし（終端ガードで無視） | Ack |

### 3.5 3 分類エラー処理・DLQ 退避・Ingestion API 自動 `failed` 反映

| 分類 | 具体例 | Worker の動作 | DLQ / Ingestion API の動作 |
| :--- | :--- | :--- | :--- |
| **① 恒久業務・メディアエラー** | 未対応 `targetType` / 形式、パストラバーサル、不正バケット、破損画像デコード失敗、Cloud Storage (GCS) `404` / `4xx` | `status = "failed"` を `cosm-conversion-results` へ Publish 成功後に Ack（Publish 失敗時のみ Nack して再試行） | `ConversionResultPoller` が `object_types.status = 'failed'` へ更新し Ack |
| **② 一時障害・タイムアウト・OOM** | Cloud Storage (GCS) `408`/`429`/`5xx`/接続断、結果 Publish 失敗、タスク panic、最大リース超過、Pod OOM キル | ハートビート停止・待機後に明示的 Nack（`ackDeadlineSeconds = 0`）またはリース期限切れで Cloud Pub/Sub の再配信へ委譲 | `maxDeliveryAttempts`（デフォルト `5`）超過で `cosm-conversion-jobs-dlq` へ退避 → `ConversionJobDlqPoller` が未終端 `job_id` を `status = 'failed'`（DLQ 到達理由付き）へ自動更新し Ack |
| **③ Poison メッセージ** | Base64 / UTF-8 デコード不能、JSON パース不能、必須 ID（`jobId` 等）欠落 | **即時無言 Ack 破棄は行わず**、警告ログ出力後に明示的 Nack（`ackDeadlineSeconds = 0`）で再試行上限経由 DLQ へ誘導（`deliveryAttempt` 異常超過時フォールバックは 4.3 参照） | `ConversionJobDlqPoller` が `attributes.jobId` で未終端ジョブを `failed` 反映（抽出不能時は構造化 `ERROR` ログ出力）したうえで Ack |

```mermaid
sequenceDiagram
    participant PS as Cloud Pub/Sub Jobs
    participant Worker as Conversion Worker
    participant GCS as Cloud Storage GCS
    participant DLQ as Cloud Pub/Sub DLQ
    participant API as Ingestion API
    participant DB as Cloud SQL PostgreSQL

    PS-->>Worker: Pull job (ackId, deliveryAttempt)
    Worker->>GCS: GET metadata target_object_key
    alt 既に出力済み (cosmJobId 一致)
        GCS-->>Worker: 200 OK (custom metadata)
        Worker->>PS: Publish ready (再変換スキップ)
        Worker->>PS: Ack job
    else 未出力 (404 Not Found)
        GCS-->>Worker: 404 Not Found
        Worker->>PS: Publish processing (best-effort)
        par 変換処理
            Worker->>GCS: Download source / Convert / Upload multipart (HLSはm3u8最後)
        and Lease Heartbeat (20s周期)
            Worker->>PS: modifyAckDeadline (60s延長)
        end
        alt 変換成功
            Worker->>Worker: Heartbeat 停止・待機
            Worker->>PS: Publish ready
            Worker->>PS: Ack job
        else 一時失敗 / タイムアウト / OOM クラッシュ
            Worker->>Worker: Heartbeat 停止・待機 (生存時)
            Worker->>PS: modifyAckDeadline (0s Nack, 生存時)
            Note over PS,DLQ: maxDeliveryAttempts (5回) 到達後
            PS-->>DLQ: Forward poison or exhausted message
            DLQ-->>API: Pull from cosm-conversion-jobs-dlq-ingestion
            API->>DB: markTypeFailed UPDATE object_types status=failed (未終端のみ)
            DB-->>API: COMMIT
            API->>DLQ: Ack DLQ message
        end
    end
```

#### `ConversionJobDlqPoller` における `jobId` 抽出優先順位と Ack 条件

1. **JSON ペイロード解析**: 他フィールドの型不正等で `ConversionJobMessage` 全体へのマッピングが失敗する部分破損 JSON でも救済できるよう、`JsonNode`（`objectMapper.readTree(...).path("jobId")`）による緩やかなルートフィールド抽出＋UUID 形式バリデーションで `jobId` を取得する。
2. **`attributes.jobId` フォールバック**: Base64 破損や JSON 構文破損でペイロード解析に失敗した場合、[ADR 0001](./0001-transactional-outbox-for-pubsub.md) の Outbox リレー（#55）が送信時に付与するメッセージ属性 `attributes["jobId"]` を参照する（UUID 形式バリデーション実施）。
3. **復元不能な Poison メッセージ**: いずれからも `jobId` を取得できない場合は、`messageId`・`attributes`・エラー理由を含む構造化 `ERROR` ログを出力して Ack し、DLQ サブスクリプションでの無限ループを防ぐ。
4. **DB 更新時の例外処理**: `jobId` を抽出できた場合は `CosmObjectRepository#markTypeFailed`（未終端ガード付き）を実行し、コミット成功後（対象行が既に終端・削除済みで更新件数 `0` の場合を含む）にのみ DLQ メッセージを Ack する。Cloud SQL (PostgreSQL) 一時断等で例外が発生した場合は Ack せず残し、DB 復旧後の再配信で確実に `failed` へ収束させる。

### 3.6 設定プロパティ・環境変数設計案

#### Conversion Worker (`services/conversion-worker`)

| 環境変数 | デフォルト | 説明 |
| :--- | :--- | :--- |
| `WORKER_LEASE_EXTENSION_SECS` | `60` | 初期および延長時の Ack Deadline 秒数（`10`〜`600`） |
| `WORKER_LEASE_RENEW_INTERVAL_SECS` | `20` | `modifyAckDeadline` ハートビート周期（`<= lease / 3`） |
| `WORKER_MODIFY_DEADLINE_TIMEOUT_SECS` | `10` | `modifyAckDeadline` 専用 HTTP タイムアウト（`< renew_interval`） |
| `WORKER_MAX_LEASE_DURATION_SECS` | `1800` | 1 ジョブの最大処理許容時間（超過時は中断＋Nack） |
| `WORKER_SHUTDOWN_GRACE_SECS` | `20` | `SIGTERM` 受信時の処理完了待機猶予（GKE 猶予未満） |
| `WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK` | `10` | ローカルエミュレータ等で DLQ 転送が効かない場合の安全弁（`> maxDeliveryAttempts` を設定、`0` で無効） |

#### Ingestion API (`services/ingestion-api` / `application.yaml`)

```yaml
cosm:
  pubsub:
    conversion-jobs-dlq-subscription: ${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ:cosm-conversion-jobs-dlq-ingestion}
    jobs-dlq-poller:
      enabled: ${COSM_PUBSUB_JOBS_DLQ_POLLER_ENABLED:true}
      fixed-delay-ms: ${COSM_PUBSUB_JOBS_DLQ_POLLER_DELAY_MS:2000}
      max-messages: ${COSM_PUBSUB_JOBS_DLQ_POLLER_MAX_MESSAGES:10}
```

#### ローカル基盤 (`infra/local`)

| 環境変数 | デフォルト | 説明 |
| :--- | :--- | :--- |
| `PUBSUB_TOPIC_CONVERSION_JOBS_DLQ` | `cosm-conversion-jobs-dlq` | 変換ジョブ用 Dead Letter Topic |
| `PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ` | `cosm-conversion-jobs-dlq-ingestion` | Ingestion API が購読する DLQ サブスクリプション |
| `PUBSUB_JOBS_ACK_DEADLINE_SECONDS` | `60` | `cosm-conversion-jobs-worker` の初期 Ack Deadline |
| `PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS` | `5` | `deadLetterPolicy.maxDeliveryAttempts`（`5`〜`100`） |

---

## 4. 実装・ローカル検証上の注意点 (Implementation Pitfalls)

### 4.1 `GcpRestPubSubClient#pull` の個別メッセージ Poison 耐性と `attributes` 保持

現行の `services/ingestion-api` の `GcpRestPubSubClient#pull` は、バッチ内 1 件でも Base64 文字列が破損していると例外で Pull 全体が中断し、正常メッセージも Ack できなくなる。`ReceivedPubSubMessage` に `attributes`（`Map<String, String>`）とデコードエラー情報（または `Optional`/Result 表現）を追加し、メッセージ単位でデコード例外を隔離すること（Rust 側 `src/pubsub.rs` の `data: Result<String, String>` 設計に揃える）。

### 4.2 Cloud Storage (GCS) JSON API v1 と `fake-gcs-server` の互換性

- **`uploadType=multipart` を使用し `uploadType=resumable` を避ける**: `GcsJsonStorageClient.java` のコメントにある通り、Docker ネットワーク内の `fake-gcs-server` では `uploadType=resumable` のリダイレクト先ホスト不整合が起きやすいため、メタデータ＋バイナリの同時アップロードは `POST /upload/storage/v1/b/{bucket}/o?uploadType=multipart`（`multipart/related`、第 1 パート JSON に `name`・`contentType`・`metadata` を指定）を使用する。
- **カスタム `metadata` 値および JSON API v1 の `"size"` はすべて文字列型**: Cloud Storage (GCS) JSON API v1（および Go 製 `fake-gcs-server` の `map[string]string`）ではカスタム `metadata` の値に JSON 数値を渡すと `400 Bad Request` となるため、`cosmWidth`・`cosmHeight`・`cosmTotalSizeBytes` もすべて文字列（例: `"320"`）として送信する。また、オブジェクトメタデータ応答の `"size": "12345"` も文字列で返るため、Rust 側デシリアライズでは文字列/数値の双方を安全にパースできるようにする。
- **パスエンコードと欠損メタデータ互換**: `object_key` の `/` は必ず `%2F` へエンコードしてパスパラメータに渡す。`metadata.cosmJobId == job.job_id` が一致するオブジェクトで任意項目（`cosmWidth` / `cosmHeight`）が欠損している場合でも、nullable（`None`）として `ready` 再通知が安全に動作するようにする。

### 4.3 ローカル Cloud Pub/Sub エミュレータの挙動とフォールバック

- `infra/local/compose.yaml` の `gcr.io/google.com/cloudsdktool/google-cloud-cli:596.0.2-emulators` では、`deadLetterPolicy`・`retryPolicy` の一部機能（特に `modifyAckDeadline = 0` 時のサーバー側バックオフ遅延）が本番 Cloud Pub/Sub と完全一致しない場合がある。
- **短い Nack ジッター / バックオフ**: エミュレータでの即時再配信ホットループを抑止するため、Worker は一時失敗・Poison の Nack 前に短いローカル遅延（例: 数百 ms〜数秒）を設ける。
- **ローカル安全弁（DLQ 転送との競合防止）**: 万一エミュレータ環境等で `deliveryAttempt` が増え続けても DLQ へ自動転送されない挙動に備え、Worker 側では `WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK > 0` かつ厳密不等号 **`deliveryAttempt > WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK`**（デフォルト `10`、必ずサブスクリプションの `maxDeliveryAttempts=5` より大きい値）を満たした場合のみ発動するフォールバック安全弁を設ける。これにより正常な DLQ 転送（5 回目の Nack で DLQ へ移動）を一切阻害しない。発動時は、(a) パース可能なジョブであれば `failed` イベントの Publish に**成功した場合のみ** Ack し（Publish 失敗時は未終端滞留を防ぐため Ack しない）、(b) パース不能な Poison メッセージであれば構造化 `ERROR` ログを出力して Ack する。

### 4.4 ハートビート送信と Ack / Nack のレースコンディション

3.2 で定義した通り、`modifyAckDeadline` の延長ループを独立タスクで回す場合、Ack または Nack 前に必ず停止＆`await` を行うこと。Rust のモックサーバー（`axum`）テストにて、Ack / Nack 呼び出し後に `modifyAckDeadline(lease_extension_secs)` が一切飛んでこないことを検証する。

---

## 5. 関連 Issue との責務境界

| Issue | コンポーネント | 本 ADR との責務境界 |
| :--- | :--- | :--- |
| **#1 / #55** | Ingestion API (Spring Boot) | Transactional Outbox によるジョブ発行の At-least-once 保証。Outbox 送信時の `attributes` に `jobId` を付与することで、本 ADR の DLQ フォールバック復元（3.5）と連携する。 |
| **#59** | Ingestion API / `infra/local` | 本 ADR に基づくローカル Cloud Pub/Sub トポロジ初期化（DLQ・`ackDeadlineSeconds`・`deadLetterPolicy`・`retryPolicy`）、`processing` 単調状態遷移、`GcpRestPubSubClient#pull` Poison 耐性強化、`ConversionJobDlqPoller` 自動 `failed` 反映の実装を担う。 |
| **#60** | Conversion Worker (Rust) | 本 ADR に基づく `modifyAckDeadline` Lease ハートビート・最大リース上限・Graceful Shutdown 明示的 Nack、プロセス内 `job_id` 排他＋Cloud Storage (GCS) 出力メタデータ事前確認スキップ、`processing` 通知・3 分類エラー処理の実装を担う。 |
| **#3** | Virus Scan Worker / Ingestion API | Quarantine バケットへの直接 PUT・ウイルススキャン結果返却も同一の Lease / べき等性 / DLQ 設計原則を応用可能。Ingestion API はスキャン結果（`Clean`）反映＋`outbox_events` INSERT コミット後にのみ Ack する。 |
| **#43** | Conversion Worker / Ingestion API / Web UI | FFmpeg による動画・HLS 変換実装。子プロセスの `kill_on_drop(true)` 適用および、セグメント先行アップロード＋マスターマニフェスト（`.m3u8`）最終アップロードのコミットマーカー規約（3.3）を遵守する。 |
| **#57** | Ingestion API / Distribution Service | 任意タイミング再変換時の Blue/Green 無停止配信データモデル設計。新ジョブが `pending -> processing -> ready | failed` で進行している間も既存 `ready` アセットを配信継続するスキーマ責務を担う。 |

---

## 6. 後続アクション (Follow-up Actions)

以下の推奨順序で `1 Issue 1 PR` として段階実装する（#59 を先にマージすることで、ローカル DLQ 初期化と `processing` 単調状態遷移が整った状態で #60 の E2E 検証を実施できる）。

1. **#59**: `[Task]: Ingestion API とローカル基盤への変換 processing 単調状態遷移・Cloud Pub/Sub DLQ 自動失敗反映の実装`（`phase:2-media`, Priority `P1`）
2. **#60**: `[Task]: Conversion Worker の Ack Deadline 自動延長（Lease管理）・Cloud Storage (GCS) 事前べき等スキップ・processing 通知の実装`（`phase:2-media`, Priority `P1`）
