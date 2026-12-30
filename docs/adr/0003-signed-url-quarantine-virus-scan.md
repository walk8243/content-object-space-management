# ADR 0003: Quarantine バケット向け署名付き URL 入稿と実機 ClamAV 非同期ウイルススキャン構成

- **ステータス**: Accepted
- **決定日**: 2026-12-30
- **関連 Issue**: #3（設計）、#64（`infra/local` 基盤実装）、#65（Rust 製 `virus-scan-worker` 実装）、#66（`ingestion-api` 実装）、#67（`web` 移行・5 サービス E2E 統合）、#1 / #55（Transactional Outbox 設計・実装）、#2 / #59 / #60（Conversion Worker 信頼性・Lease・べき等性・DLQ）、#32 / #34 / #35 / #36（Phase 1 実装）、#43（動画変換・再変換・型追加）、#52（Space 作成・クォータ）、#62（孤児オブジェクト回収）
- **対象コンポーネント**: `infra/local`, `services/virus-scan-worker` (Rust + ClamAV `clamd`), `services/ingestion-api` (Spring Boot), `apps/web` (Next.js), `services/distribution-service` (Bun), Cloud Storage (GCS), Cloud Pub/Sub, Cloud SQL (PostgreSQL), GKE

---

## 1. 背景と課題 (Context & Problem Statement)

`AGENTS.md` のアーキテクチャ不変ルールでは、以下の 4 原則が必須とされている。

- Cloud SQL (PostgreSQL) への Write 責務は **Ingestion API (Spring Boot)** のみに集約し、非同期ワーカー（Virus Scan Worker / Conversion Worker）は DB へ直接書き込まない。
- Cloud Storage (GCS) の物理パスは不変 ID ベース（`/{space_id}/{object_id}/{type_name}/{job_id}/<filename>`）とする。
- **Quarantine（隔離用）バケット** と本番（**Verified**）バケットを物理分離し、Distribution Service には Verified バケットの Read 権限のみを付与する。
- `Object` はライフサイクル状態、`Type` / 変換ジョブは変換ステータス（`pending` / `processing` / `ready` / `failed`）を管理する。

Phase 1 のローカル基盤（`infra/local/compose.yaml`・`infra/local/scripts/init-emulators.sh`）ではすでに Quarantine バケット（`cosm-quarantine-local`）と Verified バケット（`cosm-verified-local`）の両方が初期化され、`services/distribution-service` も `storageBucket === verifiedBucket` かつ `objects.status = 'active'`・`object_types.status = 'ready'` のレコードのみ配信する境界チェックを実装している。しかし入稿経路は Phase 1 最小 E2E 構成のままであり、以下の 3 つの課題が残存している。

1. **API サーバー経由のマルチパート中継による負荷・サイズ制約**
   - `apps/web/src/app/api/spaces/[spaceId]/objects/route.ts`（Next.js BFF、タイムアウト 15 秒）および `services/ingestion-api` の `CosmObjectController#uploadObject`（`MultipartFile#getBytes()` による JVM ヒープ展開）がファイルバイナリを中継している。
   - Phase 2 の大容量メディア（#43 動画ファイル等）を入稿する際、帯域・メモリ・リクエストタイムアウトを圧迫する。
2. **未スキャンファイルの Verified バケット直接保存と攻撃面の露出**
   - `ObjectIngestionService#uploadImage` がウイルス検査を経ずに `GCS_BUCKET_VERIFIED` へ直接アップロードし、`objects.status = 'active'`・`original` の `object_types.status = 'ready'` として即座に配信可能にしている。
   - `services/virus-scan-worker/` が未作成であり、悪意あるファイルがそのまま配信経路および Conversion Worker（画像・FFmpeg デコーダー）の攻撃面へ到達するリスクがある。
3. **隔離待機・拒否ライフサイクル状態と放置セッション回収の未定義**
   - 現行の `V1__init_cosm_schema.sql` における `objects.status` の CHECK 制約は `('active', 'archived', 'deleted')` のみであり、署名付き URL 発行〜スキャン完了までの待機状態（`quarantined`）や感染検出・検証失敗時の拒否状態（`rejected`）が表現できない。
   - また、クライアントが署名付き URL を取得した後に `PUT` せず離脱した際のレコード期限切れ回収ルールが未定義である。

---

## 2. 検討した候補方式と比較評価 (Considered Options)

### 2.1 入稿経路

| 観点 | 方式 A: V4 署名付き URL (`PUT`) による Quarantine 直接アップロード | 方式 B: Ingestion API ストリーミング中継 | 方式 C: HTML Form `POST` Policy 単独 |
| :--- | :--- | :--- | :--- |
| **API / BFF 負荷・大容量動画耐性** | ◎ ファイル本体が Web / Ingestion API を経由しない | × 帯域・コネクション占有が継続 | ◎ 直接アップロード可能 |
| **サイズ・MIME 改ざん抑止** | ◎ 署名拘束ヘッダー（`Content-Type`, `X-Goog-Content-Length-Range`）で強制 | ◎ API 側で厳密検査 | ○ Policy conditions で制限可能 |
| **クライアント実装・CORS・進捗表示** | ○ 標準 `fetch` / `XMLHttpRequest` `PUT` で進捗取得可能 | ◎ 既存マルチパート互換 | △ `FormData` 構築・CORS/エラー応答差異あり |
| **ローカルエミュレータ互換性** | ◎ `fake-gcs-server` の XML API `PUT` で動作 | ◎ 動作 | × エミュレータの Policy 検証非互換リスクが高い |
| **採否** | **採用** | 不採用 | 不採用 |

### 2.2 スキャン起動トリガー

| 観点 | 方式 A: Cloud Storage (GCS) `OBJECT_FINALIZE` 通知 → Cloud Pub/Sub | 方式 B: クライアント完了通知 API 単独 | 方式 C: Quarantine バケット定期 `List` ポーリング |
| :--- | :--- | :--- | :--- |
| **ブラウザ離脱・通知漏れ耐性** | ◎ `PUT` 完了を Cloud Storage (GCS) が確実に検知し未スキャン滞留を防ぐ | × 離脱や通信断で未スキャンファイルが残留 | ○ 検知可能 |
| **検知レイテンシ** | ◎ サブ秒〜数秒 | ◎ 即時 | × ポーリング間隔依存 |
| **大規模時のコスト・スケーラビリティ** | ◎ Cloud Pub/Sub Pull で負荷平準化・バックプレッシャー制御 | ○ Outbox 経由で制御可能 | × オブジェクト数増加に伴い `List` API 課金・遅延増大 |
| **ローカル互換性** | ◎ `fake-gcs-server:1.52.2` の `-event.pubsub-*` で再現可能 | ◎ 容易 | ◎ 容易 |
| **採否** | **採用** | 不採用 | 不採用 |

### 2.3 ClamAV (`clamd`) 配置・実行方式

| 観点 | 方式 A: 全環境常時実機 `clamd`（TCP `3310` `INSTREAM`）［GKE: Sidecar / Local・CI: Compose 共有コンテナ］ | 方式 B: GKE 中央共有 `clamd` Service | 方式 C: ファイルごとの `clamscan` CLI 起動 |
| :--- | :--- | :--- | :--- |
| **本番・開発・CI の挙動一致** | ◎ 全環境で本物の ClamAV 定義 DB と `clamd` を常時使用 | ◎ 一致 | ○ 一致 |
| **スキャンレイテンシ** | ◎ 定義 DB をメモリ常駐し `INSTREAM` で高速応答 | ○ ネットワークホップ増 | × 毎回定義 DB ロードで 10〜20 秒消費 |
| **大容量動画時のネットワーク効率** | ◎ GKE Pod 内 `127.0.0.1:3310` ループバックで二重転送を回避 | × Worker → 共有 `clamd` 間で二重転送 | ◎ ローカル実行 |
| **運用・スケーリング** | ○ Worker レプリカ単位で水平スケール可能（1 Pod あたり約 1.2〜1.5GB メモリを見込む） | ○ メモリ集約しやすいが SPOF・帯域ボトルネック化 | × スループットが極端に低い |
| **採否** | **採用** | 不採用 | 不採用 |

---

## 3. 採用設計の詳細 (Decision Outcome & Detailed Design)

### 3.1 バケット分離とサービス別最小権限 IAM マトリクス（4 層防御）

| コンポーネント | Quarantine バケット | Verified バケット | Cloud SQL (PostgreSQL) | Cloud Pub/Sub |
| :--- | :--- | :--- | :--- | :--- |
| **Web UI (Browser)** | 署名付き URL による単一オブジェクト `PUT` のみ | アクセス不可（配信は Distribution Service 経由） | アクセス不可 | アクセス不可 |
| **Ingestion API (Spring Boot)** | 署名付き URL 発行のみ（本番は IAM `signBlob` のみ、オブジェクト Read/Write 不要） | オブジェクト直接操作なし（Phase 1 互換廃止後） | **Read / Write（唯一の Write 窓口）** | Publish: `cosm-conversion-jobs`（Outbox 経由）<br/>Subscribe: `cosm-scan-results-ingestion`, `cosm-quarantine-events-dlq-ingestion`, `cosm-conversion-results-ingestion`, `cosm-conversion-jobs-dlq-ingestion` |
| **Virus Scan Worker (Rust + `clamd`)** | Read / Delete（`roles/storage.objectAdmin` 最小カスタムロール） | Create / Read Metadata（コピー先 `rewriteTo` およびべき等存在確認） | **アクセス不可** | Subscribe: `cosm-quarantine-events-worker`<br/>Publish: `cosm-scan-results` |
| **Conversion Worker (Rust)** | **アクセス不可** | Read / Write（変換元取得・変換成果物保存・メタデータ確認） | **アクセス不可** | Subscribe: `cosm-conversion-jobs-worker`<br/>Publish: `cosm-conversion-results` |
| **Distribution Service (Bun)** | **アクセス不可** | **Read のみ**（`roles/storage.objectViewer`） | **Read のみ** | アクセス不可 |

#### 未スキャン・感染ファイルの誤配信を防ぐ 4 層防御

1. **バケット物理分離**: 未スキャン・感染ファイルは Quarantine バケットにのみ存在し、Verified バケットへは `clamd` の `OK` 判定後のみ `Virus Scan Worker` が配置する。
2. **IAM 最小権限境界**: `Distribution Service` および `Conversion Worker` には Quarantine バケットへの権限を一切付与せず、`Distribution Service` は Verified バケットの Read 権限のみ保持する。
3. **配信層のアプリケーション検証**: `services/distribution-service/src/app.ts` の `record.storageBucket === verifiedBucket` および `isValidImmutableKey(...)` により、DB 上に誤ったバケット名やパストラバーサルが記録されていても配信を拒否（`404`）する。
4. **DB 公開状態ゲート**: `objects.status = 'active'` かつ `object_types.status = 'ready'` かつ `storage_object_key IS NOT NULL` のレコードのみ配信対象とする。

### 3.2 入稿初期化 API・V4 署名付き URL 仕様・放置セッション回収

#### 入稿初期化 API 契約

- **エンドポイント**:
  - Ingestion API: `POST /api/v1/spaces/{spaceId}/objects/upload-sessions`
  - Next.js BFF: `POST /api/spaces/[spaceId]/objects/upload-sessions`（軽量 JSON プロキシのみ。ファイル本体は中継しない）
- **リクエスト JSON 例**:

```json
{
  "filename": "photo.png",
  "contentType": "image/png",
  "sizeBytes": 124560
}
```

- **バリデーション**:
  - `spaceId` が実在する Space であること（不存在時は `404`）。
  - `filename` をサニタイズし、許可拡張子・許可 `contentType`（MVP 段階は `image/jpeg`, `image/png`, `image/webp`、#43 で動画 MIME を拡張）であること。
  - `1 <= sizeBytes <= cosm.upload.max-size-bytes` であること（超過時は `413`）。
- **レスポンス JSON 例（`201 Created`）**:

```json
{
  "objectId": "11111111-1111-1111-1111-111111111111",
  "originalJobId": "22222222-2222-2222-2222-222222222222",
  "thumbnailJobId": "33333333-3333-3333-3333-333333333333",
  "status": "quarantined",
  "objectKey": "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png",
  "upload": {
    "method": "PUT",
    "url": "http://localhost:4443/cosm-quarantine-local/00000000-0000-0000-0000-000000000001/.../photo.png?X-Goog-Algorithm=...",
    "expiresAt": "2026-12-30T11:00:00Z",
    "requiredHeaders": {
      "Content-Type": "image/png",
      "X-Goog-Content-Length-Range": "124560,124560",
      "X-Goog-Meta-Cosm-Object-Id": "11111111-1111-1111-1111-111111111111",
      "X-Goog-Meta-Cosm-Job-Id": "22222222-2222-2222-2222-222222222222"
    }
  }
}
```

#### DB スキーマ拡張案（Flyway マイグレーション）

> **注記**: Flyway マイグレーションのバージョン番号（`V2__...` / `V3__...`）は先行実装される #55（Transactional Outbox）のマイグレーション番号と重複しないよう #66 実装時に調整する。

```sql
ALTER TABLE objects
    DROP CONSTRAINT IF EXISTS objects_status_check;

ALTER TABLE objects
    ADD CONSTRAINT objects_status_check
    CHECK (status IN ('quarantined', 'active', 'rejected', 'archived', 'deleted'));

ALTER TABLE objects
    ADD COLUMN IF NOT EXISTS upload_expires_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_objects_quarantined_expiry
    ON objects (upload_expires_at ASC)
    WHERE status = 'quarantined' AND upload_expires_at IS NOT NULL;
```

#### 初期レコード登録内容（この時点では変換ジョブを発行しない）

| テーブル / 行 | 初期値 |
| :--- | :--- |
| `objects` | `status = 'quarantined'`, `upload_expires_at = NOW() + signedUrlTtlSeconds` |
| `object_types`（`original`） | `status = 'pending'`, `storage_bucket = quarantineBucket`, `storage_object_key = <不変IDパス>`, `size_bytes = sizeBytes` |
| `object_types`（`thumbnail_png`） | `status = 'pending'`, `storage_bucket = verifiedBucket`, `storage_object_key = NULL` |
| `outbox_events` | **INSERT しない**（スキャン `clean` 判定受信時のみ INSERT） |

#### V4 署名付き URL 発行と `StorageSignedUrlSigner` 抽象

- **署名拘束ヘッダー（tamper-proofing）**:
  - `Host`、`Content-Type`、`X-Goog-Content-Length-Range: <sizeBytes>,<sizeBytes>`、`X-Goog-Meta-Cosm-Object-Id`、`X-Goog-Meta-Cosm-Job-Id` を `X-Goog-SignedHeaders` に含め、TTL デフォルト `900` 秒（15 分）で発行する。
  - これにより申告サイズ超過のバイナリや別 `Content-Type` での上書きアップロードを Cloud Storage (GCS) 側で拒否する。
- **本番モード（`mode = gcp-iam-v4`）**:
  - GKE Workload Identity を用い、秘密鍵 JSON ファイルをコンテナに配置せずに **IAM Credentials API `signBlob`** で Canonical Request の SHA-256 署名を取得して V4 署名付き URL（`https://storage.googleapis.com/{quarantineBucket}/{objectKey}?...`）を組み立てる。
- **ローカルエミュレータモード（`mode = emulator`）**:
  - ブラウザから到達可能な公開ベース URL（`cosm.storage.public-base-url`、デフォルト `http://localhost:4443`）を用い、コンテナ内部通信 URL（`http://gcs-emulator:4443`）とは分離して XML API パス形式の `PUT` URL を生成する（ローカル開発でも同一の `requiredHeaders` 契約を検証できるよう `X-Goog-*` クエリパラメータ形式を維持する）。

#### 未アップロード放置セッションの期限切れ回収（2 段構え）

1. **DB 側（Ingestion API `ExpiredUploadSessionCleaner`）**:
   - `status = 'quarantined'` かつ `upload_expires_at + gracePeriod < NOW()`（`gracePeriod` デフォルト `600` 秒＝10 分）の行を定期スキャンし、単調ガード付きで `objects.status = 'rejected'`・未終端 `object_types.status = 'failed'`（`error_message = 'Upload session expired before scan completion'`）へ遷移させる。
   - **猶予時間 `gracePeriod` の意図**: 署名付き URL の期限終了直前に完了した `PUT` のスキャン処理中に誤って `rejected` へ遷移させないため。
2. **ストレージ側（Cloud Storage (GCS) Object Lifecycle Management）**:
   - Quarantine バケットには `age >= 1 day` の自動削除ライフサイクルルールを設定し、スキャンワーカー停止や予期せぬ例外で残った未参照オブジェクトを確実に回収する。

### 3.3 Cloud Pub/Sub トポロジと本番 IAM 要件

| 種別 | リソース名（デフォルト） | 用途 | 主な設定 / 購読者 |
| :--- | :--- | :--- | :--- |
| Topic | `cosm-quarantine-events` | Quarantine `OBJECT_FINALIZE` 通知 | Publisher: Cloud Storage (GCS) / `fake-gcs-server` |
| Subscription | `cosm-quarantine-events-worker` | スキャン対象取得 | Subscriber: Virus Scan Worker（`ackDeadlineSeconds=60`, `deadLetterPolicy`, `retryPolicy`） |
| Topic | `cosm-quarantine-events-dlq` | スキャンイベント Dead Letter Topic | Publisher: Cloud Pub/Sub Service Agent |
| Subscription | `cosm-quarantine-events-dlq-ingestion` | DLQ 退避イベントの自動 `rejected` / `failed` 反映 | Subscriber: Ingestion API（`QuarantineScanDlqPoller`） |
| Topic | `cosm-scan-results` | スキャン結果イベント（`clean` / `infected` / `failed`） | Publisher: Virus Scan Worker |
| Subscription | `cosm-scan-results-ingestion` | スキャン結果反映・Outbox 変換ジョブ投入 | Subscriber: Ingestion API（`VirusScanResultPoller`） |

`cosm-quarantine-events-worker` の作成/更新 JSON 設定（初期化順序は ADR 0002 と同様、`cosm-quarantine-events-dlq` トピック → `cosm-quarantine-events-dlq-ingestion` サブスクリプション → `cosm-quarantine-events` トピック → `cosm-quarantine-events-worker` サブスクリプションの順とし、`409 Conflict` 時は `PATCH` で冪等同期する）:

```json
{
  "topic": "projects/<PROJECT_ID>/topics/cosm-quarantine-events",
  "ackDeadlineSeconds": 60,
  "deadLetterPolicy": {
    "deadLetterTopic": "projects/<PROJECT_ID>/topics/cosm-quarantine-events-dlq",
    "maxDeliveryAttempts": 5
  },
  "retryPolicy": {
    "minimumBackoff": "10s",
    "maximumBackoff": "300s"
  }
}
```

- **本番 GCP / GKE IAM 要件**:
  - **Cloud Storage Service Agent**（`service-<PROJECT_NUMBER>@gs-project-accounts.iam.gserviceaccount.com`）に対し、`cosm-quarantine-events` トピックへの `roles/pubsub.publisher` を付与する。
  - **Cloud Pub/Sub Service Agent**（`service-<PROJECT_NUMBER>@gcp-sa-pubsub.iam.gserviceaccount.com`）に対し、`cosm-quarantine-events-dlq` への `roles/pubsub.publisher` および `cosm-quarantine-events-worker` への `roles/pubsub.subscriber` を付与する。
- **Verified バケットの通知禁止**: イベント通知は **Quarantine バケットのみ** に設定し、Clean ファイルの Verified バケットへの移動で再スキャンの無限ループが発生しないことを構造的に保証する。

### 3.4 Rust 製 `services/virus-scan-worker` ＋ 実機 ClamAV (`clamd`) 連携・べき等リカバリ仕様

`services/virus-scan-worker` は `services/conversion-worker` と同じ Rust / Cargo 構成（HTTP ヘルスチェック `GET /health` ポート `8083`、Cloud SQL (PostgreSQL) 直接アクセスなし）とし、ADR 0002 の Pull 型ワーカー信頼性規約をそのまま継承する。

#### Lease 管理・排他制御（ADR 0002 準拠）

- 定期 `modifyAckDeadline` ハートビート不変条件: `10 <= lease_extension_secs <= 600`、`renew_interval_secs * 3 <= lease_extension_secs`、`modify_deadline_timeout_secs < renew_interval_secs`、`max_lease_duration_secs >= lease_extension_secs`。
- Ack / Nack 前に必ずハートビートタスクをキャンセルし `JoinHandle::await` で停止完了を待機する。
- `SIGTERM` Graceful Shutdown 時は猶予時間（`WORKER_SHUTDOWN_GRACE_SECS=20`）を超えた処理中メッセージを明示的 Nack（`ackDeadlineSeconds = 0`）して別レプリカへ即時引き継ぐ。
- プロセス内 `ActiveJobGuard`（キーは `{object_key}` / `{original_job_id}`）で同一ジョブの多重実行を防止する（重複受信時は誤 Ack も即時 Nack スピンも行わない）。

#### `OBJECT_FINALIZE` 検証と不変 ID パス規約

- `attributes.eventType` が存在し `OBJECT_FINALIZE` 以外であれば警告なく Ack スキップする。
- 対象バケットが `GCS_BUCKET_QUARANTINE` と一致しない場合はエラーログ出力後に Ack スキップする。
- `payload.name`（オブジェクトキー）がちょうど 5 セグメント `{space_id}/{object_id}/original/{original_job_id}/{filename}`（先頭 `/` なし、`..` / `\` なし、ID は UUID 形式）に一致しない不正オブジェクトは、Quarantine から削除を試みたうえで構造化エラーログを出力し Ack する（`Ingestion API` への通知対象外）。

#### DB 非依存クラッシュリカバリ真理値表

Virus Scan Worker は DB を参照しないため、移動・削除直後〜結果 Publish 前や Ack 前のクラッシュによる再配信時にも以下の真理値表で安全に収束させる。

| Quarantine `GET metadata` | Verified `GET metadata` | 解釈 | Worker の動作 |
| :--- | :--- | :--- | :--- |
| `200 OK` | （確認不要または `404`） | 未処理またはスキャン途中再配信 | 通常のスキャンフローを実行する |
| `200 OK` | `200 OK` | Verified へコピー完了直後〜Quarantine 削除前にクラッシュ | `metadata.cosmJobId == original_job_id` かつ `cosmScanStatus == "clean"` であれば再スキャンをスキップし、Quarantine を冪等 `DELETE` → `status="clean"` 再 Publish → Ack（メタデータ不一致時は通常スキャン） |
| `404 Not Found` | `200 OK` | Clean 移動・Quarantine 削除完了直後〜結果 Publish / Ack 前にクラッシュ | `metadata.cosmJobId == original_job_id` のメタデータから `ScanResultMessage`（`status="clean"`）を再構築して Publish → Ack |
| `404 Not Found` | `404 Not Found` | Infected 削除直後〜結果 Publish / Ack 前にクラッシュ、またはライフサイクル削除済み | `ScanResultMessage`（`status="failed"`, `reason="quarantine_object_missing_or_deleted"`）を Publish → Ack（すでに `active` / `rejected` の場合は Ingestion API の単調ガードで安全に無視） |

#### 形式検証・`clamd` TCP `3310` `INSTREAM` ストリーミングスキャン

1. **サイズ上限チェック**: Quarantine メタデータの `size` が `0` または `WORKER_MAX_SCAN_SIZE_BYTES` を超過していた場合は Quarantine から即時 `DELETE` し、`status="failed"`（`reason="file_size_out_of_range"`）を Publish → Ack する。
2. **ストリーミングダウンロード＋先頭マジックバイト形式検証**:
   - ファイル全体をメモリに溜め込まず、チャンクストリーミングで読み出しつつ先頭バイト列から実ファイル形式（PNG / JPEG / WebP 等）を判定する。
   - 宣言 `contentType` と実マジックバイトが不一致（偽装アップロード）の場合は、**Verified へ移動せず Quarantine から即時 `DELETE`** し、`status="failed"`（`reason="content_type_mismatch"`）を Publish → Ack する。
3. **`clamd` `zINSTREAM\0` プロトコル**:
   - TCP `3310` へ接続し、コマンド `"zINSTREAM\0"` を送信する。
   - チャンクごとに `[4-byte big-endian chunk length][chunk bytes]` を送信し（推奨チャンクサイズ 64KB）、EOF 到達後に `[0x00, 0x00, 0x00, 0x00]` を送信して応答（`\0` 終端）を読み取る。
   - `stream: OK` → **Clean**、`stream: <SIGNATURE> FOUND` → **Infected**、`INSTREAM size limit exceeded` → サイズ超過エラー（恒久 `failed`＋Quarantine 削除）、その他通信切断・タイムアウト・`ERROR` 応答 → 一時障害（Quarantine 保持のまま Nack）と判定する。

#### 結果別アクション・3 分類エラー処理

| 分類 | 判定・具体例 | Storage 操作 | `cosm-scan-results` Publish | Pub/Sub Ack / Nack |
| :--- | :--- | :--- | :--- | :--- |
| **Clean** | `clamd` 応答 `stream: OK` かつ形式検証 OK | Cloud Storage (GCS) JSON API v1 `rewriteTo` で Verified バケットの同一キーへコピー（`rewriteToken` で `done == true` までループ、`metadata` に `cosmJobId` と `cosmScanStatus: "clean"` を付与）→ Quarantine `DELETE`（`404` 冪等許容） | `status: "clean"`, `verifiedBucket`, `objectKey`, `contentType`, `sizeBytes`（Publish 成功まで Ack しない） | Ack |
| **Infected** | `clamd` 応答 `stream: <SIG> FOUND` | **Verified へは一切書き込まず**、Quarantine から即時物理 `DELETE`（`404` 冪等許容） | `status: "infected"`, `signature: "<SIG>"` | Ack |
| **① 恒久拒否エラー** | マジックバイト偽装、サイズ上限超過、`clamd` size limit 超過 | Quarantine から即時 `DELETE` | `status: "failed"`, `errorReason` | Ack |
| **② 一時障害 / OOM** | `clamd` 接続断・タイムアウト、Cloud Storage (GCS) `408`/`429`/`5xx`、結果 Publish 失敗 | **Quarantine を削除せず保持** | なし（結果 Publish 失敗時は未完了扱い） | ハートビート停止待機後に明示的 Nack（上限超過時は DLQ へ退避） |
| **③ Poison メッセージ** | Base64 / UTF-8 デコード不能、JSON 破損、必須項目欠落 | 操作なし | なし | 警告ログ出力後に明示的 Nack → DLQ へ誘導（ADR 0002 のローカル安全弁 `WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK=10` 適用） |

#### `ScanResultMessage` JSON スキーマ例

```json
{
  "jobId": "22222222-2222-2222-2222-222222222222",
  "spaceId": "00000000-0000-0000-0000-000000000001",
  "objectId": "11111111-1111-1111-1111-111111111111",
  "bucket": "cosm-verified-local",
  "objectKey": "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png",
  "status": "clean",
  "contentType": "image/png",
  "sizeBytes": 124560,
  "signature": null,
  "errorMessage": null,
  "scannedAt": "2026-12-30T10:50:00Z"
}
```

### 3.5 Ingestion API スキャン結果単調状態遷移と Transactional Outbox 連携

#### `objects.status` 単調状態遷移図

```mermaid
stateDiagram-v2
    [*] --> quarantined : upload-sessions 発行時に INSERT
    quarantined --> active : clean 受信かつ original が未終端
    quarantined --> rejected : infected または failed または DLQ または 期限切れ
    active --> archived : 将来アーカイブ操作
    archived --> deleted : 将来削除操作
    active --> deleted : 将来削除操作
    active --> active : 重複 clean や遅延 rejected は無視
    rejected --> rejected : 重複 infected や遅延 clean は無視
    rejected --> [*]
    deleted --> [*]
```

#### Clean / Infected E2E シーケンス図

```mermaid
sequenceDiagram
    participant UI as Web UI
    participant API as Ingestion API
    participant DB as Cloud SQL PostgreSQL
    participant GCS_Q as GCS Quarantine
    participant PS as Cloud Pub/Sub
    participant Scan as Virus Scan Worker
    participant Clam as ClamAV clamd
    participant GCS_V as GCS Verified
    participant Conv as Conversion Worker
    participant Dist as Distribution Service

    UI->>API: POST upload-sessions
    API->>DB: INSERT objects quarantined and object_types pending
    API-->>UI: 201 Signed PUT URL and requiredHeaders
    UI->>GCS_Q: Direct PUT file bytes
    GCS_Q-->>PS: OBJECT_FINALIZE to cosm-quarantine-events
    PS-->>Scan: Pull event with ackId and Lease heartbeat
    Scan->>GCS_Q: Stream download and magic byte check
    Scan->>Clam: TCP 3310 zINSTREAM chunks
    alt Clean
        Clam-->>Scan: stream OK
        Scan->>GCS_V: rewriteTo with cosmJobId and cosmScanStatus clean
        Scan->>GCS_Q: DELETE quarantined object
        Scan->>PS: Publish clean to cosm-scan-results
        Scan->>PS: Ack event
        PS-->>API: Pull clean result
        API->>DB: Single Tx update active and ready and INSERT outbox_events
        API->>PS: Ack scan result
        API->>PS: Outbox relay publish conversion job
        PS-->>Conv: Pull job and convert from Verified
        Conv->>GCS_V: Upload thumbnail_png
        Conv->>PS: Publish ready to cosm-conversion-results
        PS-->>API: Update thumbnail_png ready
        UI->>Dist: GET thumbnail_png
        Dist-->>UI: 200 OK
    else Infected
        Clam-->>Scan: stream Eicar-Signature FOUND
        Scan->>GCS_Q: Immediate DELETE quarantined object
        Scan->>PS: Publish infected to cosm-scan-results
        Scan->>PS: Ack event
        PS-->>API: Pull infected result
        API->>DB: Single Tx update rejected and failed no outbox INSERT
        API->>PS: Ack scan result
        UI->>Dist: GET original or thumbnail_png
        Dist-->>UI: 404 Not Found
    end
```

#### 単一トランザクション境界と SQL ガード（ADR 0001 連携）

- **`clean` 受信時（`VirusScanResultService#handleClean`）**:
  - 単一トランザクション内で以下を実行し、コミット成功後にのみ `cosm-scan-results-ingestion` を Ack する。
    1. `UPDATE objects SET status = 'active', updated_at = NOW() WHERE id = :objectId AND status = 'quarantined'`
    2. `UPDATE object_types SET status = 'ready', storage_bucket = :verifiedBucket, content_type = :contentType, size_bytes = :sizeBytes, updated_at = NOW() WHERE object_id = :objectId AND job_id = :originalJobId AND type_name = 'original' AND status = 'pending'`
    3. **手順 2 の更新件数が `1` 件の場合のみ**、`object_types` の未終端変換対象行（`type_name = 'thumbnail_png' AND status = 'pending'`）を参照し、`outbox_events` へ変換ジョブを INSERT する。
  - これにより、`clean` の重複配信や再実行時にも重複 Outbox レコードは一切生成されず、かつ DB 更新と変換ジョブ発行の原子性が完全に保証される。
- **`infected` / `failed` 受信時（`VirusScanResultService#handleRejected`）**:
  - 単一トランザクション内で以下を実行し、`outbox_events` への INSERT は一切行わずコミット後に Ack する。
    1. `UPDATE objects SET status = 'rejected', updated_at = NOW() WHERE id = :objectId AND status = 'quarantined'`
    2. `UPDATE object_types SET status = 'failed', storage_object_key = NULL, error_message = :reason, updated_at = NOW() WHERE object_id = :objectId AND status NOT IN ('ready', 'failed')`
- **`QuarantineScanDlqPoller` のキー抽出優先順位**:
  1. `JsonNode` でペイロードのルート `"name"` フィールドを緩やかに抽出する。
  2. Base64 / JSON 破損でペイロード解析不能な場合は、Cloud Storage (GCS) の Pub/Sub 通知標準属性 **`attributes["objectId"]`**（単一 UUID ではなく `{spaceId}/{objectId}/original/{originalJobId}/{filename}` の 5 セグメント GCS オブジェクトキー文字列）をフォールバック参照してパースし、`handleRejected` へ委譲する。
  3. いずれからも抽出不能な Poison メッセージは `messageId`・`attributes`・エラー理由を構造化 `ERROR` ログに出力して Ack し、無限ループを防止する。
  4. DB 一時断等で例外が発生した場合は Ack せず残し、復旧後の再配信で確実に `rejected` / `failed` へ収束させる。

### 3.6 設定プロパティ・環境変数設計案

#### ローカル基盤 (`infra/local`)

| 環境変数 | デフォルト | 説明 |
| :--- | :--- | :--- |
| `CLAMD_PORT` | `3310` | ClamAV `clamd` TCP ポート |
| `CLAMAV_NO_FRESHCLAMD` | `true` | ローカル・CI での `freshclam` 常駐無効化（定義 DB 同梱イメージ使用） |
| `PUBSUB_TOPIC_QUARANTINE_EVENTS` | `cosm-quarantine-events` | Quarantine `OBJECT_FINALIZE` 通知トピック |
| `PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS` | `cosm-quarantine-events-worker` | Virus Scan Worker 用サブスクリプション |
| `PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ` | `cosm-quarantine-events-dlq` | スキャンイベント Dead Letter Topic |
| `PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ` | `cosm-quarantine-events-dlq-ingestion` | Ingestion API DLQ 購読サブスクリプション |
| `PUBSUB_TOPIC_SCAN_RESULTS` | `cosm-scan-results` | スキャン結果トピック |
| `PUBSUB_SUBSCRIPTION_SCAN_RESULTS` | `cosm-scan-results-ingestion` | Ingestion API スキャン結果購読サブスクリプション |

#### Virus Scan Worker (`services/virus-scan-worker`)

| 環境変数 | デフォルト | 説明 |
| :--- | :--- | :--- |
| `HOST` / `PORT` | `0.0.0.0` / `8083` | ヘルスチェック HTTP サーバー |
| `GCS_BUCKET_QUARANTINE` / `GCS_BUCKET_VERIFIED` | `cosm-quarantine-local` / `cosm-verified-local` | 隔離・本番バケット名 |
| `CLAMD_HOST` / `CLAMD_PORT` | `clamav` / `3310` | ClamAV `clamd` 接続先 |
| `WORKER_MAX_SCAN_SIZE_BYTES` | `10485760`（MVP 10 MiB、#43 で拡張） | スキャン許容最大ファイルサイズ |
| `WORKER_LEASE_EXTENSION_SECS` / `WORKER_LEASE_RENEW_INTERVAL_SECS` | `60` / `20` | ADR 0002 共通 Lease 設定 |
| `WORKER_MODIFY_DEADLINE_TIMEOUT_SECS` / `WORKER_MAX_LEASE_DURATION_SECS` | `10` / `600` | Lease HTTP タイムアウト・最大処理上限 |
| `WORKER_SHUTDOWN_GRACE_SECS` / `WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK` | `20` / `10` | Graceful Shutdown 猶予・エミュレータ安全弁 |

#### Ingestion API (`services/ingestion-api` / `application.yaml`)

```yaml
cosm:
  storage:
    quarantine-bucket: ${GCS_BUCKET_QUARANTINE:cosm-quarantine-local}
    verified-bucket: ${GCS_BUCKET_VERIFIED:cosm-verified-local}
    public-base-url: ${GCS_PUBLIC_BASE_URL:http://localhost:4443}
    signed-url-mode: ${COSM_STORAGE_SIGNED_URL_MODE:emulator}
    signed-url-ttl-seconds: ${COSM_UPLOAD_SIGNED_URL_TTL_SECONDS:900}
    upload-session-grace-seconds: ${COSM_UPLOAD_SESSION_GRACE_SECONDS:600}
  pubsub:
    scan-results-subscription: ${PUBSUB_SUBSCRIPTION_SCAN_RESULTS:cosm-scan-results-ingestion}
    quarantine-events-dlq-subscription: ${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ:cosm-quarantine-events-dlq-ingestion}
    scan-results-poller:
      enabled: ${COSM_PUBSUB_SCAN_RESULTS_POLLER_ENABLED:true}
      fixed-delay-ms: ${COSM_PUBSUB_SCAN_RESULTS_POLLER_DELAY_MS:1000}
      max-messages: ${COSM_PUBSUB_SCAN_RESULTS_POLLER_MAX_MESSAGES:10}
    quarantine-dlq-poller:
      enabled: ${COSM_PUBSUB_QUARANTINE_DLQ_POLLER_ENABLED:true}
      fixed-delay-ms: ${COSM_PUBSUB_QUARANTINE_DLQ_POLLER_DELAY_MS:2000}
      max-messages: ${COSM_PUBSUB_QUARANTINE_DLQ_POLLER_MAX_MESSAGES:10}
```

---

## 4. 実装・ローカル/CI 検証上の注意点 (Implementation Pitfalls)

### 4.1 Docker 内外 URL 分離・CORS・XML API / JSON API パスエンコード差異

- **内部 URL と公開 URL の分離**: コンテナ間通信は `http://gcs-emulator:4443`、ブラウザへ返す署名付き URL は `http://localhost:4443` を使用する（`fake-gcs-server` に `-public-host localhost:${GCS_PORT:-4443}` を指定）。
- **CORS ヘッダー**: ブラウザ直接 `PUT` のプリフライトを通すため、`fake-gcs-server` 起動フラグに `-cors-headers Content-Type,X-Goog-Content-Length-Range,X-Goog-Meta-Cosm-Object-Id,X-Goog-Meta-Cosm-Job-Id` を付与する。本番 Cloud Storage (GCS) バケットにも同等の CORS ポリシー（`PUT`, `OPTIONS`）を設定する。
- **パスエンコード差異**: Cloud Storage (GCS) JSON API v1（`GET`/`DELETE`/`rewriteTo`）ではオブジェクトキーの `/` を `%2F` へエンコードして `/o/{encodedKey}` に渡す一方、XML API 署名付き URL では `/{bucket}/{spaceId}/{objectId}/...` のようにスラッシュを区切りとして保持したパス形式（各セグメントを個別に URL エンコード）を使用する。

### 4.2 `fake-gcs-server` の Quarantine 限定イベント通知とバケット間 `rewriteTo`

- **無限ループ防止**: `fake-gcs-server:1.52.2` に `-event.pubsub-project-id` と `-event.pubsub-topic=cosm-quarantine-events` を指定する際は、**必ず `-event.bucket=cosm-quarantine-local` および `-event.list=finalize` を併用**する。未指定だと Verified バケットへのコピーや変換成果物アップロードでも通知が発火する。
- **起動順序**: `gcs-emulator` は `pubsub-emulator` の `service_healthy` を待って起動させる（`depends_on`）。
- **署名検証スキップ仕様**: `fake-gcs-server` は V4 署名値そのものの暗号検証をスキップする。そのため、V4 Canonical Request 生成および署名フォーマットの正しさは `services/ingestion-api` の単体テストで固定時計・テスト用秘密鍵を用いて厳密に検証する。
- **`rewriteTo` と `metadata` 上書き**: `fake-gcs-server` における `POST /storage/v1/b/{srcBucket}/o/{srcObj}/rewriteTo/b/{dstBucket}/o/{dstObj}` でカスタムメタデータ（`cosmJobId`, `cosmScanStatus`）が保持・更新されない場合に備え、#65 実装時に実機結合テストで確認し、必要に応じて JSON API `PATCH` メタデータ更新で補完する。

### 4.3 全環境常時実機 ClamAV (`clamd`) の起動・メモリ・`freshclam` CDN レート制限対策

- **定義 DB 同梱イメージと `CLAMAV_NO_FRESHCLAMD=true`**: GitHub Actions 等の共有 IP から `freshclam` を毎回実行すると ClamAV CDN のレート制限（HTTP 429）により CI が不安定になりやすい。ローカル・CI では定義 DB 同梱済みの公式 `clamav/clamav` イメージ（固定バージョンタグ）を `CLAMAV_NO_FRESHCLAMD=true` で起動し、空の Docker ボリュームを `/var/lib/clamav` にマウントして同梱定義 DB を隠蔽しないこと。本番 GKE ではサイドカー（または別更新ジョブ）で定期更新する。
- **起動待機とメモリ要件**: `clamd` の定義 DB メモリ展開には約 30〜60 秒・メモリ約 1.2〜1.5GB を要するため、ヘルスチェックは組み込みの `clamdcheck.sh` を用いて `start_period: 90s`〜`120s` 程度を確保する。
- **`StreamMaxLength` の整合**: `clamd.conf` の `StreamMaxLength` デフォルトは `25M`（25 MiB）であるため、将来の動画入稿（#43）で上限を引き上げる際は `WORKER_MAX_SCAN_SIZE_BYTES`・`cosm.upload.max-size-bytes`・`StreamMaxLength` の 3 者を必ず整合させる。

### 4.4 Windows 開発環境における Windows Defender 誤検知回避

- 68 バイトの EICAR 標準テスト文字列をリポジトリ内のテストデータファイルや単一のソースコード文字列リテラルとしてコミットすると、Windows 開発環境の Windows Defender がリポジトリファイルや一時ファイルを即時隔離する。
- 単体テスト・E2E スモークテスト（#65 / #67）では、**必ず実行時にメモリ上で分割文字列の連結または Base64 デコード等により動的生成し、ファイルシステムへ書き出さず HTTP `PUT` / `INSTREAM` へ直接流す**規約とする。

---

## 5. 関連 Issue との責務境界

| Issue | コンポーネント | 本 ADR との責務境界 |
| :--- | :--- | :--- |
| **#1 / #55** | Ingestion API | Transactional Outbox テーブルおよびリレー。本 ADR の `clean` 結果反映時における「DB 状態更新 ＋ `outbox_events` INSERT」単一トランザクションの基盤を提供する。 |
| **#2 / #59 / #60** | Ingestion API / Conversion Worker / `infra/local` | Pull 型ワーカーの Lease 管理・DLQ 初期化 `PATCH` 冪等同期・Poison 耐性 `GcpRestPubSubClient#pull`。本 ADR の `services/virus-scan-worker` とスキャン DLQ ポーラーが同一設計を継承する。 |
| **#64** | `infra/local` | 実機 `clamav` コンテナ、`fake-gcs-server` の Quarantine 限定 `OBJECT_FINALIZE` 通知・CORS・公開ホスト設定、スキャン関連トピック / サブスクリプション / DLQ 初期化とインフラスモークテスト。 |
| **#65** | `services/virus-scan-worker` (Rust) | Rust 製スキャンワーカー新設（`clamd` TCP `INSTREAM`・マジックバイト検証・Clean 移動 / Infected 即時削除・DB 非依存リカバリ・Dockerfile・CI ジョブ追加）。 |
| **#66** | `services/ingestion-api` (Spring Boot) | `objects.status` 拡張・V4 署名付き URL 発行 API・`VirusScanResultPoller`（Outbox 連携）・`QuarantineScanDlqPoller`・`ExpiredUploadSessionCleaner`。 |
| **#67** | `apps/web` / `infra/local` / CI | 署名付き URL 直接 `PUT` UI 移行、`quarantined` / `rejected` 表示、旧マルチパート入稿経路廃止、実機 ClamAV 込み 5 サービス横断 E2E（Clean / 動的 EICAR）。 |
| **#43** | Conversion Worker / Ingestion API / Web UI | 動画変換・FFmpeg / HLS。大容量動画入稿は本 ADR の署名付き URL 基盤を利用し、上限引き上げ時は `StreamMaxLength` を同時更新する。 |
| **#52 / #62** | Ingestion API / Storage Cleanup | Space クォータ集計（`quarantined` 予約容量・`rejected` 除外の考慮）および失敗・旧世代オブジェクト清掃。 |

---

## 6. 後続アクション・段階実装ロードマップ (Follow-up Actions)

既存の 4 サービス CI `e2e-smoke` を途中で壊さずに段階移行するため、以下の推奨順序で `1 Issue 1 PR` として実装する。

1. **先行基盤（並列可）**: **#55**（Transactional Outbox 実装）、**#59**（`init-emulators.sh` DLQ 同期・Poison 耐性 Pull）、**#64**（`infra/local` 実機 ClamAV・Quarantine `OBJECT_FINALIZE` 通知・スキャン DLQ 基盤。※`init-emulators.sh` 競合回避のため #59 先行マージ推奨）
2. **#65**: Rust 製 `services/virus-scan-worker` 新設・実機 `clamd` 連携・CI ジョブ組み込み
3. **#66**: `services/ingestion-api` への署名付き URL 発行 API・スキャン結果単調状態遷移・Outbox 変換連携（#67 マージまでは旧マルチパート経路の後方互換を維持）
4. **#67**: `apps/web` の直接 `PUT` 入稿移行、旧マルチパート直接アップロード経路の廃止、および実機 ClamAV 込み **5 サービス横断 E2E スモークテスト（Clean / 動的 EICAR Infected）** の CI 統合
