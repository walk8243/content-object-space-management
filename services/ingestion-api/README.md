# COSM Ingestion API (`services/ingestion-api`)

Spring Boot 4.2.1 / Java 25 (LTS) / Gradle（Kotlin DSL + Wrapper）で構築した COSM の Ingestion API（唯一の DB Write 窓口・入稿司令塔）です。

## 前提条件

- `build.gradle.kts` で **Gradle Toolchains（Java 25）** を指定しています。
- JDK の自動取得（Foojay Resolver 等）は無効にしているため、ローカル実行には **Java 25 JDK** のインストールが必要です（Gradle 9.9.4 自体の実行には Java 17 以上が必要です）。
- 統合テスト（`Testcontainers`）の実行には Docker の起動が必要です。

## 主な機能・API エンドポイント

| メソッド | パス | 説明 |
| :--- | :--- | :--- |
| `GET` | `/api/v1/spaces` | Space 一覧取得（初期シード `00000000-0000-0000-0000-000000000001` および `maxStorageBytes` を含む） |
| `POST` | `/api/v1/spaces` | Space 新規作成（`slug`, `name`, 任意の `maxStorageBytes`［`null` または未指定は無制限、最大 `9007199254740991` バイト］）。成功時は `201 Created`（`Location: /api/v1/spaces/{id}`）、不正入力・不正 JSON は `400 Bad Request`、`slug` 重複時は `409 Conflict`、非対応 Content-Type は `415 Unsupported Media Type` |
| `POST` | `/api/v1/spaces/{spaceId}/objects/upload-sessions` | Quarantine バケット向け V4 署名付き `PUT` URL 発行（`filename`, `contentType`, `sizeBytes` を検証し、`objects.status='quarantined'`・`object_types` を `pending` で保存。この時点では Outbox 変換ジョブ未発行）。成功時は `201 Created`（`Location: /api/v1/spaces/{spaceId}/objects/{objectId}`）。旧マルチパート `POST /api/v1/spaces/{spaceId}/objects` は廃止済み（`405 Method Not Allowed`） |
| `GET` | `/api/v1/spaces/{spaceId}/objects` | Space 内の Object 一覧（紐づく `types` 配列込み、`created_at DESC`） |
| `GET` | `/api/v1/spaces/{spaceId}/objects/{objectId}` | Object 詳細（紐づく `types` 配列込み） |
| `GET` | `/actuator/health` / `/liveness` / `/readiness` | ヘルスチェック（Actuator の Web 公開は `health` のみ） |

非同期ジョブ発行・結果受信:
- Outbox リレーポーラーが `outbox_events` テーブルから `FOR UPDATE SKIP LOCKED` とリース期限（`locked_until`）・`attempt_count` フェンシング制御で未送信/期限切れイベントを取得し、DB トランザクション外で `cosm-conversion-jobs` Topic へ Publish（Raw JSON + `attributes`、二重エンコード回避）します。一時失敗時は指数バックオフで再試行し、最大試行回数（`max-attempts`）超過時は同一トランザクション内で `outbox_events` と対象 `object_types`（終端状態ガード付き）を `failed` へ遷移させます。
- Outbox クリーンアップスケジューラが保持期間（`retention-hours`）を超過した `published` レコードを CTE + `FOR UPDATE SKIP LOCKED` で定期バッチ削除します（`failed` は調査証跡として保持）。
- バックグラウンドポーラー（`ConversionResultPoller`）が Cloud Pub/Sub の `cosm-conversion-results-ingestion` Subscription から変換結果・進捗イベントを Pull し、対象 `job_id` の `object_types` を単調状態遷移（`pending -> processing`、未終端から `ready` / `failed`）でべき等更新して Acknowledge します（`ready` / `failed` 到達後の遅延 `processing` や重複イベント・デコード不能メッセージも安全に Ack）。
- バックグラウンドポーラー（`ConversionJobDlqPoller`）が Cloud Pub/Sub の `cosm-conversion-jobs-dlq-ingestion` Subscription を購読し、DLQ 到達メッセージから `jobId`（`JsonNode` 緩やかなルート抽出優先、破損時は `attributes.jobId` フォールバック）を取得して未終端 `object_types` を自動的に `status = 'failed'` へ遷移後に Acknowledge します（DB 一時障害時は未 Ack 待機、復元不能な Poison メッセージは構造化 `ERROR` ログ出力後に Ack）。
- `VirusScanResultPoller` が `cosm-scan-results-ingestion` Subscription を購読し、`clean` 判定時（`bucket == verifiedBucket`・5 セグメント不変キー検証通過時）のみ単一トランザクションで `objects: quarantined -> active`、`original: pending -> ready`（Verified）、および派生 `thumbnail_png` の `outbox_events` INSERT をコミットした後に Acknowledge します。`infected` / `failed` 時は `objects: quarantined -> rejected`・未終端 `object_types: failed`（`storage_object_key=NULL`）へ更新し、変換ジョブを発行せず Acknowledge します。
- `QuarantineScanDlqPoller` が `cosm-quarantine-events-dlq-ingestion` Subscription を購読し、`payload.name`（破損時は Cloud Storage 通知属性 `attributes.objectId` の 5 セグメントキー）から対象を特定して `rejected` / `failed` へ遷移させます。
- `ExpiredUploadSessionCleaner` が `upload_expires_at + gracePeriod`（デフォルト `1800s` > `WORKER_MAX_LEASE_DURATION_SECS=600s`）を超過した未アップロード放置セッションを `FOR UPDATE SKIP LOCKED` バッチで `rejected` / `failed` へ収束させます。
- `GcpRestPubSubClient#pull` はメッセージ単位で Base64 / 厳密 UTF-8 デコード例外を隔離し、`attributes` と `ackId` を保持してバッチ全体の停止を防止します。

## 環境変数

| 環境変数 | デフォルト値 | 用途 |
| :--- | :--- | :--- |
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/cosm` | Cloud SQL (PostgreSQL) 接続 URL |
| `SPRING_DATASOURCE_USERNAME` | `cosm` | PostgreSQL ユーザー名 |
| `SPRING_DATASOURCE_PASSWORD` | `cosm_local_dev` | PostgreSQL パスワード |
| `GCP_PROJECT_ID` | `cosm-local` | Cloud Pub/Sub プロジェクト ID |
| `STORAGE_EMULATOR_HOST` | `https://storage.googleapis.com` | Cloud Storage エンドポイント参照設定（Ingestion API はオブジェクト直接 Read/Write を行わず、署名付き URL 発行には `GCS_PUBLIC_BASE_URL` / IAM `signBlob` を使用） |
| `GCS_PUBLIC_BASE_URL` | `http://localhost:4443` | ブラウザ・ホスト到達用の公開 Cloud Storage ベース URL（`fake-gcs-server` の `-public-host` と一致） |
| `GCS_BUCKET_QUARANTINE` | `cosm-quarantine-local` | 隔離（Quarantine）バケット名（Verified と同一値不可） |
| `GCS_BUCKET_VERIFIED` | `cosm-verified-local` | 本番（Verified）バケット名 |
| `COSM_STORAGE_SIGNED_URL_MODE` | `emulator` | 署名付き URL 発行モード（`emulator` / 本番 GKE Workload Identity 向け `gcp-iam-v4`） |
| `COSM_STORAGE_SIGNING_SERVICE_ACCOUNT_EMAIL` | （空・自動検出） | `gcp-iam-v4` モード時の署名サービスアカウント（未指定時は Metadata Server から取得） |
| `COSM_UPLOAD_SIGNED_URL_TTL_SECONDS` | `900` | V4 署名付き `PUT` URL の有効期限（秒、`1`〜`604800`） |
| `COSM_UPLOAD_SESSION_GRACE_SECONDS` | `1800` | 期限切れ回収の猶予時間（秒、`> 600` 必須） |
| `COSM_UPLOAD_EXPIRED_SESSION_CLEANER_ENABLED` | `true` | 放置アップロードセッション回収有効/無効 |
| `PUBSUB_EMULATOR_HOST` | `https://pubsub.googleapis.com` | Cloud Pub/Sub エンドポイント（エミュレータ例: `localhost:8085`） |
| `PUBSUB_TOPIC_CONVERSION_JOBS` | `cosm-conversion-jobs` | 変換ジョブ要求 Topic 名 |
| `PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS` | `cosm-conversion-results-ingestion` | 変換結果通知 Subscription 名 |
| `PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ` | `cosm-conversion-jobs-dlq-ingestion` | 変換ジョブ DLQ Subscription 名 |
| `PUBSUB_SUBSCRIPTION_SCAN_RESULTS` | `cosm-scan-results-ingestion` | スキャン結果通知 Subscription 名 |
| `PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ` | `cosm-quarantine-events-dlq-ingestion` | Quarantine スキャン DLQ Subscription 名 |
| `COSM_PUBSUB_SCAN_RESULTS_POLLER_ENABLED` | `true` | スキャン結果 Pull ポーラー有効/無効 |
| `COSM_PUBSUB_QUARANTINE_DLQ_POLLER_ENABLED` | `true` | Quarantine スキャン DLQ Pull ポーラー有効/無効 |
| `COSM_PUBSUB_RESULTS_POLLER_ENABLED` | `true` | 結果イベント Pull ポーラー有効/無効 |
| `COSM_PUBSUB_RESULTS_POLLER_DELAY_MS` | `1000` | 結果イベントポーリング間隔（ミリ秒） |
| `COSM_PUBSUB_RESULTS_POLLER_MAX_MESSAGES` | `10` | 結果イベント 1 回あたり Pull 最大件数 |
| `COSM_PUBSUB_JOBS_DLQ_POLLER_ENABLED` | `true` | 変換ジョブ DLQ Pull ポーラー有効/無効 |
| `COSM_PUBSUB_JOBS_DLQ_POLLER_DELAY_MS` | `2000` | 変換ジョブ DLQ ポーリング間隔（ミリ秒） |
| `COSM_PUBSUB_JOBS_DLQ_POLLER_MAX_MESSAGES` | `10` | 変換ジョブ DLQ 1 回あたり Pull 最大件数 |
| `COSM_PUBSUB_OUTBOX_POLLER_ENABLED` | `true` | Outbox リレーポーラー有効/無効 |
| `COSM_PUBSUB_OUTBOX_POLLER_DELAY_MS` | `500` | Outbox リレーポーリング間隔（ミリ秒） |
| `COSM_PUBSUB_OUTBOX_POLLER_BATCH_SIZE` | `20` | 1 回の Claim で取得する最大件数 |
| `COSM_PUBSUB_OUTBOX_LEASE_DURATION_MS` | `60000` | Claim リース期限（ミリ秒、単一 HTTP タイムアウト 20,000ms 超が必須） |
| `COSM_PUBSUB_OUTBOX_MAX_ATTEMPTS` | `10` | Publish 最大試行回数 |
| `COSM_PUBSUB_OUTBOX_INITIAL_BACKOFF_MS` | `1000` | 再試行初回バックオフ間隔（ミリ秒） |
| `COSM_PUBSUB_OUTBOX_MAX_BACKOFF_MS` | `60000` | 再試行最大バックオフ間隔（ミリ秒） |
| `COSM_PUBSUB_OUTBOX_CLEANUP_ENABLED` | `true` | 送信済み Outbox クリーンアップ有効/無効 |
| `COSM_PUBSUB_OUTBOX_CLEANUP_DELAY_MS` | `3600000` | クリーンアップ実行間隔（ミリ秒） |
| `COSM_PUBSUB_OUTBOX_RETENTION_HOURS` | `168` | 送信済み（`published`）レコード保持時間（時間） |
| `COSM_PUBSUB_OUTBOX_CLEANUP_BATCH_SIZE` | `1000` | クリーンアップ 1 回あたりの最大削除件数 |
| `COSM_CORS_ALLOWED_ORIGINS` | `http://localhost:3000` | Web UI 連携向け CORS 許可オリジン（カンマ区切り） |

## ローカル開発・テスト

```powershell
cd services/ingestion-api

# 検出された JDK ツールチェーンの確認
.\gradlew.bat --no-daemon javaToolchains

# テスト実行（Docker 起動が必要）
.\gradlew.bat --no-daemon test

# ローカル起動（infra/local 起動済みの場合）
.\gradlew.bat bootRun
```

## Docker テスト・ビルド・起動確認

```powershell
# イメージビルド
docker build -t cosm-ingestion-api:dev services/ingestion-api

# infra/local ネットワークと接続して起動・確認する例
docker run -d --rm --name cosm-ingestion-api-test `
  --network cosm-local_default `
  -p 8080:8080 `
  -e SPRING_DATASOURCE_URL=jdbc:postgresql://postgres:5432/cosm `
  -e STORAGE_EMULATOR_HOST=http://gcs-emulator:4443 `
  -e PUBSUB_EMULATOR_HOST=pubsub-emulator:8085 `
  cosm-ingestion-api:dev
curl.exe http://localhost:8080/actuator/health
docker stop cosm-ingestion-api-test
```

## 設定メモ

- DB スキーマは Flyway（`V1__init_cosm_schema.sql`, `V2__create_outbox_events.sql`, `V3__add_space_max_storage_bytes.sql`, `V4__add_quarantined_object_lifecycle.sql`）で起動時に自動適用されます。
- Actuator の Web 公開は `health` のみに限定し、GKE プローブ向けに `management.endpoint.health.probes.enabled: true` を有効化しています。
- Cloud Storage への画像本体アップロードは、ブラウザから Quarantine 向け V4 署名付き `PUT` URL へ直接送信します（Ingestion API はオブジェクトの直接 Read/Write を行いません）。
- 実行可能 JAR を一意に出力するため、`plain.jar` の生成は無効化（`tasks.named<Jar>("jar") { enabled = false }`）しています。
