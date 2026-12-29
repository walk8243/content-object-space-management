# COSM Ingestion API (`services/ingestion-api`)

Spring Boot 4.2.1 / Java 25 (LTS) / Gradle（Kotlin DSL + Wrapper）で構築した COSM の Ingestion API（唯一の DB Write 窓口・入稿司令塔）です。

## 前提条件

- `build.gradle.kts` で **Gradle Toolchains（Java 25）** を指定しています。
- JDK の自動取得（Foojay Resolver 等）は無効にしているため、ローカル実行には **Java 25 JDK** のインストールが必要です（Gradle 9.9.4 自体の実行には Java 17 以上が必要です）。
- 統合テスト（`Testcontainers`）の実行には Docker の起動が必要です。

## 主な機能・API エンドポイント

| メソッド | パス | 説明 |
| :--- | :--- | :--- |
| `GET` | `/api/v1/spaces` | Space 一覧取得（初期シード `00000000-0000-0000-0000-000000000001` を含む） |
| `POST` | `/api/v1/spaces/{spaceId}/objects` | 画像マルチパートアップロード（`file` フィールド、JPEG/PNG/WebP、上限 10MB）。Verified バケットの不変 ID パス `{space_id}/{object_id}/original/{job_id}/{filename}` へ保存、DB 登録（`Object=active`, `original=ready`, `thumbnail_png=pending`）、`cosm-conversion-jobs` へジョブ Publish（`201 Created`） |
| `GET` | `/api/v1/spaces/{spaceId}/objects` | Space 内の Object 一覧（紐づく `types` 配列込み、`created_at DESC`） |
| `GET` | `/api/v1/spaces/{spaceId}/objects/{objectId}` | Object 詳細（紐づく `types` 配列込み） |
| `GET` | `/actuator/health` / `/liveness` / `/readiness` | ヘルスチェック（Actuator の Web 公開は `health` のみ） |

非同期結果受信:
- バックグラウンドポーラーが Cloud Pub/Sub の `cosm-conversion-results-ingestion` Subscription から変換結果イベントを Pull し、対象 `job_id` の `object_types` を `ready` / `failed` にべき等更新して Acknowledge します。

## 環境変数

| 環境変数 | デフォルト値 | 用途 |
| :--- | :--- | :--- |
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/cosm` | Cloud SQL (PostgreSQL) 接続 URL |
| `SPRING_DATASOURCE_USERNAME` | `cosm` | PostgreSQL ユーザー名 |
| `SPRING_DATASOURCE_PASSWORD` | `cosm_local_dev` | PostgreSQL パスワード |
| `GCP_PROJECT_ID` | `cosm-local` | Cloud Pub/Sub プロジェクト ID |
| `STORAGE_EMULATOR_HOST` | `https://storage.googleapis.com` | Cloud Storage エンドポイント（エミュレータ例: `http://localhost:4443`） |
| `GCS_BUCKET_VERIFIED` | `cosm-verified-local` | 本番（Verified）バケット名 |
| `PUBSUB_EMULATOR_HOST` | `https://pubsub.googleapis.com` | Cloud Pub/Sub エンドポイント（エミュレータ例: `localhost:8085`） |
| `PUBSUB_TOPIC_CONVERSION_JOBS` | `cosm-conversion-jobs` | 変換ジョブ要求 Topic 名 |
| `PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS` | `cosm-conversion-results-ingestion` | 変換結果通知 Subscription 名 |
| `COSM_PUBSUB_RESULTS_POLLER_ENABLED` | `true` | 結果イベント Pull ポーラー有効/無効 |
| `COSM_PUBSUB_RESULTS_POLLER_DELAY_MS` | `1000` | ポーリング間隔（ミリ秒） |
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

- DB スキーマは Flyway（`src/main/resources/db/migration/V1__init_cosm_schema.sql`）で起動時に自動適用されます。
- Actuator の Web 公開は `health` のみに限定し、GKE プローブ向けに `management.endpoint.health.probes.enabled: true` を有効化しています。
- Cloud Storage へのアップロードは、`fake-gcs-server` のリダイレクトホスト不整合を避けるため JSON API v1 Simple Media Upload（`uploadType=media`）を使用します。
- 実行可能 JAR を一意に出力するため、`plain.jar` の生成は無効化（`tasks.named<Jar>("jar") { enabled = false }`）しています。
