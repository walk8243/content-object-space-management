# infra/local（ローカル開発環境）

Docker Compose v2 を用いて、COSM のローカル開発に必要な GCP マネージドサービス相当のインフラ基盤を一括起動する環境です。

> [!NOTE]
> アプリケーション本体（Web UI / Ingestion API / Conversion Worker / Distribution Service）はこの Compose 定義に含めていません。各サービスはホスト側で起動するか、後続の Issue（#7）で必要に応じて統合します。

## 構成サービスとポート

既存 4 サービスの予約ポート（`3000`, `8080`, `8081`, `8082`）と衝突しないよう、以下のデフォルトポートを割り当てています。

| サービス | 相当する GCP サービス | イメージ | デフォルトポート | 永続化ボリューム |
| :--- | :--- | :--- | :--- | :--- |
| `postgres` | Cloud SQL (PostgreSQL) | `postgres:17-alpine` | `5432` | `cosm_postgres_data` |
| `gcs-emulator` | Cloud Storage (GCS) | `fsouza/fake-gcs-server:1.52.2` | `4443` | `cosm_gcs_data` |
| `pubsub-emulator` | Cloud Pub/Sub | `gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators` | `8085` | なし（メモリ保持） |
| `emulator-init` | 初期リソース作成（単発） | `curlimages/curl:8.12.1` | — | — |

> [!TIP]
> `pubsub-emulator` は仕様上インメモリで動作します。コンテナを再作成した場合は `emulator-init` が再度実行される（または手動再実行する）ことで Topic / Subscription をべき等に再作成できます。

## 自動作成される初期リソース

`emulator-init`（[scripts/init-emulators.sh](./scripts/init-emulators.sh)）は起動時に以下をべき等（HTTP `200`/`201`/`409` を正常扱い）に自動作成します。

### Cloud Storage (GCS) バケット
- `cosm-quarantine-local` — Quarantine（隔離用）バケット
- `cosm-verified-local` — Verified（本番検証済み）バケット

### Cloud Pub/Sub Topic / Subscription
| 用途 | Topic | Pull Subscription |
| :--- | :--- | :--- |
| 変換ジョブ要求（Ingestion API → Conversion Worker） | `cosm-conversion-jobs` | `cosm-conversion-jobs-worker` |
| 変換結果通知（Conversion Worker → Ingestion API） | `cosm-conversion-results` | `cosm-conversion-results-ingestion` |

## 前提条件

- Docker および Docker Compose v2 がインストール・起動されていること

## 環境変数（任意）

`.env` を作成しなくてもデフォルト値で起動できます。ポート番号や認証情報・リソース名を変更したい場合は、`.env.example` をコピーして編集してください（`.env` は `.gitignore` 対象です）。

```bash
cp infra/local/.env.example infra/local/.env
```

PowerShell:

```powershell
Copy-Item infra/local/.env.example infra/local/.env
```

## 基本操作

リポジトリルートから実行する例です。

### 起動

```bash
docker compose -f infra/local/compose.yaml up -d
docker compose -f infra/local/compose.yaml logs -f emulator-init
docker compose -f infra/local/compose.yaml ps -a
```

`emulator-init` のログに `All emulator resources are initialized.` が出力され、`ps -a` で `postgres` と `pubsub-emulator` が `healthy`、`gcs-emulator` が `running`、`emulator-init` が `exited (0)` になっていれば起動完了です。

### 初期化のべき等性確認（再実行）

```bash
docker compose -f infra/local/compose.yaml run --rm emulator-init
```

既存リソースに対して HTTP `409` を正常扱いし、終了コード `0` で完了します。

### 停止（データ保持）

```bash
docker compose -f infra/local/compose.yaml down
```

### 完全リセット（ボリューム削除）

```bash
docker compose -f infra/local/compose.yaml down -v
```

## 疎通確認手順

※ 以下の HTTP 例は bash 向けです。Windows PowerShell では `curl` が `Invoke-WebRequest` のエイリアスになっているため、`curl.exe` を使用し、行継続記号 `\` を除いて 1 行で実行してください（PowerShell 5.1 では JSON 内の `"` を `\"` でエスケープするか PowerShell 7 以降を使用してください）。

### 1. PostgreSQL（Cloud SQL 相当）

```bash
docker compose -f infra/local/compose.yaml exec -T postgres psql -U cosm -d cosm -c "SELECT 1;"
```

`1` が返れば接続成功です。

### 2. Cloud Storage (GCS) エミュレータ

バケット一覧取得（`cosm-quarantine-local` と `cosm-verified-local` が含まれること）:

```bash
curl -fsS "http://localhost:4443/storage/v1/b?project=cosm-local"
```

オブジェクトのアップロード（POST）→ 取得（GET）→ 削除（DELETE）:

```bash
# Upload (JSON API media upload)
curl -fsS -X POST \
  -H "Content-Type: text/plain" \
  --data "hello cosm" \
  "http://localhost:4443/upload/storage/v1/b/cosm-verified-local/o?uploadType=media&name=smoke/test.txt"

# Download
curl -fsS "http://localhost:4443/storage/v1/b/cosm-verified-local/o/smoke%2Ftest.txt?alt=media"

# Delete
curl -fsS -X DELETE "http://localhost:4443/storage/v1/b/cosm-verified-local/o/smoke%2Ftest.txt"
```

### 3. Cloud Pub/Sub エミュレータ

Topic / Subscription 一覧取得:

```bash
curl -fsS "http://localhost:8085/v1/projects/cosm-local/topics"
curl -fsS "http://localhost:8085/v1/projects/cosm-local/subscriptions"
```

Publish → Pull → Acknowledge の疎通確認（例: `"hello"` を Base64 エンコードした `aGVsbG8=` を送信）:

```bash
# Publish
curl -fsS -X POST \
  -H "Content-Type: application/json" \
  -d '{"messages":[{"data":"aGVsbG8="}]}' \
  "http://localhost:8085/v1/projects/cosm-local/topics/cosm-conversion-jobs:publish"

# Pull（レスポンスの ackId を確認）
curl -fsS -X POST \
  -H "Content-Type: application/json" \
  -d '{"maxMessages":1,"returnImmediately":true}' \
  "http://localhost:8085/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-worker:pull"

# Acknowledge（<ACK_ID> を Pull 応答の値に置換）
curl -fsS -X POST \
  -H "Content-Type: application/json" \
  -d '{"ackIds":["<ACK_ID>"]}' \
  "http://localhost:8085/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-worker:acknowledge"
```

## アプリケーション接続先リファレンス（#7 向け）

| 接続先 | ホスト起動時のエンドポイント | 同一 Compose ネットワーク内 |
| :--- | :--- | :--- |
| PostgreSQL (`cosm` / `cosm`) | `postgresql://cosm:cosm_local_dev@localhost:5432/cosm` | `postgresql://cosm:cosm_local_dev@postgres:5432/cosm` |
| Cloud Storage エミュレータ | `STORAGE_EMULATOR_HOST=http://localhost:4443` | `STORAGE_EMULATOR_HOST=http://gcs-emulator:4443` |
| Cloud Pub/Sub エミュレータ | `PUBSUB_EMULATOR_HOST=localhost:8085` | `PUBSUB_EMULATOR_HOST=pubsub-emulator:8085` |
| GCP プロジェクト ID | `GCP_PROJECT_ID=cosm-local` | `GCP_PROJECT_ID=cosm-local` |

- `Ingestion API` (Spring Boot) は Write 窓口として PostgreSQL・Cloud Storage・Cloud Pub/Sub に接続します。
- `Conversion Worker` (Rust) は DB へ直接接続せず、Cloud Storage と Cloud Pub/Sub のみ利用します。
- `Distribution Service` (Bun) は Read 専用として、`cosm-verified-local` バケットおよび DB Read 経路のみを利用します。

## トラブルシューティング

- **ポートが競合する場合**: `infra/local/.env` で `POSTGRES_PORT` / `GCS_PORT` / `PUBSUB_PORT` を変更し、再起動してください。
- **Windows で `init-emulators.sh` がエラーになる場合**: 改行コードが CRLF になっていないか確認し、LF に保ってください。`compose.yaml` は `entrypoint: ["sh", "/scripts/init-emulators.sh"]` としているため、実行権限差異は回避されます。
- **`fake-gcs-server` の起動待機がタイムアウトする場合**: `docker compose -f infra/local/compose.yaml logs gcs-emulator` でエラー内容を確認してください。
