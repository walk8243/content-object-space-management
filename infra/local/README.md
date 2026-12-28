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
| `pubsub-emulator` | Cloud Pub/Sub | `gcr.io/google.com/cloudsdktool/google-cloud-cli:596.0.2-emulators` | `8085` | なし（メモリ保持） |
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

## 自動スモークテスト

既存のローカル開発環境（`cosm-local`）のコンテナ・ボリュームを破壊せずに、`infra/local/` の起動・初期化べき等性・各サービス疎通を一括検証するスモークテストスクリプトを提供しています（Docker / Docker Compose v2 のみ前提、追加ランタイム不要）。

GitHub Actions CI（[`.github/workflows/ci.yml`](../../.github/workflows/ci.yml) の `infra-local` ジョブ）でも、`infra/local/**` または `ci.yml` の変更を含む PR・`main` への push・手動実行（`workflow_dispatch`）時に、`ShellCheck`・`docker compose config -q` とあわせて `sh infra/local/scripts/smoke-test.sh` が自動実行されます。

### 実行コマンド

リポジトリルートから実行します。

Linux / macOS / CI / Git Bash:

```bash
sh infra/local/scripts/smoke-test.sh
```

Windows PowerShell 7+:

```powershell
pwsh -File infra/local/scripts/smoke-test.ps1
```

Windows PowerShell 5.1:

```powershell
powershell -ExecutionPolicy Bypass -File infra/local/scripts/smoke-test.ps1
```

### 隔離動作と自動クリーンアップ

- 専用の Compose プロジェクト名（デフォルト: `cosm-local-smoke-<pid>`）と非衝突のデフォルトポート（`15432` / `14443` / `18085`）で起動し、ローカルの `infra/local/.env` カスタマイズや既存 `cosm-local` 環境に影響を与えません。
- 成功・失敗にかかわらず終了時に `docker compose down -v --remove-orphans` を実行してテスト用コンテナ・ボリュームを削除します。失敗時は削除前に `ps -a` とコンテナログを標準エラー出力へダンプします。

### 上書き可能な環境変数

| 環境変数 | デフォルト値 | 用途 |
| :--- | :--- | :--- |
| `SMOKE_COMPOSE_PROJECT_NAME` | `cosm-local-smoke-<pid>` | 隔離テスト用 Compose プロジェクト名 |
| `SMOKE_POSTGRES_PORT` | `15432` | テスト用 PostgreSQL ホスト公開ポート |
| `SMOKE_GCS_PORT` | `14443` | テスト用 Cloud Storage エミュレータ公開ポート |
| `SMOKE_PUBSUB_PORT` | `18085` | テスト用 Cloud Pub/Sub エミュレータ公開ポート |
| `SMOKE_WAIT_TIMEOUT_SECONDS` | `90` | 起動・ヘルスチェック待機タイムアウト（秒） |

### 主な検証項目

1. `docker compose config -q` による Compose 定義構文チェック
2. コンテナ起動・`postgres` / `pubsub-emulator` の `healthy` 到達・`emulator-init` の正常終了（exit `0`）
3. `emulator-init` 再実行による初期化べき等性（HTTP `409` 許容・exit `0`）
4. PostgreSQL クエリ疎通（`SELECT 1` の結果が `1`）
5. Cloud Storage エミュレータ（共通スクリプト [scripts/smoke-checks.sh](./scripts/smoke-checks.sh)）: 初期 2 バケット存在確認、アップロード（POST）→ ダウンロード内容一致（GET）→ 削除（DELETE）→ 削除後 HTTP `404` 確認
6. Cloud Pub/Sub エミュレータ（共通スクリプト [scripts/smoke-checks.sh](./scripts/smoke-checks.sh)）: 初期 2 Topic / 2 Subscription 存在確認、両系統（`cosm-conversion-jobs` / `cosm-conversion-results`）の Publish → Pull 内容一致 → Acknowledge → 再 Pull 空キュー確認
7. ホスト公開ポート到達性（PostgreSQL ポートバインド、Cloud Storage / Cloud Pub/Sub HTTP エンドポイント疎通）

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
