# infra/local（ローカル開発環境）

Docker Compose v2 を用いて、COSM のローカル開発に必要な GCP マネージドサービス相当のインフラ基盤を一括起動する環境です。

> [!NOTE]
> デフォルト起動（プロファイル指定なし）ではインフラ基盤のみを起動します。5 アプリケーション（`ingestion-api` / `conversion-worker` / `virus-scan-worker` / `distribution-service` / `web`）を一括ビルド・起動する場合は `--profile app` を指定してください。

## 構成サービスとポート

既存 4 サービスの予約ポート（`3000`, `8080`, `8081`, `8082`）と衝突しないよう、以下のデフォルトポートを割り当てています。

| サービス | 相当する GCP サービス | イメージ | デフォルトポート | 永続化ボリューム |
| :--- | :--- | :--- | :--- | :--- |
| `postgres` | Cloud SQL (PostgreSQL) | `postgres:17-alpine` | `5432` | `cosm_postgres_data` |
| `gcs-emulator` | Cloud Storage (GCS) | `fsouza/fake-gcs-server:1.52.2` | `4443` | `cosm_gcs_data` |
| `pubsub-emulator` | Cloud Pub/Sub | `gcr.io/google.com/cloudsdktool/google-cloud-cli:596.0.2-emulators` | `8085` | なし（メモリ保持） |
| `clamav` | ClamAV (`clamd` 実機ウイルススキャン) | `clamav/clamav:1.5.5` | `3310` | なし（定義 DB 事前同梱・空ボリューム非マウント） |
| `emulator-init` | 初期リソース作成（単発） | `curlimages/curl:8.12.1` | — | — |

> [!TIP]
> `pubsub-emulator` は仕様上インメモリで動作します。コンテナを再作成した場合は `emulator-init` が再度実行される（または手動再実行する）ことで Topic / Subscription をべき等に再作成できます。
> `clamav` は定義 DB 同梱の固定バージョンタグ（非 `*_base`）を `CLAMAV_NO_FRESHCLAMD=true` で起動するため、`/var/lib/clamav` への空ボリュームマウントを行わず、共有 IP での `freshclam` CDN レート制限（HTTP 429）を回避します。`StreamMaxLength` は `CLAMD_STREAM_MAX_LENGTH`（デフォルト `25M`）で設定され、MVP 入稿上限（`10 MiB`）と整合しています。

### アプリケーションサービス（`--profile app` 指定時）

| サービス | 技術スタック | デフォルトポート | 主な接続先・責務（`AGENTS.md` 準拠） |
| :--- | :--- | :--- | :--- |
| `ingestion-api` | Spring Boot 4.x / Java 25 | `8080` | Cloud SQL (PostgreSQL) Write・Quarantine 向け V4 署名付き URL 発行・Cloud Pub/Sub（Flyway 自動適用、GCS 本体直接操作なし） |
| `conversion-worker` | Rust | `8081` | Cloud Storage (Verified)・Cloud Pub/Sub のみ（**DB・Quarantine バケット非接続**） |
| `virus-scan-worker` | Rust | `8083` | Cloud Storage (Quarantine / Verified)・Cloud Pub/Sub・`clamav:3310` のみ（**DB 非接続**） |
| `distribution-service` | Bun / TypeScript | `8082` | Read 専用 Cloud SQL (PostgreSQL)・Cloud Storage (Verified) のみ（`ingestion-api` healthy 後起動） |
| `web` | Next.js (`standalone`) | `3000` | 入稿・状態一覧は `ingestion-api:8080`、画像実体配信は `distribution-service:8082` へ分離接続 |

## 自動作成される初期リソース

`emulator-init`（[scripts/init-emulators.sh](./scripts/init-emulators.sh)）は起動時に以下をべき等（HTTP `200`/`201`/`409` を正常扱い）に自動作成します。

### Cloud Storage (GCS) バケットと通知・CORS 設定
- `cosm-quarantine-local` — Quarantine（隔離用）バケット（`OBJECT_FINALIZE` イベント通知を `cosm-quarantine-events` へ発火）
- `cosm-verified-local` — Verified（本番検証済み）バケット（無限ループ防止のためイベント通知対象外）
- `-public-host localhost:${GCS_PORT:-4443}`: ブラウザ直接 `PUT`（XML API パス形式）のルーティング用。`ingestion-api` 側にも `GCS_PUBLIC_BASE_URL`（デフォルト `http://localhost:${GCS_PORT:-4443}`）を同期して渡します。
- `-cors-headers Content-Type,X-Goog-Content-Length-Range,X-Goog-Meta-Cosm-Object-Id,X-Goog-Meta-Cosm-Job-Id`: ブラウザ直接 `PUT` のプリフライトを許可します。

### Cloud Pub/Sub Topic / Subscription
| 用途 | Topic | Pull Subscription | 主な設定 |
| :--- | :--- | :--- | :--- |
| 変換ジョブ要求（Ingestion API → Conversion Worker） | `cosm-conversion-jobs` | `cosm-conversion-jobs-worker` | `ackDeadlineSeconds=60`, `deadLetterPolicy`（`cosm-conversion-jobs-dlq`, `maxDeliveryAttempts=5`）, `retryPolicy`（`10s`〜`300s`） |
| 変換ジョブ Dead Letter（上限超過・Poison 退避） | `cosm-conversion-jobs-dlq` | `cosm-conversion-jobs-dlq-ingestion` | Ingestion API が購読して未終端ジョブを自動 `failed` 反映 |
| 変換結果通知（Conversion Worker → Ingestion API） | `cosm-conversion-results` | `cosm-conversion-results-ingestion` | デフォルト設定 |
| Quarantine `OBJECT_FINALIZE` 通知（GCS → Virus Scan Worker） | `cosm-quarantine-events` | `cosm-quarantine-events-worker` | `ackDeadlineSeconds=60`, `deadLetterPolicy`（`cosm-quarantine-events-dlq`, `maxDeliveryAttempts=5`）, `retryPolicy`（`10s`〜`300s`） |
| スキャンイベント Dead Letter（上限超過・Poison 退避） | `cosm-quarantine-events-dlq` | `cosm-quarantine-events-dlq-ingestion` | Ingestion API が購読して未終端オブジェクトを自動 `rejected` / `failed` 反映 |
| スキャン結果通知（Virus Scan Worker → Ingestion API） | `cosm-scan-results` | `cosm-scan-results-ingestion` | デフォルト設定 |

`init-emulators.sh` は `deadLetterPolicy` 参照先の未存在（`404`）および未購読 DLQ への転送消失を防ぐため、変換系（`cosm-conversion-jobs` → `cosm-conversion-jobs-dlq` → `cosm-conversion-jobs-dlq-ingestion` → `cosm-conversion-jobs-worker`）およびスキャン系（`cosm-quarantine-events-dlq` → `cosm-quarantine-events-dlq-ingestion` → `cosm-quarantine-events` → `cosm-quarantine-events-worker`）の順で初期化します。既存サブスクリプションが既に存在し `PUT` が `HTTP 409` を返した場合は、REST v1 `PATCH`（`UpdateSubscriptionRequest` + `updateMask`）でポリシーを冪等に同期します（エミュレータ側で `PATCH` が非対応ステータスを返した場合は `GET` 差分確認のうえ不一致時のみ再作成フォールバックを実行）。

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

### 起動（インフラ基盤のみ）

```bash
docker compose -f infra/local/compose.yaml up -d
docker compose -f infra/local/compose.yaml logs -f emulator-init
docker compose -f infra/local/compose.yaml ps -a
```

`emulator-init` のログに `All emulator resources are initialized.` が出力され、`ps -a` で `postgres`・`pubsub-emulator`・`clamav` が `healthy`、`gcs-emulator` が `running`、`emulator-init` が `exited (0)` になっていれば起動完了です。

### 起動（インフラ基盤 + 5 サービス一括 E2E 環境）

```bash
docker compose -f infra/local/compose.yaml --profile app up -d --build
docker compose -f infra/local/compose.yaml --profile app ps -a
```

- Web UI: `http://localhost:3000/`（ヘルスチェック: `/api/health`）
- Ingestion API: `http://localhost:8080/actuator/health`
- Conversion Worker: `http://localhost:8081/health`
- Virus Scan Worker: `http://localhost:8083/health`
- Distribution Service: `http://localhost:8082/health`

停止・削除時も `--profile app` を付けて実行します。

```bash
# 停止（データ保持）
docker compose -f infra/local/compose.yaml --profile app down

# 完全リセット（ボリューム削除）
docker compose -f infra/local/compose.yaml --profile app down -v
```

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

- 専用の Compose プロジェクト名（デフォルト: `cosm-local-smoke-<pid>`）と非衝突のデフォルトポート（`15432` / `14443` / `18085` / `13310`）で起動し、ローカルの `infra/local/.env` カスタマイズや既存 `cosm-local` 環境に影響を与えません。
- 成功・失敗にかかわらず終了時に `docker compose down -v --remove-orphans` を実行してテスト用コンテナ・ボリュームを削除します。失敗時は削除前に `ps -a` とコンテナログを標準エラー出力へダンプします。

### 上書き可能な環境変数

| 環境変数 | デフォルト値 | 用途 |
| :--- | :--- | :--- |
| `SMOKE_COMPOSE_PROJECT_NAME` | `cosm-local-smoke-<pid>` | 隔離テスト用 Compose プロジェクト名 |
| `SMOKE_POSTGRES_PORT` | `15432` | テスト用 PostgreSQL ホスト公開ポート |
| `SMOKE_GCS_PORT` | `14443` | テスト用 Cloud Storage エミュレータ公開ポート |
| `SMOKE_PUBSUB_PORT` | `18085` | テスト用 Cloud Pub/Sub エミュレータ公開ポート |
| `SMOKE_CLAMD_PORT` | `13310` | テスト用 ClamAV (`clamd`) ホスト公開ポート |
| `SMOKE_WAIT_TIMEOUT_SECONDS` | `180` | 起動・ヘルスチェック待機タイムアウト（秒） |

### 主な検証項目

1. `docker compose config -q` による Compose 定義構文チェック
2. コンテナ起動・`postgres` / `pubsub-emulator` / `clamav` の `healthy` 到達・`emulator-init` の正常終了（exit `0`）
3. `emulator-init` 再実行による初期化べき等性（HTTP `409` 許容・exit `0`）
4. PostgreSQL クエリ疎通（`SELECT 1` の結果が `1`）
5. Cloud Storage エミュレータ（共通スクリプト [scripts/smoke-checks.sh](./scripts/smoke-checks.sh)）: 初期 2 バケット存在確認、アップロード（POST）→ ダウンロード内容一致（GET）→ 削除（DELETE）→ 削除後 HTTP `404` 確認、および署名付き直接 `PUT` 用 CORS プリフライト確認
6. ClamAV (`clamd`) 疎通: TCP `3310` への `PING` -> `PONG` 応答確認
7. Cloud Pub/Sub エミュレータ（共通スクリプト [scripts/smoke-checks.sh](./scripts/smoke-checks.sh)）: 初期 6 Topic / 6 Subscription 存在確認、`cosm-conversion-jobs-worker` および `cosm-quarantine-events-worker` の `ackDeadlineSeconds=60` / `deadLetterPolicy` 設定確認および `409 Conflict` 時の冪等ポリシー同期確認、全 6 系統の Publish → Pull 内容一致 → Acknowledge → 再 Pull 空キュー確認
8. Quarantine 限定 `OBJECT_FINALIZE` 通知検証: Quarantine バケットへの XML API `PUT` で `cosm-quarantine-events` に `OBJECT_FINALIZE` が配信されること、`DELETE` および Verified バケットへの `PUT` では通知が発火しないこと
9. ホスト公開ポート到達性（PostgreSQL ポートバインド、Cloud Storage / Cloud Pub/Sub HTTP エンドポイント、`clamd` 公開ポート疎通）

## 5 サービス横断 E2E 自動スモークテスト（`--profile app`）

インフラ基盤 + 5 サービスを隔離プロジェクト（デフォルト: `cosm-local-e2e-<pid>`、非衝突ポート `25432` / `24443` / `28085` / `23310` / `28080` / `28081` / `28082` / `28083` / `23000`）で一括起動し、`clamav`・`virus-scan-worker` を含む全サービスの `healthy` 到達・`/health` 応答確認、旧マルチパート廃止（`405`）・Read 専用防御（`405`）に加え、① 正常 PNG（`640x480`）の署名付き URL 直接 `PUT` → 実機 `clamd` Clean 判定 → Quarantine 削除 & Verified 移動 → サムネイル変換 → Distribution Service / Web UI プロキシ `200 OK` 配信、② メモリ上動的生成 68 バイト EICAR（ファイル書き出しなし）の直接 `PUT` → 実機 `clamd` Infected 検知 → Quarantine 即時削除 & Verified 不在 → `rejected` / `failed` 収束 → 配信 `404` 遮断、の両シナリオを自動検証します。終了時は成否にかかわらず `--profile app down -v --remove-orphans --rmi local`（`E2E_NO_BUILD=1` 指定時は `--rmi local` 省略）でクリーンアップします。

GitHub Actions CI（[`.github/workflows/ci.yml`](../../.github/workflows/ci.yml) の `e2e-smoke` ジョブ）でも、5 サービス（`apps/web`, `services/ingestion-api`, `services/conversion-worker`, `services/virus-scan-worker`, `services/distribution-service`）・`infra/local/**`・CI 定義（`.github/workflows/ci.yml`, `.github/actions/**`）の変更を含む PR・`main` への push・手動実行（`workflow_dispatch`）時に、各サービス検証および `infra-local` ジョブの完了（成功またはスキップ）後に段階実行されます。CI 上では `E2E_COMPOSE_PROJECT_NAME=cosm-local-e2e-ci` を固定し、Buildx GitHub Actions キャッシュ（`type=gha,scope=<service>`）から 5 サービスのイメージをロードしたうえで、`E2E_NO_BUILD=1`（`--no-build` 明示）で `sh infra/local/scripts/e2e-smoke-test.sh` を実行します（ドキュメントのみの変更 PR ではスキップされます）。

### 実行コマンド

Linux / macOS / CI / Git Bash:

```bash
sh infra/local/scripts/e2e-smoke-test.sh
```

Windows PowerShell 7+:

```powershell
pwsh -File infra/local/scripts/e2e-smoke-test.ps1
```

Windows PowerShell 5.1:

```powershell
powershell -ExecutionPolicy Bypass -File infra/local/scripts/e2e-smoke-test.ps1
```

ビルド済みイメージを再利用して高速実行したい場合は `E2E_NO_BUILD=1` を指定できます（`docker compose up -d --no-build` を明示適用し、指定した `E2E_COMPOSE_PROJECT_NAME` に対応する事前ビルド済みイメージが存在しない場合は暗黙ビルドを行わず即座に失敗します）。

| 環境変数 | デフォルト値 | 用途 |
| :--- | :--- | :--- |
| `E2E_COMPOSE_PROJECT_NAME` | `cosm-local-e2e-<pid>` | 隔離 E2E 用 Compose プロジェクト名 |
| `E2E_POSTGRES_PORT` / `E2E_GCS_PORT` / `E2E_PUBSUB_PORT` / `E2E_CLAMD_PORT` | `25432` / `24443` / `28085` / `23310` | インフラ公開ポート |
| `E2E_INGESTION_API_PORT` / `E2E_CONVERSION_WORKER_PORT` / `E2E_DISTRIBUTION_SERVICE_PORT` / `E2E_VIRUS_SCAN_WORKER_PORT` / `E2E_WEB_PORT` | `28080` / `28081` / `28082` / `28083` / `23000` | 各アプリ公開ポート |
| `E2E_WAIT_TIMEOUT_SECONDS` | `180` | 起動・ヘルスチェック待機タイムアウト（秒） |
| `E2E_NO_BUILD` | `0` | `1` 指定時は `up -d --no-build` を実行し、終了時の `--rmi local` を省略 |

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

### 4. ClamAV (`clamd`) と Quarantine `OBJECT_FINALIZE` 通知

```bash
# clamd 疎通確認（PONG が返ること）
printf 'PING\n' | nc -w 5 localhost 3310

# Quarantine バケットへの署名付き XML API PUT（OBJECT_FINALIZE が発火）
# ※ fake-gcs-server は暗号署名検証をスキップしますが、signedUpload ルート選択に X-Goog-Algorithm クエリが必須です
curl -fsS -X PUT \
  -H "Content-Type: image/png" \
  --data "quarantine test" \
  "http://localhost:4443/cosm-quarantine-local/smoke/manual.png?X-Goog-Algorithm=GOOG4-RSA-SHA256"

# Quarantine イベントの Pull
curl -fsS -X POST \
  -H "Content-Type: application/json" \
  -d '{"maxMessages":1,"returnImmediately":true}' \
  "http://localhost:8085/v1/projects/cosm-local/subscriptions/cosm-quarantine-events-worker:pull"
```

## アプリケーション接続先リファレンス（#7 向け）

| 接続先 | ホスト起動時のエンドポイント | 同一 Compose ネットワーク内 |
| :--- | :--- | :--- |
| PostgreSQL (`cosm` / `cosm`) | `postgresql://cosm:cosm_local_dev@localhost:5432/cosm` | `postgresql://cosm:cosm_local_dev@postgres:5432/cosm` |
| Cloud Storage エミュレータ | `STORAGE_EMULATOR_HOST=http://localhost:4443` | `STORAGE_EMULATOR_HOST=http://gcs-emulator:4443` |
| Cloud Pub/Sub エミュレータ | `PUBSUB_EMULATOR_HOST=localhost:8085` | `PUBSUB_EMULATOR_HOST=pubsub-emulator:8085` |
| ClamAV (`clamd`) | `CLAMD_HOST=localhost`, `CLAMD_PORT=3310` | `CLAMD_HOST=clamav`, `CLAMD_PORT=3310` |
| GCP プロジェクト ID | `GCP_PROJECT_ID=cosm-local` | `GCP_PROJECT_ID=cosm-local` |

- `Ingestion API` (Spring Boot) は Write 窓口として PostgreSQL・Cloud Pub/Sub に接続し、Quarantine 向け V4 署名付き URL を発行します（Cloud Storage オブジェクトへの直接 Read/Write なし）。
- `Virus Scan Worker` (Rust) は DB へ直接接続せず、Cloud Storage（Quarantine Read/Delete・Verified Create/Read）・Cloud Pub/Sub・ClamAV (`clamd:3310`) のみ利用します。
- `Conversion Worker` (Rust) は DB・Quarantine バケットへ直接接続せず、Cloud Storage（Verified）と Cloud Pub/Sub のみ利用します。
- `Distribution Service` (Bun) は Read 専用として、`cosm-verified-local` バケットおよび DB Read 経路のみを利用します。

## トラブルシューティング

- **ポートが競合する場合**: `infra/local/.env` で `POSTGRES_PORT` / `GCS_PORT` / `PUBSUB_PORT` / `CLAMD_PORT` を変更し（`GCS_PORT` 変更時は `GCS_PUBLIC_BASE_URL` のポートも合わせて変更）、再起動してください。
- **Windows で `init-emulators.sh` がエラーになる場合**: 改行コードが CRLF になっていないか確認し、LF に保ってください。`compose.yaml` は `entrypoint: ["sh", "/scripts/init-emulators.sh"]` としているため、実行権限差異は回避されます。
- **`fake-gcs-server` の起動待機がタイムアウトする場合**: `docker compose -f infra/local/compose.yaml logs gcs-emulator` でエラー内容を確認してください。
