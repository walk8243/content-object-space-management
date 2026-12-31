# COSM Conversion Worker (`services/conversion-worker`)

Rust 1.93（Edition 2024）/ Cargo で構築した COSM の非同期メディア変換ワーカーです。

- アーキテクチャ方針上、DB（Cloud SQL: PostgreSQL）へは一切直接接続・書き込みません。
- Quarantine バケット設定も保持せず、本番（Verified）バケットのみを参照・書き込みます。
- Cloud Pub/Sub の `cosm-conversion-jobs-worker` Subscription から変換ジョブを Pull し、Cloud Storage から元画像を取得して `thumbnail_png`（長辺最大 `320px`・アスペクト比維持・拡大なしの PNG）を `uploadType=multipart`（文字列カスタムメタデータ付き）で保存し、結果イベント（`processing` / `ready` / `failed`）を `cosm-conversion-results` Topic へ Publish したうえで元ジョブを Acknowledge します。
- ジョブ実行中は定期 `modifyAckDeadline` ハートビートで Lease を自動延長し、Ack / Nack 送信前に必ずハートビートを停止・待機して競合を防ぎます。
- DB 非依存の 2 層べき等性制御（プロセス内実行中 `job_id` 排他ガード＋Cloud Storage 出力先オブジェクトメタデータ事前確認による再変換スキップ）を備えています。
- 変換処理は `tokio::task::spawn_blocking` で実行し、GKE Liveness / Readiness プローブ向けの `GET /health` をブロックしません。

## 環境変数

| 変数名 | デフォルト値 | 説明 |
| :--- | :--- | :--- |
| `HOST` | `0.0.0.0` | バインドする IP アドレス |
| `PORT` | `8081` | 待受ポート番号（Ingestion API の `8080` と非衝突） |
| `RUST_LOG` | `info` | `tracing-subscriber` のログレベルフィルタ |
| `GCP_PROJECT_ID` | `cosm-local` | Cloud Pub/Sub プロジェクト ID |
| `STORAGE_EMULATOR_HOST` | `https://storage.googleapis.com` | Cloud Storage エンドポイント（エミュレータ例: `http://localhost:4443`） |
| `GCS_BUCKET_VERIFIED` | `cosm-verified-local` | 本番（Verified）バケット名 |
| `PUBSUB_EMULATOR_HOST` | `https://pubsub.googleapis.com` | Cloud Pub/Sub エンドポイント（エミュレータ例: `localhost:8085`） |
| `PUBSUB_SUBSCRIPTION_CONVERSION_JOBS` | `cosm-conversion-jobs-worker` | 変換ジョブ要求 Subscription 名 |
| `PUBSUB_TOPIC_CONVERSION_RESULTS` | `cosm-conversion-results` | 変換結果通知 Topic 名 |
| `WORKER_POLL_INTERVAL_MS` | `1000` | 空キュー時のポーリング間隔（ミリ秒） |
| `WORKER_LEASE_EXTENSION_SECS` | `60` | 延長時の Ack Deadline 秒数（`10`〜`600`） |
| `WORKER_LEASE_RENEW_INTERVAL_SECS` | `20` | `modifyAckDeadline` ハートビート周期（`renew * 3 <= lease`） |
| `WORKER_MODIFY_DEADLINE_TIMEOUT_SECS` | `10` | `modifyAckDeadline` 専用 HTTP タイムアウト（`< renew`） |
| `WORKER_MAX_LEASE_DURATION_SECS` | `1800` | 1 ジョブの最大処理許容時間（`>= lease`、超過時は中断＋Nack） |
| `WORKER_SHUTDOWN_GRACE_SECS` | `20` | `SIGTERM` 受信時の完了待機猶予（超過時は短タイムアウト Nack） |
| `WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK` | `10` | ローカルエミュレータ等で DLQ 転送が効かない場合の安全弁（`deliveryAttempt > 値` で発動、`0` で無効） |
| `WORKER_ENABLED` | `true` | ワーカーポーリングループの有効/無効 |

起動時には Lease 設定の不変条件（`10 <= lease <= 600`、`renew * 3 <= lease`、`http_timeout < renew`、`max_lease >= lease`）をバリデーションします。

## サムネイル変換仕様（`thumbnail_png`）

- 入力形式: JPEG / PNG / WebP（マジックバイト判定、メモリ割り当て上限 `256 MiB`・最大辺 `16,384px`）
- 出力形式: PNG（`Content-Type: image/png`、`uploadType=multipart` で `cosmJobId` / `cosmWidth` / `cosmHeight` / `cosmOutputFilename` / `cosmTotalSizeBytes` を文字列カスタムメタデータとして保存）
- リサイズ: 長辺が `maxLongEdge`（デフォルト `320px`）を超える場合のみアスペクト比を維持して縮小（`Lanczos3`）。`maxLongEdge` 以下の画像は拡大しません。
- べき等性・開始通知:
  - プロセス内重複 `job_id` 受信時は誤 Ack や即時 Nack スピンをせずスキップ
  - Cloud Storage 出力先オブジェクト（`targetObjectKey`）が既に存在し `metadata.cosmJobId == jobId` の場合は再変換・`processing` 通知をスキップし、`ready` イベントを再送して Ack（`cosmJobId` 欠損時は通常変換で上書き）
  - 未出力確認後に `status: "processing"` をベストエフォート発行（失敗時は警告ログのみで変換継続）
- エラー分類:
  - ① 恒久エラー（非対応 `targetType`・不正パス・GCS `404`/`4xx`・破損画像・非対応画像形式）: `status: "failed"` を Publish 成功後に Ack
  - ② 一時障害（GCS `408`/`429`/`5xx`/通信エラー、結果 Publish 失敗、タスク panic、最大リース超過、`SIGTERM` 猶予超過）: ハートビート停止・待機後に明示的 Nack（`ackDeadlineSeconds = 0`）しリトライ/DLQ へ委譲（`deliveryAttempt > WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK` の安全弁発動時、パース可能ジョブは `failed` Publish 成功時のみ Ack）
  - ③ Poison メッセージ（デコード不能・JSON パース不能・必須 ID 欠落）: 即時無言 Ack 破棄せず警告ログ出力＋明示的 Nack で DLQ へ誘導（安全弁超過時のみ `ERROR` ログ出力後に Ack）
  - Pub/Sub 未接続時: 指数バックオフ（1s〜最大 30s）で待機し、`GET /health` は HTTP 200 を維持

## ローカル品質チェック・ビルド

```powershell
cd services/conversion-worker
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --release --locked
```

## Docker ビルド・起動確認

```powershell
docker build -t cosm-conversion-worker:dev services/conversion-worker

# 単体ヘルスチェック（Pub/Sub 未接続でも起動維持）
docker run -d --rm --name cosm-conversion-worker-test -p 8081:8081 cosm-conversion-worker:dev
curl.exe http://localhost:8081/health
docker stop cosm-conversion-worker-test

# infra/local ネットワークと接続して起動する例
docker run -d --rm --name cosm-conversion-worker-test `
  --network cosm-local_default `
  -p 8081:8081 `
  -e STORAGE_EMULATOR_HOST=http://gcs-emulator:4443 `
  -e PUBSUB_EMULATOR_HOST=pubsub-emulator:8085 `
  -e GCP_PROJECT_ID=cosm-local `
  cosm-conversion-worker:dev
```
