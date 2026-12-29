# COSM Conversion Worker (`services/conversion-worker`)

Rust 1.93（Edition 2024）/ Cargo で構築した COSM の非同期メディア変換ワーカーです。

- アーキテクチャ方針上、DB（Cloud SQL: PostgreSQL）へは一切直接接続・書き込みません。
- Quarantine バケット設定も保持せず、本番（Verified）バケットのみを参照・書き込みます。
- Cloud Pub/Sub の `cosm-conversion-jobs-worker` Subscription から変換ジョブを Pull し、Cloud Storage から元画像を取得して `thumbnail_png`（長辺最大 `320px`・アスペクト比維持・拡大なしの PNG）を生成・保存し、結果イベント（`ready` / `failed`）を `cosm-conversion-results` Topic へ Publish したうえで元ジョブを Acknowledge します。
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
| `WORKER_ENABLED` | `true` | ワーカーポーリングループの有効/無効 |

## サムネイル変換仕様（`thumbnail_png`）

- 入力形式: JPEG / PNG / WebP（マジックバイト判定、メモリ割り当て上限 `256 MiB`・最大辺 `16,384px`）
- 出力形式: PNG（`Content-Type: image/png`）
- リサイズ: 長辺が `maxLongEdge`（デフォルト `320px`）を超える場合のみアスペクト比を維持して縮小（`Lanczos3`）。`maxLongEdge` 以下の画像は拡大しません。
- エラー分類:
  - デコード不能・ID 欠落の毒メッセージ: WARN ログ出力後に破棄 Acknowledge
  - 確定的な変換エラー（非対応 `targetType`・不正パス・`404`・破損画像・非対応画像形式）: `status: "failed"` を Publish 後に Acknowledge
  - 一時的なインフラ障害（GCS `429`/`5xx`/通信エラー、結果 Publish 失敗）: Acknowledge せず再配信に委ねる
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
