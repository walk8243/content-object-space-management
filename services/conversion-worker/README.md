# COSM Conversion Worker (`services/conversion-worker`)

Rust 1.93（Edition 2024）/ Cargo で構築した COSM の非同期メディア変換ワーカーです。

- アーキテクチャ方針上、DB（Cloud SQL: PostgreSQL）へは直接書き込みません。
- 現在は最小ひな形として、構造化起動・終了ログ、SIGINT / SIGTERM グレースフルシャットダウン、および GKE Liveness / Readiness プローブ向けの軽量 HTTP エンドポイント（`GET /health`）を提供します。

## 環境変数

| 変数名 | デフォルト値 | 説明 |
| :--- | :--- | :--- |
| `HOST` | `0.0.0.0` | バインドする IP アドレス |
| `PORT` | `8081` | 待受ポート番号（Ingestion API の `8080` と非衝突） |
| `RUST_LOG` | `info` | `tracing-subscriber` のログレベルフィルタ |

## ローカル品質チェック・ビルド

```powershell
cd services/conversion-worker
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

## Docker ビルド・起動確認

```powershell
docker build -t cosm-conversion-worker:dev services/conversion-worker
docker run -d --rm --name cosm-conversion-worker-test -p 8081:8081 cosm-conversion-worker:dev
curl http://localhost:8081/health
docker logs cosm-conversion-worker-test
docker stop cosm-conversion-worker-test
```
