# COSM Virus Scan Worker (`services/virus-scan-worker`)

Rust 1.93（Edition 2024）/ Cargo で構築した COSM の非同期ウイルススキャンワーカーです。設計の正本は [ADR 0003](../../docs/adr/0003-signed-url-quarantine-virus-scan.md) および [ADR 0002](../../docs/adr/0002-conversion-worker-reliability-lease-idempotency-dlq.md) を参照してください。

- アーキテクチャ方針上、DB（Cloud SQL: PostgreSQL）へは一切直接接続・書き込みません。
- Cloud Pub/Sub の `cosm-quarantine-events-worker` Subscription から `OBJECT_FINALIZE` 通知を Pull し、Lease ハートビート（`modifyAckDeadline`）を維持しながら実機 ClamAV（`clamd` TCP `3310` `zINSTREAM\0`）へ単一パスでチャンクストリーミングスキャン＆先頭 12 バイトのマジックバイト形式検証を行います。
- Clean 時のみ Cloud Storage JSON API v1 `rewriteTo`（`done == true` までトークン反復、カスタムメタデータ `cosmJobId` / `cosmScanStatus="clean"` を付与し必要時は `PATCH` 補完）で本番（Verified）バケットの同一キーへ昇格させたうえで Quarantine から冪等 `DELETE` し、`cosm-scan-results` へ結果イベントを Publish → Ack します。
- Infected および恒久拒否エラー時は Verified バケットへ一切書き込まず Quarantine から即時物理 `DELETE` し、結果イベントを Publish → Ack します。
- 一時障害（`clamd` 接続断・タイムアウト・`ERROR`、GCS `408`/`429`/`5xx`、結果 Publish 失敗、最大リース超過、`SIGTERM` 猶予超過）時は Quarantine を保持したまま明示的 Nack（`ackDeadlineSeconds = 0`）し、リトライ / DLQ へ委譲します。

## 環境変数

| 変数名 | デフォルト値 | 説明 |
| :--- | :--- | :--- |
| `HOST` | `0.0.0.0` | バインドする IP アドレス |
| `PORT` | `8083` | 待受ポート番号（`GET /health` 用） |
| `RUST_LOG` | `info` | `tracing-subscriber` のログレベルフィルタ |
| `GCP_PROJECT_ID` | `cosm-local` | Cloud Pub/Sub プロジェクト ID |
| `STORAGE_EMULATOR_HOST` | `https://storage.googleapis.com` | Cloud Storage エンドポイント（エミュレータ例: `http://localhost:4443`） |
| `GCS_BUCKET_QUARANTINE` | `cosm-quarantine-local` | 隔離（Quarantine）バケット名 |
| `GCS_BUCKET_VERIFIED` | `cosm-verified-local` | 本番（Verified）バケット名（Quarantine と同一値不可） |
| `PUBSUB_EMULATOR_HOST` | `https://pubsub.googleapis.com` | Cloud Pub/Sub エンドポイント（エミュレータ例: `localhost:8085`） |
| `PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS` | `cosm-quarantine-events-worker` | Quarantine 作成イベント Subscription 名 |
| `PUBSUB_TOPIC_SCAN_RESULTS` | `cosm-scan-results` | スキャン結果通知 Topic 名 |
| `CLAMD_HOST` | `clamav` | ClamAV `clamd` ホスト名 |
| `CLAMD_PORT` | `3310` | ClamAV `clamd` TCP ポート（`1`〜`65535`） |
| `CLAMD_TIMEOUT_SECS` | `60` | 1 スキャンの TCP 接続・転送・応答タイムアウト秒数 |
| `WORKER_MAX_SCAN_SIZE_BYTES` | `10485760` | スキャン許容最大ファイルサイズ（MVP `10 MiB`） |
| `WORKER_POLL_INTERVAL_MS` | `1000` | 空キュー時のポーリング間隔（ミリ秒） |
| `WORKER_LEASE_EXTENSION_SECS` | `60` | 延長時の Ack Deadline 秒数（`10`〜`600`） |
| `WORKER_LEASE_RENEW_INTERVAL_SECS` | `20` | `modifyAckDeadline` ハートビート周期（`renew * 3 <= lease`） |
| `WORKER_MODIFY_DEADLINE_TIMEOUT_SECS` | `10` | `modifyAckDeadline` 専用 HTTP タイムアウト（`< renew`） |
| `WORKER_MAX_LEASE_DURATION_SECS` | `600` | 1 ジョブの最大処理許容時間（`>= lease`） |
| `WORKER_SHUTDOWN_GRACE_SECS` | `20` | `SIGTERM` 受信時の完了待機猶予（超過時は短タイムアウト Nack） |
| `WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK` | `10` | DLQ 非対応環境向けの安全弁（`deliveryAttempt > 値` で発動、`0` で無効） |
| `WORKER_ENABLED` | `true` | ワーカーポーリングループの有効/無効 |

起動時には `GCS_BUCKET_QUARANTINE != GCS_BUCKET_VERIFIED` および Lease 不変条件（`10 <= lease <= 600`、`renew * 3 <= lease`、`http_timeout < renew`、`max_lease >= lease`）をバリデーションします。

## 判定優先順位 & 4 パターン DB 非依存リカバリ

- **判定優先順位**:
  1. **最優先 (`infected`)**: `clamd` が `stream: <SIGNATURE> FOUND` を返した場合、マジックバイト不一致の有無にかかわらず常に `status="infected"`（`signature`, `errorCode="virus_detected"`）＋Quarantine 即時削除
  2. **第 2 優先 (恒久エラー `failed`)**: `0 byte` / 上限超過（`file_size_out_of_range`）、`INSTREAM size limit exceeded`（`clamd_size_limit_exceeded`）、または `clamd` `OK` かつ宣言 `Content-Type` とマジックバイト（`image/png` / `image/jpeg` / `image/webp`）不一致（`content_type_mismatch`）＋Quarantine 即時削除
  3. **第 3 優先 (`clean`)**: `clamd` `OK` かつマジックバイト一致時のみ Verified 昇格 → Quarantine 削除 → `status="clean"` Publish
- **4 パターン真偽表**（Quarantine / Verified 双方の `GET metadata`）:
  - `200 & 404`: 通常スキャンを実行
  - `200 & 200`: Verified の `cosmJobId == original_job_id` かつ `cosmScanStatus == "clean"` なら再スキャンスキップ → Quarantine 削除 → `clean` 再 Publish（不一致時は通常スキャンで上書き）
  - `404 & 200`: 一致時は `clean` 再構築 Publish、不一致時は `failed`（`verified_metadata_mismatch`）Publish
  - `404 & 404`: `failed`（`quarantine_object_missing_or_deleted`）Publish

## ローカル品質チェック・ビルド

```powershell
cd services/virus-scan-worker
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --release --locked
```

> [!NOTE]
> Windows Defender 誤検知防止のため、テスト内の 68 バイト EICAR ペイロードは分割スライスからメモリ上で動的連結してループバック TCP モック `clamd` へ送信しており、ファイルシステムや平文リテラルとして保持しません。
