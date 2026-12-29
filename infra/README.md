# infra

COSM のローカル開発基盤および将来の GKE デプロイ基盤に関する構成ファイルを配置するディレクトリです。

## 想定ディレクトリ構成

```text
infra/
├── local/   # ローカル開発環境（Docker Compose・エミュレータ初期化スクリプト）
└── k8s/     # GKE マニフェスト・デプロイ構成（Phase 3: phase:3-scale で整備予定）
```

### `infra/local/`
- Docker Compose を用いたローカル開発環境（利用手順は [local/README.md](./local/README.md) を参照）
  - デフォルト起動: Cloud SQL (PostgreSQL) 相当の PostgreSQL コンテナ、Cloud Storage (GCS) エミュレータ（`fake-gcs-server`）、Cloud Pub/Sub エミュレータ、および初期バケット（Quarantine / Verified）・Topic / Subscription をべき等に自動作成する初期化スクリプト
  - `--profile app` 起動: 上記インフラに加えて 4 アプリケーション（`ingestion-api` / `conversion-worker` / `distribution-service` / `web`）を一括ビルド・依存順起動
  - インフラ単体スモークテスト（`smoke-test.sh` / `.ps1`）および最小 E2E 自動スモークテスト（`e2e-smoke-test.sh` / `.ps1`）

### `infra/k8s/`（Phase 3 `phase:3-scale` で整備予定）
- Google Kubernetes Engine (GKE) 向けのマニフェストおよびデプロイ設定
- オートスケーリング・可観測性に関する構成

## 関連ドキュメント

- [README.md](../README.md)
- [AGENTS.md](../AGENTS.md)
