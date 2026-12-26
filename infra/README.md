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
  - Cloud SQL (PostgreSQL) 相当の PostgreSQL コンテナ
  - Cloud Storage (GCS) エミュレータ（`fake-gcs-server`）
  - Cloud Pub/Sub エミュレータ
- 初期バケット（Quarantine / Verified）および Cloud Pub/Sub の Topic / Subscription をべき等に自動作成する初期化スクリプト

### `infra/k8s/`（Phase 3 `phase:3-scale` で整備予定）
- Google Kubernetes Engine (GKE) 向けのマニフェストおよびデプロイ設定
- オートスケーリング・可観測性に関する構成

## 関連ドキュメント

- [README.md](../README.md)
- [AGENTS.md](../AGENTS.md)
