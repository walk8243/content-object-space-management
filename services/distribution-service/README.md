# COSM Distribution Service (`services/distribution-service`)

Bun 1.3.3（TypeScript）で構築した COSM の **Read 専用**コンテンツ配信サービスです。

- アーキテクチャ方針上、Write 経路から完全に分離し、`GET` / `HEAD` 以外の HTTP メソッドには `405 Method Not Allowed`（`Allow: GET, HEAD`）を返します。
- DB アクセスは Bun 標準組み込みの `Bun.SQL` による **Read 専用 `SELECT` クエリのみ**とし、ランタイム外部依存ゼロを維持しています。
- ストレージ設定は本番（Verified）バケットのみを保持し、Quarantine バケット設定は持ちません。さらに DB 照合で `storage_bucket` 一致・不変 ID パスプレフィックス・パストラバーサル不在を二重検証します。

## API エンドポイント

| メソッド | パス | 説明 |
| :--- | :--- | :--- |
| `GET` / `HEAD` | `/health` | ヘルスチェック（DB 未接続でも `200 OK`） |
| `GET` / `HEAD` | `/api/v1/spaces/{spaceId}/objects/{objectId}/types/{typeName}` | `objects.status='active'` かつ `object_types.status='ready'` のメディアを Verified バケットからストリーム配信（`HEAD` 時はヘッダーのみ）。未存在・非アクティブ・未完了・不正パスは `404`、上流障害は `502` |

## 環境変数

| 変数名 | デフォルト値 | 説明 |
| :--- | :--- | :--- |
| `HOST` | `0.0.0.0` | 待受ホスト名 / IP アドレス |
| `PORT` | `8082` | 待受ポート番号（他サービスと非衝突） |
| `DATABASE_URL` | （`POSTGRES_*` から自動組み立て） | PostgreSQL 接続 URL（`postgres://` または `postgresql://`） |
| `POSTGRES_HOST` | `localhost` | `DATABASE_URL` 未指定時の DB ホスト |
| `POSTGRES_PORT` | `5432` | `DATABASE_URL` 未指定時の DB ポート |
| `POSTGRES_DB` | `cosm` | `DATABASE_URL` 未指定時の DB 名 |
| `POSTGRES_USER` | `cosm` | `DATABASE_URL` 未指定時の DB ユーザー |
| `POSTGRES_PASSWORD` | `cosm_local_dev` | `DATABASE_URL` 未指定時の DB パスワード |
| `STORAGE_EMULATOR_HOST` | `https://storage.googleapis.com` | Cloud Storage エンドポイント（エミュレータ例: `http://localhost:4443`） |
| `GCS_BUCKET_VERIFIED` | `cosm-verified-local` | 本番（Verified）バケット名 |
| `COSM_CORS_ALLOWED_ORIGINS` | `http://localhost:3000` | CORS 許可オリジン（カンマ区切り） |

## ローカル開発・検証

```powershell
cd services/distribution-service
bun install --frozen-lockfile
bun run typecheck
bun test
bun run dev
```

## Docker ビルド・起動確認

```powershell
docker build -t cosm-distribution-service:dev services/distribution-service

# 単体ヘルスチェック（DB 未接続でも起動維持）
docker run -d --rm --name cosm-distribution-service-test -p 8082:8082 cosm-distribution-service:dev
curl.exe http://localhost:8082/health
docker stop cosm-distribution-service-test

# infra/local ネットワークと接続して起動する例
docker run -d --rm --name cosm-distribution-service-test `
  --network cosm-local_default `
  -p 8082:8082 `
  -e DATABASE_URL=postgresql://cosm:cosm_local_dev@postgres:5432/cosm `
  -e STORAGE_EMULATOR_HOST=http://gcs-emulator:4443 `
  -e GCS_BUCKET_VERIFIED=cosm-verified-local `
  cosm-distribution-service:dev
```
