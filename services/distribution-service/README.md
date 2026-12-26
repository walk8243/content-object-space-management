# COSM Distribution Service (`services/distribution-service`)

Bun 1.3.3（TypeScript）で構築した COSM の **Read 専用**コンテンツ配信サービスです。

- アーキテクチャ方針上、Write 経路から完全に分離し、`GET` / `HEAD` 以外の HTTP メソッドには `405 Method Not Allowed`（`Allow: GET, HEAD`）を返します。
- 現在は最小ひな形として、ランタイム外部依存ゼロの `Bun.serve` による `GET`/`HEAD /health` と、`SIGINT`/`SIGTERM` グレースフルシャットダウンを提供します。

## 環境変数

| 変数名 | デフォルト値 | 説明 |
| :--- | :--- | :--- |
| `HOST` | `0.0.0.0` | 待受ホスト名 / IP アドレス |
| `PORT` | `8082` | 待受ポート番号（他サービスと非衝突） |

## ローカル開発・検証

```powershell
cd services/distribution-service
bun install
bun run typecheck
bun test
bun run dev
```

## Docker ビルド・起動確認

```powershell
docker build -t cosm-distribution-service:dev services/distribution-service
docker run -d --rm --name cosm-distribution-service-test -p 8082:8082 cosm-distribution-service:dev
curl http://localhost:8082/health
docker logs cosm-distribution-service-test
docker stop cosm-distribution-service-test
```
