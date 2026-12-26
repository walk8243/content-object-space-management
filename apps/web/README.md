# COSM Web UI (`apps/web`)

Next.js（TypeScript / npm / App Router / `output: "standalone"`）で構築した COSM の Web UI です。

## ローカル開発

```bash
cd apps/web
npm ci
npm run dev
```

- トップページ: `http://localhost:3000/`
- ヘルスチェック API: `http://localhost:3000/api/health`

## 品質チェック・ビルド

```bash
cd apps/web
npm run lint
npx tsc --noEmit
npm test
npm run build
```

## Docker ビルド・起動確認

```bash
docker build -t cosm-web:dev apps/web
docker run -d --rm --name cosm-web-test -p 3000:3000 cosm-web:dev
curl http://localhost:3000/api/health
docker stop cosm-web-test
```

## 技術選定の補足

- Next.js 16.5 デフォルトの `cacheComponents: true` / `partialPrefetching: true` を維持し、`output: "standalone"` を有効化しています。
- `/api/health` は `force-dynamic` の代わりに動的データと `Cache-Control: no-store` ヘッダーでキャッシュを抑止しています。
- `apps/web/AGENTS.md` は `next dev` が自動生成・維持するファイルのためコミットしています。
