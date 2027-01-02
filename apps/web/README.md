# COSM Web UI (`apps/web`)

Next.js（TypeScript / npm / App Router / `output: "standalone"`）で構築した COSM の Web UI です。

## 主な機能

- ランタイム環境変数 `COSM_DEFAULT_SPACE_ID` を初期選択とした Space 一覧動的取得（`GET /api/spaces`）・Space 切り替え UI（未登録時は警告を表示しつつ既存 Space へ切り替え可能、リロード時は初期選択へ復帰）
- 新規 Space 作成フォーム（`POST /api/spaces`、任意のストレージ容量上限 MB/GB 指定・未入力で無制限）および選択中 Space のクォータ上限表示（作成成功時は一覧を再同期し作成 Space へ自動切り替え）
- 選択中 Space への画像アップロード（JPEG / PNG / WebP、上限 10 MB）。軽量 JSON BFF で V4 署名付き URL を取得し、ブラウザから Cloud Storage (GCS) の Quarantine バケットへ直接 `PUT` します
- Object 一覧・ライフサイクル状態（`quarantined` / `active` / `rejected` / `archived` / `deleted`）および各 Type（`original`, `thumbnail_png`）の変換ステータス表示（`pending` / `processing` / `ready` / `failed`）
- `quarantined` または未完了ジョブが存在する間の 2 秒自動ポーリング（`rejected` / `deleted` 到達時は即時停止・プレビュー遮断）および手動更新
- `active` かつ `ready` 状態の `thumbnail_png` サムネイルプレビュー表示と `original` / `thumbnail_png` への配信リンク

## 責務分離と Route Handlers

ブラウザからは同一オリジンの Route Handler を経由し、ランタイム環境変数でバックエンド接続先を切り替えます（`NEXT_PUBLIC_*` のビルド時埋め込みは行いません）。

| Route Handler | 接続先サービス | 用途 |
| :--- | :--- | :--- |
| `GET /api/health` | なし | Web UI ヘルスチェック |
| `GET /api/spaces` | Ingestion API (`INGESTION_API_URL`) | Space 一覧およびランタイム `defaultSpaceId` の取得 |
| `POST /api/spaces` | Ingestion API (`INGESTION_API_URL`) | 新規 Space 作成（`slug`, `name`, 任意の `maxStorageBytes`） |
| `GET /api/spaces/[spaceId]/objects` | Ingestion API (`INGESTION_API_URL`) | Object / Type 一覧・変換ステータス取得（旧マルチパート `POST` は廃止済み） |
| `POST /api/spaces/[spaceId]/objects/upload-sessions` | Ingestion API (`INGESTION_API_URL`) | Quarantine 向け V4 署名付き `PUT` URL 発行（軽量 JSON プロキシのみ、バイナリ非中継） |
| `GET` / `HEAD` `/api/media/[spaceId]/[objectId]/[typeName]` | Distribution Service (`DISTRIBUTION_SERVICE_URL`, Read 専用) | 画像実体（`original` / `thumbnail_png`）配信プロキシ |

## 環境変数

| 変数名 | デフォルト値 | 説明 |
| :--- | :--- | :--- |
| `INGESTION_API_URL` | `http://localhost:8080` | Ingestion API のベース URL |
| `DISTRIBUTION_SERVICE_URL` | `http://localhost:8082` | Distribution Service（Read 専用）のベース URL |
| `COSM_DEFAULT_SPACE_ID` | `00000000-0000-0000-0000-000000000001` | Web UI の初期選択 Space ID（コンテナ起動時にランタイム反映） |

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
npx next typegen && npx tsc --noEmit
npm test
npm run build
```

## Docker ビルド・起動確認

```bash
docker build -t cosm-web:local apps/web
docker run -d --rm --name cosm-web-test -p 3000:3000 \
  -e INGESTION_API_URL=http://host.docker.internal:8080 \
  -e DISTRIBUTION_SERVICE_URL=http://host.docker.internal:8082 \
  cosm-web:local
curl http://localhost:3000/api/health
docker stop cosm-web-test
```

## 技術選定の補足

- Next.js 16.5 デフォルトの `cacheComponents: true` / `partialPrefetching: true` を維持し、`output: "standalone"` を有効化しています。
- Route Handler では `runtime` / `dynamic` export を使わず、`Cache-Control: no-store`（メディア配信は上流ヘッダー透過）でキャッシュ挙動を制御しています。
- 追加の npm 依存パッケージなしで、Node.js 標準の `node:test` を利用して単体テストを実行します。
- `apps/web/AGENTS.md` は `next dev` が自動生成・維持するファイルのためコミットしています。
