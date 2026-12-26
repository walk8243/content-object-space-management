# AGENTS.md

COSM (`content-object-space-management`) における開発方針・アーキテクチャ規約・フェーズ運用を定義します。

## プロジェクト方針

- **目的**: 学習および技術選定の楽しさを重視する。
- **技術スタック維持**: `Next.js` / `Spring Boot` / `Rust` / `Bun (TypeScript)` / `Cloud SQL (PostgreSQL)` / `Cloud Storage` / `Cloud Pub/Sub` / `GKE` のフルスタック構成を維持する（MVP 段階でも言語やランタイムを削減しない）。
- **スコープ外**: 外部公開時に必要となる CDN（Cloud CDN 等）は開発スコープ外とする。

## アーキテクチャ不変ルール

1. **DB アクセス責務の分離**
   - Cloud SQL (PostgreSQL) への **Write は Ingestion API (Spring Boot) のみ**が行う。
   - **Distribution Service (Bun) は Read 専用**アプリケーションとし、一般ユーザーからのアクセス経路を Write 系から分離する。
   - **Conversion Worker (Rust) および Virus Scan Worker 等の非同期ワーカーは DB へ直接書き込まない**。処理完了・失敗時は結果イベントを Cloud Pub/Sub へ Publish し、Ingestion API が受信して DB を更新する。
2. **用語の統一**
   - ドキュメント・コード・Issue では GCP ネイティブ用語（`Cloud Storage (GCS)`, `Cloud Pub/Sub`, `Cloud SQL (PostgreSQL)`, `GKE`）で統一する。
   - 「S3互換 API」「メッセージキュー」などの一般用語は選定理由や技術的特性の説明に留める。
3. **Cloud Storage 物理パスの命名規則**
   - リネーム耐性と再変換ジョブの衝突回避のため、不変 ID ベースとする。
   - 形式: `/{space_id}/{object_id}/{type_name}/{job_id}/<filename>`
4. **バケット分離とアクセス制御**
   - Quarantine（隔離用）バケットと本番（Verified）バケットを分離する。
   - 未スキャンまたは感染ファイルが配信されないよう、**Distribution Service には本番（Verified）バケットの Read 権限のみ**を付与する。
5. **ステータス管理の粒度**
   - `Object` はライフサイクル状態（例: `active` / `archived` / `deleted`）を管理する。
   - `Type` または変換ジョブごとに変換ステータス（`pending` / `processing` / `ready` / `failed`）を管理する。

## リポジトリ構成

- **モノレポ**を採用し、以下のディレクトリ構成とする。各サービスは独立してビルド・Docker 化できる構成を維持する。

```text
.
├── apps/
│   └── web/                      # Web UI (Next.js / TypeScript / npm / App Router / standalone 出力)
├── services/
│   ├── ingestion-api/            # Ingestion API (Spring Boot 4.x / Java 25 / Gradle Wrapper)
│   ├── conversion-worker/        # Conversion Worker (Rust / Cargo)
│   ├── distribution-service/     # Distribution Service (Bun / TypeScript / Read 専用)
│   └── virus-scan-worker/        # Virus Scan Worker（Phase 2 で追加予定）
├── infra/                        # ローカル開発環境（Docker Compose 等）および将来の GKE マニフェスト
└── docs/                         # アーキテクチャ図・画像アセット・設計資料
```

- `infra/` の配置方針は [infra/README.md](./infra/README.md) を参照。

## 開発フェーズ分けと GitHub ラベル運用

| ラベル | フェーズ | 主なスコープ |
| :--- | :--- | :--- |
| `phase:1-mvp` | **Phase 1 (MVP)** | モノレポ構成決定、ローカル開発環境（Docker Compose: PostgreSQL / GCS エミュレータ等 / Pub/Sub エミュレータ）、最小 E2E 疎通（画像 1 枚アップロード → サムネイル 1 種変換 → Pub/Sub 結果返却・DB 反映 → Distribution Service で表示）。 |
| `phase:2-media` | **Phase 2 (機能拡充・信頼性強化)** | 動画変換（FFmpeg / HLS）、任意タイミングでの再変換・型追加、Space 単位の権限・クォータ管理、ウイルスチェック＋署名付き URL 方式、Dual Write 対策、Pub/Sub Pull ワーカーの信頼性設計（Ack 期限・べき等性・DLQ）。 |
| `phase:3-scale` | **Phase 3 (本番基盤・スケーリング)** | GKE マニフェスト・デプロイ整備、オートスケーリング、可観測性・監視・負荷検証。 |

## Issue 運用ルール

- **1 Issue 1 PR** の原則に従う。
- Issue 起票時は、必ず該当するフェーズラベル（`phase:1-mvp` / `phase:2-media` / `phase:3-scale`）を 1 つ付与する。
- 要件が未確定の検討課題であっても、忘れないうちに Issue 化して追跡可能にする。
