# content-object-space-management

![バナー](./docs/banner.jpg)

COSMは「空間・物体・型」の3階層モデルでメディア資産を最適化する管理システムです。Next.jsとSpring Bootによる柔軟な入稿基盤に加え、パフォーマンスを追求したRust製変換ワーカーを搭載。非同期実行により、負荷の高い処理を分離し、任意のタイミングでの高速変換を実現します。配信層にはRead専用のBun (TypeScript) サービスを採用し、Cloud Storage (GCS)（S3互換APIも備える高ポータビリティなオブジェクトストレージ）やCloud Pub/Sub（バックプレッシャー制御が可能なPull型メッセージキュー）、Google Kubernetes Engine (GKE) を組み合わせることで、大規模運用に耐えうる高いスケーラビリティを目指します。

## システム構成の基本方針

1. **疎結合なマイクロサービス** : 各コンポーネントを独立させ、スケーリングや障害の影響範囲を最小化する。特に一般ユーザーがアクセスする配信層（Bun Distribution Service）は Read 専用アプリケーションとして分離し、Write 権限を持つ入稿・管理系へ直接触れさせない。
2. **イベント駆動型（Pullモデル）の非同期処理** : メディア変換という重い処理を Cloud Pub/Sub を介した Pull 型メッセージキューにすることで、ワーカー側の負荷制御（バックプレッシャー）と長時間処理・リトライの安定性を確保する。長時間変換時の Ack Deadline 延長（Lease 管理）・DB 非依存のべき等性・DLQ 運用および `processing` 単調状態遷移の方針は [ADR 0002](./docs/adr/0002-conversion-worker-reliability-lease-idempotency-dlq.md) を参照。
3. **データ一貫性と Write 責務の集約** : メタデータ（Cloud SQL: PostgreSQL）への **Write は Ingestion API に集約** し、実ファイル（Cloud Storage）との整合性を担保する。Ingestion API における DB 保存と Cloud Pub/Sub へのジョブ発行の整合性（Dual Write 対策）には Transactional Outbox パターンを採用する（詳細は [ADR 0001](./docs/adr/0001-transactional-outbox-for-pubsub.md) を参照）。Conversion Worker および Virus Scan Worker 等の非同期ワーカーは DB へ直接書き込まず、完了・失敗イベントを Cloud Pub/Sub 経由で Ingestion API へ戻す。Distribution Service は Read 専用とする。
4. **ポータビリティと開発効率** : 全コンポーネントをDocker化し、本番（GKE/GCP）と開発環境（Local/Emulator）で同一のロジックが動くようにする。
5. **3階層（Space/Object/Type）による論理管理と不変パス** : DB の論理構造と Cloud Storage の物理パスを対応させつつ、リネーム耐性と再変換時の競合回避のため物理パスは**不変 ID ベース**（例: `/{space_id}/{object_id}/{type_name}/{job_id}/<filename>`）とする。
6. **安全な入稿（署名付き URL ＋ 隔離バケット分離）** : 大容量ファイルは署名付き URL を用いて Quarantine（隔離用）バケットへ直接アップロードし、非同期ウイルススキャンを通過したファイルのみ本番（Verified）バケットへ移動する。Distribution Service には本番バケットの Read 権限のみ付与し、未スキャン・感染ファイルの誤配信を構造的に防ぐ（詳細は [ADR 0003](./docs/adr/0003-signed-url-quarantine-virus-scan.md) を参照）。

## コンポーネント

![アーキテクチャ](./docs/architect.jpg)

|コンポーネント|技術スタック|主な責務|
|---|---|---|
|Web UI|Next.js|ユーザー/管理者向け画面。ファイルのアップロード指示、管理、変換リクエスト。|
|Ingestion API|Spring Boot|システムの司令塔（唯一の DB Write 窓口）。メタデータ管理、Quarantine バケット向け署名付き URL 発行、Virus Scan Worker / Conversion Worker からの結果イベント受信・DB 反映、変換ジョブの Cloud Pub/Sub 発行。|
|Virus Scan Worker|Rust + ClamAV (`clamd`)|非同期ウイルススキャン。Quarantine バケットのオブジェクト作成イベントを契機に実機 `clamd`（`INSTREAM`）でスキャンし、Clean なら本番（Verified）バケットへ移動・Quarantine から削除、Infected なら Quarantine から即時削除し、結果イベントを Cloud Pub/Sub へ Publish（DB 直接書き込みなし）。|
|Conversion Worker|Rust|高性能変換エンジン。Cloud Pub/Sub からジョブを Pull し、本番（Verified）バケットから取得・FFmpeg 等で変換・再アップロードしたうえで、結果イベントを Cloud Pub/Sub へ Publish（DB 直接書き込みなし）。|
|Distribution Service|Bun (TypeScript)|一般ユーザー向けの Read 専用コンテンツ配信プロキシ。認証・認可チェックと本番（Verified）バケットからのセキュアな配信を担当（本番バケットの Read 権限のみ保持）。※本番外部公開時は前段に CDN（Cloud CDN 等）を配置する想定（開発スコープ外）。|
|Metadata Store|Cloud SQL (PostgreSQL)|空間・物体・型・変換ジョブのリレーション、および各ファイルのメタデータ（JSONB形式）の永続化。|
|Object Storage|Cloud Storage (GCS)|メディアファイル実体の保存先。Quarantine（隔離用）バケットと本番（Verified）バケットを分離運用。**選定理由**: S3 互換 API（Interop）も備えポータビリティを確保しつつ、署名付き URL や GCP ネイティブのイベント通知と統合できるオブジェクトストレージ。|
|Message Broker|Cloud Pub/Sub|Ingestion API・Virus Scan Worker・Conversion Worker 間でオブジェクト作成通知・ジョブ・結果イベントを伝達する基盤。**選定理由**: Pull 型のメッセージキューによりバックプレッシャー制御と非同期リトライを実現できるため。|

```mermaid
graph TD
    User((End User))
    Admin((Admin))

    subgraph GCP [Google Cloud Platform]
        subgraph GKE [Google Kubernetes Engine]
            Dist[Bun Distribution Service<br/>Read Only]
            UI[Next.js WebUI]
            API[Spring Boot Ingestion API<br/>Write Coordinator]
            Scanner["Rust Virus Scan Worker<br/>+ ClamAV clamd"]
            Worker[Rust Conversion Worker]
        end

        DB[(Cloud SQL: PostgreSQL)]
        GCS_Q[(Cloud Storage<br/>Quarantine)]
        GCS[(Cloud Storage<br/>Verified)]
        PS[[Cloud Pub/Sub]]
    end

    %% 一般ユーザー（Read専用経路）
    User -->|Request| Dist
    Dist -->|Read| DB
    Dist -->|Stream| GCS

    %% 管理者（入稿・管理経路）
    Admin -->|Manage| UI
    UI <-->|Control / Signed URL| API
    UI -->|Direct Upload| GCS_Q

    %% DB / ストレージ連携
    API -->|Read / Write| DB
    GCS_Q -.->|Object Event| Scanner
    Scanner -->|Move if Clean| GCS
    Worker <-->|Download / Upload| GCS

    %% 非同期イベント連携（Cloud Pub/Sub）
    Scanner -->|Publish Scan Result| PS
    API -->|Publish Job| PS
    PS -.->|Pull Job| Worker
    Worker -->|Publish Result| PS
    PS -.->|Result Event| API

    %% スタイリング
    style UI fill:#0070f3,color:#fff
    style API fill:#6db33f,color:#fff
    style Scanner fill:#d93f0b,color:#fff
    style Worker fill:#dea584,color:#000
    style Dist fill:#000,color:#f9f1e1
    style DB fill:#336791,color:#fff
    style GCS_Q fill:#fbbc04,color:#000
    style GCS fill:#4285f4,color:#fff
    style PS fill:#34a853,color:#fff
```

## 「空間・物体・型」のデータモデル設計

|階層|単位|主な役割|状態管理|
|---|---|---|---|
|空間 (Space)|チーム / プロジェクト|権限管理、クォータ制限、配信設定の分離。|設定・クォータ状態|
|物体 (Object)|アセット ID|「ある一つの動画」や「ある一つの写真」という概念。論理的な一塊。|ライフサイクル状態（例: `quarantined` / `active` / `rejected` / `archived` / `deleted`）|
|型 (Type)|ファイル実体|original, hls_720p, thumbnail_png など、用途別の変換済みファイル。|型・変換ジョブごとの変換ステータス（`pending` / `processing` / `ready` / `failed`）|

- 1 つの Object に対して複数の Type が紐づき、Type や再変換ジョブごとに個別のステータスを持つため、「サムネイルは完了したが 720p は失敗」のような部分成功状態を正確に表現できます。
- Cloud Storage 上の物理パスは、Space 名変更などのリネーム耐性と再変換ジョブの衝突回避のため、**不変 ID ベース**で命名します。
  - 例: `/{space_id}/{object_id}/{type_name}/{job_id}/<filename>`

## 入稿・ウイルスチェック・変換処理の切り離し

「遅延実行」と「任意のタイミングでの実行」、および安全な入稿を実現するため、Event-Driven Architecture を採用します。

> **注記**: 署名付き URL・隔離バケット・非同期ウイルスチェック構成は **Phase 2（`phase:2-media`）** で導入予定です（Phase 1 は最小 E2E 疎通を優先。詳細設計は [ADR 0003](./docs/adr/0003-signed-url-quarantine-virus-scan.md) を参照）。

1. **入稿申請＆直接アップロード**: Ingestion API (Spring Boot) が `Object`（`status=quarantined`）と対象の `Type` / ジョブ（`status=pending`）を Cloud SQL (PostgreSQL) へ保存し、Quarantine（隔離用）バケット向けの署名付き URL を発行。Web UI から Quarantine バケットへファイルを直接 PUT します（大容量バイナリで API を圧迫させない）。
2. **非同期ウイルスチェック (Virus Scan Worker)**: Quarantine バケットのオブジェクト作成イベント（Cloud Storage (GCS) の Cloud Pub/Sub 通知 `OBJECT_FINALIZE`）を契機に Rust 製ワーカーが実機 ClamAV（`clamd`）でスキャン。
   - **Clean の場合**: 本番（Verified）バケットへ移動して Quarantine から削除し、スキャン完了イベントを Cloud Pub/Sub へ Publish。
   - **Infected の場合**: Quarantine から即時削除し、感染検出イベントを Cloud Pub/Sub へ Publish（`Object` は `status=rejected` となり非公開化）。
3. **状態反映＆変換ジョブ発行 (Ingestion API)**: Cloud Pub/Sub からスキャン結果イベントを受信して DB を更新。Clean の場合のみ、変換要求イベントを Cloud Pub/Sub へ Publish します。
4. **変換実行 (Rust Worker)**: Cloud Pub/Sub の Pull 型サブスクリプションからジョブを取得。本番（Verified）バケットから素材をダウンロードして変換し、不変 ID パス（`/{space_id}/{object_id}/{type_name}/{job_id}/...`）へ再アップロードします。完了・失敗時は DB を直接更新せず、結果イベントを Cloud Pub/Sub へ Publish します。
5. **変換結果反映 (Ingestion API)**: Cloud Pub/Sub から結果イベントを受信し、対象の `Type` / 変換ジョブのステータスを `ready` または `failed` に更新します。
6. **任意実行**: Web UI から特定の `object_id` と対象 `type_name` に対して再度ジョブを投入することで、いつでも再変換・型追加が可能です。

## リポジトリ構成

モノレポ構成を採用し、各サービスは独立してビルド・Docker 化できる構造としています。

```text
.
├── apps/
│   └── web/                      # Web UI (Next.js / TypeScript / npm / App Router / output: 'standalone')
├── services/
│   ├── ingestion-api/            # Ingestion API (Spring Boot 4.x / Java 25 / Gradle Kotlin DSL + Wrapper)
│   ├── conversion-worker/        # Conversion Worker (Rust / Cargo)
│   ├── distribution-service/     # Distribution Service (Bun / TypeScript / Read 専用)
│   └── virus-scan-worker/        # Virus Scan Worker (Rust / Cargo / ClamAV clamd 連携・DB 直接書き込みなし)
├── infra/                        # ローカル開発環境・将来の GKE マニフェスト（詳細は infra/README.md）
└── docs/                         # アーキテクチャ図・画像アセット・設計資料
```

|ディレクトリ|技術選定|備考|
|---|---|---|
|`apps/web/`|Next.js / TypeScript / npm|App Router / `output: 'standalone'` 構成|
|`services/ingestion-api/`|Spring Boot 4.x / Java 25|Gradle（Kotlin DSL + Wrapper）|
|`services/conversion-worker/`|Rust / Cargo|非同期変換ワーカー（DB 直接書き込みなし）|
|`services/virus-scan-worker/`|Rust / Cargo|非同期ウイルススキャンワーカー（`clamd` 連携・DB 直接書き込みなし）|
|`services/distribution-service/`|Bun / TypeScript|Read 専用配信サービス|
|`infra/`|Docker Compose / GKE マニフェスト|配置方針は [infra/README.md](./infra/README.md) を参照|

## ローカル開発・最小 E2E 起動クイックスタート

Docker Compose v2 を用いて、インフラ基盤（Cloud SQL 相当 PostgreSQL / Cloud Storage (GCS) エミュレータ / Cloud Pub/Sub エミュレータ）と 4 サービスを一括起動できます。詳細は [infra/local/README.md](./infra/local/README.md) を参照してください。

```bash
# インフラ基盤 + 4 サービスを一括ビルド・起動（Web UI: http://localhost:3000/）
docker compose -f infra/local/compose.yaml --profile app up -d --build

# インフラ基盤のみ起動（各サービスをホスト側で開発する場合）
docker compose -f infra/local/compose.yaml up -d

# 隔離環境での最小 E2E 自動スモークテスト（Linux / macOS / Git Bash）
sh infra/local/scripts/e2e-smoke-test.sh
```

Windows PowerShell 7+:

```powershell
pwsh -File infra/local/scripts/e2e-smoke-test.ps1
```

### 開発環境の前提と環境チェック手順

ローカル開発には、利用目的に応じて 2 つの経路があります。

1. **Docker のみで一括起動・スモークテストを実行する場合**: Docker Engine / Docker Desktop（デーモン起動済み）および Docker Compose v2 以上のみ必須です（ホスト側への各言語ランタイム導入は不要）。
2. **各サービスをホスト側で個別ビルド・テストする場合**: CI（[`.github/workflows/ci.yml`](./.github/workflows/ci.yml)）および各 `Dockerfile` と揃えた以下のツールチェーンを使用します。

| 対象 | 必須ツール・推奨バージョン | 備考 |
| :--- | :--- | :--- |
| 共通 / インフラ（`infra/local/`） | Docker / Docker Compose v2 | デーモン起動必須（`services/ingestion-api` の Testcontainers テストでも使用） |
| Web UI（`apps/web/`） | Node.js `24+` / npm | `output: 'standalone'` / `"type": "module"` 構成 |
| Ingestion API（`services/ingestion-api/`） | Java `25` JDK | `JAVA_HOME` に JDK 25 を設定（Gradle Toolchains 自動取得を無効化しているためローカル導入が必須） |
| Conversion Worker（`services/conversion-worker/`） | Rust `1.93+` / Cargo | `rustfmt` / `clippy` コンポーネント含む |
| Distribution Service（`services/distribution-service/`） | Bun `1.3.3+` | Read 専用配信サービス |

Linux / macOS / Git Bash:

```bash
docker --version && docker compose version && docker info >/dev/null
node -v && npm -v
bun -v
rustc --version && cargo --version
java -version && echo "JAVA_HOME=${JAVA_HOME:-<unset>}"
(cd services/ingestion-api && ./gradlew --no-daemon javaToolchains | grep -A 3 "25")
git ls-files --eol services/ingestion-api/gradlew infra/local/scripts/*.sh
```

Windows PowerShell:

```powershell
docker --version; docker compose version; docker info | Out-Null
node -v; npm -v
bun -v
rustc --version; cargo --version
java -version; Write-Host "JAVA_HOME=$env:JAVA_HOME"
Push-Location services/ingestion-api; .\gradlew.bat --no-daemon javaToolchains; Pop-Location
git ls-files --eol services/ingestion-api/gradlew* infra/local/scripts/*
```

> 改行コード規約はルート [`.gitattributes`](./.gitattributes) で一元管理しており、Windows（`core.autocrlf=true`）を含む環境でも `*.sh`・`gradlew`・`*.ps1`・各ソースコードは `LF`、`*.bat` / `*.cmd` のみ `CRLF` に統一されます。

## 開発方針

- **リポジトリ構成**: 上記のモノレポ構成を採用します（Phase 1 で確定）。
- **開発フェーズと Issue 運用**: 学習・技術選定の楽しさを重視しつつ段階的に開発を進めるため、フェーズ分け（`phase:1-mvp` / `phase:2-media` / `phase:3-scale`）および設計規約を [AGENTS.md](./AGENTS.md) に定義しています。
- **CI（GitHub Actions）**: [.github/workflows/ci.yml](./.github/workflows/ci.yml) で 5 サービス（`apps/web`, `services/ingestion-api`, `services/conversion-worker`, `services/virus-scan-worker`, `services/distribution-service`）の Lint・型チェック・単体テスト・Docker ビルドおよびコンテナヘルスチェック疎通に加え、`infra/local`（`ShellCheck`・Docker Compose 構文検証・PostgreSQL / Cloud Storage / Cloud Pub/Sub / ClamAV エミュレータ自動スモークテスト）を自動検証します。前段ジョブの成功（またはスキップ）後には、Buildx GitHub Actions キャッシュ（`type=gha`）から 5 サービスイメージをロードして `e2e-smoke` ジョブ（`infra/local/scripts/e2e-smoke-test.sh`）を段階実行し、`CI Status` ジョブで全結果を集約しています。`main` 向け PR ではパスフィルタにより変更対象のみを実行（ドキュメントのみの変更 PR では `e2e-smoke` もスキップ）し、CI 定義変更時・`main` push・手動実行（`workflow_dispatch`）時は全ジョブを実行します。
