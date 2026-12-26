# COSM Ingestion API (`services/ingestion-api`)

Spring Boot 4.2.1 / Java 25 (LTS) / Gradle（Kotlin DSL + Wrapper）で構築した COSM の Ingestion API（唯一の DB Write 窓口・入稿司令塔）です。

## 前提条件

- `build.gradle.kts` で **Gradle Toolchains（Java 25）** を指定しています。
- JDK の自動取得（Foojay Resolver 等）は無効にしているため、ローカル実行には **Java 25 JDK** のインストールが必要です（Gradle 9.9.4 自体の実行には Java 17 以上が必要です）。

## ローカル開発・テスト

```powershell
cd services/ingestion-api

# 検出された JDK ツールチェーンの確認
.\gradlew.bat --no-daemon javaToolchains

# テスト実行
.\gradlew.bat --no-daemon test

# ローカル起動
.\gradlew.bat bootRun
```

ヘルスチェックエンドポイント:
- `GET http://localhost:8080/actuator/health`
- `GET http://localhost:8080/actuator/health/liveness`
- `GET http://localhost:8080/actuator/health/readiness`

## Docker テスト・ビルド・起動確認

```powershell
# Java 25 コンテナ上でのテスト実行
docker run --rm -v "${PWD}\services\ingestion-api:/app" -w /app eclipse-temurin:25-jdk-noble sh -c "chmod +x ./gradlew && ./gradlew --no-daemon test"

# イメージビルド
docker build -t cosm-ingestion-api:dev services/ingestion-api

# コンテナ起動・確認・停止
docker run -d --rm --name cosm-ingestion-api-test -p 8080:8080 cosm-ingestion-api:dev
curl http://localhost:8080/actuator/health
docker stop cosm-ingestion-api-test
```

## 設定メモ

- Actuator の Web 公開は `health` のみに限定し、GKE プローブ向けに `management.endpoint.health.probes.enabled: true` を有効化しています。
- 実行可能 JAR を一意に出力するため、`plain.jar` の生成は無効化（`tasks.named<Jar>("jar") { enabled = false }`）しています。
