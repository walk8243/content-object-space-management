# syntax=docker/dockerfile:1

FROM oven/bun:1.3.3-slim AS deps
WORKDIR /app

COPY package.json bun.lock ./
RUN bun install --frozen-lockfile --production && mkdir -p node_modules

FROM oven/bun:1.3.3-slim AS runner
WORKDIR /app

RUN groupadd --system --gid 1001 appgroup \
  && useradd --system --uid 1001 --gid appgroup --no-create-home appuser

COPY --from=deps --chown=appuser:appgroup /app/node_modules ./node_modules
COPY --chown=appuser:appgroup package.json tsconfig.json ./
COPY --chown=appuser:appgroup src ./src

USER appuser
ENV NODE_ENV=production
ENV HOST=0.0.0.0
ENV PORT=8082
EXPOSE 8082

ENTRYPOINT ["bun", "run", "src/index.ts"]
