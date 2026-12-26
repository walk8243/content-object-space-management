# syntax=docker/dockerfile:1

FROM rust:1.93-slim-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
  && printf 'pub fn _dummy() {}\n' > src/lib.rs \
  && printf 'fn main() {}\n' > src/main.rs \
  && cargo build --release --locked \
  && rm -rf src target/release/conversion-worker* target/release/deps/*conversion_worker* target/release/.fingerprint/conversion-worker*

COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim AS runner
WORKDIR /app

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && groupadd --system --gid 1001 appgroup \
  && useradd --system --uid 1001 --gid appgroup --no-create-home appuser

COPY --from=builder --chown=appuser:appgroup /app/target/release/conversion-worker /usr/local/bin/conversion-worker

USER appuser
ENV HOST=0.0.0.0
ENV PORT=8081
EXPOSE 8081

ENTRYPOINT ["/usr/local/bin/conversion-worker"]
