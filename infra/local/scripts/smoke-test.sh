#!/bin/sh
set -eu

SCRIPT_DIR="$(CDPATH='' cd -- "$(dirname -- "$0")" && (pwd -W 2>/dev/null || pwd))"
COMPOSE_FILE="${SCRIPT_DIR}/../compose.yaml"

PROJECT_NAME="${SMOKE_COMPOSE_PROJECT_NAME:-cosm-local-smoke-$$}"
export POSTGRES_PORT="${SMOKE_POSTGRES_PORT:-15432}"
export GCS_PORT="${SMOKE_GCS_PORT:-14443}"
export PUBSUB_PORT="${SMOKE_PUBSUB_PORT:-18085}"
export CLAMD_PORT="${SMOKE_CLAMD_PORT:-13310}"
SMOKE_WAIT_TIMEOUT_SECONDS="${SMOKE_WAIT_TIMEOUT_SECONDS:-180}"
export INIT_WAIT_TIMEOUT_SECONDS="${SMOKE_WAIT_TIMEOUT_SECONDS}"

# Pin canonical defaults so local infra/local/.env customizations cannot affect smoke assertions.
export POSTGRES_DB="cosm"
export POSTGRES_USER="cosm"
export POSTGRES_PASSWORD="cosm_local_dev"
export GCP_PROJECT_ID="cosm-local"
export GCS_PUBLIC_BASE_URL="http://localhost:${GCS_PORT}"
export GCS_PUBLIC_HOST="localhost:${GCS_PORT}"
export GCS_BUCKET_QUARANTINE="cosm-quarantine-local"
export GCS_BUCKET_VERIFIED="cosm-verified-local"
export CLAMAV_NO_FRESHCLAMD="true"
export CLAMD_STREAM_MAX_LENGTH="25M"
export PUBSUB_TOPIC_CONVERSION_JOBS="cosm-conversion-jobs"
export PUBSUB_SUBSCRIPTION_CONVERSION_JOBS="cosm-conversion-jobs-worker"
export PUBSUB_TOPIC_CONVERSION_JOBS_DLQ="cosm-conversion-jobs-dlq"
export PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ="cosm-conversion-jobs-dlq-ingestion"
export PUBSUB_JOBS_ACK_DEADLINE_SECONDS="60"
export PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS="5"
export PUBSUB_TOPIC_CONVERSION_RESULTS="cosm-conversion-results"
export PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS="cosm-conversion-results-ingestion"
export PUBSUB_TOPIC_QUARANTINE_EVENTS="cosm-quarantine-events"
export PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS="cosm-quarantine-events-worker"
export PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ="cosm-quarantine-events-dlq"
export PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ="cosm-quarantine-events-dlq-ingestion"
export PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS="60"
export PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS="5"
export PUBSUB_TOPIC_SCAN_RESULTS="cosm-scan-results"
export PUBSUB_SUBSCRIPTION_SCAN_RESULTS="cosm-scan-results-ingestion"

STACK_STARTED=0
TEST_PASSED=0

log() {
  printf '[smoke-test] %s\n' "$*"
}

fail() {
  printf '[smoke-test] ERROR: %s\n' "$*" >&2
  exit 1
}

dc() {
  docker compose -p "${PROJECT_NAME}" -f "${COMPOSE_FILE}" "$@"
}

cleanup() {
  exit_code=$?
  set +e
  if [ "${STACK_STARTED}" -eq 1 ]; then
    if [ "${TEST_PASSED}" -ne 1 ]; then
      printf '[smoke-test] Smoke test failed; dumping container status and logs...\n' >&2
      dc ps -a >&2
      dc logs --no-color >&2
    fi
    log "Cleaning up isolated stack '${PROJECT_NAME}' (down -v --remove-orphans)..."
    if ! down_out="$(dc down -v --remove-orphans 2>&1)"; then
      printf '[smoke-test] WARNING: Failed to clean up stack %s.\n%s\n' "${PROJECT_NAME}" "${down_out}" >&2
      if [ "${exit_code}" -eq 0 ]; then
        exit_code=1
      fi
    fi
  fi
  exit "${exit_code}"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

require_command() {
  cmd="$1"
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    fail "Required command '${cmd}' is not available on PATH."
  fi
}

wait_for_healthy() {
  service="$1"
  elapsed=0
  log "Waiting for '${service}' to become healthy..."
  while :; do
    cid="$(dc ps -aq "${service}" | tr -d '\r\n')"
    if [ -n "${cid}" ]; then
      state="$(docker inspect -f '{{.State.Status}}' "${cid}" 2>/dev/null | tr -d '\r\n' || true)"
      health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "${cid}" 2>/dev/null | tr -d '\r\n' || true)"
      if [ "${health}" = "healthy" ]; then
        log "'${service}' is healthy (${elapsed}s)."
        return 0
      fi
      if [ "${health}" = "unhealthy" ] || [ "${state}" = "exited" ] || [ "${state}" = "dead" ]; then
        fail "'${service}' entered failed state (status=${state}, health=${health})."
      fi
    fi
    if [ "${elapsed}" -ge "${SMOKE_WAIT_TIMEOUT_SECONDS}" ]; then
      fail "Timed out after ${SMOKE_WAIT_TIMEOUT_SECONDS}s waiting for '${service}' to become healthy."
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
}

wait_for_init_exit() {
  service="emulator-init"
  elapsed=0
  log "Waiting for '${service}' to exit cleanly..."
  while :; do
    cid="$(dc ps -aq "${service}" | tr -d '\r\n')"
    if [ -n "${cid}" ]; then
      state="$(docker inspect -f '{{.State.Status}}' "${cid}" 2>/dev/null | tr -d '\r\n' || true)"
      if [ "${state}" = "exited" ]; then
        code="$(docker inspect -f '{{.State.ExitCode}}' "${cid}" 2>/dev/null | tr -d '\r\n' || true)"
        if [ "${code}" = "0" ]; then
          log "'${service}' exited with code 0 (${elapsed}s)."
          return 0
        fi
        fail "'${service}' exited with non-zero code ${code}."
      fi
      if [ "${state}" = "dead" ]; then
        fail "'${service}' entered dead state."
      fi
    fi
    if [ "${elapsed}" -ge "${SMOKE_WAIT_TIMEOUT_SECONDS}" ]; then
      fail "Timed out after ${SMOKE_WAIT_TIMEOUT_SECONDS}s waiting for '${service}' to exit."
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
}

main() {
  require_command docker
  require_command curl

  if [ "${PROJECT_NAME}" = "cosm-local" ]; then
    fail "SMOKE_COMPOSE_PROJECT_NAME must not be 'cosm-local' to protect the local dev stack."
  fi

  log "Project: ${PROJECT_NAME} (ports: postgres=${POSTGRES_PORT}, gcs=${GCS_PORT}, pubsub=${PUBSUB_PORT}, clamd=${CLAMD_PORT})"

  log "1/7 Checking Docker Compose configuration..."
  dc config -q

  log "2/7 Starting isolated Compose stack..."
  STACK_STARTED=1
  dc up -d

  wait_for_healthy postgres
  wait_for_healthy pubsub-emulator
  wait_for_healthy clamav
  wait_for_init_exit

  log "3/7 Checking emulator-init idempotency..."
  if ! init_out="$(dc run --rm -T emulator-init 2>&1)"; then
    printf '%s\n' "${init_out}" >&2
    fail "emulator-init idempotency re-run failed."
  fi
  printf '%s\n' "${init_out}"
  printf '%s\n' "${init_out}" | grep -Fq "All emulator resources are initialized." || fail "emulator-init did not report completion."
  printf '%s\n' "${init_out}" | grep -Fq "HTTP 409" || fail "emulator-init idempotency check did not observe HTTP 409."

  log "4/7 Checking PostgreSQL connectivity (SELECT 1)..."
  pg_out="$(dc exec -T postgres psql -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" -tAc "SELECT 1;" | tr -d '\r\n ')"
  if [ "${pg_out}" != "1" ]; then
    fail "PostgreSQL SELECT 1 check failed: got '${pg_out}'."
  fi
  log "PostgreSQL query returned 1."

  log "5/7 Running Cloud Storage and Cloud Pub/Sub API checks inside Compose network..."
  MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*' \
    dc run --rm --no-deps -T --entrypoint sh emulator-init /scripts/smoke-checks.sh

  log "6/7 Checking host-published port reachability..."
  pg_port="$(dc port postgres 5432 | tr -d '\r\n')"
  if [ -z "${pg_port}" ]; then
    fail "PostgreSQL port 5432 is not published."
  fi
  case "${pg_port}" in
    *":${POSTGRES_PORT}")
      log "PostgreSQL port bound to ${pg_port}."
      ;;
    *)
      fail "PostgreSQL published port mismatch: expected suffix ':${POSTGRES_PORT}', got '${pg_port}'."
      ;;
  esac

  curl -fsS --connect-timeout 5 --max-time 10 -o /dev/null "http://localhost:${GCS_PORT}/storage/v1/b?project=${GCP_PROJECT_ID}"
  log "Host-published GCS endpoint reachable on localhost:${GCS_PORT}."

  curl -fsS --connect-timeout 5 --max-time 10 -o /dev/null "http://localhost:${PUBSUB_PORT}/v1/projects/${GCP_PROJECT_ID}/topics"
  log "Host-published Pub/Sub endpoint reachable on localhost:${PUBSUB_PORT}."

  clamd_port="$(dc port clamav 3310 | tr -d '\r\n')"
  if [ -z "${clamd_port}" ]; then
    fail "ClamAV port 3310 is not published."
  fi
  case "${clamd_port}" in
    *":${CLAMD_PORT}")
      log "ClamAV port bound to ${clamd_port}."
      ;;
    *)
      fail "ClamAV published port mismatch: expected suffix ':${CLAMD_PORT}', got '${clamd_port}'."
      ;;
  esac

  clamd_exec_pong="$(dc exec -T clamav sh -c 'printf "PING\n" | nc -w 5 127.0.0.1 3310' | tr -d '\r\n')"
  if [ "${clamd_exec_pong}" != "PONG" ]; then
    fail "ClamAV container clamd PING check failed: expected 'PONG', got '${clamd_exec_pong}'."
  fi
  log "ClamAV clamd inside container responded PONG."

  if command -v nc >/dev/null 2>&1; then
    clamd_host_pong="$(printf 'PING\n' | nc -w 5 127.0.0.1 "${CLAMD_PORT}" | tr -d '\r\n')"
    if [ "${clamd_host_pong}" != "PONG" ]; then
      fail "Host-published ClamAV port ${CLAMD_PORT} PING failed: expected 'PONG', got '${clamd_host_pong}'."
    fi
    log "Host-published ClamAV endpoint responded PONG on localhost:${CLAMD_PORT}."
  fi

  TEST_PASSED=1
  log "7/7 All smoke tests passed."
}

main "$@"
