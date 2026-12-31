#!/bin/sh
set -eu

SCRIPT_DIR="$(CDPATH='' cd -- "$(dirname -- "$0")" && (pwd -W 2>/dev/null || pwd))"
COMPOSE_FILE="${SCRIPT_DIR}/../compose.yaml"

PROJECT_NAME="${E2E_COMPOSE_PROJECT_NAME:-cosm-local-e2e-$$}"
export POSTGRES_PORT="${E2E_POSTGRES_PORT:-25432}"
export GCS_PORT="${E2E_GCS_PORT:-24443}"
export PUBSUB_PORT="${E2E_PUBSUB_PORT:-28085}"
export CLAMD_PORT="${E2E_CLAMD_PORT:-23310}"
export INGESTION_API_PORT="${E2E_INGESTION_API_PORT:-28080}"
export CONVERSION_WORKER_PORT="${E2E_CONVERSION_WORKER_PORT:-28081}"
export DISTRIBUTION_SERVICE_PORT="${E2E_DISTRIBUTION_SERVICE_PORT:-28082}"
export VIRUS_SCAN_WORKER_PORT="${E2E_VIRUS_SCAN_WORKER_PORT:-28083}"
export WEB_PORT="${E2E_WEB_PORT:-23000}"
E2E_WAIT_TIMEOUT_SECONDS="${E2E_WAIT_TIMEOUT_SECONDS:-180}"
E2E_NO_BUILD="${E2E_NO_BUILD:-0}"
export INIT_WAIT_TIMEOUT_SECONDS="${E2E_WAIT_TIMEOUT_SECONDS}"

# Pin canonical defaults so local infra/local/.env customizations cannot affect E2E assertions.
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
export COSM_DEFAULT_SPACE_ID="00000000-0000-0000-0000-000000000001"

DEFAULT_SPACE_ID="${COSM_DEFAULT_SPACE_ID}"
# Solid RGB 640x480 PNG (1587 bytes, zlib level 9) embedded so no external image tool is required.
SAMPLE_PNG_B64="iVBORw0KGgoAAAANSUhEUgAAAoAAAAHgCAIAAAC6s0uzAAAF+klEQVR42u3VMQ0AAAgEsZeDRCQiCxewNKmCWy7VAwAciwQAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAqAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABqwAABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYMABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAGDAAYMAAYMABgwABgwACAAQOAAQMABgwABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYMABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAGDAAYMAAYMABgwABgwACAAQOAAQMABgwABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYMABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAGDAAYMAAYMABgwABgwACAAQOAAQMABgwABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYsAQAYMAAYMABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMAAYMABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMAAYMABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMAAYsAoAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAqAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA8C/BeFp4trnM94UAAAAAElFTkSuQmCC"

STACK_STARTED=0
TEST_PASSED=0
TMP_DIR="$(mktemp -d /tmp/cosm-e2e.XXXXXX)"
# Windows curl.exe does not understand MSYS paths embedded inside -F file=@...
TMP_DIR_CURL="$(CDPATH='' cd -- "${TMP_DIR}" && (pwd -W 2>/dev/null || pwd))"

log() {
  printf '[e2e-smoke] %s\n' "$*"
}

fail() {
  printf '[e2e-smoke] ERROR: %s\n' "$*" >&2
  exit 1
}

dc() {
  docker compose -p "${PROJECT_NAME}" -f "${COMPOSE_FILE}" --profile app "$@"
}

cleanup() {
  exit_code=$?
  set +e
  if [ "${STACK_STARTED}" -eq 1 ]; then
    if [ "${TEST_PASSED}" -ne 1 ]; then
      printf '[e2e-smoke] E2E smoke test failed; dumping container status and logs...\n' >&2
      dc ps -a >&2
      dc logs --no-color >&2
    fi
    if [ "${E2E_NO_BUILD}" = "1" ]; then
      log "Cleaning up isolated E2E stack '${PROJECT_NAME}' (down -v --remove-orphans)..."
      down_ok=1
      down_out="$(dc down -v --remove-orphans 2>&1)" || down_ok=0
    else
      log "Cleaning up isolated E2E stack '${PROJECT_NAME}' (down -v --remove-orphans --rmi local)..."
      down_ok=1
      down_out="$(dc down -v --remove-orphans --rmi local 2>&1)" || down_ok=0
    fi
    if [ "${down_ok}" -ne 1 ]; then
      printf '[e2e-smoke] WARNING: Failed to clean up stack %s.\n%s\n' "${PROJECT_NAME}" "${down_out}" >&2
      if [ "${exit_code}" -eq 0 ]; then
        exit_code=1
      fi
    fi
  fi
  rm -rf "${TMP_DIR}"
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

decode_base64() {
  out_file="$1"
  if printf '%s' "${SAMPLE_PNG_B64}" | base64 -d >"${out_file}" 2>/dev/null; then
    return 0
  fi
  if printf '%s' "${SAMPLE_PNG_B64}" | base64 -D >"${out_file}" 2>/dev/null; then
    return 0
  fi
  if command -v openssl >/dev/null 2>&1; then
    printf '%s' "${SAMPLE_PNG_B64}" | openssl base64 -d -A >"${out_file}"
    return 0
  fi
  fail "Neither 'base64' nor 'openssl' could decode the embedded PNG fixture."
}

assert_png_dimensions() {
  file="$1"
  expected_w="$2"
  expected_h="$3"

  parsed="$(od -An -tu1 -N 24 "${file}" | awk '
    {
      for (i = 1; i <= NF; i++) {
        b[++n] = $i
      }
    }
    END {
      if (n < 24) {
        print "SHORT"
        exit 0
      }
      sig = b[1]" "b[2]" "b[3]" "b[4]" "b[5]" "b[6]" "b[7]" "b[8]
      if (sig != "137 80 78 71 13 10 26 10") {
        print "BAD_SIG:" sig
        exit 0
      }
      if (b[13] != 73 || b[14] != 72 || b[15] != 68 || b[16] != 82) {
        print "BAD_IHDR"
        exit 0
      }
      w = (((b[17] * 256) + b[18]) * 256 + b[19]) * 256 + b[20]
      h = (((b[21] * 256) + b[22]) * 256 + b[23]) * 256 + b[24]
      print w "x" h
    }
  ')"

  expected="${expected_w}x${expected_h}"
  if [ "${parsed}" != "${expected}" ]; then
    fail "PNG verification failed for '${file}': expected ${expected}, got '${parsed}'."
  fi
  log "Verified PNG '${file}' dimensions: ${parsed}."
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
    if [ "${elapsed}" -ge "${E2E_WAIT_TIMEOUT_SECONDS}" ]; then
      fail "Timed out after ${E2E_WAIT_TIMEOUT_SECONDS}s waiting for '${service}' to become healthy."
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
    if [ "${elapsed}" -ge "${E2E_WAIT_TIMEOUT_SECONDS}" ]; then
      fail "Timed out after ${E2E_WAIT_TIMEOUT_SECONDS}s waiting for '${service}' to exit."
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
}

extract_thumbnail_status() {
  tr -d '\r\n' | sed -n 's/.*"typeName"[[:space:]]*:[[:space:]]*"thumbnail_png"[^}]*"status"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p'
}

main() {
  require_command docker
  require_command curl
  require_command od
  require_command awk

  if [ "${PROJECT_NAME}" = "cosm-local" ]; then
    fail "E2E_COMPOSE_PROJECT_NAME must not be 'cosm-local' to protect the local dev stack."
  fi

  log "Project: ${PROJECT_NAME} (pg=${POSTGRES_PORT}, gcs=${GCS_PORT}, pubsub=${PUBSUB_PORT}, clamd=${CLAMD_PORT}, ing=${INGESTION_API_PORT}, worker=${CONVERSION_WORKER_PORT}, dist=${DISTRIBUTION_SERVICE_PORT}, scan=${VIRUS_SCAN_WORKER_PORT}, web=${WEB_PORT})"

  log "1/9 Checking Docker Compose configuration (--profile app)..."
  dc config -q

  log "2/9 Starting isolated full E2E Compose stack..."
  STACK_STARTED=1
  if [ "${E2E_NO_BUILD}" = "1" ]; then
    dc up -d --no-build
  else
    dc up -d --build
  fi

  log "3/9 Waiting for all infra and app services to become healthy..."
  wait_for_healthy postgres
  wait_for_healthy pubsub-emulator
  wait_for_healthy clamav
  wait_for_init_exit
  wait_for_healthy ingestion-api
  wait_for_healthy conversion-worker
  wait_for_healthy virus-scan-worker
  wait_for_healthy distribution-service
  wait_for_healthy web

  log "4/9 Checking host-published health endpoints and Web UI root page..."
  curl -fsS --connect-timeout 5 --max-time 10 "http://localhost:${INGESTION_API_PORT}/actuator/health" | grep -Fq '"status":"UP"' || fail "Ingestion API health check did not return UP."
  curl -fsS --connect-timeout 5 --max-time 10 "http://localhost:${CONVERSION_WORKER_PORT}/health" | grep -Fq '"service":"conversion-worker"' || fail "Conversion Worker health check mismatch."
  curl -fsS --connect-timeout 5 --max-time 10 "http://localhost:${VIRUS_SCAN_WORKER_PORT}/health" | grep -Fq '"service":"virus-scan-worker"' || fail "Virus Scan Worker health check mismatch."
  curl -fsS --connect-timeout 5 --max-time 10 "http://localhost:${DISTRIBUTION_SERVICE_PORT}/health" | grep -Fq '"service":"distribution-service"' || fail "Distribution Service health check mismatch."
  curl -fsS --connect-timeout 5 --max-time 10 "http://localhost:${WEB_PORT}/api/health" | grep -Fq '"service":"web"' || fail "Web UI health check mismatch."

  home_html="${TMP_DIR}/home.html"
  home_status="$(curl -sS --connect-timeout 5 --max-time 10 -o "${home_html}" -w '%{http_code}' "http://localhost:${WEB_PORT}/")"
  if [ "${home_status}" != "200" ]; then
    fail "Web UI GET / returned HTTP ${home_status} (expected 200)."
  fi
  grep -Fq "COSM" "${home_html}" || fail "Web UI GET / missing COSM heading."
  grep -Fq "${DEFAULT_SPACE_ID}" "${home_html}" || fail "Web UI GET / missing default Space ID."
  log "Verified all health endpoints and Web UI root page."

  log "5/9 Verifying Distribution Service rejects non-read method (POST -> 405)..."
  post_status="$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' -X POST "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${DEFAULT_SPACE_ID}/types/original")"
  if [ "${post_status}" != "405" ]; then
    fail "Distribution Service POST returned HTTP ${post_status} (expected 405)."
  fi
  log "Verified Distribution Service returned 405 Method Not Allowed for POST."

  log "6/9 Uploading 640x480 PNG fixture via Web UI Route Handler..."
  sample_png="${TMP_DIR}/sample-640x480.png"
  sample_png_curl="${TMP_DIR_CURL}/sample-640x480.png"
  decode_base64 "${sample_png}"
  assert_png_dimensions "${sample_png}" 640 480

  upload_body="${TMP_DIR}/upload.json"
  upload_status="$(curl -sS --connect-timeout 5 --max-time 30 -o "${upload_body}" -w '%{http_code}' \
    -X POST "http://localhost:${WEB_PORT}/api/spaces/${DEFAULT_SPACE_ID}/objects" \
    -F "file=@${sample_png_curl};type=image/png")"
  if [ "${upload_status}" != "201" ]; then
    cat "${upload_body}" >&2 || true
    fail "Upload via Web UI returned HTTP ${upload_status} (expected 201)."
  fi
  object_id="$(tr -d '\r\n' <"${upload_body}" | sed -n 's/.*"id"[[:space:]]*:[[:space:]]*"\([0-9a-fA-F-]\{36\}\)"[[:space:]]*,[[:space:]]*"spaceId".*/\1/p')"
  if [ -z "${object_id}" ]; then
    cat "${upload_body}" >&2 || true
    fail "Failed to extract objectId from upload response."
  fi
  log "Uploaded objectId=${object_id} (HTTP 201)."

  log "7/9 Polling Ingestion API until thumbnail_png reaches ready..."
  detail_body="${TMP_DIR}/detail.json"
  thumb_status="pending"
  elapsed=0
  poll_timeout=60
  while [ "${elapsed}" -lt "${poll_timeout}" ]; do
    detail_status="$(curl -sS --connect-timeout 5 --max-time 10 -o "${detail_body}" -w '%{http_code}' "http://localhost:${INGESTION_API_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${object_id}")"
    if [ "${detail_status}" != "200" ]; then
      fail "Ingestion API GET object detail returned HTTP ${detail_status}."
    fi
    thumb_status="$(extract_thumbnail_status <"${detail_body}")"
    if [ "${thumb_status}" = "ready" ]; then
      break
    fi
    if [ "${thumb_status}" = "failed" ]; then
      cat "${detail_body}" >&2 || true
      fail "thumbnail_png conversion entered failed state."
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if [ "${thumb_status}" != "ready" ]; then
    cat "${detail_body}" >&2 || true
    fail "Timed out waiting for thumbnail_png=ready (last status='${thumb_status}')."
  fi
  log "Ingestion API reported thumbnail_png=ready (${elapsed}s)."

  web_list_body="${TMP_DIR}/web-list.json"
  web_list_status="$(curl -sS --connect-timeout 5 --max-time 10 -o "${web_list_body}" -w '%{http_code}' "http://localhost:${WEB_PORT}/api/spaces/${DEFAULT_SPACE_ID}/objects")"
  if [ "${web_list_status}" != "200" ]; then
    fail "Web UI GET objects list returned HTTP ${web_list_status}."
  fi
  grep -Fq "${object_id}" "${web_list_body}" || fail "Web UI objects list did not include uploaded objectId=${object_id}."
  web_thumb_status="$(extract_thumbnail_status <"${web_list_body}")"
  if [ "${web_thumb_status}" != "ready" ]; then
    cat "${web_list_body}" >&2 || true
    fail "Web UI objects list did not report thumbnail_png=ready (got '${web_thumb_status}')."
  fi
  log "Verified Web UI objects proxy also reports thumbnail_png=ready."

  log "8/9 Verifying original (640x480) and thumbnail_png (320x240) from Distribution Service..."
  dist_orig="${TMP_DIR}/dist-original.png"
  dist_orig_hdr="${TMP_DIR}/dist-original.hdr"
  dist_thumb="${TMP_DIR}/dist-thumbnail.png"
  dist_thumb_hdr="${TMP_DIR}/dist-thumbnail.hdr"

  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${dist_orig}" -D "${dist_orig_hdr}" -w '%{http_code}' \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${object_id}/types/original")"
  [ "${code}" = "200" ] || fail "Distribution Service original returned HTTP ${code} (expected 200)."
  grep -iq '^content-type:[[:space:]]*image/png' "${dist_orig_hdr}" || fail "Distribution Service original Content-Type is not image/png."
  assert_png_dimensions "${dist_orig}" 640 480

  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${dist_thumb}" -D "${dist_thumb_hdr}" -w '%{http_code}' \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${object_id}/types/thumbnail_png")"
  [ "${code}" = "200" ] || fail "Distribution Service thumbnail_png returned HTTP ${code} (expected 200)."
  grep -iq '^content-type:[[:space:]]*image/png' "${dist_thumb_hdr}" || fail "Distribution Service thumbnail_png Content-Type is not image/png."
  assert_png_dimensions "${dist_thumb}" 320 240

  log "9/9 Verifying original (640x480) and thumbnail_png (320x240) via Web UI media proxy..."
  web_orig="${TMP_DIR}/web-original.png"
  web_thumb="${TMP_DIR}/web-thumbnail.png"

  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${web_thumb}" -w '%{http_code}' \
    "http://localhost:${WEB_PORT}/api/media/${DEFAULT_SPACE_ID}/${object_id}/thumbnail_png")"
  [ "${code}" = "200" ] || fail "Web UI media proxy thumbnail_png returned HTTP ${code} (expected 200)."
  assert_png_dimensions "${web_thumb}" 320 240

  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${web_orig}" -w '%{http_code}' \
    "http://localhost:${WEB_PORT}/api/media/${DEFAULT_SPACE_ID}/${object_id}/original")"
  [ "${code}" = "200" ] || fail "Web UI media proxy original returned HTTP ${code} (expected 200)."
  assert_png_dimensions "${web_orig}" 640 480

  TEST_PASSED=1
  log "All E2E smoke tests passed."
}

main "$@"
