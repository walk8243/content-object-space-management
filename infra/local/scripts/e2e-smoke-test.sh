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
# Windows curl.exe does not understand MSYS paths embedded inside --data-binary @...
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

build_dynamic_eicar_stream() {
  # Dynamically assemble the 68-byte EICAR test payload in memory without plain literals
  # or writing any temporary file to disk (prevents Windows Defender false positives).
  printf 'X5O!P%%@AP[4\\PZX54(P^)7CC)7}\044%s-%s\044%s' \
    'EICAR' 'STANDARD-ANTIVIRUS-TEST-FILE!' 'H+H*'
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

extract_json_string() {
  field="$1"
  tr -d '\r\n' | sed -n 's/.*"'"${field}"'"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p'
}

extract_object_status() {
  tr -d '\r\n' | sed 's/"types"[[:space:]]*:.*/}/' | sed -n 's/.*"status"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p'
}

extract_type_status() {
  tname="$1"
  tr -d '\r\n' | sed -n 's/.*"typeName"[[:space:]]*:[[:space:]]*"'"${tname}"'"[^}]*"status"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p'
}

extract_array_object() {
  target_id="$1"
  tr -d '\r\n' | awk -v id="${target_id}" '
    {
      s = $0
      while (match(s, /\{"id"[[:space:]]*:[[:space:]]*"[^"]*"[[:space:]]*,[[:space:]]*"spaceId"[[:space:]]*:/)) {
        rest = substr(s, RSTART)
        prefix_len = RLENGTH
        tail = substr(rest, prefix_len + 1)
        if (match(tail, /\},[[:space:]]*\{"id"[[:space:]]*:[[:space:]]*"[^"]*"[[:space:]]*,[[:space:]]*"spaceId"[[:space:]]*:/)) {
          entry = substr(rest, 1, prefix_len + RSTART)
          s = substr(tail, RSTART + 1)
          sub(/^,[[:space:]]*/, "", s)
        } else {
          entry = rest
          s = ""
        }
        if (entry ~ ("[{]\"id\"[[:space:]]*:[[:space:]]*\"" id "\"")) {
          print entry
          exit 0
        }
      }
    }
  '
}

encode_gcs_key() {
  printf '%s' "$1" | sed 's|/|%2F|g'
}

gcs_object_status() {
  bucket="$1"
  encoded_key="$2"
  curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' \
    "http://localhost:${GCS_PORT}/storage/v1/b/${bucket}/o/${encoded_key}"
}

main() {
  require_command docker
  require_command curl
  require_command od
  require_command awk
  require_command wc

  if [ "${PROJECT_NAME}" = "cosm-local" ]; then
    fail "E2E_COMPOSE_PROJECT_NAME must not be 'cosm-local' to protect the local dev stack."
  fi

  log "Project: ${PROJECT_NAME} (pg=${POSTGRES_PORT}, gcs=${GCS_PORT}, pubsub=${PUBSUB_PORT}, clamd=${CLAMD_PORT}, ing=${INGESTION_API_PORT}, worker=${CONVERSION_WORKER_PORT}, dist=${DISTRIBUTION_SERVICE_PORT}, scan=${VIRUS_SCAN_WORKER_PORT}, web=${WEB_PORT})"

  log "1/11 Checking Docker Compose configuration (--profile app)..."
  dc config -q

  log "2/11 Starting isolated full 5-service + ClamAV E2E Compose stack..."
  STACK_STARTED=1
  if [ "${E2E_NO_BUILD}" = "1" ]; then
    dc up -d --no-build
  else
    dc up -d --build
  fi

  log "3/11 Waiting for all infra and app services to become healthy..."
  wait_for_healthy postgres
  wait_for_healthy pubsub-emulator
  wait_for_healthy clamav
  wait_for_init_exit
  wait_for_healthy ingestion-api
  wait_for_healthy conversion-worker
  wait_for_healthy virus-scan-worker
  wait_for_healthy distribution-service
  wait_for_healthy web

  log "4/11 Checking host-published health endpoints and Web UI root page..."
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

  log "5/11 Verifying read-only guard and removal of legacy multipart endpoints (405)..."
  post_status="$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' -X POST \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${DEFAULT_SPACE_ID}/types/original")"
  [ "${post_status}" = "405" ] || fail "Distribution Service POST returned HTTP ${post_status} (expected 405)."

  legacy_ing_status="$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' -X POST \
    -H 'Content-Type: application/json' -d '{}' \
    "http://localhost:${INGESTION_API_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects")"
  [ "${legacy_ing_status}" = "405" ] || fail "Legacy Ingestion API POST /objects returned HTTP ${legacy_ing_status} (expected 405)."

  legacy_web_status="$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' -X POST \
    -H 'Content-Type: application/json' -d '{}' \
    "http://localhost:${WEB_PORT}/api/spaces/${DEFAULT_SPACE_ID}/objects")"
  [ "${legacy_web_status}" = "405" ] || fail "Legacy Web UI POST /objects returned HTTP ${legacy_web_status} (expected 405)."
  log "Verified Distribution Service and legacy multipart POST endpoints return 405."

  log "6/11 [Clean] Creating upload session via Web UI BFF and uploading 640x480 PNG directly to Quarantine..."
  sample_png="${TMP_DIR}/sample-640x480.png"
  sample_png_curl="${TMP_DIR_CURL}/sample-640x480.png"
  decode_base64 "${sample_png}"
  assert_png_dimensions "${sample_png}" 640 480
  png_size="$(wc -c <"${sample_png}" | tr -d ' \r\n')"
  [ "${png_size}" = "1587" ] || fail "Embedded PNG fixture size mismatch: expected 1587 bytes, got '${png_size}'."

  clean_session_body="${TMP_DIR}/clean-session.json"
  clean_session_status="$(curl -sS --connect-timeout 5 --max-time 15 -o "${clean_session_body}" -w '%{http_code}' \
    -X POST \
    -H 'Content-Type: application/json' \
    -d "{\"filename\":\"sample-640x480.png\",\"contentType\":\"image/png\",\"sizeBytes\":${png_size}}" \
    "http://localhost:${WEB_PORT}/api/spaces/${DEFAULT_SPACE_ID}/objects/upload-sessions")"
  if [ "${clean_session_status}" != "201" ]; then
    cat "${clean_session_body}" >&2 || true
    fail "Clean upload-session creation returned HTTP ${clean_session_status} (expected 201)."
  fi

  clean_obj_id="$(extract_json_string objectId <"${clean_session_body}")"
  clean_key="$(extract_json_string objectKey <"${clean_session_body}")"
  clean_put_url="$(extract_json_string url <"${clean_session_body}")"
  clean_status="$(extract_json_string status <"${clean_session_body}")"
  clean_ct="$(extract_json_string Content-Type <"${clean_session_body}")"
  clean_range="$(extract_json_string X-Goog-Content-Length-Range <"${clean_session_body}")"
  clean_hdr_obj="$(extract_json_string X-Goog-Meta-Cosm-Object-Id <"${clean_session_body}")"
  clean_hdr_job="$(extract_json_string X-Goog-Meta-Cosm-Job-Id <"${clean_session_body}")"

  [ -n "${clean_obj_id}" ] && [ -n "${clean_key}" ] && [ -n "${clean_put_url}" ] || {
    cat "${clean_session_body}" >&2 || true
    fail "Failed to parse Clean upload session response."
  }
  [ "${clean_status}" = "quarantined" ] || fail "Expected initial status='quarantined', got '${clean_status}'."
  case "${clean_put_url}" in
    "http://localhost:${GCS_PORT}/${GCS_BUCKET_QUARANTINE}/"*) ;;
    *) fail "Signed PUT URL did not target local Quarantine bucket: ${clean_put_url}" ;;
  esac

  pre_scan_dist="$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${clean_obj_id}/types/original")"
  [ "${pre_scan_dist}" = "404" ] || fail "Quarantined object must not be served by Distribution Service (got HTTP ${pre_scan_dist})."

  cors_status="$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' -X OPTIONS \
    -H "Origin: http://localhost:${WEB_PORT}" \
    -H "Access-Control-Request-Method: PUT" \
    -H "Access-Control-Request-Headers: Content-Type,X-Goog-Content-Length-Range,X-Goog-Meta-Cosm-Object-Id,X-Goog-Meta-Cosm-Job-Id" \
    "${clean_put_url}")"
  case "${cors_status}" in
    200|204) ;;
    *) fail "CORS preflight OPTIONS to signed PUT URL returned HTTP ${cors_status}." ;;
  esac

  clean_put_status="$(curl -sS --connect-timeout 5 --max-time 30 -o /dev/null -w '%{http_code}' \
    -X PUT \
    -H "Content-Type: ${clean_ct}" \
    -H "X-Goog-Content-Length-Range: ${clean_range}" \
    -H "X-Goog-Meta-Cosm-Object-Id: ${clean_hdr_obj}" \
    -H "X-Goog-Meta-Cosm-Job-Id: ${clean_hdr_job}" \
    --data-binary @"${sample_png_curl}" \
    "${clean_put_url}")"
  case "${clean_put_status}" in
    200|201) ;;
    *) fail "Direct PUT of Clean PNG to Quarantine failed with HTTP ${clean_put_status}." ;;
  esac
  log "[Clean] Direct PUT succeeded for objectId=${clean_obj_id} (${png_size} bytes)."

  log "7/11 [Clean] Polling Ingestion API until active / original=ready / thumbnail_png=ready..."
  detail_body="${TMP_DIR}/clean-detail.json"
  obj_status="quarantined"
  orig_status="pending"
  thumb_status="pending"
  elapsed=0
  poll_timeout=60
  while [ "${elapsed}" -lt "${poll_timeout}" ]; do
    detail_status="$(curl -sS --connect-timeout 5 --max-time 10 -o "${detail_body}" -w '%{http_code}' \
      "http://localhost:${INGESTION_API_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${clean_obj_id}")"
    [ "${detail_status}" = "200" ] || fail "GET clean object detail returned HTTP ${detail_status}."
    obj_status="$(extract_object_status <"${detail_body}")"
    orig_status="$(extract_type_status original <"${detail_body}")"
    thumb_status="$(extract_type_status thumbnail_png <"${detail_body}")"
    if [ "${obj_status}" = "active" ] && [ "${orig_status}" = "ready" ] && [ "${thumb_status}" = "ready" ]; then
      break
    fi
    if [ "${obj_status}" = "rejected" ] || [ "${orig_status}" = "failed" ] || [ "${thumb_status}" = "failed" ]; then
      cat "${detail_body}" >&2 || true
      fail "Clean PNG entered failed/rejected state (obj=${obj_status}, orig=${orig_status}, thumb=${thumb_status})."
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if [ "${obj_status}" != "active" ] || [ "${orig_status}" != "ready" ] || [ "${thumb_status}" != "ready" ]; then
    cat "${detail_body}" >&2 || true
    fail "Timed out waiting for Clean PNG active/ready (obj=${obj_status}, orig=${orig_status}, thumb=${thumb_status})."
  fi
  log "[Clean] Ingestion API reported active / original=ready / thumbnail_png=ready (${elapsed}s)."

  encoded_clean_key="$(encode_gcs_key "${clean_key}")"
  q_clean_code="$(gcs_object_status "${GCS_BUCKET_QUARANTINE}" "${encoded_clean_key}")"
  v_clean_code="$(gcs_object_status "${GCS_BUCKET_VERIFIED}" "${encoded_clean_key}")"
  [ "${q_clean_code}" = "404" ] || fail "Clean object must be deleted from Quarantine (got HTTP ${q_clean_code})."
  [ "${v_clean_code}" = "200" ] || fail "Clean object must exist in Verified (got HTTP ${v_clean_code})."
  log "[Clean] Verified Quarantine deleted (404) and Verified present (200)."

  log "8/11 [Clean] Verifying Web UI list, Distribution Service (200), and Web media proxy PNG dimensions..."
  web_list_body="${TMP_DIR}/web-list-clean.json"
  web_list_status="$(curl -sS --connect-timeout 5 --max-time 10 -o "${web_list_body}" -w '%{http_code}' \
    "http://localhost:${WEB_PORT}/api/spaces/${DEFAULT_SPACE_ID}/objects")"
  [ "${web_list_status}" = "200" ] || fail "Web UI GET objects list returned HTTP ${web_list_status}."
  web_clean_entry="$(extract_array_object "${clean_obj_id}" <"${web_list_body}")"
  [ -n "${web_clean_entry}" ] || fail "Web UI objects list missing clean objectId=${clean_obj_id}."
  web_thumb_status="$(printf '%s' "${web_clean_entry}" | extract_type_status thumbnail_png)"
  [ "${web_thumb_status}" = "ready" ] || fail "Web UI objects list did not report thumbnail_png=ready for objectId=${clean_obj_id} (got '${web_thumb_status}')."

  dist_orig="${TMP_DIR}/dist-original.png"
  dist_orig_hdr="${TMP_DIR}/dist-original.hdr"
  dist_thumb="${TMP_DIR}/dist-thumbnail.png"
  dist_thumb_hdr="${TMP_DIR}/dist-thumbnail.hdr"

  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${dist_orig}" -D "${dist_orig_hdr}" -w '%{http_code}' \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${clean_obj_id}/types/original")"
  [ "${code}" = "200" ] || fail "Distribution Service original returned HTTP ${code} (expected 200)."
  grep -iq '^content-type:[[:space:]]*image/png' "${dist_orig_hdr}" || fail "Distribution Service original Content-Type is not image/png."
  assert_png_dimensions "${dist_orig}" 640 480

  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${dist_thumb}" -D "${dist_thumb_hdr}" -w '%{http_code}' \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${clean_obj_id}/types/thumbnail_png")"
  [ "${code}" = "200" ] || fail "Distribution Service thumbnail_png returned HTTP ${code} (expected 200)."
  grep -iq '^content-type:[[:space:]]*image/png' "${dist_thumb_hdr}" || fail "Distribution Service thumbnail_png Content-Type is not image/png."
  assert_png_dimensions "${dist_thumb}" 320 240

  web_orig="${TMP_DIR}/web-original.png"
  web_thumb="${TMP_DIR}/web-thumbnail.png"
  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${web_thumb}" -w '%{http_code}' \
    "http://localhost:${WEB_PORT}/api/media/${DEFAULT_SPACE_ID}/${clean_obj_id}/thumbnail_png")"
  [ "${code}" = "200" ] || fail "Web UI media proxy thumbnail_png returned HTTP ${code} (expected 200)."
  assert_png_dimensions "${web_thumb}" 320 240

  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "${web_orig}" -w '%{http_code}' \
    "http://localhost:${WEB_PORT}/api/media/${DEFAULT_SPACE_ID}/${clean_obj_id}/original")"
  [ "${code}" = "200" ] || fail "Web UI media proxy original returned HTTP ${code} (expected 200)."
  assert_png_dimensions "${web_orig}" 640 480

  log "9/11 [Infected] Creating upload session (image/png, 68 bytes) and streaming dynamic in-memory EICAR via PUT..."
  eicar_len="$(build_dynamic_eicar_stream | wc -c | tr -d ' \r\n')"
  [ "${eicar_len}" = "68" ] || fail "Dynamic EICAR payload length mismatch: expected 68, got '${eicar_len}'."

  eicar_session_body="${TMP_DIR}/eicar-session.json"
  eicar_session_status="$(curl -sS --connect-timeout 5 --max-time 15 -o "${eicar_session_body}" -w '%{http_code}' \
    -X POST \
    -H 'Content-Type: application/json' \
    -d '{"filename":"eicar-probe.png","contentType":"image/png","sizeBytes":68}' \
    "http://localhost:${WEB_PORT}/api/spaces/${DEFAULT_SPACE_ID}/objects/upload-sessions")"
  if [ "${eicar_session_status}" != "201" ]; then
    cat "${eicar_session_body}" >&2 || true
    fail "EICAR upload-session creation returned HTTP ${eicar_session_status} (expected 201)."
  fi

  eicar_obj_id="$(extract_json_string objectId <"${eicar_session_body}")"
  eicar_key="$(extract_json_string objectKey <"${eicar_session_body}")"
  eicar_put_url="$(extract_json_string url <"${eicar_session_body}")"
  eicar_ct="$(extract_json_string Content-Type <"${eicar_session_body}")"
  eicar_range="$(extract_json_string X-Goog-Content-Length-Range <"${eicar_session_body}")"
  eicar_hdr_obj="$(extract_json_string X-Goog-Meta-Cosm-Object-Id <"${eicar_session_body}")"
  eicar_hdr_job="$(extract_json_string X-Goog-Meta-Cosm-Job-Id <"${eicar_session_body}")"
  [ -n "${eicar_obj_id}" ] && [ -n "${eicar_key}" ] && [ -n "${eicar_put_url}" ] || {
    cat "${eicar_session_body}" >&2 || true
    fail "Failed to parse EICAR upload session response."
  }

  eicar_put_status="$(build_dynamic_eicar_stream | curl -sS --connect-timeout 5 --max-time 30 -o /dev/null -w '%{http_code}' \
    -X PUT \
    -H "Content-Type: ${eicar_ct}" \
    -H "X-Goog-Content-Length-Range: ${eicar_range}" \
    -H "X-Goog-Meta-Cosm-Object-Id: ${eicar_hdr_obj}" \
    -H "X-Goog-Meta-Cosm-Job-Id: ${eicar_hdr_job}" \
    --data-binary @- \
    "${eicar_put_url}")"
  case "${eicar_put_status}" in
    200|201) ;;
    *) fail "Direct PUT of dynamic EICAR payload to Quarantine failed with HTTP ${eicar_put_status}." ;;
  esac
  log "[Infected] Direct in-memory PUT succeeded for objectId=${eicar_obj_id} (68 bytes, no disk write)."

  log "10/11 [Infected] Polling Ingestion API until real clamd triggers rejected / failed..."
  eicar_detail_body="${TMP_DIR}/eicar-detail.json"
  e_obj_status="quarantined"
  e_orig_status="pending"
  e_thumb_status="pending"
  elapsed=0
  while [ "${elapsed}" -lt "${poll_timeout}" ]; do
    e_detail_status="$(curl -sS --connect-timeout 5 --max-time 10 -o "${eicar_detail_body}" -w '%{http_code}' \
      "http://localhost:${INGESTION_API_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${eicar_obj_id}")"
    [ "${e_detail_status}" = "200" ] || fail "GET EICAR object detail returned HTTP ${e_detail_status}."
    e_obj_status="$(extract_object_status <"${eicar_detail_body}")"
    e_orig_status="$(extract_type_status original <"${eicar_detail_body}")"
    e_thumb_status="$(extract_type_status thumbnail_png <"${eicar_detail_body}")"
    if [ "${e_obj_status}" = "rejected" ]; then
      break
    fi
    if [ "${e_obj_status}" = "active" ]; then
      cat "${eicar_detail_body}" >&2 || true
      fail "SECURITY FAILURE: EICAR payload was promoted to active!"
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if [ "${e_obj_status}" != "rejected" ] || [ "${e_orig_status}" != "failed" ] || [ "${e_thumb_status}" != "failed" ]; then
    cat "${eicar_detail_body}" >&2 || true
    fail "Expected EICAR to reach rejected/failed/failed (got obj=${e_obj_status}, orig=${e_orig_status}, thumb=${e_thumb_status})."
  fi
  grep -iq 'eicar' "${eicar_detail_body}" || {
    cat "${eicar_detail_body}" >&2 || true
    fail "Expected real clamd EICAR signature in rejected errorMessage."
  }
  grep -Fq '"storageObjectKey":null' "${eicar_detail_body}" || {
    cat "${eicar_detail_body}" >&2 || true
    fail "Expected storageObjectKey to be null on rejected object_types."
  }
  log "[Infected] Verified rejected / failed / failed with EICAR signature (${elapsed}s)."

  log "11/11 [Infected] Verifying Quarantine deleted (404), Verified absent (404), and delivery blocked (404)..."
  encoded_eicar_key="$(encode_gcs_key "${eicar_key}")"
  q_eicar_code="$(gcs_object_status "${GCS_BUCKET_QUARANTINE}" "${encoded_eicar_key}")"
  v_eicar_code="$(gcs_object_status "${GCS_BUCKET_VERIFIED}" "${encoded_eicar_key}")"
  [ "${q_eicar_code}" = "404" ] || fail "Infected object must be deleted from Quarantine (got HTTP ${q_eicar_code})."
  [ "${v_eicar_code}" = "404" ] || fail "Infected object must never exist in Verified (got HTTP ${v_eicar_code})."

  for blocked_url in \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${eicar_obj_id}/types/original" \
    "http://localhost:${DISTRIBUTION_SERVICE_PORT}/api/v1/spaces/${DEFAULT_SPACE_ID}/objects/${eicar_obj_id}/types/thumbnail_png" \
    "http://localhost:${WEB_PORT}/api/media/${DEFAULT_SPACE_ID}/${eicar_obj_id}/original" \
    "http://localhost:${WEB_PORT}/api/media/${DEFAULT_SPACE_ID}/${eicar_obj_id}/thumbnail_png"; do
    bcode="$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' "${blocked_url}")"
    [ "${bcode}" = "404" ] || fail "Expected HTTP 404 for infected delivery URL ${blocked_url} (got ${bcode})."
  done

  web_list_final="${TMP_DIR}/web-list-final.json"
  web_list_final_status="$(curl -sS --connect-timeout 5 --max-time 10 -o "${web_list_final}" -w '%{http_code}' \
    "http://localhost:${WEB_PORT}/api/spaces/${DEFAULT_SPACE_ID}/objects")"
  [ "${web_list_final_status}" = "200" ] || fail "Final Web UI objects list returned HTTP ${web_list_final_status}."
  web_eicar_entry="$(extract_array_object "${eicar_obj_id}" <"${web_list_final}")"
  [ -n "${web_eicar_entry}" ] || fail "Web UI objects list missing rejected objectId=${eicar_obj_id}."
  web_eicar_status="$(printf '%s' "${web_eicar_entry}" | extract_object_status)"
  [ "${web_eicar_status}" = "rejected" ] || fail "Web UI objects list did not report status='rejected' for objectId=${eicar_obj_id} (got '${web_eicar_status}')."

  TEST_PASSED=1
  log "All 5-service + real ClamAV E2E smoke tests (Clean PNG & dynamic EICAR) passed."
}

main "$@"
