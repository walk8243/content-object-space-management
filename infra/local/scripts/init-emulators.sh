#!/bin/sh
set -eu

GCS_EMULATOR_URL="${GCS_EMULATOR_URL:-http://gcs-emulator:4443}"
PUBSUB_EMULATOR_URL="${PUBSUB_EMULATOR_URL:-http://pubsub-emulator:8085}"
GCP_PROJECT_ID="${GCP_PROJECT_ID:-cosm-local}"

GCS_BUCKET_QUARANTINE="${GCS_BUCKET_QUARANTINE:-cosm-quarantine-local}"
GCS_BUCKET_VERIFIED="${GCS_BUCKET_VERIFIED:-cosm-verified-local}"

PUBSUB_TOPIC_CONVERSION_JOBS="${PUBSUB_TOPIC_CONVERSION_JOBS:-cosm-conversion-jobs}"
PUBSUB_SUBSCRIPTION_CONVERSION_JOBS="${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS:-cosm-conversion-jobs-worker}"
PUBSUB_TOPIC_CONVERSION_RESULTS="${PUBSUB_TOPIC_CONVERSION_RESULTS:-cosm-conversion-results}"
PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS="${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS:-cosm-conversion-results-ingestion}"

WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-60}"

RESP_FILE="$(mktemp /tmp/cosm-init-resp.XXXXXX)"
trap 'rm -f "${RESP_FILE}"' EXIT

log() {
  printf '[emulator-init] %s\n' "$*"
}

fail() {
  printf '[emulator-init] ERROR: %s\n' "$*" >&2
  exit 1
}

wait_for_url() {
  name="$1"
  url="$2"
  elapsed=0

  log "Waiting for ${name} (${url}) ..."
  while ! curl -fsS --connect-timeout 2 --max-time 5 -o /dev/null "${url}"; do
    if [ "${elapsed}" -ge "${WAIT_TIMEOUT_SECONDS}" ]; then
      fail "Timed out after ${WAIT_TIMEOUT_SECONDS}s waiting for ${name} (${url})"
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  log "${name} is ready (${elapsed}s)."
}

check_idempotent_status() {
  resource_desc="$1"
  status="$2"

  case "${status}" in
    200 | 201)
      log "Created ${resource_desc} (HTTP ${status})."
      ;;
    409)
      log "Already exists: ${resource_desc} (HTTP 409)."
      ;;
    *)
      printf '[emulator-init] Response body:\n' >&2
      cat "${RESP_FILE}" >&2
      printf '\n' >&2
      fail "Failed to create ${resource_desc} (HTTP ${status})."
      ;;
  esac
}

ensure_gcs_bucket() {
  bucket="$1"
  url="${GCS_EMULATOR_URL}/storage/v1/b?project=${GCP_PROJECT_ID}"
  status="$(
    curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
      -X POST "${url}" \
      -H 'Content-Type: application/json' \
      -d "{\"name\":\"${bucket}\"}"
  )"
  check_idempotent_status "Cloud Storage bucket '${bucket}'" "${status}"
}

ensure_pubsub_topic() {
  topic="$1"
  url="${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/topics/${topic}"
  status="$(
    curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
      -X PUT "${url}" \
      -H 'Content-Type: application/json' \
      -d '{}'
  )"
  check_idempotent_status "Cloud Pub/Sub topic '${topic}'" "${status}"
}

ensure_pubsub_subscription() {
  topic="$1"
  subscription="$2"
  url="${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${subscription}"
  status="$(
    curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
      -X PUT "${url}" \
      -H 'Content-Type: application/json' \
      -d "{\"topic\":\"projects/${GCP_PROJECT_ID}/topics/${topic}\"}"
  )"
  check_idempotent_status "Cloud Pub/Sub subscription '${subscription}' (topic: '${topic}')" "${status}"
}

main() {
  wait_for_url "Cloud Storage emulator" "${GCS_EMULATOR_URL}/storage/v1/b"
  wait_for_url "Cloud Pub/Sub emulator" "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/topics"

  ensure_gcs_bucket "${GCS_BUCKET_QUARANTINE}"
  ensure_gcs_bucket "${GCS_BUCKET_VERIFIED}"

  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_JOBS}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_CONVERSION_JOBS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}"

  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_RESULTS}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_CONVERSION_RESULTS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS}"

  log "All emulator resources are initialized."
}

main "$@"
