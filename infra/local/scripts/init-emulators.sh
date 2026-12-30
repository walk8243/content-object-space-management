#!/bin/sh
set -eu

GCS_EMULATOR_URL="${GCS_EMULATOR_URL:-http://gcs-emulator:4443}"
PUBSUB_EMULATOR_URL="${PUBSUB_EMULATOR_URL:-http://pubsub-emulator:8085}"
GCP_PROJECT_ID="${GCP_PROJECT_ID:-cosm-local}"

GCS_BUCKET_QUARANTINE="${GCS_BUCKET_QUARANTINE:-cosm-quarantine-local}"
GCS_BUCKET_VERIFIED="${GCS_BUCKET_VERIFIED:-cosm-verified-local}"

PUBSUB_TOPIC_CONVERSION_JOBS="${PUBSUB_TOPIC_CONVERSION_JOBS:-cosm-conversion-jobs}"
PUBSUB_SUBSCRIPTION_CONVERSION_JOBS="${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS:-cosm-conversion-jobs-worker}"
PUBSUB_TOPIC_CONVERSION_JOBS_DLQ="${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ:-cosm-conversion-jobs-dlq}"
PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ="${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ:-cosm-conversion-jobs-dlq-ingestion}"
PUBSUB_JOBS_ACK_DEADLINE_SECONDS="${PUBSUB_JOBS_ACK_DEADLINE_SECONDS:-60}"
PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS="${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS:-5}"
PUBSUB_JOBS_RETRY_MIN_BACKOFF="${PUBSUB_JOBS_RETRY_MIN_BACKOFF:-10s}"
PUBSUB_JOBS_RETRY_MAX_BACKOFF="${PUBSUB_JOBS_RETRY_MAX_BACKOFF:-300s}"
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

validate_int_range() {
  name="$1"
  val="$2"
  min="$3"
  max="$4"

  case "${val}" in
    '' | *[!0-9]*)
      fail "${name} must be an integer between ${min} and ${max} (got '${val}')."
      ;;
  esac
  if [ "${val}" -lt "${min}" ] || [ "${val}" -gt "${max}" ]; then
    fail "${name} must be between ${min} and ${max} (got '${val}')."
  fi
}

jobs_subscription_matches_policy() {
  dlq_topic_full="projects/${GCP_PROJECT_ID}/topics/${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}"
  grep -Eq "\"ackDeadlineSeconds\"[[:space:]]*:[[:space:]]*${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}([^0-9]|$)" "${RESP_FILE}" \
    && grep -Eq "\"deadLetterTopic\"[[:space:]]*:[[:space:]]*\"${dlq_topic_full}\"" "${RESP_FILE}" \
    && grep -Eq "\"maxDeliveryAttempts\"[[:space:]]*:[[:space:]]*${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}([^0-9]|$)" "${RESP_FILE}"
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

ensure_pubsub_jobs_worker_subscription() {
  sub_name="projects/${GCP_PROJECT_ID}/subscriptions/${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}"
  topic_full="projects/${GCP_PROJECT_ID}/topics/${PUBSUB_TOPIC_CONVERSION_JOBS}"
  dlq_topic_full="projects/${GCP_PROJECT_ID}/topics/${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}"
  url="${PUBSUB_EMULATOR_URL}/v1/${sub_name}"

  policy_fields="\"ackDeadlineSeconds\":${PUBSUB_JOBS_ACK_DEADLINE_SECONDS},\"deadLetterPolicy\":{\"deadLetterTopic\":\"${dlq_topic_full}\",\"maxDeliveryAttempts\":${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}},\"retryPolicy\":{\"minimumBackoff\":\"${PUBSUB_JOBS_RETRY_MIN_BACKOFF}\",\"maximumBackoff\":\"${PUBSUB_JOBS_RETRY_MAX_BACKOFF}\"}"
  create_body="{\"topic\":\"${topic_full}\",${policy_fields}}"
  patch_body="{\"subscription\":{\"name\":\"${sub_name}\",${policy_fields}},\"updateMask\":\"ackDeadlineSeconds,deadLetterPolicy,retryPolicy\"}"

  status="$(
    curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
      -X PUT "${url}" \
      -H 'Content-Type: application/json' \
      -d "${create_body}"
  )"

  case "${status}" in
    200 | 201)
      log "Created Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' (topic: '${PUBSUB_TOPIC_CONVERSION_JOBS}', ackDeadlineSeconds=${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}, maxDeliveryAttempts=${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}, HTTP ${status})."
      ;;
    409)
      log "Already exists: Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' (HTTP 409); syncing policy..."
      patch_status="$(
        curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
          -X PATCH "${url}" \
          -H 'Content-Type: application/json' \
          -d "${patch_body}"
      )"
      case "${patch_status}" in
        200)
          log "Synced Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' policy via PATCH (HTTP 200)."
          ;;
        400 | 404 | 405 | 501)
          log "PATCH returned HTTP ${patch_status} for '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}'; verifying existing policy via GET..."
          get_status="$(
            curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
              "${url}"
          )"
          if [ "${get_status}" != "200" ]; then
            printf '[emulator-init] Response body:\n' >&2
            cat "${RESP_FILE}" >&2
            printf '\n' >&2
            fail "Failed to GET existing Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' (HTTP ${get_status})."
          fi
          if jobs_subscription_matches_policy; then
            log "Existing Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' policy already matches desired settings."
          else
            log "Existing policy differs for '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}'; recreating subscription as emulator fallback..."
            del_status="$(
              curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
                -X DELETE "${url}"
            )"
            case "${del_status}" in
              200 | 204 | 404) ;;
              *)
                printf '[emulator-init] Response body:\n' >&2
                cat "${RESP_FILE}" >&2
                printf '\n' >&2
                fail "Failed to DELETE Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' during fallback sync (HTTP ${del_status})."
                ;;
            esac
            recreate_status="$(
              curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
                -X PUT "${url}" \
                -H 'Content-Type: application/json' \
                -d "${create_body}"
            )"
            case "${recreate_status}" in
              200 | 201)
                log "Recreated Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' with desired policy (HTTP ${recreate_status})."
                ;;
              *)
                printf '[emulator-init] Response body:\n' >&2
                cat "${RESP_FILE}" >&2
                printf '\n' >&2
                fail "Failed to recreate Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' (HTTP ${recreate_status})."
                ;;
            esac
          fi
          ;;
        *)
          printf '[emulator-init] Response body:\n' >&2
          cat "${RESP_FILE}" >&2
          printf '\n' >&2
          fail "Failed to PATCH Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' (HTTP ${patch_status})."
          ;;
      esac
      ;;
    *)
      printf '[emulator-init] Response body:\n' >&2
      cat "${RESP_FILE}" >&2
      printf '\n' >&2
      fail "Failed to create Cloud Pub/Sub subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' (HTTP ${status})."
      ;;
  esac
}

main() {
  validate_int_range "PUBSUB_JOBS_ACK_DEADLINE_SECONDS" "${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}" 10 600
  validate_int_range "PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS" "${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}" 5 100

  wait_for_url "Cloud Storage emulator" "${GCS_EMULATOR_URL}/storage/v1/b"
  wait_for_url "Cloud Pub/Sub emulator" "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/topics"

  ensure_gcs_bucket "${GCS_BUCKET_QUARANTINE}"
  ensure_gcs_bucket "${GCS_BUCKET_VERIFIED}"

  # Initialize DLQ topic and its subscription before the jobs worker subscription
  # so deadLetterPolicy never hits 404 or forwards messages to an unsubscribed topic.
  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_JOBS}"
  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ}"
  ensure_pubsub_jobs_worker_subscription

  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_RESULTS}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_CONVERSION_RESULTS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS}"

  log "All emulator resources are initialized."
}

main "$@"
