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

PUBSUB_TOPIC_QUARANTINE_EVENTS="${PUBSUB_TOPIC_QUARANTINE_EVENTS:-cosm-quarantine-events}"
PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS="${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS:-cosm-quarantine-events-worker}"
PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ="${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ:-cosm-quarantine-events-dlq}"
PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ="${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ:-cosm-quarantine-events-dlq-ingestion}"
PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS="${PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS:-60}"
PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS="${PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS:-5}"
PUBSUB_QUARANTINE_RETRY_MIN_BACKOFF="${PUBSUB_QUARANTINE_RETRY_MIN_BACKOFF:-10s}"
PUBSUB_QUARANTINE_RETRY_MAX_BACKOFF="${PUBSUB_QUARANTINE_RETRY_MAX_BACKOFF:-300s}"
PUBSUB_TOPIC_SCAN_RESULTS="${PUBSUB_TOPIC_SCAN_RESULTS:-cosm-scan-results}"
PUBSUB_SUBSCRIPTION_SCAN_RESULTS="${PUBSUB_SUBSCRIPTION_SCAN_RESULTS:-cosm-scan-results-ingestion}"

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

worker_subscription_matches_policy() {
  dlq_topic="$1"
  ack_deadline_seconds="$2"
  max_delivery_attempts="$3"
  dlq_topic_full="projects/${GCP_PROJECT_ID}/topics/${dlq_topic}"
  grep -Eq "\"ackDeadlineSeconds\"[[:space:]]*:[[:space:]]*${ack_deadline_seconds}([^0-9]|$)" "${RESP_FILE}" \
    && grep -Eq "\"deadLetterTopic\"[[:space:]]*:[[:space:]]*\"${dlq_topic_full}\"" "${RESP_FILE}" \
    && grep -Eq "\"maxDeliveryAttempts\"[[:space:]]*:[[:space:]]*${max_delivery_attempts}([^0-9]|$)" "${RESP_FILE}"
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

ensure_pubsub_worker_subscription_with_dlq() {
  subscription="$1"
  topic="$2"
  dlq_topic="$3"
  ack_deadline_seconds="$4"
  max_delivery_attempts="$5"
  retry_min_backoff="$6"
  retry_max_backoff="$7"

  sub_name="projects/${GCP_PROJECT_ID}/subscriptions/${subscription}"
  topic_full="projects/${GCP_PROJECT_ID}/topics/${topic}"
  dlq_topic_full="projects/${GCP_PROJECT_ID}/topics/${dlq_topic}"
  url="${PUBSUB_EMULATOR_URL}/v1/${sub_name}"

  policy_fields="\"ackDeadlineSeconds\":${ack_deadline_seconds},\"deadLetterPolicy\":{\"deadLetterTopic\":\"${dlq_topic_full}\",\"maxDeliveryAttempts\":${max_delivery_attempts}},\"retryPolicy\":{\"minimumBackoff\":\"${retry_min_backoff}\",\"maximumBackoff\":\"${retry_max_backoff}\"}"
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
      log "Created Cloud Pub/Sub subscription '${subscription}' (topic: '${topic}', ackDeadlineSeconds=${ack_deadline_seconds}, maxDeliveryAttempts=${max_delivery_attempts}, HTTP ${status})."
      ;;
    409)
      log "Already exists: Cloud Pub/Sub subscription '${subscription}' (HTTP 409); syncing policy..."
      patch_status="$(
        curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
          -X PATCH "${url}" \
          -H 'Content-Type: application/json' \
          -d "${patch_body}"
      )"
      case "${patch_status}" in
        200)
          log "Synced Cloud Pub/Sub subscription '${subscription}' policy via PATCH (HTTP 200)."
          ;;
        400 | 404 | 405 | 501)
          log "PATCH returned HTTP ${patch_status} for '${subscription}'; verifying existing policy via GET..."
          get_status="$(
            curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' \
              "${url}"
          )"
          if [ "${get_status}" != "200" ]; then
            printf '[emulator-init] Response body:\n' >&2
            cat "${RESP_FILE}" >&2
            printf '\n' >&2
            fail "Failed to GET existing Cloud Pub/Sub subscription '${subscription}' (HTTP ${get_status})."
          fi
          if worker_subscription_matches_policy "${dlq_topic}" "${ack_deadline_seconds}" "${max_delivery_attempts}"; then
            log "Existing Cloud Pub/Sub subscription '${subscription}' policy already matches desired settings."
          else
            log "Existing policy differs for '${subscription}'; recreating subscription as emulator fallback..."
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
                fail "Failed to DELETE Cloud Pub/Sub subscription '${subscription}' during fallback sync (HTTP ${del_status})."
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
                log "Recreated Cloud Pub/Sub subscription '${subscription}' with desired policy (HTTP ${recreate_status})."
                ;;
              *)
                printf '[emulator-init] Response body:\n' >&2
                cat "${RESP_FILE}" >&2
                printf '\n' >&2
                fail "Failed to recreate Cloud Pub/Sub subscription '${subscription}' (HTTP ${recreate_status})."
                ;;
            esac
          fi
          ;;
        *)
          printf '[emulator-init] Response body:\n' >&2
          cat "${RESP_FILE}" >&2
          printf '\n' >&2
          fail "Failed to PATCH Cloud Pub/Sub subscription '${subscription}' (HTTP ${patch_status})."
          ;;
      esac
      ;;
    *)
      printf '[emulator-init] Response body:\n' >&2
      cat "${RESP_FILE}" >&2
      printf '\n' >&2
      fail "Failed to create Cloud Pub/Sub subscription '${subscription}' (HTTP ${status})."
      ;;
  esac
}

main() {
  validate_int_range "PUBSUB_JOBS_ACK_DEADLINE_SECONDS" "${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}" 10 600
  validate_int_range "PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS" "${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}" 5 100
  validate_int_range "PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS" "${PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS}" 10 600
  validate_int_range "PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS" "${PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS}" 5 100

  wait_for_url "Cloud Storage emulator" "${GCS_EMULATOR_URL}/storage/v1/b"
  wait_for_url "Cloud Pub/Sub emulator" "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/topics"

  ensure_gcs_bucket "${GCS_BUCKET_QUARANTINE}"
  ensure_gcs_bucket "${GCS_BUCKET_VERIFIED}"

  # Initialize DLQ topic and its subscription before each worker subscription
  # so deadLetterPolicy never hits 404 or forwards messages to an unsubscribed topic.
  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_JOBS}"
  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ}"
  ensure_pubsub_worker_subscription_with_dlq \
    "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" \
    "${PUBSUB_TOPIC_CONVERSION_JOBS}" \
    "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" \
    "${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}" \
    "${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}" \
    "${PUBSUB_JOBS_RETRY_MIN_BACKOFF}" \
    "${PUBSUB_JOBS_RETRY_MAX_BACKOFF}"

  ensure_pubsub_topic "${PUBSUB_TOPIC_CONVERSION_RESULTS}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_CONVERSION_RESULTS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS}"

  ensure_pubsub_topic "${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ}" "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ}"
  ensure_pubsub_topic "${PUBSUB_TOPIC_QUARANTINE_EVENTS}"
  ensure_pubsub_worker_subscription_with_dlq \
    "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}" \
    "${PUBSUB_TOPIC_QUARANTINE_EVENTS}" \
    "${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ}" \
    "${PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS}" \
    "${PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS}" \
    "${PUBSUB_QUARANTINE_RETRY_MIN_BACKOFF}" \
    "${PUBSUB_QUARANTINE_RETRY_MAX_BACKOFF}"

  ensure_pubsub_topic "${PUBSUB_TOPIC_SCAN_RESULTS}"
  ensure_pubsub_subscription "${PUBSUB_TOPIC_SCAN_RESULTS}" "${PUBSUB_SUBSCRIPTION_SCAN_RESULTS}"

  log "All emulator resources are initialized."
}

main "$@"
