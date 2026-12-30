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
PUBSUB_TOPIC_CONVERSION_RESULTS="${PUBSUB_TOPIC_CONVERSION_RESULTS:-cosm-conversion-results}"
PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS="${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS:-cosm-conversion-results-ingestion}"

RESP_FILE="$(mktemp /tmp/cosm-smoke-resp.XXXXXX)"
trap 'rm -f "${RESP_FILE}"' EXIT

log() {
  printf '[smoke-checks] %s\n' "$*"
}

fail() {
  printf '[smoke-checks] ERROR: %s\n' "$*" >&2
  exit 1
}

dump_response() {
  if [ -s "${RESP_FILE}" ]; then
    printf '[smoke-checks] Response body:\n' >&2
    cat "${RESP_FILE}" >&2
    printf '\n' >&2
  fi
}

http_req() {
  curl -sS --connect-timeout 5 --max-time 15 -o "${RESP_FILE}" -w '%{http_code}' "$@"
}

assert_status() {
  desc="$1"
  actual="$2"
  shift 2
  for expected in "$@"; do
    if [ "${actual}" = "${expected}" ]; then
      return 0
    fi
  done
  dump_response
  fail "${desc}: unexpected HTTP status ${actual} (expected: $*)"
}

verify_gcs() {
  log "Checking Cloud Storage buckets..."
  status="$(http_req "${GCS_EMULATOR_URL}/storage/v1/b?project=${GCP_PROJECT_ID}")"
  assert_status "List GCS buckets" "${status}" 200

  for bucket in "${GCS_BUCKET_QUARANTINE}" "${GCS_BUCKET_VERIFIED}"; do
    if ! grep -Eq "\"name\"[[:space:]]*:[[:space:]]*\"${bucket}\"" "${RESP_FILE}"; then
      dump_response
      fail "Expected GCS bucket '${bucket}' not found in bucket list."
    fi
    log "Verified GCS bucket exists: ${bucket}"
  done

  obj_name="smoke/test.txt"
  obj_encoded="smoke%2Ftest.txt"
  payload="hello cosm smoke"

  log "Uploading test object to ${GCS_BUCKET_VERIFIED}/${obj_name}..."
  status="$(http_req -X POST \
    -H 'Content-Type: text/plain' \
    --data "${payload}" \
    "${GCS_EMULATOR_URL}/upload/storage/v1/b/${GCS_BUCKET_VERIFIED}/o?uploadType=media&name=${obj_name}")"
  assert_status "Upload GCS object" "${status}" 200 201

  log "Downloading test object from ${GCS_BUCKET_VERIFIED}/${obj_name}..."
  status="$(http_req "${GCS_EMULATOR_URL}/storage/v1/b/${GCS_BUCKET_VERIFIED}/o/${obj_encoded}?alt=media")"
  assert_status "Download GCS object" "${status}" 200
  actual_body="$(cat "${RESP_FILE}")"
  if [ "${actual_body}" != "${payload}" ]; then
    fail "GCS object payload mismatch: expected '${payload}', got '${actual_body}'."
  fi
  log "Verified GCS object content matches uploaded payload."

  log "Deleting test object from ${GCS_BUCKET_VERIFIED}/${obj_name}..."
  status="$(http_req -X DELETE "${GCS_EMULATOR_URL}/storage/v1/b/${GCS_BUCKET_VERIFIED}/o/${obj_encoded}")"
  assert_status "Delete GCS object" "${status}" 200 204

  log "Confirming deleted object returns HTTP 404..."
  status="$(http_req "${GCS_EMULATOR_URL}/storage/v1/b/${GCS_BUCKET_VERIFIED}/o/${obj_encoded}?alt=media")"
  assert_status "Verify GCS object deleted" "${status}" 404
  log "Cloud Storage checks passed."
}

verify_pubsub_resources() {
  log "Checking Cloud Pub/Sub topics..."
  status="$(http_req "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/topics")"
  assert_status "List Pub/Sub topics" "${status}" 200

  for topic in "${PUBSUB_TOPIC_CONVERSION_JOBS}" "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" "${PUBSUB_TOPIC_CONVERSION_RESULTS}"; do
    full_name="projects/${GCP_PROJECT_ID}/topics/${topic}"
    if ! grep -Fq "\"${full_name}\"" "${RESP_FILE}"; then
      dump_response
      fail "Expected Pub/Sub topic '${full_name}' not found."
    fi
    log "Verified Pub/Sub topic exists: ${full_name}"
  done

  log "Checking Cloud Pub/Sub subscriptions..."
  status="$(http_req "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions")"
  assert_status "List Pub/Sub subscriptions" "${status}" 200

  for sub in "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ}" "${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS}"; do
    full_name="projects/${GCP_PROJECT_ID}/subscriptions/${sub}"
    if ! grep -Fq "\"${full_name}\"" "${RESP_FILE}"; then
      dump_response
      fail "Expected Pub/Sub subscription '${full_name}' not found."
    fi
    log "Verified Pub/Sub subscription exists: ${full_name}"
  done
}

verify_jobs_subscription_policy() {
  sub_url="${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}"
  dlq_topic_full="projects/${GCP_PROJECT_ID}/topics/${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}"

  log "Checking policy on subscription '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}'..."
  status="$(http_req "${sub_url}")"
  assert_status "Get ${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS} metadata" "${status}" 200

  if ! grep -Eq "\"ackDeadlineSeconds\"[[:space:]]*:[[:space:]]*${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}([^0-9]|$)" "${RESP_FILE}"; then
    dump_response
    fail "Expected ackDeadlineSeconds=${PUBSUB_JOBS_ACK_DEADLINE_SECONDS} on '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}'."
  fi
  if ! grep -Eq "\"deadLetterTopic\"[[:space:]]*:[[:space:]]*\"${dlq_topic_full}\"" "${RESP_FILE}"; then
    dump_response
    fail "Expected deadLetterTopic='${dlq_topic_full}' on '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}'."
  fi
  if ! grep -Eq "\"maxDeliveryAttempts\"[[:space:]]*:[[:space:]]*${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}([^0-9]|$)" "${RESP_FILE}"; then
    dump_response
    fail "Expected maxDeliveryAttempts=${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS} on '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}'."
  fi
  log "Verified policy on '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' (ackDeadlineSeconds=${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}, maxDeliveryAttempts=${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS})."
}

verify_jobs_subscription_conflict_sync() {
  sub_url="${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}"
  topic_full="projects/${GCP_PROJECT_ID}/topics/${PUBSUB_TOPIC_CONVERSION_JOBS}"

  log "Verifying 409 Conflict policy sync for '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}'..."
  status="$(http_req -X DELETE "${sub_url}")"
  assert_status "Delete ${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS} before stale recreate" "${status}" 200 204

  status="$(http_req -X PUT \
    -H 'Content-Type: application/json' \
    -d "{\"topic\":\"${topic_full}\",\"ackDeadlineSeconds\":10}" \
    "${sub_url}")"
  assert_status "Recreate stale ${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" "${status}" 200 201

  sh /scripts/init-emulators.sh
  verify_jobs_subscription_policy
  log "Verified 409 Conflict policy sync restored '${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}' settings."
}

verify_pubsub_roundtrip() {
  topic="$1"
  subscription="$2"
  b64_payload="$3"

  log "Testing Pub/Sub roundtrip: topic='${topic}', subscription='${subscription}'..."

  status="$(http_req -X POST \
    -H 'Content-Type: application/json' \
    -d "{\"messages\":[{\"data\":\"${b64_payload}\"}]}" \
    "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/topics/${topic}:publish")"
  assert_status "Publish to ${topic}" "${status}" 200
  if ! grep -Fq '"messageIds"' "${RESP_FILE}"; then
    dump_response
    fail "Publish response for '${topic}' did not contain messageIds."
  fi

  status="$(http_req -X POST \
    -H 'Content-Type: application/json' \
    -d '{"maxMessages":1,"returnImmediately":true}' \
    "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${subscription}:pull")"
  assert_status "Pull from ${subscription}" "${status}" 200
  if ! grep -Fq "\"${b64_payload}\"" "${RESP_FILE}"; then
    dump_response
    fail "Pull response from '${subscription}' did not contain expected payload '${b64_payload}'."
  fi

  ack_id="$(tr -d '\r\n' < "${RESP_FILE}" | sed -n 's/.*"ackId"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')"
  if [ -z "${ack_id}" ]; then
    dump_response
    fail "Failed to extract ackId from pull response for '${subscription}'."
  fi

  status="$(http_req -X POST \
    -H 'Content-Type: application/json' \
    -d "{\"ackIds\":[\"${ack_id}\"]}" \
    "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${subscription}:acknowledge")"
  assert_status "Acknowledge on ${subscription}" "${status}" 200

  status="$(http_req -X POST \
    -H 'Content-Type: application/json' \
    -d '{"maxMessages":1,"returnImmediately":true}' \
    "${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${subscription}:pull")"
  assert_status "Re-pull empty check on ${subscription}" "${status}" 200
  if grep -Fq '"receivedMessages"' "${RESP_FILE}"; then
    dump_response
    fail "Expected empty queue on '${subscription}' after acknowledge, but received messages."
  fi

  log "Verified Pub/Sub roundtrip passed for ${topic} -> ${subscription}."
}

main() {
  verify_gcs
  verify_pubsub_resources
  verify_jobs_subscription_policy
  verify_jobs_subscription_conflict_sync
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_CONVERSION_JOBS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" "Y29zbS1zbW9rZS1qb2Jz"
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ}" "Y29zbS1zbW9rZS1kbHE="
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_CONVERSION_RESULTS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS}" "Y29zbS1zbW9rZS1yZXN1bHRz"
  log "All Cloud Storage and Cloud Pub/Sub API checks passed."
}

main "$@"
