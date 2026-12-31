#!/bin/sh
set -eu

GCS_EMULATOR_URL="${GCS_EMULATOR_URL:-http://gcs-emulator:4443}"
GCS_PUBLIC_HOST="${GCS_PUBLIC_HOST:-localhost:4443}"
PUBSUB_EMULATOR_URL="${PUBSUB_EMULATOR_URL:-http://pubsub-emulator:8085}"
CLAMD_HOST="${CLAMD_HOST:-clamav}"
CLAMD_INTERNAL_PORT="${CLAMD_INTERNAL_PORT:-3310}"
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

PUBSUB_TOPIC_QUARANTINE_EVENTS="${PUBSUB_TOPIC_QUARANTINE_EVENTS:-cosm-quarantine-events}"
PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS="${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS:-cosm-quarantine-events-worker}"
PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ="${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ:-cosm-quarantine-events-dlq}"
PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ="${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ:-cosm-quarantine-events-dlq-ingestion}"
PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS="${PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS:-60}"
PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS="${PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS:-5}"
PUBSUB_TOPIC_SCAN_RESULTS="${PUBSUB_TOPIC_SCAN_RESULTS:-cosm-scan-results}"
PUBSUB_SUBSCRIPTION_SCAN_RESULTS="${PUBSUB_SUBSCRIPTION_SCAN_RESULTS:-cosm-scan-results-ingestion}"

RESP_FILE="$(mktemp /tmp/cosm-smoke-resp.XXXXXX)"
HDR_FILE="$(mktemp /tmp/cosm-smoke-hdr.XXXXXX)"

cleanup_files() {
  rm -f "${RESP_FILE}" "${HDR_FILE}"
}

trap cleanup_files EXIT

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

  for topic in \
    "${PUBSUB_TOPIC_CONVERSION_JOBS}" \
    "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" \
    "${PUBSUB_TOPIC_CONVERSION_RESULTS}" \
    "${PUBSUB_TOPIC_QUARANTINE_EVENTS}" \
    "${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ}" \
    "${PUBSUB_TOPIC_SCAN_RESULTS}"; do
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

  for sub in \
    "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" \
    "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ}" \
    "${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS}" \
    "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}" \
    "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ}" \
    "${PUBSUB_SUBSCRIPTION_SCAN_RESULTS}"; do
    full_name="projects/${GCP_PROJECT_ID}/subscriptions/${sub}"
    if ! grep -Fq "\"${full_name}\"" "${RESP_FILE}"; then
      dump_response
      fail "Expected Pub/Sub subscription '${full_name}' not found."
    fi
    log "Verified Pub/Sub subscription exists: ${full_name}"
  done
}

verify_worker_subscription_policy() {
  subscription="$1"
  dlq_topic="$2"
  ack_deadline="$3"
  max_attempts="$4"
  sub_url="${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${subscription}"
  dlq_topic_full="projects/${GCP_PROJECT_ID}/topics/${dlq_topic}"

  log "Checking policy on subscription '${subscription}'..."
  status="$(http_req "${sub_url}")"
  assert_status "Get ${subscription} metadata" "${status}" 200

  if ! grep -Eq "\"ackDeadlineSeconds\"[[:space:]]*:[[:space:]]*${ack_deadline}([^0-9]|$)" "${RESP_FILE}"; then
    dump_response
    fail "Expected ackDeadlineSeconds=${ack_deadline} on '${subscription}'."
  fi
  if ! grep -Eq "\"deadLetterTopic\"[[:space:]]*:[[:space:]]*\"${dlq_topic_full}\"" "${RESP_FILE}"; then
    dump_response
    fail "Expected deadLetterTopic='${dlq_topic_full}' on '${subscription}'."
  fi
  if ! grep -Eq "\"maxDeliveryAttempts\"[[:space:]]*:[[:space:]]*${max_attempts}([^0-9]|$)" "${RESP_FILE}"; then
    dump_response
    fail "Expected maxDeliveryAttempts=${max_attempts} on '${subscription}'."
  fi
  log "Verified policy on '${subscription}' (ackDeadlineSeconds=${ack_deadline}, maxDeliveryAttempts=${max_attempts})."
}

verify_worker_subscription_conflict_sync() {
  subscription="$1"
  topic="$2"
  dlq_topic="$3"
  ack_deadline="$4"
  max_attempts="$5"
  sub_url="${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${subscription}"
  topic_full="projects/${GCP_PROJECT_ID}/topics/${topic}"

  log "Verifying 409 Conflict policy sync for '${subscription}'..."
  status="$(http_req -X DELETE "${sub_url}")"
  assert_status "Delete ${subscription} before stale recreate" "${status}" 200 204

  status="$(http_req -X PUT \
    -H 'Content-Type: application/json' \
    -d "{\"topic\":\"${topic_full}\",\"ackDeadlineSeconds\":10}" \
    "${sub_url}")"
  assert_status "Recreate stale ${subscription}" "${status}" 200 201

  sh /scripts/init-emulators.sh
  verify_worker_subscription_policy "${subscription}" "${dlq_topic}" "${ack_deadline}" "${max_attempts}"
  log "Verified 409 Conflict policy sync restored '${subscription}' settings."
}

verify_clamd_ping() {
  log "Checking ClamAV clamd TCP ${CLAMD_HOST}:${CLAMD_INTERNAL_PORT} (PING -> PONG)..."
  if command -v nc >/dev/null 2>&1; then
    pong="$(printf 'PING\n' | nc -w 5 "${CLAMD_HOST}" "${CLAMD_INTERNAL_PORT}" | tr -d '\r\n')"
  elif command -v busybox >/dev/null 2>&1; then
    pong="$(printf 'PING\n' | busybox nc -w 5 "${CLAMD_HOST}" "${CLAMD_INTERNAL_PORT}" | tr -d '\r\n')"
  else
    pong="$(printf 'PING\n' | curl -sS --connect-timeout 5 --max-time 10 "telnet://${CLAMD_HOST}:${CLAMD_INTERNAL_PORT}" | tr -d '\r\n')"
  fi

  if [ "${pong}" != "PONG" ]; then
    fail "Expected 'PONG' from clamd at ${CLAMD_HOST}:${CLAMD_INTERNAL_PORT}, got '${pong}'."
  fi
  log "Verified clamd TCP ${CLAMD_HOST}:${CLAMD_INTERNAL_PORT} responded PONG to PING."
}

verify_quarantine_finalize_notifications() {
  q_obj_name="smoke/quarantine-put.png"
  q_obj_encoded="smoke%2Fquarantine-put.png"
  v_obj_name="smoke/verified-put.png"
  v_obj_encoded="smoke%2Fverified-put.png"
  sub_base="${PUBSUB_EMULATOR_URL}/v1/projects/${GCP_PROJECT_ID}/subscriptions/${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}"

  q_signed_query="X-Goog-Algorithm=GOOG4-RSA-SHA256"

  log "Checking CORS preflight headers on Quarantine XML API endpoint..."
  status="$(http_req -D "${HDR_FILE}" -X OPTIONS \
    -H "Host: ${GCS_PUBLIC_HOST}" \
    -H "Origin: http://localhost:3000" \
    -H "Access-Control-Request-Method: PUT" \
    -H "Access-Control-Request-Headers: Content-Type,X-Goog-Content-Length-Range,X-Goog-Meta-Cosm-Object-Id,X-Goog-Meta-Cosm-Job-Id" \
    "${GCS_EMULATOR_URL}/${GCS_BUCKET_QUARANTINE}/${q_obj_name}?${q_signed_query}")"
  assert_status "CORS preflight OPTIONS on ${GCS_BUCKET_QUARANTINE}" "${status}" 200 204
  for required_hdr in Content-Type X-Goog-Content-Length-Range X-Goog-Meta-Cosm-Object-Id X-Goog-Meta-Cosm-Job-Id; do
    if ! grep -i "^access-control-allow-headers:" "${HDR_FILE}" | grep -iq "${required_hdr}"; then
      printf '[smoke-checks] Response headers:\n' >&2
      cat "${HDR_FILE}" >&2
      fail "CORS preflight missing allowed header '${required_hdr}'."
    fi
  done
  log "Verified CORS preflight allows required signed PUT headers."

  # fake-gcs-server routes XML API PUT /{bucket}/{object} on -public-host to signedUpload
  # when X-Goog-Algorithm is present in the query string (matching ADR 0003 V4 signed URLs).
  log "Uploading test object via signed XML API PUT to Quarantine bucket (${GCS_BUCKET_QUARANTINE}/${q_obj_name})..."
  status="$(http_req -X PUT \
    -H "Host: ${GCS_PUBLIC_HOST}" \
    -H "Content-Type: image/png" \
    -H "X-Goog-Content-Length-Range: 17,17" \
    -H "X-Goog-Meta-Cosm-Object-Id: 11111111-1111-1111-1111-111111111111" \
    -H "X-Goog-Meta-Cosm-Job-Id: 22222222-2222-2222-2222-222222222222" \
    --data "quarantine-smoke!" \
    "${GCS_EMULATOR_URL}/${GCS_BUCKET_QUARANTINE}/${q_obj_name}?${q_signed_query}")"
  assert_status "Signed XML API PUT to ${GCS_BUCKET_QUARANTINE}" "${status}" 200 201

  received_event=0
  attempt=0
  while [ "${attempt}" -lt 15 ]; do
    status="$(http_req -X POST \
      -H 'Content-Type: application/json' \
      -d '{"maxMessages":1,"returnImmediately":true}' \
      "${sub_base}:pull")"
    assert_status "Pull OBJECT_FINALIZE from ${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}" "${status}" 200
    if grep -Fq '"receivedMessages"' "${RESP_FILE}"; then
      received_event=1
      break
    fi
    sleep 1
    attempt=$((attempt + 1))
  done
  if [ "${received_event}" -ne 1 ]; then
    dump_response
    fail "Timed out waiting for OBJECT_FINALIZE notification on '${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}'."
  fi
  if ! grep -Eq '"eventType"[[:space:]]*:[[:space:]]*"OBJECT_FINALIZE"' "${RESP_FILE}"; then
    dump_response
    fail "Expected eventType='OBJECT_FINALIZE' in Quarantine notification."
  fi
  if ! grep -Eq "\"bucketId\"[[:space:]]*:[[:space:]]*\"${GCS_BUCKET_QUARANTINE}\"" "${RESP_FILE}"; then
    dump_response
    fail "Expected bucketId='${GCS_BUCKET_QUARANTINE}' in Quarantine notification."
  fi
  if ! grep -Eq "\"objectId\"[[:space:]]*:[[:space:]]*\"${q_obj_name}\"" "${RESP_FILE}"; then
    dump_response
    fail "Expected objectId='${q_obj_name}' in Quarantine notification."
  fi
  ack_id="$(tr -d '\r\n' < "${RESP_FILE}" | sed -n 's/.*"ackId"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')"
  if [ -z "${ack_id}" ]; then
    dump_response
    fail "Failed to extract ackId from OBJECT_FINALIZE notification."
  fi
  status="$(http_req -X POST \
    -H 'Content-Type: application/json' \
    -d "{\"ackIds\":[\"${ack_id}\"]}" \
    "${sub_base}:acknowledge")"
  assert_status "Acknowledge OBJECT_FINALIZE event" "${status}" 200
  log "Verified Quarantine PUT emitted OBJECT_FINALIZE notification to '${PUBSUB_TOPIC_QUARANTINE_EVENTS}'."

  status="$(http_req -X DELETE "${GCS_EMULATOR_URL}/storage/v1/b/${GCS_BUCKET_QUARANTINE}/o/${q_obj_encoded}")"
  assert_status "Delete Quarantine smoke object" "${status}" 200 204
  sleep 1
  status="$(http_req -X POST \
    -H 'Content-Type: application/json' \
    -d '{"maxMessages":5,"returnImmediately":true}' \
    "${sub_base}:pull")"
  assert_status "Verify DELETE emitted no event" "${status}" 200
  if grep -Fq '"receivedMessages"' "${RESP_FILE}"; then
    dump_response
    fail "Expected no notification on DELETE, but '${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}' received messages."
  fi
  log "Verified Quarantine DELETE did not emit notification."

  log "Uploading test object via signed XML API PUT to Verified bucket (${GCS_BUCKET_VERIFIED}/${v_obj_name})..."
  status="$(http_req -X PUT \
    -H "Host: ${GCS_PUBLIC_HOST}" \
    -H "Content-Type: image/png" \
    --data "verified-no-event" \
    "${GCS_EMULATOR_URL}/${GCS_BUCKET_VERIFIED}/${v_obj_name}?${q_signed_query}")"
  assert_status "Signed XML API PUT to ${GCS_BUCKET_VERIFIED}" "${status}" 200 201
  sleep 2
  status="$(http_req -X POST \
    -H 'Content-Type: application/json' \
    -d '{"maxMessages":5,"returnImmediately":true}' \
    "${sub_base}:pull")"
  assert_status "Verify Verified PUT emitted no event" "${status}" 200
  if grep -Fq '"receivedMessages"' "${RESP_FILE}"; then
    dump_response
    fail "Unexpected notification emitted to '${PUBSUB_TOPIC_QUARANTINE_EVENTS}' for Verified bucket PUT."
  fi
  status="$(http_req -X DELETE "${GCS_EMULATOR_URL}/storage/v1/b/${GCS_BUCKET_VERIFIED}/o/${v_obj_encoded}")"
  assert_status "Delete Verified smoke object" "${status}" 200 204
  log "Verified PUT to '${GCS_BUCKET_VERIFIED}' did NOT emit notifications to '${PUBSUB_TOPIC_QUARANTINE_EVENTS}'."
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
  verify_clamd_ping
  verify_pubsub_resources
  verify_worker_subscription_policy \
    "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" \
    "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" \
    "${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}" \
    "${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}"
  verify_worker_subscription_conflict_sync \
    "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" \
    "${PUBSUB_TOPIC_CONVERSION_JOBS}" \
    "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" \
    "${PUBSUB_JOBS_ACK_DEADLINE_SECONDS}" \
    "${PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS}"
  verify_worker_subscription_policy \
    "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}" \
    "${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ}" \
    "${PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS}" \
    "${PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS}"
  verify_worker_subscription_conflict_sync \
    "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}" \
    "${PUBSUB_TOPIC_QUARANTINE_EVENTS}" \
    "${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ}" \
    "${PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS}" \
    "${PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS}"
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_CONVERSION_JOBS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS}" "Y29zbS1zbW9rZS1qb2Jz"
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_CONVERSION_JOBS_DLQ}" "${PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ}" "Y29zbS1zbW9rZS1kbHE="
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_CONVERSION_RESULTS}" "${PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS}" "Y29zbS1zbW9rZS1yZXN1bHRz"
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_QUARANTINE_EVENTS}" "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS}" "Y29zbS1zbW9rZS1xdWFyYW50aW5l"
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ}" "${PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ}" "Y29zbS1zbW9rZS1xdWFyYW50aW5lLWRscQ=="
  verify_pubsub_roundtrip "${PUBSUB_TOPIC_SCAN_RESULTS}" "${PUBSUB_SUBSCRIPTION_SCAN_RESULTS}" "Y29zbS1zbW9rZS1zY2FuLXJlc3VsdHM="
  verify_quarantine_finalize_notifications
  log "All Cloud Storage, ClamAV, and Cloud Pub/Sub API checks passed."
}

main "$@"
