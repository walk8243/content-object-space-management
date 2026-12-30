package xyz.walk8243.cosm.ingestion.pubsub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.service.ConversionJobDlqService;

class ConversionJobDlqPollerTest {

	private final ObjectMapper objectMapper = JsonMapper.builder().build();

	private static CosmProperties testProperties() {
		return new CosmProperties(
				"cosm-local",
				new CosmProperties.StorageProperties("http://127.0.0.1:4443", "cosm-verified-local"),
				new CosmProperties.UploadProperties(1024),
				new CosmProperties.PubSubProperties(
						"http://127.0.0.1:8085",
						"cosm-conversion-jobs",
						"cosm-conversion-results-ingestion",
						"cosm-conversion-jobs-dlq-ingestion",
						new CosmProperties.ResultsPollerProperties(false, 1000L, 10),
						new CosmProperties.JobsDlqPollerProperties(true, 2000L, 10),
						CosmProperties.OutboxPollerProperties.defaults(),
						CosmProperties.OutboxCleanupProperties.defaults()
				),
				new CosmProperties.CorsProperties("http://localhost:3000")
		);
	}

	@Test
	void backsOffExponentiallyWhenDlqPullFailsAndRecoversCleanly() {
		AtomicLong nowMs = new AtomicLong(10_000L);
		AtomicBoolean failPull = new AtomicBoolean(true);
		AtomicInteger pullCalls = new AtomicInteger(0);

		PubSubClient pubSubClient = new PubSubClient() {
			@Override
			public void publishJson(String topic, Object payload) {
			}

			@Override
			public void publishRawJson(String topic, String rawJsonPayload, Map<String, String> attributes) {
			}

			@Override
			public List<ReceivedPubSubMessage> pull(String subscription, int maxMessages) {
				assertEquals("cosm-conversion-jobs-dlq-ingestion", subscription);
				pullCalls.incrementAndGet();
				if (failPull.get()) {
					throw new RuntimeException("Connection refused");
				}
				return List.of();
			}

			@Override
			public void acknowledge(String subscription, List<String> ackIds) {
			}
		};

		ConversionJobDlqService noopService = new ConversionJobDlqService(null) {
			@Override
			public int markDlqJobFailed(UUID jobId, String errorMessage, String messageId) {
				return 0;
			}
		};

		ConversionJobDlqPoller poller = new ConversionJobDlqPoller(
				pubSubClient, objectMapper, noopService, testProperties()).withClock(nowMs::get);

		// 1st failure -> backoff 4000ms (2000 * 2^1)
		poller.scheduledPoll();
		assertEquals(1, pullCalls.get());

		nowMs.set(13_999L);
		poller.scheduledPoll();
		assertEquals(1, pullCalls.get());

		// 2nd failure at 14_000ms -> backoff 8000ms (until 22_000ms)
		nowMs.set(14_000L);
		poller.scheduledPoll();
		assertEquals(2, pullCalls.get());

		nowMs.set(21_999L);
		poller.scheduledPoll();
		assertEquals(2, pullCalls.get());

		// Recover at 22_000ms -> next tick polls normally
		failPull.set(false);
		nowMs.set(22_000L);
		poller.scheduledPoll();
		assertEquals(3, pullCalls.get());

		nowMs.set(23_000L);
		poller.scheduledPoll();
		assertEquals(4, pullCalls.get());
	}

	@Test
	void extractsJobIdWithJsonPriorityAndAttributeFallbackAndIsolatesPoisonAndDbFailures() {
		UUID jsonPriorityJobId = UUID.randomUUID();
		UUID attrIgnoredJobId = UUID.randomUUID();
		UUID partialJsonJobId = UUID.randomUUID();
		UUID badBase64JobId = UUID.randomUUID();
		UUID brokenJsonJobId = UUID.randomUUID();
		UUID invalidJsonUuidFallbackJobId = UUID.randomUUID();
		UUID dbFailJobId = UUID.randomUUID();

		List<String> acked = new ArrayList<>();
		Map<UUID, String> markedReasons = new LinkedHashMap<>();

		PubSubClient pubSubClient = new PubSubClient() {
			@Override
			public void publishJson(String topic, Object payload) {
			}

			@Override
			public void publishRawJson(String topic, String rawJsonPayload, Map<String, String> attributes) {
			}

			@Override
			public List<ReceivedPubSubMessage> pull(String subscription, int maxMessages) {
				return List.of(
						// 1. Valid JSON takes priority over attributes.jobId
						new ReceivedPubSubMessage(
								"ack-json-priority",
								"m1",
								"{\"jobId\":\"" + jsonPriorityJobId + "\",\"targetType\":\"thumbnail_png\"}",
								Map.of("jobId", attrIgnoredJobId.toString())
						),
						// 2. Partially corrupted JSON (non-object params) still extracts root jobId via JsonNode
						new ReceivedPubSubMessage(
								"ack-partial-json",
								"m2",
								"{\"jobId\":\"" + partialJsonJobId + "\",\"params\":\"broken\"}",
								Map.of("CloudPubSubDeadLetterSourceDeliveryCount", "5")
						),
						// 3. Base64 decode error rescued via attributes.jobId
						ReceivedPubSubMessage.decodeFailure(
								"ack-bad-b64",
								"m3",
								Map.of(
										"jobId", badBase64JobId.toString(),
										"CloudPubSubDeadLetterSourceDeliveryCount", "5"
								),
								"Invalid Base64 payload"
						),
						// 4. Broken JSON syntax rescued via attributes.jobId
						new ReceivedPubSubMessage(
								"ack-broken-json",
								"m4",
								"{not-json",
								Map.of("jobId", brokenJsonJobId.toString())
						),
						// 5. Invalid UUID in JSON (including 36-char misplaced-hyphen string) rescued via attributes.jobId
						new ReceivedPubSubMessage(
								"ack-invalid-json-uuid",
								"m5",
								"{\"jobId\":\"00001-0000001-0000001-00001-00000001\"}",
								Map.of("jobId", invalidJsonUuidFallbackJobId.toString())
						),
						// 6. Unrecoverable poison (decode error + invalid attributes.jobId) is acked without DB write
						ReceivedPubSubMessage.decodeFailure(
								"ack-poison",
								"m6",
								Map.of("jobId", "00001-0000001-0000001-00001-00000001"),
								"Invalid UTF-8 payload"
						),
						// 7. Transient DB outage leaves message unacknowledged
						new ReceivedPubSubMessage(
								"ack-db-fail",
								"m7",
								"{\"jobId\":\"" + dbFailJobId + "\"}"
						)
				);
			}

			@Override
			public void acknowledge(String subscription, List<String> ackIds) {
				acked.addAll(ackIds);
			}
		};

		ConversionJobDlqService service = new ConversionJobDlqService(null) {
			@Override
			public int markDlqJobFailed(UUID jobId, String errorMessage, String messageId) {
				if (dbFailJobId.equals(jobId)) {
					throw new RuntimeException("Simulated transient PostgreSQL outage");
				}
				markedReasons.put(jobId, errorMessage);
				return 1;
			}
		};

		ConversionJobDlqPoller poller = new ConversionJobDlqPoller(
				pubSubClient, objectMapper, service, testProperties());

		int ackCount = poller.pollOnce();
		assertEquals(6, ackCount);
		assertEquals(
				List.of(
						"ack-json-priority",
						"ack-partial-json",
						"ack-bad-b64",
						"ack-broken-json",
						"ack-invalid-json-uuid",
						"ack-poison"
				),
				acked
		);
		assertEquals(5, markedReasons.size());
		assertTrue(markedReasons.containsKey(jsonPriorityJobId));
		assertTrue(!markedReasons.containsKey(attrIgnoredJobId));
		assertTrue(markedReasons.get(partialJsonJobId).contains("5 delivery attempts"));
		assertTrue(markedReasons.get(badBase64JobId).contains("5 delivery attempts"));
		assertTrue(markedReasons.get(badBase64JobId).contains("attributes.jobId"));
		assertTrue(markedReasons.get(brokenJsonJobId).contains("attributes.jobId"));
		assertTrue(markedReasons.get(invalidJsonUuidFallbackJobId).contains("attributes.jobId"));
		assertTrue(!markedReasons.containsKey(dbFailJobId));
	}

	@Test
	void normalizesBlankDlqReasonInServiceAndDelegatesToRepository() {
		AtomicReference<String> capturedReason = new AtomicReference<>();
		AtomicInteger rowsToUpdate = new AtomicInteger(1);
		CosmObjectRepository stubRepo = new CosmObjectRepository(null, null) {
			@Override
			public int markTypeFailed(UUID jobId, String errorMessage) {
				capturedReason.set(errorMessage);
				return rowsToUpdate.get();
			}
		};
		ConversionJobDlqService service = new ConversionJobDlqService(stubRepo);
		UUID jobId = UUID.randomUUID();

		assertEquals(1, service.markDlqJobFailed(jobId, "   ", "m-blank"));
		assertEquals(
				"Conversion job moved to Cloud Pub/Sub DLQ after exceeding max delivery attempts",
				capturedReason.get()
		);

		rowsToUpdate.set(0);
		assertEquals(0, service.markDlqJobFailed(jobId, "  custom DLQ reason  ", "m-terminal"));
		assertEquals("custom DLQ reason", capturedReason.get());
	}

}
