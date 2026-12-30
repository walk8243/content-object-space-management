package xyz.walk8243.cosm.ingestion.pubsub;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.service.ConversionResultService;

class ConversionResultPollerTest {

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
						new CosmProperties.ResultsPollerProperties(true, 1000L, 10),
						new CosmProperties.JobsDlqPollerProperties(false, 2000L, 10),
						CosmProperties.OutboxPollerProperties.defaults(),
						CosmProperties.OutboxCleanupProperties.defaults()
				),
				new CosmProperties.CorsProperties("http://localhost:3000")
		);
	}

	@Test
	void backsOffExponentiallyWhenPubSubPullFailsAndRecoversCleanly() {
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

		ConversionResultService noopService = new ConversionResultService(null) {
			@Override
			public void applyResult(ConversionResultMessage result) {
			}
		};

		ConversionResultPoller poller = new ConversionResultPoller(
				pubSubClient, objectMapper, noopService, testProperties()).withClock(nowMs::get);

		// 1st failure -> backoff 2000ms (until 12_000ms)
		poller.scheduledPoll();
		assertEquals(1, pullCalls.get());

		nowMs.set(11_999L);
		poller.scheduledPoll();
		assertEquals(1, pullCalls.get(), "Should skip poll during 1st backoff window");

		// 2nd failure at 12_000ms -> backoff 4000ms (until 16_000ms)
		nowMs.set(12_000L);
		poller.scheduledPoll();
		assertEquals(2, pullCalls.get());

		nowMs.set(15_999L);
		poller.scheduledPoll();
		assertEquals(2, pullCalls.get(), "Should skip poll during 2nd backoff window");

		// Recover at 16_000ms -> resets backoff so next tick at 17_000ms polls normally
		failPull.set(false);
		nowMs.set(16_000L);
		poller.scheduledPoll();
		assertEquals(3, pullCalls.get());

		nowMs.set(17_000L);
		poller.scheduledPoll();
		assertEquals(4, pullCalls.get());
	}

	@Test
	void discardsPoisonAndNullMessagesWhileLeavingDbFailuresUnacknowledged() {
		UUID failingJobId = UUID.randomUUID();
		UUID okJobId = UUID.randomUUID();
		List<String> acked = new ArrayList<>();
		List<UUID> appliedJobs = new ArrayList<>();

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
						ReceivedPubSubMessage.decodeFailure("ack-bad-b64", "m0", Map.of(), "Invalid Base64 payload"),
						new ReceivedPubSubMessage("ack-invalid-json", "m1", "{broken"),
						new ReceivedPubSubMessage("ack-null-literal", "m2", "null"),
						new ReceivedPubSubMessage("ack-missing-fields", "m3", "{\"status\":\"ready\"}"),
						new ReceivedPubSubMessage("ack-db-error", "m4",
								"{\"jobId\":\"" + failingJobId + "\",\"status\":\"ready\",\"outputObjectKey\":\"k\"}"),
						new ReceivedPubSubMessage("ack-ok", "m5",
								"{\"jobId\":\"" + okJobId + "\",\"status\":\"ready\",\"outputObjectKey\":\"k2\"}")
				);
			}

			@Override
			public void acknowledge(String subscription, List<String> ackIds) {
				acked.addAll(ackIds);
			}
		};

		ConversionResultService service = new ConversionResultService(null) {
			@Override
			public void applyResult(ConversionResultMessage result) {
				if (failingJobId.equals(result.jobId())) {
					throw new RuntimeException("Simulated transient DB outage");
				}
				appliedJobs.add(result.jobId());
			}
		};

		ConversionResultPoller poller = new ConversionResultPoller(
				pubSubClient, objectMapper, service, testProperties());

		int acknowledgedCount = poller.pollOnce();
		assertEquals(5, acknowledgedCount);
		assertEquals(
				List.of("ack-bad-b64", "ack-invalid-json", "ack-null-literal", "ack-missing-fields", "ack-ok"),
				acked);
		assertEquals(List.of(okJobId), appliedJobs);
	}

}
