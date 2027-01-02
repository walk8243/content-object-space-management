package xyz.walk8243.cosm.ingestion.pubsub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.service.VirusScanResultService;

class VirusScanResultPollerTest {

	private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final UUID OBJECT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID JOB_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");

	private final ObjectMapper objectMapper = JsonMapper.builder().build();

	private static CosmProperties properties() {
		return new CosmProperties(
				"cosm-local",
				new CosmProperties.StorageProperties("http://127.0.0.1:4443", "cosm-verified-local"),
				new CosmProperties.UploadProperties(10_485_760L),
				new CosmProperties.PubSubProperties(
						"http://127.0.0.1:8085",
						"cosm-conversion-jobs",
						"cosm-conversion-results-ingestion",
						"cosm-conversion-jobs-dlq-ingestion",
						new CosmProperties.ResultsPollerProperties(true, 1000L, 10),
						CosmProperties.JobsDlqPollerProperties.defaults(),
						CosmProperties.OutboxPollerProperties.defaults(),
						CosmProperties.OutboxCleanupProperties.defaults()
				),
				new CosmProperties.CorsProperties("http://localhost:3000")
		);
	}

	@Test
	void acksMalformedAndSuccessfulEventsAndLeavesDbFailuresUnacknowledged() {
		List<String> acked = new ArrayList<>();
		List<ScanResultMessage> applied = new ArrayList<>();
		AtomicInteger callCount = new AtomicInteger(0);

		String validJson = """
				{"jobId":"%s","spaceId":"%s","objectId":"%s","bucket":"cosm-verified-local","status":"clean"}
				""".formatted(JOB_ID, SPACE_ID, OBJECT_ID);
		List<PubSubClient.ReceivedPubSubMessage> batch = List.of(
				PubSubClient.ReceivedPubSubMessage.decodeFailure("ack-bad-b64", "m1", Map.of(), "invalid base64"),
				new PubSubClient.ReceivedPubSubMessage("ack-bad-json", "m2", "{broken"),
				new PubSubClient.ReceivedPubSubMessage("ack-missing", "m3", "{\"status\":\"clean\"}"),
				new PubSubClient.ReceivedPubSubMessage("ack-ok", "m4", validJson),
				new PubSubClient.ReceivedPubSubMessage("ack-db-fail", "m5", validJson)
		);

		PubSubClient pubSub = new PubSubClient() {
			@Override
			public void publishJson(String topic, Object payload) {
			}

			@Override
			public void publishRawJson(String topic, String rawJsonPayload, Map<String, String> attributes) {
			}

			@Override
			public List<ReceivedPubSubMessage> pull(String subscription, int maxMessages) {
				assertEquals("cosm-scan-results-ingestion", subscription);
				return batch;
			}

			@Override
			public void acknowledge(String subscription, List<String> ackIds) {
				acked.addAll(ackIds);
			}
		};

		VirusScanResultService service = new VirusScanResultService(null, null, objectMapper, properties()) {
			@Override
			public void applyScanResult(ScanResultMessage result) {
				if (callCount.incrementAndGet() == 2) {
					throw new RuntimeException("simulated DB outage");
				}
				applied.add(result);
			}
		};

		VirusScanResultPoller poller = new VirusScanResultPoller(pubSub, objectMapper, service, properties());
		assertEquals(4, poller.pollOnce());
		assertEquals(1, applied.size());
		assertEquals(List.of("ack-bad-b64", "ack-bad-json", "ack-missing", "ack-ok"), acked);
		assertTrue(!acked.contains("ack-db-fail"));
	}

}
