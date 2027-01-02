package xyz.walk8243.cosm.ingestion.pubsub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

class QuarantineScanDlqPollerTest {

	private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final UUID OBJECT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID JOB_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final String VALID_KEY = SPACE_ID + "/" + OBJECT_ID + "/original/" + JOB_ID + "/photo.png";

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
	void extractsPayloadNameThenAttributesObjectIdFallbackIsolatesPoisonAndRetriesDbErrors() {
		List<String> acked = new ArrayList<>();
		List<String> rejectedReasons = new ArrayList<>();
		AtomicInteger calls = new AtomicInteger(0);

		List<PubSubClient.ReceivedPubSubMessage> batch = List.of(
				new PubSubClient.ReceivedPubSubMessage("ack-name", "m1", "{\"name\":\"" + VALID_KEY + "\"}"),
				PubSubClient.ReceivedPubSubMessage.decodeFailure(
						"ack-fallback",
						"m2",
						Map.of(
								"objectId", VALID_KEY,
								"CloudPubSubDeadLetterSourceDeliveryCount", "5"
						),
						"invalid base64"
				),
				PubSubClient.ReceivedPubSubMessage.decodeFailure(
						"ack-poison",
						"m3",
						Map.of("objectId", "not-a-5-segment-key"),
						"invalid UTF-8"
				),
				new PubSubClient.ReceivedPubSubMessage(
						"ack-db-err",
						"m4",
						"{\"name\":\"" + VALID_KEY + "\"}"
				)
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
				assertEquals("cosm-quarantine-events-dlq-ingestion", subscription);
				return batch;
			}

			@Override
			public void acknowledge(String subscription, List<String> ackIds) {
				acked.addAll(ackIds);
			}
		};

		VirusScanResultService service = new VirusScanResultService(null, null, objectMapper, properties()) {
			@Override
			public int handleRejected(UUID spaceId, UUID objectId, String reason) {
				assertEquals(SPACE_ID, spaceId);
				assertEquals(OBJECT_ID, objectId);
				if (calls.incrementAndGet() == 3) {
					throw new RuntimeException("simulated DB failure");
				}
				rejectedReasons.add(reason);
				return 1;
			}
		};

		QuarantineScanDlqPoller poller = new QuarantineScanDlqPoller(pubSub, objectMapper, service, properties());
		assertEquals(3, poller.pollOnce());
		assertEquals(List.of("ack-name", "ack-fallback", "ack-poison"), acked);
		assertFalse(acked.contains("ack-db-err"));
		assertEquals(2, rejectedReasons.size());
		assertTrue(rejectedReasons.get(1).contains("5 delivery attempts"));
		assertTrue(rejectedReasons.get(1).contains("attributes.objectId"));
	}

}
