package xyz.walk8243.cosm.ingestion.pubsub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;

class GcpRestPubSubClientTest {

	private final ObjectMapper objectMapper = JsonMapper.builder().build();

	@Test
	void publishesPullsAndAcknowledgesMessagesViaRestApi() throws IOException {
		AtomicReference<String> publishBody = new AtomicReference<>();
		AtomicReference<String> pullBody = new AtomicReference<>();
		AtomicReference<String> ackBody = new AtomicReference<>();

		String encodedResult = Base64.getEncoder()
				.encodeToString("{\"status\":\"ready\"}".getBytes(StandardCharsets.UTF_8));

		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/v1/projects/cosm-local/topics/cosm-conversion-jobs:publish", exchange -> {
			publishBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
			byte[] resp = "{\"messageIds\":[\"1\"]}".getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, resp.length);
			exchange.getResponseBody().write(resp);
			exchange.close();
		});
		server.createContext("/v1/projects/cosm-local/subscriptions/cosm-conversion-results-ingestion:pull", exchange -> {
			pullBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
			String json = "{\"receivedMessages\":[{\"ackId\":\"ack-1\",\"message\":{\"messageId\":\"m-1\",\"data\":\""
					+ encodedResult + "\"}}]}";
			byte[] resp = json.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, resp.length);
			exchange.getResponseBody().write(resp);
			exchange.close();
		});
		server.createContext("/v1/projects/cosm-local/subscriptions/cosm-conversion-results-ingestion:acknowledge",
				exchange -> {
					ackBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
					byte[] resp = "{}".getBytes(StandardCharsets.UTF_8);
					exchange.getResponseHeaders().add("Content-Type", "application/json");
					exchange.sendResponseHeaders(200, resp.length);
					exchange.getResponseBody().write(resp);
					exchange.close();
				});
		server.start();

		try {
			int port = server.getAddress().getPort();
			CosmProperties properties = new CosmProperties(
					"cosm-local",
					new CosmProperties.StorageProperties("http://127.0.0.1:1", "cosm-verified-local"),
					new CosmProperties.UploadProperties(1024),
					new CosmProperties.PubSubProperties("127.0.0.1:" + port, "cosm-conversion-jobs",
							"cosm-conversion-results-ingestion",
							"cosm-conversion-jobs-dlq-ingestion",
							new CosmProperties.ResultsPollerProperties(false, 1000, 10),
							new CosmProperties.JobsDlqPollerProperties(false, 2000, 10),
							CosmProperties.OutboxPollerProperties.defaults(),
							CosmProperties.OutboxCleanupProperties.defaults()),
					new CosmProperties.CorsProperties("http://localhost:3000")
			);
			GcpRestPubSubClient client = new GcpRestPubSubClient(properties, objectMapper);

			ConversionJobMessage job = new ConversionJobMessage(
					UUID.randomUUID(),
					UUID.randomUUID(),
					UUID.randomUUID(),
					"thumbnail_png",
					"cosm-verified-local",
					"s/o/original/j/photo.png",
					"image/png",
					"cosm-verified-local",
					"s/o/thumbnail_png/j2/thumbnail.png",
					new ConversionJobMessage.ConversionParams(320, "png"),
					Instant.parse("2026-12-29T00:00:00Z")
			);

			client.publishJson("cosm-conversion-jobs", job);
			JsonNode pubRoot = objectMapper.readTree(publishBody.get());
			JsonNode messageNode = pubRoot.path("messages").get(0);
			assertTrue(messageNode.path("attributes").isMissingNode());
			String base64 = messageNode.path("data").asString();
			String decodedJob = new String(Base64.getDecoder().decode(base64), StandardCharsets.UTF_8);
			assertTrue(decodedJob.contains("\"targetType\":\"thumbnail_png\""));
			assertTrue(decodedJob.contains("\"maxLongEdge\":320"));

			// Verify publishRawJson sends raw JSON without double encoding and forwards sanitized attributes.
			String rawJson = "{\"jobId\":\"job-123\",\"targetType\":\"thumbnail_png\"}";
			Map<String, String> attrs = new LinkedHashMap<>();
			attrs.put("jobId", "job-123");
			attrs.put("outboxEventId", "evt-456");
			attrs.put(" ", "ignored-blank-key");
			attrs.put("nullValue", null);
			client.publishRawJson("cosm-conversion-jobs", rawJson, attrs);

			JsonNode rawPubRoot = objectMapper.readTree(publishBody.get());
			JsonNode rawMsgNode = rawPubRoot.path("messages").get(0);
			String decodedRaw = new String(
					Base64.getDecoder().decode(rawMsgNode.path("data").asString()),
					StandardCharsets.UTF_8);
			assertEquals(rawJson, decodedRaw);
			JsonNode parsedRaw = objectMapper.readTree(decodedRaw);
			assertTrue(parsedRaw.isObject());
			assertEquals("job-123", parsedRaw.path("jobId").asString());
			assertEquals("job-123", rawMsgNode.path("attributes").path("jobId").asString());
			assertEquals("evt-456", rawMsgNode.path("attributes").path("outboxEventId").asString());
			assertTrue(rawMsgNode.path("attributes").path(" ").isMissingNode());
			assertTrue(rawMsgNode.path("attributes").path("nullValue").isMissingNode());

			// Empty / null attributes omit the attributes field.
			client.publishRawJson("cosm-conversion-jobs", rawJson, null);
			JsonNode noAttrMsg = objectMapper.readTree(publishBody.get()).path("messages").get(0);
			assertTrue(noAttrMsg.path("attributes").isMissingNode());

			assertThrows(IllegalArgumentException.class,
					() -> client.publishRawJson("cosm-conversion-jobs", null, Map.of()));
			assertThrows(IllegalArgumentException.class,
					() -> client.publishRawJson(" ", rawJson, Map.of()));
			assertThrows(IllegalArgumentException.class,
					() -> client.publishRawJson(null, rawJson, Map.of()));

			List<PubSubClient.ReceivedPubSubMessage> pulled = client.pull("cosm-conversion-results-ingestion", 5);
			JsonNode pullRoot = objectMapper.readTree(pullBody.get());
			assertEquals(true, pullRoot.path("returnImmediately").asBoolean());
			assertEquals(1, pulled.size());
			assertEquals("ack-1", pulled.get(0).ackId());
			assertEquals("{\"status\":\"ready\"}", pulled.get(0).data());

			client.acknowledge("cosm-conversion-results-ingestion", List.of("ack-1"));
			assertTrue(ackBody.get().contains("\"ack-1\""));
		}
		finally {
			server.stop(0);
		}
	}

	@Test
	void isolatesPerMessageBase64AndUtf8DecodeErrorsAndExtractsAttributes() throws IOException {
		String validJson = "{\"jobId\":\"11111111-1111-1111-1111-111111111111\"}";
		String validBase64 = Base64.getEncoder().encodeToString(validJson.getBytes(StandardCharsets.UTF_8));
		String invalidUtf8Base64 = Base64.getEncoder().encodeToString(new byte[] { (byte) 0xFF, (byte) 0xFE });

		String responseJson = objectMapper.writeValueAsString(Map.of(
				"receivedMessages", List.of(
						Map.of(
								"ackId", "ack-valid",
								"message", Map.of(
										"messageId", "m-valid",
										"data", validBase64,
										"attributes", Map.of(
												"jobId", "11111111-1111-1111-1111-111111111111",
												"CloudPubSubDeadLetterSourceDeliveryCount", "5"
										)
								)
						),
						Map.of(
								"ackId", "ack-bad-b64",
								"message", Map.of(
										"messageId", "m-bad-b64",
										"data", "!!!not-base64!!!",
										"attributes", Map.of("jobId", "22222222-2222-2222-2222-222222222222")
								)
						),
						Map.of(
								"ackId", "ack-bad-utf8",
								"message", Map.of(
										"messageId", "m-bad-utf8",
										"data", invalidUtf8Base64,
										"attributes", Map.of("jobId", "33333333-3333-3333-3333-333333333333")
								)
						),
						Map.of(
								"ackId", "ack-empty",
								"message", Map.of(
										"messageId", "m-empty",
										"attributes", Map.of("jobId", "44444444-4444-4444-4444-444444444444")
								)
						)
				)
		));

		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-dlq-ingestion:pull",
				exchange -> {
					exchange.getRequestBody().readAllBytes();
					byte[] resp = responseJson.getBytes(StandardCharsets.UTF_8);
					exchange.getResponseHeaders().add("Content-Type", "application/json");
					exchange.sendResponseHeaders(200, resp.length);
					exchange.getResponseBody().write(resp);
					exchange.close();
				});
		server.start();

		try {
			int port = server.getAddress().getPort();
			CosmProperties properties = new CosmProperties(
					"cosm-local",
					new CosmProperties.StorageProperties("http://127.0.0.1:1", "cosm-verified-local"),
					new CosmProperties.UploadProperties(1024),
					new CosmProperties.PubSubProperties("http://127.0.0.1:" + port, "cosm-conversion-jobs",
							"cosm-conversion-results-ingestion",
							"cosm-conversion-jobs-dlq-ingestion",
							new CosmProperties.ResultsPollerProperties(false, 1000, 10),
							new CosmProperties.JobsDlqPollerProperties(false, 2000, 10),
							CosmProperties.OutboxPollerProperties.defaults(),
							CosmProperties.OutboxCleanupProperties.defaults()),
					new CosmProperties.CorsProperties("http://localhost:3000")
			);
			GcpRestPubSubClient client = new GcpRestPubSubClient(properties, objectMapper);

			List<PubSubClient.ReceivedPubSubMessage> pulled = client.pull("cosm-conversion-jobs-dlq-ingestion", 10);
			assertEquals(4, pulled.size());

			PubSubClient.ReceivedPubSubMessage valid = pulled.get(0);
			assertEquals("ack-valid", valid.ackId());
			assertEquals(false, valid.hasDecodeError());
			assertEquals(validJson, valid.data());
			assertEquals("11111111-1111-1111-1111-111111111111", valid.attributes().get("jobId"));
			assertEquals("5", valid.attributes().get("CloudPubSubDeadLetterSourceDeliveryCount"));

			PubSubClient.ReceivedPubSubMessage badBase64 = pulled.get(1);
			assertEquals("ack-bad-b64", badBase64.ackId());
			assertEquals(true, badBase64.hasDecodeError());
			assertEquals(null, badBase64.data());
			assertTrue(badBase64.decodeError().contains("Invalid Base64"));
			assertEquals("22222222-2222-2222-2222-222222222222", badBase64.attributes().get("jobId"));

			PubSubClient.ReceivedPubSubMessage badUtf8 = pulled.get(2);
			assertEquals("ack-bad-utf8", badUtf8.ackId());
			assertEquals(true, badUtf8.hasDecodeError());
			assertEquals(null, badUtf8.data());
			assertTrue(badUtf8.decodeError().contains("Invalid UTF-8"));
			assertEquals("33333333-3333-3333-3333-333333333333", badUtf8.attributes().get("jobId"));

			PubSubClient.ReceivedPubSubMessage empty = pulled.get(3);
			assertEquals("ack-empty", empty.ackId());
			assertEquals(false, empty.hasDecodeError());
			assertEquals("", empty.data());
			assertEquals("44444444-4444-4444-4444-444444444444", empty.attributes().get("jobId"));
		}
		finally {
			server.stop(0);
		}
	}

}
