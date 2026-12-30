package xyz.walk8243.cosm.ingestion.pubsub;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;

@Component
public class GcpRestPubSubClient implements PubSubClient {

	public static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
	public static final Duration READ_TIMEOUT = Duration.ofSeconds(15);
	public static final long MAX_PUBLISH_DURATION_MS = CONNECT_TIMEOUT.toMillis() + READ_TIMEOUT.toMillis();

	private final String baseUrl;
	private final String projectId;
	private final ObjectMapper objectMapper;
	private final RestClient restClient;

	public GcpRestPubSubClient(CosmProperties properties, ObjectMapper objectMapper) {
		this.baseUrl = CosmProperties.normalizeBaseUrl(properties.pubsub().baseUrl());
		this.projectId = properties.gcpProjectId();
		this.objectMapper = objectMapper;
		HttpClient httpClient = HttpClient.newBuilder()
				.connectTimeout(CONNECT_TIMEOUT)
				.build();
		JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
		requestFactory.setReadTimeout(READ_TIMEOUT);
		this.restClient = RestClient.builder()
				.requestFactory(requestFactory)
				.build();
	}

	@Override
	public void publishJson(String topic, Object payload) {
		publishRawJson(topic, objectMapper.writeValueAsString(payload), Map.of());
	}

	@Override
	public void publishRawJson(String topic, String rawJsonPayload, Map<String, String> attributes) {
		if (topic == null || topic.isBlank()) {
			throw new IllegalArgumentException("topic must not be blank");
		}
		if (rawJsonPayload == null) {
			throw new IllegalArgumentException("rawJsonPayload must not be null");
		}
		// Encode raw UTF-8 JSON directly to avoid double-encoding JSONB strings retrieved from PostgreSQL.
		String base64Data = Base64.getEncoder().encodeToString(rawJsonPayload.getBytes(StandardCharsets.UTF_8));
		Map<String, Object> message = new LinkedHashMap<>();
		message.put("data", base64Data);

		if (attributes != null && !attributes.isEmpty()) {
			Map<String, String> sanitized = new LinkedHashMap<>();
			for (Map.Entry<String, String> entry : attributes.entrySet()) {
				String key = entry.getKey();
				String value = entry.getValue();
				if (key != null && !key.isBlank() && value != null) {
					sanitized.put(key, value);
				}
			}
			if (!sanitized.isEmpty()) {
				message.put("attributes", sanitized);
			}
		}

		URI uri = URI.create(baseUrl + "/v1/projects/" + encodePathSegment(projectId)
				+ "/topics/" + encodePathSegment(topic) + ":publish");
		String requestBody = objectMapper.writeValueAsString(Map.of("messages", List.of(message)));

		restClient.post()
				.uri(uri)
				.contentType(MediaType.APPLICATION_JSON)
				.body(requestBody)
				.retrieve()
				.toBodilessEntity();
	}

	@Override
	public List<ReceivedPubSubMessage> pull(String subscription, int maxMessages) {
		URI uri = URI.create(baseUrl + "/v1/projects/" + encodePathSegment(projectId)
				+ "/subscriptions/" + encodePathSegment(subscription) + ":pull");
		String requestBody = objectMapper.writeValueAsString(Map.of(
				"maxMessages", maxMessages,
				"returnImmediately", true
		));

		String responseBody = restClient.post()
				.uri(uri)
				.contentType(MediaType.APPLICATION_JSON)
				.body(requestBody)
				.retrieve()
				.body(String.class);

		if (responseBody == null || responseBody.isBlank()) {
			return List.of();
		}

		JsonNode root = objectMapper.readTree(responseBody);
		JsonNode receivedMessages = root.path("receivedMessages");
		if (!receivedMessages.isArray() || receivedMessages.isEmpty()) {
			return List.of();
		}

		List<ReceivedPubSubMessage> result = new ArrayList<>();
		for (JsonNode entry : receivedMessages) {
			String ackId = entry.path("ackId").asString("");
			if (ackId.isBlank()) {
				continue;
			}
			JsonNode msgNode = entry.path("message");
			String messageId = msgNode.path("messageId").asString("");
			Map<String, String> attributes = extractAttributes(msgNode.path("attributes"));
			JsonNode dataNode = msgNode.path("data");

			if (dataNode.isMissingNode() || dataNode.isNull()) {
				result.add(new ReceivedPubSubMessage(ackId, messageId, "", attributes));
				continue;
			}
			if (!dataNode.isString()) {
				result.add(ReceivedPubSubMessage.decodeFailure(
						ackId, messageId, attributes, "Invalid message data field: expected Base64 string"));
				continue;
			}

			String encodedData = dataNode.asString("");
			if (encodedData.isEmpty()) {
				result.add(new ReceivedPubSubMessage(ackId, messageId, "", attributes));
				continue;
			}

			try {
				byte[] rawBytes = Base64.getDecoder().decode(encodedData);
				// Use strict UTF-8 decoding so corrupted byte sequences are reported instead of silently replaced.
				String decodedData = StandardCharsets.UTF_8.newDecoder()
						.onMalformedInput(CodingErrorAction.REPORT)
						.onUnmappableCharacter(CodingErrorAction.REPORT)
						.decode(ByteBuffer.wrap(rawBytes))
						.toString();
				result.add(new ReceivedPubSubMessage(ackId, messageId, decodedData, attributes));
			}
			catch (IllegalArgumentException ex) {
				result.add(ReceivedPubSubMessage.decodeFailure(
						ackId, messageId, attributes, "Invalid Base64 payload: " + ex.getMessage()));
			}
			catch (CharacterCodingException ex) {
				result.add(ReceivedPubSubMessage.decodeFailure(
						ackId, messageId, attributes, "Invalid UTF-8 payload: " + ex.getMessage()));
			}
		}
		return result;
	}

	private static Map<String, String> extractAttributes(JsonNode attrsNode) {
		if (!attrsNode.isObject() || attrsNode.isEmpty()) {
			return Map.of();
		}
		Map<String, String> attributes = new LinkedHashMap<>();
		for (Map.Entry<String, JsonNode> entry : attrsNode.properties()) {
			String key = entry.getKey();
			JsonNode valueNode = entry.getValue();
			if (key != null && !key.isBlank() && valueNode != null && !valueNode.isNull()) {
				attributes.put(key, valueNode.asString(""));
			}
		}
		return attributes;
	}

	@Override
	public void acknowledge(String subscription, List<String> ackIds) {
		if (ackIds == null || ackIds.isEmpty()) {
			return;
		}
		URI uri = URI.create(baseUrl + "/v1/projects/" + encodePathSegment(projectId)
				+ "/subscriptions/" + encodePathSegment(subscription) + ":acknowledge");
		String requestBody = objectMapper.writeValueAsString(Map.of("ackIds", ackIds));

		restClient.post()
				.uri(uri)
				.contentType(MediaType.APPLICATION_JSON)
				.body(requestBody)
				.retrieve()
				.toBodilessEntity();
	}

	private static String encodePathSegment(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

}
