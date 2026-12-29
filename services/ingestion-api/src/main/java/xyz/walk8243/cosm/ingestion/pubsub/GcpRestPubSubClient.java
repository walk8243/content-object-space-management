package xyz.walk8243.cosm.ingestion.pubsub;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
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

	private final String baseUrl;
	private final String projectId;
	private final ObjectMapper objectMapper;
	private final RestClient restClient;

	public GcpRestPubSubClient(CosmProperties properties, ObjectMapper objectMapper) {
		this.baseUrl = CosmProperties.normalizeBaseUrl(properties.pubsub().baseUrl());
		this.projectId = properties.gcpProjectId();
		this.objectMapper = objectMapper;
		HttpClient httpClient = HttpClient.newBuilder()
				.connectTimeout(Duration.ofSeconds(5))
				.build();
		JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
		requestFactory.setReadTimeout(Duration.ofSeconds(15));
		this.restClient = RestClient.builder()
				.requestFactory(requestFactory)
				.build();
	}

	@Override
	public void publishJson(String topic, Object payload) {
		byte[] jsonBytes = objectMapper.writeValueAsBytes(payload);
		String base64Data = Base64.getEncoder().encodeToString(jsonBytes);
		URI uri = URI.create(baseUrl + "/v1/projects/" + encodePathSegment(projectId)
				+ "/topics/" + encodePathSegment(topic) + ":publish");
		String requestBody = objectMapper.writeValueAsString(
				Map.of("messages", List.of(Map.of("data", base64Data))));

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
			JsonNode msgNode = entry.path("message");
			String messageId = msgNode.path("messageId").asString("");
			String encodedData = msgNode.path("data").asString("");
			if (ackId.isBlank()) {
				continue;
			}
			String decodedData = encodedData.isBlank()
					? ""
					: new String(Base64.getDecoder().decode(encodedData), StandardCharsets.UTF_8);
			result.add(new ReceivedPubSubMessage(ackId, messageId, decodedData));
		}
		return result;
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
