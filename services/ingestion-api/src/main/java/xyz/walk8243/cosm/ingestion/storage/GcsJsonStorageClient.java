package xyz.walk8243.cosm.ingestion.storage;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;

@Component
public class GcsJsonStorageClient implements StorageClient {

	private final String baseUrl;
	private final RestClient restClient;

	public GcsJsonStorageClient(CosmProperties properties) {
		this.baseUrl = CosmProperties.normalizeBaseUrl(properties.storage().baseUrl());
		HttpClient httpClient = HttpClient.newBuilder()
				.connectTimeout(Duration.ofSeconds(5))
				.build();
		JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
		requestFactory.setReadTimeout(Duration.ofSeconds(30));
		this.restClient = RestClient.builder()
				.requestFactory(requestFactory)
				.build();
	}

	/**
	 * Uploads bytes using Cloud Storage JSON API v1 simple media upload to avoid
	 * resumable-upload redirect host mismatch with fake-gcs-server in Docker networks.
	 */
	@Override
	public void uploadObject(String bucket, String objectKey, String contentType, byte[] content) {
		String encodedBucket = encodeQueryComponent(bucket);
		String encodedKey = encodeQueryComponent(objectKey);
		URI uri = URI.create(baseUrl + "/upload/storage/v1/b/" + encodedBucket
				+ "/o?uploadType=media&name=" + encodedKey);

		restClient.post()
				.uri(uri)
				.contentType(MediaType.parseMediaType(contentType))
				.body(content)
				.retrieve()
				.toBodilessEntity();
	}

	@Override
	public void deleteObject(String bucket, String objectKey) {
		String encodedBucket = encodeQueryComponent(bucket);
		String encodedKey = encodeQueryComponent(objectKey);
		URI uri = URI.create(baseUrl + "/storage/v1/b/" + encodedBucket + "/o/" + encodedKey);

		try {
			restClient.delete()
					.uri(uri)
					.retrieve()
					.toBodilessEntity();
		}
		catch (HttpClientErrorException.NotFound ignored) {
			// Treat already-absent objects as deleted for idempotent compensation.
		}
	}

	private static String encodeQueryComponent(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

}
