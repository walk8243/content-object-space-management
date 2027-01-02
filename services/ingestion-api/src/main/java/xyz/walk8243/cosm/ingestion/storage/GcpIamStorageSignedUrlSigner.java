package xyz.walk8243.cosm.ingestion.storage;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.storage.GcsV4SigningCalculator.PreparedV4PutSigning;

/**
 * Production keyless V4 signer using GKE Workload Identity (Metadata Server OAuth2 token)
 * and IAM Credentials API {@code signBlob}. No service-account key JSON file is required.
 */
public final class GcpIamStorageSignedUrlSigner implements StorageSignedUrlSigner {

	public static final String DEFAULT_GCS_PRODUCTION_BASE_URL = "https://storage.googleapis.com";
	private static final String METADATA_FLAVOR_HEADER = "Metadata-Flavor";
	private static final String METADATA_FLAVOR_GOOGLE = "Google";
	private static final Duration TOKEN_REFRESH_MARGIN = Duration.ofSeconds(60);

	private final String quarantineBucket;
	private final String gcsBaseUrl;
	private final String configuredServiceAccountEmail;
	private final String iamCredentialsBaseUrl;
	private final String metadataServerBaseUrl;
	private final RestClient restClient;
	private final ObjectMapper objectMapper;
	private final Clock clock;
	private final AtomicReference<CachedToken> tokenCache = new AtomicReference<>();
	private final AtomicReference<String> resolvedEmail = new AtomicReference<>();

	public GcpIamStorageSignedUrlSigner(
			String quarantineBucket,
			String gcsBaseUrl,
			String configuredServiceAccountEmail,
			String iamCredentialsBaseUrl,
			String metadataServerBaseUrl,
			ObjectMapper objectMapper,
			Clock clock
	) {
		this.quarantineBucket = quarantineBucket;
		this.gcsBaseUrl = (gcsBaseUrl == null || gcsBaseUrl.isBlank())
				? DEFAULT_GCS_PRODUCTION_BASE_URL
				: CosmProperties.normalizeBaseUrl(gcsBaseUrl);
		this.configuredServiceAccountEmail =
				configuredServiceAccountEmail == null ? "" : configuredServiceAccountEmail.trim();
		this.iamCredentialsBaseUrl = CosmProperties.normalizeBaseUrl(iamCredentialsBaseUrl);
		this.metadataServerBaseUrl = CosmProperties.normalizeBaseUrl(metadataServerBaseUrl);
		this.objectMapper = objectMapper;
		this.clock = clock;

		HttpClient httpClient = HttpClient.newBuilder()
				.connectTimeout(Duration.ofSeconds(5))
				.build();
		JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
		requestFactory.setReadTimeout(Duration.ofSeconds(10));
		this.restClient = RestClient.builder()
				.requestFactory(requestFactory)
				.build();
	}

	@Override
	public SignedPutUrl signQuarantinePut(SignPutRequest request) {
		String accessToken = getAccessToken();
		String serviceAccountEmail = getServiceAccountEmail();
		PreparedV4PutSigning prepared = GcsV4SigningCalculator.prepare(
				request, quarantineBucket, gcsBaseUrl, serviceAccountEmail);
		String signatureHex = signBlobViaIam(accessToken, serviceAccountEmail, prepared.stringToSign());
		return prepared.toSignedPutUrl(signatureHex);
	}

	private String getAccessToken() {
		Instant now = clock.instant();
		CachedToken cached = tokenCache.get();
		if (cached != null && now.isBefore(cached.refreshAt())) {
			return cached.token();
		}

		URI uri = URI.create(metadataServerBaseUrl + "/computeMetadata/v1/instance/service-accounts/default/token");
		String body = restClient.get()
				.uri(uri)
				.header(METADATA_FLAVOR_HEADER, METADATA_FLAVOR_GOOGLE)
				.retrieve()
				.body(String.class);
		if (body == null || body.isBlank()) {
			throw new IllegalStateException("Metadata server returned empty access token response");
		}
		JsonNode root = objectMapper.readTree(body);
		String token = root.path("access_token").asString("");
		if (token.isBlank()) {
			throw new IllegalStateException("Metadata server token response missing access_token");
		}
		long rawExpiresIn = root.path("expires_in").asLong(300L);
		long expiresInSeconds = rawExpiresIn <= 0L ? 300L : rawExpiresIn;
		Instant refreshAt = now.plusSeconds(expiresInSeconds).minus(TOKEN_REFRESH_MARGIN);
		if (!refreshAt.isAfter(now)) {
			refreshAt = now.plusSeconds(Math.max(1L, expiresInSeconds / 2L));
		}
		tokenCache.set(new CachedToken(token, refreshAt));
		return token;
	}

	private String getServiceAccountEmail() {
		if (!configuredServiceAccountEmail.isEmpty()) {
			return configuredServiceAccountEmail;
		}
		String cached = resolvedEmail.get();
		if (cached != null && !cached.isBlank()) {
			return cached;
		}
		URI uri = URI.create(metadataServerBaseUrl + "/computeMetadata/v1/instance/service-accounts/default/email");
		String email = restClient.get()
				.uri(uri)
				.header(METADATA_FLAVOR_HEADER, METADATA_FLAVOR_GOOGLE)
				.retrieve()
				.body(String.class);
		if (email == null || email.isBlank()) {
			throw new IllegalStateException("Metadata server returned empty service account email");
		}
		String trimmed = email.trim();
		resolvedEmail.set(trimmed);
		return trimmed;
	}

	private String signBlobViaIam(String accessToken, String serviceAccountEmail, String stringToSign) {
		String encodedEmail = URLEncoder.encode(serviceAccountEmail, StandardCharsets.UTF_8).replace("+", "%20");
		URI uri = URI.create(iamCredentialsBaseUrl + "/v1/projects/-/serviceAccounts/" + encodedEmail + ":signBlob");
		String payloadB64 = Base64.getEncoder().encodeToString(stringToSign.getBytes(StandardCharsets.UTF_8));

		String responseBody = restClient.post()
				.uri(uri)
				.header("Authorization", "Bearer " + accessToken)
				.contentType(MediaType.APPLICATION_JSON)
				.body(Map.of("payload", payloadB64))
				.retrieve()
				.body(String.class);
		if (responseBody == null || responseBody.isBlank()) {
			throw new IllegalStateException("IAM signBlob returned empty response");
		}
		JsonNode root = objectMapper.readTree(responseBody);
		String signedBlobB64 = root.path("signedBlob").asString("");
		if (signedBlobB64.isBlank()) {
			throw new IllegalStateException("IAM signBlob response missing signedBlob");
		}
		byte[] signatureBytes = Base64.getDecoder().decode(signedBlobB64);
		return GcsV4SigningCalculator.toLowerHex(signatureBytes);
	}

	private record CachedToken(String token, Instant refreshAt) {
	}

}
