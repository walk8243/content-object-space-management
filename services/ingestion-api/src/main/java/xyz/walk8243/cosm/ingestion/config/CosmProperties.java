package xyz.walk8243.cosm.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "cosm")
public record CosmProperties(
		String gcpProjectId,
		StorageProperties storage,
		UploadProperties upload,
		PubSubProperties pubsub,
		CorsProperties cors
) {

	public record StorageProperties(
			String baseUrl,
			String verifiedBucket
	) {
	}

	public record UploadProperties(
			long maxSizeBytes
	) {
	}

	public record PubSubProperties(
			String baseUrl,
			String conversionJobsTopic,
			String conversionResultsSubscription,
			ResultsPollerProperties resultsPoller
	) {
	}

	public record ResultsPollerProperties(
			boolean enabled,
			long fixedDelayMs,
			int maxMessages
	) {
	}

	public record CorsProperties(
			String allowedOrigins
	) {
	}

	/**
	 * Normalizes emulator or GCP base URLs (adds http:// when missing and strips trailing slashes).
	 */
	public static String normalizeBaseUrl(String rawUrl) {
		if (rawUrl == null || rawUrl.isBlank()) {
			throw new IllegalArgumentException("Base URL must not be blank");
		}
		String trimmed = rawUrl.trim();
		if (!trimmed.startsWith("http://") && !trimmed.startsWith("https://")) {
			trimmed = "http://" + trimmed;
		}
		while (trimmed.endsWith("/")) {
			trimmed = trimmed.substring(0, trimmed.length() - 1);
		}
		return trimmed;
	}

}
