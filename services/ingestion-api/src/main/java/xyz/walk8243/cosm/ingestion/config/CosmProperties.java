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

	/**
	 * Minimum lease threshold matching GcpRestPubSubClient connect (5s) + read (15s) timeout.
	 */
	public static final long MIN_OUTBOX_LEASE_DURATION_MS = 20_000L;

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
			String conversionJobsDlqSubscription,
			ResultsPollerProperties resultsPoller,
			JobsDlqPollerProperties jobsDlqPoller,
			OutboxPollerProperties outboxPoller,
			OutboxCleanupProperties outboxCleanup
	) {

		public PubSubProperties {
			if (conversionJobsDlqSubscription == null || conversionJobsDlqSubscription.isBlank()) {
				conversionJobsDlqSubscription = "cosm-conversion-jobs-dlq-ingestion";
			}
			if (jobsDlqPoller == null) {
				jobsDlqPoller = JobsDlqPollerProperties.defaults();
			}
			if (outboxPoller == null) {
				outboxPoller = OutboxPollerProperties.defaults();
			}
			if (outboxCleanup == null) {
				outboxCleanup = OutboxCleanupProperties.defaults();
			}
		}

	}

	public record ResultsPollerProperties(
			boolean enabled,
			long fixedDelayMs,
			int maxMessages
	) {
	}

	public record JobsDlqPollerProperties(
			boolean enabled,
			long fixedDelayMs,
			int maxMessages
	) {

		public JobsDlqPollerProperties {
			if (fixedDelayMs <= 0) {
				throw new IllegalArgumentException("jobsDlqPoller.fixedDelayMs must be positive");
			}
			if (maxMessages <= 0) {
				throw new IllegalArgumentException("jobsDlqPoller.maxMessages must be positive");
			}
		}

		public static JobsDlqPollerProperties defaults() {
			return new JobsDlqPollerProperties(true, 2_000L, 10);
		}

	}

	public record OutboxPollerProperties(
			boolean enabled,
			long fixedDelayMs,
			int batchSize,
			long leaseDurationMs,
			int maxAttempts,
			long initialBackoffMs,
			long maxBackoffMs
	) {

		public OutboxPollerProperties {
			if (fixedDelayMs <= 0) {
				throw new IllegalArgumentException("outboxPoller.fixedDelayMs must be positive");
			}
			if (batchSize <= 0) {
				throw new IllegalArgumentException("outboxPoller.batchSize must be positive");
			}
			if (leaseDurationMs <= MIN_OUTBOX_LEASE_DURATION_MS) {
				throw new IllegalArgumentException(
						"outboxPoller.leaseDurationMs must exceed single HTTP publish timeout ("
								+ MIN_OUTBOX_LEASE_DURATION_MS + "ms)");
			}
			if (maxAttempts < 1) {
				throw new IllegalArgumentException("outboxPoller.maxAttempts must be at least 1");
			}
			if (initialBackoffMs <= 0) {
				throw new IllegalArgumentException("outboxPoller.initialBackoffMs must be positive");
			}
			if (maxBackoffMs < initialBackoffMs) {
				throw new IllegalArgumentException(
						"outboxPoller.maxBackoffMs must be greater than or equal to initialBackoffMs");
			}
		}

		public static OutboxPollerProperties defaults() {
			return new OutboxPollerProperties(true, 500L, 20, 60_000L, 10, 1_000L, 60_000L);
		}

	}

	public record OutboxCleanupProperties(
			boolean enabled,
			long fixedDelayMs,
			long retentionHours,
			int batchSize
	) {

		public OutboxCleanupProperties {
			if (fixedDelayMs <= 0) {
				throw new IllegalArgumentException("outboxCleanup.fixedDelayMs must be positive");
			}
			if (retentionHours <= 0) {
				throw new IllegalArgumentException("outboxCleanup.retentionHours must be positive");
			}
			if (batchSize <= 0) {
				throw new IllegalArgumentException("outboxCleanup.batchSize must be positive");
			}
		}

		public static OutboxCleanupProperties defaults() {
			return new OutboxCleanupProperties(true, 3_600_000L, 168L, 1000);
		}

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
