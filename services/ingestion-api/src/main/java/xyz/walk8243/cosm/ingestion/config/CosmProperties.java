package xyz.walk8243.cosm.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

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

	/**
	 * Matches Virus Scan Worker default WORKER_MAX_LEASE_DURATION_SECS (600s).
	 * ADR 0003 §3.2 requires upload_session_grace_seconds > WORKER_MAX_LEASE_DURATION_SECS.
	 */
	public static final long WORKER_MAX_LEASE_DURATION_SECONDS = 600L;

	/**
	 * Cloud Storage V4 signed URL maximum lifetime (7 days).
	 */
	public static final long MAX_V4_SIGNED_URL_TTL_SECONDS = 604_800L;

	public static final String DEFAULT_QUARANTINE_BUCKET = "cosm-quarantine-local";
	public static final String DEFAULT_PUBLIC_BASE_URL = "http://localhost:4443";
	public static final String SIGNED_URL_MODE_EMULATOR = "emulator";
	public static final String SIGNED_URL_MODE_GCP_IAM_V4 = "gcp-iam-v4";
	public static final String DEFAULT_IAM_CREDENTIALS_BASE_URL = "https://iamcredentials.googleapis.com";
	public static final String DEFAULT_METADATA_SERVER_BASE_URL = "http://metadata.google.internal";
	public static final long DEFAULT_SIGNED_URL_TTL_SECONDS = 900L;
	public static final long DEFAULT_UPLOAD_SESSION_GRACE_SECONDS = 1_800L;
	public static final String DEFAULT_SCAN_RESULTS_SUBSCRIPTION = "cosm-scan-results-ingestion";
	public static final String DEFAULT_QUARANTINE_EVENTS_DLQ_SUBSCRIPTION = "cosm-quarantine-events-dlq-ingestion";

	public record StorageProperties(
			String baseUrl,
			String publicBaseUrl,
			String quarantineBucket,
			String verifiedBucket,
			String signedUrlMode,
			String serviceAccountEmail,
			String iamCredentialsBaseUrl,
			String metadataServerBaseUrl,
			long signedUrlTtlSeconds,
			long uploadSessionGraceSeconds
	) {

		@ConstructorBinding
		public StorageProperties {
			if (verifiedBucket == null || verifiedBucket.isBlank()) {
				throw new IllegalArgumentException("storage.verifiedBucket must not be blank");
			}
			if (quarantineBucket == null || quarantineBucket.isBlank()) {
				quarantineBucket = DEFAULT_QUARANTINE_BUCKET;
			}
			verifiedBucket = verifiedBucket.trim();
			quarantineBucket = quarantineBucket.trim();
			if (quarantineBucket.equals(verifiedBucket)) {
				throw new IllegalArgumentException(
						"storage.quarantineBucket and storage.verifiedBucket must be distinct buckets (both '"
								+ quarantineBucket + "')");
			}
			if (publicBaseUrl == null || publicBaseUrl.isBlank()) {
				publicBaseUrl = DEFAULT_PUBLIC_BASE_URL;
			}
			publicBaseUrl = normalizeBaseUrl(publicBaseUrl);
			if (signedUrlMode == null || signedUrlMode.isBlank()) {
				signedUrlMode = SIGNED_URL_MODE_EMULATOR;
			}
			signedUrlMode = signedUrlMode.trim().toLowerCase(java.util.Locale.ROOT);
			if (!SIGNED_URL_MODE_EMULATOR.equals(signedUrlMode)
					&& !SIGNED_URL_MODE_GCP_IAM_V4.equals(signedUrlMode)) {
				throw new IllegalArgumentException(
						"storage.signedUrlMode must be '" + SIGNED_URL_MODE_EMULATOR
								+ "' or '" + SIGNED_URL_MODE_GCP_IAM_V4 + "', got '" + signedUrlMode + "'");
			}
			serviceAccountEmail = serviceAccountEmail == null ? "" : serviceAccountEmail.trim();
			if (iamCredentialsBaseUrl == null || iamCredentialsBaseUrl.isBlank()) {
				iamCredentialsBaseUrl = DEFAULT_IAM_CREDENTIALS_BASE_URL;
			}
			iamCredentialsBaseUrl = normalizeBaseUrl(iamCredentialsBaseUrl);
			if (metadataServerBaseUrl == null || metadataServerBaseUrl.isBlank()) {
				metadataServerBaseUrl = DEFAULT_METADATA_SERVER_BASE_URL;
			}
			metadataServerBaseUrl = normalizeBaseUrl(metadataServerBaseUrl);
			if (signedUrlTtlSeconds < 1L || signedUrlTtlSeconds > MAX_V4_SIGNED_URL_TTL_SECONDS) {
				throw new IllegalArgumentException(
						"storage.signedUrlTtlSeconds must be between 1 and "
								+ MAX_V4_SIGNED_URL_TTL_SECONDS + ", got " + signedUrlTtlSeconds);
			}
			if (uploadSessionGraceSeconds <= WORKER_MAX_LEASE_DURATION_SECONDS) {
				throw new IllegalArgumentException(
						"storage.uploadSessionGraceSeconds (" + uploadSessionGraceSeconds
								+ ") must exceed WORKER_MAX_LEASE_DURATION_SECS ("
								+ WORKER_MAX_LEASE_DURATION_SECONDS + ")");
			}
		}

		public StorageProperties(String baseUrl, String verifiedBucket) {
			this(
					baseUrl,
					DEFAULT_PUBLIC_BASE_URL,
					DEFAULT_QUARANTINE_BUCKET,
					verifiedBucket,
					SIGNED_URL_MODE_EMULATOR,
					"",
					DEFAULT_IAM_CREDENTIALS_BASE_URL,
					DEFAULT_METADATA_SERVER_BASE_URL,
					DEFAULT_SIGNED_URL_TTL_SECONDS,
					DEFAULT_UPLOAD_SESSION_GRACE_SECONDS
			);
		}

	}

	public record UploadProperties(
			long maxSizeBytes,
			ExpiredSessionCleanerProperties expiredSessionCleaner
	) {

		@ConstructorBinding
		public UploadProperties {
			if (expiredSessionCleaner == null) {
				expiredSessionCleaner = ExpiredSessionCleanerProperties.defaults();
			}
		}

		public UploadProperties(long maxSizeBytes) {
			this(maxSizeBytes, ExpiredSessionCleanerProperties.defaults());
		}

	}

	public record ExpiredSessionCleanerProperties(
			boolean enabled,
			long fixedDelayMs,
			int batchSize
	) {

		public ExpiredSessionCleanerProperties {
			if (fixedDelayMs <= 0) {
				throw new IllegalArgumentException("expiredSessionCleaner.fixedDelayMs must be positive");
			}
			if (batchSize <= 0) {
				throw new IllegalArgumentException("expiredSessionCleaner.batchSize must be positive");
			}
		}

		public static ExpiredSessionCleanerProperties defaults() {
			return new ExpiredSessionCleanerProperties(true, 60_000L, 100);
		}

	}

	public record PubSubProperties(
			String baseUrl,
			String conversionJobsTopic,
			String conversionResultsSubscription,
			String conversionJobsDlqSubscription,
			String scanResultsSubscription,
			String quarantineEventsDlqSubscription,
			ResultsPollerProperties resultsPoller,
			JobsDlqPollerProperties jobsDlqPoller,
			ScanResultsPollerProperties scanResultsPoller,
			QuarantineDlqPollerProperties quarantineDlqPoller,
			OutboxPollerProperties outboxPoller,
			OutboxCleanupProperties outboxCleanup
	) {

		@ConstructorBinding
		public PubSubProperties {
			if (conversionJobsDlqSubscription == null || conversionJobsDlqSubscription.isBlank()) {
				conversionJobsDlqSubscription = "cosm-conversion-jobs-dlq-ingestion";
			}
			if (scanResultsSubscription == null || scanResultsSubscription.isBlank()) {
				scanResultsSubscription = DEFAULT_SCAN_RESULTS_SUBSCRIPTION;
			}
			if (quarantineEventsDlqSubscription == null || quarantineEventsDlqSubscription.isBlank()) {
				quarantineEventsDlqSubscription = DEFAULT_QUARANTINE_EVENTS_DLQ_SUBSCRIPTION;
			}
			if (jobsDlqPoller == null) {
				jobsDlqPoller = JobsDlqPollerProperties.defaults();
			}
			if (scanResultsPoller == null) {
				scanResultsPoller = ScanResultsPollerProperties.defaults();
			}
			if (quarantineDlqPoller == null) {
				quarantineDlqPoller = QuarantineDlqPollerProperties.defaults();
			}
			if (outboxPoller == null) {
				outboxPoller = OutboxPollerProperties.defaults();
			}
			if (outboxCleanup == null) {
				outboxCleanup = OutboxCleanupProperties.defaults();
			}
		}

		public PubSubProperties(
				String baseUrl,
				String conversionJobsTopic,
				String conversionResultsSubscription,
				String conversionJobsDlqSubscription,
				ResultsPollerProperties resultsPoller,
				JobsDlqPollerProperties jobsDlqPoller,
				OutboxPollerProperties outboxPoller,
				OutboxCleanupProperties outboxCleanup
		) {
			this(
					baseUrl,
					conversionJobsTopic,
					conversionResultsSubscription,
					conversionJobsDlqSubscription,
					DEFAULT_SCAN_RESULTS_SUBSCRIPTION,
					DEFAULT_QUARANTINE_EVENTS_DLQ_SUBSCRIPTION,
					resultsPoller,
					jobsDlqPoller,
					ScanResultsPollerProperties.defaults(),
					QuarantineDlqPollerProperties.defaults(),
					outboxPoller,
					outboxCleanup
			);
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

	public record ScanResultsPollerProperties(
			boolean enabled,
			long fixedDelayMs,
			int maxMessages
	) {

		public ScanResultsPollerProperties {
			if (fixedDelayMs <= 0) {
				throw new IllegalArgumentException("scanResultsPoller.fixedDelayMs must be positive");
			}
			if (maxMessages <= 0) {
				throw new IllegalArgumentException("scanResultsPoller.maxMessages must be positive");
			}
		}

		public static ScanResultsPollerProperties defaults() {
			return new ScanResultsPollerProperties(true, 1_000L, 10);
		}

	}

	public record QuarantineDlqPollerProperties(
			boolean enabled,
			long fixedDelayMs,
			int maxMessages
	) {

		public QuarantineDlqPollerProperties {
			if (fixedDelayMs <= 0) {
				throw new IllegalArgumentException("quarantineDlqPoller.fixedDelayMs must be positive");
			}
			if (maxMessages <= 0) {
				throw new IllegalArgumentException("quarantineDlqPoller.maxMessages must be positive");
			}
		}

		public static QuarantineDlqPollerProperties defaults() {
			return new QuarantineDlqPollerProperties(true, 2_000L, 10);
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
