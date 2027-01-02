package xyz.walk8243.cosm.ingestion.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import xyz.walk8243.cosm.ingestion.pubsub.GcpRestPubSubClient;

class CosmPropertiesTest {

	@Test
	void normalizesEmulatorAndProductionBaseUrls() {
		assertEquals("http://localhost:8085", CosmProperties.normalizeBaseUrl("localhost:8085"));
		assertEquals("http://pubsub-emulator:8085", CosmProperties.normalizeBaseUrl("http://pubsub-emulator:8085/"));
		assertEquals("https://storage.googleapis.com", CosmProperties.normalizeBaseUrl("https://storage.googleapis.com///"));
		assertThrows(IllegalArgumentException.class, () -> CosmProperties.normalizeBaseUrl("   "));
	}

	@Test
	void validatesOutboxPollerLeaseTimeoutAndBounds() {
		assertEquals(GcpRestPubSubClient.MAX_PUBLISH_DURATION_MS, CosmProperties.MIN_OUTBOX_LEASE_DURATION_MS);
		CosmProperties.OutboxPollerProperties defaults = CosmProperties.OutboxPollerProperties.defaults();
		assertEquals(60_000L, defaults.leaseDurationMs());
		assertEquals(10, defaults.maxAttempts());

		CosmProperties.OutboxPollerProperties minValid = new CosmProperties.OutboxPollerProperties(
				true, 100L, 1, CosmProperties.MIN_OUTBOX_LEASE_DURATION_MS + 1L, 1, 500L, 500L);
		assertEquals(20_001L, minValid.leaseDurationMs());

		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxPollerProperties(
				true, 500L, 20, CosmProperties.MIN_OUTBOX_LEASE_DURATION_MS, 10, 1_000L, 60_000L));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxPollerProperties(
				true, 500L, 20, 10_000L, 10, 1_000L, 60_000L));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxPollerProperties(
				true, 0L, 20, 60_000L, 10, 1_000L, 60_000L));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxPollerProperties(
				true, 500L, 0, 60_000L, 10, 1_000L, 60_000L));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxPollerProperties(
				true, 500L, 20, 60_000L, 0, 1_000L, 60_000L));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxPollerProperties(
				true, 500L, 20, 60_000L, 10, 0L, 60_000L));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxPollerProperties(
				true, 500L, 20, 60_000L, 10, 5_000L, 4_999L));
	}

	@Test
	void validatesOutboxCleanupBounds() {
		CosmProperties.OutboxCleanupProperties defaults = CosmProperties.OutboxCleanupProperties.defaults();
		assertEquals(168L, defaults.retentionHours());
		assertEquals(1000, defaults.batchSize());

		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxCleanupProperties(
				true, 0L, 168L, 1000));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxCleanupProperties(
				true, 3_600_000L, 0L, 1000));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.OutboxCleanupProperties(
				true, 3_600_000L, 168L, 0));
	}

	@Test
	void validatesJobsDlqPollerBoundsAndDefaults() {
		CosmProperties.JobsDlqPollerProperties defaults = CosmProperties.JobsDlqPollerProperties.defaults();
		assertEquals(true, defaults.enabled());
		assertEquals(2_000L, defaults.fixedDelayMs());
		assertEquals(10, defaults.maxMessages());

		CosmProperties.PubSubProperties pubsub = new CosmProperties.PubSubProperties(
				"http://127.0.0.1:8085",
				"cosm-conversion-jobs",
				"cosm-conversion-results-ingestion",
				" ",
				new CosmProperties.ResultsPollerProperties(true, 1000L, 10),
				null,
				null,
				null
		);
		assertEquals("cosm-conversion-jobs-dlq-ingestion", pubsub.conversionJobsDlqSubscription());
		assertEquals(defaults, pubsub.jobsDlqPoller());

		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.JobsDlqPollerProperties(
				true, 0L, 10));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.JobsDlqPollerProperties(
				true, -1L, 10));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.JobsDlqPollerProperties(
				true, 2_000L, 0));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.JobsDlqPollerProperties(
				true, 2_000L, -5));
	}

	@Test
	void validatesStorageBucketsSignedUrlModeTtlAndGracePeriodInvariant() {
		CosmProperties.StorageProperties defaults =
				new CosmProperties.StorageProperties("http://127.0.0.1:4443", "cosm-verified-local");
		assertEquals("cosm-quarantine-local", defaults.quarantineBucket());
		assertEquals("emulator", defaults.signedUrlMode());
		assertEquals(900L, defaults.signedUrlTtlSeconds());
		assertEquals(1_800L, defaults.uploadSessionGraceSeconds());

		// Same bucket rejected
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.StorageProperties(
				"http://127.0.0.1:4443", "http://localhost:4443", "same", "same",
				"emulator", "", "https://iamcredentials.googleapis.com", "http://metadata.google.internal",
				900L, 1_800L));

		// Unknown signed-url mode rejected
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.StorageProperties(
				"http://127.0.0.1:4443", "http://localhost:4443", "q", "v",
				"invalid-mode", "", "https://iamcredentials.googleapis.com", "http://metadata.google.internal",
				900L, 1_800L));

		// TTL out of V4 bounds rejected
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.StorageProperties(
				"http://127.0.0.1:4443", "http://localhost:4443", "q", "v",
				"emulator", "", "https://iamcredentials.googleapis.com", "http://metadata.google.internal",
				0L, 1_800L));
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.StorageProperties(
				"http://127.0.0.1:4443", "http://localhost:4443", "q", "v",
				"emulator", "", "https://iamcredentials.googleapis.com", "http://metadata.google.internal",
				604_801L, 1_800L));

		// Grace period must strictly exceed WORKER_MAX_LEASE_DURATION_SECS (600s)
		assertThrows(IllegalArgumentException.class, () -> new CosmProperties.StorageProperties(
				"http://127.0.0.1:4443", "http://localhost:4443", "q", "v",
				"emulator", "", "https://iamcredentials.googleapis.com", "http://metadata.google.internal",
				900L, CosmProperties.WORKER_MAX_LEASE_DURATION_SECONDS));
	}

}
