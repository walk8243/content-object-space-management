package xyz.walk8243.cosm.ingestion.pubsub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.domain.OutboxStatus;
import xyz.walk8243.cosm.ingestion.service.OutboxRelayService;

class OutboxRelayPollerTest {

	private final ObjectMapper objectMapper = JsonMapper.builder().build();

	private static CosmProperties testProperties() {
		return testPropertiesWithLease(60_000L);
	}

	private static CosmProperties testPropertiesWithLease(long leaseDurationMs) {
		return new CosmProperties(
				"cosm-local",
				new CosmProperties.StorageProperties("http://127.0.0.1:4443", "cosm-verified-local"),
				new CosmProperties.UploadProperties(1024),
				new CosmProperties.PubSubProperties(
						"http://127.0.0.1:8085",
						"cosm-conversion-jobs",
						"cosm-conversion-results-ingestion",
						"cosm-conversion-jobs-dlq-ingestion",
						new CosmProperties.ResultsPollerProperties(false, 1000L, 10),
						new CosmProperties.JobsDlqPollerProperties(false, 2000L, 10),
						new CosmProperties.OutboxPollerProperties(true, 500L, 20, leaseDurationMs, 3, 1_000L, 5_000L),
						CosmProperties.OutboxCleanupProperties.defaults()
				),
				new CosmProperties.CorsProperties("http://localhost:3000")
		);
	}

	@Test
	void calculatesExponentialBackoffSafelyWithoutOverflow() {
		assertEquals(1_000L, OutboxRelayService.calculateBackoffDelayMs(1, 1_000L, 60_000L));
		assertEquals(2_000L, OutboxRelayService.calculateBackoffDelayMs(2, 1_000L, 60_000L));
		assertEquals(4_000L, OutboxRelayService.calculateBackoffDelayMs(3, 1_000L, 60_000L));
		assertEquals(60_000L, OutboxRelayService.calculateBackoffDelayMs(10, 1_000L, 60_000L));
		assertEquals(60_000L, OutboxRelayService.calculateBackoffDelayMs(100, Long.MAX_VALUE / 2, 60_000L));
		assertEquals(1_000L, OutboxRelayService.calculateBackoffDelayMs(0, 1_000L, 60_000L));
	}

	@Test
	void releasesRemainingClaimsWhenLeaseBudgetIsExhausted() {
		Instant t0 = Instant.parse("2026-12-30T00:00:00Z");
		MutableClock clock = new MutableClock(t0);
		Instant leaseUntil = t0.plusSeconds(60);

		OutboxEvent.Claimed first = claimedEvent(1, 3, leaseUntil, null, t0);
		OutboxEvent.Claimed second = claimedEvent(1, 3, leaseUntil, null, t0.plusMillis(1));
		List<UUID> publishedIds = new ArrayList<>();
		List<UUID> finalizedIds = new ArrayList<>();
		List<UUID> releasedIds = new ArrayList<>();

		OutboxRelayService relayService = new OutboxRelayService(null, null, null) {
			@Override
			public List<OutboxEvent.Claimed> claimNextBatch(Instant now, Duration leaseDuration, int batchSize) {
				return List.of(first, second);
			}

			@Override
			public boolean finalizePublished(UUID id, int claimedAttemptCount, Instant now) {
				finalizedIds.add(id);
				return true;
			}

			@Override
			public boolean releaseUnattemptedClaim(UUID id, int claimedAttemptCount, Instant now) {
				releasedIds.add(id);
				return true;
			}
		};

		PubSubClient pubSubClient = new RecordingPubSubClient((topic, rawJson, attrs) -> {
			publishedIds.add(UUID.fromString(attrs.get("outboxEventId")));
			// Simulate a slow HTTP publish leaving exactly 20s (threshold) on the lease.
			clock.advance(Duration.ofSeconds(40));
		});

		OutboxRelayPoller poller = new OutboxRelayPoller(relayService, pubSubClient, objectMapper, testProperties())
				.withClock(clock);

		int published = poller.pollOnce(t0);
		assertEquals(1, published);
		assertEquals(List.of(first.id()), publishedIds);
		assertEquals(List.of(first.id()), finalizedIds);
		assertEquals(List.of(second.id()), releasedIds);
	}

	@Test
	void makesForwardProgressAtMinimumValidLeaseDurationAndEnrichesFallbackJobIdAttribute() {
		Instant t0 = Instant.parse("2026-12-30T00:00:00Z");
		MutableClock clock = new MutableClock(t0);
		long minValidLeaseMs = CosmProperties.MIN_OUTBOX_LEASE_DURATION_MS + 1L;
		Instant leaseUntil = t0.plusMillis(minValidLeaseMs);

		OutboxEvent.Claimed firstWithBrokenAttrs = new OutboxEvent.Claimed(
				UUID.randomUUID(),
				"conversion.job.requested",
				"cosm-conversion-jobs",
				UUID.randomUUID(),
				"{\"jobId\":\"j1\"}",
				"{malformed-json",
				1,
				3,
				leaseUntil,
				null,
				t0,
				t0
		);
		OutboxEvent.Claimed second = claimedEvent(1, 3, leaseUntil, null, t0.plusMillis(1));
		List<Map<String, String>> capturedAttributes = new ArrayList<>();
		List<UUID> releasedIds = new ArrayList<>();

		OutboxRelayService relayService = new OutboxRelayService(null, null, null) {
			@Override
			public List<OutboxEvent.Claimed> claimNextBatch(Instant now, Duration leaseDuration, int batchSize) {
				// Real DB claim round-trip takes >= 1ms, dropping remaining lease below 20,000ms before item 0.
				clock.advance(Duration.ofMillis(50));
				return List.of(firstWithBrokenAttrs, second);
			}

			@Override
			public boolean finalizePublished(UUID id, int claimedAttemptCount, Instant now) {
				return true;
			}

			@Override
			public boolean releaseUnattemptedClaim(UUID id, int claimedAttemptCount, Instant now) {
				releasedIds.add(id);
				return true;
			}
		};

		PubSubClient pubSubClient = new RecordingPubSubClient((topic, rawJson, attrs) -> {
			capturedAttributes.add(attrs);
			clock.advance(Duration.ofMillis(20));
		});

		OutboxRelayPoller poller = new OutboxRelayPoller(
				relayService, pubSubClient, objectMapper, testPropertiesWithLease(minValidLeaseMs))
				.withClock(clock);

		int published = poller.pollOnce(t0);
		assertEquals(1, published, "First event must still publish without livelocking when lease is 20,001ms");
		assertEquals(1, capturedAttributes.size());
		assertEquals(firstWithBrokenAttrs.id().toString(), capturedAttributes.get(0).get("outboxEventId"));
		assertEquals("conversion.job.requested", capturedAttributes.get(0).get("eventType"));
		assertEquals(firstWithBrokenAttrs.jobId().toString(), capturedAttributes.get(0).get("jobId"));
		assertEquals(List.of(second.id()), releasedIds,
				"Second event must be released when remaining lease is <= 20,000ms after first publish");
	}

	@Test
	void finalizesReclaimedFinalAttemptOverflowWithoutPublishing() {
		Instant t0 = Instant.parse("2026-12-30T00:00:00Z");
		MutableClock clock = new MutableClock(t0);
		OutboxEvent.Claimed overflowed = claimedEvent(4, 3, t0.plusSeconds(60), null, t0);
		AtomicInteger publishCalls = new AtomicInteger(0);
		AtomicReference<String> capturedError = new AtomicReference<>();

		OutboxRelayService relayService = new OutboxRelayService(null, null, null) {
			@Override
			public List<OutboxEvent.Claimed> claimNextBatch(Instant now, Duration leaseDuration, int batchSize) {
				return List.of(overflowed);
			}

			@Override
			public OutboxStatus finalizeFailure(
					OutboxEvent.Claimed claimed,
					String errorMessage,
					Instant now,
					long initialBackoffMs,
					long maxBackoffMs
			) {
				capturedError.set(errorMessage);
				return OutboxStatus.FAILED;
			}
		};

		PubSubClient pubSubClient = new RecordingPubSubClient((topic, rawJson, attrs) ->
				publishCalls.incrementAndGet());

		OutboxRelayPoller poller = new OutboxRelayPoller(relayService, pubSubClient, objectMapper, testProperties())
				.withClock(clock);

		int published = poller.pollOnce(t0);
		assertEquals(0, published);
		assertEquals(0, publishCalls.get());
		assertTrue(capturedError.get().contains("lease expired"));
	}

	@Test
	void backsOffExponentiallyWhenClaimFailsAndRecovers() {
		Instant t0 = Instant.parse("2026-12-30T00:00:00Z");
		MutableClock clock = new MutableClock(t0);
		AtomicBoolean failClaim = new AtomicBoolean(true);
		AtomicInteger claimCalls = new AtomicInteger(0);

		OutboxRelayService relayService = new OutboxRelayService(null, null, null) {
			@Override
			public List<OutboxEvent.Claimed> claimNextBatch(Instant now, Duration leaseDuration, int batchSize) {
				claimCalls.incrementAndGet();
				if (failClaim.get()) {
					throw new RuntimeException("DB unavailable");
				}
				return List.of();
			}
		};

		PubSubClient pubSubClient = new RecordingPubSubClient((topic, rawJson, attrs) -> {
		});
		OutboxRelayPoller poller = new OutboxRelayPoller(relayService, pubSubClient, objectMapper, testProperties())
				.withClock(clock);

		// 1st failure -> base 500ms * 2^1 = 1000ms backoff
		poller.scheduledPoll();
		assertEquals(1, claimCalls.get());

		clock.advance(Duration.ofMillis(999));
		poller.scheduledPoll();
		assertEquals(1, claimCalls.get());

		// 2nd failure at +1000ms -> 500ms * 2^2 = 2000ms backoff
		clock.advance(Duration.ofMillis(1));
		poller.scheduledPoll();
		assertEquals(2, claimCalls.get());

		clock.advance(Duration.ofMillis(1999));
		poller.scheduledPoll();
		assertEquals(2, claimCalls.get());

		// Recover at +2000ms -> resets backoff
		failClaim.set(false);
		clock.advance(Duration.ofMillis(1));
		poller.scheduledPoll();
		assertEquals(3, claimCalls.get());

		clock.advance(Duration.ofMillis(500));
		poller.scheduledPoll();
		assertEquals(4, claimCalls.get());
	}

	private static OutboxEvent.Claimed claimedEvent(
			int attemptCount,
			int maxAttempts,
			Instant lockedUntil,
			String lastError,
			Instant createdAt
	) {
		return new OutboxEvent.Claimed(
				UUID.randomUUID(),
				"conversion.job.requested",
				"cosm-conversion-jobs",
				UUID.randomUUID(),
				"{\"jobId\":\"j\"}",
				"{\"targetType\":\"thumbnail_png\"}",
				attemptCount,
				maxAttempts,
				lockedUntil,
				lastError,
				createdAt,
				createdAt
		);
	}

	@FunctionalInterface
	private interface PublishHandler {
		void handle(String topic, String rawJsonPayload, Map<String, String> attributes);
	}

	private record RecordingPubSubClient(PublishHandler handler) implements PubSubClient {
		@Override
		public void publishJson(String topic, Object payload) {
			throw new UnsupportedOperationException("Expected publishRawJson");
		}

		@Override
		public void publishRawJson(String topic, String rawJsonPayload, Map<String, String> attributes) {
			handler.handle(topic, rawJsonPayload, attributes);
		}

		@Override
		public List<ReceivedPubSubMessage> pull(String subscription, int maxMessages) {
			return List.of();
		}

		@Override
		public void acknowledge(String subscription, List<String> ackIds) {
		}
	}

	private static final class MutableClock extends Clock {
		private Instant current;

		private MutableClock(Instant initial) {
			this.current = initial;
		}

		private void advance(Duration duration) {
			this.current = this.current.plus(duration);
		}

		@Override
		public ZoneId getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			return this;
		}

		@Override
		public Instant instant() {
			return current;
		}
	}

}
