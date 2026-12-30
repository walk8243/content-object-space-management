package xyz.walk8243.cosm.ingestion.pubsub;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.config.CosmProperties.OutboxPollerProperties;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.service.OutboxRelayService;

@Component
@RequiredArgsConstructor
public class OutboxRelayPoller {

	private static final Logger log = LoggerFactory.getLogger(OutboxRelayPoller.class);
	private static final TypeReference<Map<String, String>> STRING_MAP_TYPE = new TypeReference<>() {
	};
	static final long MAX_CLAIM_BACKOFF_MS = 30_000L;

	private final OutboxRelayService relayService;
	private final PubSubClient pubSubClient;
	private final ObjectMapper objectMapper;
	private final CosmProperties properties;
	private Clock clock = Clock.systemUTC();
	private final AtomicInteger consecutiveClaimFailures = new AtomicInteger(0);
	private final AtomicLong nextAllowedPollEpochMs = new AtomicLong(0L);

	public OutboxRelayPoller withClock(Clock clock) {
		this.clock = clock;
		return this;
	}

	@Scheduled(fixedDelayString = "${cosm.pubsub.outbox-poller.fixed-delay-ms:500}")
	public void scheduledPoll() {
		if (!properties.pubsub().outboxPoller().enabled()) {
			return;
		}
		if (clock.millis() < nextAllowedPollEpochMs.get()) {
			return;
		}
		pollOnce();
	}

	public int pollOnce() {
		return pollOnce(clock.instant());
	}

	public int pollOnce(Instant claimNow) {
		OutboxPollerProperties cfg = properties.pubsub().outboxPoller();
		Instant startReal = clock.instant();

		List<OutboxEvent.Claimed> batch;
		try {
			batch = relayService.claimNextBatch(
					claimNow,
					Duration.ofMillis(cfg.leaseDurationMs()),
					cfg.batchSize());
			nextAllowedPollEpochMs.set(0L);
			int previousFailures = consecutiveClaimFailures.getAndSet(0);
			if (previousFailures > 0) {
				log.info("Recovered outbox claim polling after {} failed attempt(s)", previousFailures);
			}
		}
		catch (RuntimeException ex) {
			int failures = consecutiveClaimFailures.incrementAndGet();
			long baseDelayMs = Math.max(250L, cfg.fixedDelayMs());
			long backoffMs = Math.min(MAX_CLAIM_BACKOFF_MS, baseDelayMs * (1L << Math.min(failures, 5)));
			nextAllowedPollEpochMs.set(clock.millis() + backoffMs);
			if (failures == 1) {
				log.warn("Failed to claim outbox events; backing off for {}ms", backoffMs, ex);
			}
			else {
				log.debug("Still unable to claim outbox events (attempt={}, backoff={}ms): {}",
						failures, backoffMs, ex.getMessage());
			}
			return 0;
		}

		if (batch == null || batch.isEmpty()) {
			return 0;
		}

		int publishedCount = 0;
		boolean attemptedPublish = false;
		boolean leaseBudgetExhausted = false;

		for (OutboxEvent.Claimed claimed : batch) {
			Instant effectiveNow = claimNow.plus(Duration.between(startReal, clock.instant()));

			// Rows reclaimed after crashing on their final attempt exceed max_attempts; finalize without publishing.
			if (claimed.attemptCount() > claimed.maxAttempts()) {
				String errorMessage = (claimed.lastError() == null || claimed.lastError().isBlank())
						? "Outbox event lease expired on final attempt"
						: claimed.lastError();
				log.warn("Finalizing outbox event id={} as failed without republishing (attemptCount={}, maxAttempts={})",
						claimed.id(), claimed.attemptCount(), claimed.maxAttempts());
				try {
					relayService.finalizeFailure(
							claimed,
							errorMessage,
							effectiveNow,
							cfg.initialBackoffMs(),
							cfg.maxBackoffMs());
				}
				catch (RuntimeException dbEx) {
					log.error("Failed to finalize expired final-attempt outbox event id={}", claimed.id(), dbEx);
				}
				continue;
			}

			if (!leaseBudgetExhausted) {
				long remainingLeaseMs = claimed.lockedUntil() == null
						? 0L
						: Duration.between(effectiveNow, claimed.lockedUntil()).toMillis();
				// Allow the first event in a batch to proceed past Tx-Claim round-trip overhead when leaseDurationMs
				// is configured near MIN_OUTBOX_LEASE_DURATION_MS (20,001ms+), while still aborting if >=50% of the
				// lease was already lost before item 0 or <=20s remains for subsequent events.
				long minRequiredLeaseMs = attemptedPublish
						? GcpRestPubSubClient.MAX_PUBLISH_DURATION_MS
						: Math.min(GcpRestPubSubClient.MAX_PUBLISH_DURATION_MS, cfg.leaseDurationMs() / 2);
				if (remainingLeaseMs <= minRequiredLeaseMs) {
					leaseBudgetExhausted = true;
					log.warn("Outbox batch lease budget exhausted (remainingLeaseMs={}, thresholdMs={}); releasing remaining claims",
							remainingLeaseMs, minRequiredLeaseMs);
				}
			}

			if (leaseBudgetExhausted) {
				try {
					relayService.releaseUnattemptedClaim(claimed.id(), claimed.attemptCount(), effectiveNow);
				}
				catch (RuntimeException dbEx) {
					log.error("Failed to release unattempted outbox claim id={}", claimed.id(), dbEx);
				}
				continue;
			}

			attemptedPublish = true;
			Map<String, String> attributes = parseAndEnrichAttributes(claimed);
			try {
				pubSubClient.publishRawJson(claimed.topic(), claimed.payload(), attributes);
			}
			catch (RuntimeException publishEx) {
				Instant finalizeNow = claimNow.plus(Duration.between(startReal, clock.instant()));
				log.warn("Failed to publish outbox event id={} (attempt={}/{}, topic={}): {}",
						claimed.id(), claimed.attemptCount(), claimed.maxAttempts(), claimed.topic(),
						publishEx.getMessage());
				try {
					relayService.finalizeFailure(
							claimed,
							publishEx.getMessage(),
							finalizeNow,
							cfg.initialBackoffMs(),
							cfg.maxBackoffMs());
				}
				catch (RuntimeException dbEx) {
					log.error("Failed to finalize publish failure for outbox event id={}", claimed.id(), dbEx);
				}
				continue;
			}

			Instant finalizeNow = claimNow.plus(Duration.between(startReal, clock.instant()));
			try {
				if (relayService.finalizePublished(claimed.id(), claimed.attemptCount(), finalizeNow)) {
					publishedCount++;
				}
			}
			catch (RuntimeException dbEx) {
				log.error("Failed to mark outbox event id={} as published; lease expiry will trigger redelivery",
						claimed.id(), dbEx);
			}
		}

		return publishedCount;
	}

	private Map<String, String> parseAndEnrichAttributes(OutboxEvent.Claimed claimed) {
		Map<String, String> attributes = new LinkedHashMap<>();
		String json = claimed.attributesJson();
		if (json != null && !json.isBlank()) {
			try {
				Map<String, String> parsed = objectMapper.readValue(json, STRING_MAP_TYPE);
				if (parsed != null) {
					attributes.putAll(parsed);
				}
			}
			catch (JacksonException ex) {
				log.warn("Failed to parse outbox attributes JSON for id={}; sending minimal attributes",
						claimed.id(), ex);
			}
		}
		attributes.putIfAbsent("outboxEventId", claimed.id().toString());
		attributes.putIfAbsent("eventType", claimed.eventType());
		if (claimed.jobId() != null) {
			attributes.putIfAbsent("jobId", claimed.jobId().toString());
		}
		return attributes;
	}

}
