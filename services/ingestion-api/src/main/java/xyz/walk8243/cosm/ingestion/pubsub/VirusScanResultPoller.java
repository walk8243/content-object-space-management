package xyz.walk8243.cosm.ingestion.pubsub;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.pubsub.PubSubClient.ReceivedPubSubMessage;
import xyz.walk8243.cosm.ingestion.service.VirusScanResultService;

@Component
@RequiredArgsConstructor
public class VirusScanResultPoller {

	private static final Logger log = LoggerFactory.getLogger(VirusScanResultPoller.class);
	static final long MAX_BACKOFF_MS = 30_000L;

	private final PubSubClient pubSubClient;
	private final ObjectMapper objectMapper;
	private final VirusScanResultService scanResultService;
	private final CosmProperties properties;
	private LongSupplier clock = System::currentTimeMillis;
	private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
	private final AtomicLong nextAllowedPollEpochMs = new AtomicLong(0L);

	VirusScanResultPoller withClock(LongSupplier clock) {
		this.clock = clock;
		return this;
	}

	@Scheduled(fixedDelayString = "${cosm.pubsub.scan-results-poller.fixed-delay-ms:1000}")
	public void scheduledPoll() {
		if (!properties.pubsub().scanResultsPoller().enabled()) {
			return;
		}
		if (clock.getAsLong() < nextAllowedPollEpochMs.get()) {
			return;
		}
		pollOnce();
	}

	public int pollOnce() {
		String subscription = properties.pubsub().scanResultsSubscription();
		int maxMessages = properties.pubsub().scanResultsPoller().maxMessages();

		List<ReceivedPubSubMessage> messages;
		try {
			messages = pubSubClient.pull(subscription, maxMessages);
			nextAllowedPollEpochMs.set(0L);
			int previousFailures = consecutiveFailures.getAndSet(0);
			if (previousFailures > 0) {
				log.info("Recovered Cloud Pub/Sub connection for subscription={} after {} failed attempt(s)",
						subscription, previousFailures);
			}
		}
		catch (RuntimeException ex) {
			int failures = consecutiveFailures.incrementAndGet();
			long baseDelayMs = Math.max(250L, properties.pubsub().scanResultsPoller().fixedDelayMs());
			long backoffMs = Math.min(MAX_BACKOFF_MS, baseDelayMs * (1L << Math.min(failures, 5)));
			nextAllowedPollEpochMs.set(clock.getAsLong() + backoffMs);
			if (failures == 1) {
				log.warn("Failed to pull scan results from subscription={}; backing off for {}ms",
						subscription, backoffMs, ex);
			}
			else {
				log.debug("Still unable to pull from subscription={} (attempt={}, backoff={}ms): {}",
						subscription, failures, backoffMs, ex.getMessage());
			}
			return 0;
		}

		if (messages.isEmpty()) {
			return 0;
		}

		List<String> ackIds = new ArrayList<>();
		for (ReceivedPubSubMessage message : messages) {
			if (message.hasDecodeError()) {
				log.warn("Discarding undecodable scan result messageId={}: {}",
						message.messageId(), message.decodeError());
				ackIds.add(message.ackId());
				continue;
			}

			ScanResultMessage parsed;
			try {
				parsed = objectMapper.readValue(message.data(), ScanResultMessage.class);
			}
			catch (JacksonException ex) {
				log.warn("Discarding unparseable scan result messageId={}: {}",
						message.messageId(), ex.getMessage());
				ackIds.add(message.ackId());
				continue;
			}

			if (parsed == null
					|| parsed.jobId() == null
					|| parsed.spaceId() == null
					|| parsed.objectId() == null
					|| parsed.status() == null
					|| parsed.status().isBlank()) {
				log.warn("Discarding malformed scan result messageId={} (missing required identifiers or status)",
						message.messageId());
				ackIds.add(message.ackId());
				continue;
			}

			try {
				scanResultService.applyScanResult(parsed);
				ackIds.add(message.ackId());
			}
			catch (RuntimeException ex) {
				// Leave unacknowledged so Pub/Sub redelivers once Cloud SQL (PostgreSQL) recovers.
				log.error("Failed to apply scan result messageId={} for objectId={} jobId={}",
						message.messageId(), parsed.objectId(), parsed.jobId(), ex);
			}
		}

		if (!ackIds.isEmpty()) {
			try {
				pubSubClient.acknowledge(subscription, ackIds);
			}
			catch (RuntimeException ex) {
				log.warn("Failed to acknowledge {} scan result messages on subscription={}",
						ackIds.size(), subscription, ex);
			}
		}
		return ackIds.size();
	}

}
