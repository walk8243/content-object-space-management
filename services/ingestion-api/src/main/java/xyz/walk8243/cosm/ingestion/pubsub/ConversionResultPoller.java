package xyz.walk8243.cosm.ingestion.pubsub;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.pubsub.PubSubClient.ReceivedPubSubMessage;
import xyz.walk8243.cosm.ingestion.service.ConversionResultService;

@Component
public class ConversionResultPoller {

	private static final Logger log = LoggerFactory.getLogger(ConversionResultPoller.class);
	static final long MAX_BACKOFF_MS = 30_000L;

	private final PubSubClient pubSubClient;
	private final ObjectMapper objectMapper;
	private final ConversionResultService resultService;
	private final CosmProperties properties;
	private final LongSupplier clock;
	private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
	private final AtomicLong nextAllowedPollEpochMs = new AtomicLong(0L);

	@Autowired
	public ConversionResultPoller(
			PubSubClient pubSubClient,
			ObjectMapper objectMapper,
			ConversionResultService resultService,
			CosmProperties properties
	) {
		this(pubSubClient, objectMapper, resultService, properties, System::currentTimeMillis);
	}

	ConversionResultPoller(
			PubSubClient pubSubClient,
			ObjectMapper objectMapper,
			ConversionResultService resultService,
			CosmProperties properties,
			LongSupplier clock
	) {
		this.pubSubClient = pubSubClient;
		this.objectMapper = objectMapper;
		this.resultService = resultService;
		this.properties = properties;
		this.clock = clock;
	}

	@Scheduled(fixedDelayString = "${cosm.pubsub.results-poller.fixed-delay-ms:1000}")
	public void scheduledPoll() {
		if (!properties.pubsub().resultsPoller().enabled()) {
			return;
		}
		if (clock.getAsLong() < nextAllowedPollEpochMs.get()) {
			return;
		}
		pollOnce();
	}

	public int pollOnce() {
		String subscription = properties.pubsub().conversionResultsSubscription();
		int maxMessages = properties.pubsub().resultsPoller().maxMessages();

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
			long baseDelayMs = Math.max(250L, properties.pubsub().resultsPoller().fixedDelayMs());
			long backoffMs = Math.min(MAX_BACKOFF_MS, baseDelayMs * (1L << Math.min(failures, 5)));
			nextAllowedPollEpochMs.set(clock.getAsLong() + backoffMs);
			if (failures == 1) {
				log.warn("Failed to pull conversion results from subscription={}; backing off for {}ms",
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
			ConversionResultMessage parsed;
			try {
				parsed = objectMapper.readValue(message.data(), ConversionResultMessage.class);
			}
			catch (JacksonException ex) {
				log.warn("Discarding unparseable conversion result messageId={}: {}",
						message.messageId(), ex.getMessage());
				ackIds.add(message.ackId());
				continue;
			}

			if (parsed == null || parsed.jobId() == null || parsed.status() == null || parsed.status().isBlank()) {
				log.warn("Discarding malformed conversion result messageId={} (missing jobId or status)",
						message.messageId());
				ackIds.add(message.ackId());
				continue;
			}

			try {
				resultService.applyResult(parsed);
				ackIds.add(message.ackId());
			}
			catch (RuntimeException ex) {
				// Leave unacknowledged so Pub/Sub redelivers when the DB recovers.
				log.error("Failed to apply conversion result messageId={} for jobId={}",
						message.messageId(), parsed.jobId(), ex);
			}
		}

		if (!ackIds.isEmpty()) {
			try {
				pubSubClient.acknowledge(subscription, ackIds);
			}
			catch (RuntimeException ex) {
				log.warn("Failed to acknowledge {} conversion result messages on subscription={}",
						ackIds.size(), subscription, ex);
			}
		}
		return ackIds.size();
	}

}
