package xyz.walk8243.cosm.ingestion.pubsub;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

	private final PubSubClient pubSubClient;
	private final ObjectMapper objectMapper;
	private final ConversionResultService resultService;
	private final CosmProperties properties;
	private final AtomicBoolean lastPollFailed = new AtomicBoolean(false);

	public ConversionResultPoller(
			PubSubClient pubSubClient,
			ObjectMapper objectMapper,
			ConversionResultService resultService,
			CosmProperties properties
	) {
		this.pubSubClient = pubSubClient;
		this.objectMapper = objectMapper;
		this.resultService = resultService;
		this.properties = properties;
	}

	@Scheduled(fixedDelayString = "${cosm.pubsub.results-poller.fixed-delay-ms:1000}")
	public void scheduledPoll() {
		if (!properties.pubsub().resultsPoller().enabled()) {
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
			if (lastPollFailed.getAndSet(false)) {
				log.info("Recovered Cloud Pub/Sub connection for subscription={}", subscription);
			}
		}
		catch (RuntimeException ex) {
			if (!lastPollFailed.getAndSet(true)) {
				log.warn("Failed to pull conversion results from subscription={}; will keep retrying",
						subscription, ex);
			}
			else {
				log.debug("Still unable to pull from subscription={}: {}", subscription, ex.getMessage());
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
