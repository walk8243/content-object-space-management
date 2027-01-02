package xyz.walk8243.cosm.ingestion.pubsub;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.pubsub.PubSubClient.ReceivedPubSubMessage;
import xyz.walk8243.cosm.ingestion.service.VirusScanResultService;
import xyz.walk8243.cosm.ingestion.storage.ImmutableStorageKeyParser;
import xyz.walk8243.cosm.ingestion.storage.ImmutableStorageKeyParser.ParsedOriginalKey;

@Component
@RequiredArgsConstructor
public class QuarantineScanDlqPoller {

	static final long MAX_BACKOFF_MS = 30_000L;
	static final String ATTR_OBJECT_ID = "objectId";
	static final String ATTR_DELIVERY_COUNT = "CloudPubSubDeadLetterSourceDeliveryCount";
	private static final int MAX_DIAGNOSTIC_LENGTH = 300;

	private static final Logger log = LoggerFactory.getLogger(QuarantineScanDlqPoller.class);

	private final PubSubClient pubSubClient;
	private final ObjectMapper objectMapper;
	private final VirusScanResultService scanResultService;
	private final CosmProperties properties;
	private LongSupplier clock = System::currentTimeMillis;
	private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
	private final AtomicLong nextAllowedPollEpochMs = new AtomicLong(0L);

	QuarantineScanDlqPoller withClock(LongSupplier clock) {
		this.clock = clock;
		return this;
	}

	@Scheduled(fixedDelayString = "${cosm.pubsub.quarantine-dlq-poller.fixed-delay-ms:2000}")
	public void scheduledPoll() {
		if (!properties.pubsub().quarantineDlqPoller().enabled()) {
			return;
		}
		if (clock.getAsLong() < nextAllowedPollEpochMs.get()) {
			return;
		}
		pollOnce();
	}

	public int pollOnce() {
		String subscription = properties.pubsub().quarantineEventsDlqSubscription();
		int maxMessages = properties.pubsub().quarantineDlqPoller().maxMessages();

		List<ReceivedPubSubMessage> messages;
		try {
			messages = pubSubClient.pull(subscription, maxMessages);
			nextAllowedPollEpochMs.set(0L);
			int previousFailures = consecutiveFailures.getAndSet(0);
			if (previousFailures > 0) {
				log.info("Recovered Cloud Pub/Sub connection for quarantine DLQ subscription={} after {} failed attempt(s)",
						subscription, previousFailures);
			}
		}
		catch (RuntimeException ex) {
			int failures = consecutiveFailures.incrementAndGet();
			long baseDelayMs = Math.max(250L, properties.pubsub().quarantineDlqPoller().fixedDelayMs());
			long backoffMs = Math.min(MAX_BACKOFF_MS, baseDelayMs * (1L << Math.min(failures, 5)));
			nextAllowedPollEpochMs.set(clock.getAsLong() + backoffMs);
			if (failures == 1) {
				log.warn("Failed to pull quarantine DLQ messages from subscription={}; backing off for {}ms",
						subscription, backoffMs, ex);
			}
			else {
				log.debug("Still unable to pull from quarantine DLQ subscription={} (attempt={}, backoff={}ms): {}",
						subscription, failures, backoffMs, ex.getMessage());
			}
			return 0;
		}

		if (messages.isEmpty()) {
			return 0;
		}

		List<String> ackIds = new ArrayList<>();
		for (ReceivedPubSubMessage message : messages) {
			KeyExtraction extraction = extractOriginalKey(message);
			if (extraction.parsedKey() == null) {
				log.error(
						"Discarding unrecoverable quarantine DLQ poison message without valid 5-segment object key: "
								+ "subscription={}, messageId={}, attributes={}, reason={}",
						subscription, message.messageId(), message.attributes(), extraction.diagnosticReason());
				ackIds.add(message.ackId());
				continue;
			}

			ParsedOriginalKey parsedKey = extraction.parsedKey();
			String dlqReason = buildDlqReason(message, extraction);
			try {
				scanResultService.handleRejected(parsedKey.spaceId(), parsedKey.objectId(), dlqReason);
				ackIds.add(message.ackId());
			}
			catch (RuntimeException ex) {
				// Leave unacknowledged so Pub/Sub redelivers once Cloud SQL (PostgreSQL) recovers.
				log.error(
						"Failed to reject quarantine DLQ objectId={} for messageId={}; leaving unacknowledged for retry",
						parsedKey.objectId(), message.messageId(), ex);
			}
		}

		if (!ackIds.isEmpty()) {
			try {
				pubSubClient.acknowledge(subscription, ackIds);
			}
			catch (RuntimeException ex) {
				log.warn("Failed to acknowledge {} quarantine DLQ messages on subscription={}",
						ackIds.size(), subscription, ex);
			}
		}
		return ackIds.size();
	}

	/**
	 * Priority per ADR 0003 §3.5:
	 * 1) JSON payload root {@code "name"} field.
	 * 2) Fallback GCS notification attribute {@code attributes["objectId"]} (5-segment GCS key).
	 */
	private KeyExtraction extractOriginalKey(ReceivedPubSubMessage message) {
		String payloadIssue = null;
		if (message.hasDecodeError()) {
			payloadIssue = message.decodeError();
		}
		else if (message.data() == null || message.data().isBlank()) {
			payloadIssue = "empty payload";
		}
		else {
			try {
				JsonNode root = objectMapper.readTree(message.data());
				if (root == null || !root.isObject()) {
					payloadIssue = "payload JSON root is not an object";
				}
				else {
					JsonNode nameNode = root.path("name");
					if (nameNode.isMissingNode() || nameNode.isNull()) {
						payloadIssue = "missing name in payload JSON";
					}
					else if (!nameNode.isString()) {
						payloadIssue = "payload name is not a string";
					}
					else {
						Optional<ParsedOriginalKey> parsed = ImmutableStorageKeyParser.parseOriginalKey(nameNode.asString(""));
						if (parsed.isPresent()) {
							return new KeyExtraction(parsed.get(), false, null);
						}
						payloadIssue = "invalid 5-segment original object key in payload.name";
					}
				}
			}
			catch (JacksonException ex) {
				payloadIssue = "malformed JSON payload: " + ex.getMessage();
			}
		}

		String attrObjectId = message.attributes().get(ATTR_OBJECT_ID);
		Optional<ParsedOriginalKey> fromAttr = ImmutableStorageKeyParser.parseOriginalKey(attrObjectId);
		if (fromAttr.isPresent()) {
			return new KeyExtraction(fromAttr.get(), true, truncate(payloadIssue));
		}

		String attrIssue = (attrObjectId == null || attrObjectId.isBlank())
				? "missing attributes.objectId"
				: "invalid 5-segment original object key in attributes.objectId";
		return new KeyExtraction(null, false, truncate(payloadIssue + "; " + attrIssue));
	}

	private static String buildDlqReason(ReceivedPubSubMessage message, KeyExtraction extraction) {
		String deliveryCount = message.attributes().get(ATTR_DELIVERY_COUNT);
		String base = (deliveryCount != null && !deliveryCount.isBlank())
				? "Quarantine scan event moved to Cloud Pub/Sub DLQ after " + deliveryCount.trim() + " delivery attempts"
				: "Quarantine scan event moved to Cloud Pub/Sub DLQ after exceeding max delivery attempts";
		if (extraction.usedAttributeFallback() && extraction.diagnosticReason() != null) {
			return base + " (rescued via attributes.objectId; payload issue: " + extraction.diagnosticReason() + ")";
		}
		return base;
	}

	private static String truncate(String text) {
		if (text == null || text.length() <= MAX_DIAGNOSTIC_LENGTH) {
			return text;
		}
		return text.substring(0, MAX_DIAGNOSTIC_LENGTH) + "...";
	}

	private record KeyExtraction(
			ParsedOriginalKey parsedKey,
			boolean usedAttributeFallback,
			String diagnosticReason
	) {
	}

}
