package xyz.walk8243.cosm.ingestion.pubsub;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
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
import xyz.walk8243.cosm.ingestion.service.ConversionJobDlqService;

@Component
@RequiredArgsConstructor
public class ConversionJobDlqPoller {

	static final long MAX_BACKOFF_MS = 30_000L;
	static final String ATTR_JOB_ID = "jobId";
	static final String ATTR_DELIVERY_COUNT = "CloudPubSubDeadLetterSourceDeliveryCount";
	private static final int MAX_DIAGNOSTIC_LENGTH = 300;
	private static final int CANONICAL_UUID_LENGTH = 36;

	private static final Logger log = LoggerFactory.getLogger(ConversionJobDlqPoller.class);

	private final PubSubClient pubSubClient;
	private final ObjectMapper objectMapper;
	private final ConversionJobDlqService dlqService;
	private final CosmProperties properties;
	private LongSupplier clock = System::currentTimeMillis;
	private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
	private final AtomicLong nextAllowedPollEpochMs = new AtomicLong(0L);

	ConversionJobDlqPoller withClock(LongSupplier clock) {
		this.clock = clock;
		return this;
	}

	@Scheduled(fixedDelayString = "${cosm.pubsub.jobs-dlq-poller.fixed-delay-ms:2000}")
	public void scheduledPoll() {
		if (!properties.pubsub().jobsDlqPoller().enabled()) {
			return;
		}
		if (clock.getAsLong() < nextAllowedPollEpochMs.get()) {
			return;
		}
		pollOnce();
	}

	public int pollOnce() {
		String subscription = properties.pubsub().conversionJobsDlqSubscription();
		int maxMessages = properties.pubsub().jobsDlqPoller().maxMessages();

		List<ReceivedPubSubMessage> messages;
		try {
			messages = pubSubClient.pull(subscription, maxMessages);
			nextAllowedPollEpochMs.set(0L);
			int previousFailures = consecutiveFailures.getAndSet(0);
			if (previousFailures > 0) {
				log.info("Recovered Cloud Pub/Sub connection for DLQ subscription={} after {} failed attempt(s)",
						subscription, previousFailures);
			}
		}
		catch (RuntimeException ex) {
			int failures = consecutiveFailures.incrementAndGet();
			long baseDelayMs = Math.max(250L, properties.pubsub().jobsDlqPoller().fixedDelayMs());
			long backoffMs = Math.min(MAX_BACKOFF_MS, baseDelayMs * (1L << Math.min(failures, 5)));
			nextAllowedPollEpochMs.set(clock.getAsLong() + backoffMs);
			if (failures == 1) {
				log.warn("Failed to pull DLQ messages from subscription={}; backing off for {}ms",
						subscription, backoffMs, ex);
			}
			else {
				log.debug("Still unable to pull from DLQ subscription={} (attempt={}, backoff={}ms): {}",
						subscription, failures, backoffMs, ex.getMessage());
			}
			return 0;
		}

		if (messages.isEmpty()) {
			return 0;
		}

		List<String> ackIds = new ArrayList<>();
		for (ReceivedPubSubMessage message : messages) {
			JobIdExtraction extraction = extractJobId(message);
			if (extraction.jobId() == null) {
				// Acknowledge unrecoverable poison messages after structured error logging to avoid DLQ loops.
				log.error(
						"Discarding unrecoverable DLQ poison message without valid jobId: subscription={}, messageId={}, attributes={}, reason={}",
						subscription, message.messageId(), message.attributes(), extraction.diagnosticReason());
				ackIds.add(message.ackId());
				continue;
			}

			String dlqReason = buildDlqReason(message, extraction);
			try {
				dlqService.markDlqJobFailed(extraction.jobId(), dlqReason, message.messageId());
				ackIds.add(message.ackId());
			}
			catch (RuntimeException ex) {
				// Leave unacknowledged so Pub/Sub redelivers once Cloud SQL (PostgreSQL) recovers.
				log.error("Failed to mark DLQ conversion jobId={} as failed for messageId={}; leaving unacknowledged for retry",
						extraction.jobId(), message.messageId(), ex);
			}
		}

		if (!ackIds.isEmpty()) {
			try {
				pubSubClient.acknowledge(subscription, ackIds);
			}
			catch (RuntimeException ex) {
				log.warn("Failed to acknowledge {} DLQ messages on subscription={}",
						ackIds.size(), subscription, ex);
			}
		}
		return ackIds.size();
	}

	private JobIdExtraction extractJobId(ReceivedPubSubMessage message) {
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
					JsonNode jobIdNode = root.path(ATTR_JOB_ID);
					if (jobIdNode.isMissingNode() || jobIdNode.isNull()) {
						payloadIssue = "missing jobId in payload JSON";
					}
					else if (!jobIdNode.isString()) {
						payloadIssue = "payload jobId is not a string";
					}
					else {
						UUID parsed = tryParseUuid(jobIdNode.asString(""));
						if (parsed != null) {
							return new JobIdExtraction(parsed, false, null);
						}
						payloadIssue = "invalid UUID format for payload jobId";
					}
				}
			}
			catch (JacksonException ex) {
				payloadIssue = "malformed JSON payload: " + ex.getMessage();
			}
		}

		String attrJobId = message.attributes().get(ATTR_JOB_ID);
		UUID fromAttr = tryParseUuid(attrJobId);
		if (fromAttr != null) {
			return new JobIdExtraction(fromAttr, true, truncate(payloadIssue));
		}

		String attrIssue = (attrJobId == null || attrJobId.isBlank())
				? "missing attributes.jobId"
				: "invalid UUID format for attributes.jobId";
		return new JobIdExtraction(null, false, truncate(payloadIssue + "; " + attrIssue));
	}

	private static String buildDlqReason(ReceivedPubSubMessage message, JobIdExtraction extraction) {
		String deliveryCount = message.attributes().get(ATTR_DELIVERY_COUNT);
		String base = (deliveryCount != null && !deliveryCount.isBlank())
				? "Conversion job moved to Cloud Pub/Sub DLQ after " + deliveryCount.trim() + " delivery attempts"
				: "Conversion job moved to Cloud Pub/Sub DLQ after exceeding max delivery attempts";
		if (extraction.usedAttributeFallback() && extraction.diagnosticReason() != null) {
			return base + " (rescued via attributes.jobId; payload issue: " + extraction.diagnosticReason() + ")";
		}
		return base;
	}

	private static UUID tryParseUuid(String raw) {
		if (raw == null) {
			return null;
		}
		String trimmed = raw.trim();
		if (trimmed.length() != CANONICAL_UUID_LENGTH
				|| trimmed.charAt(8) != '-'
				|| trimmed.charAt(13) != '-'
				|| trimmed.charAt(18) != '-'
				|| trimmed.charAt(23) != '-') {
			return null;
		}
		try {
			return UUID.fromString(trimmed);
		}
		catch (IllegalArgumentException ex) {
			return null;
		}
	}

	private static String truncate(String text) {
		if (text == null) {
			return null;
		}
		if (text.length() <= MAX_DIAGNOSTIC_LENGTH) {
			return text;
		}
		return text.substring(0, MAX_DIAGNOSTIC_LENGTH) + "...";
	}

	private record JobIdExtraction(
			UUID jobId,
			boolean usedAttributeFallback,
			String diagnosticReason
	) {
	}

}
