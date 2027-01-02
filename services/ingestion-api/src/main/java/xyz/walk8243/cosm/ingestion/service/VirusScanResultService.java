package xyz.walk8243.cosm.ingestion.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.domain.ObjectStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.domain.OutboxStatus;
import xyz.walk8243.cosm.ingestion.pubsub.ConversionJobMessage;
import xyz.walk8243.cosm.ingestion.pubsub.ScanResultMessage;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.repository.OutboxEventRepository;
import xyz.walk8243.cosm.ingestion.storage.ImmutableStorageKeyParser;

@Service
@RequiredArgsConstructor
public class VirusScanResultService {

	private static final Logger log = LoggerFactory.getLogger(VirusScanResultService.class);
	static final String EXPIRED_SESSION_ERROR_MESSAGE = "Upload session expired before scan completion";

	private final CosmObjectRepository objectRepository;
	private final OutboxEventRepository outboxEventRepository;
	private final ObjectMapper objectMapper;
	private final CosmProperties properties;
	private Clock clock = Clock.systemUTC();

	VirusScanResultService withClock(Clock clock) {
		this.clock = clock;
		return this;
	}

	@Transactional
	public void applyScanResult(ScanResultMessage result) {
		if (result == null
				|| result.jobId() == null
				|| result.spaceId() == null
				|| result.objectId() == null
				|| result.status() == null
				|| result.status().isBlank()) {
			log.warn("Ignoring malformed scan result event: {}", result);
			return;
		}

		String normalizedStatus = result.status().trim().toLowerCase(Locale.ROOT);
		switch (normalizedStatus) {
			case "clean" -> handleClean(result);
			case "infected", "failed" -> handleRejected(
					result.spaceId(),
					result.objectId(),
					buildRejectionReason(normalizedStatus, result)
			);
			default -> log.warn("Ignoring scan result with unsupported status='{}' for objectId={} jobId={}",
					result.status(), result.objectId(), result.jobId());
		}
	}

	@Transactional
	public void handleClean(ScanResultMessage result) {
		String verifiedBucket = properties.storage().verifiedBucket();
		if (result.bucket() == null || !verifiedBucket.equals(result.bucket().trim())) {
			String reason = "Rejected clean scan result due to unexpected bucket '"
					+ result.bucket() + "' (expected '" + verifiedBucket + "')";
			log.warn("objectId={} jobId={}: {}", result.objectId(), result.jobId(), reason);
			handleRejected(result.spaceId(), result.objectId(), reason);
			return;
		}

		String objectKey = result.objectKey() == null ? "" : result.objectKey().trim();
		if (!ImmutableStorageKeyParser.matchesExpected(objectKey, result.spaceId(), result.objectId(), result.jobId())) {
			String reason = "Rejected clean scan result due to invalid immutable objectKey '" + objectKey + "'";
			log.warn("objectId={} jobId={}: {}", result.objectId(), result.jobId(), reason);
			handleRejected(result.spaceId(), result.objectId(), reason);
			return;
		}

		// Step 1: monotonic transition objects.status: quarantined -> active.
		int objectUpdated = objectRepository.markObjectActiveFromQuarantined(result.spaceId(), result.objectId());
		if (objectUpdated == 0) {
			Optional<ObjectStatus> currentStatus = objectRepository.findObjectStatus(result.spaceId(), result.objectId());
			if (currentStatus.isPresent() && currentStatus.get() == ObjectStatus.REJECTED) {
				// Orphan object may remain in Verified bucket for cleanup (#62 / #71).
				log.warn(
						"Late clean scan result arrived for already-rejected object (orphan cleanup candidate): "
								+ "spaceId={}, objectId={}, jobId={}, bucket={}, objectKey={}",
						result.spaceId(), result.objectId(), result.jobId(), verifiedBucket, objectKey);
			}
			else {
				log.info("Ignoring duplicate or non-quarantined clean scan result: spaceId={}, objectId={}, jobId={}, currentStatus={}",
						result.spaceId(), result.objectId(), result.jobId(), currentStatus.orElse(null));
			}
			return;
		}

		// Step 2: only after Step 1 updated 1 row, promote original: pending -> ready on Verified bucket.
		int originalUpdated = objectRepository.markOriginalTypeReadyFromPending(
				result.objectId(),
				result.jobId(),
				verifiedBucket,
				objectKey,
				blankToNull(result.contentType()),
				result.sizeBytes()
		);
		if (originalUpdated == 0) {
			String reason = "Scan result jobId=" + result.jobId()
					+ " did not match pending original object_type; rejecting object";
			log.error("Inconsistent clean scan result for spaceId={}, objectId={}, jobId={}; reverting to rejected",
					result.spaceId(), result.objectId(), result.jobId());
			objectRepository.markObjectRejectedOnInconsistentClean(result.spaceId(), result.objectId());
			objectRepository.markUnfinalizedTypesFailedByObjectId(result.objectId(), reason);
			return;
		}

		// Step 3: only when BOTH Step 1 and Step 2 updated 1 row, enqueue conversion jobs into outbox_events.
		List<ObjectType> pendingDerived = objectRepository.findPendingDerivedTypesByObjectId(result.objectId());
		Instant now = clock.instant();
		String resolvedContentType = resolveSourceContentType(result);
		int enqueuedCount = 0;

		for (ObjectType derived : pendingDerived) {
			String targetFilename = (derived.filename() == null || derived.filename().isBlank())
					? ObjectIngestionService.THUMBNAIL_FILENAME
					: derived.filename();
			String targetObjectKey = ObjectIngestionService.buildStorageKey(
					result.spaceId(), result.objectId(), derived.typeName(), derived.jobId(), targetFilename);

			int maxLongEdge = extractPositiveIntMetadata(derived.metadata(), "maxLongEdge",
					ObjectIngestionService.THUMBNAIL_MAX_LONG_EDGE);
			String format = extractNonBlankStringMetadata(derived.metadata(), "format",
					ObjectIngestionService.THUMBNAIL_FORMAT);

			ConversionJobMessage jobMessage = new ConversionJobMessage(
					derived.jobId(),
					result.spaceId(),
					result.objectId(),
					derived.typeName(),
					verifiedBucket,
					objectKey,
					resolvedContentType,
					verifiedBucket,
					targetObjectKey,
					new ConversionJobMessage.ConversionParams(maxLongEdge, format),
					now
			);

			UUID outboxEventId = UUID.randomUUID();
			String rawPayload = objectMapper.writeValueAsString(jobMessage);
			Map<String, String> attributes = new LinkedHashMap<>();
			attributes.put("outboxEventId", outboxEventId.toString());
			attributes.put("eventType", ObjectIngestionService.EVENT_TYPE_CONVERSION_JOB_REQUESTED);
			attributes.put("jobId", derived.jobId().toString());
			attributes.put("spaceId", result.spaceId().toString());
			attributes.put("objectId", result.objectId().toString());
			attributes.put("targetType", derived.typeName());

			OutboxEvent outboxEvent = new OutboxEvent(
					outboxEventId,
					ObjectIngestionService.EVENT_TYPE_CONVERSION_JOB_REQUESTED,
					properties.pubsub().conversionJobsTopic(),
					derived.jobId(),
					rawPayload,
					attributes,
					OutboxStatus.PENDING,
					0,
					properties.pubsub().outboxPoller().maxAttempts(),
					now,
					now,
					now
			);
			outboxEventRepository.insert(outboxEvent);
			enqueuedCount++;
		}

		log.info("Applied clean scan result: spaceId={}, objectId={}, originalJobId={}, enqueuedJobs={}",
				result.spaceId(), result.objectId(), result.jobId(), enqueuedCount);
	}

	@Transactional
	public int handleRejected(UUID spaceId, UUID objectId, String reason) {
		if (spaceId == null || objectId == null) {
			return 0;
		}
		String normalizedReason = (reason == null || reason.isBlank())
				? "Object rejected during virus scan"
				: reason.trim();

		int objectUpdated = objectRepository.markObjectRejectedFromQuarantined(spaceId, objectId);
		if (objectUpdated == 0) {
			log.info("Ignored rejection for already-terminal or unknown object: spaceId={}, objectId={} (reason={})",
					spaceId, objectId, normalizedReason);
			return 0;
		}

		int failedTypes = objectRepository.markUnfinalizedTypesFailedByObjectId(objectId, normalizedReason);
		log.warn("Rejected quarantined object: spaceId={}, objectId={}, failedTypes={}, reason={}",
				spaceId, objectId, failedTypes, normalizedReason);
		return objectUpdated;
	}

	@Transactional
	public int expireQuarantinedSessions(Instant now, Duration gracePeriod, int batchSize) {
		Instant cutoff = now.minus(gracePeriod);
		List<UUID> rejectedIds = objectRepository.claimAndRejectExpiredQuarantinedObjects(cutoff, now, batchSize);
		if (rejectedIds.isEmpty()) {
			return 0;
		}
		int failedTypes = objectRepository.markUnfinalizedTypesFailedByObjectIds(
				rejectedIds, EXPIRED_SESSION_ERROR_MESSAGE, now);
		log.info("Expired {} quarantined upload session(s) past cutoff={} (failedTypes={})",
				rejectedIds.size(), cutoff, failedTypes);
		return rejectedIds.size();
	}

	private static String buildRejectionReason(String normalizedStatus, ScanResultMessage result) {
		if (result.errorMessage() != null && !result.errorMessage().isBlank()) {
			return result.errorMessage().trim();
		}
		if ("infected".equals(normalizedStatus)) {
			if (result.signature() != null && !result.signature().isBlank()) {
				return "Malware detected: " + result.signature().trim();
			}
			return "Malware detected during virus scan";
		}
		if (result.errorCode() != null && !result.errorCode().isBlank()) {
			return "Virus scan failed: " + result.errorCode().trim();
		}
		return "Virus scan failed";
	}

	private String resolveSourceContentType(ScanResultMessage result) {
		String fromResult = blankToNull(result.contentType());
		if (fromResult != null) {
			return fromResult;
		}
		return objectRepository.findTypeByJobId(result.jobId())
				.map(ObjectType::contentType)
				.map(VirusScanResultService::blankToNull)
				.orElse(null);
	}

	private static int extractPositiveIntMetadata(Map<String, Object> metadata, String key, int fallback) {
		if (metadata == null) {
			return fallback;
		}
		Object value = metadata.get(key);
		if (value instanceof Number number && number.intValue() > 0) {
			return number.intValue();
		}
		return fallback;
	}

	private static String extractNonBlankStringMetadata(Map<String, Object> metadata, String key, String fallback) {
		if (metadata == null) {
			return fallback;
		}
		Object value = metadata.get(key);
		if (value instanceof String str && !str.isBlank()) {
			return str.trim();
		}
		return fallback;
	}

	private static String blankToNull(String value) {
		return (value == null || value.isBlank()) ? null : value.trim();
	}

}
