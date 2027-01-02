package xyz.walk8243.cosm.ingestion.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.domain.ConversionStatus;
import xyz.walk8243.cosm.ingestion.domain.CosmObject;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionRequest;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionResponse;
import xyz.walk8243.cosm.ingestion.domain.ObjectStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.domain.OutboxStatus;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.PayloadTooLargeException;
import xyz.walk8243.cosm.ingestion.exception.ResourceNotFoundException;
import xyz.walk8243.cosm.ingestion.exception.StorageUploadException;
import xyz.walk8243.cosm.ingestion.pubsub.ConversionJobMessage;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.repository.OutboxEventRepository;
import xyz.walk8243.cosm.ingestion.repository.SpaceRepository;
import xyz.walk8243.cosm.ingestion.service.ImageFormatDetector.ImageFormat;
import xyz.walk8243.cosm.ingestion.storage.StorageClient;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner.SignPutRequest;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner.SignedPutUrl;

@Service
@RequiredArgsConstructor
public class ObjectIngestionService {

	private static final Logger log = LoggerFactory.getLogger(ObjectIngestionService.class);
	static final String EVENT_TYPE_CONVERSION_JOB_REQUESTED = "conversion.job.requested";
	static final String TYPE_ORIGINAL = "original";
	static final String TYPE_THUMBNAIL_PNG = "thumbnail_png";
	static final String THUMBNAIL_FILENAME = "thumbnail.png";
	static final String THUMBNAIL_CONTENT_TYPE = "image/png";
	static final int THUMBNAIL_MAX_LONG_EDGE = 320;
	static final String THUMBNAIL_FORMAT = "png";

	private final SpaceRepository spaceRepository;
	private final CosmObjectRepository objectRepository;
	private final OutboxEventRepository outboxEventRepository;
	private final StorageClient storageClient;
	private final StorageSignedUrlSigner signedUrlSigner;
	private final ObjectMapper objectMapper;
	private final TransactionTemplate transactionTemplate;
	private final CosmProperties properties;
	private Clock clock = Clock.systemUTC();

	ObjectIngestionService withClock(Clock clock) {
		this.clock = clock;
		return this;
	}

	/**
	 * Initializes a Quarantine direct-PUT upload session (ADR 0003 §3.2).
	 * No Outbox conversion job is inserted until Virus Scan Worker reports {@code clean}.
	 */
	public CreateUploadSessionResponse createUploadSession(UUID spaceId, CreateUploadSessionRequest request) {
		if (request == null) {
			throw new BadRequestException("Request body must be a JSON object");
		}
		spaceRepository.findById(spaceId)
				.orElseThrow(() -> new ResourceNotFoundException("Space not found: " + spaceId));

		Long rawSizeBytes = request.sizeBytes();
		if (rawSizeBytes == null || rawSizeBytes < 1L) {
			throw new BadRequestException("sizeBytes must be at least 1");
		}
		long maxSizeBytes = properties.upload().maxSizeBytes();
		if (rawSizeBytes > maxSizeBytes) {
			throw new PayloadTooLargeException(
					"Uploaded file exceeds maximum allowed size of " + maxSizeBytes + " bytes");
		}

		ImageFormat format = ImageFormatDetector.fromDeclaredContentType(request.contentType());
		String sanitizedFilename = ImageFormatDetector.validateAndSanitizeSessionFilename(request.filename(), format);

		UUID objectId = UUID.randomUUID();
		UUID originalJobId = UUID.randomUUID();
		UUID thumbnailJobId = UUID.randomUUID();
		Instant now = clock.instant();
		String quarantineBucket = properties.storage().quarantineBucket();
		String verifiedBucket = properties.storage().verifiedBucket();
		String objectKey = buildStorageKey(spaceId, objectId, TYPE_ORIGINAL, originalJobId, sanitizedFilename);
		Duration ttl = Duration.ofSeconds(properties.storage().signedUrlTtlSeconds());

		SignedPutUrl signedPut;
		try {
			signedPut = signedUrlSigner.signQuarantinePut(new SignPutRequest(
					quarantineBucket,
					objectKey,
					format.contentType(),
					rawSizeBytes,
					objectId,
					originalJobId,
					now,
					ttl
			));
		}
		catch (RuntimeException ex) {
			log.error("Failed to sign quarantine PUT URL for objectKey={}", objectKey, ex);
			throw new StorageUploadException("Failed to issue signed upload URL", ex);
		}

		Map<String, Object> objectMetadata = new LinkedHashMap<>();
		objectMetadata.put("originalSizeBytes", rawSizeBytes);
		objectMetadata.put("originalFilename", sanitizedFilename);

		ObjectType originalType = new ObjectType(
				UUID.randomUUID(),
				objectId,
				TYPE_ORIGINAL,
				originalJobId,
				ConversionStatus.PENDING,
				quarantineBucket,
				objectKey,
				sanitizedFilename,
				format.contentType(),
				rawSizeBytes,
				null,
				Map.of(),
				now,
				now
		);

		ObjectType thumbnailType = new ObjectType(
				UUID.randomUUID(),
				objectId,
				TYPE_THUMBNAIL_PNG,
				thumbnailJobId,
				ConversionStatus.PENDING,
				verifiedBucket,
				null,
				THUMBNAIL_FILENAME,
				THUMBNAIL_CONTENT_TYPE,
				null,
				null,
				Map.of("maxLongEdge", THUMBNAIL_MAX_LONG_EDGE, "format", THUMBNAIL_FORMAT),
				now,
				now
		);

		CosmObject cosmObject = new CosmObject(
				objectId,
				spaceId,
				sanitizedFilename,
				format.contentType(),
				ObjectStatus.QUARANTINED,
				objectMetadata,
				now,
				now,
				signedPut.expiresAt(),
				List.of(originalType, thumbnailType)
		);

		transactionTemplate.executeWithoutResult(status ->
				objectRepository.insertObjectWithTypes(cosmObject, cosmObject.types()));

		return new CreateUploadSessionResponse(
				objectId,
				originalJobId,
				thumbnailJobId,
				ObjectStatus.QUARANTINED.value(),
				objectKey,
				new CreateUploadSessionResponse.UploadInstruction(
						signedPut.method(),
						signedPut.url(),
						signedPut.expiresAt(),
						signedPut.requiredHeaders()
				)
		);
	}

	public CosmObject uploadImage(UUID spaceId, String originalFilename, byte[] content) {
		spaceRepository.findById(spaceId)
				.orElseThrow(() -> new ResourceNotFoundException("Space not found: " + spaceId));

		ImageFormat format = ImageFormatDetector.detect(content, properties.upload().maxSizeBytes());
		String sanitizedFilename = ImageFormatDetector.sanitizeFilename(originalFilename, format);

		UUID objectId = UUID.randomUUID();
		UUID originalJobId = UUID.randomUUID();
		UUID thumbnailJobId = UUID.randomUUID();
		Instant now = Instant.now();
		String verifiedBucket = properties.storage().verifiedBucket();

		String sourceObjectKey = buildStorageKey(spaceId, objectId, TYPE_ORIGINAL, originalJobId, sanitizedFilename);
		String targetObjectKey = buildStorageKey(spaceId, objectId, TYPE_THUMBNAIL_PNG, thumbnailJobId, THUMBNAIL_FILENAME);

		try {
			storageClient.uploadObject(verifiedBucket, sourceObjectKey, format.contentType(), content);
		}
		catch (RuntimeException ex) {
			log.error("Failed to upload original object {} to bucket {}", sourceObjectKey, verifiedBucket, ex);
			throw new StorageUploadException("Failed to upload object to Cloud Storage", ex);
		}

		Map<String, Object> objectMetadata = new LinkedHashMap<>();
		objectMetadata.put("originalSizeBytes", (long) content.length);
		objectMetadata.put("originalFilename", sanitizedFilename);

		ObjectType originalType = new ObjectType(
				UUID.randomUUID(),
				objectId,
				TYPE_ORIGINAL,
				originalJobId,
				ConversionStatus.READY,
				verifiedBucket,
				sourceObjectKey,
				sanitizedFilename,
				format.contentType(),
				(long) content.length,
				null,
				Map.of(),
				now,
				now
		);

		ObjectType thumbnailType = new ObjectType(
				UUID.randomUUID(),
				objectId,
				TYPE_THUMBNAIL_PNG,
				thumbnailJobId,
				ConversionStatus.PENDING,
				verifiedBucket,
				null,
				THUMBNAIL_FILENAME,
				THUMBNAIL_CONTENT_TYPE,
				null,
				null,
				Map.of("maxLongEdge", THUMBNAIL_MAX_LONG_EDGE, "format", THUMBNAIL_FORMAT),
				now,
				now
		);

		CosmObject cosmObject = new CosmObject(
				objectId,
				spaceId,
				sanitizedFilename,
				format.contentType(),
				ObjectStatus.ACTIVE,
				objectMetadata,
				now,
				now,
				List.of(originalType, thumbnailType)
		);

		ConversionJobMessage jobMessage = new ConversionJobMessage(
				thumbnailJobId,
				spaceId,
				objectId,
				TYPE_THUMBNAIL_PNG,
				verifiedBucket,
				sourceObjectKey,
				format.contentType(),
				verifiedBucket,
				targetObjectKey,
				new ConversionJobMessage.ConversionParams(THUMBNAIL_MAX_LONG_EDGE, THUMBNAIL_FORMAT),
				now
		);

		UUID outboxEventId = UUID.randomUUID();
		String rawJobPayload = objectMapper.writeValueAsString(jobMessage);
		Map<String, String> outboxAttributes = new LinkedHashMap<>();
		outboxAttributes.put("outboxEventId", outboxEventId.toString());
		outboxAttributes.put("eventType", EVENT_TYPE_CONVERSION_JOB_REQUESTED);
		outboxAttributes.put("jobId", thumbnailJobId.toString());
		outboxAttributes.put("spaceId", spaceId.toString());
		outboxAttributes.put("objectId", objectId.toString());
		outboxAttributes.put("targetType", TYPE_THUMBNAIL_PNG);

		OutboxEvent outboxEvent = new OutboxEvent(
				outboxEventId,
				EVENT_TYPE_CONVERSION_JOB_REQUESTED,
				properties.pubsub().conversionJobsTopic(),
				thumbnailJobId,
				rawJobPayload,
				outboxAttributes,
				OutboxStatus.PENDING,
				0,
				properties.pubsub().outboxPoller().maxAttempts(),
				now,
				now,
				now
		);

		try {
			transactionTemplate.executeWithoutResult(status -> {
				objectRepository.insertObjectWithTypes(cosmObject, cosmObject.types());
				outboxEventRepository.insert(outboxEvent);
			});
		}
		catch (RuntimeException dbEx) {
			compensateDeleteUploadedObject(verifiedBucket, sourceObjectKey);
			throw dbEx;
		}

		return cosmObject;
	}

	private void compensateDeleteUploadedObject(String bucket, String objectKey) {
		try {
			storageClient.deleteObject(bucket, objectKey);
			log.info("Compensated uploaded object {} from bucket {} after DB transaction failure", objectKey, bucket);
		}
		catch (RuntimeException cleanupEx) {
			log.warn("Failed to compensate delete uploaded object {} from bucket {} after DB transaction failure",
					objectKey, bucket, cleanupEx);
		}
	}

	public List<CosmObject> listObjects(UUID spaceId) {
		spaceRepository.findById(spaceId)
				.orElseThrow(() -> new ResourceNotFoundException("Space not found: " + spaceId));
		return objectRepository.findBySpaceId(spaceId);
	}

	public CosmObject getObject(UUID spaceId, UUID objectId) {
		spaceRepository.findById(spaceId)
				.orElseThrow(() -> new ResourceNotFoundException("Space not found: " + spaceId));
		return objectRepository.findBySpaceIdAndObjectId(spaceId, objectId)
				.orElseThrow(() -> new ResourceNotFoundException("Object not found: " + objectId));
	}

	public long maxUploadSizeBytes() {
		return properties.upload().maxSizeBytes();
	}

	static String buildStorageKey(
			UUID spaceId,
			UUID objectId,
			String typeName,
			UUID jobId,
			String filename
	) {
		return spaceId + "/" + objectId + "/" + typeName + "/" + jobId + "/" + filename;
	}

}
