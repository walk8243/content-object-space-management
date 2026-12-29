package xyz.walk8243.cosm.ingestion.service;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.domain.ConversionStatus;
import xyz.walk8243.cosm.ingestion.domain.CosmObject;
import xyz.walk8243.cosm.ingestion.domain.ObjectStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.exception.ConversionJobPublishException;
import xyz.walk8243.cosm.ingestion.exception.ResourceNotFoundException;
import xyz.walk8243.cosm.ingestion.exception.StorageUploadException;
import xyz.walk8243.cosm.ingestion.pubsub.ConversionJobMessage;
import xyz.walk8243.cosm.ingestion.pubsub.PubSubClient;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.repository.SpaceRepository;
import xyz.walk8243.cosm.ingestion.service.ImageFormatDetector.ImageFormat;
import xyz.walk8243.cosm.ingestion.storage.StorageClient;

@Service
public class ObjectIngestionService {

	private static final Logger log = LoggerFactory.getLogger(ObjectIngestionService.class);
	private static final String TYPE_ORIGINAL = "original";
	private static final String TYPE_THUMBNAIL_PNG = "thumbnail_png";
	private static final String THUMBNAIL_FILENAME = "thumbnail.png";
	private static final String THUMBNAIL_CONTENT_TYPE = "image/png";
	private static final int THUMBNAIL_MAX_LONG_EDGE = 320;
	private static final String THUMBNAIL_FORMAT = "png";

	private final SpaceRepository spaceRepository;
	private final CosmObjectRepository objectRepository;
	private final StorageClient storageClient;
	private final PubSubClient pubSubClient;
	private final TransactionTemplate transactionTemplate;
	private final CosmProperties properties;

	public ObjectIngestionService(
			SpaceRepository spaceRepository,
			CosmObjectRepository objectRepository,
			StorageClient storageClient,
			PubSubClient pubSubClient,
			TransactionTemplate transactionTemplate,
			CosmProperties properties
	) {
		this.spaceRepository = spaceRepository;
		this.objectRepository = objectRepository;
		this.storageClient = storageClient;
		this.pubSubClient = pubSubClient;
		this.transactionTemplate = transactionTemplate;
		this.properties = properties;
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

		transactionTemplate.executeWithoutResult(status ->
				objectRepository.insertObjectWithTypes(cosmObject, cosmObject.types()));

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

		try {
			pubSubClient.publishJson(properties.pubsub().conversionJobsTopic(), jobMessage);
		}
		catch (RuntimeException ex) {
			log.error("Failed to publish conversion job {} for object {}", thumbnailJobId, objectId, ex);
			try {
				objectRepository.markTypeFailed(
						thumbnailJobId,
						"Failed to publish conversion job: " + ex.getMessage());
			}
			catch (RuntimeException dbEx) {
				log.error("Failed to mark job {} as failed after publish error", thumbnailJobId, dbEx);
			}
			throw new ConversionJobPublishException("Failed to enqueue conversion job", ex);
		}

		return cosmObject;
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
