package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record ObjectTypeResponse(
		UUID id,
		String typeName,
		UUID jobId,
		String status,
		String storageBucket,
		String storageObjectKey,
		String filename,
		String contentType,
		Long sizeBytes,
		String errorMessage,
		Map<String, Object> metadata,
		Instant createdAt,
		Instant updatedAt
) {

	public static ObjectTypeResponse from(ObjectType type) {
		return new ObjectTypeResponse(
				type.id(),
				type.typeName(),
				type.jobId(),
				type.status().value(),
				type.storageBucket(),
				type.storageObjectKey(),
				type.filename(),
				type.contentType(),
				type.sizeBytes(),
				type.errorMessage(),
				type.metadata(),
				type.createdAt(),
				type.updatedAt()
		);
	}

}
