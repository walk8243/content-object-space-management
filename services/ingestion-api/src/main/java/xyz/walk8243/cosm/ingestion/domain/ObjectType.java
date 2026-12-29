package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record ObjectType(
		UUID id,
		UUID objectId,
		String typeName,
		UUID jobId,
		ConversionStatus status,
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
}
