package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record CosmObject(
		UUID id,
		UUID spaceId,
		String name,
		String originalContentType,
		ObjectStatus status,
		Map<String, Object> metadata,
		Instant createdAt,
		Instant updatedAt,
		List<ObjectType> types
) {
}
