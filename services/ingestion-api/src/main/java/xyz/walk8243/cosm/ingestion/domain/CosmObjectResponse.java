package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record CosmObjectResponse(
		UUID id,
		UUID spaceId,
		String name,
		String originalContentType,
		String status,
		Map<String, Object> metadata,
		Instant createdAt,
		Instant updatedAt,
		List<ObjectTypeResponse> types
) {

	public static CosmObjectResponse from(CosmObject object) {
		return new CosmObjectResponse(
				object.id(),
				object.spaceId(),
				object.name(),
				object.originalContentType(),
				object.status().value(),
				object.metadata(),
				object.createdAt(),
				object.updatedAt(),
				object.types().stream().map(ObjectTypeResponse::from).toList()
		);
	}

}
