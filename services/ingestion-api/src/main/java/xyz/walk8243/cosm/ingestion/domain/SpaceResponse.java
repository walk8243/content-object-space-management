package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.UUID;

public record SpaceResponse(
		UUID id,
		String slug,
		String name,
		Instant createdAt,
		Instant updatedAt
) {

	public static SpaceResponse from(Space space) {
		return new SpaceResponse(space.id(), space.slug(), space.name(), space.createdAt(), space.updatedAt());
	}

}
