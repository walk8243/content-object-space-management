package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.UUID;

public record Space(
		UUID id,
		String slug,
		String name,
		Long maxStorageBytes,
		Instant createdAt,
		Instant updatedAt
) {

	public Space(UUID id, String slug, String name, Instant createdAt, Instant updatedAt) {
		this(id, slug, name, null, createdAt, updatedAt);
	}

}
