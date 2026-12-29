package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.UUID;

public record Space(
		UUID id,
		String slug,
		String name,
		Instant createdAt,
		Instant updatedAt
) {
}
