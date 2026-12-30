package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record OutboxEvent(
		UUID id,
		String eventType,
		String topic,
		UUID jobId,
		String payload,
		Map<String, String> attributes,
		OutboxStatus status,
		int attemptCount,
		int maxAttempts,
		Instant nextAttemptAt,
		Instant createdAt,
		Instant updatedAt
) {

	public record Claimed(
			UUID id,
			String eventType,
			String topic,
			UUID jobId,
			String payload,
			String attributesJson,
			int attemptCount,
			int maxAttempts,
			Instant lockedUntil,
			String lastError,
			Instant nextAttemptAt,
			Instant createdAt
	) {
	}

}
