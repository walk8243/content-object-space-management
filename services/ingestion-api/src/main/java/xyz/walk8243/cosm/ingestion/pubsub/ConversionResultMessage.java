package xyz.walk8243.cosm.ingestion.pubsub;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ConversionResultMessage(
		UUID jobId,
		UUID spaceId,
		UUID objectId,
		String targetType,
		String status,
		String outputBucket,
		String outputObjectKey,
		String outputFilename,
		String contentType,
		Long sizeBytes,
		Integer width,
		Integer height,
		String errorMessage,
		Instant completedAt
) {
}
