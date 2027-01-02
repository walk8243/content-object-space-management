package xyz.walk8243.cosm.ingestion.pubsub;

import java.time.Instant;
import java.util.UUID;

public record ScanResultMessage(
		UUID jobId,
		UUID spaceId,
		UUID objectId,
		String bucket,
		String objectKey,
		String status,
		String contentType,
		Long sizeBytes,
		String signature,
		String errorCode,
		String errorMessage,
		Instant scannedAt
) {
}
