package xyz.walk8243.cosm.ingestion.pubsub;

import java.time.Instant;
import java.util.UUID;

public record ConversionJobMessage(
		UUID jobId,
		UUID spaceId,
		UUID objectId,
		String targetType,
		String sourceBucket,
		String sourceObjectKey,
		String sourceContentType,
		String targetBucket,
		String targetObjectKey,
		ConversionParams params,
		Instant requestedAt
) {

	public record ConversionParams(
			int maxLongEdge,
			String format
	) {
	}

}
