package xyz.walk8243.cosm.ingestion.domain;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record CreateUploadSessionResponse(
		UUID objectId,
		UUID originalJobId,
		UUID thumbnailJobId,
		String status,
		String objectKey,
		UploadInstruction upload
) {

	public record UploadInstruction(
			String method,
			String url,
			Instant expiresAt,
			Map<String, String> requiredHeaders
	) {
	}

}
