package xyz.walk8243.cosm.ingestion.storage;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public interface StorageSignedUrlSigner {

	SignedPutUrl signQuarantinePut(SignPutRequest request);

	record SignPutRequest(
			String bucket,
			String objectKey,
			String contentType,
			long sizeBytes,
			UUID objectId,
			UUID originalJobId,
			Instant issuedAt,
			Duration ttl
	) {
	}

	record SignedPutUrl(
			String method,
			String url,
			Instant expiresAt,
			Map<String, String> requiredHeaders
	) {
	}

}
