package xyz.walk8243.cosm.ingestion.config;

import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;
import xyz.walk8243.cosm.ingestion.storage.EmulatorStorageSignedUrlSigner;
import xyz.walk8243.cosm.ingestion.storage.GcpIamStorageSignedUrlSigner;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner;

@Configuration
public class SignedUrlSignerConfig {

	@Bean
	public StorageSignedUrlSigner storageSignedUrlSigner(CosmProperties properties, ObjectMapper objectMapper) {
		CosmProperties.StorageProperties storage = properties.storage();
		if (CosmProperties.SIGNED_URL_MODE_GCP_IAM_V4.equals(storage.signedUrlMode())) {
			return new GcpIamStorageSignedUrlSigner(
					storage.quarantineBucket(),
					GcpIamStorageSignedUrlSigner.DEFAULT_GCS_PRODUCTION_BASE_URL,
					storage.serviceAccountEmail(),
					storage.iamCredentialsBaseUrl(),
					storage.metadataServerBaseUrl(),
					objectMapper,
					Clock.systemUTC()
			);
		}
		return new EmulatorStorageSignedUrlSigner(
				storage.quarantineBucket(),
				storage.publicBaseUrl(),
				storage.serviceAccountEmail()
		);
	}

}
