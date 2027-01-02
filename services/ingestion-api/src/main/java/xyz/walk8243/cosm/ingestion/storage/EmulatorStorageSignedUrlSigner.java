package xyz.walk8243.cosm.ingestion.storage;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import xyz.walk8243.cosm.ingestion.storage.GcsV4SigningCalculator.PreparedV4PutSigning;

/**
 * Local emulator signer targeting {@code fake-gcs-server} XML API path-style URLs
 * via {@code public-base-url}. Emits the exact same V4 query parameter structure and
 * {@code requiredHeaders} contract as production while skipping IAM network calls.
 */
public final class EmulatorStorageSignedUrlSigner implements StorageSignedUrlSigner {

	static final String DEFAULT_EMULATOR_EMAIL = "emulator@cosm-local.iam.gserviceaccount.com";
	private static final byte[] EMULATOR_HMAC_KEY =
			"cosm-local-emulator-v4-signing-key".getBytes(StandardCharsets.UTF_8);

	private final String quarantineBucket;
	private final String publicBaseUrl;
	private final String serviceAccountEmail;

	public EmulatorStorageSignedUrlSigner(
			String quarantineBucket,
			String publicBaseUrl,
			String serviceAccountEmail
	) {
		this.quarantineBucket = quarantineBucket;
		this.publicBaseUrl = publicBaseUrl;
		this.serviceAccountEmail = (serviceAccountEmail == null || serviceAccountEmail.isBlank())
				? DEFAULT_EMULATOR_EMAIL
				: serviceAccountEmail.trim();
	}

	@Override
	public SignedPutUrl signQuarantinePut(SignPutRequest request) {
		PreparedV4PutSigning prepared = GcsV4SigningCalculator.prepare(
				request, quarantineBucket, publicBaseUrl, serviceAccountEmail);
		String signature = hmacSha256Hex(prepared.stringToSign());
		return prepared.toSignedPutUrl(signature);
	}

	private static String hmacSha256Hex(String stringToSign) {
		try {
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(EMULATOR_HMAC_KEY, "HmacSHA256"));
			return GcsV4SigningCalculator.toLowerHex(mac.doFinal(stringToSign.getBytes(StandardCharsets.UTF_8)));
		}
		catch (GeneralSecurityException ex) {
			throw new IllegalStateException("Failed to compute emulator HMAC signature", ex);
		}
	}

}
