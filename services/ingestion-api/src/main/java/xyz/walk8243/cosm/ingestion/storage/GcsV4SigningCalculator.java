package xyz.walk8243.cosm.ingestion.storage;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner.SignPutRequest;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner.SignedPutUrl;

/**
 * Pure Cloud Storage V4 ({@code GOOG4-RSA-SHA256}) canonical request and string-to-sign builder
 * enforcing Quarantine-bucket-only signing and lowercase lexicographically sorted signed headers.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class GcsV4SigningCalculator {

	public static final String ALGORITHM = "GOOG4-RSA-SHA256";
	public static final String HEADER_CONTENT_TYPE = "Content-Type";
	public static final String HEADER_CONTENT_LENGTH_RANGE = "X-Goog-Content-Length-Range";
	public static final String HEADER_META_OBJECT_ID = "X-Goog-Meta-Cosm-Object-Id";
	public static final String HEADER_META_JOB_ID = "X-Goog-Meta-Cosm-Job-Id";
	private static final String UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD";
	private static final String SCOPE_SUFFIX = "auto/storage/goog4_request";
	private static final DateTimeFormatter DATE_STAMP_FORMAT =
			DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
	private static final DateTimeFormatter AMZ_DATE_FORMAT =
			DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
	private static final HexFormat LOWER_HEX = HexFormat.of();

	public record PreparedV4PutSigning(
			String schemeAndHost,
			String canonicalUri,
			String canonicalQueryString,
			String canonicalRequest,
			String stringToSign,
			Instant expiresAt,
			Map<String, String> requiredHeaders
	) {

		public String buildSignedUrl(String lowercaseHexSignature) {
			if (lowercaseHexSignature == null || lowercaseHexSignature.isBlank()) {
				throw new IllegalArgumentException("Signature must not be blank");
			}
			return schemeAndHost + canonicalUri + "?" + canonicalQueryString
					+ "&X-Goog-Signature=" + lowercaseHexSignature;
		}

		public SignedPutUrl toSignedPutUrl(String lowercaseHexSignature) {
			return new SignedPutUrl("PUT", buildSignedUrl(lowercaseHexSignature), expiresAt, requiredHeaders);
		}

	}

	public static PreparedV4PutSigning prepare(
			SignPutRequest request,
			String expectedQuarantineBucket,
			String baseUrl,
			String serviceAccountEmail
	) {
		if (request == null) {
			throw new IllegalArgumentException("SignPutRequest must not be null");
		}
		if (expectedQuarantineBucket == null || expectedQuarantineBucket.isBlank()) {
			throw new IllegalArgumentException("expectedQuarantineBucket must not be blank");
		}
		if (!expectedQuarantineBucket.equals(request.bucket())) {
			throw new IllegalArgumentException(
					"Signed PUT URLs may only be issued for quarantine bucket '" + expectedQuarantineBucket
							+ "', rejected bucket '" + request.bucket() + "'");
		}
		if (request.sizeBytes() < 1L) {
			throw new IllegalArgumentException("sizeBytes must be positive, got " + request.sizeBytes());
		}
		if (request.objectId() == null || request.originalJobId() == null) {
			throw new IllegalArgumentException("objectId and originalJobId must not be null");
		}
		if (request.issuedAt() == null || request.ttl() == null) {
			throw new IllegalArgumentException("issuedAt and ttl must not be null");
		}
		long expiresSeconds = request.ttl().getSeconds();
		if (expiresSeconds < 1L || expiresSeconds > CosmProperties.MAX_V4_SIGNED_URL_TTL_SECONDS) {
			throw new IllegalArgumentException(
					"Signed URL TTL must be between 1 and "
							+ CosmProperties.MAX_V4_SIGNED_URL_TTL_SECONDS + " seconds, got " + expiresSeconds);
		}
		if (request.contentType() == null || request.contentType().isBlank()) {
			throw new IllegalArgumentException("contentType must not be blank");
		}
		if (serviceAccountEmail == null || serviceAccountEmail.isBlank()) {
			throw new IllegalArgumentException("serviceAccountEmail must not be blank");
		}

		URI normalizedBase = URI.create(CosmProperties.normalizeBaseUrl(baseUrl));
		String scheme = normalizedBase.getScheme();
		String hostHeader = formatHostHeader(normalizedBase);
		String schemeAndHost = scheme + "://" + hostHeader;

		String canonicalUri = buildPathStyleCanonicalUri(request.bucket(), request.objectKey());
		String contentType = request.contentType().trim();
		String contentLengthRange = request.sizeBytes() + "," + request.sizeBytes();
		String objectIdStr = request.objectId().toString();
		String jobIdStr = request.originalJobId().toString();

		Map<String, String> requiredHeaders = new LinkedHashMap<>();
		requiredHeaders.put(HEADER_CONTENT_TYPE, contentType);
		requiredHeaders.put(HEADER_CONTENT_LENGTH_RANGE, contentLengthRange);
		requiredHeaders.put(HEADER_META_OBJECT_ID, objectIdStr);
		requiredHeaders.put(HEADER_META_JOB_ID, jobIdStr);

		// V4 spec: lowercase header names sorted lexicographically.
		TreeMap<String, String> canonicalHeaderMap = new TreeMap<>();
		canonicalHeaderMap.put("content-type", contentType);
		canonicalHeaderMap.put("host", hostHeader);
		canonicalHeaderMap.put("x-goog-content-length-range", contentLengthRange);
		canonicalHeaderMap.put("x-goog-meta-cosm-job-id", jobIdStr);
		canonicalHeaderMap.put("x-goog-meta-cosm-object-id", objectIdStr);

		StringBuilder canonicalHeaders = new StringBuilder();
		for (Map.Entry<String, String> entry : canonicalHeaderMap.entrySet()) {
			canonicalHeaders.append(entry.getKey()).append(':').append(entry.getValue()).append('\n');
		}
		String signedHeaders = String.join(";", canonicalHeaderMap.keySet());

		String dateStamp = DATE_STAMP_FORMAT.format(request.issuedAt());
		String googDate = AMZ_DATE_FORMAT.format(request.issuedAt());
		String credentialScope = dateStamp + "/" + SCOPE_SUFFIX;
		String credential = serviceAccountEmail.trim() + "/" + credentialScope;

		TreeMap<String, String> queryParams = new TreeMap<>();
		queryParams.put("X-Goog-Algorithm", ALGORITHM);
		queryParams.put("X-Goog-Credential", credential);
		queryParams.put("X-Goog-Date", googDate);
		queryParams.put("X-Goog-Expires", Long.toString(expiresSeconds));
		queryParams.put("X-Goog-SignedHeaders", signedHeaders);

		StringBuilder canonicalQuery = new StringBuilder();
		for (Map.Entry<String, String> entry : queryParams.entrySet()) {
			if (canonicalQuery.length() > 0) {
				canonicalQuery.append('&');
			}
			canonicalQuery.append(rfc3986Encode(entry.getKey()))
					.append('=')
					.append(rfc3986Encode(entry.getValue()));
		}
		String canonicalQueryString = canonicalQuery.toString();

		String canonicalRequest = "PUT\n"
				+ canonicalUri + "\n"
				+ canonicalQueryString + "\n"
				+ canonicalHeaders + "\n"
				+ signedHeaders + "\n"
				+ UNSIGNED_PAYLOAD;

		String canonicalRequestHash = sha256Hex(canonicalRequest);
		String stringToSign = ALGORITHM + "\n"
				+ googDate + "\n"
				+ credentialScope + "\n"
				+ canonicalRequestHash;

		Instant expiresAt = request.issuedAt().plusSeconds(expiresSeconds);
		return new PreparedV4PutSigning(
				schemeAndHost,
				canonicalUri,
				canonicalQueryString,
				canonicalRequest,
				stringToSign,
				expiresAt,
				Collections.unmodifiableMap(requiredHeaders)
		);
	}

	static String buildPathStyleCanonicalUri(String bucket, String objectKey) {
		StringBuilder uri = new StringBuilder();
		uri.append('/').append(rfc3986Encode(bucket));
		for (String segment : objectKey.split("/", -1)) {
			uri.append('/').append(rfc3986Encode(segment));
		}
		return uri.toString();
	}

	static String formatHostHeader(URI uri) {
		String host = uri.getHost();
		if (host == null || host.isBlank()) {
			throw new IllegalArgumentException("Base URL must include a host: " + uri);
		}
		int port = uri.getPort();
		boolean defaultPort = port == -1
				|| ("http".equalsIgnoreCase(uri.getScheme()) && port == 80)
				|| ("https".equalsIgnoreCase(uri.getScheme()) && port == 443);
		return defaultPort ? host : host + ":" + port;
	}

	static String rfc3986Encode(String value) {
		byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
		StringBuilder out = new StringBuilder(bytes.length);
		for (byte b : bytes) {
			int unsigned = b & 0xFF;
			boolean unreserved = (unsigned >= 'A' && unsigned <= 'Z')
					|| (unsigned >= 'a' && unsigned <= 'z')
					|| (unsigned >= '0' && unsigned <= '9')
					|| unsigned == '-' || unsigned == '_' || unsigned == '.' || unsigned == '~';
			if (unreserved) {
				out.append((char) unsigned);
			}
			else {
				out.append('%');
				out.append(Character.toUpperCase(Character.forDigit((unsigned >> 4) & 0xF, 16)));
				out.append(Character.toUpperCase(Character.forDigit(unsigned & 0xF, 16)));
			}
		}
		return out.toString();
	}

	static String sha256Hex(String value) {
		try {
			MessageDigest digest = MessageDigest.getInstance("SHA-256");
			return LOWER_HEX.formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException ex) {
			throw new IllegalStateException("SHA-256 algorithm not available", ex);
		}
	}

	public static String toLowerHex(byte[] bytes) {
		return LOWER_HEX.formatHex(bytes);
	}

}
