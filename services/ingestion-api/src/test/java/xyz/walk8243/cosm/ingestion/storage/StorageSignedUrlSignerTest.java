package xyz.walk8243.cosm.ingestion.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.storage.GcsV4SigningCalculator.PreparedV4PutSigning;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner.SignPutRequest;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner.SignedPutUrl;

class StorageSignedUrlSignerTest {

	private static final String QUARANTINE_BUCKET = "cosm-quarantine-local";
	private static final String VERIFIED_BUCKET = "cosm-verified-local";
	private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final UUID OBJECT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID JOB_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final String OBJECT_KEY = SPACE_ID + "/" + OBJECT_ID + "/original/" + JOB_ID + "/my photo.png";
	private static final Instant FIXED_NOW = Instant.parse("2026-12-30T10:45:00Z");
	private static final ObjectMapper JSON = JsonMapper.builder().build();

	@Test
	void buildsCanonicalV4RequestWithSortedLowercaseSignedHeadersAndRejectsVerifiedBucket() {
		SignPutRequest req = new SignPutRequest(
				QUARANTINE_BUCKET,
				OBJECT_KEY,
				"image/png",
				124_560L,
				OBJECT_ID,
				JOB_ID,
				FIXED_NOW,
				Duration.ofSeconds(900)
		);

		PreparedV4PutSigning prepared = GcsV4SigningCalculator.prepare(
				req,
				QUARANTINE_BUCKET,
				"http://localhost:24443/",
				"signer@cosm-test.iam.gserviceaccount.com"
		);

		assertEquals(FIXED_NOW.plusSeconds(900), prepared.expiresAt());
		assertEquals("http://localhost:24443", prepared.schemeAndHost());
		assertTrue(prepared.canonicalUri().endsWith("/my%20photo.png"));

		String expectedSignedHeaders =
				"content-type;host;x-goog-content-length-range;x-goog-meta-cosm-job-id;x-goog-meta-cosm-object-id";
		assertTrue(prepared.canonicalRequest().contains("\n" + expectedSignedHeaders + "\nUNSIGNED-PAYLOAD"));
		assertTrue(prepared.canonicalRequest().contains("content-type:image/png\n"));
		assertTrue(prepared.canonicalRequest().contains("host:localhost:24443\n"));
		assertTrue(prepared.canonicalRequest().contains("x-goog-content-length-range:124560,124560\n"));
		assertTrue(prepared.canonicalRequest().contains("x-goog-meta-cosm-job-id:" + JOB_ID + "\n"));
		assertTrue(prepared.canonicalRequest().contains("x-goog-meta-cosm-object-id:" + OBJECT_ID + "\n"));

		assertTrue(prepared.stringToSign().startsWith("GOOG4-RSA-SHA256\n20261230T104500Z\n20261230/auto/storage/goog4_request\n"));

		assertEquals("image/png", prepared.requiredHeaders().get("Content-Type"));
		assertEquals("124560,124560", prepared.requiredHeaders().get("X-Goog-Content-Length-Range"));
		assertEquals(OBJECT_ID.toString(), prepared.requiredHeaders().get("X-Goog-Meta-Cosm-Object-Id"));
		assertEquals(JOB_ID.toString(), prepared.requiredHeaders().get("X-Goog-Meta-Cosm-Job-Id"));

		// Verified bucket signing must be structurally rejected.
		SignPutRequest verifiedReq = new SignPutRequest(
				VERIFIED_BUCKET, OBJECT_KEY, "image/png", 10L, OBJECT_ID, JOB_ID, FIXED_NOW, Duration.ofSeconds(900));
		assertThrows(IllegalArgumentException.class, () ->
				GcsV4SigningCalculator.prepare(
						verifiedReq, QUARANTINE_BUCKET, "http://localhost:4443", "signer@test"));
	}

	@Test
	void emulatorSignerTargetsPublicBaseUrlWithV4QueryFormat() {
		EmulatorStorageSignedUrlSigner signer =
				new EmulatorStorageSignedUrlSigner(QUARANTINE_BUCKET, "http://localhost:24443", "");
		SignedPutUrl signed = signer.signQuarantinePut(new SignPutRequest(
				QUARANTINE_BUCKET, OBJECT_KEY, "image/png", 512L, OBJECT_ID, JOB_ID, FIXED_NOW, Duration.ofSeconds(900)));

		assertEquals("PUT", signed.method());
		assertEquals(FIXED_NOW.plusSeconds(900), signed.expiresAt());
		assertTrue(signed.url().startsWith("http://localhost:24443/" + QUARANTINE_BUCKET + "/"));
		Map<String, String> query = parseQuery(URI.create(signed.url()).getRawQuery());
		assertEquals("GOOG4-RSA-SHA256", query.get("X-Goog-Algorithm"));
		assertEquals("20261230T104500Z", query.get("X-Goog-Date"));
		assertEquals("900", query.get("X-Goog-Expires"));
		assertEquals(
				"content-type;host;x-goog-content-length-range;x-goog-meta-cosm-job-id;x-goog-meta-cosm-object-id",
				query.get("X-Goog-SignedHeaders")
		);
		assertEquals(64, query.get("X-Goog-Signature").length());
	}

	@Test
	void gcpIamSignerProducesVerifiableRsaSha256SignatureAndCachesToken() throws Exception {
		KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
		kpg.initialize(2048);
		KeyPair keyPair = kpg.generateKeyPair();

		AtomicInteger tokenCalls = new AtomicInteger(0);
		AtomicInteger emailCalls = new AtomicInteger(0);
		AtomicInteger signCalls = new AtomicInteger(0);
		String saEmail = "ingestion-api@cosm-prod.iam.gserviceaccount.com";

		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/computeMetadata/v1/instance/service-accounts/default/token", exchange -> {
			assertEquals("Google", exchange.getRequestHeaders().getFirst("Metadata-Flavor"));
			tokenCalls.incrementAndGet();
			byte[] body = "{\"access_token\":\"tok-abc\",\"expires_in\":3600}".getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, body.length);
			exchange.getResponseBody().write(body);
			exchange.close();
		});
		server.createContext("/computeMetadata/v1/instance/service-accounts/default/email", exchange -> {
			assertEquals("Google", exchange.getRequestHeaders().getFirst("Metadata-Flavor"));
			emailCalls.incrementAndGet();
			byte[] body = saEmail.getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(200, body.length);
			exchange.getResponseBody().write(body);
			exchange.close();
		});
		server.createContext("/v1/projects/-/serviceAccounts/", exchange -> {
			assertEquals("Bearer tok-abc", exchange.getRequestHeaders().getFirst("Authorization"));
			signCalls.incrementAndGet();
			JsonNode req = JSON.readTree(exchange.getRequestBody().readAllBytes());
			byte[] payload = Base64.getDecoder().decode(req.path("payload").asString());
			String signedB64;
			try {
				Signature sig = Signature.getInstance("SHA256withRSA");
				sig.initSign(keyPair.getPrivate());
				sig.update(payload);
				signedB64 = Base64.getEncoder().encodeToString(sig.sign());
			}
			catch (java.security.GeneralSecurityException ex) {
				throw new IOException("Failed to sign payload in mock IAM server", ex);
			}
			byte[] body = ("{\"signedBlob\":\"" + signedB64 + "\"}").getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, body.length);
			exchange.getResponseBody().write(body);
			exchange.close();
		});
		server.start();

		try {
			String base = "http://127.0.0.1:" + server.getAddress().getPort();
			GcpIamStorageSignedUrlSigner signer = new GcpIamStorageSignedUrlSigner(
					QUARANTINE_BUCKET,
					"https://storage.googleapis.com",
					"",
					base,
					base,
					JSON,
					Clock.fixed(FIXED_NOW, ZoneOffset.UTC)
			);

			SignPutRequest req = new SignPutRequest(
					QUARANTINE_BUCKET, OBJECT_KEY, "image/png", 1234L, OBJECT_ID, JOB_ID, FIXED_NOW, Duration.ofSeconds(900));
			SignedPutUrl first = signer.signQuarantinePut(req);
			SignedPutUrl second = signer.signQuarantinePut(req);

			assertEquals(1, tokenCalls.get(), "OAuth2 token should be cached");
			assertEquals(1, emailCalls.get(), "Service account email should be cached");
			assertEquals(2, signCalls.get());
			assertEquals(first.url(), second.url());
			assertTrue(first.url().startsWith("https://storage.googleapis.com/" + QUARANTINE_BUCKET + "/"));

			// Verify produced X-Goog-Signature cryptographically against canonical stringToSign.
			PreparedV4PutSigning expected = GcsV4SigningCalculator.prepare(
					req, QUARANTINE_BUCKET, "https://storage.googleapis.com", saEmail);
			Map<String, String> query = parseQuery(URI.create(first.url()).getRawQuery());
			byte[] sigBytes = HexFormat.of().parseHex(query.get("X-Goog-Signature"));

			Signature verifier = Signature.getInstance("SHA256withRSA");
			verifier.initVerify(keyPair.getPublic());
			verifier.update(expected.stringToSign().getBytes(StandardCharsets.UTF_8));
			assertTrue(verifier.verify(sigBytes));
		}
		finally {
			server.stop(0);
		}
	}

	private static Map<String, String> parseQuery(String rawQuery) {
		Map<String, String> map = new LinkedHashMap<>();
		for (String part : rawQuery.split("&")) {
			String[] kv = part.split("=", 2);
			map.put(
					URLDecoder.decode(kv[0], StandardCharsets.UTF_8),
					kv.length > 1 ? URLDecoder.decode(kv[1], StandardCharsets.UTF_8) : ""
			);
		}
		return map;
	}

}
