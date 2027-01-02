package xyz.walk8243.cosm.ingestion;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.pubsub.ConversionJobDlqPoller;
import xyz.walk8243.cosm.ingestion.pubsub.ConversionResultPoller;
import xyz.walk8243.cosm.ingestion.pubsub.ExpiredUploadSessionCleaner;
import xyz.walk8243.cosm.ingestion.pubsub.OutboxRelayPoller;
import xyz.walk8243.cosm.ingestion.pubsub.QuarantineScanDlqPoller;
import xyz.walk8243.cosm.ingestion.pubsub.VirusScanResultPoller;

@Testcontainers
@SpringBootTest(
		webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = {
				"cosm.pubsub.results-poller.enabled=false",
				"cosm.pubsub.jobs-dlq-poller.enabled=false",
				"cosm.pubsub.scan-results-poller.enabled=false",
				"cosm.pubsub.quarantine-dlq-poller.enabled=false",
				"cosm.pubsub.outbox-poller.enabled=false",
				"cosm.pubsub.outbox-cleanup.enabled=false",
				"cosm.upload.expired-session-cleaner.enabled=false",
				"cosm.storage.public-base-url=http://localhost:24443",
				"cosm.storage.quarantine-bucket=cosm-quarantine-local",
				"cosm.storage.signed-url-ttl-seconds=900",
				"cosm.storage.upload-session-grace-seconds=1800",
				"cosm.pubsub.outbox-poller.initial-backoff-ms=1000",
				"cosm.pubsub.outbox-poller.max-backoff-ms=10000",
				"cosm.pubsub.outbox-poller.max-attempts=3"
		}
)
class IngestionApiIntegrationTest {

	private static final UUID DEFAULT_SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final byte[] MINIMAL_PNG = new byte[] {
			(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A,
			0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52,
			0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
			0x08, 0x02, 0x00, 0x00, 0x00, (byte) 0x90, 0x77, 0x53,
			(byte) 0xDE
	};
	private static final byte[] MINIMAL_JPEG = new byte[] {
			(byte) 0xFF, (byte) 0xD8, (byte) 0xFF, (byte) 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00
	};
	private static final byte[] MINIMAL_WEBP = new byte[] {
			'R', 'I', 'F', 'F', 0x10, 0x00, 0x00, 0x00, 'W', 'E', 'B', 'P', 'V', 'P', '8', ' '
	};

	private static final ObjectMapper JSON = JsonMapper.builder().build();
	private static final Map<String, byte[]> STORED_OBJECTS = new ConcurrentHashMap<>();
	private static final List<String> PUBLISHED_JOBS = new CopyOnWriteArrayList<>();
	private static final List<QueuedResult> RESULT_QUEUE = new CopyOnWriteArrayList<>();
	private static final List<QueuedRawMessage> DLQ_QUEUE = new CopyOnWriteArrayList<>();
	private static final List<QueuedResult> SCAN_RESULT_QUEUE = new CopyOnWriteArrayList<>();
	private static final List<QueuedRawMessage> SCAN_DLQ_QUEUE = new CopyOnWriteArrayList<>();
	private static final List<String> ACKNOWLEDGED_IDS = new CopyOnWriteArrayList<>();
	private static final List<String> DLQ_ACKNOWLEDGED_IDS = new CopyOnWriteArrayList<>();
	private static final List<String> SCAN_RESULT_ACKED_IDS = new CopyOnWriteArrayList<>();
	private static final List<String> SCAN_DLQ_ACKED_IDS = new CopyOnWriteArrayList<>();
	private static final AtomicBoolean FAIL_STORAGE = new AtomicBoolean(false);
	private static final AtomicBoolean FAIL_PUBLISH = new AtomicBoolean(false);
	private static final HttpServer FAKE_GCP = startFakeGcpServer();

	@Container
	@ServiceConnection
	static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

	@LocalServerPort
	private int port;

	@Autowired
	private ConversionResultPoller resultPoller;

	@Autowired
	private ConversionJobDlqPoller jobDlqPoller;

	@Autowired
	private VirusScanResultPoller scanResultPoller;

	@Autowired
	private QuarantineScanDlqPoller scanDlqPoller;

	@Autowired
	private ExpiredUploadSessionCleaner expiredSessionCleaner;

	@Autowired
	private OutboxRelayPoller outboxRelayPoller;

	@Autowired
	private JdbcClient jdbcClient;

	@DynamicPropertySource
	static void registerProperties(DynamicPropertyRegistry registry) {
		String base = "http://127.0.0.1:" + FAKE_GCP.getAddress().getPort();
		registry.add("cosm.storage.base-url", () -> base);
		registry.add("cosm.pubsub.base-url", () -> base);
		registry.add("cosm.storage.verified-bucket", () -> "cosm-verified-local");
		registry.add("cosm.gcp-project-id", () -> "cosm-local");
		registry.add("cosm.pubsub.conversion-jobs-topic", () -> "cosm-conversion-jobs");
		registry.add("cosm.pubsub.conversion-results-subscription", () -> "cosm-conversion-results-ingestion");
		registry.add("cosm.pubsub.conversion-jobs-dlq-subscription", () -> "cosm-conversion-jobs-dlq-ingestion");
	}

	@AfterAll
	static void stopServer() {
		FAKE_GCP.stop(0);
	}

	@BeforeEach
	void resetFakes() {
		jdbcClient.sql("DELETE FROM outbox_events").update();
		jdbcClient.sql("DELETE FROM objects").update();
		jdbcClient.sql("DELETE FROM spaces WHERE id <> :defaultId")
				.param("defaultId", DEFAULT_SPACE_ID)
				.update();
		STORED_OBJECTS.clear();
		PUBLISHED_JOBS.clear();
		RESULT_QUEUE.clear();
		DLQ_QUEUE.clear();
		SCAN_RESULT_QUEUE.clear();
		SCAN_DLQ_QUEUE.clear();
		ACKNOWLEDGED_IDS.clear();
		DLQ_ACKNOWLEDGED_IDS.clear();
		SCAN_RESULT_ACKED_IDS.clear();
		SCAN_DLQ_ACKED_IDS.clear();
		FAIL_STORAGE.set(false);
		FAIL_PUBLISH.set(false);
	}

	@Test
	void listsDefaultSeededSpace() throws Exception {
		try (HttpClient client = HttpClient.newHttpClient()) {
			HttpResponse<String> response = client.send(
					HttpRequest.newBuilder().uri(URI.create("http://localhost:" + port + "/api/v1/spaces")).GET().build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(200, response.statusCode());
			JsonNode spaces = JSON.readTree(response.body());
			assertTrue(spaces.isArray());
			assertTrue(spaces.size() >= 1);
			assertEquals(DEFAULT_SPACE_ID.toString(), spaces.get(0).path("id").asString());
			assertEquals("default", spaces.get(0).path("slug").asString());
			assertTrue(spaces.get(0).path("maxStorageBytes").isNull());
		}
	}

	@Test
	void createsSpacesWithQuotaHandlesErrorsAndIsolatesUploadedObjects() throws Exception {
		// 1. Create unlimited Space (maxStorageBytes omitted)
		HttpResponse<String> unlimitedRes = postJson(
				"/api/v1/spaces",
				"{\"slug\":\"marketing-assets\",\"name\":\"Marketing Assets\"}");
		assertEquals(201, unlimitedRes.statusCode(), unlimitedRes::body);
		JsonNode unlimitedSpace = JSON.readTree(unlimitedRes.body());
		UUID unlimitedSpaceId = UUID.fromString(unlimitedSpace.path("id").asString());
		assertEquals("/api/v1/spaces/" + unlimitedSpaceId,
				unlimitedRes.headers().firstValue("Location").orElse(""));
		assertEquals("marketing-assets", unlimitedSpace.path("slug").asString());
		assertEquals("Marketing Assets", unlimitedSpace.path("name").asString());
		assertTrue(unlimitedSpace.path("maxStorageBytes").isNull());

		// 2. Create Space with explicit storage quota
		long quotaBytes = 5_368_709_120L;
		HttpResponse<String> quotaRes = postJson(
				"/api/v1/spaces",
				"{\"slug\":\"video-studio\",\"name\":\"Video Studio\",\"maxStorageBytes\":" + quotaBytes + "}");
		assertEquals(201, quotaRes.statusCode(), quotaRes::body);
		JsonNode quotaSpace = JSON.readTree(quotaRes.body());
		UUID quotaSpaceId = UUID.fromString(quotaSpace.path("id").asString());
		assertEquals("/api/v1/spaces/" + quotaSpaceId,
				quotaRes.headers().firstValue("Location").orElse(""));
		assertEquals(quotaBytes, quotaSpace.path("maxStorageBytes").asLong());

		// Verify GET /api/v1/spaces includes default + both newly created spaces
		JsonNode spaces = getJson("/api/v1/spaces");
		assertEquals(3, spaces.size());
		assertEquals(DEFAULT_SPACE_ID.toString(), spaces.get(0).path("id").asString());
		assertEquals("marketing-assets", spaces.get(1).path("slug").asString());
		assertTrue(spaces.get(1).path("maxStorageBytes").isNull());
		assertEquals("video-studio", spaces.get(2).path("slug").asString());
		assertEquals(quotaBytes, spaces.get(2).path("maxStorageBytes").asLong());

		// Verify uploading an image to the newly created Space works and stays isolated from default Space
		JsonNode createdObj = uploadMultipart(quotaSpaceId, "studio.png", "image/png", MINIMAL_PNG, 201);
		assertEquals(quotaSpaceId.toString(), createdObj.path("spaceId").asString());
		assertEquals(1, getJson("/api/v1/spaces/" + quotaSpaceId + "/objects").size());
		assertEquals(0, getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects").size());

		// 3. Duplicate slug -> 409 Conflict
		HttpResponse<String> duplicateRes = postJson(
				"/api/v1/spaces",
				"{\"slug\":\"video-studio\",\"name\":\"Duplicate Studio\"}");
		assertEquals(409, duplicateRes.statusCode(), duplicateRes::body);
		assertEquals("conflict", JSON.readTree(duplicateRes.body()).path("error").asString());

		// 4. Invalid inputs / malformed JSON / empty body -> 400 Bad Request
		List<String> invalidBodies = List.of(
				"{\"slug\":\"Bad_Slug\",\"name\":\"Invalid\"}",
				"{\"slug\":\"invalid-name\",\"name\":\"   \"}",
				"{\"slug\":\"bad-quota\",\"name\":\"Bad Quota\",\"maxStorageBytes\":0}",
				"{\"slug\":\"float-quota\",\"name\":\"Float Quota\",\"maxStorageBytes\":12.5}",
				"{invalid-json",
				""
		);
		for (String body : invalidBodies) {
			HttpResponse<String> badRes = postJson("/api/v1/spaces", body);
			assertEquals(400, badRes.statusCode(), () -> "Expected 400 for body=" + body + ", got: " + badRes.body());
			assertEquals("bad_request", JSON.readTree(badRes.body()).path("error").asString());
		}

		// 5. Unsupported Content-Type -> 415 Unsupported Media Type
		try (HttpClient client = HttpClient.newHttpClient()) {
			HttpResponse<String> unsupportedRes = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces"))
							.header("Content-Type", "text/plain")
							.POST(HttpRequest.BodyPublishers.ofString("slug=test"))
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(415, unsupportedRes.statusCode(), unsupportedRes::body);
			assertEquals("unsupported_media_type", JSON.readTree(unsupportedRes.body()).path("error").asString());

			// 6. CORS preflight for POST /api/v1/spaces
			HttpResponse<String> preflight = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces"))
							.method("OPTIONS", HttpRequest.BodyPublishers.noBody())
							.header("Origin", "http://localhost:3000")
							.header("Access-Control-Request-Method", "POST")
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(200, preflight.statusCode());
			assertEquals("http://localhost:3000",
					preflight.headers().firstValue("Access-Control-Allow-Origin").orElse(""));
			assertTrue(preflight.headers().firstValue("Access-Control-Allow-Methods")
					.orElse("").contains("POST"));
		}
	}

	@Test
	void uploadsImagesPublishesJobsAndAppliesReadyAndFailedResultsIdempotently() throws Exception {
		JsonNode pngCreated = uploadMultipart(DEFAULT_SPACE_ID, "sample.png", "image/png", MINIMAL_PNG, 201);
		String objectId = pngCreated.path("id").asString();
		assertEquals("active", pngCreated.path("status").asString());

		JsonNode types = pngCreated.path("types");
		assertEquals(2, types.size());
		JsonNode original = findType(types, "original");
		JsonNode thumbnail = findType(types, "thumbnail_png");
		assertEquals("ready", original.path("status").asString());
		assertEquals("pending", thumbnail.path("status").asString());

		String expectedOriginalKey = DEFAULT_SPACE_ID + "/" + objectId + "/original/"
				+ original.path("jobId").asString() + "/sample.png";
		assertEquals(expectedOriginalKey, original.path("storageObjectKey").asString());
		assertArrayEquals(MINIMAL_PNG, STORED_OBJECTS.get(expectedOriginalKey));

		assertEquals(0, PUBLISHED_JOBS.size(), "Upload request must enqueue to outbox instead of publishing synchronously");
		assertEquals(1, outboxRelayPoller.pollOnce());
		assertEquals(1, PUBLISHED_JOBS.size());
		JsonNode job = JSON.readTree(PUBLISHED_JOBS.get(0));
		assertTrue(job.isObject(), "Published outbox payload must not be double-encoded");
		String thumbnailJobId = thumbnail.path("jobId").asString();
		assertEquals(thumbnailJobId, job.path("jobId").asString());
		assertEquals(DEFAULT_SPACE_ID.toString(), job.path("spaceId").asString());
		assertEquals(objectId, job.path("objectId").asString());
		assertEquals("thumbnail_png", job.path("targetType").asString());
		assertEquals("cosm-verified-local", job.path("sourceBucket").asString());
		assertEquals(expectedOriginalKey, job.path("sourceObjectKey").asString());
		assertEquals("image/png", job.path("sourceContentType").asString());
		assertEquals(320, job.path("params").path("maxLongEdge").asInt());
		assertEquals("png", job.path("params").path("format").asString());

		String targetKey = job.path("targetObjectKey").asString();
		String readyEventJson = JSON.writeValueAsString(Map.ofEntries(
				Map.entry("jobId", thumbnailJobId),
				Map.entry("spaceId", DEFAULT_SPACE_ID.toString()),
				Map.entry("objectId", objectId),
				Map.entry("targetType", "thumbnail_png"),
				Map.entry("status", "ready"),
				Map.entry("outputBucket", "cosm-verified-local"),
				Map.entry("outputObjectKey", targetKey),
				Map.entry("outputFilename", "thumbnail.png"),
				Map.entry("contentType", "image/png"),
				Map.entry("sizeBytes", 4321),
				Map.entry("width", 320),
				Map.entry("height", 240),
				Map.entry("completedAt", "2026-12-29T00:00:01Z")
		));
		RESULT_QUEUE.add(new QueuedResult("ack-ready-1", "msg-1", readyEventJson));
		RESULT_QUEUE.add(new QueuedResult("ack-ready-dup", "msg-2", readyEventJson));

		assertEquals(2, resultPoller.pollOnce());
		assertEquals(List.of("ack-ready-1", "ack-ready-dup"), ACKNOWLEDGED_IDS);

		JsonNode fetched = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + objectId);
		JsonNode readyThumb = findType(fetched.path("types"), "thumbnail_png");
		assertEquals("ready", readyThumb.path("status").asString());
		assertEquals(targetKey, readyThumb.path("storageObjectKey").asString());
		assertEquals(4321L, readyThumb.path("sizeBytes").asLong());
		assertEquals(320, readyThumb.path("metadata").path("width").asInt());
		assertEquals(240, readyThumb.path("metadata").path("height").asInt());

		// JPEG & WebP uploads + failed conversion result path
		uploadMultipart(DEFAULT_SPACE_ID, "photo.jpg", "image/jpeg", MINIMAL_JPEG, 201);
		JsonNode webpCreated = uploadMultipart(DEFAULT_SPACE_ID, "pic.webp", "image/webp", MINIMAL_WEBP, 201);
		assertEquals(2, outboxRelayPoller.pollOnce());
		String webpObjectId = webpCreated.path("id").asString();
		String webpJobId = findType(webpCreated.path("types"), "thumbnail_png").path("jobId").asString();

		String failedEventJson = JSON.writeValueAsString(Map.of(
				"jobId", webpJobId,
				"spaceId", DEFAULT_SPACE_ID.toString(),
				"objectId", webpObjectId,
				"targetType", "thumbnail_png",
				"status", "failed",
				"errorMessage", "corrupted image",
				"completedAt", "2026-12-29T00:00:02Z"
		));
		RESULT_QUEUE.add(new QueuedResult("ack-fail-1", "msg-3", failedEventJson));
		assertEquals(1, resultPoller.pollOnce());

		JsonNode webpFetched = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + webpObjectId);
		JsonNode failedThumb = findType(webpFetched.path("types"), "thumbnail_png");
		assertEquals("failed", failedThumb.path("status").asString());
		assertEquals("corrupted image", failedThumb.path("errorMessage").asString());
		assertTrue(failedThumb.path("storageObjectKey").isNull() || failedThumb.path("storageObjectKey").asString().isEmpty());

		// Malformed event is acknowledged to prevent poison-message loop
		RESULT_QUEUE.add(new QueuedResult("ack-poison", "msg-4", "{invalid json"));
		assertEquals(1, resultPoller.pollOnce());
		assertTrue(ACKNOWLEDGED_IDS.contains("ack-poison"));

		JsonNode list = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects");
		assertTrue(list.isArray());
		assertTrue(list.size() >= 3);
	}

	@Test
	void rejectsInvalidUploadsAndBuffersOutboxDuringTransientPublishOutage() throws Exception {
		uploadMultipart(DEFAULT_SPACE_ID, "empty.png", "image/png", new byte[0], 400);
		uploadMultipart(DEFAULT_SPACE_ID, "fake.png", "image/png", "not-a-png".getBytes(StandardCharsets.UTF_8), 415);

		byte[] oversized = new byte[10 * 1024 * 1024 + 1];
		System.arraycopy(MINIMAL_PNG, 0, oversized, 0, MINIMAL_PNG.length);
		uploadMultipart(DEFAULT_SPACE_ID, "big.png", "image/png", oversized, 413);

		UUID unknownSpace = UUID.fromString("99999999-9999-9999-9999-999999999999");
		uploadMultipart(unknownSpace, "sample.png", "image/png", MINIMAL_PNG, 404);

		// When Pub/Sub publish fails transiently, upload still returns 201 and the outbox retries after recovery.
		FAIL_PUBLISH.set(true);
		JsonNode bufferedCreated = uploadMultipart(DEFAULT_SPACE_ID, "pubretry.png", "image/png", MINIMAL_PNG, 201);
		String bufferedObjectId = bufferedCreated.path("id").asString();
		assertEquals("pending", findType(bufferedCreated.path("types"), "thumbnail_png").path("status").asString());
		assertNull(findType(bufferedCreated.path("types"), "missing_type"));

		Instant attemptAt = Instant.now().plusSeconds(1);
		assertEquals(0, outboxRelayPoller.pollOnce(attemptAt));
		JsonNode stillPending = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + bufferedObjectId);
		assertEquals("pending", findType(stillPending.path("types"), "thumbnail_png").path("status").asString());

		FAIL_PUBLISH.set(false);
		// Add small margin past the 1s backoff to absorb real elapsed HTTP failure time inside pollOnce(attemptAt).
		assertEquals(1, outboxRelayPoller.pollOnce(attemptAt.plusMillis(2_000L)));
		assertEquals(1, PUBLISHED_JOBS.size());
		JsonNode publishedJob = JSON.readTree(PUBLISHED_JOBS.get(0));
		assertEquals(bufferedObjectId, publishedJob.path("objectId").asString());

		// When Cloud Storage upload fails, API returns 502 and does not create an orphan DB record.
		FAIL_STORAGE.set(true);
		JsonNode storageErr = uploadMultipart(DEFAULT_SPACE_ID, "storagefail.png", "image/png", MINIMAL_PNG, 502);
		assertEquals("storage_upload_failed", storageErr.path("error").asString());
		JsonNode listAfterStorageFail = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects");
		for (JsonNode obj : listAfterStorageFail) {
			assertTrue(!"storagefail.png".equals(obj.path("name").asString()));
		}
	}

	@Test
	void supportsCorsPreflightAndReturnsExpectedGetErrors() throws Exception {
		try (HttpClient client = HttpClient.newHttpClient()) {
			HttpResponse<String> preflight = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects"))
							.method("OPTIONS", HttpRequest.BodyPublishers.noBody())
							.header("Origin", "http://localhost:3000")
							.header("Access-Control-Request-Method", "POST")
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(200, preflight.statusCode());
			assertEquals("http://localhost:3000",
					preflight.headers().firstValue("Access-Control-Allow-Origin").orElse(""));
			assertTrue(preflight.headers().firstValue("Access-Control-Allow-Methods")
					.orElse("").contains("POST"));

			HttpResponse<String> corsGet = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces"))
							.header("Origin", "http://localhost:3000")
							.GET()
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(200, corsGet.statusCode());
			assertEquals("http://localhost:3000",
					corsGet.headers().firstValue("Access-Control-Allow-Origin").orElse(""));
			assertTrue(corsGet.headers().firstValue("Access-Control-Expose-Headers")
					.orElse("").contains("Location"));

			UUID missingId = UUID.fromString("99999999-9999-9999-9999-999999999999");
			HttpResponse<String> missingSpace = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces/" + missingId + "/objects"))
							.GET()
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(404, missingSpace.statusCode());

			HttpResponse<String> missingObject = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces/"
									+ DEFAULT_SPACE_ID + "/objects/" + missingId))
							.GET()
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(404, missingObject.statusCode());

			HttpResponse<String> invalidUuid = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces/not-a-uuid/objects"))
							.GET()
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(400, invalidUuid.statusCode());
		}
	}

	@Test
	void enforcesMonotonicProcessingTransitionsAndAppliesDlqFailuresWithPoisonIsolation() throws Exception {
		// 1. Normal progression: pending -> processing -> ready, then ignore delayed processing and late DLQ.
		JsonNode normalCreated = uploadMultipart(DEFAULT_SPACE_ID, "monotonic.png", "image/png", MINIMAL_PNG, 201);
		String normalObjectId = normalCreated.path("id").asString();
		String normalJobId = findType(normalCreated.path("types"), "thumbnail_png").path("jobId").asString();
		String normalTargetKey = DEFAULT_SPACE_ID + "/" + normalObjectId + "/thumbnail_png/"
				+ normalJobId + "/thumbnail.png";

		RESULT_QUEUE.add(new QueuedResult("ack-proc-1", "r1", JSON.writeValueAsString(Map.of(
				"jobId", normalJobId,
				"spaceId", DEFAULT_SPACE_ID.toString(),
				"objectId", normalObjectId,
				"targetType", "thumbnail_png",
				"status", "processing"
		))));
		assertEquals(1, resultPoller.pollOnce());
		JsonNode processingView = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + normalObjectId);
		assertEquals("processing", findType(processingView.path("types"), "thumbnail_png").path("status").asString());

		RESULT_QUEUE.add(new QueuedResult("ack-ready-normal", "r2", JSON.writeValueAsString(Map.ofEntries(
				Map.entry("jobId", normalJobId),
				Map.entry("spaceId", DEFAULT_SPACE_ID.toString()),
				Map.entry("objectId", normalObjectId),
				Map.entry("targetType", "thumbnail_png"),
				Map.entry("status", "ready"),
				Map.entry("outputBucket", "cosm-verified-local"),
				Map.entry("outputObjectKey", normalTargetKey),
				Map.entry("outputFilename", "thumbnail.png"),
				Map.entry("contentType", "image/png"),
				Map.entry("sizeBytes", 2048),
				Map.entry("width", 320),
				Map.entry("height", 240)
		))));
		RESULT_QUEUE.add(new QueuedResult("ack-proc-late", "r3", JSON.writeValueAsString(Map.of(
				"jobId", normalJobId,
				"status", "processing"
		))));
		assertEquals(2, resultPoller.pollOnce());
		assertTrue(ACKNOWLEDGED_IDS.containsAll(List.of("ack-proc-1", "ack-ready-normal", "ack-proc-late")));

		JsonNode readyView = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + normalObjectId);
		JsonNode readyThumb = findType(readyView.path("types"), "thumbnail_png");
		assertEquals("ready", readyThumb.path("status").asString());
		assertEquals(normalTargetKey, readyThumb.path("storageObjectKey").asString());

		// Late DLQ event for already-ready job must not overwrite terminal status.
		String normalPayloadB64 = Base64.getEncoder()
				.encodeToString(("{\"jobId\":\"" + normalJobId + "\"}").getBytes(StandardCharsets.UTF_8));
		DLQ_QUEUE.add(new QueuedRawMessage("dlq-ack-ready", "d0", normalPayloadB64, Map.of()));

		// 2. Direct pending -> ready (skipping processing), followed by delayed processing.
		JsonNode skipCreated = uploadMultipart(DEFAULT_SPACE_ID, "skip-proc.png", "image/png", MINIMAL_PNG, 201);
		String skipObjectId = skipCreated.path("id").asString();
		String skipJobId = findType(skipCreated.path("types"), "thumbnail_png").path("jobId").asString();
		RESULT_QUEUE.add(new QueuedResult("ack-skip-ready", "r4", JSON.writeValueAsString(Map.of(
				"jobId", skipJobId,
				"status", "ready",
				"outputObjectKey", DEFAULT_SPACE_ID + "/" + skipObjectId + "/thumbnail_png/" + skipJobId + "/thumbnail.png"
		))));
		RESULT_QUEUE.add(new QueuedResult("ack-skip-proc-late", "r5", JSON.writeValueAsString(Map.of(
				"jobId", skipJobId,
				"status", "processing"
		))));
		assertEquals(2, resultPoller.pollOnce());
		JsonNode skipView = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + skipObjectId);
		assertEquals("ready", findType(skipView.path("types"), "thumbnail_png").path("status").asString());

		// 3. DLQ auto-failed from pending via partial JSON (non-object params).
		JsonNode partialCreated = uploadMultipart(DEFAULT_SPACE_ID, "dlq-partial.png", "image/png", MINIMAL_PNG, 201);
		String partialObjectId = partialCreated.path("id").asString();
		String partialJobId = findType(partialCreated.path("types"), "thumbnail_png").path("jobId").asString();
		String partialB64 = Base64.getEncoder().encodeToString(
				("{\"jobId\":\"" + partialJobId + "\",\"params\":123}").getBytes(StandardCharsets.UTF_8));
		DLQ_QUEUE.add(new QueuedRawMessage("dlq-ack-partial", "d1", partialB64, Map.of()));

		// 4. DLQ auto-failed from processing via corrupted Base64 + attributes.jobId fallback.
		JsonNode corruptCreated = uploadMultipart(DEFAULT_SPACE_ID, "dlq-corrupt.png", "image/png", MINIMAL_PNG, 201);
		String corruptObjectId = corruptCreated.path("id").asString();
		String corruptJobId = findType(corruptCreated.path("types"), "thumbnail_png").path("jobId").asString();
		RESULT_QUEUE.add(new QueuedResult("ack-corrupt-proc", "r6", JSON.writeValueAsString(Map.of(
				"jobId", corruptJobId,
				"status", "processing"
		))));
		assertEquals(1, resultPoller.pollOnce());
		assertEquals("processing", findType(
				getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + corruptObjectId).path("types"),
				"thumbnail_png").path("status").asString());

		DLQ_QUEUE.add(new QueuedRawMessage(
				"dlq-ack-corrupt",
				"d2",
				"!!!not-base64!!!",
				Map.of(
						"jobId", corruptJobId,
						"CloudPubSubDeadLetterSourceDeliveryCount", "5"
				)
		));

		// 5. Unrecoverable poison message in the same DLQ batch must be acknowledged without failing valid items.
		DLQ_QUEUE.add(new QueuedRawMessage("dlq-ack-poison", "d3", "!!!not-base64!!!", Map.of()));

		assertEquals(4, outboxRelayPoller.pollOnce());
		assertEquals(4, jobDlqPoller.pollOnce());
		assertEquals(
				List.of("dlq-ack-ready", "dlq-ack-partial", "dlq-ack-corrupt", "dlq-ack-poison"),
				DLQ_ACKNOWLEDGED_IDS
		);

		assertEquals("ready", findType(
				getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + normalObjectId).path("types"),
				"thumbnail_png").path("status").asString());

		JsonNode partialThumb = findType(
				getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + partialObjectId).path("types"),
				"thumbnail_png");
		assertEquals("failed", partialThumb.path("status").asString());
		assertTrue(partialThumb.path("errorMessage").asString().contains("DLQ"));

		JsonNode corruptThumb = findType(
				getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + corruptObjectId).path("types"),
				"thumbnail_png");
		assertEquals("failed", corruptThumb.path("status").asString());
		assertTrue(corruptThumb.path("errorMessage").asString().contains("5 delivery attempts"));
		assertTrue(corruptThumb.path("errorMessage").asString().contains("attributes.jobId"));
	}

	@Test
	void createsUploadSessionsEnforcesMonotonicScanLifecycleHandlesDlqAndExpiry() throws Exception {
		// 1. Validation errors on POST /upload-sessions
		assertEquals(400, postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"a.png\",\"contentType\":\"image/png\",\"sizeBytes\":0}").statusCode());
		assertEquals(400, postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"a.jpg\",\"contentType\":\"image/png\",\"sizeBytes\":100}").statusCode());
		assertEquals(400, postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"a.png\",\"contentType\":\"image/png\",\"sizeBytes\":12.5}").statusCode());
		assertEquals(415, postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"evil.html\",\"contentType\":\"text/html\",\"sizeBytes\":100}").statusCode());
		assertEquals(413, postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"big.png\",\"contentType\":\"image/png\",\"sizeBytes\":10485761}").statusCode());
		assertEquals(404, postJson("/api/v1/spaces/99999999-9999-9999-9999-999999999999/objects/upload-sessions",
				"{\"filename\":\"a.png\",\"contentType\":\"image/png\",\"sizeBytes\":100}").statusCode());

		// 2. Clean flow: quarantined -> active + original ready (Verified) + outbox -> conversion ready
		HttpResponse<String> cleanRes = postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"clean.png\",\"contentType\":\"image/png\",\"sizeBytes\":2048}");
		assertEquals(201, cleanRes.statusCode(), cleanRes::body);
		JsonNode cleanSession = JSON.readTree(cleanRes.body());
		String cleanObjId = cleanSession.path("objectId").asString();
		String cleanOrigJobId = cleanSession.path("originalJobId").asString();
		String cleanThumbJobId = cleanSession.path("thumbnailJobId").asString();
		String cleanKey = cleanSession.path("objectKey").asString();
		assertEquals("quarantined", cleanSession.path("status").asString());
		assertEquals("PUT", cleanSession.path("upload").path("method").asString());
		assertTrue(cleanSession.path("upload").path("url").asString()
				.startsWith("http://localhost:24443/cosm-quarantine-local/"));
		assertEquals(0, countOutboxRows());

		String cleanEvent = JSON.writeValueAsString(Map.ofEntries(
				Map.entry("jobId", cleanOrigJobId),
				Map.entry("spaceId", DEFAULT_SPACE_ID.toString()),
				Map.entry("objectId", cleanObjId),
				Map.entry("bucket", "cosm-verified-local"),
				Map.entry("objectKey", cleanKey),
				Map.entry("status", "clean"),
				Map.entry("contentType", "image/png"),
				Map.entry("sizeBytes", 2048)
		));
		SCAN_RESULT_QUEUE.add(new QueuedResult("scan-clean-1", "s1", cleanEvent));
		SCAN_RESULT_QUEUE.add(new QueuedResult("scan-clean-dup", "s2", cleanEvent));
		// Late failed after active must be ignored
		SCAN_RESULT_QUEUE.add(new QueuedResult("scan-late-fail", "s3", JSON.writeValueAsString(Map.of(
				"jobId", cleanOrigJobId,
				"spaceId", DEFAULT_SPACE_ID.toString(),
				"objectId", cleanObjId,
				"status", "failed",
				"errorCode", "late_error"
		))));
		assertEquals(3, scanResultPoller.pollOnce());
		assertEquals(List.of("scan-clean-1", "scan-clean-dup", "scan-late-fail"), SCAN_RESULT_ACKED_IDS);
		assertEquals(1, countOutboxRows(), "Duplicate clean must not create duplicate outbox events");

		JsonNode activeObj = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + cleanObjId);
		assertEquals("active", activeObj.path("status").asString());
		assertEquals("ready", findType(activeObj.path("types"), "original").path("status").asString());
		assertEquals("cosm-verified-local", findType(activeObj.path("types"), "original").path("storageBucket").asString());
		assertEquals(1, outboxRelayPoller.pollOnce());
		JsonNode relayedJob = JSON.readTree(PUBLISHED_JOBS.get(0));
		assertEquals(cleanThumbJobId, relayedJob.path("jobId").asString());
		assertEquals("cosm-verified-local", relayedJob.path("sourceBucket").asString());

		// 3. Infected flow + late clean ignored
		JsonNode infSession = JSON.readTree(postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"eicar.png\",\"contentType\":\"image/png\",\"sizeBytes\":68}").body());
		String infObjId = infSession.path("objectId").asString();
		String infOrigJobId = infSession.path("originalJobId").asString();
		String infKey = infSession.path("objectKey").asString();

		SCAN_RESULT_QUEUE.add(new QueuedResult("scan-inf-1", "s4", JSON.writeValueAsString(Map.ofEntries(
				Map.entry("jobId", infOrigJobId),
				Map.entry("spaceId", DEFAULT_SPACE_ID.toString()),
				Map.entry("objectId", infObjId),
				Map.entry("bucket", "cosm-quarantine-local"),
				Map.entry("objectKey", infKey),
				Map.entry("status", "infected"),
				Map.entry("signature", "Win.Test.EICAR_HDB-1")
		))));
		SCAN_RESULT_QUEUE.add(new QueuedResult("scan-late-clean", "s5", JSON.writeValueAsString(Map.ofEntries(
				Map.entry("jobId", infOrigJobId),
				Map.entry("spaceId", DEFAULT_SPACE_ID.toString()),
				Map.entry("objectId", infObjId),
				Map.entry("bucket", "cosm-verified-local"),
				Map.entry("objectKey", infKey),
				Map.entry("status", "clean")
		))));
		assertEquals(2, scanResultPoller.pollOnce());
		assertEquals(1, countOutboxRows(), "Infected/late-clean must never insert outbox events");

		JsonNode rejectedObj = getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + infObjId);
		assertEquals("rejected", rejectedObj.path("status").asString());
		assertEquals("failed", findType(rejectedObj.path("types"), "original").path("status").asString());
		assertTrue(findType(rejectedObj.path("types"), "original").path("storageObjectKey").isNull());
		assertEquals("failed", findType(rejectedObj.path("types"), "thumbnail_png").path("status").asString());

		// 4. Clean result with wrong bucket is rejected instead of promoted
		JsonNode wrongBucketSession = JSON.readTree(postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"wrongbucket.png\",\"contentType\":\"image/png\",\"sizeBytes\":100}").body());
		SCAN_RESULT_QUEUE.add(new QueuedResult("scan-wrong-bucket", "s6", JSON.writeValueAsString(Map.ofEntries(
				Map.entry("jobId", wrongBucketSession.path("originalJobId").asString()),
				Map.entry("spaceId", DEFAULT_SPACE_ID.toString()),
				Map.entry("objectId", wrongBucketSession.path("objectId").asString()),
				Map.entry("bucket", "cosm-quarantine-local"),
				Map.entry("objectKey", wrongBucketSession.path("objectKey").asString()),
				Map.entry("status", "clean")
		))));
		assertEquals(1, scanResultPoller.pollOnce());
		assertEquals("rejected", getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/"
				+ wrongBucketSession.path("objectId").asString()).path("status").asString());

		// 5. QuarantineScanDlqPoller rescues corrupted payload via attributes.objectId (5-segment key)
		JsonNode dlqSession = JSON.readTree(postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"scandlq.png\",\"contentType\":\"image/png\",\"sizeBytes\":100}").body());
		String dlqObjId = dlqSession.path("objectId").asString();
		String dlqKey = dlqSession.path("objectKey").asString();
		SCAN_DLQ_QUEUE.add(new QueuedRawMessage(
				"sdlq-fallback", "sd1", "!!!bad-b64!!!",
				Map.of("objectId", dlqKey, "CloudPubSubDeadLetterSourceDeliveryCount", "5")
		));
		SCAN_DLQ_QUEUE.add(new QueuedRawMessage("sdlq-poison", "sd2", "!!!bad-b64!!!", Map.of()));
		assertEquals(2, scanDlqPoller.pollOnce());
		assertEquals(List.of("sdlq-fallback", "sdlq-poison"), SCAN_DLQ_ACKED_IDS);
		assertEquals("rejected", getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/" + dlqObjId)
				.path("status").asString());

		// 6. ExpiredUploadSessionCleaner leaves fresh quarantined sessions and expires stale ones
		JsonNode freshSession = JSON.readTree(postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"fresh.png\",\"contentType\":\"image/png\",\"sizeBytes\":100}").body());
		JsonNode staleSession = JSON.readTree(postJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/upload-sessions",
				"{\"filename\":\"stale.png\",\"contentType\":\"image/png\",\"sizeBytes\":100}").body());
		Instant now = Instant.now();
		jdbcClient.sql("UPDATE objects SET upload_expires_at = :expiredAt WHERE id = :id")
				.param("expiredAt", java.time.OffsetDateTime.ofInstant(now.minusSeconds(1801), java.time.ZoneOffset.UTC))
				.param("id", UUID.fromString(staleSession.path("objectId").asString()))
				.update();
		assertEquals(1, expiredSessionCleaner.cleanupOnce(now));
		assertEquals("quarantined", getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/"
				+ freshSession.path("objectId").asString()).path("status").asString());
		assertEquals("rejected", getJson("/api/v1/spaces/" + DEFAULT_SPACE_ID + "/objects/"
				+ staleSession.path("objectId").asString()).path("status").asString());
	}

	private int countOutboxRows() {
		return jdbcClient.sql("SELECT COUNT(*) FROM outbox_events").query(Integer.class).single();
	}

	private HttpResponse<String> postJson(String path, String rawJson) throws Exception {
		try (HttpClient client = HttpClient.newHttpClient()) {
			return client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + path))
							.header("Content-Type", "application/json")
							.POST(HttpRequest.BodyPublishers.ofString(rawJson))
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
		}
	}

	private JsonNode getJson(String path) throws Exception {
		try (HttpClient client = HttpClient.newHttpClient()) {
			HttpResponse<String> response = client.send(
					HttpRequest.newBuilder().uri(URI.create("http://localhost:" + port + path)).GET().build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(200, response.statusCode(), () -> "GET " + path + " failed: " + response.body());
			return JSON.readTree(response.body());
		}
	}

	private JsonNode uploadMultipart(UUID spaceId, String filename, String contentType, byte[] data, int expectedStatus)
			throws Exception {
		String boundary = "----CosmTestBoundary";
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		out.write(("--" + boundary + "\r\n").getBytes(StandardCharsets.UTF_8));
		out.write(("Content-Disposition: form-data; name=\"file\"; filename=\"" + filename + "\"\r\n")
				.getBytes(StandardCharsets.UTF_8));
		out.write(("Content-Type: " + contentType + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
		out.write(data);
		out.write(("\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));

		try (HttpClient client = HttpClient.newHttpClient()) {
			HttpResponse<String> response = client.send(
					HttpRequest.newBuilder()
							.uri(URI.create("http://localhost:" + port + "/api/v1/spaces/" + spaceId + "/objects"))
							.header("Content-Type", "multipart/form-data; boundary=" + boundary)
							.POST(HttpRequest.BodyPublishers.ofByteArray(out.toByteArray()))
							.build(),
					HttpResponse.BodyHandlers.ofString()
			);
			assertEquals(expectedStatus, response.statusCode(),
					() -> "Unexpected status for " + filename + ": " + response.body());
			return JSON.readTree(response.body());
		}
	}

	private static JsonNode findType(JsonNode typesArray, String typeName) {
		for (JsonNode node : typesArray) {
			if (typeName.equals(node.path("typeName").asString())) {
				return node;
			}
		}
		return null;
	}

	private static HttpServer startFakeGcpServer() {
		try {
			HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
			server.createContext("/upload/storage/v1/b/", exchange -> {
				String query = exchange.getRequestURI().getRawQuery();
				String name = extractQueryParam(query, "name");
				byte[] body = exchange.getRequestBody().readAllBytes();
				if (FAIL_STORAGE.get()) {
					sendJson(exchange, 500, "{\"error\":\"simulated storage failure\"}");
					return;
				}
				STORED_OBJECTS.put(name, body);
				sendJson(exchange, 200, "{\"name\":\"" + name + "\"}");
			});
			server.createContext("/v1/projects/cosm-local/topics/cosm-conversion-jobs:publish", exchange -> {
				byte[] body = exchange.getRequestBody().readAllBytes();
				if (FAIL_PUBLISH.get()) {
					sendJson(exchange, 500, "{\"error\":\"simulated publish failure\"}");
					return;
				}
				JsonNode root = JSON.readTree(body);
				for (JsonNode msg : root.path("messages")) {
					String decoded = new String(
							Base64.getDecoder().decode(msg.path("data").asString()),
							StandardCharsets.UTF_8);
					PUBLISHED_JOBS.add(decoded);
				}
				sendJson(exchange, 200, "{\"messageIds\":[\"1\"]}");
			});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-conversion-results-ingestion:pull",
					exchange -> {
						exchange.getRequestBody().readAllBytes();
						if (RESULT_QUEUE.isEmpty()) {
							sendJson(exchange, 200, "{}");
							return;
						}
						List<Map<String, Object>> items = new CopyOnWriteArrayList<>();
						while (!RESULT_QUEUE.isEmpty()) {
							QueuedResult item = RESULT_QUEUE.remove(0);
							String b64 = Base64.getEncoder()
									.encodeToString(item.data().getBytes(StandardCharsets.UTF_8));
							items.add(Map.of(
									"ackId", item.ackId(),
									"message", Map.of("messageId", item.messageId(), "data", b64)
							));
						}
						sendJson(exchange, 200, JSON.writeValueAsString(Map.of("receivedMessages", items)));
					});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-conversion-results-ingestion:acknowledge",
					exchange -> {
						JsonNode root = JSON.readTree(exchange.getRequestBody().readAllBytes());
						for (JsonNode id : root.path("ackIds")) {
							ACKNOWLEDGED_IDS.add(id.asString());
						}
						sendJson(exchange, 200, "{}");
					});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-dlq-ingestion:pull",
					exchange -> {
						exchange.getRequestBody().readAllBytes();
						if (DLQ_QUEUE.isEmpty()) {
							sendJson(exchange, 200, "{}");
							return;
						}
						List<Map<String, Object>> items = new CopyOnWriteArrayList<>();
						while (!DLQ_QUEUE.isEmpty()) {
							QueuedRawMessage item = DLQ_QUEUE.remove(0);
							Map<String, Object> msg = new java.util.LinkedHashMap<>();
							msg.put("messageId", item.messageId());
							msg.put("data", item.rawBase64Data());
							if (!item.attributes().isEmpty()) {
								msg.put("attributes", item.attributes());
							}
							items.add(Map.of("ackId", item.ackId(), "message", msg));
						}
						sendJson(exchange, 200, JSON.writeValueAsString(Map.of("receivedMessages", items)));
					});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-dlq-ingestion:acknowledge",
					exchange -> {
						JsonNode root = JSON.readTree(exchange.getRequestBody().readAllBytes());
						for (JsonNode id : root.path("ackIds")) {
							DLQ_ACKNOWLEDGED_IDS.add(id.asString());
						}
						sendJson(exchange, 200, "{}");
					});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-scan-results-ingestion:pull",
					exchange -> {
						exchange.getRequestBody().readAllBytes();
						if (SCAN_RESULT_QUEUE.isEmpty()) {
							sendJson(exchange, 200, "{}");
							return;
						}
						List<Map<String, Object>> items = new CopyOnWriteArrayList<>();
						while (!SCAN_RESULT_QUEUE.isEmpty()) {
							QueuedResult item = SCAN_RESULT_QUEUE.remove(0);
							String b64 = Base64.getEncoder()
									.encodeToString(item.data().getBytes(StandardCharsets.UTF_8));
							items.add(Map.of(
									"ackId", item.ackId(),
									"message", Map.of("messageId", item.messageId(), "data", b64)
							));
						}
						sendJson(exchange, 200, JSON.writeValueAsString(Map.of("receivedMessages", items)));
					});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-scan-results-ingestion:acknowledge",
					exchange -> {
						JsonNode root = JSON.readTree(exchange.getRequestBody().readAllBytes());
						for (JsonNode id : root.path("ackIds")) {
							SCAN_RESULT_ACKED_IDS.add(id.asString());
						}
						sendJson(exchange, 200, "{}");
					});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-quarantine-events-dlq-ingestion:pull",
					exchange -> {
						exchange.getRequestBody().readAllBytes();
						if (SCAN_DLQ_QUEUE.isEmpty()) {
							sendJson(exchange, 200, "{}");
							return;
						}
						List<Map<String, Object>> items = new CopyOnWriteArrayList<>();
						while (!SCAN_DLQ_QUEUE.isEmpty()) {
							QueuedRawMessage item = SCAN_DLQ_QUEUE.remove(0);
							Map<String, Object> msg = new java.util.LinkedHashMap<>();
							msg.put("messageId", item.messageId());
							msg.put("data", item.rawBase64Data());
							if (!item.attributes().isEmpty()) {
								msg.put("attributes", item.attributes());
							}
							items.add(Map.of("ackId", item.ackId(), "message", msg));
						}
						sendJson(exchange, 200, JSON.writeValueAsString(Map.of("receivedMessages", items)));
					});
			server.createContext("/v1/projects/cosm-local/subscriptions/cosm-quarantine-events-dlq-ingestion:acknowledge",
					exchange -> {
						JsonNode root = JSON.readTree(exchange.getRequestBody().readAllBytes());
						for (JsonNode id : root.path("ackIds")) {
							SCAN_DLQ_ACKED_IDS.add(id.asString());
						}
						sendJson(exchange, 200, "{}");
					});
			server.start();
			return server;
		}
		catch (IOException ex) {
			throw new IllegalStateException("Failed to start fake GCP server", ex);
		}
	}

	private static String extractQueryParam(String rawQuery, String key) {
		if (rawQuery == null) {
			return "";
		}
		for (String part : rawQuery.split("&")) {
			String[] kv = part.split("=", 2);
			if (kv.length == 2 && key.equals(kv[0])) {
				return URLDecoder.decode(kv[1], StandardCharsets.UTF_8);
			}
		}
		return "";
	}

	private static void sendJson(com.sun.net.httpserver.HttpExchange exchange, int status, String json)
			throws IOException {
		byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(status, bytes.length);
		exchange.getResponseBody().write(bytes);
		exchange.close();
	}

	private record QueuedResult(String ackId, String messageId, String data) {
	}

	private record QueuedRawMessage(
			String ackId,
			String messageId,
			String rawBase64Data,
			Map<String, String> attributes
	) {
	}

}
