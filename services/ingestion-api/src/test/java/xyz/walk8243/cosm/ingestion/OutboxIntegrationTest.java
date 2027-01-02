package xyz.walk8243.cosm.ingestion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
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
import xyz.walk8243.cosm.ingestion.domain.CosmObject;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.pubsub.OutboxCleanupScheduler;
import xyz.walk8243.cosm.ingestion.pubsub.OutboxRelayPoller;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.service.ObjectIngestionService;
import xyz.walk8243.cosm.ingestion.service.OutboxRelayService;

@Testcontainers
@SpringBootTest(
		webEnvironment = SpringBootTest.WebEnvironment.NONE,
		properties = {
				"cosm.pubsub.results-poller.enabled=false",
				"cosm.pubsub.jobs-dlq-poller.enabled=false",
				"cosm.pubsub.scan-results-poller.enabled=false",
				"cosm.pubsub.quarantine-dlq-poller.enabled=false",
				"cosm.pubsub.outbox-poller.enabled=false",
				"cosm.pubsub.outbox-cleanup.enabled=false",
				"cosm.upload.expired-session-cleaner.enabled=false",
				"cosm.pubsub.outbox-poller.max-attempts=3",
				"cosm.pubsub.outbox-poller.initial-backoff-ms=1000",
				"cosm.pubsub.outbox-poller.max-backoff-ms=10000",
				"cosm.pubsub.outbox-poller.lease-duration-ms=60000",
				"cosm.pubsub.outbox-cleanup.retention-hours=168",
				"cosm.pubsub.outbox-cleanup.batch-size=100"
		}
)
class OutboxIntegrationTest {

	private static final UUID DEFAULT_SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final byte[] MINIMAL_PNG = new byte[] {
			(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A,
			0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52,
			0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
			0x08, 0x02, 0x00, 0x00, 0x00, (byte) 0x90, 0x77, 0x53,
			(byte) 0xDE
	};

	private static final ObjectMapper JSON = JsonMapper.builder().build();
	private static final List<JsonNode> PUBLISHED_MESSAGES = new CopyOnWriteArrayList<>();
	private static final AtomicBoolean FAIL_PUBLISH = new AtomicBoolean(false);
	private static final AtomicInteger PUBLISH_ATTEMPTS = new AtomicInteger(0);
	private static final HttpServer FAKE_GCP = startFakeGcpServer();

	@Container
	@ServiceConnection
	static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

	@Autowired
	private ObjectIngestionService ingestionService;

	@Autowired
	private OutboxRelayPoller outboxRelayPoller;

	@Autowired
	private OutboxRelayService outboxRelayService;

	@Autowired
	private OutboxCleanupScheduler outboxCleanupScheduler;

	@Autowired
	private CosmObjectRepository objectRepository;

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
	}

	@AfterAll
	static void stopServer() {
		FAKE_GCP.stop(0);
	}

	@BeforeEach
	void resetState() {
		jdbcClient.sql("DELETE FROM outbox_events").update();
		jdbcClient.sql("DELETE FROM objects").update();
		PUBLISHED_MESSAGES.clear();
		FAIL_PUBLISH.set(false);
		PUBLISH_ATTEMPTS.set(0);
	}

	@Test
	void publishesRawJsonWithoutDoubleEncodingAndForwardsAttributes() {
		CosmObject created = ingestionService.uploadImage(DEFAULT_SPACE_ID, "happy.png", MINIMAL_PNG);
		UUID thumbnailJobId = findJobId(created, "thumbnail_png");

		OutboxRow before = findOutboxByJobId(thumbnailJobId);
		assertEquals("pending", before.status());
		assertEquals(0, before.attemptCount());
		assertEquals(3, before.maxAttempts());
		assertNull(before.publishedAt());
		assertTrue(PUBLISHED_MESSAGES.isEmpty());

		assertEquals(1, outboxRelayPoller.pollOnce(before.nextAttemptAt().plusMillis(1)));

		OutboxRow after = findOutboxByJobId(thumbnailJobId);
		assertEquals("published", after.status());
		assertEquals(1, after.attemptCount());
		assertNotNull(after.publishedAt());
		assertNull(after.lockedUntil());
		assertNull(after.lastError());

		assertEquals(1, PUBLISHED_MESSAGES.size());
		JsonNode msg = PUBLISHED_MESSAGES.get(0);
		String decoded = new String(
				Base64.getDecoder().decode(msg.path("data").asString()),
				StandardCharsets.UTF_8);
		JsonNode payload = JSON.readTree(decoded);
		assertTrue(payload.isObject(), "Payload from JSONB must not be double-encoded as a JSON string");
		assertEquals(thumbnailJobId.toString(), payload.path("jobId").asString());
		assertEquals("thumbnail_png", payload.path("targetType").asString());

		JsonNode attrs = msg.path("attributes");
		assertEquals(before.id().toString(), attrs.path("outboxEventId").asString());
		assertEquals("conversion.job.requested", attrs.path("eventType").asString());
		assertEquals(thumbnailJobId.toString(), attrs.path("jobId").asString());
		assertEquals(DEFAULT_SPACE_ID.toString(), attrs.path("spaceId").asString());
		assertEquals(created.id().toString(), attrs.path("objectId").asString());
		assertEquals("thumbnail_png", attrs.path("targetType").asString());
	}

	@Test
	void retriesWithExponentialBackoffAndRecoversWhenPubSubReturns() {
		CosmObject created = ingestionService.uploadImage(DEFAULT_SPACE_ID, "retry.png", MINIMAL_PNG);
		UUID thumbnailJobId = findJobId(created, "thumbnail_png");
		Instant t0 = findOutboxByJobId(thumbnailJobId).nextAttemptAt().plusSeconds(1);

		FAIL_PUBLISH.set(true);
		assertEquals(0, outboxRelayPoller.pollOnce(t0));

		OutboxRow afterFirstFailure = findOutboxByJobId(thumbnailJobId);
		assertEquals("pending", afterFirstFailure.status());
		assertEquals(1, afterFirstFailure.attemptCount());
		Instant minExpectedNext = t0.plusMillis(1_000L);
		Instant maxExpectedNext = t0.plusSeconds(5);
		assertTrue(!afterFirstFailure.nextAttemptAt().isBefore(minExpectedNext),
				() -> "Expected nextAttemptAt >= " + minExpectedNext + ", got " + afterFirstFailure.nextAttemptAt());
		assertTrue(!afterFirstFailure.nextAttemptAt().isAfter(maxExpectedNext),
				() -> "Expected nextAttemptAt <= " + maxExpectedNext + ", got " + afterFirstFailure.nextAttemptAt());
		assertNull(afterFirstFailure.lockedUntil());
		assertNotNull(afterFirstFailure.lastError());
		assertEquals("pending", findObjectTypeStatus(thumbnailJobId));

		// Before backoff elapses, pollOnce must not claim the row.
		assertEquals(0, outboxRelayPoller.pollOnce(afterFirstFailure.nextAttemptAt().minusMillis(1)));
		assertEquals(1, PUBLISH_ATTEMPTS.get());

		// After backoff elapses and Pub/Sub recovers, retry succeeds.
		FAIL_PUBLISH.set(false);
		assertEquals(1, outboxRelayPoller.pollOnce(afterFirstFailure.nextAttemptAt()));
		assertEquals(2, PUBLISH_ATTEMPTS.get());

		OutboxRow recovered = findOutboxByJobId(thumbnailJobId);
		assertEquals("published", recovered.status());
		assertEquals(2, recovered.attemptCount());
		assertNull(recovered.lastError());
		assertNotNull(recovered.publishedAt());
	}

	@Test
	void marksOutboxAndPendingObjectTypeFailedAtMaxAttemptsWithoutOverwritingReady() {
		CosmObject pendingObj = ingestionService.uploadImage(DEFAULT_SPACE_ID, "exhaust.png", MINIMAL_PNG);
		UUID pendingJobId = findJobId(pendingObj, "thumbnail_png");

		CosmObject readyObj = ingestionService.uploadImage(DEFAULT_SPACE_ID, "already-ready.png", MINIMAL_PNG);
		UUID readyJobId = findJobId(readyObj, "thumbnail_png");
		objectRepository.markTypeReady(
				readyJobId, "cosm-verified-local", "s/o/thumbnail_png/j/thumbnail.png",
				"thumbnail.png", "image/png", 123L, Map.of("width", 1, "height", 1));

		Instant t0 = Instant.now().plusSeconds(1);
		FAIL_PUBLISH.set(true);

		// Attempt 1 -> backoff +1s
		assertEquals(0, outboxRelayPoller.pollOnce(t0));
		OutboxRow pendingAfter1 = findOutboxByJobId(pendingJobId);
		OutboxRow readyAfter1 = findOutboxByJobId(readyJobId);
		assertEquals("pending", pendingAfter1.status());
		assertEquals("pending", findObjectTypeStatus(pendingJobId));

		// Attempt 2 -> backoff +2s (wait until both rows are eligible)
		Instant t1 = pendingAfter1.nextAttemptAt().isAfter(readyAfter1.nextAttemptAt())
				? pendingAfter1.nextAttemptAt()
				: readyAfter1.nextAttemptAt();
		assertEquals(0, outboxRelayPoller.pollOnce(t1));
		OutboxRow pendingAfter2 = findOutboxByJobId(pendingJobId);
		OutboxRow readyAfter2 = findOutboxByJobId(readyJobId);
		assertEquals("pending", pendingAfter2.status());
		assertEquals("pending", findObjectTypeStatus(pendingJobId));

		// Attempt 3 (== max_attempts) -> terminal failed in same transaction
		Instant t2 = pendingAfter2.nextAttemptAt().isAfter(readyAfter2.nextAttemptAt())
				? pendingAfter2.nextAttemptAt()
				: readyAfter2.nextAttemptAt();
		assertEquals(0, outboxRelayPoller.pollOnce(t2));

		OutboxRow failedPendingOutbox = findOutboxByJobId(pendingJobId);
		assertEquals("failed", failedPendingOutbox.status());
		assertEquals(3, failedPendingOutbox.attemptCount());
		assertNull(failedPendingOutbox.lockedUntil());
		assertEquals("failed", findObjectTypeStatus(pendingJobId));
		assertTrue(findObjectTypeError(pendingJobId).contains("3 attempts"));

		// Already-ready object_type must not be overwritten by terminal outbox failure.
		OutboxRow failedReadyOutbox = findOutboxByJobId(readyJobId);
		assertEquals("failed", failedReadyOutbox.status());
		assertEquals("ready", findObjectTypeStatus(readyJobId));
	}

	@Test
	void reclaimsExpiredLeaseProtectsWithFencingAndFinalizesFinalAttemptCrashWithoutRepublish() {
		CosmObject created = ingestionService.uploadImage(DEFAULT_SPACE_ID, "lease.png", MINIMAL_PNG);
		UUID jobId = findJobId(created, "thumbnail_png");
		Instant t0 = Instant.now().plusSeconds(1);

		// Worker A claims attempt 1 with 60s lease.
		List<OutboxEvent.Claimed> claimA = outboxRelayService.claimNextBatch(t0, Duration.ofSeconds(60), 10);
		assertEquals(1, claimA.size());
		OutboxEvent.Claimed eventA = claimA.get(0);
		assertEquals(1, eventA.attemptCount());

		// While lease is active, Worker B sees nothing.
		assertTrue(outboxRelayService.claimNextBatch(t0.plusSeconds(30), Duration.ofSeconds(60), 10).isEmpty());

		// After lease expires, Worker B reclaims attempt 2.
		Instant tExpired = t0.plusSeconds(61);
		List<OutboxEvent.Claimed> claimB = outboxRelayService.claimNextBatch(tExpired, Duration.ofSeconds(60), 10);
		assertEquals(1, claimB.size());
		assertEquals(2, claimB.get(0).attemptCount());

		// Stale Worker A (attemptCount=1) is rejected by fencing condition.
		assertFalse(outboxRelayService.finalizePublished(eventA.id(), eventA.attemptCount(), tExpired.plusSeconds(1)));
		assertNull(outboxRelayService.finalizeFailure(eventA, "stale worker error", tExpired.plusSeconds(1), 1000, 10000));
		assertEquals("processing", findOutboxByJobId(jobId).status());
		assertEquals(2, findOutboxByJobId(jobId).attemptCount());
		assertEquals("pending", findObjectTypeStatus(jobId));

		// Simulate crash on final attempt (attempt_count = max_attempts = 3, processing, lease expired).
		jdbcClient.sql("""
						UPDATE outbox_events
						SET attempt_count = 3,
						    locked_until = :expiredAt,
						    last_error = NULL
						WHERE id = :id
						""")
				.param("expiredAt", OffsetDateTime.ofInstant(tExpired.plusSeconds(10), ZoneOffset.UTC))
				.param("id", eventA.id())
				.update();

		PUBLISH_ATTEMPTS.set(0);
		assertEquals(0, outboxRelayPoller.pollOnce(tExpired.plusSeconds(20)));
		assertEquals(0, PUBLISH_ATTEMPTS.get(), "Final-attempt crash reclaim must not republish");

		OutboxRow finalized = findOutboxByJobId(jobId);
		assertEquals("failed", finalized.status());
		assertEquals(4, finalized.attemptCount());
		assertNull(finalized.lockedUntil());
		assertTrue(finalized.lastError().contains("lease expired"));
		assertEquals("failed", findObjectTypeStatus(jobId));
	}

	@Test
	void detachesJobIdOnUpdateAndDeleteAndCleansUpOnlyExpiredPublishedRows() {
		// 1. ON UPDATE SET NULL prevents stale outbox rows from failing a re-conversion job (#43).
		CosmObject reconverted = ingestionService.uploadImage(DEFAULT_SPACE_ID, "reconvert.png", MINIMAL_PNG);
		UUID oldJobId = findJobId(reconverted, "thumbnail_png");
		UUID oldOutboxId = findOutboxByJobId(oldJobId).id();
		UUID newJobId = UUID.randomUUID();

		jdbcClient.sql("UPDATE object_types SET job_id = :newJobId WHERE job_id = :oldJobId")
				.param("newJobId", newJobId)
				.param("oldJobId", oldJobId)
				.update();

		assertNull(findOutboxById(oldOutboxId).jobId());
		FAIL_PUBLISH.set(true);
		Instant t0 = Instant.now().plusSeconds(1);
		outboxRelayPoller.pollOnce(t0);
		outboxRelayPoller.pollOnce(findOutboxById(oldOutboxId).nextAttemptAt());
		outboxRelayPoller.pollOnce(findOutboxById(oldOutboxId).nextAttemptAt());
		assertEquals("failed", findOutboxById(oldOutboxId).status());
		assertEquals("pending", findObjectTypeStatus(newJobId));

		// 2. ON DELETE SET NULL preserves outbox history when objects are deleted.
		jdbcClient.sql("DELETE FROM objects WHERE id = :id")
				.param("id", reconverted.id())
				.update();
		OutboxRow detachedHistory = findOutboxById(oldOutboxId);
		assertNotNull(detachedHistory);
		assertNull(detachedHistory.jobId());

		// 3. CTE cleanup removes only expired published rows and preserves recent published, failed, and pending rows.
		FAIL_PUBLISH.set(false);
		CosmObject expiredPublishedObj = ingestionService.uploadImage(DEFAULT_SPACE_ID, "old-pub.png", MINIMAL_PNG);
		CosmObject freshPublishedObj = ingestionService.uploadImage(DEFAULT_SPACE_ID, "new-pub.png", MINIMAL_PNG);
		CosmObject pendingObj = ingestionService.uploadImage(DEFAULT_SPACE_ID, "keep-pending.png", MINIMAL_PNG);
		UUID expiredPubOutboxId = findOutboxByJobId(findJobId(expiredPublishedObj, "thumbnail_png")).id();
		UUID freshPubOutboxId = findOutboxByJobId(findJobId(freshPublishedObj, "thumbnail_png")).id();
		UUID pendingOutboxId = findOutboxByJobId(findJobId(pendingObj, "thumbnail_png")).id();

		Instant baseNow = Instant.parse("2026-12-30T12:00:00Z");
		jdbcClient.sql("""
						UPDATE outbox_events
						SET status = 'published', published_at = :expiredAt
						WHERE id = :id
						""")
				.param("expiredAt", OffsetDateTime.ofInstant(baseNow.minus(Duration.ofHours(169)), ZoneOffset.UTC))
				.param("id", expiredPubOutboxId)
				.update();
		jdbcClient.sql("""
						UPDATE outbox_events
						SET status = 'published', published_at = :freshAt
						WHERE id = :id
						""")
				.param("freshAt", OffsetDateTime.ofInstant(baseNow.minus(Duration.ofHours(167)), ZoneOffset.UTC))
				.param("id", freshPubOutboxId)
				.update();

		int deleted = outboxCleanupScheduler.cleanupOnce(baseNow);
		assertEquals(1, deleted);
		assertFalse(outboxExists(expiredPubOutboxId));
		assertTrue(outboxExists(freshPubOutboxId));
		assertTrue(outboxExists(oldOutboxId));
		assertTrue(outboxExists(pendingOutboxId));
	}

	private UUID findJobId(CosmObject object, String typeName) {
		return object.types().stream()
				.filter(t -> typeName.equals(t.typeName()))
				.findFirst()
				.orElseThrow()
				.jobId();
	}

	private OutboxRow findOutboxByJobId(UUID jobId) {
		return jdbcClient.sql("""
						SELECT id, job_id, status, attempt_count, max_attempts, next_attempt_at,
						       locked_until, published_at, last_error
						FROM outbox_events
						WHERE job_id = :jobId
						""")
				.param("jobId", jobId)
				.query(this::mapOutboxRow)
				.single();
	}

	private OutboxRow findOutboxById(UUID id) {
		return jdbcClient.sql("""
						SELECT id, job_id, status, attempt_count, max_attempts, next_attempt_at,
						       locked_until, published_at, last_error
						FROM outbox_events
						WHERE id = :id
						""")
				.param("id", id)
				.query(this::mapOutboxRow)
				.single();
	}

	private boolean outboxExists(UUID id) {
		return jdbcClient.sql("SELECT COUNT(*) FROM outbox_events WHERE id = :id")
				.param("id", id)
				.query(Integer.class)
				.single() > 0;
	}

	private String findObjectTypeStatus(UUID jobId) {
		return jdbcClient.sql("SELECT status FROM object_types WHERE job_id = :jobId")
				.param("jobId", jobId)
				.query(String.class)
				.single();
	}

	private String findObjectTypeError(UUID jobId) {
		return jdbcClient.sql("SELECT error_message FROM object_types WHERE job_id = :jobId")
				.param("jobId", jobId)
				.query(String.class)
				.single();
	}

	private OutboxRow mapOutboxRow(java.sql.ResultSet rs, int rowNum) throws java.sql.SQLException {
		OffsetDateTime nextAttempt = rs.getObject("next_attempt_at", OffsetDateTime.class);
		OffsetDateTime lockedUntil = rs.getObject("locked_until", OffsetDateTime.class);
		OffsetDateTime publishedAt = rs.getObject("published_at", OffsetDateTime.class);
		return new OutboxRow(
				rs.getObject("id", UUID.class),
				rs.getObject("job_id", UUID.class),
				rs.getString("status"),
				rs.getInt("attempt_count"),
				rs.getInt("max_attempts"),
				nextAttempt == null ? null : nextAttempt.toInstant(),
				lockedUntil == null ? null : lockedUntil.toInstant(),
				publishedAt == null ? null : publishedAt.toInstant(),
				rs.getString("last_error")
		);
	}

	private record OutboxRow(
			UUID id,
			UUID jobId,
			String status,
			int attemptCount,
			int maxAttempts,
			Instant nextAttemptAt,
			Instant lockedUntil,
			Instant publishedAt,
			String lastError
	) {
	}

	private static HttpServer startFakeGcpServer() {
		try {
			HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
			server.createContext("/upload/storage/v1/b/", exchange -> {
				String name = extractQueryParam(exchange.getRequestURI().getRawQuery(), "name");
				exchange.getRequestBody().readAllBytes();
				sendJson(exchange, 200, "{\"name\":\"" + name + "\"}");
			});
			server.createContext("/storage/v1/b/", exchange -> {
				exchange.getRequestBody().readAllBytes();
				exchange.sendResponseHeaders(204, -1);
				exchange.close();
			});
			server.createContext("/v1/projects/cosm-local/topics/cosm-conversion-jobs:publish", exchange -> {
				PUBLISH_ATTEMPTS.incrementAndGet();
				byte[] body = exchange.getRequestBody().readAllBytes();
				if (FAIL_PUBLISH.get()) {
					sendJson(exchange, 500, "{\"error\":\"simulated publish failure\"}");
					return;
				}
				JsonNode root = JSON.readTree(body);
				for (JsonNode msg : root.path("messages")) {
					PUBLISHED_MESSAGES.add(msg);
				}
				sendJson(exchange, 200, "{\"messageIds\":[\"1\"]}");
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

}
