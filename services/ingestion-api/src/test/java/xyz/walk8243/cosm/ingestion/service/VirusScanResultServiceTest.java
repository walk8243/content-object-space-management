package xyz.walk8243.cosm.ingestion.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.domain.ConversionStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.pubsub.ScanResultMessage;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.repository.OutboxEventRepository;

class VirusScanResultServiceTest {

	private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final UUID OBJECT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID ORIGINAL_JOB_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID THUMB_JOB_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final String VALID_KEY = SPACE_ID + "/" + OBJECT_ID + "/original/" + ORIGINAL_JOB_ID + "/photo.png";
	private static final String VERIFIED_BUCKET = "cosm-verified-local";
	private static final String QUARANTINE_BUCKET = "cosm-quarantine-local";

	private final ObjectMapper objectMapper = JsonMapper.builder().build();

	private static CosmProperties properties() {
		return new CosmProperties(
				"cosm-local",
				new CosmProperties.StorageProperties("http://127.0.0.1:4443", VERIFIED_BUCKET),
				new CosmProperties.UploadProperties(10_485_760L),
				new CosmProperties.PubSubProperties(
						"http://127.0.0.1:8085",
						"cosm-conversion-jobs",
						"cosm-conversion-results-ingestion",
						"cosm-conversion-jobs-dlq-ingestion",
						new CosmProperties.ResultsPollerProperties(false, 1000L, 10),
						new CosmProperties.JobsDlqPollerProperties(false, 2000L, 10),
						new CosmProperties.OutboxPollerProperties(false, 500L, 20, 60_000L, 5, 1_000L, 60_000L),
						CosmProperties.OutboxCleanupProperties.defaults()
				),
				new CosmProperties.CorsProperties("http://localhost:3000")
		);
	}

	@Test
	void rejectsCleanEventWithWrongBucketOrInvalidKeyWithoutEnqueueingOutbox() {
		List<String> ops = new ArrayList<>();
		List<OutboxEvent> outbox = new ArrayList<>();
		CosmObjectRepository repo = stubRepo(ops, 1, 1, ObjectStatus.QUARANTINED);
		OutboxEventRepository outboxRepo = stubOutboxRepo(outbox);
		VirusScanResultService service = new VirusScanResultService(repo, outboxRepo, objectMapper, properties());

		service.applyScanResult(new ScanResultMessage(
				ORIGINAL_JOB_ID, SPACE_ID, OBJECT_ID, QUARANTINE_BUCKET, VALID_KEY,
				"clean", "image/png", 100L, null, null, null, Instant.now()));
		assertTrue(ops.contains("markObjectRejectedFromQuarantined"));
		assertTrue(ops.contains("markUnfinalizedTypesFailedByObjectId"));
		assertTrue(outbox.isEmpty());

		ops.clear();
		service.applyScanResult(new ScanResultMessage(
				ORIGINAL_JOB_ID, SPACE_ID, OBJECT_ID, VERIFIED_BUCKET, "bad/../key.png",
				"clean", "image/png", 100L, null, null, null, Instant.now()));
		assertTrue(ops.contains("markObjectRejectedFromQuarantined"));
		assertTrue(outbox.isEmpty());
	}

	@Test
	void revertsToRejectedAndSkipsOutboxWhenOriginalJobIdMismatchOccursAfterStep1() {
		List<String> ops = new ArrayList<>();
		List<OutboxEvent> outbox = new ArrayList<>();
		CosmObjectRepository repo = stubRepo(ops, 1, 0, ObjectStatus.QUARANTINED);
		OutboxEventRepository outboxRepo = stubOutboxRepo(outbox);
		VirusScanResultService service = new VirusScanResultService(repo, outboxRepo, objectMapper, properties());

		service.applyScanResult(new ScanResultMessage(
				ORIGINAL_JOB_ID, SPACE_ID, OBJECT_ID, VERIFIED_BUCKET, VALID_KEY,
				"clean", "image/png", 100L, null, null, null, Instant.now()));

		assertEquals(List.of(
				"markObjectActiveFromQuarantined",
				"markOriginalTypeReadyFromPending",
				"markObjectRejectedOnInconsistentClean",
				"markUnfinalizedTypesFailedByObjectId"
		), ops);
		assertTrue(outbox.isEmpty());
	}

	@Test
	void skipsOutboxOnDuplicateOrLateCleanAndEnqueuesOnValidClean() {
		List<String> ops = new ArrayList<>();
		List<OutboxEvent> outbox = new ArrayList<>();
		CosmObjectRepository dupRepo = stubRepo(ops, 0, 0, ObjectStatus.ACTIVE);
		VirusScanResultService dupService = new VirusScanResultService(dupRepo, stubOutboxRepo(outbox), objectMapper, properties());
		dupService.applyScanResult(new ScanResultMessage(
				ORIGINAL_JOB_ID, SPACE_ID, OBJECT_ID, VERIFIED_BUCKET, VALID_KEY,
				"clean", "image/png", 100L, null, null, null, Instant.now()));
		assertTrue(outbox.isEmpty());

		List<String> okOps = new ArrayList<>();
		List<OutboxEvent> okOutbox = new ArrayList<>();
		CosmObjectRepository okRepo = stubRepo(okOps, 1, 1, ObjectStatus.QUARANTINED);
		VirusScanResultService okService = new VirusScanResultService(okRepo, stubOutboxRepo(okOutbox), objectMapper, properties());
		okService.applyScanResult(new ScanResultMessage(
				ORIGINAL_JOB_ID, SPACE_ID, OBJECT_ID, VERIFIED_BUCKET, VALID_KEY,
				"clean", "image/png", 100L, null, null, null, Instant.now()));
		assertEquals(1, okOutbox.size());
		assertEquals(THUMB_JOB_ID, okOutbox.get(0).jobId());
		assertEquals(THUMB_JOB_ID.toString(), okOutbox.get(0).attributes().get("jobId"));
		assertTrue(okOutbox.get(0).payload().contains(VERIFIED_BUCKET));

		// When ScanResultMessage.contentType is null, sourceContentType must fall back to the original type (not thumbnail_png).
		List<String> jpegOps = new ArrayList<>();
		List<OutboxEvent> jpegOutbox = new ArrayList<>();
		CosmObjectRepository jpegRepo = stubRepo(jpegOps, 1, 1, ObjectStatus.QUARANTINED, "image/jpeg");
		VirusScanResultService jpegService =
				new VirusScanResultService(jpegRepo, stubOutboxRepo(jpegOutbox), objectMapper, properties());
		jpegService.applyScanResult(new ScanResultMessage(
				ORIGINAL_JOB_ID, SPACE_ID, OBJECT_ID, VERIFIED_BUCKET, VALID_KEY,
				"clean", null, 100L, null, null, null, Instant.now()));
		assertEquals(1, jpegOutbox.size());
		assertEquals("image/jpeg", objectMapper.readTree(jpegOutbox.get(0).payload()).path("sourceContentType").asString());
	}

	private CosmObjectRepository stubRepo(
			List<String> ops,
			int activeRows,
			int originalRows,
			ObjectStatus existingStatus
	) {
		return stubRepo(ops, activeRows, originalRows, existingStatus, "image/png");
	}

	private CosmObjectRepository stubRepo(
			List<String> ops,
			int activeRows,
			int originalRows,
			ObjectStatus existingStatus,
			String originalContentType
	) {
		Instant now = Instant.parse("2026-12-30T00:00:00Z");
		return new CosmObjectRepository(null, objectMapper) {
			@Override
			public Optional<ObjectType> findTypeByJobId(UUID jobId) {
				if (ORIGINAL_JOB_ID.equals(jobId)) {
					return Optional.of(new ObjectType(
							UUID.randomUUID(), OBJECT_ID, "original", ORIGINAL_JOB_ID,
							ConversionStatus.READY, VERIFIED_BUCKET, VALID_KEY, "photo.jpg",
							originalContentType, 100L, null, Map.of(), now, now
					));
				}
				return Optional.empty();
			}
			@Override
			public int markObjectActiveFromQuarantined(UUID spaceId, UUID objectId) {
				ops.add("markObjectActiveFromQuarantined");
				return activeRows;
			}

			@Override
			public Optional<ObjectStatus> findObjectStatus(UUID spaceId, UUID objectId) {
				return Optional.of(existingStatus);
			}

			@Override
			public int markOriginalTypeReadyFromPending(
					UUID objectId, UUID originalJobId, String verifiedBucket,
					String objectKey, String contentType, Long sizeBytes
			) {
				ops.add("markOriginalTypeReadyFromPending");
				return originalRows;
			}

			@Override
			public int markObjectRejectedFromQuarantined(UUID spaceId, UUID objectId) {
				ops.add("markObjectRejectedFromQuarantined");
				return 1;
			}

			@Override
			public int markObjectRejectedOnInconsistentClean(UUID spaceId, UUID objectId) {
				ops.add("markObjectRejectedOnInconsistentClean");
				return 1;
			}

			@Override
			public int markUnfinalizedTypesFailedByObjectId(UUID objectId, String errorMessage) {
				ops.add("markUnfinalizedTypesFailedByObjectId");
				return 2;
			}

			@Override
			public List<ObjectType> findPendingDerivedTypesByObjectId(UUID objectId) {
				return List.of(new ObjectType(
						UUID.randomUUID(), objectId, "thumbnail_png", THUMB_JOB_ID,
						ConversionStatus.PENDING, VERIFIED_BUCKET, null, "thumbnail.png",
						"image/png", null, null, Map.of("maxLongEdge", 320, "format", "png"), now, now
				));
			}
		};
	}

	private OutboxEventRepository stubOutboxRepo(List<OutboxEvent> inserted) {
		return new OutboxEventRepository(null, objectMapper) {
			@Override
			public void insert(OutboxEvent event) {
				inserted.add(event);
			}
		};
	}

}
