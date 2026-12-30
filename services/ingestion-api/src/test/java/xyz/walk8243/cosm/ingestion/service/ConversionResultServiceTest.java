package xyz.walk8243.cosm.ingestion.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import xyz.walk8243.cosm.ingestion.domain.ConversionStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.pubsub.ConversionResultMessage;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;

class ConversionResultServiceTest {

	private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final UUID OBJECT_ID = UUID.fromString("00000000-0000-0000-0000-000000000010");
	private static final UUID JOB_ID = UUID.fromString("00000000-0000-0000-0000-000000000100");
	private static final Instant NOW = Instant.parse("2026-12-31T00:00:00Z");

	@Test
	void transitionsPendingToProcessingAndIgnoresDuplicateProcessing() {
		List<String> calls = new ArrayList<>();
		StubObjectRepository repo = new StubObjectRepository(typeWithStatus(ConversionStatus.PENDING), calls, 1);
		ConversionResultService service = new ConversionResultService(repo);

		service.applyResult(event("processing", null, null));
		assertEquals(List.of("markTypeProcessing"), calls);

		calls.clear();
		repo.setExisting(typeWithStatus(ConversionStatus.PROCESSING));
		repo.setProcessingUpdatedRows(0);
		service.applyResult(event("processing", null, null));
		assertEquals(List.of("markTypeProcessing"), calls);
	}

	@Test
	void transitionsProcessingToReadyOrFailed() {
		List<String> calls = new ArrayList<>();
		StubObjectRepository repo = new StubObjectRepository(typeWithStatus(ConversionStatus.PROCESSING), calls, 0);
		ConversionResultService service = new ConversionResultService(repo);

		service.applyResult(event("ready", "s/o/thumbnail_png/j/thumbnail.png", null));
		assertEquals(List.of("markTypeReady"), calls);

		calls.clear();
		service.applyResult(event("failed", null, "boom"));
		assertEquals(List.of("markTypeFailed"), calls);
	}

	@Test
	void ignoresDelayedProcessingWhenJobIsAlreadyTerminal() {
		List<String> calls = new ArrayList<>();
		StubObjectRepository repo = new StubObjectRepository(typeWithStatus(ConversionStatus.READY), calls, 0);
		ConversionResultService service = new ConversionResultService(repo);

		service.applyResult(event("processing", null, null));
		assertEquals(List.of(), calls);

		repo.setExisting(typeWithStatus(ConversionStatus.FAILED));
		service.applyResult(event("processing", null, null));
		assertEquals(List.of(), calls);
	}

	private static ObjectType typeWithStatus(ConversionStatus status) {
		return new ObjectType(
				UUID.randomUUID(),
				OBJECT_ID,
				"thumbnail_png",
				JOB_ID,
				status,
				"cosm-verified-local",
				status == ConversionStatus.READY ? "s/o/thumbnail_png/j/thumbnail.png" : null,
				"thumbnail.png",
				"image/png",
				status == ConversionStatus.READY ? 123L : null,
				status == ConversionStatus.FAILED ? "previous error" : null,
				Map.of(),
				NOW,
				NOW
		);
	}

	private static ConversionResultMessage event(String status, String outputKey, String errorMessage) {
		return new ConversionResultMessage(
				JOB_ID,
				SPACE_ID,
				OBJECT_ID,
				"thumbnail_png",
				status,
				"cosm-verified-local",
				outputKey,
				"thumbnail.png",
				"image/png",
				123L,
				320,
				240,
				errorMessage,
				NOW
		);
	}

	private static final class StubObjectRepository extends CosmObjectRepository {

		private ObjectType existing;
		private final List<String> calls;
		private int processingUpdatedRows;

		private StubObjectRepository(ObjectType existing, List<String> calls, int processingUpdatedRows) {
			super(null, null);
			this.existing = existing;
			this.calls = calls;
			this.processingUpdatedRows = processingUpdatedRows;
		}

		void setExisting(ObjectType existing) {
			this.existing = existing;
		}

		void setProcessingUpdatedRows(int processingUpdatedRows) {
			this.processingUpdatedRows = processingUpdatedRows;
		}

		@Override
		public Optional<ObjectType> findTypeByJobId(UUID jobId) {
			return JOB_ID.equals(jobId) ? Optional.of(existing) : Optional.empty();
		}

		@Override
		public int markTypeProcessing(UUID jobId) {
			calls.add("markTypeProcessing");
			return processingUpdatedRows;
		}

		@Override
		public int markTypeReady(
				UUID jobId,
				String storageBucket,
				String storageObjectKey,
				String filename,
				String contentType,
				Long sizeBytes,
				Map<String, Object> metadata
		) {
			calls.add("markTypeReady");
			return 1;
		}

		@Override
		public int markTypeFailed(UUID jobId, String errorMessage) {
			calls.add("markTypeFailed");
			return 1;
		}

	}

}
