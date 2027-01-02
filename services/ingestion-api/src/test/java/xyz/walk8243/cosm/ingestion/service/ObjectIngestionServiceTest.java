package xyz.walk8243.cosm.ingestion.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.domain.CosmObject;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionRequest;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionResponse;
import xyz.walk8243.cosm.ingestion.domain.ObjectStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.domain.OutboxEvent;
import xyz.walk8243.cosm.ingestion.domain.OutboxStatus;
import xyz.walk8243.cosm.ingestion.domain.Space;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.repository.OutboxEventRepository;
import xyz.walk8243.cosm.ingestion.repository.SpaceRepository;
import xyz.walk8243.cosm.ingestion.storage.EmulatorStorageSignedUrlSigner;
import xyz.walk8243.cosm.ingestion.storage.StorageClient;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner;

class ObjectIngestionServiceTest {

	private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final byte[] MINIMAL_PNG = new byte[] {
			(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A,
			0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52,
			0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
			0x08, 0x02, 0x00, 0x00, 0x00, (byte) 0x90, 0x77, 0x53,
			(byte) 0xDE
	};

	private final ObjectMapper objectMapper = JsonMapper.builder().build();

	private static CosmProperties testProperties() {
		return new CosmProperties(
				"cosm-local",
				new CosmProperties.StorageProperties("http://127.0.0.1:4443", "cosm-verified-local"),
				new CosmProperties.UploadProperties(1024 * 1024),
				new CosmProperties.PubSubProperties(
						"http://127.0.0.1:8085",
						"cosm-conversion-jobs",
						"cosm-conversion-results-ingestion",
						"cosm-conversion-jobs-dlq-ingestion",
						new CosmProperties.ResultsPollerProperties(false, 1000L, 10),
						new CosmProperties.JobsDlqPollerProperties(false, 2000L, 10),
						new CosmProperties.OutboxPollerProperties(false, 500L, 20, 60_000L, 7, 1_000L, 60_000L),
						CosmProperties.OutboxCleanupProperties.defaults()
				),
				new CosmProperties.CorsProperties("http://localhost:3000")
		);
	}

	@Test
	void insertsObjectTypesAndPendingOutboxEventInSingleTransaction() {
		List<String> operations = new ArrayList<>();
		AtomicReference<OutboxEvent> savedOutbox = new AtomicReference<>();
		AtomicInteger txCount = new AtomicInteger(0);

		SpaceRepository spaceRepository = new StubSpaceRepository();
		CosmObjectRepository objectRepository = new CosmObjectRepository(null, objectMapper) {
			@Override
			public void insertObjectWithTypes(CosmObject object, List<ObjectType> types) {
				operations.add("insertObjectWithTypes");
			}
		};
		OutboxEventRepository outboxEventRepository = new OutboxEventRepository(null, objectMapper) {
			@Override
			public void insert(OutboxEvent event) {
				operations.add("insertOutbox");
				savedOutbox.set(event);
			}
		};
		StorageClient storageClient = new RecordingStorageClient(operations, false);
		StorageSignedUrlSigner signer = new EmulatorStorageSignedUrlSigner(
				"cosm-quarantine-local", "http://localhost:4443", "");
		TransactionTemplate txTemplate = new TransactionTemplate(new CountingTransactionManager(txCount, operations));

		ObjectIngestionService service = new ObjectIngestionService(
				spaceRepository, objectRepository, outboxEventRepository, storageClient, signer, objectMapper, txTemplate,
				testProperties());

		CosmObject created = service.uploadImage(SPACE_ID, "sample.png", MINIMAL_PNG);
		assertEquals(1, txCount.get());
		assertEquals(List.of("uploadObject", "txBegin", "insertObjectWithTypes", "insertOutbox", "txCommit"), operations);

		OutboxEvent outbox = savedOutbox.get();
		assertNotNull(outbox);
		assertEquals(OutboxStatus.PENDING, outbox.status());
		assertEquals(ObjectIngestionService.EVENT_TYPE_CONVERSION_JOB_REQUESTED, outbox.eventType());
		assertEquals("cosm-conversion-jobs", outbox.topic());
		assertEquals(0, outbox.attemptCount());
		assertEquals(7, outbox.maxAttempts());
		assertEquals(outbox.jobId().toString(), outbox.attributes().get("jobId"));
		assertEquals(outbox.id().toString(), outbox.attributes().get("outboxEventId"));
		assertEquals(SPACE_ID.toString(), outbox.attributes().get("spaceId"));
		assertEquals(created.id().toString(), outbox.attributes().get("objectId"));
		assertEquals("thumbnail_png", outbox.attributes().get("targetType"));

		JsonNode payload = objectMapper.readTree(outbox.payload());
		assertTrue(payload.isObject());
		assertEquals(outbox.jobId().toString(), payload.path("jobId").asString());
		assertEquals("thumbnail_png", payload.path("targetType").asString());
		assertEquals(320, payload.path("params").path("maxLongEdge").asInt());
		assertEquals("png", payload.path("params").path("format").asString());
	}

	@Test
	void compensatesGcsUploadWhenDbTransactionFailsEvenIfDeleteAlsoFails() {
		RuntimeException originalDbFailure = new RuntimeException("simulated DB failure");

		// Case 1: deleteObject succeeds -> original DB failure is propagated
		List<String> deletedKeys = new ArrayList<>();
		ObjectIngestionService service = buildFailingDbService(originalDbFailure, deletedKeys, false);
		RuntimeException thrown = assertThrows(RuntimeException.class,
				() -> service.uploadImage(SPACE_ID, "sample.png", MINIMAL_PNG));
		assertSame(originalDbFailure, thrown);
		assertEquals(1, deletedKeys.size());
		assertTrue(deletedKeys.get(0).startsWith(SPACE_ID + "/"));
		assertTrue(deletedKeys.get(0).endsWith("/sample.png"));

		// Case 2: deleteObject itself throws -> original DB failure is still propagated
		List<String> failedDeleteKeys = new ArrayList<>();
		ObjectIngestionService serviceWithDeleteError = buildFailingDbService(originalDbFailure, failedDeleteKeys, true);
		RuntimeException thrown2 = assertThrows(RuntimeException.class,
				() -> serviceWithDeleteError.uploadImage(SPACE_ID, "sample.png", MINIMAL_PNG));
		assertSame(originalDbFailure, thrown2);
		assertEquals(1, failedDeleteKeys.size());
	}

	private ObjectIngestionService buildFailingDbService(
			RuntimeException dbFailure,
			List<String> deletedKeys,
			boolean failDelete
	) {
		List<String> operations = new ArrayList<>();
		SpaceRepository spaceRepository = new StubSpaceRepository();
		CosmObjectRepository objectRepository = new CosmObjectRepository(null, objectMapper) {
			@Override
			public void insertObjectWithTypes(CosmObject object, List<ObjectType> types) {
			}
		};
		OutboxEventRepository outboxEventRepository = new OutboxEventRepository(null, objectMapper) {
			@Override
			public void insert(OutboxEvent event) {
				throw dbFailure;
			}
		};
		StorageClient storageClient = new StorageClient() {
			@Override
			public void uploadObject(String bucket, String objectKey, String contentType, byte[] content) {
				operations.add("uploadObject");
			}

			@Override
			public void deleteObject(String bucket, String objectKey) {
				deletedKeys.add(objectKey);
				if (failDelete) {
					throw new RuntimeException("GCS delete failed");
				}
			}
		};
		TransactionTemplate txTemplate = new TransactionTemplate(new CountingTransactionManager(new AtomicInteger(), operations));
		StorageSignedUrlSigner signer = new EmulatorStorageSignedUrlSigner(
				"cosm-quarantine-local", "http://localhost:4443", "");
		return new ObjectIngestionService(
				spaceRepository, objectRepository, outboxEventRepository, storageClient, signer, objectMapper, txTemplate,
				testProperties());
	}

	@Test
	void createsQuarantinedUploadSessionWithoutInsertingOutboxEvent() {
		List<String> operations = new ArrayList<>();
		AtomicReference<CosmObject> savedObj = new AtomicReference<>();
		AtomicInteger outboxInserts = new AtomicInteger(0);

		SpaceRepository spaceRepository = new StubSpaceRepository();
		CosmObjectRepository objectRepository = new CosmObjectRepository(null, objectMapper) {
			@Override
			public void insertObjectWithTypes(CosmObject object, List<ObjectType> types) {
				operations.add("insertObjectWithTypes");
				savedObj.set(object);
			}
		};
		OutboxEventRepository outboxEventRepository = new OutboxEventRepository(null, objectMapper) {
			@Override
			public void insert(OutboxEvent event) {
				outboxInserts.incrementAndGet();
			}
		};
		StorageClient storageClient = new RecordingStorageClient(operations, false);
		StorageSignedUrlSigner signer = new EmulatorStorageSignedUrlSigner(
				"cosm-quarantine-local", "http://localhost:24443", "");
		TransactionTemplate txTemplate = new TransactionTemplate(
				new CountingTransactionManager(new AtomicInteger(), operations));

		ObjectIngestionService service = new ObjectIngestionService(
				spaceRepository, objectRepository, outboxEventRepository, storageClient, signer, objectMapper, txTemplate,
				testProperties());

		CreateUploadSessionResponse session = service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("photo.png", "image/png", 124_560L));

		assertEquals("quarantined", session.status());
		assertEquals("PUT", session.upload().method());
		assertTrue(session.upload().url().startsWith("http://localhost:24443/cosm-quarantine-local/"));
		assertEquals("124560,124560", session.upload().requiredHeaders().get("X-Goog-Content-Length-Range"));
		assertEquals(0, outboxInserts.get(), "Upload session must NOT insert outbox_events before scan passes");
		assertEquals(ObjectStatus.QUARANTINED, savedObj.get().status());
		assertNotNull(savedObj.get().uploadExpiresAt());
	}

	private static final class StubSpaceRepository extends SpaceRepository {
		private StubSpaceRepository() {
			super(null);
		}

		@Override
		public Optional<Space> findById(UUID id) {
			if (SPACE_ID.equals(id)) {
				Instant now = Instant.parse("2026-12-30T00:00:00Z");
				return Optional.of(new Space(SPACE_ID, "default", "Default Space", now, now));
			}
			return Optional.empty();
		}
	}

	private record RecordingStorageClient(List<String> operations, boolean failDelete) implements StorageClient {
		@Override
		public void uploadObject(String bucket, String objectKey, String contentType, byte[] content) {
			operations.add("uploadObject");
		}

		@Override
		public void deleteObject(String bucket, String objectKey) {
			operations.add("deleteObject");
			if (failDelete) {
				throw new RuntimeException("GCS delete failed");
			}
		}
	}

	private static final class CountingTransactionManager implements PlatformTransactionManager {
		private final AtomicInteger txCount;
		private final List<String> operations;

		private CountingTransactionManager(AtomicInteger txCount, List<String> operations) {
			this.txCount = txCount;
			this.operations = operations;
		}

		@Override
		public TransactionStatus getTransaction(TransactionDefinition definition) {
			txCount.incrementAndGet();
			operations.add("txBegin");
			return new SimpleTransactionStatus();
		}

		@Override
		public void commit(TransactionStatus status) {
			operations.add("txCommit");
		}

		@Override
		public void rollback(TransactionStatus status) {
			operations.add("txRollback");
		}
	}

}
