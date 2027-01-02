package xyz.walk8243.cosm.ingestion.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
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
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;
import xyz.walk8243.cosm.ingestion.domain.ConversionStatus;
import xyz.walk8243.cosm.ingestion.domain.CosmObject;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionRequest;
import xyz.walk8243.cosm.ingestion.domain.CreateUploadSessionResponse;
import xyz.walk8243.cosm.ingestion.domain.ObjectStatus;
import xyz.walk8243.cosm.ingestion.domain.ObjectType;
import xyz.walk8243.cosm.ingestion.domain.Space;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.PayloadTooLargeException;
import xyz.walk8243.cosm.ingestion.exception.ResourceNotFoundException;
import xyz.walk8243.cosm.ingestion.exception.StorageUploadException;
import xyz.walk8243.cosm.ingestion.exception.UnsupportedMediaFormatException;
import xyz.walk8243.cosm.ingestion.repository.CosmObjectRepository;
import xyz.walk8243.cosm.ingestion.repository.SpaceRepository;
import xyz.walk8243.cosm.ingestion.storage.EmulatorStorageSignedUrlSigner;
import xyz.walk8243.cosm.ingestion.storage.StorageSignedUrlSigner;

class ObjectIngestionServiceTest {

	private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
	private static final Instant FIXED_NOW = Instant.parse("2026-12-30T10:00:00Z");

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
	void createsQuarantinedUploadSessionsForSupportedFormatsAndSanitizesFilename() {
		List<String> operations = new ArrayList<>();
		AtomicReference<CosmObject> savedObj = new AtomicReference<>();
		AtomicInteger txCount = new AtomicInteger(0);

		ObjectIngestionService service = new ObjectIngestionService(
				new StubSpaceRepository(),
				new CosmObjectRepository(null, objectMapper) {
					@Override
					public void insertObjectWithTypes(CosmObject object, List<ObjectType> types) {
						operations.add("insertObjectWithTypes");
						savedObj.set(object);
					}
				},
				new EmulatorStorageSignedUrlSigner("cosm-quarantine-local", "http://localhost:24443", ""),
				new TransactionTemplate(new CountingTransactionManager(txCount, operations)),
				testProperties()
		).withClock(Clock.fixed(FIXED_NOW, ZoneOffset.UTC));

		CreateUploadSessionResponse pngSession = service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("../../photo.png", "image/png", 124_560L));

		assertEquals(1, txCount.get());
		assertEquals(List.of("txBegin", "insertObjectWithTypes", "txCommit"), operations);
		assertEquals("quarantined", pngSession.status());
		assertEquals("PUT", pngSession.upload().method());
		assertTrue(pngSession.upload().url().startsWith("http://localhost:24443/cosm-quarantine-local/"));
		assertEquals(FIXED_NOW.plusSeconds(900), pngSession.upload().expiresAt());
		assertEquals("124560,124560", pngSession.upload().requiredHeaders().get("X-Goog-Content-Length-Range"));
		assertEquals("image/png", pngSession.upload().requiredHeaders().get("Content-Type"));
		assertTrue(pngSession.objectKey().endsWith("/photo.png"));

		CosmObject persisted = savedObj.get();
		assertEquals(ObjectStatus.QUARANTINED, persisted.status());
		assertEquals(FIXED_NOW.plusSeconds(900), persisted.uploadExpiresAt());
		assertEquals(2, persisted.types().size());
		ObjectType orig = persisted.types().get(0);
		ObjectType thumb = persisted.types().get(1);
		assertEquals("original", orig.typeName());
		assertEquals(ConversionStatus.PENDING, orig.status());
		assertEquals("cosm-quarantine-local", orig.storageBucket());
		assertNotNull(orig.storageObjectKey());
		assertEquals("thumbnail_png", thumb.typeName());
		assertEquals(ConversionStatus.PENDING, thumb.status());
		assertEquals("cosm-verified-local", thumb.storageBucket());
		assertNull(thumb.storageObjectKey());

		CreateUploadSessionResponse jpegSession = service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("pic.jpeg", "image/jpeg", 1024L));
		assertEquals("image/jpeg", jpegSession.upload().requiredHeaders().get("Content-Type"));
		CreateUploadSessionResponse webpSession = service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("pic.webp", "image/webp", 2048L));
		assertEquals("image/webp", webpSession.upload().requiredHeaders().get("Content-Type"));
	}

	@Test
	void validatesUploadSessionInputsAndAvoidsDbTransactionWhenSigningFails() {
		AtomicInteger txCount = new AtomicInteger(0);
		List<String> operations = new ArrayList<>();
		StorageSignedUrlSigner failingSigner = request -> {
			throw new IllegalStateException("IAM signBlob unavailable");
		};
		ObjectIngestionService service = new ObjectIngestionService(
				new StubSpaceRepository(),
				new CosmObjectRepository(null, objectMapper) {
					@Override
					public void insertObjectWithTypes(CosmObject object, List<ObjectType> types) {
						operations.add("insertObjectWithTypes");
					}
				},
				failingSigner,
				new TransactionTemplate(new CountingTransactionManager(txCount, operations)),
				testProperties()
		);

		assertThrows(BadRequestException.class, () -> service.createUploadSession(SPACE_ID, null));
		assertThrows(ResourceNotFoundException.class, () -> service.createUploadSession(
				UUID.fromString("99999999-9999-9999-9999-999999999999"),
				new CreateUploadSessionRequest("a.png", "image/png", 100L)));
		assertThrows(BadRequestException.class, () -> service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("a.png", "image/png", 0L)));
		assertThrows(PayloadTooLargeException.class, () -> service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("a.png", "image/png", 1024L * 1024L + 1L)));
		assertThrows(UnsupportedMediaFormatException.class, () -> service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("a.html", "text/html", 100L)));
		assertThrows(BadRequestException.class, () -> service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("a.jpg", "image/png", 100L)));
		assertThrows(StorageUploadException.class, () -> service.createUploadSession(
				SPACE_ID, new CreateUploadSessionRequest("a.png", "image/png", 100L)));
		assertEquals(0, txCount.get(), "No DB transaction should start when validation or signing fails");
		assertTrue(operations.isEmpty());
	}

	private static final class StubSpaceRepository extends SpaceRepository {
		private StubSpaceRepository() {
			super(null);
		}

		@Override
		public Optional<Space> findById(UUID id) {
			if (SPACE_ID.equals(id)) {
				return Optional.of(new Space(SPACE_ID, "default", "Default Space", FIXED_NOW, FIXED_NOW));
			}
			return Optional.empty();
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
