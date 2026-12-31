package xyz.walk8243.cosm.ingestion.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import xyz.walk8243.cosm.ingestion.domain.CreateSpaceRequest;
import xyz.walk8243.cosm.ingestion.domain.Space;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.ConflictException;
import xyz.walk8243.cosm.ingestion.repository.SpaceRepository;

class SpaceServiceTest {

	private static final ObjectMapper JSON = JsonMapper.builder().build();

	@Test
	void parsesValidCreateSpaceRequestsFromJson() {
		CreateSpaceRequest omittedQuota = CreateSpaceRequest.fromJson(
				JSON.readTree("{\"slug\":\"marketing\",\"name\":\"Marketing\"}"));
		assertEquals("marketing", omittedQuota.slug());
		assertEquals("Marketing", omittedQuota.name());
		assertNull(omittedQuota.maxStorageBytes());

		CreateSpaceRequest nullQuota = CreateSpaceRequest.fromJson(
				JSON.readTree("{\"slug\":\"design\",\"name\":\"Design\",\"maxStorageBytes\":null}"));
		assertEquals("design", nullQuota.slug());
		assertEquals("Design", nullQuota.name());
		assertNull(nullQuota.maxStorageBytes());

		CreateSpaceRequest numericQuota = CreateSpaceRequest.fromJson(
				JSON.readTree("{\"slug\":\"video\",\"name\":\"Video\",\"maxStorageBytes\":5368709120}"));
		assertEquals("video", numericQuota.slug());
		assertEquals("Video", numericQuota.name());
		assertEquals(5_368_709_120L, numericQuota.maxStorageBytes());
	}

	@Test
	void rejectsMalformedCreateSpaceJsonPayloads() {
		assertThrows(BadRequestException.class, () -> CreateSpaceRequest.fromJson(null));
		List<String> invalidPayloads = List.of(
				"[]",
				"\"text\"",
				"{\"name\":\"Missing Slug\"}",
				"{\"slug\":123,\"name\":\"Numeric Slug\"}",
				"{\"slug\":null,\"name\":\"Null Slug\"}",
				"{\"slug\":\"ok\"}",
				"{\"slug\":\"ok\",\"name\":true}",
				"{\"slug\":\"ok\",\"name\":null}",
				"{\"slug\":\"ok\",\"name\":\"Float\",\"maxStorageBytes\":12.5}",
				"{\"slug\":\"ok\",\"name\":\"FloatZero\",\"maxStorageBytes\":1.0}",
				"{\"slug\":\"ok\",\"name\":\"Scientific\",\"maxStorageBytes\":1e3}",
				"{\"slug\":\"ok\",\"name\":\"String\",\"maxStorageBytes\":\"100\"}",
				"{\"slug\":\"ok\",\"name\":\"Boolean\",\"maxStorageBytes\":true}",
				"{\"slug\":\"ok\",\"name\":\"Overflow\",\"maxStorageBytes\":9223372036854775808}"
		);

		for (String payload : invalidPayloads) {
			assertThrows(BadRequestException.class,
					() -> CreateSpaceRequest.fromJson(JSON.readTree(payload)),
					() -> "Expected BadRequestException for payload: " + payload);
		}
	}

	@Test
	void createsSpaceWithTrimmedFieldsAndBoundaryValues() {
		AtomicReference<Space> inserted = new AtomicReference<>();
		SpaceService service = new SpaceService(new RecordingSpaceRepository(inserted, false));

		Space trimmedUnlimited = service.createSpace(new CreateSpaceRequest("  my-space-1  ", "  My Space  ", null));
		assertNotNull(trimmedUnlimited.id());
		assertEquals("my-space-1", trimmedUnlimited.slug());
		assertEquals("My Space", trimmedUnlimited.name());
		assertNull(trimmedUnlimited.maxStorageBytes());
		assertEquals(trimmedUnlimited, inserted.get());

		String maxSlug = "a".repeat(SpaceService.MAX_SLUG_LENGTH);
		String maxName = "N".repeat(SpaceService.MAX_NAME_LENGTH);
		Space maxBoundary = service.createSpace(
				new CreateSpaceRequest(maxSlug, maxName, SpaceService.MAX_SAFE_STORAGE_QUOTA_BYTES));
		assertEquals(maxSlug, maxBoundary.slug());
		assertEquals(maxName, maxBoundary.name());
		assertEquals(SpaceService.MAX_SAFE_STORAGE_QUOTA_BYTES, maxBoundary.maxStorageBytes());

		Space minQuota = service.createSpace(new CreateSpaceRequest("s", "S", 1L));
		assertEquals(1L, minQuota.maxStorageBytes());
	}

	@Test
	void rejectsInvalidSlugsNamesAndQuotas() {
		SpaceService service = new SpaceService(new RecordingSpaceRepository(new AtomicReference<>(), false));

		assertThrows(BadRequestException.class, () -> service.createSpace(null));

		List<String> invalidSlugs = List.of(
				"",
				"   ",
				"UPPER",
				"under_score",
				"-leading",
				"trailing-",
				"double--hyphen",
				"has space",
				"日本語",
				"a".repeat(SpaceService.MAX_SLUG_LENGTH + 1)
		);
		for (String slug : invalidSlugs) {
			assertThrows(BadRequestException.class,
					() -> service.createSpace(new CreateSpaceRequest(slug, "Valid Name", null)),
					() -> "Expected BadRequestException for slug: " + slug);
		}
		assertThrows(BadRequestException.class,
				() -> service.createSpace(new CreateSpaceRequest(null, "Valid Name", null)));

		List<String> invalidNames = List.of(
				"",
				"   ",
				"line\nbreak",
				"tab\tchar",
				"null\0char",
				"N".repeat(SpaceService.MAX_NAME_LENGTH + 1)
		);
		for (String name : invalidNames) {
			assertThrows(BadRequestException.class,
					() -> service.createSpace(new CreateSpaceRequest("valid-slug", name, null)),
					() -> "Expected BadRequestException for name: " + name);
		}
		assertThrows(BadRequestException.class,
				() -> service.createSpace(new CreateSpaceRequest("valid-slug", null, null)));

		List<Long> invalidQuotas = List.of(
				0L,
				-1L,
				SpaceService.MAX_SAFE_STORAGE_QUOTA_BYTES + 1L
		);
		for (Long quota : invalidQuotas) {
			assertThrows(BadRequestException.class,
					() -> service.createSpace(new CreateSpaceRequest("valid-slug", "Valid Name", quota)),
					() -> "Expected BadRequestException for maxStorageBytes: " + quota);
		}
	}

	@Test
	void mapsDuplicateKeyExceptionToConflictException() {
		SpaceService service = new SpaceService(new RecordingSpaceRepository(new AtomicReference<>(), true));

		ConflictException ex = assertThrows(ConflictException.class,
				() -> service.createSpace(new CreateSpaceRequest("dup-slug", "Duplicate", null)));
		assertTrue(ex.getMessage().contains("dup-slug"));
	}

	private static final class RecordingSpaceRepository extends SpaceRepository {

		private final AtomicReference<Space> inserted;
		private final boolean throwDuplicate;

		private RecordingSpaceRepository(AtomicReference<Space> inserted, boolean throwDuplicate) {
			super(null);
			this.inserted = inserted;
			this.throwDuplicate = throwDuplicate;
		}

		@Override
		public void insert(Space space) {
			if (throwDuplicate) {
				throw new DuplicateKeyException("duplicate key value violates unique constraint");
			}
			inserted.set(space);
		}

	}

}
