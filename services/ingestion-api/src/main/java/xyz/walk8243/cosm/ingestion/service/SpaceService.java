package xyz.walk8243.cosm.ingestion.service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import xyz.walk8243.cosm.ingestion.domain.CreateSpaceRequest;
import xyz.walk8243.cosm.ingestion.domain.Space;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.ConflictException;
import xyz.walk8243.cosm.ingestion.repository.SpaceRepository;

@Service
@RequiredArgsConstructor
public class SpaceService {

	public static final long MAX_SAFE_STORAGE_QUOTA_BYTES = 9_007_199_254_740_991L;
	public static final int MAX_SLUG_LENGTH = 64;
	public static final int MAX_NAME_LENGTH = 255;
	private static final Pattern SLUG_PATTERN = Pattern.compile("^[a-z0-9]+(?:-[a-z0-9]+)*$");

	private final SpaceRepository spaceRepository;

	public List<Space> listSpaces() {
		return spaceRepository.findAll();
	}

	@Transactional
	public Space createSpace(CreateSpaceRequest request) {
		if (request == null) {
			throw new BadRequestException("Request body must be a JSON object");
		}

		String slug = normalizeAndValidateSlug(request.slug());
		String name = normalizeAndValidateName(request.name());
		Long maxStorageBytes = validateMaxStorageBytes(request.maxStorageBytes());

		Instant now = Instant.now();
		Space space = new Space(UUID.randomUUID(), slug, name, maxStorageBytes, now, now);

		try {
			spaceRepository.insert(space);
		}
		catch (DuplicateKeyException ex) {
			throw new ConflictException("Space slug already exists: " + slug);
		}
		return space;
	}

	private static String normalizeAndValidateSlug(String rawSlug) {
		if (rawSlug == null) {
			throw new BadRequestException("slug must be a non-empty string");
		}
		String slug = rawSlug.trim();
		if (slug.isEmpty() || slug.length() > MAX_SLUG_LENGTH || !SLUG_PATTERN.matcher(slug).matches()) {
			throw new BadRequestException(
					"slug must be 1-" + MAX_SLUG_LENGTH
							+ " characters of lowercase ASCII letters, digits, and single hyphens");
		}
		return slug;
	}

	private static String normalizeAndValidateName(String rawName) {
		if (rawName == null) {
			throw new BadRequestException("name must be a non-empty string");
		}
		String name = rawName.trim();
		if (name.isEmpty() || name.length() > MAX_NAME_LENGTH) {
			throw new BadRequestException("name must be 1-" + MAX_NAME_LENGTH + " characters");
		}
		if (name.codePoints().anyMatch(Character::isISOControl)) {
			throw new BadRequestException("name must not contain control characters");
		}
		return name;
	}

	private static Long validateMaxStorageBytes(Long maxStorageBytes) {
		if (maxStorageBytes == null) {
			return null;
		}
		if (maxStorageBytes < 1L || maxStorageBytes > MAX_SAFE_STORAGE_QUOTA_BYTES) {
			throw new BadRequestException(
					"maxStorageBytes must be between 1 and " + MAX_SAFE_STORAGE_QUOTA_BYTES);
		}
		return maxStorageBytes;
	}

}
