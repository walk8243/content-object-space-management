package xyz.walk8243.cosm.ingestion.storage;

import java.util.Optional;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * Validates the 5-segment immutable original object key format shared across
 * Ingestion API, Virus Scan Worker (Rust), and Distribution Service (Bun):
 * {@code {space_id}/{object_id}/original/{original_job_id}/{filename}}.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class ImmutableStorageKeyParser {

	public static final String TYPE_ORIGINAL = "original";
	private static final int CANONICAL_UUID_LENGTH = 36;

	public record ParsedOriginalKey(
			String objectKey,
			UUID spaceId,
			UUID objectId,
			UUID jobId,
			String filename
	) {
	}

	public static Optional<ParsedOriginalKey> parseOriginalKey(String rawKey) {
		if (rawKey == null || rawKey.isEmpty()) {
			return Optional.empty();
		}
		if (rawKey.startsWith("/") || rawKey.endsWith("/")) {
			return Optional.empty();
		}
		if (rawKey.contains("..") || rawKey.contains("\\")) {
			return Optional.empty();
		}
		for (int i = 0; i < rawKey.length(); i++) {
			char ch = rawKey.charAt(i);
			if (ch <= 0x1F || ch == 0x7F) {
				return Optional.empty();
			}
		}

		String[] segments = rawKey.split("/", -1);
		if (segments.length != 5) {
			return Optional.empty();
		}
		if (!TYPE_ORIGINAL.equals(segments[2])) {
			return Optional.empty();
		}
		if (!isLowercaseUuid(segments[0]) || !isLowercaseUuid(segments[1]) || !isLowercaseUuid(segments[3])) {
			return Optional.empty();
		}
		String filename = segments[4];
		if (filename.isEmpty() || !filename.equals(filename.strip()) || ".".equals(filename)) {
			return Optional.empty();
		}

		return Optional.of(new ParsedOriginalKey(
				rawKey,
				UUID.fromString(segments[0]),
				UUID.fromString(segments[1]),
				UUID.fromString(segments[3]),
				filename
		));
	}

	public static boolean matchesExpected(String rawKey, UUID spaceId, UUID objectId, UUID jobId) {
		if (spaceId == null || objectId == null || jobId == null) {
			return false;
		}
		return parseOriginalKey(rawKey)
				.filter(parsed -> parsed.spaceId().equals(spaceId)
						&& parsed.objectId().equals(objectId)
						&& parsed.jobId().equals(jobId))
				.isPresent();
	}

	public static boolean isLowercaseUuid(String value) {
		if (value == null || value.length() != CANONICAL_UUID_LENGTH) {
			return false;
		}
		for (int i = 0; i < CANONICAL_UUID_LENGTH; i++) {
			char ch = value.charAt(i);
			boolean hyphen = (i == 8 || i == 13 || i == 18 || i == 23);
			if (hyphen) {
				if (ch != '-') {
					return false;
				}
			}
			else if (!((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f'))) {
				return false;
			}
		}
		return true;
	}

}
