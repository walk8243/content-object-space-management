package xyz.walk8243.cosm.ingestion.service;

import java.util.Locale;
import java.util.regex.Pattern;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.PayloadTooLargeException;
import xyz.walk8243.cosm.ingestion.exception.UnsupportedMediaFormatException;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class ImageFormatDetector {

	private static final byte[] PNG_SIGNATURE = new byte[] {
			(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A
	};
	private static final byte[] RIFF_SIGNATURE = new byte[] { 'R', 'I', 'F', 'F' };
	private static final byte[] WEBP_SIGNATURE = new byte[] { 'W', 'E', 'B', 'P' };
	private static final Pattern UNSAFE_FILENAME_CHARS = Pattern.compile("[^a-zA-Z0-9._-]");
	private static final Pattern MULTIPLE_UNDERSCORES = Pattern.compile("_+");
	private static final Pattern MULTIPLE_DOTS = Pattern.compile("\\.+");
	private static final Pattern VALID_EXTENSION = Pattern.compile("^[a-zA-Z0-9]{1,10}$");
	private static final int MAX_FILENAME_LENGTH = 128;

	@RequiredArgsConstructor
	public enum ImageFormat {
		JPEG("image/jpeg", "jpg"),
		PNG("image/png", "png"),
		WEBP("image/webp", "webp");

		private final String contentType;
		private final String extension;

		public String contentType() {
			return contentType;
		}

		public String extension() {
			return extension;
		}
	}

	public static ImageFormat detect(byte[] content, long maxSizeBytes) {
		if (content == null || content.length == 0) {
			throw new BadRequestException("Uploaded file must not be empty");
		}
		if (content.length > maxSizeBytes) {
			throw new PayloadTooLargeException(
					"Uploaded file exceeds maximum allowed size of " + maxSizeBytes + " bytes");
		}
		if (startsWith(content, PNG_SIGNATURE, 0)) {
			return ImageFormat.PNG;
		}
		if (content.length >= 3
				&& (content[0] & 0xFF) == 0xFF
				&& (content[1] & 0xFF) == 0xD8
				&& (content[2] & 0xFF) == 0xFF) {
			return ImageFormat.JPEG;
		}
		if (content.length >= 12
				&& startsWith(content, RIFF_SIGNATURE, 0)
				&& startsWith(content, WEBP_SIGNATURE, 8)) {
			return ImageFormat.WEBP;
		}
		throw new UnsupportedMediaFormatException("Only JPEG, PNG, and WebP images are supported");
	}

	public static ImageFormat fromDeclaredContentType(String rawContentType) {
		if (rawContentType == null || rawContentType.isBlank()) {
			throw new BadRequestException("contentType must be a non-empty string");
		}
		String essence = rawContentType.split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
		if (essence.isEmpty()) {
			throw new BadRequestException("contentType must be a non-empty string");
		}
		return switch (essence) {
			case "image/jpeg" -> ImageFormat.JPEG;
			case "image/png" -> ImageFormat.PNG;
			case "image/webp" -> ImageFormat.WEBP;
			default -> throw new UnsupportedMediaFormatException(
					"Only image/jpeg, image/png, and image/webp content types are supported");
		};
	}

	public static String validateAndSanitizeSessionFilename(String rawFilename, ImageFormat format) {
		if (rawFilename == null || rawFilename.isBlank()) {
			throw new BadRequestException("filename must be a non-empty string");
		}
		if (rawFilename.codePoints().anyMatch(Character::isISOControl)) {
			throw new BadRequestException("filename must not contain control characters");
		}

		String base = rawFilename.replace('\\', '/');
		int lastSlash = base.lastIndexOf('/');
		if (lastSlash >= 0) {
			base = base.substring(lastSlash + 1);
		}
		base = base.trim();
		while (base.startsWith(".")) {
			base = base.substring(1);
		}
		while (base.endsWith(".")) {
			base = base.substring(0, base.length() - 1);
		}
		if (base.isBlank()) {
			throw new BadRequestException("filename must contain a valid basename");
		}

		int lastDot = base.lastIndexOf('.');
		if (lastDot > 0) {
			String rawExt = base.substring(lastDot + 1);
			if (!VALID_EXTENSION.matcher(rawExt).matches()) {
				throw new BadRequestException("filename has an invalid extension");
			}
			String lowerExt = rawExt.toLowerCase(Locale.ROOT);
			boolean matches = switch (format) {
				case JPEG -> "jpg".equals(lowerExt) || "jpeg".equals(lowerExt);
				case PNG -> "png".equals(lowerExt);
				case WEBP -> "webp".equals(lowerExt);
			};
			if (!matches) {
				throw new BadRequestException(
						"filename extension '." + lowerExt + "' does not match contentType '" + format.contentType() + "'");
			}
		}

		return sanitizeFilename(base, format);
	}

	public static String sanitizeFilename(String rawFilename, ImageFormat format) {
		String fallback = "original." + format.extension();
		if (rawFilename == null || rawFilename.isBlank()) {
			return fallback;
		}

		// Strip directory segments from both POSIX and Windows style paths.
		String base = rawFilename.replace('\\', '/');
		int lastSlash = base.lastIndexOf('/');
		if (lastSlash >= 0) {
			base = base.substring(lastSlash + 1);
		}
		base = base.trim();
		while (base.startsWith(".")) {
			base = base.substring(1);
		}
		while (base.endsWith(".")) {
			base = base.substring(0, base.length() - 1);
		}
		if (base.isBlank()) {
			return fallback;
		}

		int lastDot = base.lastIndexOf('.');
		String rawStem = lastDot > 0 ? base.substring(0, lastDot) : base;
		String rawExt = lastDot > 0 ? base.substring(lastDot + 1) : "";

		String ext;
		if (VALID_EXTENSION.matcher(rawExt).matches()) {
			ext = rawExt.toLowerCase(Locale.ROOT);
		}
		else {
			if (!rawExt.isEmpty()) {
				rawStem = base;
			}
			ext = format.extension();
		}

		String stem = cleanStem(rawStem);
		if (stem.isEmpty()) {
			return "original." + ext;
		}

		int maxStemLength = MAX_FILENAME_LENGTH - 1 - ext.length();
		if (stem.length() > maxStemLength) {
			stem = cleanStem(stem.substring(0, maxStemLength));
			if (stem.isEmpty()) {
				return "original." + ext;
			}
		}

		return stem + "." + ext;
	}

	private static String cleanStem(String rawStem) {
		String cleaned = UNSAFE_FILENAME_CHARS.matcher(rawStem).replaceAll("_");
		cleaned = MULTIPLE_UNDERSCORES.matcher(cleaned).replaceAll("_");
		cleaned = MULTIPLE_DOTS.matcher(cleaned).replaceAll(".");
		int start = 0;
		int end = cleaned.length();
		while (start < end && (cleaned.charAt(start) == '.' || cleaned.charAt(start) == '_')) {
			start++;
		}
		while (end > start && (cleaned.charAt(end - 1) == '.' || cleaned.charAt(end - 1) == '_')) {
			end--;
		}
		return cleaned.substring(start, end);
	}

	private static boolean startsWith(byte[] content, byte[] prefix, int offset) {
		if (content.length < offset + prefix.length) {
			return false;
		}
		for (int i = 0; i < prefix.length; i++) {
			if (content[offset + i] != prefix[i]) {
				return false;
			}
		}
		return true;
	}

}
