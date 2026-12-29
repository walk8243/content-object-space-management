package xyz.walk8243.cosm.ingestion.service;

import java.util.Locale;
import java.util.regex.Pattern;

public final class ImageFormatDetector {

	private static final byte[] PNG_SIGNATURE = new byte[] {
			(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A
	};
	private static final byte[] RIFF_SIGNATURE = new byte[] { 'R', 'I', 'F', 'F' };
	private static final byte[] WEBP_SIGNATURE = new byte[] { 'W', 'E', 'B', 'P' };
	private static final Pattern UNSAFE_FILENAME_CHARS = Pattern.compile("[^a-zA-Z0-9._-]");
	private static final Pattern MULTIPLE_UNDERSCORES = Pattern.compile("_+");
	private static final int MAX_FILENAME_LENGTH = 128;

	private ImageFormatDetector() {
	}

	public enum ImageFormat {
		JPEG("image/jpeg", "jpg"),
		PNG("image/png", "png"),
		WEBP("image/webp", "webp");

		private final String contentType;
		private final String extension;

		ImageFormat(String contentType, String extension) {
			this.contentType = contentType;
			this.extension = extension;
		}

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

		String cleaned = UNSAFE_FILENAME_CHARS.matcher(base.trim()).replaceAll("_");
		cleaned = MULTIPLE_UNDERSCORES.matcher(cleaned).replaceAll("_");
		while (cleaned.startsWith(".") || cleaned.startsWith("_")) {
			cleaned = cleaned.substring(1);
		}
		while (cleaned.endsWith("_")) {
			cleaned = cleaned.substring(0, cleaned.length() - 1);
		}
		int lastDot = cleaned.lastIndexOf('.');
		if (lastDot > 0) {
			String stem = cleaned.substring(0, lastDot);
			String ext = cleaned.substring(lastDot);
			while (stem.endsWith("_")) {
				stem = stem.substring(0, stem.length() - 1);
			}
			cleaned = stem.isBlank() ? ext.substring(1) : stem + ext;
		}
		if (cleaned.isBlank()) {
			return fallback;
		}

		if (cleaned.length() > MAX_FILENAME_LENGTH) {
			int dotIndex = cleaned.lastIndexOf('.');
			if (dotIndex > 0 && dotIndex < cleaned.length() - 1) {
				String ext = cleaned.substring(dotIndex).toLowerCase(Locale.ROOT);
				int stemMax = Math.max(1, MAX_FILENAME_LENGTH - ext.length());
				cleaned = cleaned.substring(0, Math.min(dotIndex, stemMax)) + ext;
			}
			else {
				cleaned = cleaned.substring(0, MAX_FILENAME_LENGTH);
			}
		}

		if (!cleaned.contains(".")) {
			return cleaned + "." + format.extension();
		}
		return cleaned;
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
