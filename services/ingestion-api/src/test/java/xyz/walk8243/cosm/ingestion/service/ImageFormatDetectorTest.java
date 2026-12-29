package xyz.walk8243.cosm.ingestion.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import xyz.walk8243.cosm.ingestion.service.ImageFormatDetector.ImageFormat;

class ImageFormatDetectorTest {

	private static final long MAX_SIZE = 1024;

	@Test
	void detectsPngJpegAndWebpByMagicBytes() {
		byte[] png = new byte[] { (byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00 };
		byte[] jpeg = new byte[] { (byte) 0xFF, (byte) 0xD8, (byte) 0xFF, (byte) 0xE0, 0x00 };
		byte[] webp = new byte[] { 'R', 'I', 'F', 'F', 0x01, 0x00, 0x00, 0x00, 'W', 'E', 'B', 'P', 0x00 };

		assertEquals(ImageFormat.PNG, ImageFormatDetector.detect(png, MAX_SIZE));
		assertEquals(ImageFormat.JPEG, ImageFormatDetector.detect(jpeg, MAX_SIZE));
		assertEquals(ImageFormat.WEBP, ImageFormatDetector.detect(webp, MAX_SIZE));
	}

	@Test
	void rejectsEmptyOversizedAndUnsupportedContent() {
		assertThrows(BadRequestException.class, () -> ImageFormatDetector.detect(new byte[0], MAX_SIZE));
		assertThrows(BadRequestException.class, () -> ImageFormatDetector.detect(null, MAX_SIZE));

		byte[] oversized = new byte[1025];
		oversized[0] = (byte) 0xFF;
		oversized[1] = (byte) 0xD8;
		oversized[2] = (byte) 0xFF;
		assertThrows(PayloadTooLargeException.class, () -> ImageFormatDetector.detect(oversized, MAX_SIZE));

		byte[] gif = "GIF89a......".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
		assertThrows(UnsupportedMediaFormatException.class, () -> ImageFormatDetector.detect(gif, MAX_SIZE));

		byte[] fakePng = "not actually a png".getBytes(java.nio.charset.StandardCharsets.UTF_8);
		assertThrows(UnsupportedMediaFormatException.class, () -> ImageFormatDetector.detect(fakePng, MAX_SIZE));
	}

	@Test
	void sanitizesFilenamesIncludingPathTraversalAndSpecialChars() {
		assertEquals("passwd.png", ImageFormatDetector.sanitizeFilename("../../etc/passwd", ImageFormat.PNG));
		assertEquals("photo.jpg", ImageFormatDetector.sanitizeFilename("C:\\Users\\demo\\photo.jpg", ImageFormat.JPEG));
		assertEquals("my_cat_pic.png", ImageFormatDetector.sanitizeFilename("my cat pic!.png", ImageFormat.PNG));
		assertEquals("hidden.webp", ImageFormatDetector.sanitizeFilename("...hidden.webp", ImageFormat.WEBP));
		assertEquals("original.png", ImageFormatDetector.sanitizeFilename("   ", ImageFormat.PNG));
		assertEquals("original.jpg", ImageFormatDetector.sanitizeFilename(null, ImageFormat.JPEG));
	}

	@Test
	void truncatesVeryLongFilenamesWhilePreservingExtension() {
		String longName = "a".repeat(200) + ".png";
		String sanitized = ImageFormatDetector.sanitizeFilename(longName, ImageFormat.PNG);
		assertEquals(128, sanitized.length());
		assertEquals(true, sanitized.endsWith(".png"));
	}

}
