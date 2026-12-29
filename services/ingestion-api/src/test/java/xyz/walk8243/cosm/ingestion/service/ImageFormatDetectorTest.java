package xyz.walk8243.cosm.ingestion.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import xyz.walk8243.cosm.ingestion.exception.BadRequestException;
import xyz.walk8243.cosm.ingestion.exception.PayloadTooLargeException;
import xyz.walk8243.cosm.ingestion.exception.UnsupportedMediaFormatException;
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
	void rejectsEmptyOversizedTruncatedAndUnsupportedContent() {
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

		// Truncated signatures and non-WebP RIFF containers (WAV)
		byte[] truncatedJpeg = new byte[] { (byte) 0xFF, (byte) 0xD8 };
		assertThrows(UnsupportedMediaFormatException.class, () -> ImageFormatDetector.detect(truncatedJpeg, MAX_SIZE));

		byte[] truncatedPng = new byte[] { (byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A };
		assertThrows(UnsupportedMediaFormatException.class, () -> ImageFormatDetector.detect(truncatedPng, MAX_SIZE));

		byte[] riffWav = new byte[] { 'R', 'I', 'F', 'F', 0x24, 0x00, 0x00, 0x00, 'W', 'A', 'V', 'E' };
		assertThrows(UnsupportedMediaFormatException.class, () -> ImageFormatDetector.detect(riffWav, MAX_SIZE));
	}

	@Test
	void sanitizesFilenamesIncludingPathTraversalDotsUnicodeAndControlChars() {
		assertEquals("passwd.png", ImageFormatDetector.sanitizeFilename("../../etc/passwd", ImageFormat.PNG));
		assertEquals("photo.jpg", ImageFormatDetector.sanitizeFilename("C:\\Users\\demo\\photo.jpg", ImageFormat.JPEG));
		assertEquals("my_cat_pic.png", ImageFormatDetector.sanitizeFilename("my cat pic!.png", ImageFormat.PNG));
		assertEquals("hidden.webp", ImageFormatDetector.sanitizeFilename("...hidden.webp", ImageFormat.WEBP));
		assertEquals("foo.png", ImageFormatDetector.sanitizeFilename("foo.", ImageFormat.PNG));
		assertEquals("foo.png", ImageFormatDetector.sanitizeFilename("foo...", ImageFormat.PNG));
		assertEquals("foo.bar.png", ImageFormatDetector.sanitizeFilename("foo..bar...png", ImageFormat.PNG));
		assertEquals("original.png", ImageFormatDetector.sanitizeFilename("...", ImageFormat.PNG));
		assertEquals("original.png", ImageFormatDetector.sanitizeFilename("猫の写真.png", ImageFormat.PNG));
		assertEquals("original.jpeg", ImageFormatDetector.sanitizeFilename("テスト画像.JPEG", ImageFormat.JPEG));
		assertEquals("PHOTO.png", ImageFormatDetector.sanitizeFilename("PHOTO.PNG", ImageFormat.PNG));
		assertEquals("bad_name.png", ImageFormatDetector.sanitizeFilename("bad\u0000name\r\n.png", ImageFormat.PNG));
		assertEquals("original.png", ImageFormatDetector.sanitizeFilename("   ", ImageFormat.PNG));
		assertEquals("original.jpg", ImageFormatDetector.sanitizeFilename(null, ImageFormat.JPEG));
	}

	@Test
	void truncatesVeryLongFilenamesAndOverlongExtensionsWithinLimit() {
		String longStem = "a".repeat(200) + ".png";
		String sanitizedStem = ImageFormatDetector.sanitizeFilename(longStem, ImageFormat.PNG);
		assertEquals(128, sanitizedStem.length());
		assertTrue(sanitizedStem.endsWith(".png"));

		String longWithoutExtension = "a".repeat(200);
		String sanitizedNoExt = ImageFormatDetector.sanitizeFilename(longWithoutExtension, ImageFormat.PNG);
		assertEquals(128, sanitizedNoExt.length());
		assertTrue(sanitizedNoExt.endsWith(".png"));

		String overlongExtension = "a." + "x".repeat(300);
		String sanitizedOverlongExt = ImageFormatDetector.sanitizeFilename(overlongExtension, ImageFormat.PNG);
		assertTrue(sanitizedOverlongExt.length() <= 128);
		assertTrue(sanitizedOverlongExt.endsWith(".png"));
		assertFalse(sanitizedOverlongExt.contains(".."));
	}

}
