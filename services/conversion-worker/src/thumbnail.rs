use std::error::Error;
use std::fmt;
use std::io::Cursor;

use image::imageops::FilterType;
use image::metadata::Orientation;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits};

pub const DEFAULT_MAX_LONG_EDGE: u32 = 320;
pub const MAX_ALLOWED_LONG_EDGE: u32 = 4096;
const MAX_DECODE_ALLOC_BYTES: u64 = 256 * 1024 * 1024;
const MAX_IMAGE_DIMENSION: u32 = 16_384;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedThumbnail {
    pub png_bytes: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThumbnailError {
    EmptyInput,
    InvalidMaxLongEdge(u32),
    UnsupportedFormat(String),
    DecodeFailed(String),
    EncodeFailed(String),
}

impl fmt::Display for ThumbnailError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "input image bytes are empty"),
            Self::InvalidMaxLongEdge(v) => {
                write!(
                    f,
                    "maxLongEdge must be between 1 and {MAX_ALLOWED_LONG_EDGE}, got {v}"
                )
            }
            Self::UnsupportedFormat(detail) => {
                write!(f, "unsupported image format: {detail}")
            }
            Self::DecodeFailed(detail) => write!(f, "failed to decode image: {detail}"),
            Self::EncodeFailed(detail) => write!(f, "failed to encode thumbnail PNG: {detail}"),
        }
    }
}

impl Error for ThumbnailError {}

pub fn generate_thumbnail_png(
    input_bytes: &[u8],
    max_long_edge: u32,
) -> Result<GeneratedThumbnail, ThumbnailError> {
    if input_bytes.is_empty() {
        return Err(ThumbnailError::EmptyInput);
    }
    if max_long_edge == 0 || max_long_edge > MAX_ALLOWED_LONG_EDGE {
        return Err(ThumbnailError::InvalidMaxLongEdge(max_long_edge));
    }

    let mut reader = ImageReader::new(Cursor::new(input_bytes))
        .with_guessed_format()
        .map_err(|err| ThumbnailError::DecodeFailed(err.to_string()))?;

    match reader.format() {
        Some(ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP) => {}
        Some(other) => {
            return Err(ThumbnailError::UnsupportedFormat(format!("{other:?}")));
        }
        None => {
            return Err(ThumbnailError::UnsupportedFormat(
                "unrecognized magic bytes".to_owned(),
            ));
        }
    }

    let mut limits = Limits::default();
    limits.max_alloc = Some(MAX_DECODE_ALLOC_BYTES);
    limits.max_image_width = Some(MAX_IMAGE_DIMENSION);
    limits.max_image_height = Some(MAX_IMAGE_DIMENSION);
    reader.limits(limits);

    let mut decoder = reader
        .into_decoder()
        .map_err(|err| ThumbnailError::DecodeFailed(err.to_string()))?;
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let mut decoded = DynamicImage::from_decoder(decoder)
        .map_err(|err| ThumbnailError::DecodeFailed(err.to_string()))?;
    decoded.apply_orientation(orientation);

    let (orig_w, orig_h) = (decoded.width(), decoded.height());
    let output = if orig_w > max_long_edge || orig_h > max_long_edge {
        decoded.resize(max_long_edge, max_long_edge, FilterType::Lanczos3)
    } else {
        decoded
    };

    let width = output.width().max(1);
    let height = output.height().max(1);

    let mut png_bytes = Vec::new();
    output
        .write_to(&mut Cursor::new(&mut png_bytes), ImageFormat::Png)
        .map_err(|err| ThumbnailError::EncodeFailed(err.to_string()))?;

    Ok(GeneratedThumbnail {
        png_bytes,
        width,
        height,
    })
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use image::{ImageBuffer, ImageFormat, Rgb};

    use super::{DEFAULT_MAX_LONG_EDGE, ThumbnailError, generate_thumbnail_png};

    fn encode_rgb(width: u32, height: u32, format: ImageFormat) -> Vec<u8> {
        let img = ImageBuffer::from_fn(width, height, |x, y| {
            Rgb([(x % 256) as u8, (y % 256) as u8, ((x + y) % 256) as u8])
        });
        let mut buf = Vec::new();
        img.write_to(&mut Cursor::new(&mut buf), format)
            .expect("image encoding should succeed");
        buf
    }

    #[test]
    fn downscales_landscape_portrait_and_preserves_aspect_ratio() {
        let png = encode_rgb(640, 480, ImageFormat::Png);
        let thumb = generate_thumbnail_png(&png, DEFAULT_MAX_LONG_EDGE)
            .expect("landscape PNG thumbnail should succeed");
        assert_eq!((thumb.width, thumb.height), (320, 240));
        assert!(thumb.png_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));

        let jpg = encode_rgb(300, 600, ImageFormat::Jpeg);
        let jpg_thumb = generate_thumbnail_png(&jpg, DEFAULT_MAX_LONG_EDGE)
            .expect("portrait JPEG thumbnail should succeed");
        assert_eq!((jpg_thumb.width, jpg_thumb.height), (160, 320));
        assert!(jpg_thumb.png_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));

        let webp = encode_rgb(800, 400, ImageFormat::WebP);
        let webp_thumb = generate_thumbnail_png(&webp, DEFAULT_MAX_LONG_EDGE)
            .expect("WebP thumbnail should succeed");
        assert_eq!((webp_thumb.width, webp_thumb.height), (320, 160));
        assert!(webp_thumb.png_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
    }

    #[test]
    fn does_not_upscale_small_images_and_clamps_thin_images() {
        let small = encode_rgb(120, 80, ImageFormat::Png);
        let small_thumb = generate_thumbnail_png(&small, DEFAULT_MAX_LONG_EDGE)
            .expect("small image thumbnail should succeed");
        assert_eq!((small_thumb.width, small_thumb.height), (120, 80));

        let thin = encode_rgb(1000, 1, ImageFormat::Png);
        let thin_thumb = generate_thumbnail_png(&thin, DEFAULT_MAX_LONG_EDGE)
            .expect("thin image thumbnail should succeed");
        assert_eq!((thin_thumb.width, thin_thumb.height), (320, 1));
    }

    #[test]
    fn rejects_empty_unsupported_corrupt_and_invalid_max_edge() {
        assert_eq!(
            generate_thumbnail_png(&[], DEFAULT_MAX_LONG_EDGE),
            Err(ThumbnailError::EmptyInput)
        );
        let sample = encode_rgb(10, 10, ImageFormat::Png);
        assert_eq!(
            generate_thumbnail_png(&sample, 0),
            Err(ThumbnailError::InvalidMaxLongEdge(0))
        );
        assert_eq!(
            generate_thumbnail_png(&sample, 5000),
            Err(ThumbnailError::InvalidMaxLongEdge(5000))
        );
        assert!(matches!(
            generate_thumbnail_png(b"GIF89a\x01\x00\x01\x00", DEFAULT_MAX_LONG_EDGE),
            Err(ThumbnailError::UnsupportedFormat(_))
        ));
        let mut corrupt_png = b"\x89PNG\r\n\x1a\n".to_vec();
        corrupt_png.extend_from_slice(b"corrupted-payload");
        assert!(matches!(
            generate_thumbnail_png(&corrupt_png, DEFAULT_MAX_LONG_EDGE),
            Err(ThumbnailError::DecodeFailed(_))
        ));

        // 20,000 x 20,000 PNG IHDR exceeds MAX_IMAGE_DIMENSION (16,384) and must be rejected by Limits.
        let oversized_png = png_header_only(20_000, 20_000);
        assert!(matches!(
            generate_thumbnail_png(&oversized_png, DEFAULT_MAX_LONG_EDGE),
            Err(ThumbnailError::DecodeFailed(_))
        ));
    }

    #[test]
    fn applies_jpeg_exif_orientation_before_resizing() {
        let raw_jpeg = encode_rgb(400, 200, ImageFormat::Jpeg);
        let oriented_jpeg = inject_jpeg_exif_orientation(&raw_jpeg, 6); // 6 = Rotate 90 CW
        let thumb = generate_thumbnail_png(&oriented_jpeg, DEFAULT_MAX_LONG_EDGE)
            .expect("EXIF-oriented JPEG should decode and resize");
        assert_eq!((thumb.width, thumb.height), (160, 320));
    }

    fn png_header_only(width: u32, height: u32) -> Vec<u8> {
        let mut out = Vec::from(&b"\x89PNG\r\n\x1a\n"[..]);
        out.extend_from_slice(&13u32.to_be_bytes());
        let mut chunk = Vec::from(&b"IHDR"[..]);
        chunk.extend_from_slice(&width.to_be_bytes());
        chunk.extend_from_slice(&height.to_be_bytes());
        chunk.extend_from_slice(&[8, 2, 0, 0, 0]);
        let crc = crc32(&chunk);
        out.extend_from_slice(&chunk);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &b in bytes {
            crc ^= u32::from(b);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    }

    fn inject_jpeg_exif_orientation(jpeg: &[u8], orientation: u16) -> Vec<u8> {
        assert!(jpeg.starts_with(&[0xFF, 0xD8]));
        // Minimal little-endian TIFF header + 1 IFD entry (Tag 0x0112 = Orientation, Type 3 = SHORT, Count = 1)
        let mut payload = Vec::from(&b"Exif\0\0II*\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0"[..]);
        payload.extend_from_slice(&orientation.to_le_bytes());
        payload.extend_from_slice(&[0, 0, 0, 0, 0, 0]); // padding + next IFD offset = 0
        let seg_len = (payload.len() + 2) as u16;

        let mut out = Vec::with_capacity(jpeg.len() + payload.len() + 4);
        out.extend_from_slice(&[0xFF, 0xD8, 0xFF, 0xE1]);
        out.extend_from_slice(&seg_len.to_be_bytes());
        out.extend_from_slice(&payload);
        out.extend_from_slice(&jpeg[2..]);
        out
    }
}
