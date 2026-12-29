use std::error::Error;
use std::fmt;
use std::io::Cursor;

use image::imageops::FilterType;
use image::{ImageFormat, ImageReader, Limits};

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

    let decoded = reader
        .decode()
        .map_err(|err| ThumbnailError::DecodeFailed(err.to_string()))?;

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
    }
}
