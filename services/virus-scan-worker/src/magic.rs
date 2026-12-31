pub const CONTENT_TYPE_PNG: &str = "image/png";
pub const CONTENT_TYPE_JPEG: &str = "image/jpeg";
pub const CONTENT_TYPE_WEBP: &str = "image/webp";

const PNG_MAGIC: [u8; 8] = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
const JPEG_MAGIC: [u8; 3] = [0xFF, 0xD8, 0xFF];

pub fn normalize_content_type_essence(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    let essence = raw.split(';').next()?.trim();
    if essence.is_empty() {
        None
    } else {
        Some(essence.to_ascii_lowercase())
    }
}

pub fn canonical_allowed_content_type(raw: Option<&str>) -> Option<&'static str> {
    match normalize_content_type_essence(raw)?.as_str() {
        CONTENT_TYPE_PNG => Some(CONTENT_TYPE_PNG),
        CONTENT_TYPE_JPEG => Some(CONTENT_TYPE_JPEG),
        CONTENT_TYPE_WEBP => Some(CONTENT_TYPE_WEBP),
        _ => None,
    }
}

pub fn detect_magic_content_type(header: &[u8]) -> Option<&'static str> {
    if header.len() >= PNG_MAGIC.len() && header[..PNG_MAGIC.len()] == PNG_MAGIC {
        return Some(CONTENT_TYPE_PNG);
    }
    if header.len() >= JPEG_MAGIC.len() && header[..JPEG_MAGIC.len()] == JPEG_MAGIC {
        return Some(CONTENT_TYPE_JPEG);
    }
    if header.len() >= 12 && &header[0..4] == b"RIFF" && &header[8..12] == b"WEBP" {
        return Some(CONTENT_TYPE_WEBP);
    }
    None
}

pub fn verify_declared_and_magic_content_type(
    declared: Option<&str>,
    header: &[u8],
) -> Result<&'static str, String> {
    let normalized = normalize_content_type_essence(declared);
    let Some(allowed_declared) = canonical_allowed_content_type(declared) else {
        return Err(format!(
            "declared Content-Type '{}' is missing or not in allowed list ({CONTENT_TYPE_PNG}, {CONTENT_TYPE_JPEG}, {CONTENT_TYPE_WEBP})",
            normalized.as_deref().unwrap_or("<missing>")
        ));
    };

    let detected = detect_magic_content_type(header);
    if detected != Some(allowed_declared) {
        return Err(format!(
            "declared Content-Type '{allowed_declared}' does not match detected magic-byte format '{}'",
            detected.unwrap_or("unknown")
        ));
    }

    Ok(allowed_declared)
}

#[cfg(test)]
mod tests {
    use super::{
        CONTENT_TYPE_JPEG, CONTENT_TYPE_PNG, CONTENT_TYPE_WEBP, detect_magic_content_type,
        normalize_content_type_essence, verify_declared_and_magic_content_type,
    };

    #[test]
    fn detects_png_jpeg_and_webp_magic_headers() {
        assert_eq!(
            detect_magic_content_type(b"\x89PNG\r\n\x1a\nrest"),
            Some(CONTENT_TYPE_PNG)
        );
        assert_eq!(
            detect_magic_content_type(b"\xFF\xD8\xFF\xE0rest"),
            Some(CONTENT_TYPE_JPEG)
        );
        assert_eq!(
            detect_magic_content_type(b"RIFF\x24\x00\x00\x00WEBPVP8 "),
            Some(CONTENT_TYPE_WEBP)
        );
        assert_eq!(detect_magic_content_type(b"RIFF\x00\x00\x00\x00WAVE"), None);
        assert_eq!(detect_magic_content_type(b"<!DOCTYPE html>"), None);
        assert_eq!(detect_magic_content_type(b"\x89PN"), None);
    }

    #[test]
    fn verifies_declared_content_type_against_magic_bytes() {
        assert_eq!(
            normalize_content_type_essence(Some(" IMAGE/PNG ; charset=binary ")).as_deref(),
            Some("image/png")
        );
        assert_eq!(
            verify_declared_and_magic_content_type(
                Some("IMAGE/PNG; charset=binary"),
                b"\x89PNG\r\n\x1a\n0000"
            ),
            Ok(CONTENT_TYPE_PNG)
        );
        assert_eq!(
            verify_declared_and_magic_content_type(Some("image/jpeg"), b"\xFF\xD8\xFF\xDB"),
            Ok(CONTENT_TYPE_JPEG)
        );
        assert_eq!(
            verify_declared_and_magic_content_type(Some("image/webp"), b"RIFF1234WEBP"),
            Ok(CONTENT_TYPE_WEBP)
        );

        assert!(
            verify_declared_and_magic_content_type(Some("image/png"), b"<html>spoof</html>")
                .is_err()
        );
        assert!(
            verify_declared_and_magic_content_type(Some("image/png"), b"\xFF\xD8\xFF\xE0").is_err()
        );
        assert!(
            verify_declared_and_magic_content_type(Some("text/html"), b"<html></html>").is_err()
        );
        assert!(verify_declared_and_magic_content_type(None, b"\x89PNG\r\n\x1a\n").is_err());
    }
}
