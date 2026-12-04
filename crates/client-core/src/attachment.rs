//! Portable attachment admission.
//!
//! Classification sniffs content instead of trusting an extension, rejects
//! empty or oversize payloads, and applies OpenCode's per-attachment 20 MB
//! limit before any base64 encoding. Reading bytes, file pickers and the
//! clipboard stay with each frontend; nothing here touches a filesystem.

use std::fmt;

/// OpenCode's per-attachment limit for prompt file input.
pub const MAX_ATTACHMENT_BYTES: usize = 20 * 1024 * 1024;

/// Image formats the composer can show as a bounded thumbnail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImageKind {
    /// PNG.
    Png,
    /// JPEG.
    Jpeg,
    /// GIF.
    Gif,
    /// WebP.
    WebP,
    /// BMP.
    Bmp,
}

impl ImageKind {
    /// Wire MIME type.
    pub fn mime(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Gif => "image/gif",
            Self::WebP => "image/webp",
            Self::Bmp => "image/bmp",
        }
    }
}

/// A byte payload that passed admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admitted {
    /// A raster image that can also be rendered as a thumbnail.
    Image(ImageKind),
    /// A non-image file with its sniffed MIME type.
    File(&'static str),
}

/// Why a chosen file was not admitted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionError {
    /// The file has no bytes.
    Empty,
    /// The file exceeds the prompt attachment limit.
    TooLarge {
        /// Observed byte length.
        bytes: usize,
    },
    /// A name claims one image format but the bytes are another.
    ImageMismatch {
        /// Display name.
        name: String,
        /// Format claimed by the extension.
        expected: &'static str,
        /// Format found in the bytes.
        actual: &'static str,
    },
    /// The extension and content do not describe a supported attachment.
    Unsupported {
        /// Display name.
        name: String,
        /// Short explanation safe to show in the composer.
        detail: String,
    },
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("the file is empty"),
            Self::TooLarge { bytes } => write!(
                formatter,
                "the file is {} and the limit is 20 MB",
                format_bytes(*bytes)
            ),
            Self::ImageMismatch {
                expected, actual, ..
            } => write!(
                formatter,
                "the extension says {expected} but the bytes are {actual}"
            ),
            Self::Unsupported { detail, .. } => formatter.write_str(detail),
        }
    }
}

/// Sniffs and validates one attachment payload.
///
/// Empty and oversize checks run first so a caller cannot accidentally pass a
/// huge buffer into a format parser. A claimed image extension must match the
/// magic bytes; a PDF must have a real header and trailer; text must decode as
/// UTF-8 without NUL bytes.
pub fn admit_bytes(name: &str, bytes: &[u8]) -> Result<Admitted, AdmissionError> {
    if bytes.is_empty() {
        return Err(AdmissionError::Empty);
    }
    if bytes.len() > MAX_ATTACHMENT_BYTES {
        return Err(AdmissionError::TooLarge { bytes: bytes.len() });
    }

    let extension = extension_of(name);
    let claimed_image = extension.and_then(image_for_extension);
    if let Some(actual) = sniff_image(bytes) {
        if let Some(expected) = claimed_image {
            if expected != actual {
                return Err(AdmissionError::ImageMismatch {
                    name: name.to_owned(),
                    expected: expected.mime(),
                    actual: actual.mime(),
                });
            }
        }
        return Ok(Admitted::Image(actual));
    }
    if let Some(expected) = claimed_image {
        return Err(AdmissionError::Unsupported {
            name: name.to_owned(),
            detail: format!(
                "the extension says {} but the bytes are not an image",
                expected.mime()
            ),
        });
    }

    if looks_like_pdf(bytes) {
        return Ok(Admitted::File("application/pdf"));
    }
    if extension == Some("pdf") {
        return Err(AdmissionError::Unsupported {
            name: name.to_owned(),
            detail: "the extension says PDF but the bytes are not a complete PDF".into(),
        });
    }

    if is_text(bytes) {
        return Ok(Admitted::File(text_mime(name)));
    }

    Err(AdmissionError::Unsupported {
        name: name.to_owned(),
        detail: "the file type is not a supported image, PDF or text file".into(),
    })
}

/// Human byte size, as the composer shows it.
#[must_use]
pub fn format_bytes(bytes: usize) -> String {
    const KB: usize = 1024;
    const MB: usize = 1024 * KB;
    if bytes >= MB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.1} KB", bytes as f64 / KB as f64)
    } else {
        format!("{bytes} B")
    }
}

fn extension_of(name: &str) -> Option<&str> {
    let name = name.rsplit(['/', '\\']).next().unwrap_or(name);
    let (stem, extension) = name.rsplit_once('.')?;
    if stem.is_empty() || extension.is_empty() {
        return None;
    }
    Some(extension)
}

fn image_for_extension(extension: &str) -> Option<ImageKind> {
    match extension.to_ascii_lowercase().as_str() {
        "png" => Some(ImageKind::Png),
        "jpg" | "jpeg" => Some(ImageKind::Jpeg),
        "gif" => Some(ImageKind::Gif),
        "webp" => Some(ImageKind::WebP),
        "bmp" => Some(ImageKind::Bmp),
        _ => None,
    }
}

fn sniff_image(bytes: &[u8]) -> Option<ImageKind> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some(ImageKind::Png);
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some(ImageKind::Jpeg);
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some(ImageKind::Gif);
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some(ImageKind::WebP);
    }
    if bytes.starts_with(b"BM") && bytes.len() >= 14 {
        return Some(ImageKind::Bmp);
    }
    None
}

fn looks_like_pdf(bytes: &[u8]) -> bool {
    if bytes.len() < 64 || !bytes.starts_with(b"%PDF-") {
        return false;
    }
    if !bytes[5].is_ascii_digit() || bytes[6] != b'.' || !bytes[7].is_ascii_digit() {
        return false;
    }
    let tail_start = bytes.len().saturating_sub(2048);
    bytes[tail_start..]
        .windows(5)
        .any(|window| window == b"%%EOF")
}

fn is_text(bytes: &[u8]) -> bool {
    !bytes.contains(&0) && std::str::from_utf8(bytes).is_ok()
}

fn text_mime(name: &str) -> &'static str {
    let extension = extension_of(name).map(str::to_ascii_lowercase);
    match extension.as_deref() {
        Some("json" | "jsonl" | "jsonc") => "application/json",
        Some("md" | "markdown") => "text/markdown",
        Some("html" | "htm") => "text/html",
        Some("css" | "scss" | "less") => "text/css",
        Some("xml") => "application/xml",
        Some("csv") => "text/csv",
        Some("svg") => "image/svg+xml",
        _ => "text/plain",
    }
}

#[cfg(test)]
mod tests {
    use super::admit_bytes;
    use super::AdmissionError;
    use super::Admitted;
    use super::ImageKind;
    use super::MAX_ATTACHMENT_BYTES;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR";

    fn pdf() -> Vec<u8> {
        let mut bytes = b"%PDF-1.7\n".to_vec();
        bytes.extend(std::iter::repeat_n(b' ', 80));
        bytes.extend_from_slice(b"%%EOF\n");
        bytes
    }

    #[test]
    fn png_bytes_are_admitted_by_content() {
        assert_eq!(
            admit_bytes("pixel.png", PNG),
            Ok(Admitted::Image(ImageKind::Png))
        );
    }

    #[test]
    fn an_image_extension_with_wrong_bytes_is_rejected() {
        let error = admit_bytes("not-really.png", b"just some text").expect_err("mismatch");
        assert!(matches!(error, AdmissionError::Unsupported { .. }));
        assert!(error.to_string().contains("not an image"), "{error}");
    }

    #[test]
    fn a_png_renamed_to_jpg_reports_the_actual_format() {
        let error = admit_bytes("renamed.jpg", PNG).expect_err("mismatch");
        assert_eq!(
            error,
            AdmissionError::ImageMismatch {
                name: "renamed.jpg".into(),
                expected: "image/jpeg",
                actual: "image/png",
            }
        );
    }

    #[test]
    fn empty_files_are_rejected_before_any_encoding() {
        assert_eq!(admit_bytes("empty.txt", b""), Err(AdmissionError::Empty));
    }

    #[test]
    fn the_limit_is_inclusive_and_one_byte_over_is_rejected() {
        let exactly = vec![b'a'; MAX_ATTACHMENT_BYTES];
        assert_eq!(
            admit_bytes("exactly.txt", &exactly),
            Ok(Admitted::File("text/plain"))
        );

        let over = vec![b'a'; MAX_ATTACHMENT_BYTES + 1];
        assert!(matches!(
            admit_bytes("over.txt", &over),
            Err(AdmissionError::TooLarge { bytes }) if bytes == MAX_ATTACHMENT_BYTES + 1
        ));
    }

    #[test]
    fn a_complete_pdf_is_admitted_and_a_truncated_one_is_not() {
        assert_eq!(
            admit_bytes("paper.pdf", &pdf()),
            Ok(Admitted::File("application/pdf"))
        );

        let mut truncated = pdf();
        truncated.truncate(40);
        assert!(matches!(
            admit_bytes("paper.pdf", &truncated),
            Err(AdmissionError::Unsupported { .. })
        ));
    }

    #[test]
    fn text_and_source_files_get_a_usable_mime() {
        assert_eq!(
            admit_bytes("notes.md", b"# heading\n"),
            Ok(Admitted::File("text/markdown"))
        );
        assert_eq!(
            admit_bytes("main.rs", b"fn main() {}\n"),
            Ok(Admitted::File("text/plain"))
        );
        assert_eq!(
            admit_bytes("LICENSE", b"MIT\n"),
            Ok(Admitted::File("text/plain"))
        );
    }

    #[test]
    fn binary_bytes_without_a_known_signature_are_rejected() {
        let mut binary = vec![0_u8; 64];
        binary[0] = 0x01;
        assert!(matches!(
            admit_bytes("blob.bin", &binary),
            Err(AdmissionError::Unsupported { .. })
        ));
    }
}
