//! Portable attachment admission.
//!
//! Classification sniffs content instead of trusting an extension, rejects
//! empty or oversize payloads, and applies the connected harness' reported
//! [`PromptPolicy`] limit and admitted kinds before any base64 encoding.
//! The numbers are the harness' own; this crate holds no harness' limit.
//! Reading bytes, file pickers and the clipboard stay with each frontend;
//! nothing here touches a filesystem.

use harness_api::AttachmentKind;
use harness_api::PromptPolicy;
use std::fmt;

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
        /// The limit the connected harness reported, in bytes.
        limit: usize,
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
            Self::TooLarge { bytes, limit } => write!(
                formatter,
                "the file is {} and the limit is {}",
                format_bytes(*bytes),
                format_bytes(*limit)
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

/// Sniffs and validates one attachment payload against a harness' policy.
///
/// Empty and oversize checks run first so a caller cannot accidentally pass a
/// huge buffer into a format parser. A claimed image extension must match the
/// magic bytes; a PDF must have a real header and trailer; text must decode as
/// UTF-8 without NUL bytes. The byte limit and the admitted kinds come from
/// the policy, reported by the connected harness; the default policy refuses
/// every payload.
pub fn admit_bytes(
    name: &str,
    bytes: &[u8],
    policy: PromptPolicy,
) -> Result<Admitted, AdmissionError> {
    if bytes.is_empty() {
        return Err(AdmissionError::Empty);
    }
    if bytes.len() > policy.max_attachment_bytes {
        return Err(AdmissionError::TooLarge {
            bytes: bytes.len(),
            limit: policy.max_attachment_bytes,
        });
    }

    let extension = extension_of(name).map(str::to_ascii_lowercase);
    let claimed_image = extension.as_deref().and_then(image_for_extension);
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
        if !policy.admits(attachment_kind(actual)) {
            return Err(not_admitted(name, actual.mime()));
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
        if !policy.admits(AttachmentKind::Pdf) {
            return Err(not_admitted(name, "application/pdf"));
        }
        return Ok(Admitted::File("application/pdf"));
    }
    if extension.as_deref() == Some("pdf") {
        return Err(AdmissionError::Unsupported {
            name: name.to_owned(),
            detail: "the extension says PDF but the bytes are not a complete PDF".into(),
        });
    }

    if is_text(bytes) {
        if !policy.admits(AttachmentKind::Text) {
            return Err(not_admitted(name, text_mime(name)));
        }
        return Ok(Admitted::File(text_mime(name)));
    }

    Err(AdmissionError::Unsupported {
        name: name.to_owned(),
        detail: "the file type is not a supported image, PDF or text file".into(),
    })
}

fn attachment_kind(image: ImageKind) -> AttachmentKind {
    match image {
        ImageKind::Png => AttachmentKind::Png,
        ImageKind::Jpeg => AttachmentKind::Jpeg,
        ImageKind::Gif => AttachmentKind::Gif,
        ImageKind::WebP => AttachmentKind::WebP,
        ImageKind::Bmp => AttachmentKind::Bmp,
    }
}

fn not_admitted(name: &str, mime: &str) -> AdmissionError {
    AdmissionError::Unsupported {
        name: name.to_owned(),
        detail: format!("this harness does not admit {mime} attachments"),
    }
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
    if looks_like_bmp(bytes) {
        return Some(ImageKind::Bmp);
    }
    None
}

fn looks_like_bmp(bytes: &[u8]) -> bool {
    // "BM" alone is two text bytes. A BMP file header also carries zero
    // reserved fields and a pixel-data offset past the header, so a text
    // file that merely starts with those letters is not claimed as BMP.
    if bytes.len() < 14 || !bytes.starts_with(b"BM") || bytes[6..10] != [0, 0, 0, 0] {
        return false;
    }
    let data_offset = u32::from_le_bytes([bytes[10], bytes[11], bytes[12], bytes[13]]) as usize;
    data_offset == 0 || (14..=bytes.len()).contains(&data_offset)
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
    use harness_api::PromptPolicy;

    fn policy() -> PromptPolicy {
        backend_opencode::open_code_prompt_policy()
    }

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
            admit_bytes("pixel.png", PNG, policy()),
            Ok(Admitted::Image(ImageKind::Png))
        );
    }

    #[test]
    fn an_image_extension_with_wrong_bytes_is_rejected() {
        let error =
            admit_bytes("not-really.png", b"just some text", policy()).expect_err("mismatch");
        assert!(matches!(error, AdmissionError::Unsupported { .. }));
        assert!(error.to_string().contains("not an image"), "{error}");
    }

    #[test]
    fn a_png_renamed_to_jpg_reports_the_actual_format() {
        let error = admit_bytes("renamed.jpg", PNG, policy()).expect_err("mismatch");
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
        assert_eq!(
            admit_bytes("empty.txt", b"", policy()),
            Err(AdmissionError::Empty)
        );
    }

    #[test]
    fn the_limit_is_inclusive_and_one_byte_over_is_rejected() {
        let exactly = vec![b'a'; backend_opencode::MAX_ATTACHMENT_BYTES];
        assert_eq!(
            admit_bytes("exactly.txt", &exactly, policy()),
            Ok(Admitted::File("text/plain"))
        );

        let over = vec![b'a'; backend_opencode::MAX_ATTACHMENT_BYTES + 1];
        assert!(matches!(
            admit_bytes("over.txt", &over, policy()),
            Err(AdmissionError::TooLarge { bytes, limit }) if bytes == backend_opencode::MAX_ATTACHMENT_BYTES + 1 && limit == backend_opencode::MAX_ATTACHMENT_BYTES
        ));
    }

    #[test]
    fn a_complete_pdf_is_admitted_and_a_truncated_one_is_not() {
        assert_eq!(
            admit_bytes("paper.pdf", &pdf(), policy()),
            Ok(Admitted::File("application/pdf"))
        );

        let mut truncated = pdf();
        truncated.truncate(40);
        assert!(matches!(
            admit_bytes("paper.pdf", &truncated, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
    }

    #[test]
    fn an_uppercase_pdf_extension_still_requires_a_complete_pdf() {
        let mut truncated = pdf();
        truncated.truncate(40);
        assert!(matches!(
            admit_bytes("paper.PDF", &truncated, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
        assert_eq!(
            admit_bytes("paper.PDF", &pdf(), policy()),
            Ok(Admitted::File("application/pdf"))
        );
    }

    #[test]
    fn text_starting_with_bm_is_text_not_a_bmp() {
        assert_eq!(
            admit_bytes("notes.txt", b"BM notes about bitmaps\n", policy()),
            Ok(Admitted::File("text/plain"))
        );
        // A header-shaped BMP is still claimed by sniffing.
        let mut bmp = vec![0_u8; 54];
        bmp[0..2].copy_from_slice(b"BM");
        bmp[2..6].copy_from_slice(&54_u32.to_le_bytes());
        bmp[10..14].copy_from_slice(&54_u32.to_le_bytes());
        bmp[14..18].copy_from_slice(&40_u32.to_le_bytes());
        assert_eq!(
            admit_bytes("image.bmp", &bmp, policy()),
            Ok(Admitted::Image(ImageKind::Bmp))
        );
    }

    #[test]
    fn text_and_source_files_get_a_usable_mime() {
        assert_eq!(
            admit_bytes("notes.md", b"# heading\n", policy()),
            Ok(Admitted::File("text/markdown"))
        );
        assert_eq!(
            admit_bytes("main.rs", b"fn main() {}\n", policy()),
            Ok(Admitted::File("text/plain"))
        );
        assert_eq!(
            admit_bytes("LICENSE", b"MIT\n", policy()),
            Ok(Admitted::File("text/plain"))
        );
    }

    #[test]
    fn binary_bytes_without_a_known_signature_are_rejected() {
        let mut binary = vec![0_u8; 64];
        binary[0] = 0x01;
        assert!(matches!(
            admit_bytes("blob.bin", &binary, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
    }

    #[test]
    fn opencode_numbers_come_from_the_backend_report() {
        assert_eq!(policy().max_attachment_bytes, 20 * 1024 * 1024);
        assert_eq!(
            policy().max_attachment_bytes,
            backend_opencode::MAX_ATTACHMENT_BYTES
        );
    }

    #[test]
    fn the_default_policy_refuses_every_attachment() {
        let refused = admit_bytes("pixel.png", PNG, PromptPolicy::default());
        assert!(matches!(
            refused,
            Err(AdmissionError::TooLarge { limit: 0, .. })
        ));
    }

    #[test]
    fn a_kind_the_policy_does_not_list_is_refused() {
        let policy = PromptPolicy::new(
            1024,
            &[harness_api::AttachmentKind::Text],
            harness_api::MentionDialect::PlainText,
        );
        let refused = admit_bytes("pixel.png", PNG, policy);
        assert!(matches!(refused, Err(AdmissionError::Unsupported { .. })));
        assert_eq!(
            admit_bytes("notes.txt", b"hello", policy),
            Ok(Admitted::File("text/plain"))
        );
    }
}
