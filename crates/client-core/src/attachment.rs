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
    #[must_use]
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
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admitted {
    /// A raster image that can also be rendered as a thumbnail.
    Image(ImageKind),
    /// A non-image file with its sniffed MIME type.
    File(&'static str),
}

/// Why a chosen file was not admitted.
#[non_exhaustive]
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

impl std::error::Error for AdmissionError {}

/// Sniffs and validates one attachment payload against a harness' policy.
///
/// Empty and oversize checks run first so a caller cannot accidentally pass a
/// huge buffer into a format parser. A claimed image extension must match the
/// magic bytes; a PDF must have a real header and trailer; text must decode as
/// UTF-8 without NUL bytes. The byte limit and the admitted kinds come from
/// the policy, reported by the connected harness; the default policy refuses
/// every payload.
///
/// # Errors
///
/// Returns [`AdmissionError::Empty`] for an empty payload, [`AdmissionError::TooLarge`] when it exceeds the policy's byte limit, [`AdmissionError::ImageMismatch`] when a claimed image extension disagrees with the magic bytes, and [`AdmissionError::Unsupported`] when the policy does not admit the payload's kind.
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

    if let Some((kind, mime)) = sniff_audio(bytes) {
        if !policy.admits(kind) {
            return Err(not_admitted(name, mime));
        }
        return Ok(Admitted::File(mime));
    }

    if is_text(bytes) {
        if !policy.admits(AttachmentKind::Text) {
            return Err(not_admitted(name, text_mime(name)));
        }
        return Ok(Admitted::File(text_mime(name)));
    }

    Err(AdmissionError::Unsupported {
        name: name.to_owned(),
        detail: "the file type is not a supported image, PDF, audio or text file".into(),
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
    // Magic bytes alone are not an image: each format must also carry
    // its minimal structure (a first chunk or segment with plausible
    // dimensions and lengths), so garbage that merely starts with a
    // signature is not sent as an image.
    if looks_like_png(bytes) {
        return Some(ImageKind::Png);
    }
    if looks_like_jpeg(bytes) {
        return Some(ImageKind::Jpeg);
    }
    if looks_like_gif(bytes) {
        return Some(ImageKind::Gif);
    }
    if looks_like_webp(bytes) {
        return Some(ImageKind::WebP);
    }
    if looks_like_bmp(bytes) {
        return Some(ImageKind::Bmp);
    }
    None
}

fn looks_like_png(bytes: &[u8]) -> bool {
    // Signature, then the first chunk must be a well-formed IHDR:
    // declared length 13, non-zero dimensions, and a legal bit
    // depth / colour type pair. The full first chunk including its
    // CRC field must be present (33 bytes minimum); the CRC value
    // itself is not verified.
    if bytes.len() < 33 || !bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return false;
    }
    if u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) != 13
        || &bytes[12..16] != b"IHDR"
    {
        return false;
    }
    let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
    let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
    width != 0
        && height != 0
        && matches!(
            (bytes[24], bytes[25]),
            (1, 0)
                | (2, 0)
                | (4, 0)
                | (8, 0)
                | (16, 0)
                | (8, 2)
                | (16, 2)
                | (1, 3)
                | (2, 3)
                | (4, 3)
                | (8, 3)
                | (8, 4)
                | (16, 4)
                | (8, 6)
                | (16, 6)
        )
}

fn looks_like_jpeg(bytes: &[u8]) -> bool {
    // SOI, one length-bearing marker segment that fits in the
    // payload, and an EOI marker as the final two bytes.
    if bytes.len() < 6 || !bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return false;
    }
    let marker = bytes[3];
    if matches!(marker, 0x00 | 0xFF | 0xD8 | 0xD9) {
        return false;
    }
    let segment_len = u16::from_be_bytes([bytes[4], bytes[5]]) as usize;
    segment_len >= 2 && 4 + segment_len <= bytes.len() && bytes.ends_with(&[0xFF, 0xD9])
}

fn looks_like_gif(bytes: &[u8]) -> bool {
    // Header, a logical screen descriptor with non-zero dimensions,
    // and the 0x3B trailer as the final byte.
    if bytes.len() < 14 || !(bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a")) {
        return false;
    }
    let width = u16::from_le_bytes([bytes[6], bytes[7]]);
    let height = u16::from_le_bytes([bytes[8], bytes[9]]);
    width != 0 && height != 0 && bytes[bytes.len() - 1] == 0x3B
}

fn looks_like_webp(bytes: &[u8]) -> bool {
    // RIFF container whose declared size fits, holding a WebP chunk
    // whose declared size also fits.
    if bytes.len() < 20 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return false;
    }
    let riff_span = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize + 8;
    if riff_span > bytes.len() || riff_span < 20 {
        return false;
    }
    if !matches!(&bytes[12..16], b"VP8 " | b"VP8L" | b"VP8X") {
        return false;
    }
    let chunk_span = u32::from_le_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]) as usize;
    // The chunk must fit inside the RIFF span, not merely inside the
    // buffer: a large buffer cannot rescue a header whose chunk
    // overruns the RIFF size it declared. An odd chunk is followed
    // by a pad byte inside the RIFF span, which this still allows.
    20usize
        .checked_add(chunk_span)
        .is_some_and(|chunk_end| chunk_end <= riff_span)
}

fn looks_like_bmp(bytes: &[u8]) -> bool {
    // "BM" alone is two text bytes. A BMP file header also carries zero
    // reserved fields, a known DIB header size, non-zero dimensions,
    // and a pixel-data offset past the headers and inside the file,
    // so a text file that merely starts with those letters is not
    // claimed as BMP and a header-only stub is not admitted either.
    if bytes.len() < 26 || !bytes.starts_with(b"BM") || bytes[6..10] != [0, 0, 0, 0] {
        return false;
    }
    let data_offset = u32::from_le_bytes([bytes[10], bytes[11], bytes[12], bytes[13]]) as usize;
    let dib_size = u32::from_le_bytes([bytes[14], bytes[15], bytes[16], bytes[17]]);
    if !matches!(dib_size, 12 | 16 | 40 | 52 | 56 | 108 | 124) {
        return false;
    }
    if data_offset < 14 + dib_size as usize || data_offset >= bytes.len() {
        return false;
    }
    if dib_size >= 40 {
        let width = i32::from_le_bytes([bytes[18], bytes[19], bytes[20], bytes[21]]);
        let height = i32::from_le_bytes([bytes[22], bytes[23], bytes[24], bytes[25]]);
        width != 0 && height != 0
    } else {
        let width = u16::from_le_bytes([bytes[18], bytes[19]]);
        let height = u16::from_le_bytes([bytes[20], bytes[21]]);
        width != 0 && height != 0
    }
}

/// The audio format of `bytes`: a WAVE file with a format chunk, or an MP3
/// starting with an ID3v2 tag or a valid MPEG layer III frame header.
fn sniff_audio(bytes: &[u8]) -> Option<(AttachmentKind, &'static str)> {
    if bytes.len() > 44 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WAVE" {
        return Some((AttachmentKind::Wav, "audio/wav"));
    }
    let tagged = bytes.len() > 10 && bytes.starts_with(b"ID3") && bytes[3] < 0xFF;
    // Eleven sync bits, a real MPEG version, layer III, and a bitrate and
    // sample rate that are not the reserved values.
    let framed = bytes.len() > 4
        && bytes[0] == 0xFF
        && bytes[1] & 0xE0 == 0xE0
        && bytes[1] & 0x18 != 0x08
        && bytes[1] & 0x06 == 0x02
        && !matches!(bytes[2] >> 4, 0 | 0xF)
        && bytes[2] & 0x0C != 0x0C;
    (tagged || framed).then_some((AttachmentKind::Mp3, "audio/mpeg"))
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

    // Minimal structurally complete PNG: signature, a 13-byte IHDR
    // chunk (1x1, 8-bit truecolour) and its CRC field. The CRC value
    // is not verified by the sniffer.
    const PNG: &[u8] =
        b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00\x00\x00\x00\x00";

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
    fn audio_is_admitted_only_by_a_harness_that_takes_it() {
        let mut wav = b"RIFF\x2c\0\0\0WAVEfmt \x10\0\0\0".to_vec();
        wav.resize(52, 128);
        let mut mp3 = vec![0xFF, 0xFB, 0x90, 0x00];
        mp3.resize(64, 0);
        let hears = PromptPolicy::new(
            1024,
            &[
                harness_api::AttachmentKind::Wav,
                harness_api::AttachmentKind::Mp3,
            ],
            harness_api::MentionDialect::default(),
        );
        for (name, bytes, mime) in [
            ("clip.wav", &wav, "audio/wav"),
            ("clip.mp3", &mp3, "audio/mpeg"),
        ] {
            assert_eq!(admit_bytes(name, bytes, hears), Ok(Admitted::File(mime)));
            assert!(matches!(
                admit_bytes(name, bytes, policy()),
                Err(AdmissionError::Unsupported { .. })
            ));
        }
    }

    #[test]
    fn bare_magic_bytes_are_not_admitted_as_images() {
        // Signature only: no IHDR chunk follows the PNG signature.
        let bare_png = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR";
        assert!(matches!(
            admit_bytes("bare.png", bare_png, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
        // SOI and a marker prefix, with no segment or EOI after it.
        assert!(matches!(
            admit_bytes("bare.jpg", &[0xFF, 0xD8, 0xFF, 0xE0], policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
        // PNG signature followed by a zero-dimension IHDR.
        let mut zero_width = PNG.to_vec();
        zero_width[16..20].copy_from_slice(&0_u32.to_be_bytes());
        assert!(matches!(
            admit_bytes("zero.png", &zero_width, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
    }

    #[test]
    fn an_illegal_png_depth_and_colour_pair_is_rejected() {
        let mut illegal = PNG.to_vec();
        // Palette colour (3) with 16-bit depth is not a legal pair.
        illegal[24] = 16;
        illegal[25] = 3;
        assert!(matches!(
            admit_bytes("illegal.png", &illegal, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
    }

    #[test]
    fn a_webp_chunk_overrunning_its_riff_size_is_rejected() {
        // RIFF span is 20 bytes, but the chunk claims 100 more.
        let mut webp = b"RIFF\x0c\x00\x00\x00WEBPVP8 \x64\x00\x00\x00".to_vec();
        webp.extend_from_slice(&[0_u8; 100]);
        assert!(matches!(
            admit_bytes("overrun.webp", &webp, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
    }

    #[test]
    fn jpeg_gif_and_webp_with_minimal_structure_are_admitted() {
        // SOI, one APP0 segment of declared length 16, then EOI.
        let mut jpeg = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10];
        jpeg.extend_from_slice(b"JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00");
        jpeg.extend_from_slice(&[0xFF, 0xD9]);
        assert_eq!(
            admit_bytes("photo.jpg", &jpeg, policy()),
            Ok(Admitted::Image(ImageKind::Jpeg))
        );

        // Header, 1x1 logical screen descriptor, trailer byte.
        let gif = b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x3b";
        assert_eq!(
            admit_bytes("anim.gif", gif, policy()),
            Ok(Admitted::Image(ImageKind::Gif))
        );

        // RIFF of size 12 holding an empty VP8 chunk.
        let webp = b"RIFF\x0c\x00\x00\x00WEBPVP8 \x00\x00\x00\x00";
        assert_eq!(
            admit_bytes("pic.webp", webp, policy()),
            Ok(Admitted::Image(ImageKind::WebP))
        );
    }

    #[test]
    fn a_bmp_with_a_zero_pixel_data_offset_is_rejected() {
        let mut bmp = vec![0_u8; 58];
        bmp[0..2].copy_from_slice(b"BM");
        bmp[2..6].copy_from_slice(&58_u32.to_le_bytes());
        bmp[10..14].copy_from_slice(&0_u32.to_le_bytes());
        bmp[14..18].copy_from_slice(&40_u32.to_le_bytes());
        bmp[18..22].copy_from_slice(&1_i32.to_le_bytes());
        bmp[22..26].copy_from_slice(&1_i32.to_le_bytes());
        assert!(matches!(
            admit_bytes("stub.bmp", &bmp, policy()),
            Err(AdmissionError::Unsupported { .. })
        ));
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
        let mut bmp = vec![0_u8; 58];
        bmp[0..2].copy_from_slice(b"BM");
        bmp[2..6].copy_from_slice(&58_u32.to_le_bytes());
        bmp[10..14].copy_from_slice(&54_u32.to_le_bytes());
        bmp[14..18].copy_from_slice(&40_u32.to_le_bytes());
        bmp[18..22].copy_from_slice(&1_i32.to_le_bytes());
        bmp[22..26].copy_from_slice(&1_i32.to_le_bytes());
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
