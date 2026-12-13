//! `@` file and agent references anywhere in a draft, and their server URIs.
//!
//! One tokenizer serves completion at the cursor and submission of the whole
//! draft. Offsets are UTF-8 byte offsets into the draft; editors that count
//! UTF-16 code units or characters convert explicitly with the functions
//! below, never by reusing the number.
//!
//! Paths are resolved with the **server's** path rules, from the session's
//! server-side directory. Nothing here reads the local filesystem.

use harness_api::MentionDialect;
use harness_api::PromptPolicy;
use std::cmp::Ordering;

/// A one-based, inclusive line range typed as `#start-end`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LineRange {
    /// First line, at least 1.
    pub start: u32,
    /// Last line, at least `start`.
    pub end: u32,
}

/// One `@` reference in a draft.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileMention {
    /// The referenced path or agent name, without quotes or range suffix.
    pub path: String,
    /// Byte offset of the `@`.
    pub start: usize,
    /// Byte offset just past the token.
    pub end: usize,
    /// The token as typed.
    pub text: String,
    /// The typed line range, when valid.
    pub range: Option<LineRange>,
    /// Why a range-shaped suffix was refused. Such a mention is never sent.
    pub range_error: Option<String>,
}

impl FileMention {
    /// A reference to a path the server listed, taken literally: never
    /// parsed for a range suffix and not tied to a draft span.
    #[must_use]
    pub fn literal(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            start: 0,
            end: 0,
            text: String::new(),
            range: None,
            range_error: None,
        }
    }
}

/// Why a mention cannot become a server file reference.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReferenceError {
    /// The mention names no path.
    Empty,
    /// The `#start-end` suffix is not a valid one-based range.
    InvalidRange(String),
    /// A `..` segment would climb out of the session's directory.
    Traversal,
    /// An absolute path outside the session's directory on its server.
    OutsideProject,
    /// The session's directory is not an absolute server path.
    InvalidDirectory,
    /// The harness sends typed text unchanged, so no server URI exists.
    NoUriDialect,
}

impl std::fmt::Display for ReferenceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => formatter.write_str("the reference names no file"),
            Self::InvalidRange(detail) => formatter.write_str(detail),
            Self::Traversal => formatter.write_str("the path climbs out of the project"),
            Self::OutsideProject => formatter.write_str("the path is outside the project"),
            Self::InvalidDirectory => {
                formatter.write_str("the session has no absolute server directory")
            }
            Self::NoUriDialect => {
                formatter.write_str("this harness sends typed text unchanged and takes no file URI")
            }
        }
    }
}

const QUOTES: [char; 3] = ['"', '\'', '`'];
/// Prose that ends a bare mention and may follow a closing quote.
const TRAILING_PROSE: &str = ",.;:!?)]}";

fn is_prefix(character: char) -> bool {
    character.is_whitespace() || "([{`\"',;:".contains(character)
}

fn is_quote(character: char) -> bool {
    QUOTES.contains(&character)
}

fn after_quote_ok(rest: &str) -> bool {
    rest.chars()
        .next()
        .is_none_or(|next| next.is_whitespace() || ",;:!?.)]}".contains(next))
}

fn closing_quote(text: &str, from: usize, quote: char) -> Option<usize> {
    for (offset, character) in text.get(from..)?.char_indices() {
        if character == '\n' {
            return None;
        }
        if character == quote {
            return Some(from + offset);
        }
    }
    None
}

/// A quoted or bracketed mention keeps its punctuation; a bare one drops
/// trailing prose.
fn mention_identity(prefix: Option<char>, raw: &str) -> &str {
    let closing = match prefix {
        Some('(') => Some(')'),
        Some('[') => Some(']'),
        Some('{') => Some('}'),
        Some(quote) if is_quote(quote) => Some(quote),
        _ => None,
    };
    if let Some(closing) = closing {
        if let Some(index) = raw.rfind(closing) {
            if raw[index + 1..]
                .chars()
                .all(|character| ",;:!?)]}.".contains(character))
            {
                return &raw[..index];
            }
        }
    }
    raw.trim_end_matches(|character| TRAILING_PROSE.contains(character))
}

/// Splits an optional `#start-end` suffix from a path.
///
/// A suffix that is shaped like a range but is not a valid one-based range
/// keeps the whole text as the path and reports why, so it is never sent.
#[must_use]
pub fn parse_mention_path(raw: &str) -> (String, Option<LineRange>, Option<String>) {
    let Some(hash) = raw.rfind('#') else {
        return (raw.to_owned(), None, None);
    };
    let suffix = &raw[hash + 1..];
    let Some((start, end)) = suffix.split_once('-') else {
        return (raw.to_owned(), None, None);
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    if !digits(start) || !digits(end) {
        return (raw.to_owned(), None, None);
    }
    let invalid = || {
        (
            raw.to_owned(),
            None,
            Some(format!("Invalid line range \"#{suffix}\"")),
        )
    };
    let (Ok(start), Ok(end)) = (start.parse::<u32>(), end.parse::<u32>()) else {
        return invalid();
    };
    if start < 1 || start > end {
        return invalid();
    }
    (raw[..hash].to_owned(), Some(LineRange { start, end }), None)
}

fn mention_from(raw: &str, start: usize, end: usize) -> FileMention {
    let (path, range, range_error) = parse_mention_path(raw);
    FileMention {
        path,
        start,
        end,
        text: format!("@{raw}"),
        range,
        range_error,
    }
}

/// Length of a leading `#digits-digits`, or 0.
fn range_suffix_len(rest: &str) -> usize {
    let Some(body) = rest.strip_prefix('#') else {
        return 0;
    };
    let first = body.bytes().take_while(u8::is_ascii_digit).count();
    if first == 0 || body.as_bytes().get(first) != Some(&b'-') {
        return 0;
    }
    let second = body[first + 1..]
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count();
    if second == 0 {
        return 0;
    }
    1 + first + 1 + second
}

fn mention_at(text: &str, at: usize) -> Option<FileMention> {
    let prefix = text[..at].chars().next_back();
    if prefix.is_some_and(|character| !is_prefix(character)) {
        return None;
    }
    let before = prefix.filter(|character| is_quote(*character));
    if let Some(quote) = text[at + 1..].chars().next().filter(|c| is_quote(*c)) {
        if let Some(close) = closing_quote(text, at + 2, quote).filter(|close| *close > at + 2) {
            let end = close + 1 + range_suffix_len(&text[close + 1..]);
            let inner = &text[at + 2..close];
            if after_quote_ok(&text[end..]) && !inner.contains('@') && inner.trim() == inner {
                let (path, range, range_error) =
                    parse_mention_path(&format!("{inner}{}", &text[close + 1..end]));
                return Some(FileMention {
                    path,
                    start: at,
                    end,
                    text: text[at..end].to_owned(),
                    range,
                    range_error,
                });
            }
        }
    }
    if let Some(quote) = before {
        if let Some(close) = closing_quote(text, at + 1, quote).filter(|close| *close > at + 1) {
            let inner = &text[at + 1..close];
            if inner.contains(char::is_whitespace)
                && !inner.contains('@')
                && inner.trim() == inner
                && after_quote_ok(&text[close + 1..])
            {
                return Some(mention_from(inner, at, at + inner.len() + 1));
            }
        }
    }
    let rest = &text[at + 1..];
    let length = rest
        .find(|character: char| character.is_whitespace() || character == '@')
        .unwrap_or(rest.len());
    let mut raw = &rest[..length];
    // `@a,"@b c"`: a quote opening the next mention is not part of this one.
    if rest[length..].starts_with('@') {
        raw = raw.strip_suffix(QUOTES).unwrap_or(raw);
    }
    let identity = mention_identity(prefix, raw);
    (!identity.is_empty()).then(|| mention_from(identity, at, at + identity.len() + 1))
}

/// Every `@` reference at a word start. Email-like `a@b` is ignored, prose
/// punctuation is not part of a bare reference, and quoted references keep
/// their spaces and punctuation.
#[must_use]
pub fn find_file_mentions(text: &str) -> Vec<FileMention> {
    let mut mentions: Vec<FileMention> = Vec::new();
    let mut resume = 0;
    for (at, _) in text.match_indices('@') {
        if at < resume {
            continue;
        }
        if let Some(mention) = mention_at(text, at) {
            // Never rescan inside a token just consumed.
            resume = mention.end;
            mentions.push(mention);
        }
    }
    mentions
}

/// The reference being typed at `cursor`, a byte offset into `text`.
///
/// Returns `None` when the cursor is not on a character boundary.
#[must_use]
pub fn active_mention(text: &str, cursor: usize) -> Option<FileMention> {
    if cursor == 0 || !text.is_char_boundary(cursor) || cursor > text.len() {
        return None;
    }
    let before = &text[..cursor];
    let line_start = before.rfind('\n').map_or(0, |index| index + 1);
    let line = &before[line_start..];
    // Ordinary typing never scans the draft: every form has an `@` on the
    // cursor's line.
    let at_in_line = line.rfind('@')?;
    let at = line_start + at_in_line;
    let prefix_ok = |position: usize| before[..position].chars().next_back().is_none_or(is_prefix);
    // `@"docs/a b` — a quote opened right after the `@`.
    if let Some(quote) = before[at + 1..].chars().next().filter(|c| is_quote(*c)) {
        let rest = &before[at + 2..];
        if prefix_ok(at) && !rest.contains(quote) {
            let (path, range, range_error) = parse_mention_path(rest);
            return Some(FileMention {
                path,
                start: at,
                end: cursor,
                text: before[at..].to_owned(),
                range,
                range_error,
            });
        }
    }
    // `"@docs/a b` — a quote opened right before the `@`.
    let rest = &before[at + 1..];
    if let Some(quote) = before[..at].chars().next_back().filter(|c| is_quote(*c)) {
        if prefix_ok(at - quote.len_utf8())
            && !rest.contains(quote)
            && rest.contains(char::is_whitespace)
        {
            return Some(mention_from(rest, at, cursor));
        }
    }
    if rest.contains(char::is_whitespace) {
        return None;
    }
    let prefix = before[..at].chars().next_back();
    if prefix.is_some_and(|character| !is_prefix(character)) {
        return None;
    }
    let identity = mention_identity(prefix, rest);
    Some(mention_from(identity, at, at + identity.len() + 1))
}

/// Whether a reference could name an agent: a bare name, never a path, a
/// dotted name or a ranged reference. A catalog must still confirm it.
#[must_use]
pub fn is_bare_agent_name(mention: &FileMention) -> bool {
    mention.range.is_none()
        && mention.range_error.is_none()
        && !mention.path.contains(['\\', '/', '.'])
}

/// Appends OpenCode's one-based `start`/`end` query to a file URI. This is
/// the OpenCode dialect only; plain-text harnesses never build the URI.
#[must_use]
pub fn with_line_range(uri: &str, range: Option<LineRange>) -> String {
    match range {
        None => uri.to_owned(),
        Some(range) => format!(
            "{uri}{}start={}&end={}",
            if uri.contains('?') { '&' } else { '?' },
            range.start,
            range.end
        ),
    }
}

/// Ranks server-listed relative paths for a partial reference: path
/// prefixes, then base-name prefixes, then substrings; shorter first.
#[must_use]
pub fn rank_paths<'a>(candidates: &'a [String], partial: &str, limit: usize) -> Vec<&'a str> {
    let needle = partial.to_lowercase().replace('\\', "/");
    let mut scored: Vec<(u8, &str)> = candidates
        .iter()
        .filter_map(|path| {
            let normalized = path.to_lowercase().replace('\\', "/");
            let base = normalized.rsplit('/').next().unwrap_or(&normalized);
            let score = if needle.is_empty() {
                3
            } else if normalized.starts_with(&needle) {
                0
            } else if base.starts_with(&needle) {
                1
            } else if normalized.contains(&needle) {
                2
            } else {
                return None;
            };
            Some((score, path.as_str()))
        })
        .collect();
    scored.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then(left.1.len().cmp(&right.1.len()))
            .then_with(|| left.1.cmp(right.1))
    });
    scored.truncate(limit);
    scored.into_iter().map(|(_, path)| path).collect()
}

/// The server's path syntax, decided from its own spelling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServerPathShape {
    /// `/`-rooted paths.
    Posix,
    /// Drive-letter or UNC paths.
    Windows,
}

/// Drive-letter and UNC paths are Windows; everything else is POSIX.
#[must_use]
pub fn server_path_shape(path: &str) -> ServerPathShape {
    let bytes = path.as_bytes();
    let drive = bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/');
    if drive || path.starts_with("\\\\") {
        ServerPathShape::Windows
    } else {
        ServerPathShape::Posix
    }
}

/// Whether a path is absolute under either server syntax.
#[must_use]
pub fn is_server_absolute(path: &str) -> bool {
    path.starts_with('/') || server_path_shape(path) == ServerPathShape::Windows
}

fn comparable(path: &str, shape: ServerPathShape) -> String {
    let normalized = path.replace('\\', "/");
    match shape {
        ServerPathShape::Windows => normalized.to_lowercase(),
        ServerPathShape::Posix => normalized,
    }
}

/// `path` relative to `directory`, forward-slashed, or `None` when it lies
/// outside. Windows comparison ignores case, as that server would.
#[must_use]
pub fn relative_server_path(directory: &str, path: &str) -> Option<String> {
    let shape = server_path_shape(directory);
    let directory = comparable(directory, shape);
    let prefix = if directory.ends_with('/') {
        directory
    } else {
        format!("{directory}/")
    };
    let full = comparable(path, shape);
    if !full.starts_with(&prefix) {
        return None;
    }
    // Slice the original spelling, keeping the user's case.
    Some(path.replace('\\', "/")[prefix.len()..].to_owned())
}

/// Resolves a typed reference to the server URI OpenCode reads.
///
/// `directory` is the session's directory in its server's spelling. This
/// is the OpenCode dialect; callers serving another harness must use
/// `reference_uri_with_dialect`, which refuses to build a URI for a
/// plain-text harness.
///
/// # Errors
///
/// Refuses an invalid range, traversal, a path outside the project and a
/// directory that is not absolute on its server.
pub fn reference_uri(directory: &str, mention: &FileMention) -> Result<String, ReferenceError> {
    reference_uri_with_dialect(directory, mention, MentionDialect::OpenCodeUri)
}

/// Resolves a typed reference under one mention dialect.
///
/// Only the OpenCode URI dialect builds a server URI, with its one-based
/// `start`/`end` line-range query. A plain-text harness takes no URI: the
/// typed text is sent unchanged, so this fails closed with
/// `ReferenceError::NoUriDialect` rather than emitting another
/// harness' URI.
///
/// `directory` is the session's directory in its server's spelling.
///
/// # Errors
///
/// Refuses an invalid range, traversal, a path outside the project, a
/// directory that is not absolute on its server, and every plain-text
/// dialect.
pub fn reference_uri_with_dialect(
    directory: &str,
    mention: &FileMention,
    dialect: MentionDialect,
) -> Result<String, ReferenceError> {
    if !dialect.uses_open_code_uri() {
        return Err(ReferenceError::NoUriDialect);
    }
    if let Some(error) = &mention.range_error {
        return Err(ReferenceError::InvalidRange(error.clone()));
    }
    let path = mention.path.as_str();
    if path.is_empty() {
        return Err(ReferenceError::Empty);
    }
    if path.split(['/', '\\']).any(|segment| segment == "..") {
        return Err(ReferenceError::Traversal);
    }
    if !is_server_absolute(directory) {
        return Err(ReferenceError::InvalidDirectory);
    }
    let relative = if is_server_absolute(path) {
        relative_server_path(directory, path).ok_or(ReferenceError::OutsideProject)?
    } else {
        path.to_owned()
    };
    let uri = crate::server_file_uri_with_dialect(directory, &relative, dialect)
        .ok_or(ReferenceError::InvalidDirectory)?;
    Ok(with_line_range(&uri, mention.range))
}

/// The server references a whole draft carries.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DraftReferences {
    /// File references, in draft order.
    pub files: Vec<harness_api::PromptFileAttachment>,
    /// Agent references, in draft order.
    pub agents: Vec<harness_api::PromptAgentAttachment>,
}

/// The reference a draft was refused for, and why.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RefusedReference {
    /// The offending reference, with its span in the draft.
    pub mention: FileMention,
    /// Why it cannot be sent.
    pub error: ReferenceError,
}

/// Builds the server references for every `@` in a draft, in the OpenCode
/// dialect. Harnesses reporting another dialect must use
/// `draft_references_with_policy` with their reported policy.
///
/// A bare name is an agent only when `agents`, the catalog for the
/// session's own location, lists it; otherwise it is a file. Mention spans
/// are serialized in UTF-16 code units, the offsets OpenCode's own clients
/// send.
///
/// # Errors
///
/// Fails closed on the first reference that cannot be sent, so a draft is
/// never submitted with a reference silently dropped.
pub fn draft_references(
    text: &str,
    directory: &str,
    agents: &std::collections::HashSet<String>,
) -> Result<DraftReferences, Box<RefusedReference>> {
    draft_references_with_policy(
        text,
        directory,
        agents,
        PromptPolicy::new(0, &[], MentionDialect::OpenCodeUri),
    )
}

/// Builds the server references for every `@` in a draft, under a
/// harness' reported prompt policy.
///
/// The OpenCode URI dialect behaves exactly as `draft_references`:
/// file URIs with one-based `start`/`end` queries and mention spans in
/// UTF-16 code units. A plain-text dialect extracts nothing: the result
/// carries no file or agent attachments, and the caller sends the typed
/// text unchanged. No OpenCode URI or span is ever built for it.
///
/// # Errors
///
/// Fails closed on the first reference that cannot be sent, so a draft is
/// never submitted with a reference silently dropped.
pub fn draft_references_with_policy(
    text: &str,
    directory: &str,
    agents: &std::collections::HashSet<String>,
    policy: PromptPolicy,
) -> Result<DraftReferences, Box<RefusedReference>> {
    if !policy.mention_dialect.uses_open_code_uri() {
        return Ok(DraftReferences::default());
    }
    let mut references = DraftReferences::default();
    for mention in find_file_mentions(text) {
        let span = harness_api::PromptMention {
            start: byte_to_utf16(text, mention.start).unwrap_or_default() as u64,
            end: byte_to_utf16(text, mention.end).unwrap_or_default() as u64,
            text: mention.text.clone(),
        };
        if is_bare_agent_name(&mention) && agents.contains(&mention.path) {
            references.agents.push(harness_api::PromptAgentAttachment {
                name: mention.path,
                mention: Some(span),
            });
            continue;
        }
        let uri = match reference_uri_with_dialect(directory, &mention, policy.mention_dialect) {
            Ok(uri) => uri,
            Err(error) => return Err(Box::new(RefusedReference { mention, error })),
        };
        references.files.push(harness_api::PromptFileAttachment {
            uri,
            name: Some(mention.path),
            mention: Some(span),
            ..harness_api::PromptFileAttachment::default()
        });
    }
    Ok(references)
}

/// Converts a UTF-16 code-unit offset to a byte offset, or `None` when it
/// falls inside a surrogate pair or past the end.
#[must_use]
pub fn utf16_to_byte(text: &str, units: usize) -> Option<usize> {
    let mut counted = 0;
    for (byte, character) in text.char_indices() {
        match counted.cmp(&units) {
            Ordering::Equal => return Some(byte),
            Ordering::Greater => return None,
            Ordering::Less => counted += character.len_utf16(),
        }
    }
    (counted == units).then_some(text.len())
}

/// Converts a byte offset to UTF-16 code units, or `None` off a boundary.
#[must_use]
pub fn byte_to_utf16(text: &str, byte: usize) -> Option<usize> {
    text.get(..byte).map(|prefix| prefix.encode_utf16().count())
}

/// Converts a character (scalar value) offset to a byte offset.
#[must_use]
pub fn char_to_byte(text: &str, characters: usize) -> Option<usize> {
    text.char_indices()
        .map(|(byte, _)| byte)
        .chain(std::iter::once(text.len()))
        .nth(characters)
}

/// Converts a byte offset to a character offset, or `None` off a boundary.
#[must_use]
pub fn byte_to_char(text: &str, byte: usize) -> Option<usize> {
    text.get(..byte).map(|prefix| prefix.chars().count())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod dialect_tests {
    use harness_api::MentionDialect;
    use harness_api::PromptPolicy;

    #[test]
    fn plain_text_dialect_sends_typed_text_unchanged() {
        let agents = std::collections::HashSet::from(["reviewer".to_owned()]);
        let text = "ask @reviewer to read @src/a.rs";
        let references =
            super::draft_references_with_policy(text, "/srv/app", &agents, PromptPolicy::default())
                .expect("plain text extracts no references");
        assert!(references.files.is_empty(), "{references:?}");
        assert!(references.agents.is_empty(), "{references:?}");
        // The caller sends the draft text itself, unchanged.
        assert_eq!(text, "ask @reviewer to read @src/a.rs");
    }

    #[test]
    fn plain_text_dialect_never_builds_an_opencode_uri() {
        let mention = super::find_file_mentions("read @a.rs")
            .into_iter()
            .next()
            .expect("one mention");
        assert_eq!(
            super::reference_uri_with_dialect("/srv/app", &mention, MentionDialect::PlainText),
            Err(super::ReferenceError::NoUriDialect)
        );
    }

    #[test]
    fn the_opencode_backend_report_still_builds_uris() {
        let policy = backend_opencode::open_code_prompt_policy();
        assert_eq!(policy.mention_dialect, MentionDialect::OpenCodeUri);
        let mention = super::find_file_mentions("read @a.rs#2-4")
            .into_iter()
            .next()
            .expect("one mention");
        assert_eq!(
            super::reference_uri_with_dialect("/srv/app", &mention, policy.mention_dialect)
                .as_deref(),
            Ok("file:///srv/app/a.rs?start=2&end=4")
        );
    }
}
