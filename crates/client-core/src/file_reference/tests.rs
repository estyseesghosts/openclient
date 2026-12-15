//! Cases ported from Margarita's `src/domain/file-reference.test.ts` and
//! `server-path.test.ts`, with offsets in UTF-8 bytes.

use super::active_mention;
use super::byte_to_char;
use super::byte_to_utf16;
use super::char_to_byte;
use harness_api::MentionDialect;
use harness_api::PromptPolicy;

use super::draft_references_with_policy;
use super::find_file_mentions;
use super::is_bare_agent_name;
use super::parse_mention_path;
use super::rank_paths;
use super::reference_uri_with_dialect;
use super::relative_server_path;
use super::utf16_to_byte;
use super::with_line_range;
use super::FileMention;
use super::LineRange;
use super::ReferenceError;

/// The OpenCode dialect, spelled out: these cases pin its URI, line-range
/// and UTF-16 span behaviour.
fn reference_uri(
    directory: &str,
    mention: &super::FileMention,
) -> Result<String, super::ReferenceError> {
    reference_uri_with_dialect(directory, mention, MentionDialect::OpenCodeUri)
}

fn draft_references(
    text: &str,
    directory: &str,
    agents: &std::collections::HashSet<String>,
) -> Result<super::DraftReferences, Box<super::RefusedReference>> {
    draft_references_with_policy(
        text,
        directory,
        agents,
        PromptPolicy::new(0, &[], MentionDialect::OpenCodeUri),
    )
}

fn paths(text: &str) -> Vec<String> {
    let mentions = find_file_mentions(text);
    for mention in &mentions {
        assert_eq!(
            &text[mention.start..mention.end],
            mention.text,
            "span in {text:?}"
        );
    }
    mentions.into_iter().map(|mention| mention.path).collect()
}

fn one(text: &str) -> FileMention {
    let mut mentions = find_file_mentions(text);
    assert_eq!(mentions.len(), 1, "{text:?}: {mentions:?}");
    let mention = mentions.remove(0);
    assert_eq!(&text[mention.start..mention.end], mention.text);
    mention
}

#[test]
fn emails_and_code_are_not_mentions() {
    assert_eq!(
        paths("look at @src/a.ts and mail me@x.com @b"),
        ["src/a.ts", "b"]
    );
    assert!(paths("mail me@x.com or a@b.com").is_empty());
    assert!(paths("use user@host for ssh").is_empty());
    assert!(paths("mail \"me@x.com and you\" ok").is_empty());
    assert!(paths("punctuation @, and @.").is_empty());
}

#[test]
fn bare_mentions_drop_trailing_prose_and_keep_ranges() {
    assert_eq!(paths("Read @src/main.ts, please"), ["src/main.ts"]);
    assert_eq!(paths("See @src/a.ts."), ["src/a.ts"]);
    let ranged = one("see (@src/a.ts#20-45).");
    assert_eq!(ranged.path, "src/a.ts");
    assert_eq!(ranged.range, Some(LineRange { start: 20, end: 45 }));
    assert_eq!(ranged.text, "@src/a.ts#20-45");
    for text in ["ask @reviewer, then", "ask @reviewer.", "(@reviewer)"] {
        let mention = one(text);
        assert_eq!(mention.path, "reviewer");
        assert!(is_bare_agent_name(&mention));
    }
}

#[test]
fn a_quote_before_mention_span_includes_the_closing_quote() {
    let text = "see \"@my file.txt\" now";
    let mentions = find_file_mentions(text);
    assert_eq!(mentions.len(), 1);
    let mention = &mentions[0];
    assert_eq!(mention.path, "my file.txt");
    assert_eq!(
        &text[mention.start..mention.end],
        mention.text,
        "the span and the token must be the same slice of the draft"
    );
    assert_eq!(mention.text, "\"@my file.txt\"".trim_start_matches('"'));
}

#[test]
fn relative_windows_path_with_expanding_lowercase_keeps_the_slice_aligned() {
    // 'İ' lowercases to two chars (three bytes), so a byte offset measured
    // in the lowercased spelling must not slice the original path.
    assert_eq!(
        relative_server_path(
            "C:\\work\\\u{130}dizin",
            "C:\\work\\\u{130}dizin\\src\\a.txt"
        )
        .as_deref(),
        Some("src/a.txt")
    );
}

#[test]
fn quoted_mentions_keep_spaces_punctuation_and_unicode() {
    assert_eq!(paths("See `@src/a,b.ts` now"), ["src/a,b.ts"]);
    assert_eq!(paths("Open \"@docs/a(b).md\""), ["docs/a(b).md"]);
    assert_eq!(
        paths("read \"@docs/design notes.md\" please"),
        ["docs/design notes.md"]
    );
    assert_eq!(paths("open '@src/café menu.ts'"), ["src/café menu.ts"]);
    assert_eq!(
        paths("😀 \"@C:\\work\\my docs\\a b.md\""),
        ["C:\\work\\my docs\\a b.md"]
    );
    let ranged = one("see @\"docs/design notes.md\"#2-4, ok");
    assert_eq!(ranged.path, "docs/design notes.md");
    assert_eq!(ranged.range, Some(LineRange { start: 2, end: 4 }));
    assert_eq!(ranged.text, "@\"docs/design notes.md\"#2-4");
    let inside = one("see \"@docs/a b.md#10-12\"");
    assert_eq!(inside.path, "docs/a b.md");
    assert_eq!(inside.range, Some(LineRange { start: 10, end: 12 }));
}

#[test]
fn unmatched_quotes_never_swallow_the_prompt() {
    assert_eq!(paths("say \"@a.md and keep going"), ["a.md"]);
    assert_eq!(paths("say \"@a.md and \"quoted\" text")[0], "a.md");
    assert_eq!(paths("say @\"a.md and more")[0], "\"a.md");
}

#[test]
fn adjacent_mentions_have_independent_spans() {
    assert_eq!(
        paths("@reviewer,@src/a.ts#2-4 @other"),
        ["reviewer", "src/a.ts", "other"]
    );
    assert_eq!(paths("mail a@b.com,@reviewer"), ["reviewer"]);
}

#[test]
fn invalid_ranges_are_reported_and_never_sent() {
    for raw in ["a.ts#0-5", "a.ts#5-2", "a.ts#1-99999999999"] {
        let (path, range, error) = parse_mention_path(raw);
        assert_eq!(path, raw, "the token is kept whole");
        assert!(range.is_none());
        assert!(error.is_some(), "{raw}");
    }
    assert_eq!(
        parse_mention_path("a.ts#heading"),
        ("a.ts#heading".into(), None, None)
    );
    let mention = one("see @a.ts#5-2");
    assert!(!is_bare_agent_name(&mention));
    assert!(matches!(
        reference_uri("/srv/app", &mention),
        Err(ReferenceError::InvalidRange(_))
    ));
}

#[test]
fn completion_follows_the_cursor_anywhere_in_the_draft() {
    let active = active_mention("see @sr", 7).expect("typing");
    assert_eq!(
        (active.path.as_str(), active.start, active.end),
        ("sr", 4, 7)
    );
    assert_eq!(active_mention("see @src done", 13), None);
    assert_eq!(active_mention("a@b", 3), None);
    // A cursor in the middle of the draft, before later text.
    let text = "fix @src/ma and then @other";
    let middle = active_mention(text, "fix @src/ma".len()).expect("middle");
    assert_eq!(middle.path, "src/ma");
    // An earlier line's mention is not active on a later line.
    assert_eq!(active_mention("@old\nplain prose", 16), None);
    let open = active_mention("look @\"docs/design no", 21).expect("open quote");
    assert_eq!((open.path.as_str(), open.start), ("docs/design no", 5));
    let before = active_mention("line one\n\"@a b", 14).expect("quote before");
    assert_eq!(before.path, "a b");
    // A cursor inside a multi-byte character is refused, not sliced.
    assert_eq!(active_mention("@é", 2), None);
    // A stale cursor past the end of a shrunk draft is refused, not sliced.
    assert_eq!(active_mention("abc", 100), None);
    assert_eq!(active_mention("@é", usize::MAX), None);
}

#[test]
fn cursor_units_convert_explicitly() {
    let text = "😀 @é";
    // 😀 is 4 bytes, 2 UTF-16 units, 1 character.
    let at = text.find('@').expect("at");
    assert_eq!(at, 5);
    assert_eq!(byte_to_utf16(text, at), Some(3));
    assert_eq!(utf16_to_byte(text, 3), Some(5));
    assert_eq!(utf16_to_byte(text, 1), None, "inside a surrogate pair");
    assert_eq!(byte_to_char(text, at), Some(2));
    assert_eq!(char_to_byte(text, 2), Some(5));
    assert_eq!(char_to_byte(text, 4), Some(text.len()));
    assert_eq!(byte_to_utf16(text, 1), None, "inside a UTF-8 sequence");
}

#[test]
fn ranking_prefers_prefix_then_basename_then_substring() {
    let candidates: Vec<String> = ["docs/app.md", "src/app.ts", "app.ts", "other.rs"]
        .map(String::from)
        .to_vec();
    assert_eq!(
        rank_paths(&candidates, "app", 10),
        ["app.ts", "src/app.ts", "docs/app.md"]
    );
    assert_eq!(rank_paths(&candidates, "src/", 1), ["src/app.ts"]);
}

#[test]
fn uris_use_the_servers_path_rules_not_this_machines() {
    // A Windows client talking to a Linux server.
    let linux = one("read @\"src/a b.rs\"#2-4");
    assert_eq!(
        reference_uri("/srv/app", &linux).as_deref(),
        Ok("file:///srv/app/src/a%20b.rs?start=2&end=4")
    );
    // A Linux client talking to a Windows server, with an absolute path in
    // the project spelled in another case.
    let windows = one("read \"@c:\\Work\\App\\src\\main.rs\"");
    assert_eq!(
        reference_uri("C:\\work\\app", &windows).as_deref(),
        Ok("file:///C:/work/app/src/main.rs")
    );
    let unc = one("read @docs/a.md");
    assert_eq!(
        reference_uri("\\\\host\\share\\app", &unc).as_deref(),
        Ok("file://host/share/app/docs/a.md")
    );
    assert_eq!(
        with_line_range("file:///w/a.ts?x=1", Some(LineRange { start: 2, end: 3 })),
        "file:///w/a.ts?x=1&start=2&end=3"
    );
}

#[test]
fn traversal_and_paths_outside_the_project_are_refused() {
    for (directory, text, expected) in [
        ("/srv/app", "@../etc/passwd", ReferenceError::Traversal),
        ("/srv/app", "@src/../../x", ReferenceError::Traversal),
        ("/srv/app", "@/etc/passwd", ReferenceError::OutsideProject),
        (
            "/srv/app",
            "\"@C:\\work\\a b.rs\"",
            ReferenceError::OutsideProject,
        ),
        ("C:\\work", "@/srv/app/a.rs", ReferenceError::OutsideProject),
        (
            "C:\\work",
            "@D:\\other\\a.rs",
            ReferenceError::OutsideProject,
        ),
        ("relative", "@a.rs", ReferenceError::InvalidDirectory),
    ] {
        let mention = one(text);
        assert_eq!(reference_uri(directory, &mention), Err(expected), "{text}");
    }
    assert_eq!(relative_server_path("/srv/app", "/srv/application/a"), None);
    // Encoding never lets a path smuggle a query or fragment.
    let tricky = one("@\"a?b#c.rs\"");
    assert_eq!(
        reference_uri("/srv/app", &tricky).as_deref(),
        Ok("file:///srv/app/a%3Fb%23c.rs")
    );
}

#[test]
fn a_draft_becomes_server_references_with_utf16_spans() {
    let agents = std::collections::HashSet::from(["reviewer".to_owned()]);
    let text = "😀 ask @reviewer to read @\"src/a b.rs\"#2-4 and @notes";
    let references = draft_references(text, "/srv/app", &agents).expect("references");
    assert_eq!(references.agents.len(), 1);
    assert_eq!(references.agents[0].name, "reviewer");
    let span = references.agents[0].mention.as_ref().expect("span");
    // 😀 counts as two UTF-16 units: "😀 ask " is 7 units.
    assert_eq!((span.start, span.end), (7, 16));
    let files: Vec<_> = references.files.iter().map(|f| f.uri.as_str()).collect();
    assert_eq!(
        files,
        [
            "file:///srv/app/src/a%20b.rs?start=2&end=4",
            "file:///srv/app/notes"
        ]
    );
    // One bad reference refuses the whole draft rather than dropping it.
    let refused = draft_references("read @a.rs and @../x", "/srv/app", &agents);
    assert!(matches!(
        refused.map_err(|refused| refused.error),
        Err(super::ReferenceError::Traversal)
    ));
}
