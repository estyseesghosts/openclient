//! `@` tokens, agents and server file URIs.
//!
//! Parsing a draft's references lives in [`crate::file_reference`].
//!
//! Nothing here reads this machine's filesystem. Paths come from the server and
//! are turned into the server's own `file:` URLs.

use harness_api::AgentInfo;
use harness_api::AgentMode;
use harness_api::MentionDialect;

/// The token to insert for a mention, in the grammar of
/// [`crate::file_reference`].
///
/// A name stays bare unless bare parsing would change it: whitespace, a
/// leading quote or trailing prose punctuation. A quoted name uses the first
/// quote character it does not contain, because the grammar has no escapes;
/// backslashes stay literal, as Windows paths need.
///
/// Returns `None` when the name needs quotes but contains all three quote
/// characters: no token the grammar parses could round-trip it, so the
/// caller must refuse the insertion instead of sending a truncated name.
#[must_use]
pub fn mention_token(name: &str) -> Option<String> {
    let needs_quotes = name.contains(char::is_whitespace)
        || name.starts_with(['"', '\'', '`'])
        || name.ends_with([',', '.', ';', ':', '!', '?', ')', ']', '}', '"', '\'', '`']);
    if !needs_quotes {
        return Some(format!("@{name}"));
    }
    let quote = ['"', '\'', '`']
        .into_iter()
        .find(|quote| !name.contains(*quote))?;
    Some(format!("@{quote}{name}{quote}"))
}

/// Agents that may be mentioned: visible, and usable as a subagent.
#[must_use]
pub fn mentionable_agents<'a>(agents: &'a [AgentInfo], query: &str) -> Vec<&'a AgentInfo> {
    let query = query.to_lowercase();
    agents
        .iter()
        .filter(|agent| !agent.hidden && agent.mode != AgentMode::Primary)
        .filter(|agent| {
            agent.id.to_lowercase().contains(&query) || agent.name.to_lowercase().contains(&query)
        })
        .collect()
}

/// The server's `file:` URL under one mention dialect.
///
/// Only the OpenCode URI dialect builds a URI. Every other dialect
/// returns `None`, so a plain-text harness never receives an OpenCode
/// URI.
#[must_use]
pub fn server_file_uri_with_dialect(
    directory: &str,
    relative: &str,
    dialect: MentionDialect,
) -> Option<String> {
    match dialect {
        MentionDialect::OpenCodeUri => server_file_uri(directory, relative),
        MentionDialect::PlainText => None,
    }
}

/// The server's `file:` URL for a path the server listed under `directory`,
/// in the OpenCode dialect.
///
/// The directory is in the server's spelling, which may be Windows or POSIX
/// whatever this machine is. A path that climbs out is refused. Callers
/// serving a harness that did not report the OpenCode URI dialect must use
/// `server_file_uri_with_dialect`, which fails closed for them.
#[must_use]
fn server_file_uri(directory: &str, relative: &str) -> Option<String> {
    if relative.trim_matches(['/', '\\']).is_empty() {
        return None;
    }
    if relative.split(['/', '\\']).any(|part| part == "..") {
        return None;
    }
    let windows = directory.as_bytes().get(1) == Some(&b':') || directory.starts_with("\\\\");
    let unc = directory.starts_with("\\\\");
    let (directory, relative) = if windows {
        (directory.replace('\\', "/"), relative.replace('\\', "/"))
    } else {
        (directory.to_owned(), relative.to_owned())
    };
    let joined = format!(
        "{}/{}",
        directory.trim_end_matches('/'),
        relative.trim_start_matches('/').trim_end_matches('/')
    );
    // Only a Windows UNC path keeps its double slash as a host
    // (file://server/share). A POSIX directory spelled with a
    // leading double slash is still a local path, so its slashes
    // collapse into the triple-slash local form.
    let (prefix, body): (&str, &str) = if unc && joined.starts_with("//") {
        ("file:", &joined)
    } else if joined.starts_with('/') {
        ("file:///", joined.trim_start_matches('/'))
    } else if windows {
        ("file:///", &joined)
    } else {
        return None;
    };
    let mut uri = String::from(prefix);
    for byte in body.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/:".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            uri.push_str(&format!("%{byte:02X}"));
        }
    }
    Some(uri)
}

#[cfg(test)]
mod tests {
    use super::mention_token;
    use super::server_file_uri;
    use super::server_file_uri_with_dialect;

    #[test]
    fn tokens_parse_back_to_the_same_name() {
        for name in [
            "src/lib.rs",
            "src/my file.rs",
            "a \"b\"",
            "it's \"here\"",
            r"C:\work\my docs\a b.md",
            "notes.",
            "\"quoted",
        ] {
            let token = mention_token(name).expect("token");
            let text = format!("see {token} now");
            let found = crate::file_reference::find_file_mentions(&text);
            assert_eq!(found.len(), 1, "{token}");
            assert_eq!(found[0].path, name, "{token}");
        }
        assert_eq!(mention_token("src/lib.rs").as_deref(), Some("@src/lib.rs"));
        assert_eq!(
            mention_token("src/my file.rs").as_deref(),
            Some("@\"src/my file.rs\"")
        );
        // A name containing every quote character cannot be quoted in a
        // grammar with no escapes, so no token is offered for it.
        assert_eq!(mention_token("a \"b\" 'c' `d` e"), None);
    }

    #[test]
    fn uris_follow_the_servers_path_syntax() {
        assert_eq!(
            server_file_uri("C:\\work\\app", "src\\a b.rs").as_deref(),
            Some("file:///C:/work/app/src/a%20b.rs")
        );
        assert_eq!(
            server_file_uri("/srv/app", "dir/").as_deref(),
            Some("file:///srv/app/dir")
        );
        assert_eq!(server_file_uri("/srv/app", "../etc/passwd"), None);
        assert_eq!(
            server_file_uri("//srv/app", "a.rs").as_deref(),
            Some("file:///srv/app/a.rs"),
            "a POSIX double slash is a path, not a host"
        );
        assert_eq!(server_file_uri("/srv/app", ""), None);
        assert_eq!(server_file_uri("/srv/app", "///"), None);
        assert_eq!(server_file_uri("relative", "a"), None);
        assert_eq!(
            server_file_uri_with_dialect(
                "/srv/app",
                "a.rs",
                harness_api::MentionDialect::PlainText
            ),
            None,
            "a plain-text harness never receives an OpenCode URI"
        );
        assert_eq!(
            server_file_uri_with_dialect(
                "/srv/app",
                "a.rs",
                harness_api::MentionDialect::OpenCodeUri
            )
            .as_deref(),
            Some("file:///srv/app/a.rs")
        );
    }
}
