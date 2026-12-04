//! Turning a `file:` reference back into the path Codex should read.
//!
//! References arrive as the URIs `client-core` builds: percent-encoded, with
//! an optional one-based `start`/`end` line query.

/// The path and, when the URI asked for lines, a note naming them. `None`
/// when the escapes do not decode to a path that can be quoted.
pub(crate) fn reference(uri: &str) -> Option<String> {
    let (path, query) = match uri.strip_prefix("file:") {
        Some(rest) => {
            let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
            let path = match rest.strip_prefix("///") {
                // `file:///C:/x` names a drive, `file:///x` a rooted path.
                Some(tail) if tail.as_bytes().get(1) == Some(&b':') => decode(tail)?,
                Some(tail) => format!("/{}", decode(tail)?),
                None => decode(rest)?,
            };
            (path, query)
        }
        None => (uri.to_owned(), ""),
    };
    if path.is_empty() || path.chars().any(|c| c.is_control() || c == '"') {
        return None;
    }
    let line = |name: &str| {
        query.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            (key == name).then(|| value.parse::<u32>().ok()).flatten()
        })
    };
    Some(match (line("start"), line("end")) {
        (Some(start), Some(end)) => format!("@\"{path}\" (lines {start}-{end})"),
        _ => format!("@\"{path}\""),
    })
}

fn decode(text: &str) -> Option<String> {
    let mut bytes = text.bytes();
    let mut decoded = Vec::with_capacity(text.len());
    while let Some(byte) = bytes.next() {
        if byte != b'%' {
            decoded.push(byte);
            continue;
        }
        let high = char::from(bytes.next()?).to_digit(16)?;
        let low = char::from(bytes.next()?).to_digit(16)?;
        decoded.push(u8::try_from(high * 16 + low).ok()?);
    }
    String::from_utf8(decoded).ok()
}

#[cfg(test)]
mod tests {
    use super::reference;

    #[test]
    fn server_uris_become_the_paths_they_were_built_from() {
        for (uri, shown) in [
            ("file:///C:/work/a%20b.rs", "@\"C:/work/a b.rs\""),
            ("file:///srv/%C3%A9", "@\"/srv/é\""),
            ("file://host/share/a", "@\"//host/share/a\""),
            ("file:///srv/a?start=2&end=4", "@\"/srv/a\" (lines 2-4)"),
        ] {
            assert_eq!(reference(uri).as_deref(), Some(shown), "{uri}");
        }
    }

    #[test]
    fn unquotable_or_broken_references_are_refused() {
        for uri in [
            "file:///a%0Ab",
            "file:///a%22b",
            "file:///a%2",
            "file:///%FF",
        ] {
            assert_eq!(reference(uri), None, "{uri}");
        }
    }
}
