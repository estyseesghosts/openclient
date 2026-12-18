//! One-use OpenCode v2 pairing links.
//!
//! `opencode pair` prints `<base>/auth/connect/<code>`. A JSON request to that
//! path consumes the code (it expires after five minutes and works once) and
//! returns a session token, which the server then accepts as the HTTP Basic
//! password wherever its own password is accepted. See OpenCode v2.3
//! `packages/protocol/src/groups/server.ts` (`server.connect`),
//! `packages/server/src/handlers/server.ts` and `packages/server/src/auth.ts`.
//! The server does not accept a Bearer header (`middleware/authorization.ts`
//! reads only Basic credentials), so the token is used as a Basic password.

use secrets::SecretString;
use thiserror::Error;
use url::Url;

/// The path every pairing link ends with, before the code.
const CONNECT_PATH: &str = "/auth/connect/";

/// A parsed pairing link: the server base it belongs to and its code.
///
/// The base keeps any reverse-proxy path prefix
/// (`https://host/opencode/auth/connect/…` pairs `https://host/opencode`).
#[derive(Debug)]
pub struct PairingLink {
    base: String,
    code: SecretString,
}

impl PairingLink {
    /// Parses a link as printed by `opencode pair`.
    ///
    /// Credentials in the URL, a query or a fragment are refused: none of them
    /// belongs in a pairing link, and each could leak a secret into history
    /// or logs.
    ///
    /// # Errors
    ///
    /// Returns [`PairingLinkError`] when the link is not an http or https URL with
    /// a host, it carries credentials, a query, or a fragment, or its path has no
    /// connect route with a code.
    pub fn parse(link: &str) -> Result<Self, PairingLinkError> {
        let url = Url::parse(link.trim()).map_err(|_| PairingLinkError::NotAUrl)?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err(PairingLinkError::EmbeddedCredentials);
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(PairingLinkError::UnexpectedParts);
        }
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return Err(PairingLinkError::NotAUrl);
        }
        let path = url.path();
        let Some(at) = path.rfind(CONNECT_PATH) else {
            return Err(PairingLinkError::NotAPairingLink);
        };
        let code = &path[at + CONNECT_PATH.len()..];
        if code.is_empty() || code.contains('/') {
            return Err(PairingLinkError::NotAPairingLink);
        }
        let code = percent_decode(code).ok_or(PairingLinkError::NotAPairingLink)?;
        let mut base = url.clone();
        base.set_path(&path[..at]);
        let base = base.as_str().trim_end_matches('/').to_owned();
        Ok(Self {
            base,
            code: SecretString::new(code),
        })
    }

    /// The server base URL, without a trailing slash.
    #[must_use]
    pub fn base(&self) -> &str {
        &self.base
    }

    /// The one-use code. Never log it.
    #[must_use]
    pub const fn code(&self) -> &SecretString {
        &self.code
    }
}

fn percent_decode(segment: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(segment.len());
    let mut input = segment.bytes();
    while let Some(byte) = input.next() {
        if byte == b'%' {
            let high = char::from(input.next()?).to_digit(16)?;
            let low = char::from(input.next()?).to_digit(16)?;
            bytes.push(u8::try_from(high * 16 + low).ok()?);
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).ok()
}

/// Why a pairing link was refused before any request.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum PairingLinkError {
    /// Not an absolute HTTP(S) URL.
    #[error("the pairing link is not an http or https address")]
    NotAUrl,
    /// It does not end in `/auth/connect/<code>`.
    #[error("the address is not an OpenCode pairing link (…/auth/connect/<code>)")]
    NotAPairingLink,
    /// A user name or password was embedded in the link.
    #[error("the pairing link contains a user name or password; remove it")]
    EmbeddedCredentials,
    /// A query or fragment was present.
    #[error("the pairing link has extra query or fragment parts")]
    UnexpectedParts,
}

#[cfg(test)]
mod tests {
    use super::PairingLink;
    use super::PairingLinkError;

    #[test]
    fn links_keep_the_proxy_prefix_and_refuse_leaky_parts() {
        let link = PairingLink::parse("https://box.ts.net/opencode/auth/connect/abc_DEF-1")
            .expect("prefixed");
        assert_eq!(link.base(), "https://box.ts.net/opencode");
        assert_eq!(link.code().expose(), "abc_DEF-1");
        let root = PairingLink::parse("http://127.0.0.1:4096/auth/connect/x%2Dy").expect("root");
        assert_eq!(root.base(), "http://127.0.0.1:4096");
        assert_eq!(root.code().expose(), "x-y");
        for (bad, expected) in [
            (
                "https://u:p@box/auth/connect/c",
                PairingLinkError::EmbeddedCredentials,
            ),
            (
                "https://box/auth/connect/c?next=/",
                PairingLinkError::UnexpectedParts,
            ),
            (
                "https://box/auth/connect/c#x",
                PairingLinkError::UnexpectedParts,
            ),
            (
                "https://box/auth/connect/",
                PairingLinkError::NotAPairingLink,
            ),
            ("https://box/api/info", PairingLinkError::NotAPairingLink),
            ("ftp://box/auth/connect/c", PairingLinkError::NotAUrl),
            ("not a link", PairingLinkError::NotAUrl),
        ] {
            assert_eq!(
                PairingLink::parse(bad).map(|_| ()).unwrap_err(),
                expected,
                "{bad}"
            );
        }
        assert!(!format!("{:?}", root.code()).contains("x-y"));
    }
}
