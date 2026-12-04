use reqwest::RequestBuilder;
pub use secrets::SecretString;

/// Request credential for one server.
///
/// The value is injected at request time and is never serialized into redb,
/// a draft, a URL or an environment-backed default.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Credential {
    /// HTTP Basic, as used by the local OpenCode service registration.
    Basic {
        /// Username. OpenCode uses a fixed `opencode` username.
        username: String,
        /// Password or pairing-derived token.
        password: SecretString,
    },
    /// Bearer token, as used by a paired remote service.
    Bearer {
        /// Token.
        token: SecretString,
    },
}

impl Credential {
    /// Attaches this credential to a request.
    pub fn apply(&self, request: RequestBuilder) -> RequestBuilder {
        match self {
            Self::Basic { username, password } => {
                request.basic_auth(username, Some(password.expose()))
            }
            Self::Bearer { token } => request.bearer_auth(token.expose()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_does_not_contain_the_secret() {
        let credential = Credential::Bearer {
            token: SecretString::new("super-secret-token"),
        };
        let rendered = format!("{credential:?}");

        assert!(!rendered.contains("super-secret-token"));
        assert!(rendered.contains("redacted"));
    }
}
