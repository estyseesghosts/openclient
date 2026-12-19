use thiserror::Error;
use url::Url;

/// Whether plaintext HTTP is permitted for this endpoint.
///
/// The decision belongs to the caller that established trust. A loopback URL
/// alone is not evidence of a trusted local service (`PROJECT-RULES.md` 5).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransportSecurity {
    /// Require TLS.
    TlsOnly,
    /// Plaintext is explicitly allowed by a trusted-local or test caller.
    AllowPlaintext,
}

/// An immutable, structurally validated server base URL.
///
/// The URL may include a reverse-proxy path prefix. Requests are built from
/// path segments so a leading slash can never discard that prefix
/// (`docs/opencode/server-api.md`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerEndpoint {
    base: Url,
}

impl ServerEndpoint {
    /// Parses an endpoint and enforces transport policy.
    ///
    /// Embedded credentials, fragments and a base query are rejected. The
    /// credential belongs in the secure store and is injected at request time,
    /// never encoded in the URL.
    ///
    /// # Errors
    ///
    /// Returns [`EndpointError`] when the input is not a URL, it carries embedded
    /// credentials, a fragment, or a query, it has no host, it uses plaintext HTTP
    /// without [`TransportSecurity::AllowPlaintext`], or its scheme is neither
    /// `https` nor `http`.
    pub fn parse(input: &str, security: TransportSecurity) -> Result<Self, EndpointError> {
        let base = Url::parse(input).map_err(|error| EndpointError::InvalidUrl {
            reason: error.to_string(),
        })?;
        if !base.username().is_empty() || base.password().is_some() {
            return Err(EndpointError::EmbeddedCredentials);
        }
        if base.fragment().is_some() {
            return Err(EndpointError::FragmentNotAllowed);
        }
        if base.query().is_some() {
            return Err(EndpointError::QueryNotAllowed);
        }
        if base.host_str().is_none() {
            return Err(EndpointError::MissingHost);
        }
        match base.scheme() {
            "https" => {}
            "http" if security == TransportSecurity::AllowPlaintext => {}
            "http" => return Err(EndpointError::PlaintextNotAllowed),
            other => {
                return Err(EndpointError::UnsupportedScheme {
                    scheme: other.to_string(),
                });
            }
        }
        Ok(Self { base })
    }

    /// Returns the base URL for diagnostics. It never contains a credential.
    #[must_use]
    pub const fn base(&self) -> &Url {
        &self.base
    }

    /// Whether this endpoint uses plaintext HTTP.
    #[must_use]
    pub fn is_plaintext(&self) -> bool {
        self.base.scheme() == "http"
    }

    /// Builds a request URL from an OpenAPI path template and query pairs.
    ///
    /// Every `{name}` placeholder must occupy a whole path segment. Values are
    /// percent-encoded as segment content. A `*` segment is a catch-all for the
    /// `path` parameter: its value is split on `/` and each part becomes one
    /// segment. Query values are encoded by `url`.
    ///
    /// # Errors
    ///
    /// Returns [`EndpointError`] when the base URL cannot take path segments, a
    /// placeholder has no matching parameter or an empty value, a placeholder or
    /// literal segment is `.` or `..`, or a segment holds an unsupported placeholder.
    pub fn request_url(
        &self,
        path_template: &str,
        params: &[(&str, &str)],
        query: &[(&str, String)],
    ) -> Result<Url, EndpointError> {
        let mut url = self.base.clone();
        url.set_query(None);
        url.set_fragment(None);

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|()| EndpointError::CannotBeBase)?;
            segments.pop_if_empty();
            for segment in path_template.trim_start_matches('/').split('/') {
                if segment.is_empty() {
                    continue;
                }
                if let Some(name) = placeholder_name(segment) {
                    let value = params
                        .iter()
                        .find_map(|(candidate, value)| (*candidate == name).then_some(*value))
                        .ok_or_else(|| EndpointError::MissingParameter {
                            name: name.to_string(),
                        })?;
                    if value.is_empty() {
                        return Err(EndpointError::EmptyParameter {
                            name: name.to_string(),
                        });
                    }
                    if matches!(value, "." | "..") {
                        return Err(EndpointError::DotSegment {
                            segment: value.to_string(),
                        });
                    }
                    segments.push(value);
                } else if segment == "*" {
                    let value = params
                        .iter()
                        .find_map(|(candidate, value)| (*candidate == "path").then_some(*value))
                        .ok_or_else(|| EndpointError::MissingParameter {
                            name: "path".to_string(),
                        })?;
                    if value.is_empty() {
                        return Err(EndpointError::EmptyParameter {
                            name: "path".to_string(),
                        });
                    }
                    for part in value.split('/') {
                        if part.is_empty() {
                            continue;
                        }
                        if matches!(part, "." | "..") {
                            return Err(EndpointError::DotSegment {
                                segment: part.to_string(),
                            });
                        }
                        segments.push(part);
                    }
                } else if matches!(segment, "." | "..") {
                    return Err(EndpointError::DotSegment {
                        segment: segment.to_string(),
                    });
                } else if segment.contains('{') || segment.contains('}') {
                    return Err(EndpointError::UnsupportedPlaceholder {
                        segment: segment.to_string(),
                    });
                } else {
                    segments.push(segment);
                }
            }
        }

        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (name, value) in query {
                pairs.append_pair(name, value);
            }
        }
        Ok(url)
    }
}

fn placeholder_name(segment: &str) -> Option<&str> {
    segment
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'))
        .filter(|name| !name.is_empty() && !name.contains('{') && !name.contains('}'))
}

/// Endpoint construction failure.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum EndpointError {
    /// The input was not a valid absolute URL.
    #[error("invalid endpoint URL: {reason}")]
    InvalidUrl {
        /// Parser detail.
        reason: String,
    },
    /// The URL embedded a username or password.
    #[error("endpoint must not contain credentials")]
    EmbeddedCredentials,
    /// The URL contained a fragment.
    #[error("endpoint must not contain a fragment")]
    FragmentNotAllowed,
    /// The URL contained a base query.
    #[error("endpoint must not contain a query string")]
    QueryNotAllowed,
    /// The URL had no host.
    #[error("endpoint must include a host")]
    MissingHost,
    /// The caller did not authorize plaintext HTTP.
    #[error("plaintext HTTP is not allowed for this endpoint")]
    PlaintextNotAllowed,
    /// The scheme was neither HTTP nor HTTPS.
    #[error("unsupported endpoint scheme {scheme}")]
    UnsupportedScheme {
        /// Offending scheme.
        scheme: String,
    },
    /// The URL cannot accept path segments (for example `mailto:`).
    #[error("endpoint cannot carry an HTTP path")]
    CannotBeBase,
    /// A path placeholder had no supplied value.
    #[error("missing path parameter {name}")]
    MissingParameter {
        /// Placeholder name.
        name: String,
    },
    /// A placeholder was not a whole segment.
    #[error("unsupported path placeholder in segment {segment}")]
    UnsupportedPlaceholder {
        /// Offending segment.
        segment: String,
    },
    /// A path parameter value was empty, which would become an empty
    /// segment and silently retarget the route at a trailing or doubled
    /// slash instead of the intended resource.
    #[error("path parameter {name} must not be empty")]
    EmptyParameter {
        /// Placeholder name.
        name: String,
    },
    /// A path segment (from a parameter or the template itself) was a
    /// `.` or `..` dot segment. URL normalization would collapse it and
    /// retarget the request at a different route.
    #[error("path segment {segment} must not be a dot segment")]
    DotSegment {
        /// Offending segment.
        segment: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn https(input: &str) -> ServerEndpoint {
        ServerEndpoint::parse(input, TransportSecurity::TlsOnly).expect("valid endpoint")
    }

    #[test]
    fn prefix_is_preserved_with_and_without_trailing_slash() {
        for base in ["https://host/prefix", "https://host/prefix/"] {
            let url = https(base)
                .request_url("/api/info", &[], &[])
                .expect("build url");
            assert_eq!(url.as_str(), "https://host/prefix/api/info");
        }
    }

    #[test]
    fn root_base_produces_a_single_slash() {
        let url = https("https://host")
            .request_url("/api/session/{sessionID}", &[("sessionID", "ses_1")], &[])
            .expect("build url");

        assert_eq!(url.as_str(), "https://host/api/session/ses_1");
    }

    #[test]
    fn path_values_are_encoded_as_segments() {
        let url = https("https://host")
            .request_url(
                "/api/session/{sessionID}",
                &[("sessionID", "ses/1?x=#")],
                &[],
            )
            .expect("build url");

        assert_eq!(
            url.path(),
            "/api/session/ses%2F1%3Fx=%23",
            "actual path: {}",
            url.path()
        );
    }

    #[test]
    fn query_values_are_encoded() {
        let url = https("https://host")
            .request_url(
                "/api/session",
                &[],
                &[("directory", "/srv/a b".to_string())],
            )
            .expect("build url");

        assert_eq!(url.query(), Some("directory=%2Fsrv%2Fa+b"));
    }

    #[test]
    fn unsafe_url_shapes_are_rejected() {
        assert_eq!(
            ServerEndpoint::parse("https://user:pass@host", TransportSecurity::TlsOnly),
            Err(EndpointError::EmbeddedCredentials)
        );
        assert_eq!(
            ServerEndpoint::parse("https://host/#frag", TransportSecurity::TlsOnly),
            Err(EndpointError::FragmentNotAllowed)
        );
        assert_eq!(
            ServerEndpoint::parse("http://host", TransportSecurity::TlsOnly),
            Err(EndpointError::PlaintextNotAllowed)
        );
        assert!(ServerEndpoint::parse("http://host", TransportSecurity::AllowPlaintext).is_ok());
        assert!(matches!(
            ServerEndpoint::parse("ftp://host", TransportSecurity::TlsOnly),
            Err(EndpointError::UnsupportedScheme { .. })
        ));
    }

    #[test]
    fn dot_segments_are_rejected_as_path_parameters() {
        let endpoint = https("https://host");

        for value in [".", ".."] {
            assert_eq!(
                endpoint.request_url("/api/session/{sessionID}", &[("sessionID", value)], &[]),
                Err(EndpointError::DotSegment {
                    segment: value.to_string()
                }),
                "value {value:?} must not collapse the route"
            );
        }
        assert!(matches!(
            endpoint.request_url("/api/../session", &[], &[]),
            Err(EndpointError::DotSegment { .. })
        ));
        // Ordinary dotted names are not dot segments and still work.
        let url = endpoint
            .request_url("/api/session/{sessionID}", &[("sessionID", "a..b")], &[])
            .expect("dotted name builds");
        assert_eq!(url.path(), "/api/session/a..b");
    }

    #[test]
    fn empty_path_parameters_are_rejected() {
        let endpoint = https("https://host");

        assert_eq!(
            endpoint.request_url("/api/session/{sessionID}", &[("sessionID", "")], &[]),
            Err(EndpointError::EmptyParameter {
                name: "sessionID".to_string()
            }),
            "an empty id must fail locally, not become an empty segment"
        );
    }

    #[test]
    fn missing_or_partial_placeholders_are_rejected() {
        let endpoint = https("https://host");

        assert!(matches!(
            endpoint.request_url("/api/session/{sessionID}", &[], &[]),
            Err(EndpointError::MissingParameter { .. })
        ));
        assert!(matches!(
            endpoint.request_url("/api/prefix-{sessionID}/x", &[("sessionID", "ses_1")], &[]),
            Err(EndpointError::UnsupportedPlaceholder { .. })
        ));
    }

    #[test]
    fn a_catch_all_parameter_fills_the_wildcard_segments() {
        let url = https("https://host/prefix")
            .request_url("/api/fs/read/*", &[("path", "src/main.rs")], &[])
            .expect("build url");

        assert_eq!(url.path(), "/prefix/api/fs/read/src/main.rs");
    }

    #[test]
    fn a_catch_all_rejects_missing_empty_and_dot_values() {
        let endpoint = https("https://host");

        assert!(matches!(
            endpoint.request_url("/api/fs/read/*", &[], &[]),
            Err(EndpointError::MissingParameter { .. })
        ));
        assert!(matches!(
            endpoint.request_url("/api/fs/read/*", &[("path", "")], &[]),
            Err(EndpointError::EmptyParameter { .. })
        ));
        for value in ["../secret", "src/../secret", "src/./main.rs"] {
            assert!(
                matches!(
                    endpoint.request_url("/api/fs/read/*", &[("path", value)], &[]),
                    Err(EndpointError::DotSegment { .. })
                ),
                "{value:?} must not collapse the route"
            );
        }
    }

    #[test]
    fn every_declared_operation_builds_a_request_url() {
        for operation in protocol_v2::OPERATIONS {
            let mut params: Vec<(&str, &str)> = Vec::new();
            for segment in operation.path.trim_start_matches('/').split('/') {
                if let Some(name) = placeholder_name(segment) {
                    params.push((name, "value"));
                } else if segment == "*" {
                    params.push(("path", "dir/file"));
                }
            }
            let url = https("https://host")
                .request_url(operation.path, &params, &[])
                .unwrap_or_else(|error| panic!("{}: {error}", operation.id));
            assert!(
                !url.path().contains('*'),
                "{} kept its wildcard: {}",
                operation.id,
                url.path()
            );
        }
    }
}
