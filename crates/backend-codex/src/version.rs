//! Explicitly tested Codex releases and the native operations each one has.
//!
//! A release is accepted only when it is named here. A version that merely
//! looks close is rejected, and a preview build is listed separately from the
//! stable release it precedes. Adding a profile requires a schema comparison
//! and a fixture, not a pattern match.

/// One Codex release Sandcat has tested against.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct VersionProfile {
    /// The release the initialize handshake must report exactly.
    pub version: &'static str,
    /// Whether the non-experimental `thread/goal/*` contract is present.
    pub native_goals: bool,
    /// Whether the non-experimental `review/start` contract is present.
    pub native_review: bool,
}

/// Accepted releases.
///
/// `0.173.0` is the stable release named by the upstream tag. The installed
/// `0.173.0-alpha.4.1` preview is listed separately because it is a different
/// build; its generated schema is recorded beside the 0.168.0 fixture.
pub const PROFILES: [VersionProfile; 4] = [
    VersionProfile {
        version: "0.166.0",
        native_goals: false,
        native_review: false,
    },
    VersionProfile {
        version: "0.168.0",
        native_goals: true,
        native_review: true,
    },
    VersionProfile {
        version: "0.173.0",
        native_goals: true,
        native_review: true,
    },
    VersionProfile {
        version: "0.173.0-alpha.4.1",
        native_goals: true,
        native_review: true,
    },
];

/// Accepted releases in the order diagnostics name them.
pub const VERIFIED_VERSIONS: [&str; PROFILES.len()] = [
    PROFILES[0].version,
    PROFILES[1].version,
    PROFILES[2].version,
    PROFILES[3].version,
];

/// The exact profile for one reported release.
#[must_use]
pub fn profile(version: &str) -> Option<&'static VersionProfile> {
    PROFILES.iter().find(|profile| profile.version == version)
}

/// Whether one reported release carries the native goal contract.
#[must_use]
pub fn supports_native_goals(version: &str) -> bool {
    profile(version).is_some_and(|profile| profile.native_goals)
}

/// Whether one reported release carries the native review contract.
#[must_use]
pub fn supports_native_review(version: &str) -> bool {
    profile(version).is_some_and(|profile| profile.native_review)
}

#[cfg(test)]
mod tests {
    use super::profile;
    use super::supports_native_goals;
    use super::supports_native_review;
    use super::PROFILES;

    #[test]
    fn only_named_releases_are_accepted() {
        assert_eq!(PROFILES.len(), 4);
        assert!(profile("0.166.0").is_some());
        assert!(profile("0.168.0").is_some());
        assert!(profile("0.173.0").is_some());
        assert!(profile("0.173.0-alpha.4.1").is_some());
        for version in [
            "0.173.0-alpha.1",
            "0.173.0-alpha.4.2",
            "0.173.1",
            "0.174.0",
            "0.168.0-alpha.1",
        ] {
            assert_eq!(profile(version), None, "{version} must not be accepted");
        }
    }

    #[test]
    fn native_operations_are_declared_per_profile() {
        assert!(!supports_native_goals("0.166.0"));
        assert!(!supports_native_review("0.166.0"));
        for version in ["0.168.0", "0.173.0", "0.173.0-alpha.4.1"] {
            assert!(supports_native_goals(version), "{version}");
            assert!(supports_native_review(version), "{version}");
        }
        assert!(!supports_native_goals("9.0.0"));
        assert!(!supports_native_review("9.0.0"));
    }
}
