//! Verified Codex releases and the native operations each one has.
//!
//! A release named here has been tested: it is accepted with exactly the
//! flags below. A release that is not named is not rejected on sight; the
//! connection verifies the essential contract live and probes the optional
//! ones. A preview build is listed separately from the stable release it
//! precedes. Adding a profile requires a schema comparison and a fixture,
//! not a pattern match.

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
    /// Whether the non-experimental `mcpServerStatus/list` contract is
    /// present. One answer carries each server's status and its resource and
    /// template inventory.
    pub mcp_inventory: bool,
    /// Whether the `skills/list` contract is present. The rest of the skills
    /// surface (configuration writes, extra roots, the changed notification)
    /// ships with it in every verified release.
    pub native_skills: bool,
}

/// Verified releases.
///
/// `0.173.0` is the stable release named by the upstream tag. The installed
/// `0.173.0-alpha.4.1` preview is listed separately because it is a different
/// build; its generated schema is recorded beside the 0.168.0 fixture. The
/// `0.179.0` comparison is recorded in `fixtures/codex/0.179.0.md`.
pub const PROFILES: [VersionProfile; 5] = [
    VersionProfile {
        version: "0.166.0",
        native_goals: false,
        native_review: false,
        mcp_inventory: false,
        native_skills: true,
    },
    VersionProfile {
        version: "0.168.0",
        native_goals: true,
        native_review: true,
        // The only profile with a committed schema that declares
        // `mcpServerStatus/list`. The 0.173 and 0.179 comparisons followed
        // only the requests the adapter already sent, so they do not prove
        // the MCP methods either way.
        mcp_inventory: true,
        native_skills: true,
    },
    VersionProfile {
        version: "0.173.0",
        native_goals: true,
        native_review: true,
        mcp_inventory: false,
        native_skills: true,
    },
    VersionProfile {
        version: "0.173.0-alpha.4.1",
        native_goals: true,
        native_review: true,
        mcp_inventory: false,
        native_skills: true,
    },
    VersionProfile {
        version: "0.179.0",
        native_goals: true,
        native_review: true,
        mcp_inventory: false,
        native_skills: true,
    },
];

/// Verified releases in the order diagnostics name them.
pub const VERIFIED_VERSIONS: [&str; PROFILES.len()] = [
    PROFILES[0].version,
    PROFILES[1].version,
    PROFILES[2].version,
    PROFILES[3].version,
    PROFILES[4].version,
];

/// The exact profile for one reported release.
#[must_use]
pub fn profile(version: &str) -> Option<&'static VersionProfile> {
    PROFILES.iter().find(|profile| profile.version == version)
}

/// Whether one verified release declares the native goal contract.
///
/// An unverified release is decided per connection by probing, so this
/// returns `false` for it even when the probe later finds the contract.
#[must_use]
pub fn supports_native_goals(version: &str) -> bool {
    profile(version).is_some_and(|profile| profile.native_goals)
}

/// Whether one verified release declares the native review contract.
///
/// An unverified release is decided per connection by probing, so this
/// returns `false` for it even when the probe later finds the contract.
#[must_use]
pub fn supports_native_review(version: &str) -> bool {
    profile(version).is_some_and(|profile| profile.native_review)
}

/// Whether one verified release declares the MCP inventory contract.
///
/// An unverified release is not probed for this contract yet, so it stays
/// off there until a probe is added.
#[must_use]
pub fn supports_mcp_inventory(version: &str) -> bool {
    profile(version).is_some_and(|profile| profile.mcp_inventory)
}

#[cfg(test)]
mod tests {
    use super::profile;
    use super::supports_mcp_inventory;
    use super::supports_native_goals;
    use super::supports_native_review;
    use super::PROFILES;

    #[test]
    fn only_named_releases_are_verified() {
        assert_eq!(PROFILES.len(), 5);
        assert!(profile("0.166.0").is_some());
        assert!(profile("0.168.0").is_some());
        assert!(profile("0.173.0").is_some());
        assert!(profile("0.173.0-alpha.4.1").is_some());
        assert!(profile("0.179.0").is_some());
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
        // The skills surface predates the goal and review contracts: even the
        // oldest accepted release declares it.
        for version in [
            "0.166.0",
            "0.168.0",
            "0.173.0",
            "0.173.0-alpha.4.1",
            "0.179.0",
        ] {
            assert!(
                profile(version).is_some_and(|profile| profile.native_skills),
                "{version}"
            );
        }
        assert!(profile("9.0.0").is_none());
        assert!(!supports_native_goals("9.0.0"));
        assert!(!supports_native_review("9.0.0"));
    }

    #[test]
    fn the_mcp_inventory_is_declared_only_by_the_profile_that_proves_it() {
        // Only the committed 0.168.0 schema declares
        // `mcpServerStatus/list`; the other profiles were compared along
        // other requests only, so they must not claim it.
        assert!(supports_mcp_inventory("0.168.0"));
        for version in ["0.166.0", "0.173.0", "0.173.0-alpha.4.1", "0.179.0"] {
            assert!(!supports_mcp_inventory(version), "{version}");
        }
        assert!(!supports_mcp_inventory("9.0.0"));
    }
}
