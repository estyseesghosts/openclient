use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

use crate::IdentityError;

/// Monotonic counter incremented whenever a server connection is replaced.
///
/// Every task, response and event produced under a connection carries the
/// epoch it observed. Results from an older epoch are discarded
/// (`docs/opencode/tokio.md`). Epochs are per server and never compared across
/// servers.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectionEpoch(u64);

impl ConnectionEpoch {
    /// The epoch assigned before any connection has been established.
    pub const INITIAL: Self = Self(0);

    /// Wraps a persisted or externally supplied counter value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the numeric counter.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the next epoch, or `None` on overflow.
    ///
    /// Callers treat overflow as a programming error in the supervisor; this
    /// client deliberately does not wrap the counter.
    #[must_use]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

impl Default for ConnectionEpoch {
    fn default() -> Self {
        Self::INITIAL
    }
}

impl Serialize for ConnectionEpoch {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for ConnectionEpoch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        u64::deserialize(deserializer).map(Self)
    }
}

/// Revision of a session's project/location binding.
///
/// A session keeps its identity when it moves; only this revision and its
/// secondary location index change (`docs/opencode/sessions.md`). Commands
/// capture the revision they observed and are rejected when it is stale.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BindingRevision(u64);

impl BindingRevision {
    /// The revision before any authoritative binding has been observed.
    pub const INITIAL: Self = Self(0);

    /// Wraps a persisted or externally supplied revision value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the numeric revision.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the next revision, or an error on overflow.
    ///
    /// # Errors
    ///
    /// Returns [`IdentityError::Overflow`] if the revision is already `u64::MAX`.
    pub fn checked_next(self) -> Result<Self, IdentityError> {
        match self.0.checked_add(1) {
            Some(value) => Ok(Self(value)),
            None => Err(IdentityError::Overflow {
                kind: "BindingRevision",
            }),
        }
    }
}

impl Default for BindingRevision {
    fn default() -> Self {
        Self::INITIAL
    }
}

impl Serialize for BindingRevision {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for BindingRevision {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        u64::deserialize(deserializer).map(Self)
    }
}

/// Generation of one runtime-owned conversation view.
///
/// Unlike [`BindingRevision`], this token advances when a view is loaded,
/// reloaded or replaced. It prevents a late read from an earlier view lifetime
/// from publishing into a newer view without making valid session operations
/// stale merely because a reader navigated away and back.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ViewGeneration(u64);

impl ViewGeneration {
    /// The generation before a view has been acquired.
    pub const INITIAL: Self = Self(0);

    /// Wraps an internal generation value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the numeric generation.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the next generation, or `None` on overflow.
    #[must_use]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

impl Default for ViewGeneration {
    fn default() -> Self {
        Self::INITIAL
    }
}

impl Serialize for ViewGeneration {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for ViewGeneration {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        u64::deserialize(deserializer).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epochs_advance_without_wrapping() {
        let first = ConnectionEpoch::INITIAL;
        let second = first.checked_next().expect("non-final epoch");

        assert!(second > first);
        assert_eq!(ConnectionEpoch::new(u64::MAX).checked_next(), None);
    }

    #[test]
    fn binding_revision_overflow_is_an_overflow_error() {
        let error = BindingRevision::new(u64::MAX)
            .checked_next()
            .expect_err("final revision must not advance");
        assert_eq!(
            error,
            IdentityError::Overflow {
                kind: "BindingRevision"
            }
        );
        assert!(
            error.to_string().contains("overflowed"),
            "overflow must not be reported as a length error: {error}"
        );
    }

    #[test]
    fn binding_revisions_are_ordered() {
        let first = BindingRevision::new(7);
        let second = first.checked_next().expect("non-final revision");

        assert_eq!(second.get(), 8);
        assert!(second > first);
    }
}
