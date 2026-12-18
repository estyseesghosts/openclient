//! Trimmed, validated alias for a profile name.

use crate::ProfileError;

/// Validates a caller-supplied alias through identity::ServerAlias (audit
/// #172). Callers trim first and treat an empty result as "no alias".
pub(crate) fn validated_alias(value: &str) -> Result<String, ProfileError> {
    identity::ServerAlias::try_new(value.trim().to_owned())
        .map(|alias| alias.as_str().to_owned())
        .map_err(|error| ProfileError::InvalidAlias {
            reason: error.to_string(),
        })
}
