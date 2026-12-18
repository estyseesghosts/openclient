//! Environment variable names that mark a secret value.

/// Whether an environment variable name marks a secret value (audit #177).
///
/// Matching is per underscore segment, plus the concatenated endings the
/// old substring list already caught, so widened names like MY_AUTH and
/// SESSION_COOKIE are refused while legitimate names that merely contain
/// a marker as part of a longer word (AUTHOR_NAME, KEYSTONE) are not.
pub(crate) fn is_secret_variable_name(name: &str) -> bool {
    const SECRET_SEGMENTS: [&str; 12] = [
        "KEY",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "PASSPHRASE",
        "CREDENTIAL",
        "CREDENTIALS",
        "AUTH",
        "COOKIE",
        "BEARER",
        "SESSIONID",
    ];
    const SECRET_ENDINGS: [&str; 6] =
        ["KEY", "TOKEN", "SECRET", "PASSWORD", "CREDENTIAL", "COOKIE"];
    let upper = name.to_ascii_uppercase();
    if upper == "SESSIONID" || upper.contains("SESSION_ID") {
        return true;
    }
    upper
        .split('_')
        .filter(|segment| !segment.is_empty())
        .any(|segment| {
            SECRET_SEGMENTS.contains(&segment)
                || SECRET_ENDINGS
                    .iter()
                    .any(|ending| segment.len() > ending.len() && segment.ends_with(ending))
        })
}
