/// Whether a server version is one this build has declared evidence for.
///
/// This used to accept any `2.x` major line. That made the name a footgun:
/// a future `2.x` this client has never seen passed merely for sharing the
/// major line (audit2 #58). It now accepts exactly the versions
/// [`crate::declared_in`] knows (2.3.0, 2.4.3, 2.4.4, 2.6.5), and it is deprecated
/// because even that is not a compatibility gate: no caller may treat
/// `true` as evidence that any operation is supported. Compatibility
/// decisions route through [`crate::declared_in`] and the capability evidence
/// in [`crate::capability`], which know exact per-version operation sets.
#[deprecated = "use declared_in for per-operation evidence; a version string alone proves nothing"]
#[must_use]
pub fn looks_compatible(server_version: &str) -> bool {
    matches!(server_version, "2.3.0" | "2.4.3" | "2.4.4" | "2.6.5")
}
