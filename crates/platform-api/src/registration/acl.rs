//! Access-control verification for the service registration record.
//!
//! The record can carry the service password, and it names the endpoint the
//! client will trust. Unix enforces privacy with file modes. On Windows the
//! discretionary ACL and the owner decide, and this module checks both instead
//! of assuming the inherited profile ACL is safe: another principal may read
//! the record, but may not modify it.
//!
//! The policy half is platform independent and unit-tested everywhere; only
//! [`require_private`] touches Win32, through crates that own the unsafe calls
//! so this workspace can keep `unsafe_code = "forbid"`.

/// One access-control entry reduced to what the policy needs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct AceSubject {
    /// Whether the entry grants (`true`) or denies (`false`).
    pub allow: bool,
    /// Access mask; any non-zero grant is a grant of something.
    pub mask: u32,
    /// SID in string form.
    pub sid: String,
}

/// SIDs that may always hold access: Local System and Administrators.
const ALWAYS_TRUSTED: [&str; 2] = ["S-1-5-18", "S-1-5-32-544"];

/// SIDs that mean "whoever owns the object". They are safe only because the
/// owner itself is checked first.
const OWNER_DEPENDENT: [&str; 2] = ["S-1-3-0", "S-1-3-4"];

/// Access bits that let a principal replace or relabel the record.
///
/// Read and execute are excluded on purpose. A principal that can read the
/// record already knows the password it contains; what this check must prevent
/// is redirecting Sandcat to an endpoint that principal controls. That requires
/// write, delete, ownership or ACL permission.
const TAMPER_MASK: u32 = 0x0000_0002 // FILE_WRITE_DATA / FILE_ADD_FILE
    | 0x0000_0004 // FILE_APPEND_DATA / FILE_ADD_SUBDIRECTORY
    | 0x0000_0010 // FILE_WRITE_EA
    | 0x0000_0040 // FILE_DELETE_CHILD
    | 0x0000_0100 // FILE_WRITE_ATTRIBUTES
    | 0x0001_0000 // DELETE
    | 0x0004_0000 // WRITE_DAC
    | 0x0008_0000 // WRITE_OWNER
    | 0x1000_0000 // GENERIC_ALL
    | 0x4000_0000; // GENERIC_WRITE

/// Accepts an ACL only when its owner is trusted and no other principal may
/// replace, relabel or delete the record.
///
/// Read-only grants by another principal are tolerated: they reveal the record
/// (and thus its password) but cannot redirect the endpoint. Rejecting them
/// made an otherwise trustworthy user profile unusable whenever a sandbox or
/// backup group had inherited read access, without reducing that group's
/// existing exposure.
///
/// Deny entries are ignored: they can only take access away.
pub(super) fn acl_is_private(
    owner: Option<&str>,
    entries: &[AceSubject],
    current_user: &str,
) -> Result<(), String> {
    let Some(owner) = owner else {
        return Err("the owner is missing, so ownership cannot be verified".into());
    };
    if owner != current_user && !ALWAYS_TRUSTED.contains(&owner) {
        return Err(format!(
            "the owner {owner} is neither the current user nor an administrator"
        ));
    }
    for entry in entries {
        if !entry.allow || entry.mask == 0 {
            continue;
        }
        let trusted = entry.sid == current_user
            || ALWAYS_TRUSTED.contains(&entry.sid.as_str())
            || OWNER_DEPENDENT.contains(&entry.sid.as_str());
        if trusted {
            continue;
        }
        if entry.mask & TAMPER_MASK != 0 {
            return Err(format!(
                "{} may modify the record; only the current user, SYSTEM and \
                 Administrators may do that",
                display_sid(&entry.sid)
            ));
        }
    }
    Ok(())
}

fn display_sid(sid: &str) -> &str {
    if sid.is_empty() {
        "an unresolvable principal"
    } else {
        sid
    }
}

/// Normalizes the SDDL aliases for the well-known principals this check names.
fn normalize_sid(sid: &str) -> String {
    match sid {
        "SY" => "S-1-5-18".into(),
        "BA" => "S-1-5-32-544".into(),
        "CO" => "S-1-3-0".into(),
        "OW" => "S-1-3-4".into(),
        other => other.to_owned(),
    }
}

/// Extracts the owner SID from `O:<sid>` SDDL text.
///
/// SDDL sections are `O:`, `G:`, `D:` and `S:`; the owner ends at the next
/// one. Only `O:` is requested, so normally the whole remainder is the SID.
fn owner_from_sddl(sddl: &str) -> Option<String> {
    let rest = sddl.strip_prefix("O:")?;
    let end = ["G:", "D:", "S:"]
        .iter()
        .filter_map(|marker| rest.find(marker))
        .min()
        .unwrap_or(rest.len());
    let sid = rest[..end].trim();
    if sid.is_empty() {
        return None;
    }
    Some(normalize_sid(sid))
}

/// Verifies that an already-open file is readable only by the current user,
/// SYSTEM and Administrators, and that it is owned by one of them.
#[cfg(windows)]
pub(super) fn require_private_file(
    file: &std::fs::File,
    target: &'static str,
) -> Result<(), super::RegistrationError> {
    check_handle(file, target)
}

/// Verifies that `path` (used for the containing directory) is private.
#[cfg(windows)]
pub(super) fn require_private(
    path: &std::path::Path,
    target: &'static str,
) -> Result<(), super::RegistrationError> {
    let file = open_for_inspection(path)?;
    check_handle(&file, target)
}

#[cfg(windows)]
fn check_handle(
    file: &std::fs::File,
    target: &'static str,
) -> Result<(), super::RegistrationError> {
    let current = current_user_sid().map_err(|reason| insecure(target, reason))?;
    let descriptor = win_authorization_sys::get_security_info(
        std::os::windows::io::AsHandle::as_handle(file),
        win_authorization_sys::ObjectType::FILE,
        win_authorization_sys::SecurityInformation::OWNER
            | win_authorization_sys::SecurityInformation::DACL,
    )
    .map_err(|error| {
        insecure(
            target,
            format!("cannot read the security descriptor: {error}"),
        )
    })?;
    let owner_text = descriptor
        .to_sddl(win_authorization_sys::SecurityInformation::OWNER)
        .map_err(|error| insecure(target, format!("cannot render the owner: {error}")))?;
    let owner = owner_from_sddl(&owner_text.to_string_lossy());
    match descriptor.dacl() {
        Ok(win_authorization_sys::AclState::Populated(_))
        | Ok(win_authorization_sys::AclState::Empty) => {}
        Ok(win_authorization_sys::AclState::Null) => {
            return Err(insecure(
                target,
                "the DACL is NULL, which grants everyone full access".into(),
            ));
        }
        Ok(win_authorization_sys::AclState::Absent) => {
            return Err(insecure(
                target,
                "the DACL is absent, so the object takes an inherited default".into(),
            ));
        }
        Err(error) => {
            return Err(insecure(
                target,
                format!("cannot inspect the DACL: {error}"),
            ));
        }
    }

    let acl = windows_acl::acl::ACL::from_file_handle(
        std::os::windows::io::AsRawHandle::as_raw_handle(file).cast(),
        false,
    )
    .map_err(|code| {
        insecure(
            target,
            format!("cannot read the DACL (Windows error {code})"),
        )
    })?;
    let entries = acl.all().map_err(|code| {
        insecure(
            target,
            format!("cannot enumerate the DACL (Windows error {code})"),
        )
    })?;
    let subjects: Vec<AceSubject> = entries.iter().filter_map(ace_subject).collect();
    acl_is_private(owner.as_deref(), &subjects, &current).map_err(|reason| insecure(target, reason))
}

#[cfg(windows)]
fn insecure(target: &'static str, reason: String) -> super::RegistrationError {
    super::RegistrationError::InsecureAcl { target, reason }
}

/// Opens a file or directory for a security query.
#[cfg(windows)]
fn open_for_inspection(path: &std::path::Path) -> Result<std::fs::File, super::RegistrationError> {
    use std::os::windows::fs::OpenOptionsExt;

    /// Required to open a directory handle on Windows.
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
        .map_err(|source| super::RegistrationError::Io {
            operation: "inspect",
            path: path.to_owned(),
            source,
        })
}

#[cfg(windows)]
fn current_user_sid() -> Result<String, String> {
    let name = windows_acl::helper::current_user()
        .ok_or("cannot determine the current Windows user".to_owned())?;
    let raw = windows_acl::helper::name_to_sid(&name, None)
        .map_err(|code| format!("cannot resolve {name} to a SID (Windows error {code})"))?;
    windows_acl::helper::sid_to_string(raw.as_ptr().cast_mut().cast())
        .map_err(|code| format!("cannot format the current user SID (Windows error {code})"))
}

#[cfg(windows)]
fn ace_subject(entry: &windows_acl::acl::ACLEntry) -> Option<AceSubject> {
    use windows_acl::acl::AceType;

    let allow = matches!(
        entry.entry_type,
        AceType::AccessAllow
            | AceType::AccessAllowCallback
            | AceType::AccessAllowObject
            | AceType::AccessAllowCallbackObject
    );
    let deny = matches!(
        entry.entry_type,
        AceType::AccessDeny
            | AceType::AccessDenyCallback
            | AceType::AccessDenyObject
            | AceType::AccessDenyCallbackObject
    );
    if !allow && !deny {
        return None;
    }
    // An empty SID means conversion failed; keep it so the policy rejects the
    // entry instead of silently dropping a grant.
    Some(AceSubject {
        allow,
        mask: entry.mask,
        sid: normalize_sid(&entry.string_sid),
    })
}

#[cfg(test)]
mod tests {
    use super::acl_is_private;
    use super::owner_from_sddl;
    use super::AceSubject;

    const USER: &str = "S-1-5-21-111-222-333-1001";
    const OTHER: &str = "S-1-5-21-111-222-333-1002";

    fn ace(allow: bool, sid: &str, mask: u32) -> AceSubject {
        AceSubject {
            allow,
            mask,
            sid: sid.to_owned(),
        }
    }

    #[test]
    fn owner_and_trusted_principals_only_is_private() {
        let entries = [
            ace(true, USER, 0x001F_01FF),
            ace(true, "S-1-5-18", 0x001F_01FF),
            ace(true, "S-1-5-32-544", 0x001F_01FF),
        ];
        assert!(acl_is_private(Some(USER), &entries, USER).is_ok());
    }

    #[test]
    fn a_foreign_owner_is_rejected_even_with_a_tight_dacl() {
        let entries = [ace(true, USER, 0x1)];
        let error = acl_is_private(Some(OTHER), &entries, USER).expect_err("foreign owner");
        assert!(error.contains("owner"), "{error}");
    }

    #[test]
    fn a_missing_owner_is_rejected() {
        let error = acl_is_private(None, &[], USER).expect_err("missing owner");
        assert!(error.contains("owner"), "{error}");
    }

    #[test]
    fn a_foreign_read_only_grant_is_tolerated() {
        // RX: read data/attributes/control and synchronize, no mutation bits.
        let entries = [ace(true, USER, 0x001F_01FF), ace(true, OTHER, 0x0012_0081)];
        assert!(acl_is_private(Some(USER), &entries, USER).is_ok());
    }

    #[test]
    fn a_foreign_principal_that_can_modify_the_record_is_rejected() {
        for mask in [
            0x0000_0002, // write data / add file
            0x0000_0004, // append / add directory
            0x0000_0100, // write attributes
            0x0001_0000, // delete
            0x0004_0000, // write DAC
            0x0008_0000, // write owner
            0x1000_0000, // generic all
            0x4000_0000, // generic write
        ] {
            let entries = [ace(true, OTHER, mask)];
            let error = acl_is_private(Some(USER), &entries, USER)
                .expect_err("a foreign write grant must be rejected");
            assert!(error.contains(OTHER), "{error}");
        }
    }

    #[test]
    fn an_unresolvable_principal_with_write_access_is_rejected() {
        let entries = [ace(true, "", 0x0000_0002)];
        let error = acl_is_private(Some(USER), &entries, USER).expect_err("unknown principal");
        assert!(error.contains("unresolvable"), "{error}");
    }

    #[test]
    fn creator_owner_is_fine_because_the_owner_is_checked_first() {
        let entries = [
            ace(true, USER, 0x001F_01FF),
            ace(true, "S-1-3-0", 0x001F_01FF),
            ace(true, "S-1-3-4", 0x001F_01FF),
        ];
        assert!(acl_is_private(Some(USER), &entries, USER).is_ok());
    }

    #[test]
    fn deny_entries_do_not_make_a_private_acl_insecure() {
        let entries = [
            ace(true, USER, 0x001F_01FF),
            ace(false, "S-1-1-0", 0x001F_01FF),
        ];
        assert!(acl_is_private(Some(USER), &entries, USER).is_ok());
    }

    #[test]
    fn the_owner_sddl_prefix_is_parsed_and_aliases_are_normalized() {
        assert_eq!(
            owner_from_sddl("O:S-1-5-21-1-2-3-1001").as_deref(),
            Some("S-1-5-21-1-2-3-1001")
        );
        assert_eq!(owner_from_sddl("O:SY").as_deref(), Some("S-1-5-18"));
        assert_eq!(
            owner_from_sddl("O:BAG:SYD:PAI").as_deref(),
            Some("S-1-5-32-544")
        );
        assert_eq!(owner_from_sddl("O:"), None);
        assert_eq!(owner_from_sddl("D:P(A;;GA;;;WD)"), None);
    }
}
