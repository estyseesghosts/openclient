//! Identity and settlement rules for draft-scoped asynchronous actions.
//!
//! A named command is not a prompt on the wire, but it has the same local
//! lifecycle hazard: the reader can edit, replace or leave the draft while the
//! request is in flight. The origin captures exactly which draft the action was
//! allowed to clear; settlement reuses [`DraftDisposition`] rather than defining
//! a second draft state machine.
//!
//! Text equality is never sufficient: deleting and retyping the same characters
//! advances the draft generation and therefore makes the completion stale.

use identity::ConnectionEpoch;
use identity::SessionKey;
use runtime::CommandOutcome;

use crate::admission::DraftDisposition;

/// The exact draft a server action may dispose of when it succeeds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DraftActionOrigin {
    /// Session whose composer owned the draft.
    pub session: SessionKey,
    /// Connection generation that dispatched the action.
    pub epoch: ConnectionEpoch,
    /// Composer generation captured immediately before dispatch.
    pub draft_generation: u64,
}

/// What a completed command may do to the composer it was issued from.
///
/// Only a confirmed success clears the originating draft, and only while that
/// exact draft is still visible: same session, same connection generation and
/// the same edit generation. Every other outcome keeps newer reader state.
#[must_use]
pub fn command_draft_disposition(
    outcome: &CommandOutcome,
    origin: &DraftActionOrigin,
    current_session: Option<&SessionKey>,
    current_epoch: ConnectionEpoch,
    current_generation: u64,
) -> DraftDisposition {
    if !matches!(outcome, CommandOutcome::Succeeded) {
        return DraftDisposition::Keep;
    }
    if current_session != Some(&origin.session)
        || current_epoch != origin.epoch
        || current_generation != origin.draft_generation
    {
        return DraftDisposition::Keep;
    }
    DraftDisposition::Remove
}

#[cfg(test)]
mod tests {
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;
    use runtime::CommandOutcome;

    use super::command_draft_disposition;
    use super::DraftActionOrigin;
    use crate::admission::DraftDisposition;

    fn session(name: &str) -> SessionKey {
        SessionKey::new(
            ServerId::new(),
            SessionId::try_new(name).expect("session id"),
        )
    }

    fn origin(session: SessionKey, epoch: u64, generation: u64) -> DraftActionOrigin {
        DraftActionOrigin {
            session,
            epoch: ConnectionEpoch::new(epoch),
            draft_generation: generation,
        }
    }

    #[test]
    fn a_confirmed_command_clears_only_its_unchanged_draft() {
        let key = session("ses_a");
        let origin = origin(key.clone(), 3, 7);
        assert_eq!(
            command_draft_disposition(
                &CommandOutcome::Succeeded,
                &origin,
                Some(&key),
                ConnectionEpoch::new(3),
                7
            ),
            DraftDisposition::Remove
        );
    }

    #[test]
    fn typing_before_the_acknowledgement_keeps_the_newer_text() {
        let key = session("ses_a");
        let origin = origin(key.clone(), 3, 7);
        assert_eq!(
            command_draft_disposition(
                &CommandOutcome::Succeeded,
                &origin,
                Some(&key),
                ConnectionEpoch::new(3),
                8
            ),
            DraftDisposition::Keep,
            "an edit supersedes the captured generation"
        );
    }

    #[test]
    fn deleted_and_retyped_text_advances_the_generation() {
        let key = session("ses_a");
        let origin = origin(key.clone(), 3, 7);
        // Deleting and retyping produces generation 9 even when the final text
        // is byte-identical to the submitted text.
        assert_eq!(
            command_draft_disposition(
                &CommandOutcome::Succeeded,
                &origin,
                Some(&key),
                ConnectionEpoch::new(3),
                9
            ),
            DraftDisposition::Keep
        );
    }

    #[test]
    fn a_session_switch_never_receives_the_completion() {
        let sent = session("ses_a");
        let visible = session("ses_b");
        let origin = origin(sent, 3, 7);
        assert_eq!(
            command_draft_disposition(
                &CommandOutcome::Succeeded,
                &origin,
                Some(&visible),
                ConnectionEpoch::new(3),
                7
            ),
            DraftDisposition::Keep
        );
    }

    #[test]
    fn an_attachment_change_is_an_edit_generation_change() {
        let key = session("ses_a");
        let origin = origin(key.clone(), 3, 7);
        // Attachment add/remove calls `ComposerState::edited()`.
        assert_eq!(
            command_draft_disposition(
                &CommandOutcome::Succeeded,
                &origin,
                Some(&key),
                ConnectionEpoch::new(3),
                8
            ),
            DraftDisposition::Keep
        );
    }

    #[test]
    fn a_replaced_connection_cannot_clear_the_draft() {
        let key = session("ses_a");
        let origin = origin(key.clone(), 3, 7);
        assert_eq!(
            command_draft_disposition(
                &CommandOutcome::Succeeded,
                &origin,
                Some(&key),
                ConnectionEpoch::new(4),
                7
            ),
            DraftDisposition::Keep
        );
    }

    #[test]
    fn unknown_rejected_and_stale_outcomes_never_clear_a_draft() {
        let key = session("ses_a");
        let origin = origin(key.clone(), 3, 7);
        for outcome in [
            CommandOutcome::Unknown {
                reason: "acknowledgement lost".into(),
            },
            CommandOutcome::Rejected {
                reason: "bad command".into(),
            },
            CommandOutcome::Stale {
                reason: "session moved".into(),
            },
        ] {
            assert_eq!(
                command_draft_disposition(
                    &outcome,
                    &origin,
                    Some(&key),
                    ConnectionEpoch::new(3),
                    7
                ),
                DraftDisposition::Keep,
                "{outcome:?}"
            );
        }
    }
}
