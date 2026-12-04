//! Confirming a conversation revert before it is sent.
//!
//! This is not the staged workspace rewind in [`crate::rewind`]: it drops
//! turns from the conversation and leaves every file as it is. A client states
//! both facts, then calls [`PendingHistoryRevert::confirm`] only for an
//! explicit answer.

use identity::MessageId;
use identity::OperationTarget;

/// A revert a person has asked for and not yet confirmed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingHistoryRevert {
    target: OperationTarget,
    before: MessageId,
}

impl PendingHistoryRevert {
    /// Captures what was chosen and the target it was chosen on.
    #[must_use]
    pub const fn new(target: OperationTarget, before: MessageId) -> Self {
        Self { target, before }
    }

    /// The first message to drop, with its whole turn and all later ones.
    #[must_use]
    pub const fn before(&self) -> &MessageId {
        &self.before
    }

    /// The request to send, unless the conversation or connection changed
    /// since it was asked for.
    #[must_use]
    pub fn confirm(self, current: &OperationTarget) -> Option<(OperationTarget, MessageId)> {
        (&self.target == current).then_some((self.target, self.before))
    }
}

#[cfg(test)]
mod tests {
    use identity::BindingRevision;
    use identity::ConnectionEpoch;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    use super::*;

    #[test]
    fn a_confirmation_does_not_survive_a_reconnect() {
        let key = SessionKey::new(ServerId::new(), SessionId::try_new("s").unwrap());
        let target = |epoch| {
            OperationTarget::new(
                key.clone(),
                BindingRevision::new(1),
                ConnectionEpoch::new(epoch),
            )
        };
        let pending = PendingHistoryRevert::new(target(1), MessageId::try_new("t:i").unwrap());
        assert!(pending.clone().confirm(&target(2)).is_none());
        assert!(pending.confirm(&target(1)).is_some());
    }
}
