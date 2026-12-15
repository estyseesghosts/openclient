//! The one authoritative Send/Queue/Steer decision.
//!
//! Both the rendered label and the wire `Delivery` derive from this module, so
//! a snapshot change between painting and activation cannot make them disagree.
//! It depends only on the wire enum, never on GPUI or a window.

use harness_api::Delivery;
use harness_api::Feature;
use runtime::Capabilities;
use runtime::Capability;

/// What activating the composer's primary action does right now.
///
/// The three variants are states of one immediate action, not a persistent
/// mode. Nothing is stored: the action is derived from live session state and
/// the transient steer modifier.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComposerAction {
    /// The session is idle; submit the draft into the conversation.
    Send,
    /// The session is executing; park the draft behind the active turn.
    Queue,
    /// The session is executing; admit the draft into the active turn.
    Steer,
}

impl ComposerAction {
    /// The one wire delivery this action promises.
    #[must_use]
    pub const fn delivery(self) -> Delivery {
        match self {
            Self::Send | Self::Steer => Delivery::Steer,
            Self::Queue => Delivery::Queue,
        }
    }

    /// The exact button label derived from the same variant as the delivery.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Send => "Send",
            Self::Queue => "Queue",
            Self::Steer => "Steer",
        }
    }

    /// Help text that names the actual scope of the action.
    #[must_use]
    pub const fn help(self) -> &'static str {
        match self {
            Self::Send => "Send this message (Return)",
            Self::Queue => "Queue behind the running turn (Return)",
            Self::Steer => "Steer the running turn (Option+Return)",
        }
    }

    /// Whether a harness without a durable inbox can offer this action.
    /// Queue is the only action that needs one; Send and Steer do not.
    #[must_use]
    pub const fn is_offered(self, inbox_supported: bool) -> bool {
        match self {
            Self::Queue => inbox_supported,
            Self::Send | Self::Steer => true,
        }
    }
}

/// Chooses the action from live state.
///
/// * No active execution resolves to [`ComposerAction::Send`]; a held steer
///   modifier on an idle session must not create a queue or a steer that
///   targets a turn that does not exist.
/// * Active execution without the modifier resolves to
///   [`ComposerAction::Queue`].
/// * Active execution with the modifier resolves to
///   [`ComposerAction::Steer`].
///
/// A non-empty inbox is deliberately not an input: parked prompts do not make
/// an idle session busy.
#[must_use]
pub const fn resolve(active_execution: bool, steer_override: bool) -> ComposerAction {
    match (active_execution, steer_override) {
        (false, _) => ComposerAction::Send,
        (true, false) => ComposerAction::Queue,
        (true, true) => ComposerAction::Steer,
    }
}

/// Chooses the action when the harness may have no durable inbox.
///
/// Without [`Feature::Inbox`] there is nowhere to park a draft, so a busy
/// session steers instead of queueing (the Amaretto shape); Send and Steer
/// survive unchanged. With an inbox this is exactly [`resolve`].
#[must_use]
pub const fn resolve_with_inbox(
    active_execution: bool,
    steer_override: bool,
    inbox_supported: bool,
) -> ComposerAction {
    match (active_execution, steer_override, inbox_supported) {
        (false, _, _) => ComposerAction::Send,
        (true, true, _) => ComposerAction::Steer,
        (true, false, true) => ComposerAction::Queue,
        (true, false, false) => ComposerAction::Steer,
    }
}

/// Chooses the action from a snapshot's capabilities.
///
/// Only an explicitly unsupported inbox changes the answer: unknown or
/// offline capability state keeps the durable-queue reading, matching how
/// command classification treats a feature that is not yet known to be
/// absent.
#[must_use]
pub fn resolve_for_capabilities(
    active_execution: bool,
    steer_override: bool,
    capabilities: Capabilities,
) -> ComposerAction {
    let inbox_supported = capabilities.state(Feature::Inbox) != Capability::Unsupported;
    resolve_with_inbox(active_execution, steer_override, inbox_supported)
}

#[cfg(test)]
mod tests {
    use harness_api::Delivery;

    use super::resolve;
    use super::ComposerAction;

    #[test]
    fn an_idle_session_sends_even_with_the_steer_modifier() {
        assert_eq!(resolve(false, false), ComposerAction::Send);
        assert_eq!(resolve(false, true), ComposerAction::Send);
    }

    #[test]
    fn a_busy_session_queues_and_the_modifier_steers() {
        assert_eq!(resolve(true, false), ComposerAction::Queue);
        assert_eq!(resolve(true, true), ComposerAction::Steer);
    }

    #[test]
    fn without_an_inbox_queue_collapses_to_steer_and_the_rest_survive() {
        use super::resolve_with_inbox;

        assert_eq!(
            resolve_with_inbox(false, false, false),
            ComposerAction::Send
        );
        assert_eq!(resolve_with_inbox(false, true, false), ComposerAction::Send);
        assert_eq!(
            resolve_with_inbox(true, false, false),
            ComposerAction::Steer
        );
        assert_eq!(resolve_with_inbox(true, true, false), ComposerAction::Steer);
        assert_eq!(resolve_with_inbox(true, false, true), ComposerAction::Queue);
        assert!(!ComposerAction::Queue.is_offered(false));
        assert!(ComposerAction::Queue.is_offered(true));
        assert!(ComposerAction::Send.is_offered(false));
        assert!(ComposerAction::Steer.is_offered(false));
    }

    #[test]
    fn every_action_names_its_own_delivery_and_label() {
        assert_eq!(ComposerAction::Send.label(), "Send");
        assert_eq!(ComposerAction::Send.delivery(), Delivery::Steer);
        assert_eq!(ComposerAction::Queue.label(), "Queue");
        assert_eq!(ComposerAction::Queue.delivery(), Delivery::Queue);
        assert_eq!(ComposerAction::Steer.label(), "Steer");
        assert_eq!(ComposerAction::Steer.delivery(), Delivery::Steer);
    }
}
