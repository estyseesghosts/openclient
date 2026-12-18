//! Renderer-independent interaction contracts.
//!
//! Desktop and Android must agree on what a control *means*, its accessibility
//! role and the order focus moves through it, while keeping their own layouts
//! and gestures. These types are intentionally free of GPUI and Makepad.

/// Accessibility role announced for a control.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum AccessibilityRole {
    /// A navigation container.
    Navigation,
    /// An action button, including a recycled transcript row action.
    Button,
    /// A two-state control such as Details or expansion.
    Toggle,
    /// An editable text field.
    TextInput,
    /// Non-interactive text.
    Label,
    /// Live status such as `running` or `unread count`.
    Status,
    /// One semantic transcript row.
    TranscriptRow,
    /// A modal sheet, for example permissions or server setup.
    Sheet,
    /// A progress indicator.
    Progress,
    /// A link that navigates to a qualified session or child session.
    Link,
    /// An image with an accessibility description.
    Image,
}

/// A region that owns its own focus order.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum FocusScope {
    /// Server and project sidebar.
    Sidebar,
    /// Transcript conversation.
    Conversation,
    /// Prompt composer.
    Composer,
    /// Full-content inspector.
    Inspector,
    /// Permission or form sheet.
    Sheet,
    /// Settings screen.
    Settings,
    /// First-run server setup.
    ServerSetup,
}

/// One focusable control in a scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FocusTarget {
    /// Stable name within the scope, used for large-screen and screen-reader
    /// identity. It must not be a row index.
    pub key: String,
    /// Accessibility announcement.
    pub role: AccessibilityRole,
    /// Human-readable label. Never a raw upstream model or server ID.
    pub label: String,
}

impl FocusTarget {
    /// Builds a focus target.
    #[must_use]
    pub fn new(key: impl Into<String>, role: AccessibilityRole, label: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            role,
            label: label.into(),
        }
    }
}

/// Document-order focus flow for one scope.
///
/// A renderer maps its native focus events onto this order. The flow is small
/// and explicit: virtualized transcript rows expose their actions here only
/// when mounted, so 10,000 messages do not become 10,000 accessibility nodes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FocusFlow {
    scope: FocusScope,
    targets: Vec<FocusTarget>,
    active: Option<usize>,
}

impl FocusFlow {
    /// Builds a flow for one scope.
    ///
    /// Targets with an empty or whitespace-only key are dropped, and a
    /// repeated key keeps only its first target, so focus(key) can never
    /// silently land on an arbitrary duplicate.
    #[must_use]
    pub fn new(scope: FocusScope, targets: Vec<FocusTarget>) -> Self {
        let mut seen: Vec<String> = Vec::new();
        let targets: Vec<FocusTarget> = targets
            .into_iter()
            .filter(|target| {
                if target.key.trim().is_empty() || seen.iter().any(|key| key == &target.key) {
                    return false;
                }
                seen.push(target.key.clone());
                true
            })
            .collect();
        let active = if targets.is_empty() { None } else { Some(0) };
        Self {
            scope,
            targets,
            active,
        }
    }

    /// Owning scope.
    #[must_use]
    pub const fn scope(&self) -> FocusScope {
        self.scope
    }

    /// Focusable controls in document order.
    #[must_use]
    pub fn targets(&self) -> &[FocusTarget] {
        &self.targets
    }

    /// Currently focused target.
    #[must_use]
    pub fn active(&self) -> Option<&FocusTarget> {
        self.active.and_then(|index| self.targets.get(index))
    }

    /// Moves focus forward, wrapping at the end.
    pub fn move_next(&mut self) -> Option<&FocusTarget> {
        if self.targets.is_empty() {
            self.active = None;
            return None;
        }
        self.active = Some(match self.active {
            Some(index) if index + 1 < self.targets.len() => index + 1,
            _ => 0,
        });
        self.active()
    }

    /// Moves focus backward, wrapping at the start.
    pub fn move_previous(&mut self) -> Option<&FocusTarget> {
        if self.targets.is_empty() {
            self.active = None;
            return None;
        }
        self.active = Some(match self.active {
            Some(index) if index > 0 => index - 1,
            _ => self.targets.len() - 1,
        });
        self.active()
    }

    /// Focuses a target by its stable key.
    ///
    /// Returns `false` when the key is not mounted in this scope. A renderer
    /// must not interpret that as permission to focus the nearest widget.
    pub fn focus(&mut self, key: &str) -> bool {
        match self.targets.iter().position(|target| target.key == key) {
            Some(index) => {
                self.active = Some(index);
                true
            }
            None => false,
        }
    }
}

/// A screen in the shared navigation model.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Screen {
    /// Server list and pairing entry point.
    Servers,
    /// Session list for one selected server.
    Sessions,
    /// Conversation for a qualified session.
    Conversation,
    /// Full-content inspector for one qualified item.
    Inspector,
    /// Settings.
    Settings,
    /// First-run or explicit server pairing.
    ServerSetup,
    /// Contextual permission or form sheet.
    Sheet,
}

/// Maximum entries kept in a NavigationStack, root included.
const MAX_NAVIGATION_DEPTH: usize = 64;

/// Back-stack that never discards the root screen.
///
/// Desktop uses it for toolbar history and Android for the system back button;
/// neither renderer may invent its own stack semantics.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NavigationStack {
    screens: Vec<Screen>,
}

impl NavigationStack {
    /// Starts at the server list.
    #[must_use]
    pub fn new() -> Self {
        Self {
            screens: vec![Screen::Servers],
        }
    }

    /// Current screen.
    ///
    /// # Panics
    ///
    /// Cannot panic in practice: the stack starts with the root screen, and no
    /// operation removes the root, so the last entry always exists.
    #[must_use]
    pub fn current(&self) -> Screen {
        *self.screens.last().expect("the stack is never empty")
    }

    /// Pushes a screen.
    ///
    /// Pushing the current screen again is a no-op, and the stack is capped
    /// at MAX_NAVIGATION_DEPTH entries (the root is never dropped): past
    /// the cap the oldest non-root entry is discarded first.
    pub fn push(&mut self, screen: Screen) {
        if self.current() == screen {
            return;
        }
        while self.screens.len() >= MAX_NAVIGATION_DEPTH {
            self.screens.remove(1);
        }
        self.screens.push(screen);
    }

    /// Returns to the previous screen.
    ///
    /// Returns `false` at the root, so callers can let Android finish the
    /// activity instead of popping into a nonexistent screen.
    pub fn back(&mut self) -> bool {
        if self.screens.len() <= 1 {
            return false;
        }
        self.screens.pop();
        true
    }

    /// Discards everything above the root.
    pub fn reset(&mut self) {
        self.screens.truncate(1);
    }
}

impl Default for NavigationStack {
    fn default() -> Self {
        Self::new()
    }
}

/// A window command shared by desktop shortcut handling and mobile actions.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Command {
    /// Toggle the server/project sidebar.
    ToggleSidebar,
    /// Toggle the full-content inspector.
    ToggleInspector,
    /// Focus the composer.
    FocusComposer,
    /// Move to the live transcript tail.
    JumpToLatest,
    /// Toggle reasoning and activity details.
    ToggleDetails,
    /// Open settings.
    OpenSettings,
    /// Open the contextual permission sheet.
    OpenPermissions,
    /// Submit the composed prompt.
    SubmitPrompt,
    /// Navigate back.
    NavigateBack,
    /// Open server setup.
    OpenServerSetup,
    /// Cycle the theme.
    CycleTheme,
}

impl Command {
    /// Whether the command must be suppressed while a text field owns focus.
    ///
    /// IME composition and text selection take precedence over window commands;
    /// only explicit text actions survive.
    #[must_use]
    pub const fn suppressed_by_text_focus(self) -> bool {
        !matches!(
            self,
            Command::SubmitPrompt | Command::NavigateBack | Command::FocusComposer
        )
    }
}

#[cfg(test)]
mod tests {
    use super::AccessibilityRole;
    use super::Command;
    use super::FocusFlow;
    use super::FocusScope;
    use super::FocusTarget;
    use super::NavigationStack;
    use super::Screen;

    fn flow() -> FocusFlow {
        FocusFlow::new(
            FocusScope::Composer,
            vec![
                FocusTarget::new("draft", AccessibilityRole::TextInput, "Message the agent"),
                FocusTarget::new("send", AccessibilityRole::Button, "Send"),
            ],
        )
    }

    #[test]
    fn focus_wraps_in_document_order() {
        let mut flow = flow();
        assert_eq!(
            flow.active().map(|target| target.key.as_str()),
            Some("draft")
        );
        assert_eq!(
            flow.move_next().map(|target| target.key.as_str()),
            Some("send")
        );
        assert_eq!(
            flow.move_next().map(|target| target.key.as_str()),
            Some("draft")
        );
        assert_eq!(
            flow.move_previous().map(|target| target.key.as_str()),
            Some("send")
        );
    }

    #[test]
    fn focusing_an_unmounted_key_keeps_the_current_target() {
        let mut flow = flow();
        assert!(!flow.focus("recycled-row-9000"));
        assert_eq!(
            flow.active().map(|target| target.key.as_str()),
            Some("draft")
        );
        assert!(flow.focus("send"));
        assert_eq!(
            flow.active().map(|target| target.key.as_str()),
            Some("send")
        );
    }

    #[test]
    fn an_empty_flow_has_no_focus() {
        let mut flow = FocusFlow::new(FocusScope::Sheet, Vec::new());
        assert!(flow.active().is_none());
        assert!(flow.move_next().is_none());
        assert!(flow.move_previous().is_none());
    }

    #[test]
    fn duplicate_and_blank_focus_keys_are_dropped() {
        let flow = FocusFlow::new(
            FocusScope::Composer,
            vec![
                FocusTarget::new("draft", AccessibilityRole::TextInput, "Message"),
                FocusTarget::new("draft", AccessibilityRole::Button, "Duplicate"),
                FocusTarget::new("  ", AccessibilityRole::Button, "Blank"),
                FocusTarget::new("send", AccessibilityRole::Button, "Send"),
            ],
        );
        let keys: Vec<&str> = flow
            .targets()
            .iter()
            .map(|target| target.key.as_str())
            .collect();
        assert_eq!(keys, ["draft", "send"]);
        assert_eq!(flow.targets()[0].label, "Message");
    }

    #[test]
    fn navigation_push_dedupes_current_and_caps_depth() {
        let mut stack = NavigationStack::new();
        stack.push(Screen::Servers);
        assert_eq!(
            stack.screens.len(),
            1,
            "pushing the current screen is a no-op"
        );
        let cycle = [Screen::Sessions, Screen::Conversation, Screen::Settings];
        for i in 0..200 {
            stack.push(cycle[i % cycle.len()]);
        }
        assert!(
            stack.screens.len() <= super::MAX_NAVIGATION_DEPTH,
            "stack depth is capped"
        );
        assert_eq!(
            stack.screens[0],
            Screen::Servers,
            "the root is never dropped"
        );
    }

    #[test]
    fn back_never_leaves_the_root_screen() {
        let mut stack = NavigationStack::new();
        assert_eq!(stack.current(), Screen::Servers);
        assert!(!stack.back());

        stack.push(Screen::Sessions);
        stack.push(Screen::Conversation);
        assert!(stack.back());
        assert_eq!(stack.current(), Screen::Sessions);
        stack.reset();
        assert_eq!(stack.current(), Screen::Servers);
        assert!(!stack.back());
    }

    #[test]
    fn window_commands_yield_to_text_composition() {
        assert!(Command::ToggleSidebar.suppressed_by_text_focus());
        assert!(Command::ToggleInspector.suppressed_by_text_focus());
        assert!(Command::CycleTheme.suppressed_by_text_focus());
        assert!(!Command::SubmitPrompt.suppressed_by_text_focus());
        assert!(!Command::NavigateBack.suppressed_by_text_focus());
    }
}
