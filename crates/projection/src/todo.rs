//! Typed todo items carried by a todo tool's input.
//!
//! A todo tool sends the whole list as tool input, so the list is read from
//! the call's settled input rather than from its output text. The projection
//! keeps the harness's own status word: a status this build does not name
//! stays unknown instead of being rounded to pending or completed.

use harness_api::DataValue;

/// Where one todo item stands.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TodoStatus {
    /// Not started.
    Pending,
    /// Being worked on.
    InProgress,
    /// Done.
    Completed,
    /// Abandoned by the harness.
    Cancelled,
    /// A status this build does not name. The harness's text is kept when it
    /// sent one, so a consumer can still show it.
    Unknown(Option<String>),
}

impl TodoStatus {
    /// Whether the item reads as checked. Only a completed item is checked.
    #[must_use]
    pub fn is_checked(&self) -> bool {
        matches!(self, Self::Completed)
    }

    /// Whether the item reads as unchecked: open, active or abandoned, but
    /// never done.
    #[must_use]
    pub fn is_unchecked(&self) -> bool {
        matches!(self, Self::Pending | Self::InProgress | Self::Cancelled)
    }

    /// Whether the harness sent a status this build does not name.
    #[must_use]
    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown(_))
    }
}

/// One item of a todo list, with the harness's text and status preserved.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TodoItem {
    /// Item text exactly as the harness sent it.
    pub text: String,
    /// Where the item stands.
    pub status: TodoStatus,
}

/// Reads the todo list from a tool input.
///
/// `None` means the input carried no readable `todos` list. `Some` with an
/// empty vector means it carried an empty list, which is a real answer and
/// not the same as missing. Items that are not objects with non-empty text
/// are skipped; every kept item keeps its text and status.
#[must_use]
pub(crate) fn from_input(input: &DataValue) -> Option<Vec<TodoItem>> {
    let DataValue::Object(fields) = input else {
        return None;
    };
    let Some(DataValue::Sequence(values)) = fields.get("todos") else {
        return None;
    };
    Some(values.iter().filter_map(item).collect())
}

fn item(value: &DataValue) -> Option<TodoItem> {
    let DataValue::Object(fields) = value else {
        return None;
    };
    let Some(DataValue::Text(text)) = fields.get("content") else {
        return None;
    };
    if text.is_empty() {
        return None;
    }
    Some(TodoItem {
        text: text.clone(),
        status: status(fields.get("status")),
    })
}

fn status(value: Option<&DataValue>) -> TodoStatus {
    match value {
        Some(DataValue::Text(text)) => match text.as_str() {
            "pending" => TodoStatus::Pending,
            "in_progress" => TodoStatus::InProgress,
            "completed" => TodoStatus::Completed,
            "cancelled" => TodoStatus::Cancelled,
            other => TodoStatus::Unknown(Some(other.to_owned())),
        },
        _ => TodoStatus::Unknown(None),
    }
}
