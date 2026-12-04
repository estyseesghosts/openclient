//! Shared display-bounded preview formatting.
//!
//! Every inline row has one character budget. Builders stop reading their
//! source as soon as the budget is exhausted, so a huge shell output, a huge
//! JSON argument tree or thousands of small tool parts cannot force a full
//! copy just to throw the tail away.

#[cfg(test)]
use serde_json::Value;

/// Accumulates up to a fixed number of characters and records whether more
/// input remained.
pub(crate) struct BoundedPreview {
    text: String,
    remaining: usize,
    truncated: bool,
}

impl BoundedPreview {
    /// Creates a preview with a character budget.
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            remaining: limit,
            truncated: false,
        }
    }

    pub(crate) fn is_full(&self) -> bool {
        self.remaining == 0
    }

    /// Marks the preview as incomplete because input remains unread.
    pub(crate) fn mark_truncated(&mut self) {
        self.truncated = true;
    }

    /// Appends characters until the budget is exhausted.
    pub(crate) fn push_str(&mut self, value: &str) {
        for character in value.chars() {
            if self.remaining == 0 {
                self.truncated = true;
                return;
            }
            self.text.push(character);
            self.remaining -= 1;
        }
    }

    /// Appends one character when there is room.
    pub(crate) fn push_char(&mut self, character: char) {
        if self.remaining == 0 {
            self.truncated = true;
            return;
        }
        self.text.push(character);
        self.remaining -= 1;
    }

    /// Consumes the builder.
    pub(crate) fn finish(self) -> (String, bool) {
        (self.text, self.truncated)
    }
}

/// Bounds plain text.
pub(crate) fn text_preview(text: &str, limit: usize) -> (String, bool) {
    let mut preview = BoundedPreview::new(limit);
    preview.push_str(text);
    preview.finish()
}

/// Bounds a JSON value without serializing the whole tree first.
#[cfg(test)]
pub(crate) fn json_preview(value: &Value, limit: usize) -> (String, bool) {
    let mut preview = BoundedPreview::new(limit);
    write_json(&mut preview, value);
    preview.finish()
}

#[cfg(test)]
fn write_json(preview: &mut BoundedPreview, value: &Value) {
    if preview.is_full() {
        preview.mark_truncated();
        return;
    }
    match value {
        Value::Null => preview.push_str("null"),
        Value::Bool(flag) => preview.push_str(if *flag { "true" } else { "false" }),
        Value::Number(number) => preview.push_str(&number.to_string()),
        Value::String(text) => write_json_string(preview, text),
        Value::Array(values) => {
            preview.push_char('[');
            for (index, item) in values.iter().enumerate() {
                if preview.is_full() {
                    preview.mark_truncated();
                    return;
                }
                if index > 0 {
                    preview.push_char(',');
                }
                write_json(preview, item);
            }
            preview.push_char(']');
        }
        Value::Object(entries) => {
            preview.push_char('{');
            for (index, (key, item)) in entries.iter().enumerate() {
                if preview.is_full() {
                    preview.mark_truncated();
                    return;
                }
                if index > 0 {
                    preview.push_char(',');
                }
                write_json_string(preview, key);
                preview.push_char(':');
                write_json(preview, item);
            }
            preview.push_char('}');
        }
    }
}

/// Bounds a provider-neutral value without copying its entire tree.
pub(crate) fn data_preview(value: &harness_api::DataValue, limit: usize) -> (String, bool) {
    let mut preview = BoundedPreview::new(limit);
    write_data(&mut preview, value);
    preview.finish()
}

fn write_data(preview: &mut BoundedPreview, value: &harness_api::DataValue) {
    use harness_api::DataValue;

    if preview.is_full() {
        preview.mark_truncated();
        return;
    }
    match value {
        DataValue::Null => preview.push_str("null"),
        DataValue::Boolean(flag) => preview.push_str(if *flag { "true" } else { "false" }),
        DataValue::Signed(number) => preview.push_str(&number.to_string()),
        DataValue::Unsigned(number) => preview.push_str(&number.to_string()),
        DataValue::Float(number) => match serde_json::Number::from_f64(*number) {
            Some(number) => preview.push_str(&number.to_string()),
            None => preview.push_str("null"),
        },
        DataValue::Text(text) => write_json_string(preview, text),
        DataValue::Sequence(values) => {
            preview.push_char('[');
            for (index, item) in values.iter().enumerate() {
                if preview.is_full() {
                    preview.mark_truncated();
                    return;
                }
                if index > 0 {
                    preview.push_char(',');
                }
                write_data(preview, item);
            }
            preview.push_char(']');
        }
        DataValue::Object(entries) => {
            preview.push_char('{');
            for (index, (key, item)) in entries.iter().enumerate() {
                if preview.is_full() {
                    preview.mark_truncated();
                    return;
                }
                if index > 0 {
                    preview.push_char(',');
                }
                write_json_string(preview, key);
                preview.push_char(':');
                write_data(preview, item);
            }
            preview.push_char('}');
        }
    }
}

fn write_json_string(preview: &mut BoundedPreview, value: &str) {
    preview.push_char('"');
    for character in value.chars() {
        match character {
            '"' => preview.push_str("\\\""),
            '\\' => preview.push_str("\\\\"),
            '\n' => preview.push_str("\\n"),
            '\r' => preview.push_str("\\r"),
            '\t' => preview.push_str("\\t"),
            control if (control as u32) < 0x20 => {
                preview.push_str(&format!("\\u{:04x}", control as u32));
            }
            other => preview.push_char(other),
        }
        if preview.is_full() {
            preview.mark_truncated();
            return;
        }
    }
    preview.push_char('"');
}

#[cfg(test)]
mod tests {
    use super::json_preview;
    use super::text_preview;

    #[test]
    fn text_preview_stops_at_the_budget_and_keeps_whole_characters() {
        let source = "🙂éa".repeat(100);
        let (text, truncated) = text_preview(&source, 5);

        assert!(truncated);
        assert_eq!(text.chars().count(), 5);
        assert_eq!(text, "🙂éa🙂é");
    }

    #[test]
    fn an_exact_budget_is_not_reported_as_truncated() {
        let (text, truncated) = text_preview("abcde", 5);
        assert_eq!(text, "abcde");
        assert!(!truncated);
    }

    #[test]
    fn huge_structured_arguments_stop_inside_the_tree() {
        let huge = "x".repeat(1_000_000);
        let value = serde_json::json!({
            "command": "cat big",
            "first": huge,
            "later": {"nested": huge},
        });
        let (text, truncated) = json_preview(&value, 64);

        assert!(truncated);
        assert_eq!(text.chars().count(), 64);
        assert!(text.starts_with("{\"command\":\"cat big\",\"first\":\""));
        // The preview never reads far enough to include the later key.
        assert!(!text.contains("later"));
    }

    #[test]
    fn json_strings_are_escaped_without_serializing_the_tail() {
        let value = serde_json::json!({"text": "line\n\"quoted\"\u{1}"});
        let (text, truncated) = json_preview(&value, 200);

        assert!(!truncated);
        assert_eq!(text, "{\"text\":\"line\\n\\\"quoted\\\"\\u0001\"}");
    }

    #[test]
    fn neutral_preview_keeps_json_shape_and_bounds() {
        let value = harness_api::DataValue::Object(std::collections::BTreeMap::from([
            (
                "first".to_owned(),
                harness_api::DataValue::Text("x".repeat(10_000)),
            ),
            ("later".to_owned(), harness_api::DataValue::Float(1.0)),
        ]));
        let (text, truncated) = super::data_preview(&value, 32);
        assert!(truncated);
        assert_eq!(text.chars().count(), 32);
        assert!(text.starts_with("{\"first\":\""));
        assert!(!text.contains("later"));
        assert_eq!(
            super::data_preview(&harness_api::DataValue::Float(1.0), 10).0,
            "1.0"
        );
    }

    #[test]
    fn arrays_stop_after_the_budget() {
        let value = serde_json::json!((0..10_000).collect::<Vec<_>>());
        let (text, truncated) = json_preview(&value, 10);

        assert!(truncated);
        assert_eq!(text.chars().count(), 10);
        assert!(text.starts_with("[0,1,2,"));
    }
}
