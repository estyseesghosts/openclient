//! Model selection state that outlives one session, and how it persists.
//!
//! Five things are kept apart, and only the first two are ever chosen by a
//! write here:
//!
//! 1. A **pinned default** for new sessions, per [`PinScope`]: one server and
//!    project, or the application. Only an explicit user command writes one.
//! 2. **Recent choices** per server, offered by choosers. A recent entry never
//!    becomes a default.
//! 3. The **current session's** model and agent, which the server owns.
//! 4. The **last confirmed** model of a project, which is what that project's
//!    newest session reports; it is read from the server, not stored.
//! 5. The **server default**, asked of the server at creation.
//!
//! New sessions resolve explicit choice, then project pin, then application
//! pin, then server default, through
//! [`crate::session_choice::resolve_session_choice`]. Selecting a model for
//! one session changes none of the stored values except the recent list.
//!
//! Stored records are revisioned so that several processes sharing one store
//! merge rather than overwrite: every write is a read-modify-write of the
//! stored record (see `storage_redb::Store::update_preference`), a cleared
//! pin is kept as a tombstone, and a merge keeps the higher revision. A
//! process holding an older copy can therefore not bring a cleared pin back
//! or drop another process's recent choice.

use std::collections::BTreeMap;

pub use harness_api::check_model;
use harness_api::ModelInfo;
use harness_api::ModelRef;
pub use harness_api::ModelUnavailable;
use identity::ServerId;
use serde::Deserialize;
use serde::Serialize;

use crate::session_choice::SessionPreference;

/// Maximum remembered models per server.
pub const RECENT_MODEL_LIMIT: usize = 8;

/// The preference key of the recent list.
pub const RECENT_MODELS_KEY: &str = "model.recent";

/// Where a pinned default applies.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum PinScope {
    /// One server's project, by its location. The same directory on another
    /// server is a different scope.
    Project {
        /// The server.
        server: ServerId,
        /// The project location as the server reports it.
        location: String,
    },
    /// Every project without its own pin.
    Application,
}

impl PinScope {
    /// The preference key. These are the keys earlier releases used.
    #[must_use]
    pub fn key(&self) -> String {
        match self {
            Self::Project { server, location } => format!("choice/project/{server}/{location}"),
            Self::Application => "choice/application".to_owned(),
        }
    }
}

/// A stored pin: its value, or a tombstone once cleared.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct PinRecord {
    /// Increases with every write to this scope.
    pub revision: u64,
    /// The pinned choice; `None` once cleared.
    pub value: Option<SessionPreference>,
}

impl PinRecord {
    /// Reads a stored record. A record from before revisions is read as
    /// revision zero, so it is kept until the next write; an unreadable one
    /// is no pin.
    #[must_use]
    pub fn decode(stored: &str) -> Option<Self> {
        if let Ok(record) = serde_json::from_str::<Self>(stored) {
            return Some(record);
        }
        let legacy = SessionPreference::decode(stored)?;
        Some(Self {
            revision: 0,
            value: (legacy != SessionPreference::default()).then_some(legacy),
        })
    }

    /// The pin in effect.
    #[must_use]
    pub fn pinned(&self) -> Option<&SessionPreference> {
        self.value.as_ref()
    }

    /// The newer of two copies. On equal revisions a tombstone wins, so a
    /// clear is never undone by a copy that did not see it. Two different
    /// values at the same revision are broken deterministically by their
    /// encoded form, so both merge orders converge on the same winner.
    #[must_use]
    pub fn merge(self, other: Self) -> Self {
        match self.revision.cmp(&other.revision) {
            std::cmp::Ordering::Less => other,
            std::cmp::Ordering::Greater => self,
            std::cmp::Ordering::Equal if other.value.is_none() => other,
            std::cmp::Ordering::Equal if self.value.is_none() => self,
            std::cmp::Ordering::Equal => {
                let mine = serde_json::to_string(&self.value).unwrap_or_default();
                let theirs = serde_json::to_string(&other.value).unwrap_or_default();
                if theirs > mine {
                    other
                } else {
                    self
                }
            }
        }
    }
}

/// Applies an explicit pin or clear to the stored record, for
/// `update_preference`. Returns `None`, leaving storage alone, when nothing
/// would change; a clear of an absent pin writes nothing.
#[must_use]
pub fn write_pin(stored: Option<&str>, value: Option<SessionPreference>) -> Option<String> {
    let value = value.filter(|value| value != &SessionPreference::default());
    let current = stored.and_then(PinRecord::decode).unwrap_or_default();
    if current.value == value {
        return None;
    }
    // A stored revision at the ceiling cannot advance; refuse the write
    // rather than wrapping to a revision every older copy would beat.
    serde_json::to_string(&PinRecord {
        revision: current.revision.checked_add(1)?,
        value,
    })
    .ok()
}

/// One remembered choice.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct RecentModel {
    model: ModelRef,
    /// When it was chosen, in milliseconds since the Unix epoch, so that
    /// processes order each other's choices.
    used_at: u64,
}

/// Recent model choices per server, newest first.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecentModels {
    by_server: BTreeMap<ServerId, Vec<RecentModel>>,
}

impl RecentModels {
    /// Records one choice made at `now` (Unix milliseconds).
    pub fn remember(&mut self, server: ServerId, model: ModelRef, now: u64) {
        let recent = self.by_server.entry(server).or_default();
        let newest = recent.first().map_or(0, |entry| entry.used_at);
        recent.retain(|entry| entry.model != model);
        recent.insert(
            0,
            RecentModel {
                model,
                used_at: now.max(newest.saturating_add(1)),
            },
        );
        recent.truncate(RECENT_MODEL_LIMIT);
    }

    /// The remembered choices for one server, newest first.
    pub fn for_server(&self, server: ServerId) -> impl Iterator<Item = &ModelRef> {
        self.by_server
            .get(&server)
            .into_iter()
            .flatten()
            .map(|entry| &entry.model)
    }

    /// Remembered choices that pass [`check_model`] against `catalog`, so a
    /// variant is offered only with a model that still has it.
    #[must_use]
    pub fn available(&self, server: ServerId, catalog: Option<&[ModelInfo]>) -> Vec<ModelRef> {
        self.for_server(server)
            .filter(|model| check_model(model, catalog).is_ok())
            .cloned()
            .collect()
    }

    /// Adds another copy's choices; each model keeps its latest use.
    pub fn merge(&mut self, other: &Self) {
        for (server, entries) in &other.by_server {
            let mine = self.by_server.entry(*server).or_default();
            for entry in entries {
                match mine.iter_mut().find(|known| known.model == entry.model) {
                    Some(known) => known.used_at = known.used_at.max(entry.used_at),
                    None => mine.push(entry.clone()),
                }
            }
            mine.sort_by_key(|entry| std::cmp::Reverse(entry.used_at));
            mine.truncate(RECENT_MODEL_LIMIT);
        }
    }

    /// Reads the stored list. Servers whose identity does not parse are
    /// dropped without affecting the others; the list of earlier releases,
    /// which had no times, is read in its order. An unreadable document is
    /// `None`, so a caller keeps what it has.
    #[must_use]
    pub fn decode(stored: &str) -> Option<Self> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Entry {
            Timed(RecentModel),
            Legacy(ModelRef),
        }
        let decoded: BTreeMap<String, Vec<Entry>> = serde_json::from_str(stored).ok()?;
        let mut recents = Self::default();
        for (server, entries) in decoded {
            let Ok(server) = server.parse::<ServerId>() else {
                continue;
            };
            let count = entries.len() as u64;
            let mut entries: Vec<RecentModel> = entries
                .into_iter()
                .zip((0..count).rev())
                .map(|(entry, order)| match entry {
                    Entry::Timed(entry) => entry,
                    Entry::Legacy(model) => RecentModel {
                        model,
                        used_at: order,
                    },
                })
                .collect();
            // Stored lists are untrusted: order timed entries newest
            // first and bound every server to the same limit the
            // writers keep, so a corrupt or hand-edited document
            // cannot load an unbounded scan into every chooser call.
            // The sort is stable, so legacy entries keep their order.
            entries.sort_by_key(|entry| std::cmp::Reverse(entry.used_at));
            entries.truncate(RECENT_MODEL_LIMIT);
            recents.by_server.insert(server, entries);
        }
        Some(recents)
    }

    /// The stored form.
    #[must_use]
    pub fn encode(&self) -> Option<String> {
        let encoded: BTreeMap<String, &Vec<RecentModel>> = self
            .by_server
            .iter()
            .map(|(server, entries)| (server.to_string(), entries))
            .collect();
        serde_json::to_string(&encoded).ok()
    }

    /// This copy merged into the stored list, for `update_preference`. An
    /// unreadable stored list is replaced rather than merged.
    #[must_use]
    pub fn merge_into_stored(&self, stored: Option<&str>) -> Option<String> {
        let mut merged = stored.and_then(Self::decode).unwrap_or_default();
        merged.merge(self);
        merged.encode()
    }
}

#[cfg(test)]
mod tests;
