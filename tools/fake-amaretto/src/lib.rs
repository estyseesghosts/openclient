//! A deterministic, scriptable stand-in for the Amaretto daemon.
//!
//! Tests bind a `FakeDaemon` on a temp Unix socket, point a real
//! client at it, and script both the starting snapshots and the
//! reactions to client frames. The fake speaks the typed
//! `amaretto-proto` wire protocol and never hand-rolls JSON.
//!
//! ```no_run
//! # async fn example() -> Result<(), fake_amaretto::FakeError> {
//! use fake_amaretto::Scenario;
//! use fake_amaretto::SessionScenario;
//! use fake_amaretto::session_meta;
//! let scenario = Scenario::default()
//!     .with_session(SessionScenario::new(session_meta("s-1")));
//! let daemon = fake_amaretto::FakeDaemon::start(scenario).await?;
//! println!("dial {}", daemon.socket_path().display());
//! # Ok(()) }
//! ```

mod daemon;
mod error;
mod scenario;

pub use daemon::FakeDaemon;
pub use daemon::BLOB_ABORT;
pub use daemon::BLOB_APPEND;
pub use daemon::BLOB_BEGIN;
pub use daemon::BLOB_COMMIT;
pub use daemon::SESSION_FORK;
pub use daemon::UPLOAD_CHUNK_MAX;
pub use daemon::UPLOAD_MAX_BYTES;
pub use error::FakeError;
pub use scenario::approval_prompt;
pub use scenario::assistant_message_event;
pub use scenario::assistant_message_event_from;
pub use scenario::checkpoint_info;
pub use scenario::deterministic_ts;
pub use scenario::event;
pub use scenario::finished_shell_job;
pub use scenario::job;
pub use scenario::running_shell_job;
pub use scenario::script_call_result_event;
pub use scenario::script_call_started_event;
pub use scenario::session_meta;
pub use scenario::tool_result_event;
pub use scenario::turn_ended_event;
pub use scenario::turn_started_event;
pub use scenario::user_message_event;
pub use scenario::InputReply;
pub use scenario::Scenario;
pub use scenario::ScriptedEvent;
pub use scenario::SessionScenario;
