//! An adapter offering only sessions and turns, shared by contract tests.

use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::Connection;
use harness_api::Connector;
use harness_api::EventSource;
use harness_api::HistoryPage;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::NewSession;
use harness_api::NextEvent;
use harness_api::Pending;
use harness_api::PromptDraft;
use harness_api::PromptPolicy;
use harness_api::SessionBackend;
use harness_api::SessionFilter;
use harness_api::SessionPage;
use harness_api::SessionRecord;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use std::sync::Arc;
use std::sync::Mutex;

/// The prompts a minimal adapter was asked to send.
pub(crate) type Sent = Arc<Mutex<Vec<String>>>;

#[derive(Debug)]
pub(crate) struct Minimal {
    pub sent: Sent,
    /// The prompt policy this fake reports to the supervisor.
    pub policy: PromptPolicy,
    /// Whether `Feature::Fork` is offered (and fork calls recorded).
    pub supports_fork: bool,
    /// The `before` boundary of every fork this fake was asked to make.
    pub forked: Arc<Mutex<Vec<Option<MessageId>>>>,
    /// A `rewind_model()` accessor value diverging from `policy`'s own
    /// field, when set: the accessor is what the snapshot must publish.
    pub rewind_model: Option<harness_api::RewindModel>,
    /// Live notices replayed once, in order, when the event stream opens.
    pub notices: Vec<(harness_api::NoticeSeverity, String)>,
    /// When set, rewind is offered and a committed rewind forks into this
    /// session, as a fork-checkpoint harness does.
    pub fork_on_commit: Option<SessionId>,
    /// Stage-with-options calls this fake received, in order.
    pub rewind_stage_options: Arc<Mutex<Vec<harness_api::RewindOptions>>>,
    /// Commit calls this fake received, in order: the explicit options,
    /// or none for a plain commit.
    pub rewind_commit_options: Arc<Mutex<Vec<Option<harness_api::RewindOptions>>>>,
    /// Files a restoring, unforced commit stops on, as replaced by
    /// BackendError::rewind_conflict. Empty means commits never conflict.
    pub commit_conflicts: Vec<String>,
    /// Sessions the supervisor said nobody shows any more.
    pub released: Arc<Mutex<Vec<SessionId>>>,
}

impl Connector for Minimal {
    fn connect(
        &self,
        _server: ServerId,
        _epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn Connection>, BackendError> {
        Ok(Arc::new(MinimalConnection {
            sent: Arc::clone(&self.sent),
            policy: self.policy,
            supports_fork: self.supports_fork,
            forked: Arc::clone(&self.forked),
            rewind_model: self.rewind_model,
            notices: self.notices.clone(),
            fork_on_commit: self.fork_on_commit.clone(),
            rewind_stage_options: Arc::clone(&self.rewind_stage_options),
            rewind_commit_options: Arc::clone(&self.rewind_commit_options),
            commit_conflicts: self.commit_conflicts.clone(),
            released: Arc::clone(&self.released),
        }))
    }
}

struct MinimalConnection {
    sent: Sent,
    policy: PromptPolicy,
    supports_fork: bool,
    forked: Arc<Mutex<Vec<Option<MessageId>>>>,
    rewind_model: Option<harness_api::RewindModel>,
    notices: Vec<(harness_api::NoticeSeverity, String)>,
    fork_on_commit: Option<SessionId>,
    rewind_stage_options: Arc<Mutex<Vec<harness_api::RewindOptions>>>,
    rewind_commit_options: Arc<Mutex<Vec<Option<harness_api::RewindOptions>>>>,
    commit_conflicts: Vec<String>,
    released: Arc<Mutex<Vec<SessionId>>>,
}

/// Replays a fixed list of live events once, then stays open and silent.
struct Scripted {
    pending: std::collections::VecDeque<harness_api::ServerEvent>,
}

impl EventSource for Scripted {
    fn next(&mut self) -> NextEvent<'_> {
        match self.pending.pop_front() {
            Some(event) => Box::pin(std::future::ready(Some(Ok(event)))),
            None => Box::pin(std::future::pending()),
        }
    }
}

fn ready<'a, T: Send + 'a>(value: Result<T, BackendError>) -> Pending<'a, T> {
    Box::pin(async move { value })
}

fn record() -> SessionRecord {
    SessionRecord {
        id: SessionId::try_new("ses_shared").expect("session id"),
        parent: None,
        project: identity::ProjectId::try_new("prj_minimal").expect("project id"),
        agent: None,
        model: None,
        permission_policy: None,
        pending_agent: None,
        pending_model: None,
        cost: None,
        tokens: harness_api::Usage::default(),
        outcome: None,
        title: Some("minimal".into()),
        directory: "/work".into(),
        revert: None,
        busy_ms: None,
        idle_ms: Some(1.0),
        updated_ms: 1.0,
        viewed: false,
        archived: false,
        status_detail: None,
    }
}

impl SessionBackend for MinimalConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        ready(Ok(BackendInfo {
            version: "minimal-1".into(),
        }))
    }
    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        let pending = self
            .notices
            .iter()
            .map(|(severity, text)| harness_api::ServerEvent {
                created: None,
                change: harness_api::ServerChange::Notice {
                    severity: *severity,
                    text: text.clone(),
                },
                content: None,
            })
            .collect();
        ready(Ok(Box::new(Scripted { pending }) as Box<dyn EventSource>))
    }
    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        ready(Ok(SessionPage {
            sessions: if filter.parent.is_none() {
                vec![record()]
            } else {
                Vec::new()
            },
            next: None,
        }))
    }
    fn session<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        ready(Ok(record()))
    }
    fn create_session<'a>(&'a self, _new: &'a NewSession) -> Pending<'a, SessionRecord> {
        ready(Err(BackendError::unsupported("creating sessions")))
    }
    fn history<'a>(
        &'a self,
        _session: &'a SessionKey,
        _query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage> {
        ready(Ok(HistoryPage {
            records: Vec::new(),
            next: None,
        }))
    }
    fn message<'a>(&'a self, _message: &'a MessageKey) -> Pending<'a, HistoryRecord> {
        ready(Err(BackendError::unsupported("reading one message")))
    }
    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a PromptDraft,
    ) -> Pending<'a, harness_api::InboxUser> {
        self.sent.lock().expect("sent").push(draft.text.clone());
        ready(Ok(harness_api::InboxUser {
            id: identity::MessageId::try_new("msg_minimal").expect("message id"),
            session_id: target.session().session().clone(),
            time: harness_api::InboxTime { created: 2.0 },
            payload: harness_api::InboxUserPayload {
                text: draft.text.clone(),
                files: Vec::new(),
            },
            delivery: harness_api::Delivery::Queue,
        }))
    }
    fn interrupt<'a>(&'a self, _session: &'a SessionKey) -> Pending<'a, bool> {
        ready(Ok(false))
    }
    fn release_session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, ()> {
        let released = session.session().clone();
        self.released.lock().expect("released").push(released);
        ready(Ok(()))
    }
}

impl Connection for MinimalConnection {
    fn supports(&self, feature: harness_api::Feature) -> bool {
        (self.supports_fork && feature == harness_api::Feature::Fork)
            || (self.fork_on_commit.is_some() && feature == harness_api::Feature::Rewind)
    }

    fn prompt_policy(&self) -> PromptPolicy {
        self.policy
    }

    fn rewind_model(&self) -> harness_api::RewindModel {
        self.rewind_model.unwrap_or(self.policy.rewind_model)
    }

    fn management(&self) -> &dyn harness_api::ManagementBackend {
        self
    }

    fn rewind(&self) -> &dyn harness_api::RewindBackend {
        self
    }
}

impl MinimalConnection {
    /// A restoring commit with armed conflicts stops on them typed,
    /// unless forced; a conversation-only commit never restores, so
    /// it never conflicts. No fork was made when it stops.
    fn commit_result(
        &self,
        options: Option<harness_api::RewindOptions>,
    ) -> Result<Option<SessionId>, BackendError> {
        let forced = options.is_some_and(|options| options.force);
        let conversation_only = options
            .is_some_and(|options| options.files == harness_api::RewindFiles::ConversationOnly);
        if !forced && !conversation_only && !self.commit_conflicts.is_empty() {
            return Err(BackendError::rewind_conflict(self.commit_conflicts.clone()));
        }
        Ok(self.fork_on_commit.clone())
    }
}

impl harness_api::ManagementBackend for MinimalConnection {
    fn fork_session<'a>(
        &'a self,
        _session: &'a SessionKey,
        before: Option<&'a MessageId>,
    ) -> Pending<'a, SessionRecord> {
        self.forked.lock().expect("forks").push(before.cloned());
        let mut forked = record();
        forked.id = SessionId::try_new("ses_forked").expect("session id");
        ready(Ok(forked))
    }
}

impl harness_api::RewindBackend for MinimalConnection {
    fn stage<'a>(
        &'a self,
        _target: &'a OperationTarget,
        boundary: &'a MessageId,
    ) -> Pending<'a, harness_api::RevertState> {
        ready(Ok(harness_api::RevertState {
            message_id: boundary.clone(),
            snapshot: Some("cp-1".into()),
            files: Vec::new(),
            files_mode: harness_api::RewindFiles::Restore,
        }))
    }

    fn stage_with_options<'a>(
        &'a self,
        target: &'a OperationTarget,
        boundary: &'a MessageId,
        options: harness_api::RewindOptions,
    ) -> Pending<'a, harness_api::RevertState> {
        let _ = target;
        self.rewind_stage_options
            .lock()
            .expect("stage options")
            .push(options);
        ready(Ok(harness_api::RevertState {
            message_id: boundary.clone(),
            snapshot: Some("cp-1".into()),
            files: Vec::new(),
            files_mode: options.files,
        }))
    }

    fn commit<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, Option<SessionId>> {
        self.rewind_commit_options
            .lock()
            .expect("commit options")
            .push(None);
        ready(self.commit_result(None))
    }

    fn commit_with_options<'a>(
        &'a self,
        _target: &'a OperationTarget,
        options: harness_api::RewindOptions,
    ) -> Pending<'a, Option<SessionId>> {
        self.rewind_commit_options
            .lock()
            .expect("commit options")
            .push(Some(options));
        ready(self.commit_result(Some(options)))
    }

    fn clear<'a>(&'a self, _target: &'a OperationTarget) -> Pending<'a, ()> {
        ready(Ok(()))
    }
}
