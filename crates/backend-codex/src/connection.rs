//! One connection generation: its owned process and the requests it serves.
//!
//! The process starts with the first request and is killed when the connection
//! is dropped. Each mutation is sent once; a lost answer stays unknown.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use harness_api as domain;
use harness_api::BackendError;
use harness_api::ErrorKind;
use harness_api::Feature;
use harness_api::Pending;
use identity::ConnectionEpoch;
use identity::MessageId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde::de::DeserializeOwned;
use serde_json::json;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::sync::OnceCell;

use crate::file_uri;
use crate::items;
use crate::process;
use crate::process::CodexSettings;
use crate::process::Held;
use crate::rpc::Rpc;
use crate::state::EventResult;
use crate::state::Inner;
use crate::state::Shared;
use crate::turn_diffs::DiffRangeError;
use crate::turn_diffs::PageOrder;
use crate::wire;

pub(crate) const BUDGET: Duration = Duration::from_secs(30);
/// How long an interrupt waits for a just-admitted turn to start.
const START_WAIT: Duration = Duration::from_secs(5);
/// Turns per history request. A turn holds any number of items.
const TURNS_PER_PAGE: u32 = 50;
/// Codex reports one provider per thread and none per model.
const PROVIDER: &str = "codex";
/// Inline images are the only attachments Codex takes: the prompt path sends
/// any `data:image/` URI as an image and refuses every other inline payload.
const ADMITTED_KINDS: &[domain::AttachmentKind] = &[
    domain::AttachmentKind::Png,
    domain::AttachmentKind::Jpeg,
    domain::AttachmentKind::Gif,
    domain::AttachmentKind::WebP,
    domain::AttachmentKind::Bmp,
];
/// The largest inline image the request envelope can carry. One RPC request
/// is capped at 24 MiB (`rpc::MAX_REQUEST_BYTES`), and a data URL is base64,
/// which grows the payload by 4/3: 16 MiB of image bytes leaves over 2 MiB for
/// the text and the envelope.
const MAX_INLINE_IMAGE_BYTES: usize = 16 * 1024 * 1024;

/// Builds Codex connections for one profile.
#[derive(Clone, Debug)]
pub struct CodexConnector(pub CodexSettings);

impl domain::Connector for CodexConnector {
    fn connect(
        &self,
        server: ServerId,
        epoch: ConnectionEpoch,
    ) -> Result<Arc<dyn domain::Connection>, BackendError> {
        let (shared, events) = Shared::new(server, epoch);
        Ok(Arc::new(CodexConnection {
            settings: self.0.clone(),
            shared: Arc::new(shared),
            live: OnceCell::new(),
            events: Mutex::new(Some(events)),
        }))
    }
}

pub(crate) struct Live {
    pub(crate) rpc: Rpc,
    /// The release that answered.
    pub(crate) version: String,
    /// Whether this connection resolved the native goal contract, from the
    /// profile of a verified release or from a live probe otherwise.
    pub(crate) native_goals: bool,
    /// The same resolution for the native review contract.
    pub(crate) native_review: bool,
    /// Whether the MCP inventory contract is present, from the profile of a
    /// verified release. No probe resolves it for an unverified one.
    pub(crate) mcp_inventory: bool,
    /// The same resolution for the skills contract.
    pub(crate) native_skills: bool,
    /// Dropping this stops our own child, or leaves the daemon.
    pub(crate) _held: Held,
}

pub(crate) struct CodexConnection {
    settings: CodexSettings,
    pub(crate) shared: Arc<Shared>,
    live: OnceCell<Live>,
    events: Mutex<Option<mpsc::Receiver<EventResult>>>,
}

struct Events(mpsc::Receiver<EventResult>);

impl domain::EventSource for Events {
    fn next(&mut self) -> domain::NextEvent<'_> {
        Box::pin(self.0.recv())
    }
}

pub(crate) fn decode<T: DeserializeOwned>(value: Value) -> Result<T, BackendError> {
    serde_json::from_value(value)
        .map_err(|_| BackendError::decode("Codex answered outside the supported schema"))
}

pub(crate) fn refuse(message: impl Into<String>) -> BackendError {
    BackendError::new(ErrorKind::InvalidRequest, message)
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

/// Codex lists one archived bucket per request. The pinned schema accepts
/// `cwd`, `searchTerm` and `sortDirection` on `thread/list`, but this adapter
/// does not send them yet, and it has no project filter at all. Those filter
/// fields are refused rather than dropped.
const SESSION_FILTER_SUPPORT: domain::SessionFilterSupport = domain::SessionFilterSupport {
    search: false,
    archived: true,
    directory: false,
    project: false,
    ascending_order: false,
};

/// Root catalogs omit internal threads; a child catalog requires an exact parent.
fn listed(thread: &wire::Thread, parent: Option<&SessionId>) -> bool {
    match parent {
        Some(parent) => thread.parent_thread_id.as_deref() == Some(parent.as_str()),
        None => {
            !thread.ephemeral
                && thread.parent_thread_id.is_none()
                && thread.source.get("subAgent").is_none()
        }
    }
}

fn model_ref(id: String, variant: Option<String>) -> domain::ModelRef {
    domain::ModelRef {
        id,
        provider_id: PROVIDER.to_owned(),
        variant,
    }
}

impl CodexConnection {
    pub(crate) async fn live(&self) -> Result<&Live, BackendError> {
        self.live
            .get_or_try_init(|| process::start(&self.settings, &self.shared))
            .await
    }

    pub(crate) async fn call(&self, method: &str, params: Value) -> Result<Value, BackendError> {
        self.live().await?.rpc.call(method, params, BUDGET).await
    }

    pub(crate) async fn ask<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, BackendError> {
        decode(self.call(method, params).await?)
    }

    pub(crate) fn own(&self, session: &SessionKey) -> Result<String, BackendError> {
        if session.server() != self.shared.server {
            return Err(refuse("the session belongs to another connection"));
        }
        Ok(session.session().as_str().to_owned())
    }

    pub(crate) fn target(&self, target: &OperationTarget) -> Result<String, BackendError> {
        if target.expected_connection() != self.shared.epoch {
            return Err(BackendError::new(
                ErrorKind::Conflict,
                "the connection changed since this action was prepared",
            ));
        }
        self.own(target.session())
    }

    /// Loads a thread into this process so it accepts input and reports events.
    async fn resume(&self, thread: &str) -> Result<(), BackendError> {
        let revision = {
            let mut inner = self.shared.lock();
            let state = inner.thread(thread);
            if state.loaded {
                return Ok(());
            }
            state.execution_revision
        };
        let resumed: wire::ThreadEnvelope = self
            .ask(
                "thread/resume",
                json!({ "threadId": thread, "excludeTurns": true }),
            )
            .await?;
        if resumed.thread.id != thread {
            return Err(BackendError::decode("Codex resumed a different thread"));
        }
        let reported = reported_policy(resumed.approval_policy.as_ref(), resumed.sandbox.as_ref());
        let status = resumed.thread.status;
        let active = if status == Some(wire::ThreadStatus::Active) {
            match self.turns(thread, 1, None, "desc").await {
                Ok(page) => {
                    if let Some(turn) = page.data.first() {
                        Self::record_turn(&mut self.shared.lock(), thread, turn, true);
                    }
                    page.data.into_iter().next().and_then(|turn| {
                        (turn.status == wire::TurnStatus::InProgress && !turn.id.is_empty())
                            .then_some(turn.id)
                    })
                }
                Err(error) if error.kind == ErrorKind::Incompatible => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let mut inner = self.shared.lock();
        let state = inner.thread(thread);
        state.reconcile_execution(revision, status, active);
        if let Some(policy) = reported {
            state.policy = Some(policy);
        }
        if state.status == Some(wire::ThreadStatus::NotLoaded) {
            return Err(BackendError::new(
                ErrorKind::Busy,
                "Codex closed the thread while resuming it",
            ));
        }
        state.loaded = true;
        Ok(())
    }

    /// Resumes before a mutation. A failure here proves nothing was sent.
    pub(crate) async fn resume_for_change(&self, thread: &str) -> Result<(), BackendError> {
        self.resume(thread).await.map_err(|error| {
            if error.kind.admission_unknown() {
                BackendError::new(ErrorKind::Busy, error.message)
            } else {
                error
            }
        })
    }

    fn record(
        &self,
        thread: wire::Thread,
        archived: Option<bool>,
    ) -> Result<domain::SessionRecord, BackendError> {
        let id = SessionId::try_new(&thread.id)
            .map_err(|_| BackendError::decode("Codex sent an invalid thread identifier"))?;
        // Codex has no project identity; threads group by working directory.
        let project = ProjectId::try_new(&thread.cwd)
            .or_else(|_| ProjectId::try_new(PROVIDER))
            .map_err(|_| BackendError::decode("a project identity is invalid"))?;
        let mut inner = self.shared.lock();
        let state = inner.thread(&thread.id);
        if let Some(archived) = archived {
            state.archived = archived;
        }
        let archived = state.archived;
        let updated_ms = thread.updated_at as f64 * 1000.0;
        let active = state.active.is_some()
            || state.status.or(thread.status) == Some(wire::ThreadStatus::Active);
        let model = state.model.clone().or_else(|| {
            thread
                .model
                .map(|model| model_ref(model, thread.reasoning_effort))
        });
        let permission_policy = state.policy;
        let title = thread
            .name
            .or_else(|| thread.preview.lines().next().map(str::to_owned))
            .filter(|title| !title.is_empty())
            .map(|title| title.chars().take(200).collect());
        let parent = thread
            .parent_thread_id
            .as_deref()
            .map(SessionId::try_new)
            .transpose()
            .map_err(|_| BackendError::decode("Codex sent an invalid parent thread identifier"))?;
        Ok(domain::SessionRecord {
            id,
            parent,
            project,
            agent: None,
            model,
            permission_policy,
            pending_agent: None,
            pending_model: None,
            cost: None,
            tokens: state.usage.unwrap_or_default(),
            outcome: None,
            title,
            directory: thread.cwd,
            revert: None,
            busy_ms: active.then_some(updated_ms),
            idle_ms: (!active).then_some(updated_ms),
            updated_ms,
            viewed: true,
            archived,
            status_detail: None,
        })
    }

    async fn read_thread(&self, thread: &str) -> Result<wire::Thread, BackendError> {
        let read: wire::ThreadEnvelope = self
            .ask(
                "thread/read",
                json!({ "threadId": thread, "includeTurns": false }),
            )
            .await?;
        Ok(read.thread)
    }

    /// Lists one archived bucket. The filter chooses it; the cursor is the
    /// server's own and carries the bucket state forward opaquely.
    async fn list(
        &self,
        filter: &domain::SessionFilter,
    ) -> Result<domain::SessionPage, BackendError> {
        filter.check_supported(SESSION_FILTER_SUPPORT)?;
        let archived = filter.archived.unwrap_or(false);
        let mut params = json!({
            "limit": filter.limit.unwrap_or(50),
            "cursor": filter.cursor.as_deref(),
            "archived": archived,
        });
        if filter.parent.is_some() {
            params["sourceKinds"] = json!([
                "subAgent",
                "subAgentReview",
                "subAgentCompact",
                "subAgentThreadSpawn",
                "subAgentOther",
            ]);
        }
        let page: wire::Page<wire::Thread> = self.ask("thread/list", params).await?;
        let threads = page.data;
        let mut provisional: Vec<wire::Thread> = Vec::new();
        if filter.cursor.is_none() && !archived {
            let inner = self.shared.lock();
            provisional = inner
                .threads
                .values()
                .filter_map(|state| state.provisional.as_ref())
                .filter(|new| !threads.iter().any(|thread| thread.id == new.id))
                .map(copy_thread)
                .collect();
        }
        let mut sessions = Vec::new();
        for thread in threads
            .into_iter()
            .filter(|thread| listed(thread, filter.parent.as_ref()))
        {
            sessions.push(self.record(thread, Some(archived))?);
        }
        // Provisional threads were never listed in either bucket, so
        // recording one must not overwrite archived state from it.
        let mut provisional_sessions = Vec::new();
        for thread in provisional
            .into_iter()
            .filter(|thread| listed(thread, filter.parent.as_ref()) && !archived)
        {
            provisional_sessions.push(self.record(thread, None)?);
        }
        sessions.splice(0..0, provisional_sessions);
        Ok(domain::SessionPage {
            sessions,
            next: page.next_cursor,
        })
    }

    async fn create(
        &self,
        new: &domain::NewSession,
    ) -> Result<domain::SessionRecord, BackendError> {
        if new.agent.is_some() {
            return Err(BackendError::unsupported("choosing an agent"));
        }
        let model = new.model.as_ref().map(|model| model.id.clone());
        let mut params = json!({ "cwd": new.directory.as_str(), "model": model });
        if let Some(policy) = new.policy {
            // thread/start takes the sandbox as its string mode, unlike
            // turn/start, which takes the tagged policy object.
            let (approval, sandbox) = requested_policy(policy)?;
            params["approvalPolicy"] = json!(approval);
            params["sandbox"] = json!(sandbox);
        }
        let started: wire::ThreadEnvelope = self.ask("thread/start", params).await?;
        let reported_model = started
            .model
            .map(|id| model_ref(id, started.reasoning_effort.clone()));
        let reported = reported_policy(started.approval_policy.as_ref(), started.sandbox.as_ref());
        let mut thread = started.thread;
        if let Some(title) = &new.title {
            // The thread exists now, so a failed rename must not read as a
            // failed creation.
            if self
                .call(
                    "thread/name/set",
                    json!({ "threadId": thread.id, "name": title }),
                )
                .await
                .is_ok()
            {
                thread.name = Some(title.clone());
            }
        }
        {
            let mut inner = self.shared.lock();
            let state = inner.thread(&thread.id);
            state.loaded = true;
            // A null request still gets a model: the daemon answers with
            // its default, which later turns re-send by that id.
            state.model = new.model.clone().or(reported_model);
            if let Some(policy) = reported {
                state.policy = Some(policy);
            }
            state.provisional = Some(copy_thread(&thread));
        }
        self.record(thread, Some(false))
    }

    async fn turns(
        &self,
        thread: &str,
        limit: u32,
        cursor: Option<&str>,
        direction: &str,
    ) -> Result<wire::Page<wire::Turn>, BackendError> {
        self.ask(
            "thread/turns/list",
            json!({
                "threadId": thread,
                "limit": limit,
                "cursor": cursor,
                "itemsView": "full",
                "sortDirection": direction,
            }),
        )
        .await
    }

    async fn page(
        &self,
        session: &SessionKey,
        query: &domain::HistoryQuery,
    ) -> Result<domain::HistoryPage, BackendError> {
        let thread = self.own(session)?;
        // Resuming subscribes to live events. Reading works without it.
        drop(self.resume(&thread).await);
        let descending = query.order != Some(domain::PageOrder::Ascending);
        let direction = if descending { "desc" } else { "asc" };
        let limit = query
            .limit
            .unwrap_or(TURNS_PER_PAGE)
            .clamp(1, TURNS_PER_PAGE);
        let (turns, next) = match self
            .turns(&thread, limit, query.cursor.as_deref(), direction)
            .await
        {
            Ok(page) => (page.data, page.next_cursor),
            Err(error) if error.kind == ErrorKind::Incompatible => {
                if self.shared.lock().thread(&thread).provisional.is_some() {
                    (Vec::new(), None)
                } else {
                    (self.whole_history(&thread, descending).await?, None)
                }
            }
            // Codex 0.179 refuses thread/turns/list (-32600) on a thread
            // with no user message yet, reporting it as not materialized.
            // Reading the whole thread is positive evidence instead: an
            // empty thread answers no turns. Only the first page can hit
            // this, since a cursor implies an earlier successful page.
            Err(error) if error.kind == ErrorKind::InvalidRequest && query.cursor.is_none() => {
                (self.whole_history(&thread, descending).await?, None)
            }
            Err(error) => return Err(error),
        };
        {
            let mut inner = self.shared.lock();
            // A page in the requested order keeps the retained turns in
            // chronological order: an older descending page is prepended.
            for turn in &turns {
                Self::record_turn(&mut inner, &thread, turn, descending);
            }
        }
        let mut records = Vec::new();
        for turn in turns {
            let mut turn_records = items::turn_records(session, turn);
            if descending {
                turn_records.reverse();
            }
            records.append(&mut turn_records);
        }
        Ok(domain::HistoryPage { records, next })
    }

    /// Threads from older Codex releases cannot be paged.
    async fn whole_history(
        &self,
        thread: &str,
        descending: bool,
    ) -> Result<Vec<wire::Turn>, BackendError> {
        let read = self
            .call(
                "thread/read",
                json!({ "threadId": thread, "includeTurns": true }),
            )
            .await?;
        let turns = read
            .pointer("/thread/turns")
            .cloned()
            .unwrap_or_else(|| json!([]));
        let mut turns: Vec<wire::Turn> = decode(turns)?;
        {
            let mut inner = self.shared.lock();
            if descending {
                for turn in turns.iter().rev() {
                    Self::record_turn(&mut inner, thread, turn, true);
                }
            } else {
                for turn in &turns {
                    Self::record_turn(&mut inner, thread, turn, false);
                }
            }
        }
        if descending {
            turns.reverse();
        }
        Ok(turns)
    }

    /// Keeps one stored turn's file changes for the session diff.
    fn record_turn(inner: &mut Inner, thread: &str, turn: &wire::Turn, front: bool) {
        let report = items::turn_report(turn);
        // An unfinished turn with nothing yet is missing, not empty.
        let files = if report.files.is_empty() && !report.complete {
            None
        } else {
            Some(report.files)
        };
        inner.thread(thread).diffs.record_history(
            &turn.id,
            files,
            if front {
                PageOrder::Front
            } else {
                PageOrder::Back
            },
        );
    }

    async fn prompt(
        &self,
        target: &OperationTarget,
        draft: &domain::PromptDraft,
    ) -> Result<domain::InboxUser, BackendError> {
        let thread = self.target(target)?;
        let input = input(draft)?;
        self.resume_for_change(&thread).await?;
        let client_id = uuid::Uuid::new_v4().to_string();
        let (active, model, policy, revision) = {
            let mut inner = self.shared.lock();
            let state = inner.thread(&thread);
            if state.active.is_none() && state.status == Some(wire::ThreadStatus::Active) {
                return Err(BackendError::new(
                    ErrorKind::Busy,
                    "Codex is working but its active turn is unknown",
                ));
            }
            (
                state.active.clone(),
                state.model.clone(),
                state.policy,
                state.execution_revision,
            )
        };
        match active {
            Some(turn) => {
                if draft.delivery == Some(domain::Delivery::Queue) {
                    return Err(BackendError::new(
                        ErrorKind::Busy,
                        "Codex is working; steer the turn or wait for it to finish",
                    ));
                }
                self.call(
                    "turn/steer",
                    json!({
                        "threadId": thread,
                        "expectedTurnId": turn,
                        "input": input,
                        "clientUserMessageId": client_id,
                    }),
                )
                .await?;
            }
            None => {
                let mut params = json!({
                    "threadId": thread,
                    "input": input,
                    "clientUserMessageId": client_id,
                });
                if let (Some(model), Some(params)) = (model, params.as_object_mut()) {
                    params.insert("model".into(), json!(model.id));
                    if let Some(effort) = model.variant {
                        params.insert("effort".into(), json!(effort));
                    }
                }
                if let (Some((approval, sandbox)), Some(params)) =
                    (policy.and_then(turn_policy), params.as_object_mut())
                {
                    // turn/start takes the sandbox as a tagged policy
                    // object, not the thread/start string mode.
                    params.insert("approvalPolicy".into(), json!(approval));
                    params.insert("sandboxPolicy".into(), sandbox);
                }
                let started = self.call("turn/start", params).await?;
                let Some(turn) = started
                    .pointer("/turn/id")
                    .and_then(Value::as_str)
                    .filter(|turn| !turn.is_empty())
                else {
                    return Err(BackendError::decode(
                        "Codex answered turn/start without a turn id",
                    ));
                };
                {
                    let mut inner = self.shared.lock();
                    let state = inner.thread(&thread);
                    if state.execution_revision == revision
                        && state.finished.as_deref() != Some(turn)
                    {
                        state.active = Some(turn.to_owned());
                        state.status = Some(wire::ThreadStatus::Active);
                    }
                }
            }
        }
        Ok(domain::InboxUser {
            id: MessageId::try_new(&client_id)
                .map_err(|_| BackendError::decode("a prompt identity is invalid"))?,
            session_id: target.session().session().clone(),
            time: domain::InboxTime { created: now_ms() },
            payload: domain::InboxUserPayload {
                text: draft.text.clone(),
                files: draft
                    .files
                    .iter()
                    .map(|file| domain::InboxFile {
                        name: file.name.clone(),
                    })
                    .collect(),
            },
            delivery: domain::Delivery::Steer,
        })
    }

    async fn stop(&self, session: &SessionKey) -> Result<bool, BackendError> {
        let thread = self.own(session)?;
        self.resume_for_change(&thread).await?;
        let turn = {
            let mut inner = self.shared.lock();
            let state = inner.thread(&thread);
            match &state.active {
                Some(turn) => turn.clone(),
                None if state.is_busy() => {
                    return Err(BackendError::new(
                        ErrorKind::Busy,
                        "Codex is working but its active turn is unknown",
                    ));
                }
                None => return Ok(false),
            }
        };
        // Codex refuses an interrupt between accepting a turn and starting it.
        let mut changes = self.shared.turns.subscribe();
        let ready = async {
            loop {
                {
                    let mut inner = self.shared.lock();
                    let state = inner.thread(&thread);
                    if state.active.as_deref() != Some(turn.as_str()) {
                        return false;
                    }
                    if state.started.as_deref() == Some(turn.as_str()) {
                        return true;
                    }
                }
                if changes.changed().await.is_err() {
                    return false;
                }
            }
        };
        // On a timeout the interrupt is still sent and Codex decides.
        if tokio::time::timeout(START_WAIT, ready).await == Ok(false) {
            return Ok(false);
        }
        if self.shared.lock().thread(&thread).active.as_deref() != Some(turn.as_str()) {
            return Ok(false);
        }
        self.call(
            "turn/interrupt",
            json!({ "threadId": thread, "turnId": turn }),
        )
        .await?;
        Ok(true)
    }

    async fn all_models(&self) -> Result<Vec<wire::Model>, BackendError> {
        let mut models = Vec::new();
        let mut cursor: Option<String> = None;
        // Bounded so a repeating cursor cannot loop forever.
        for _ in 0..20 {
            let page: wire::Page<wire::Model> = self
                .ask("model/list", json!({ "cursor": cursor, "limit": 100 }))
                .await?;
            models.extend(page.data);
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        Ok(models)
    }

    async fn fork(
        &self,
        session: &SessionKey,
        before: Option<&MessageId>,
    ) -> Result<domain::SessionRecord, BackendError> {
        let thread = self.own(session)?;
        self.resume_for_change(&thread).await?;
        let last = match before {
            None => None,
            Some(message) => {
                let boundary = message.as_str().split_once(':').map(|(turn, _)| turn);
                let boundary = boundary.ok_or_else(|| refuse("the message names no turn"))?;
                Some(self.turn_before(&thread, boundary).await?)
            }
        };
        let forked: wire::ThreadEnvelope = self
            .ask(
                "thread/fork",
                json!({ "threadId": thread, "lastTurnId": last, "excludeTurns": true }),
            )
            .await?;
        self.shared.lock().thread(&forked.thread.id).loaded = true;
        self.record(forked.thread, Some(false))
    }

    /// The turn preceding `boundary`, which a fork keeps through.
    async fn turn_before(&self, thread: &str, boundary: &str) -> Result<String, BackendError> {
        let mut cursor: Option<String> = None;
        let mut previous = None;
        for _ in 0..200 {
            let page = self
                .turns(thread, TURNS_PER_PAGE, cursor.as_deref(), "asc")
                .await?;
            for turn in page.data {
                if turn.id == boundary {
                    return previous
                        .ok_or_else(|| refuse("there is nothing before the first turn to fork"));
                }
                previous = Some(turn.id);
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        Err(BackendError::new(
            ErrorKind::NotFound,
            "the turn to fork before was not found",
        ))
    }
}

fn copy_thread(thread: &wire::Thread) -> wire::Thread {
    wire::Thread {
        id: thread.id.clone(),
        cwd: thread.cwd.clone(),
        preview: thread.preview.clone(),
        name: thread.name.clone(),
        model: thread.model.clone(),
        reasoning_effort: thread.reasoning_effort.clone(),
        updated_at: thread.updated_at,
        status: thread.status,
        parent_thread_id: thread.parent_thread_id.clone(),
        source: thread.source.clone(),
        ephemeral: thread.ephemeral,
    }
}

/// Builds turn input. Files other than inline images are named in the text and
/// read by Codex under its own sandbox.
fn input(draft: &domain::PromptDraft) -> Result<Vec<Value>, BackendError> {
    if !draft.agents.is_empty() {
        return Err(BackendError::unsupported("agent mentions"));
    }
    let mut text = draft.text.clone();
    let mut images = Vec::new();
    for file in &draft.files {
        if file.uri.starts_with("data:image/") {
            images.push(json!({ "type": "image", "url": file.uri }));
        } else if file.uri.starts_with("data:") {
            return Err(refuse("Codex accepts inline images only"));
        } else if file.mention.is_none() {
            let reference = file_uri::reference(&file.uri)
                .ok_or_else(|| refuse("a file path cannot be referenced safely"))?;
            text.push('\n');
            text.push_str(&reference);
        }
    }
    let mut input = vec![json!({ "type": "text", "text": text })];
    input.append(&mut images);
    Ok(input)
}

impl domain::SessionBackend for CodexConnection {
    fn info(&self) -> Pending<'_, domain::BackendInfo> {
        Box::pin(async move {
            let live = self.live().await?;
            Ok(domain::BackendInfo {
                version: live.version.clone(),
            })
        })
    }

    fn events(&self) -> Pending<'_, Box<dyn domain::EventSource>> {
        Box::pin(async move {
            self.live().await?;
            let receiver = self
                .events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .ok_or_else(|| refuse("the event stream is already open"))?;
            Ok(Box::new(Events(receiver)) as Box<dyn domain::EventSource>)
        })
    }

    fn list_sessions<'a>(
        &'a self,
        filter: &'a domain::SessionFilter,
    ) -> Pending<'a, domain::SessionPage> {
        Box::pin(self.list(filter))
    }

    fn session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, domain::SessionRecord> {
        Box::pin(async move {
            let thread = self.read_thread(&self.own(session)?).await?;
            self.record(thread, None)
        })
    }

    fn create_session<'a>(
        &'a self,
        new: &'a domain::NewSession,
    ) -> Pending<'a, domain::SessionRecord> {
        Box::pin(self.create(new))
    }

    fn history<'a>(
        &'a self,
        session: &'a SessionKey,
        query: &'a domain::HistoryQuery,
    ) -> Pending<'a, domain::HistoryPage> {
        Box::pin(self.page(session, query))
    }

    fn message<'a>(&'a self, message: &'a MessageKey) -> Pending<'a, domain::HistoryRecord> {
        Box::pin(async move {
            let session = message.session().clone();
            let wanted = message.message().as_str().to_owned();
            let mut cursor: Option<String> = None;
            // Page the full history: one page is only the newest
            // TURNS_PER_PAGE turns. Bounded, with a repeated-cursor guard.
            for _ in 0..200 {
                let query = domain::HistoryQuery {
                    limit: None,
                    order: None,
                    cursor: cursor.clone(),
                };
                let page = self.page(&session, &query).await?;
                if let Some(record) = page.records.into_iter().find(|record| match record {
                    domain::HistoryRecord::Entry(entry) => {
                        entry.item().native() == wanted
                            || entry.message().is_some_and(|id| id.native() == wanted)
                    }
                    domain::HistoryRecord::Diagnostic(_) => false,
                }) {
                    return Ok(record);
                }
                match page.next {
                    Some(next) if Some(&next) != cursor.as_ref() => cursor = Some(next),
                    _ => break,
                }
            }
            Err(BackendError::new(ErrorKind::NotFound, "no such message"))
        })
    }

    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a domain::PromptDraft,
    ) -> Pending<'a, domain::InboxUser> {
        Box::pin(self.prompt(target, draft))
    }

    fn interrupt<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, bool> {
        Box::pin(self.stop(session))
    }
}

impl domain::ManagementBackend for CodexConnection {
    fn start_review<'a>(
        &'a self,
        target: &'a OperationTarget,
        changes: &'a domain::NativeReviewTarget,
    ) -> Pending<'a, ()> {
        Box::pin(async move { self.start_native_review(target, changes).await })
    }

    fn update_session<'a>(
        &'a self,
        target: &'a OperationTarget,
        title: Option<&'a str>,
        archived: Option<bool>,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            if let Some(title) = title {
                self.resume_for_change(&thread).await?;
                self.call(
                    "thread/name/set",
                    json!({ "threadId": thread, "name": title }),
                )
                .await?;
            }
            if let Some(archived) = archived {
                let method = if archived {
                    "thread/archive"
                } else {
                    "thread/unarchive"
                };
                self.call(method, json!({ "threadId": thread })).await?;
                let mut inner = self.shared.lock();
                let state = inner.thread(&thread);
                state.loaded = false;
                state.archived = archived;
            }
            Ok(())
        })
    }

    fn delete_session<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            self.call("thread/delete", json!({ "threadId": thread }))
                .await?;
            self.shared.lock().threads.remove(&thread);
            Ok(())
        })
    }

    fn fork_session<'a>(
        &'a self,
        session: &'a SessionKey,
        before: Option<&'a MessageId>,
    ) -> Pending<'a, domain::SessionRecord> {
        Box::pin(self.fork(session, before))
    }

    fn revert_history<'a>(
        &'a self,
        target: &'a OperationTarget,
        before: &'a MessageId,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            let (turn, _) = before
                .as_str()
                .split_once(':')
                .ok_or_else(|| refuse("the message names no turn"))?;
            self.resume_for_change(&thread).await?;
            if self.shared.lock().thread(&thread).is_busy() {
                return Err(BackendError::new(
                    ErrorKind::Busy,
                    "Codex is working; stop the turn before reverting",
                ));
            }
            self.call(
                "thread/revert",
                json!({ "threadId": thread, "beforeTurnId": turn }),
            )
            .await?;
            Ok(())
        })
    }

    fn switch_model<'a>(
        &'a self,
        target: &'a OperationTarget,
        model: &'a domain::ModelRef,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            // Codex takes the model with the next turn.
            self.shared.lock().thread(&thread).model = Some(model.clone());
            Ok(())
        })
    }

    fn set_permission_policy<'a>(
        &'a self,
        target: &'a OperationTarget,
        policy: domain::PermissionPolicy,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let thread = self.target(target)?;
            // Validate before storing: an uninterpreted part must never
            // become a guessed wire value on a later turn.
            requested_policy(policy)?;
            self.shared.lock().thread(&thread).policy = Some(policy);
            Ok(())
        })
    }

    fn export_session<'a>(
        &'a self,
        session: &'a SessionKey,
        redaction: domain::ExportRedaction,
    ) -> Pending<'a, domain::SessionExport> {
        // The daemon has no export method; the neutral conversation read
        // from history is exported client-side and labelled as such. That
        // document is the conversation itself, so a requested redaction is
        // refused rather than silently ignored.
        Box::pin(async move {
            if redaction == domain::ExportRedaction::Redacted {
                return Err(BackendError::unsupported("a redacted session export"));
            }
            domain::export_from_conversation(self, session).await
        })
    }
}

impl domain::CatalogBackend for CodexConnection {
    fn models<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<domain::ModelInfo>> {
        Box::pin(async move {
            Ok(self
                .all_models()
                .await?
                .into_iter()
                .map(model_info)
                .collect())
        })
    }

    fn default_model<'a>(&'a self, _directory: &'a str) -> Pending<'a, Option<domain::ModelInfo>> {
        Box::pin(async move {
            let models = self.all_models().await?;
            Ok(models
                .into_iter()
                .find(|model| model.is_default)
                .map(model_info))
        })
    }

    fn mcp_servers<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<domain::McpServerInfo>> {
        Box::pin(self.read_mcp_servers())
    }

    fn mcp_resources<'a>(&'a self, _directory: &'a str) -> Pending<'a, domain::McpResourceCatalog> {
        Box::pin(self.read_mcp_resource_catalog())
    }

    fn skills<'a>(&'a self, directory: &'a str) -> Pending<'a, Vec<domain::SkillSummary>> {
        Box::pin(async move {
            // A changed notification invalidates Codex's own cache. The flag
            // is taken before the call and restored on failure, so a change
            // that arrives while this read is in flight is not lost.
            let force_reload = self.shared.skills_stale.swap(false, Ordering::AcqRel);
            let answer: wire::SkillsListResponse = match self
                .ask(
                    "skills/list",
                    json!({ "cwds": [directory], "forceReload": force_reload }),
                )
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    if force_reload {
                        self.shared.skills_stale.store(true, Ordering::Release);
                    }
                    return Err(error);
                }
            };
            Ok(answer
                .data
                .iter()
                .flat_map(|entry| entry.skills.iter())
                .map(skill_summary)
                .collect())
        })
    }

    fn set_skill_enabled<'a>(
        &'a self,
        _directory: &'a str,
        selector: &'a domain::SkillSelector,
        enabled: bool,
    ) -> Pending<'a, domain::SkillConfigOutcome> {
        Box::pin(async move {
            // Exactly the chosen selector is sent. The other key stays
            // absent, never null or empty.
            let mut params = json!({ "enabled": enabled });
            match selector {
                domain::SkillSelector::Name(name) => params["name"] = json!(name),
                domain::SkillSelector::Path(path) => params["path"] = json!(path),
                _ => return Err(refuse("a skill selector this build does not interpret")),
            }
            let answer: wire::SkillsConfigWriteResponse =
                self.ask("skills/config/write", params).await?;
            Ok(domain::SkillConfigOutcome {
                effective_enabled: answer.effective_enabled,
                extra: answer.extra,
            })
        })
    }

    fn set_skill_extra_roots<'a>(
        &'a self,
        _directory: &'a str,
        roots: &'a [String],
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            self.call("skills/extraRoots/set", json!({ "extraRoots": roots }))
                .await?;
            Ok(())
        })
    }
}

/// Translates one Codex skill. Codex has no separate skill id, so its name
/// is the identifier every other operation already uses. Fields the neutral
/// model does not name stay in `extra` as reported.
fn skill_summary(skill: &wire::SkillMetadata) -> domain::SkillSummary {
    domain::SkillSummary {
        id: skill.name.clone(),
        name: skill.name.clone(),
        description: skill.description.clone(),
        // Codex decides invocation itself and reports no such flag.
        autoinvoke: false,
        enabled: skill.enabled,
        scope: skill.scope.as_deref().map(skill_scope),
        extra: skill.extra.clone(),
    }
}

/// A reported scope. One this build does not interpret stays Unknown.
fn skill_scope(value: &str) -> domain::SkillScope {
    match value {
        "user" => domain::SkillScope::User,
        "repo" => domain::SkillScope::Repo,
        "system" => domain::SkillScope::System,
        "admin" => domain::SkillScope::Admin,
        _ => domain::SkillScope::Unknown,
    }
}

fn model_info(model: wire::Model) -> domain::ModelInfo {
    domain::ModelInfo {
        provider_id: PROVIDER.to_owned(),
        id: model.model,
        name: Some(model.display_name),
        kind: None,
        enabled: !model.hidden,
        variants: model
            .supported_reasoning_efforts
            .into_iter()
            .map(|effort| domain::ModelVariant {
                id: effort.reasoning_effort,
            })
            .collect(),
        limit: None,
    }
}

impl domain::InboxBackend for CodexConnection {
    fn compact<'a>(&'a self, target: &'a OperationTarget) -> Pending<'a, domain::InboxCompaction> {
        Box::pin(async move {
            let thread = self.target(target)?;
            self.resume_for_change(&thread).await?;
            self.call("thread/compact/start", json!({ "threadId": thread }))
                .await?;
            Ok(domain::InboxCompaction {
                id: MessageId::try_new(format!("compact-{}", uuid::Uuid::new_v4()))
                    .map_err(|_| BackendError::decode("a compaction identity is invalid"))?,
                session_id: target.session().session().clone(),
                time: domain::InboxTime { created: now_ms() },
                delivery: domain::Delivery::Steer,
            })
        })
    }

    fn pending_compactions<'a>(
        &'a self,
        _session: &'a SessionKey,
    ) -> Pending<'a, Vec<domain::InboxCompaction>> {
        // Codex runs compaction as a turn and keeps no queue of them.
        Box::pin(async { Ok(Vec::new()) })
    }
}

impl domain::InspectionBackend for CodexConnection {
    fn diff<'a>(
        &'a self,
        session: &'a SessionKey,
        from: Option<&'a MessageId>,
        to: Option<&'a MessageId>,
        context: Option<u32>,
    ) -> Pending<'a, Vec<domain::FileDiff>> {
        Box::pin(async move {
            let thread = self.own(session)?;
            if context.is_some() {
                return Err(BackendError::unsupported(
                    "a requested diff context; Codex reports each patch as it renders it",
                ));
            }
            let inner = self.shared.lock();
            let state = inner.threads.get(&thread).ok_or_else(|| {
                BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the session has no read turns to diff",
                )
            })?;
            state
                .diffs
                .range(from.map(MessageId::as_str), to.map(MessageId::as_str))
                .map_err(range_error)
        })
    }

    fn native_goal<'a>(
        &'a self,
        session: &'a SessionKey,
        _directory: &'a str,
    ) -> Pending<'a, Option<domain::NativeGoal>> {
        Box::pin(async move { self.read_native_goal(&self.own(session)?).await })
    }

    fn change_native_goal<'a>(
        &'a self,
        target: &'a OperationTarget,
        action: &'a domain::NativeGoalAction,
    ) -> Pending<'a, Option<domain::NativeGoal>> {
        Box::pin(async move { self.apply_native_goal(&self.target(target)?, action).await })
    }

    fn permission_policy<'a>(
        &'a self,
        directory: &'a str,
    ) -> Pending<'a, domain::PermissionPolicy> {
        Box::pin(async move {
            let answer = self
                .call(
                    "config/read",
                    json!({ "cwd": directory, "includeLayers": false }),
                )
                .await?;
            policy(&answer)
        })
    }

    fn usage_limits<'a>(&'a self, _directory: &'a str) -> Pending<'a, Option<domain::UsageReport>> {
        Box::pin(async move {
            let answer = self.call("account/rateLimits/read", Value::Null).await?;
            let mut account = domain::UsageAccount::default();
            if let Some(rate_limits) = answer.get("rateLimits") {
                account.meters = ["primary", "secondary"]
                    .into_iter()
                    .filter_map(|name| limit(name, rate_limits.get(name)?))
                    .collect();
                account.extra = unknown_fields(rate_limits, &["primary", "secondary"]);
            }
            // Codex has no location-scoped limits, so the report carries none.
            Ok(Some(domain::UsageReport {
                location: None,
                accounts: vec![account],
                extra: BTreeMap::new(),
            }))
        })
    }

    fn find_files<'a>(
        &'a self,
        directory: &'a str,
        query: &'a str,
        limit: u32,
    ) -> Pending<'a, Vec<domain::FsEntry>> {
        Box::pin(async move {
            let found = self
                .call(
                    "fuzzyFileSearch",
                    json!({ "query": query, "roots": [directory] }),
                )
                .await?;
            Ok(found
                .get("files")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .take(limit as usize)
                .filter_map(|file| {
                    let path = file.get("path")?.as_str()?.to_owned();
                    let kind = match file.get("match_type").and_then(Value::as_str) {
                        Some("directory") => "directory",
                        _ => "file",
                    };
                    Some(domain::FsEntry {
                        path,
                        kind: kind.to_owned(),
                    })
                })
                .collect())
        })
    }
}

impl domain::Connection for CodexConnection {
    fn supports(&self, feature: Feature) -> bool {
        // ServiceReload and ServiceRestart stay false: the app-server
        // protocol documents no configuration reload or restart. A private
        // stdio app-server is a child this client owns, but it is closed
        // with its connection, and reconnecting is the separate operation
        // that replaces it.
        if matches!(feature, Feature::Goals | Feature::NativeReview) {
            return self.live.get().is_some_and(|live| match feature {
                Feature::Goals => live.native_goals,
                Feature::NativeReview => live.native_review,
                _ => false,
            });
        }
        // MCP status and resources come from one profile-gated method.
        // Only a profile whose schema declares it advertises either.
        if matches!(feature, Feature::Mcp | Feature::McpResources) {
            return self.live.get().is_some_and(|live| live.mcp_inventory);
        }
        // The skills surface is declared by every verified release and
        // probed for an unverified one. Configuration writes and extra
        // roots ship with the listing, so one resolution gates them all.
        if matches!(
            feature,
            Feature::Skills | Feature::SkillConfigWrite | Feature::SkillExtraRoots
        ) {
            return self.live.get().is_some_and(|live| live.native_skills);
        }
        // MCP mutation, MCP connection and single-form reads are not
        // mapped by this adapter. Codex exposes MCP status, resource reads
        // and an OAuth login, but no route to add, remove or connect a
        // server, and this adapter does not write configuration. No method
        // reads one form by identity. They stay unadvertised.
        if matches!(
            feature,
            Feature::McpMutation | Feature::McpConnection | Feature::FormGet
        ) {
            return false;
        }
        // Skill files and activation stay unadvertised. The only skill file
        // read is `plugin/skill/read`, a remote-plugin lookup needing a
        // marketplace and remote plugin id the catalog does not report, so
        // mapping it would guess an identity. Activation is an OpenCode
        // operation Codex does not expose.
        if matches!(feature, Feature::SkillFiles | Feature::SkillActivation) {
            return false;
        }
        matches!(
            feature,
            Feature::SessionEditing
                | Feature::Fork
                | Feature::ModelSelection
                | Feature::Models
                | Feature::Interactions
                | Feature::Compaction
                | Feature::FileSearch
                | Feature::Diff
                | Feature::HistoryRevert
                | Feature::UsageLimits
                | Feature::PermissionPolicy
                | Feature::PermissionPolicySet
                | Feature::SessionExport
        )
    }
    fn management(&self) -> &dyn domain::ManagementBackend {
        self
    }
    fn catalogs(&self) -> &dyn domain::CatalogBackend {
        self
    }
    fn interactions(&self) -> &dyn domain::InteractionBackend {
        self
    }
    fn inbox(&self) -> &dyn domain::InboxBackend {
        self
    }
    fn inspection(&self) -> &dyn domain::InspectionBackend {
        self
    }
    fn prompt_policy(&self) -> domain::PromptPolicy {
        // Codex takes inline images and no other attachment: its prompt path
        // sends `data:image/` URIs as images and refuses other inline data.
        // It has no mention dialect of its own, so typed text is sent
        // unchanged. Its rewind drops later turns without touching files,
        // and its native goal is accounted in tokens.
        domain::PromptPolicy::new(
            MAX_INLINE_IMAGE_BYTES,
            ADMITTED_KINDS,
            domain::MentionDialect::PlainText,
        )
        .with_rewind_model(domain::RewindModel::HistoryRevert)
        .with_goal_model(domain::GoalModel::Tokens)
    }
    fn rewind_model(&self) -> domain::RewindModel {
        domain::RewindModel::HistoryRevert
    }
    fn goal_model(&self) -> domain::GoalModel {
        domain::GoalModel::Tokens
    }
}

/// The thread/start spellings of a requested policy.
///
/// A part this build does not interpret is refused rather than guessed.
fn requested_policy(
    policy: domain::PermissionPolicy,
) -> Result<(&'static str, &'static str), BackendError> {
    let approval = match policy.approval {
        domain::ApprovalPolicy::Untrusted => "untrusted",
        domain::ApprovalPolicy::OnRequest => "on-request",
        domain::ApprovalPolicy::Never => "never",
        _ => {
            return Err(BackendError::unsupported(
                "an approval policy this build does not interpret",
            ));
        }
    };
    let sandbox = match policy.sandbox {
        domain::SandboxPolicy::ReadOnly => "read-only",
        domain::SandboxPolicy::WorkspaceWrite => "workspace-write",
        domain::SandboxPolicy::DangerFullAccess => "danger-full-access",
        _ => {
            return Err(BackendError::unsupported(
                "a sandbox policy this build does not interpret",
            ));
        }
    };
    Ok((approval, sandbox))
}

/// The policy a start or resume envelope reported.
///
/// A reported part this build does not interpret is Unknown, never a
/// guessed default; None means the envelope carried neither field.
fn reported_policy(
    approval: Option<&Value>,
    sandbox: Option<&Value>,
) -> Option<domain::PermissionPolicy> {
    let approval = approval.map(|value| match value.as_str() {
        Some("untrusted") => domain::ApprovalPolicy::Untrusted,
        Some("on-request") => domain::ApprovalPolicy::OnRequest,
        Some("never") => domain::ApprovalPolicy::Never,
        _ => domain::ApprovalPolicy::Unknown,
    });
    let sandbox = sandbox.map(|value| {
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .or_else(|| value.as_str());
        match kind {
            Some("readOnly" | "read-only") => domain::SandboxPolicy::ReadOnly,
            Some("workspaceWrite" | "workspace-write") => domain::SandboxPolicy::WorkspaceWrite,
            Some("dangerFullAccess" | "danger-full-access") => {
                domain::SandboxPolicy::DangerFullAccess
            }
            _ => domain::SandboxPolicy::Unknown,
        }
    });
    match (approval, sandbox) {
        (None, None) => None,
        (approval, sandbox) => Some(domain::PermissionPolicy::new(
            approval.unwrap_or(domain::ApprovalPolicy::Unknown),
            sandbox.unwrap_or(domain::SandboxPolicy::Unknown),
        )),
    }
}

/// The turn/start override for a fully known policy.
///
/// turn/start takes the sandbox as a tagged object, unlike thread/start's
/// string mode. A part this build does not interpret is left out, so the
/// daemon keeps its own setting instead of receiving a guess.
fn turn_policy(policy: domain::PermissionPolicy) -> Option<(&'static str, Value)> {
    let approval = match policy.approval {
        domain::ApprovalPolicy::Untrusted => "untrusted",
        domain::ApprovalPolicy::OnRequest => "on-request",
        domain::ApprovalPolicy::Never => "never",
        _ => return None,
    };
    // The full tagged object the daemon itself reports, with the schema's
    // defaults spelled out, rather than relying on its deserializer defaults.
    let sandbox = match policy.sandbox {
        domain::SandboxPolicy::ReadOnly => {
            json!({ "type": "readOnly", "networkAccess": false })
        }
        domain::SandboxPolicy::WorkspaceWrite => json!({
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": false,
            "excludeTmpdirEnvVar": false,
            "excludeSlashTmp": false,
        }),
        domain::SandboxPolicy::DangerFullAccess => json!({ "type": "dangerFullAccess" }),
        _ => return None,
    };
    Some((approval, sandbox))
}

/// Reads the two policy fields Codex reported.
///
/// A field it did not report, or a value this build does not interpret, is
/// unknown rather than a guessed default. A response without a configuration
/// object is malformed.
fn policy(answer: &Value) -> Result<domain::PermissionPolicy, BackendError> {
    let config = answer
        .get("config")
        .and_then(Value::as_object)
        .ok_or_else(|| BackendError::decode("config/read returned no configuration"))?;
    let approval = match config.get("approval_policy").and_then(Value::as_str) {
        Some("untrusted") => domain::ApprovalPolicy::Untrusted,
        Some("on-request") => domain::ApprovalPolicy::OnRequest,
        Some("never") => domain::ApprovalPolicy::Never,
        _ => domain::ApprovalPolicy::Unknown,
    };
    let sandbox = match config.get("sandbox_mode").and_then(Value::as_str) {
        Some("read-only") => domain::SandboxPolicy::ReadOnly,
        Some("workspace-write") => domain::SandboxPolicy::WorkspaceWrite,
        Some("danger-full-access") => domain::SandboxPolicy::DangerFullAccess,
        _ => domain::SandboxPolicy::Unknown,
    };
    Ok(domain::PermissionPolicy::new(approval, sandbox))
}

/// A reported window; one without a usage figure says nothing.
fn limit(kind: &str, window: &Value) -> Option<domain::UsageMeter> {
    let used = window.get("usedPercent")?.as_f64()?;
    Some(domain::UsageMeter {
        kind: kind.to_owned(),
        label: None,
        window_minutes: window.get("windowDurationMins").and_then(Value::as_u64),
        // Codex reported a whole percent before the report grew meters; keep
        // that value so the mapping changes shape without changing figures.
        used_percent: Some(used.clamp(0.0, 100.0).round()),
        limited: None,
        resets_at: window
            .get("resetsAt")
            .and_then(Value::as_i64)
            .map(|at| at as f64),
        extra: unknown_fields(window, &["usedPercent", "windowDurationMins", "resetsAt"]),
    })
}

/// The adapter error for a range the retained turns cannot answer.
fn range_error(error: DiffRangeError) -> BackendError {
    match error {
        DiffRangeError::NoTurns => {
            BackendError::unsupported("a session diff before any turn was read")
        }
        DiffRangeError::UnknownMessage(message) => BackendError::new(
            ErrorKind::InvalidRequest,
            format!("no retained turn contains message {message}"),
        ),
        DiffRangeError::Reversed => BackendError::new(
            ErrorKind::InvalidRequest,
            "the diff range starts after it ends",
        ),
        DiffRangeError::Unreported(turn) => BackendError::new(
            ErrorKind::Incompatible,
            format!("no diff was reported for turn {turn}"),
        ),
    }
}

/// Fields of `value` that the named keys do not cover.
fn unknown_fields(value: &Value, known: &[&str]) -> BTreeMap<String, Value> {
    value
        .as_object()
        .map(|fields| {
            fields
                .iter()
                .filter(|(key, _)| !known.contains(&key.as_str()))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use harness_api::Connector as _;
    use harness_api::ErrorKind;
    use harness_api::Feature;
    use serde_json::json;

    use super::CodexConnector;
    use crate::process::CodexSettings;

    #[test]
    fn the_codex_connection_is_coherent() {
        let connector = CodexConnector(CodexSettings::new(PathBuf::from("/bin/false")));
        let connection = connector
            .connect(identity::ServerId::new(), identity::ConnectionEpoch::new(1))
            .expect("connection");
        assert!(
            connection.supports_coherence_violations().is_empty(),
            "{:?}",
            connection.supports_coherence_violations()
        );
        // Codex reports an approval and sandbox policy, not a ruleset;
        // adding the ruleset feature must not change that report.
        assert!(connection.supports(Feature::PermissionPolicy));
        // The session diff reads retained turns, so it is advertised
        // wherever history is; it needs no optional release contract.
        assert!(connection.supports(Feature::Diff));
        assert!(!connection.supports(Feature::PermissionRules));
        assert!(!connection.supports(Feature::Projects));
        assert!(!connection.supports(Feature::ShellInventory));
        // Codex has no server export, import, log or stats method. Export is
        // still offered, as a labelled client-side document built from
        // neutral history; the other three report unsupported.
        assert!(connection.supports(Feature::SessionExport));
        assert!(!connection.supports(Feature::SessionImport));
        assert!(!connection.supports(Feature::SessionLog));
        assert!(!connection.supports(Feature::SessionStats));
    }

    #[test]
    fn inline_images_are_sent_and_other_inline_data_is_refused() {
        let draft = |uri: &str| harness_api::PromptDraft {
            text: "look".into(),
            delivery: None,
            files: vec![harness_api::PromptFileAttachment {
                uri: uri.into(),
                ..Default::default()
            }],
            agents: Vec::new(),
            resume: None,
        };
        let sent = super::input(&draft("data:image/png;base64,AAAA"))
            .expect("an inline image is admitted");
        assert_eq!(sent[0], json!({ "type": "text", "text": "look" }));
        assert_eq!(
            sent[1],
            json!({ "type": "image", "url": "data:image/png;base64,AAAA" })
        );
        let error = super::input(&draft("data:text/plain;base64,AAAA"))
            .expect_err("other inline data is refused");
        assert_eq!(error.kind, ErrorKind::InvalidRequest);
    }
}
