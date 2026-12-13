//! The Amaretto connection: sessions, history, prompts, interactions
//! and catalogs over one daemon socket.
//!
//! Every daemon call goes through the transport's typed request
//! helper. History is an attach snapshot: its committed events
//! project to canonical records, its prompt, status and commands seed
//! the interaction and catalog reads, and its live state stays folded
//! inside the transport instead of becoming provisional rows.

use std::sync::Mutex;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use amaretto_proto::client::DaemonStatusRes;
use amaretto_proto::client::EmptyBody;
use amaretto_proto::client::EventNotif;
use amaretto_proto::client::PromptKind;
use amaretto_proto::client::PromptNotif;
use amaretto_proto::client::PromptResolvedNotif;
use amaretto_proto::client::SessionAttachReq;
use amaretto_proto::client::SessionAttachRes;
use amaretto_proto::client::SessionCreateReq;
use amaretto_proto::client::SessionCreateRes;
use amaretto_proto::client::SessionInputReq;
use amaretto_proto::client::SessionListReq;
use amaretto_proto::client::SessionListRes;
use amaretto_proto::client::SessionRespondReq;
use amaretto_proto::client::SessionRespondRes;
use amaretto_proto::client::SessionSteerReq;
use amaretto_proto::client::SessionSteerRes;
use amaretto_proto::client::StateNotif;
use amaretto_proto::client::SteerDeliveredAs;
use amaretto_proto::client::TurnState;
use harness_api::BackendError;
use harness_api::BackendInfo;
use harness_api::CatalogBackend;
use harness_api::Connection;
use harness_api::Delivery;
use harness_api::ErrorKind;
use harness_api::EventSource;
use harness_api::Feature;
use harness_api::HistoryPage;
use harness_api::HistoryQuery;
use harness_api::HistoryRecord;
use harness_api::InboxTime;
use harness_api::InboxUser;
use harness_api::InboxUserPayload;
use harness_api::InteractionBackend;
use harness_api::NewSession;
use harness_api::PageOrder;
use harness_api::Pending;
use harness_api::PermissionReply;
use harness_api::ServerChange;
use harness_api::ServerEvent;
use harness_api::SessionBackend;
use harness_api::SessionFilter;
use harness_api::SessionPage;
use harness_api::SessionRecord;
use harness_api::SessionStatus;
use identity::ConnectionEpoch;
use identity::FormId;
use identity::MessageKey;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use serde_json::json;
use serde_json::Value;
use tokio::net::UnixStream;
use tokio::sync::broadcast;

use crate::catalog;
use crate::conversation;
use crate::conversation::DecodedRecord;
use crate::conversation::LiveTranslator;
use crate::interactions;
use crate::transport::RawNotif;
use crate::transport::Transport;

/// How many events one history read asks the daemon to replay. The
/// daemon caps attach replays at this same bound (2000).
const HISTORY_REPLAY_LIMIT: u64 = 2000;
/// Default session list page when the caller names no limit.
const DEFAULT_LIST_LIMIT: u64 = 100;
/// Hard bound on one list fetch, cursor offset included.
const MAX_LIST_FETCH: u64 = 10_000;

/// One Amaretto connection. The stream is taken on first use, when a
/// Tokio runtime exists to spawn the reader and writer tasks.
pub struct AmarettoConnection {
    server: ServerId,
    epoch: ConnectionEpoch,
    version: String,
    #[cfg(unix)]
    stream: Mutex<Option<UnixStream>>,
    #[cfg(not(unix))]
    _platform: (),
    transport: Mutex<Option<Transport>>,
}

impl std::fmt::Debug for AmarettoConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AmarettoConnection")
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl AmarettoConnection {
    /// Builds a connection around the post-hello stream.
    #[cfg(unix)]
    pub(crate) fn new(
        server: ServerId,
        epoch: ConnectionEpoch,
        version: String,
        stream: UnixStream,
    ) -> Self {
        Self {
            server,
            epoch,
            version,
            stream: Mutex::new(Some(stream)),
            transport: Mutex::new(None),
        }
    }

    /// Resolves the transport, spawning its tasks on first use. Must
    /// be called from inside a Tokio runtime.
    fn transport(&self) -> Result<Transport, BackendError> {
        let mut slot = self.transport.lock().map_err(|_| {
            BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
        })?;
        if let Some(transport) = slot.as_ref() {
            return Ok(transport.clone());
        }
        #[cfg(unix)]
        {
            let stream = {
                let mut stream = self.stream.lock().map_err(|_| {
                    BackendError::new(ErrorKind::Transport, "amaretto connection lock poisoned")
                })?;
                stream.take()
            };
            let stream = stream.ok_or_else(|| {
                BackendError::new(ErrorKind::Transport, "amaretto connection is closed")
            })?;
            let transport = Transport::spawn(stream);
            *slot = Some(transport.clone());
            Ok(transport)
        }
        #[cfg(not(unix))]
        {
            let _ = &self.version;
            Err(BackendError::new(
                ErrorKind::Incompatible,
                "amaretto sockets are only available on Unix platforms",
            ))
        }
    }

    fn own_session(&self, session: &SessionKey) -> Result<String, BackendError> {
        if session.server() != self.server {
            return Err(BackendError::new(
                ErrorKind::InvalidRequest,
                "the session belongs to another connection",
            ));
        }
        Ok(session.session().as_str().to_owned())
    }

    fn own_target(&self, target: &OperationTarget) -> Result<String, BackendError> {
        if target.expected_connection() != self.epoch {
            return Err(BackendError::new(
                ErrorKind::Conflict,
                "the connection changed since this action was prepared",
            ));
        }
        self.own_session(target.session())
    }

    fn is_closed(&self) -> bool {
        let Ok(slot) = self.transport.lock() else {
            return true;
        };
        match slot.as_ref() {
            Some(transport) => transport.is_closed(),
            None => {
                #[cfg(unix)]
                {
                    self.stream.lock().is_ok_and(|stream| stream.is_none())
                }
                #[cfg(not(unix))]
                {
                    true
                }
            }
        }
    }

    /// Attaches to one session and caches the snapshot on success.
    async fn attach(&self, sid: &str, replay_limit: u64) -> Result<SessionAttachRes, BackendError> {
        let transport = self.transport()?;
        let body = serde_json::to_value(SessionAttachReq {
            replay_limit,
            env: std::collections::HashMap::new(),
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let attach: SessionAttachRes = transport
            .request_typed(amaretto_proto::client::SESSION_ATTACH, Some(sid), body)
            .await?;
        transport.note_attach(sid, &attach);
        Ok(attach)
    }

    /// The pending prompt of one session, refreshed by an attach when
    /// the cache does not already know one.
    async fn pending_prompt(
        &self,
        sid: &str,
    ) -> Result<Option<amaretto_proto::client::Prompt>, BackendError> {
        let transport = self.transport()?;
        if let Some(cache) = transport.session_cache(sid) {
            if let Some(prompt) = &cache.prompt {
                return Ok(Some(prompt.clone()));
            }
        }
        Ok(self.attach(sid, 0).await?.prompt)
    }

    /// Sends one `session.respond`. A response that is not the first
    /// is a conflict, never silent success.
    async fn respond(
        &self,
        sid: &str,
        prompt_id: &str,
        choice: &str,
        text: Option<String>,
    ) -> Result<(), BackendError> {
        let transport = self.transport()?;
        let body = serde_json::to_value(SessionRespondReq {
            prompt_id: prompt_id.to_owned(),
            choice: choice.to_owned(),
            text,
        })
        .map_err(|error| BackendError::decode(error.to_string()))?;
        let reply: SessionRespondRes = transport
            .request_typed(amaretto_proto::client::SESSION_RESPOND, Some(sid), body)
            .await?;
        if reply.accepted {
            Ok(())
        } else {
            Err(BackendError::new(
                ErrorKind::Conflict,
                "the prompt was already answered or is no longer pending",
            ))
        }
    }
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

fn cursor_offset(cursor: Option<&str>) -> Result<u64, BackendError> {
    match cursor {
        None | Some("") => Ok(0),
        Some(text) => text.parse::<u64>().map_err(|_| {
            BackendError::new(ErrorKind::InvalidRequest, "invalid session list cursor")
        }),
    }
}

/// Live event source: one broadcast subscription plus the stateful
/// translator for committed events.
struct LiveEvents {
    server: ServerId,
    receiver: broadcast::Receiver<RawNotif>,
    translator: LiveTranslator,
}

impl LiveEvents {
    fn session_key(&self, sid: &str) -> Result<SessionKey, BackendError> {
        let session = SessionId::try_new(sid)
            .map_err(|_| BackendError::decode("amaretto sent an invalid session identifier"))?;
        Ok(SessionKey::new(self.server, session))
    }

    fn translate(&mut self, raw: RawNotif) -> ServerEvent {
        let plain = |change: ServerChange| ServerEvent {
            created: None,
            change,
            content: None,
        };
        match raw.t.as_str() {
            amaretto_proto::client::EVENT => {
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(key) = self.session_key(sid) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Ok(notif) = serde_json::from_value::<EventNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                self.translator.translate(&key, &notif.event)
            }
            amaretto_proto::client::PROMPT => {
                let Ok(notif) = serde_json::from_value::<PromptNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let sid_text = raw
                    .sid
                    .clone()
                    .or_else(|| notif.sid.clone())
                    .or_else(|| notif.prompt.via_child.clone())
                    .unwrap_or_default();
                self.translator
                    .note_prompt(&notif.prompt.prompt_id, &sid_text, notif.prompt.kind);
                let Ok(key) = self.session_key(&sid_text) else {
                    return plain(ServerChange::Other);
                };
                match notif.prompt.kind {
                    PromptKind::Approval => {
                        match interactions::permission_request(&key, &notif.prompt) {
                            Ok(request) => plain(ServerChange::PermissionAsked(request)),
                            Err(_) => plain(ServerChange::Undecodable(
                                amaretto_proto::client::PROMPT.to_owned(),
                            )),
                        }
                    }
                    PromptKind::Question => match interactions::form_info(&key, &notif.prompt) {
                        Ok(form) => plain(ServerChange::FormCreated(form)),
                        Err(_) => plain(ServerChange::Undecodable(
                            amaretto_proto::client::PROMPT.to_owned(),
                        )),
                    },
                }
            }
            amaretto_proto::client::PROMPT_RESOLVED => {
                let Ok(notif) = serde_json::from_value::<PromptResolvedNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let known = self.translator.prompt_kind(&notif.prompt_id);
                let sid_text = raw
                    .sid
                    .clone()
                    .or_else(|| known.as_ref().map(|(sid, _)| sid.clone()));
                let Some(sid_text) = sid_text else {
                    return plain(ServerChange::Other);
                };
                let Ok(session_id) = SessionId::try_new(sid_text) else {
                    return plain(ServerChange::Other);
                };
                match known.map(|(_, kind)| kind) {
                    Some(PromptKind::Approval) => match PermissionId::try_new(&notif.prompt_id) {
                        Ok(request) => plain(ServerChange::PermissionReplied {
                            session: session_id,
                            request,
                        }),
                        Err(_) => plain(ServerChange::Other),
                    },
                    Some(PromptKind::Question) => match FormId::try_new(&notif.prompt_id) {
                        Ok(form) => plain(ServerChange::FormReplied {
                            session: session_id,
                            form,
                        }),
                        Err(_) => plain(ServerChange::Other),
                    },
                    None => plain(ServerChange::Other),
                }
            }
            amaretto_proto::client::STATE => {
                let Ok(notif) = serde_json::from_value::<StateNotif>(raw.body) else {
                    return plain(ServerChange::Undecodable(raw.t));
                };
                let Some(sid) = raw.sid.as_deref() else {
                    return plain(ServerChange::Other);
                };
                let Ok(session_id) = SessionId::try_new(sid) else {
                    return plain(ServerChange::Other);
                };
                if notif.state.turn == TurnState::Idle {
                    plain(ServerChange::SessionIdle {
                        session: session_id,
                    })
                } else {
                    plain(ServerChange::SessionStatus {
                        session: session_id,
                        status: SessionStatus::Busy,
                    })
                }
            }
            amaretto_proto::client::LIVE
            | amaretto_proto::client::STATUS
            | amaretto_proto::client::COMMANDS
            | amaretto_proto::client::NOTICE
            | amaretto_proto::client::VIEW
            | amaretto_proto::client::SESSION_SWITCH => plain(ServerChange::Other),
            other => plain(ServerChange::Unknown(other.to_owned())),
        }
    }
}

impl EventSource for LiveEvents {
    fn next(&mut self) -> harness_api::NextEvent<'_> {
        Box::pin(async move {
            match self.receiver.recv().await {
                Ok(raw) => Some(Ok(self.translate(raw))),
                Err(broadcast::error::RecvError::Lagged(lagged)) => Some(Err(BackendError::new(
                    ErrorKind::Transport,
                    format!("amaretto event stream lagged by {lagged} frames; re-read history"),
                ))),
                Err(broadcast::error::RecvError::Closed) => None,
            }
        })
    }
}

fn history_page(
    decoded: Vec<DecodedRecord>,
    query: &HistoryQuery,
) -> Result<HistoryPage, BackendError> {
    let descending = query.order == Some(PageOrder::Descending);
    let cursor_seq: Option<i64> =
        match query.cursor.as_deref() {
            None | Some("") => None,
            Some(text) => Some(text.parse::<i64>().map_err(|_| {
                BackendError::new(ErrorKind::InvalidRequest, "invalid history cursor")
            })?),
        };
    let mut filtered: Vec<DecodedRecord> = decoded
        .into_iter()
        .filter(|record| match cursor_seq {
            None => true,
            Some(seq) => {
                if descending {
                    record.seq < seq
                } else {
                    record.seq > seq
                }
            }
        })
        .collect();
    if descending {
        filtered.reverse();
    }
    let limit = query.limit.map_or(usize::MAX, |limit| {
        usize::try_from(limit).unwrap_or(usize::MAX)
    });
    let has_more = filtered.len() > limit;
    let page: Vec<DecodedRecord> = filtered.into_iter().take(limit).collect();
    let next = if has_more {
        page.last().map(|record| record.seq.to_string())
    } else {
        None
    };
    Ok(HistoryPage {
        records: page.into_iter().map(|record| record.record).collect(),
        next,
    })
}

impl SessionBackend for AmarettoConnection {
    fn info(&self) -> Pending<'_, BackendInfo> {
        let version = self.version.clone();
        let closed = self.is_closed();
        Box::pin(async move {
            if closed {
                Err(BackendError::new(
                    ErrorKind::Transport,
                    "amaretto connection is closed",
                ))
            } else {
                Ok(BackendInfo { version })
            }
        })
    }

    fn events(&self) -> Pending<'_, Box<dyn EventSource>> {
        let server = self.server;
        Box::pin(async move {
            let transport = self.transport()?;
            Ok(Box::new(LiveEvents {
                server,
                receiver: transport.subscribe(),
                translator: LiveTranslator::default(),
            }) as Box<dyn EventSource>)
        })
    }

    fn list_sessions<'a>(&'a self, filter: &'a SessionFilter) -> Pending<'a, SessionPage> {
        Box::pin(async move {
            let transport = self.transport()?;
            let offset = cursor_offset(filter.cursor.as_deref())?;
            let limit = filter.limit.map_or(DEFAULT_LIST_LIMIT, u64::from);
            let fetch = (offset + limit).min(MAX_LIST_FETCH);
            let body = serde_json::to_value(SessionListReq {
                cwd: None,
                limit: fetch,
                parent: filter
                    .parent
                    .as_ref()
                    .map(|parent| parent.as_str().to_owned()),
                include_children: filter.parent.is_some(),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionListRes = transport
                .request_typed(amaretto_proto::client::SESSION_LIST, None, body)
                .await?;
            let total = reply.sessions.len() as u64;
            let page: Vec<SessionRecord> = reply
                .sessions
                .iter()
                .skip(usize::try_from(offset).unwrap_or(usize::MAX))
                .take(usize::try_from(limit).unwrap_or(usize::MAX))
                .map(|meta| catalog::session_record(meta, None, None))
                .collect::<Result<_, _>>()?;
            let covered = offset + page.len() as u64;
            let next = if total > covered {
                Some(covered.to_string())
            } else {
                None
            };
            Ok(SessionPage {
                sessions: page,
                next,
            })
        })
    }

    fn session<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, SessionRecord> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let attach = self.attach(&sid, 0).await?;
            catalog::session_record(
                &attach.session,
                attach.status.as_ref(),
                Some(attach.state.turn),
            )
        })
    }

    fn create_session<'a>(&'a self, new: &'a NewSession) -> Pending<'a, SessionRecord> {
        Box::pin(async move {
            if new.agent.is_some() {
                return Err(BackendError::unsupported("agent selection at creation"));
            }
            if new.title.is_some() {
                return Err(BackendError::unsupported("session titles at creation"));
            }
            let transport = self.transport()?;
            let body = serde_json::to_value(SessionCreateReq {
                cwd: new.directory.as_str().to_owned(),
                model: new.model.as_ref().map(catalog::wire_model_ref),
                profile: None,
                env: std::collections::HashMap::new(),
            })
            .map_err(|error| BackendError::decode(error.to_string()))?;
            let reply: SessionCreateRes = transport
                .request_typed(amaretto_proto::client::SESSION_CREATE, None, body)
                .await?;
            catalog::session_record(&reply.session, None, None)
        })
    }

    fn history<'a>(
        &'a self,
        session: &'a SessionKey,
        query: &'a HistoryQuery,
    ) -> Pending<'a, HistoryPage> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let attach = self.attach(&sid, HISTORY_REPLAY_LIMIT).await?;
            let decoded = conversation::decode_events(session, &attach.events);
            history_page(decoded, query)
        })
    }

    fn message<'a>(&'a self, message: &'a MessageKey) -> Pending<'a, HistoryRecord> {
        Box::pin(async move {
            let sid = self.own_session(message.session())?;
            let attach = self.attach(&sid, HISTORY_REPLAY_LIMIT).await?;
            let decoded = conversation::decode_events(message.session(), &attach.events);
            let wanted = message.message().as_str();
            for record in decoded {
                if let HistoryRecord::Entry(entry) = &record.record {
                    let by_message = entry
                        .message()
                        .is_some_and(|message| message.native() == wanted);
                    let by_item = entry.item().native() == wanted;
                    if by_message || by_item {
                        return Ok(record.record);
                    }
                }
            }
            Err(BackendError::new(
                ErrorKind::NotFound,
                "amaretto has no such message in the replayed history",
            ))
        })
    }

    fn send_prompt<'a>(
        &'a self,
        target: &'a OperationTarget,
        draft: &'a harness_api::PromptDraft,
    ) -> Pending<'a, InboxUser> {
        Box::pin(async move {
            if !draft.files.is_empty() {
                return Err(BackendError::unsupported("prompt file attachments"));
            }
            if !draft.agents.is_empty() {
                return Err(BackendError::unsupported("agent mentions"));
            }
            if draft.text.trim().is_empty() {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "prompt text is empty",
                ));
            }
            let sid = self.own_target(target)?;
            let session_id = target.session().session().clone();
            let transport = self.transport()?;
            let steer = draft.delivery == Some(Delivery::Steer);
            let (request_id, delivered) = if steer {
                let body = serde_json::to_value(SessionSteerReq {
                    text: draft.text.clone(),
                    attachments: Vec::new(),
                })
                .map_err(|error| BackendError::decode(error.to_string()))?;
                let (id, reply): (u64, SessionSteerRes) = {
                    let (id, value) = transport
                        .request_with_id(amaretto_proto::client::SESSION_STEER, Some(&sid), body)
                        .await?;
                    let reply: SessionSteerRes =
                        serde_json::from_value(value).map_err(|error| {
                            BackendError::decode(format!("invalid session.steer reply: {error}"))
                        })?;
                    (id, reply)
                };
                let delivery = if reply.delivered_as == SteerDeliveredAs::Steer {
                    Delivery::Steer
                } else {
                    Delivery::Queue
                };
                (id, delivery)
            } else {
                let body = serde_json::to_value(SessionInputReq {
                    text: draft.text.clone(),
                    attachments: Vec::new(),
                })
                .map_err(|error| BackendError::decode(error.to_string()))?;
                let (id, _) = transport
                    .request_with_id(amaretto_proto::client::SESSION_INPUT, Some(&sid), body)
                    .await?;
                (id, Delivery::Queue)
            };
            let native = format!("amaretto-input-{request_id}");
            let id = identity::MessageId::try_new(native)
                .map_err(|_| BackendError::decode("could not name the admitted prompt"))?;
            Ok(InboxUser {
                id,
                session_id,
                time: InboxTime { created: now_ms() },
                payload: InboxUserPayload {
                    text: draft.text.clone(),
                    files: Vec::new(),
                },
                delivery: delivered,
            })
        })
    }

    fn interrupt<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, bool> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let transport = self.transport()?;
            let known = transport
                .session_cache(&sid)
                .and_then(|cache| cache.state.map(|state| state.turn));
            let was_running = match known {
                Some(turn) => turn != TurnState::Idle,
                None => {
                    let attach = self.attach(&sid, 0).await?;
                    attach.state.turn != TurnState::Idle
                }
            };
            let _: Value = transport
                .request_typed(
                    amaretto_proto::client::SESSION_INTERRUPT,
                    Some(&sid),
                    json!({}),
                )
                .await?;
            Ok(was_running)
        })
    }
}

impl Connection for AmarettoConnection {
    fn supports(&self, feature: Feature) -> bool {
        matches!(
            feature,
            Feature::Models | Feature::Commands | Feature::Interactions
        )
    }

    fn catalogs(&self) -> &dyn CatalogBackend {
        self
    }

    fn interactions(&self) -> &dyn InteractionBackend {
        self
    }
}

impl CatalogBackend for AmarettoConnection {
    fn models<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<harness_api::ModelInfo>> {
        Box::pin(async move {
            let transport = self.transport()?;
            let body = serde_json::to_value(EmptyBody {})
                .map_err(|error| BackendError::decode(error.to_string()))?;
            let status: DaemonStatusRes = transport
                .request_typed(amaretto_proto::client::DAEMON_STATUS, None, body)
                .await?;
            let auth: std::collections::HashMap<&str, bool> = status
                .providers
                .iter()
                .map(|provider| (provider.name.as_str(), provider.auth_configured))
                .collect();
            Ok(status
                .models
                .iter()
                .map(|model| {
                    let (provider, _) = catalog::split_model_ref(&model.model_ref);
                    let enabled = auth.get(provider.as_str()).copied().unwrap_or(true);
                    catalog::model_info(model, enabled)
                })
                .collect())
        })
    }

    fn commands<'a>(&'a self, _directory: &'a str) -> Pending<'a, Vec<harness_api::CommandInfo>> {
        Box::pin(async move {
            let transport = self.transport()?;
            match transport.last_commands() {
                Some(commands) => Ok(commands.iter().map(catalog::command_info).collect()),
                None => Err(BackendError::unsupported(
                    "command catalogs until the daemon pushes commands",
                )),
            }
        })
    }
}

impl InteractionBackend for AmarettoConnection {
    fn permissions<'a>(
        &'a self,
        session: &'a SessionKey,
    ) -> Pending<'a, Vec<harness_api::PermissionRequest>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let Some(prompt) = self.pending_prompt(&sid).await? else {
                return Ok(Vec::new());
            };
            if !interactions::is_approval(&prompt) {
                return Ok(Vec::new());
            }
            Ok(vec![interactions::permission_request(session, &prompt)?])
        })
    }

    fn reply_permission<'a>(
        &'a self,
        target: &'a OperationTarget,
        request: &'a PermissionId,
        reply: PermissionReply,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let Some(prompt) = self.pending_prompt(&sid).await? else {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the prompt is no longer pending",
                ));
            };
            if prompt.prompt_id != request.as_str() {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the prompt is no longer pending",
                ));
            }
            if !interactions::is_approval(&prompt) {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "this prompt is a question, not a permission",
                ));
            }
            let Some(choice) = interactions::choice_for_reply(&prompt, reply) else {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "the prompt does not offer that reply",
                ));
            };
            self.respond(&sid, &prompt.prompt_id, &choice, None).await
        })
    }

    fn forms<'a>(&'a self, session: &'a SessionKey) -> Pending<'a, Vec<harness_api::FormInfo>> {
        Box::pin(async move {
            let sid = self.own_session(session)?;
            let Some(prompt) = self.pending_prompt(&sid).await? else {
                return Ok(Vec::new());
            };
            if interactions::is_approval(&prompt) {
                return Ok(Vec::new());
            }
            Ok(vec![interactions::form_info(session, &prompt)?])
        })
    }

    fn reply_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        answer: &'a harness_api::FormAnswer,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let Some(prompt) = self.pending_prompt(&sid).await? else {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            };
            if prompt.prompt_id != form.as_str() {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            }
            if interactions::is_approval(&prompt) {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "this prompt is a permission, not a form",
                ));
            }
            let submitted = interactions::answer_text(answer)?;
            let (choice, text) = interactions::resolve_answer(&prompt, &submitted)?;
            self.respond(&sid, &prompt.prompt_id, &choice, text).await
        })
    }

    fn cancel_form<'a>(
        &'a self,
        target: &'a OperationTarget,
        form: &'a FormId,
        _message: Option<&'a str>,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let sid = self.own_target(target)?;
            let Some(prompt) = self.pending_prompt(&sid).await? else {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            };
            if prompt.prompt_id != form.as_str() {
                return Err(BackendError::new(
                    ErrorKind::Conflict,
                    "the form is no longer pending",
                ));
            }
            if interactions::is_approval(&prompt) {
                return Err(BackendError::new(
                    ErrorKind::InvalidRequest,
                    "this prompt is a permission, not a form",
                ));
            }
            self.respond(
                &sid,
                &prompt.prompt_id,
                interactions::CANCELLED_CHOICE,
                None,
            )
            .await
        })
    }
}
