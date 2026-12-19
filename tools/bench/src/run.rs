//! Benchmark driver: fixtures, measurements, and the report.

use std::sync::Arc;
use std::time::Instant;

use conversations::ConversationStore;
use diagnostics::redact_json;
use harness_api::ConversationChange;
use harness_api::ConversationEntry;
use harness_api::ConversationEvent;
use harness_api::ItemId;
use harness_api::NativeEventId;
use harness_api::PartTarget;
use harness_api::TextKind;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::OperationTarget;
use identity::ProjectId;
use identity::ServerId;
use identity::SessionId;
use identity::SessionKey;
use presentation::ListPlan;
use presentation::TranscriptState;
use projection::fixture_messages;
use projection::replay;
use projection::RowMetric;
use projection::TranscriptItemId;
use projection::Viewport;
use projection::ViewportConfig;
use runtime::ActiveConversation;
use serde_json::Value;

/// Number of repetitions used by one benchmark.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Iterations(usize);

impl Iterations {
    fn from_env() -> Self {
        let raw = std::env::var("SANDCAT_BENCH_ITERATIONS").ok();
        let (iterations, warning) = Self::parse(raw.as_deref());
        if let Some(warning) = warning {
            eprintln!(
                "warning: SANDCAT_BENCH_ITERATIONS {warning}; using {} iterations",
                iterations.0
            );
        }
        iterations
    }

    /// Parses an optional iteration count, returning the fallback and a
    /// warning describing it whenever the supplied value cannot be used
    /// as given. Absence of a value is not a fallback.
    fn parse(raw: Option<&str>) -> (Self, Option<String>) {
        const DEFAULT_ITERATIONS: usize = 64;
        match raw {
            None => (Self(DEFAULT_ITERATIONS), None),
            Some(raw) => match raw.parse::<usize>() {
                Ok(count) if count > 0 => (Self(count), None),
                Ok(_) => (
                    Self(1),
                    Some(format!("{raw:?} is not positive and was clamped to 1")),
                ),
                Err(error) => (
                    Self(DEFAULT_ITERATIONS),
                    Some(format!("{raw:?} is not a valid count ({error})")),
                ),
            },
        }
    }
}

/// Percentile summary of one workload in nanoseconds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Stats {
    name: &'static str,
    iterations: usize,
    min_ns: u128,
    p50_ns: u128,
    p95_ns: u128,
    p99_ns: u128,
    max_ns: u128,
}

fn percentile(sorted: &[u128], percent: usize) -> u128 {
    let index = (sorted.len() * percent / 100).min(sorted.len().saturating_sub(1));
    sorted[index]
}

#[cfg(feature = "heap")]
#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

/// Runs a workload once more and reports what it allocated.
#[cfg(feature = "heap")]
fn report_allocations(name: &str, work: &mut impl FnMut()) {
    let before = dhat::HeapStats::get();
    work();
    let after = dhat::HeapStats::get();
    eprintln!(
        "heap {name} blocks={} bytes={} live_bytes={}",
        after.total_blocks - before.total_blocks,
        after.total_bytes - before.total_bytes,
        after.curr_bytes
    );
}

pub(crate) fn measure(name: &'static str, iterations: Iterations, mut work: impl FnMut()) -> Stats {
    let mut samples = Vec::with_capacity(iterations.0);
    for _ in 0..iterations.0 {
        let start = Instant::now();
        work();
        samples.push(start.elapsed().as_nanos());
    }
    #[cfg(feature = "heap")]
    report_allocations(name, &mut work);
    samples.sort_unstable();
    Stats {
        name,
        iterations: iterations.0,
        min_ns: samples.first().copied().unwrap_or(0),
        p50_ns: percentile(&samples, 50),
        p95_ns: percentile(&samples, 95),
        p99_ns: percentile(&samples, 99),
        max_ns: samples.last().copied().unwrap_or(0),
    }
}

/// Deterministic work counts for the streamed-mutation workload.
///
/// These accompany the timing so a single token/tool update can be proven not
/// to perform accidental quadratic work, independent of the machine.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct WorkCounts {
    /// Messages `Projection::refresh` projected again (should be one).
    projected_messages_recomputed: usize,
    /// Inserted/updated/removed canonical items reported by the projection.
    projected_changes: usize,
    /// Canonical items (and children) the presentation pass walked.
    canonical_items_traversed: usize,
    /// Presentation rows rebuilt by the shared grouping pass.
    presentation_rows_rebuilt: usize,
    /// Rows the semantic reconciliation asked the renderer to refresh.
    changed_rows_returned: usize,
}

impl WorkCounts {
    fn to_json(self) -> Value {
        serde_json::json!({
            "projected_messages_recomputed": self.projected_messages_recomputed,
            "projected_changes": self.projected_changes,
            "canonical_items_traversed": self.canonical_items_traversed,
            "presentation_rows_rebuilt": self.presentation_rows_rebuilt,
            "changed_rows_returned": self.changed_rows_returned,
        })
    }
}

fn active_conversation(projection: &projection::Projection) -> ActiveConversation {
    let key = session();
    ActiveConversation {
        target: OperationTarget::new(
            key.clone(),
            BindingRevision::INITIAL,
            ConnectionEpoch::INITIAL,
        ),
        key,
        items: projection::TranscriptRows::from_items(projection.items()),
        older_available: false,
        usage: Default::default(),
        responses: std::sync::Arc::default(),
        requires_reconciliation: false,
    }
}

fn canonical_item_count(active: &ActiveConversation) -> usize {
    active
        .items
        .iter()
        .map(|item| 1 + item.children.len())
        .sum()
}

fn plan_changed_rows(plan: &ListPlan) -> usize {
    match plan {
        ListPlan::None => 0,
        ListPlan::Reset { len, .. } => *len,
        ListPlan::Append { count } | ListPlan::Prepend { count } => *count,
        ListPlan::Refresh { rows } => rows.len(),
        ListPlan::Splice {
            prepend,
            append,
            refresh,
        } => prepend + append + refresh.len(),
        ListPlan::Replace {
            inserted, refresh, ..
        } => inserted + refresh.len(),
    }
}

fn session() -> SessionKey {
    let server = "22222222-2222-4222-8222-222222222222"
        .parse::<ServerId>()
        .expect("constant UUID");
    let id = SessionId::try_new("ses_bench").expect("constant session id");
    SessionKey::new(server, id)
}

/// Fixtures stay in the server's wire shape so the measured entries are the
/// ones the adapter really produces.
fn decode(rows: Vec<Value>) -> Vec<ConversationEntry> {
    let session = session();
    rows.into_iter()
        .map(|row| backend_opencode::decode_history_entry(&session, &row))
        .collect::<Result<harness_api::DecodedHistory, _>>()
        .expect("generated messages decode")
        .entries
}

/// One streamed answer delta for the newest seeded assistant message.
fn text_delta(event: String, delta: String) -> ConversationEvent {
    let item = ItemId::try_new(session(), None, "msg_9999").expect("constant item id");
    let message = harness_api::MessageId::try_new(session(), "msg_9999").expect("constant id");
    ConversationEvent::new(
        Some(NativeEventId::try_new(session(), event).expect("generated event id")),
        ConversationChange::TextDelta {
            target: PartTarget::new(
                item,
                Some(message),
                harness_api::PartId::try_new("msg_9999/text/0").expect("constant part id"),
                0,
            )
            .expect("same session"),
            kind: TextKind::Answer,
            delta,
        },
    )
    .expect("same session")
}

fn messages(count: usize) -> Vec<ConversationEntry> {
    let mut items = Vec::with_capacity(count);
    for index in 0..count {
        items.push(serde_json::json!({
            "id": format!("msg_{index}"),
            "type": "user",
            "time": {"created": index as f64},
            "text": format!("Benchmark row {index} with deterministic text for wrapping.")
        }));
    }
    decode(items)
}

/// Deterministic consumer-coding transcript: user prompts, assistant prose,
/// reasoning, more than 100 tool calls at the medium scale, edits and failures.
fn coding_messages(count: usize) -> Vec<ConversationEntry> {
    let mut items = Vec::with_capacity(count);
    for index in 0..count {
        if index % 2 == 0 {
            let mut user = serde_json::json!({
                "id": format!("msg_{index}"),
                "type": "user",
                "time": {"created": index as f64},
                "text": format!("Please continue task {index}. Keep the transcript anchor stable."),
            });
            if index % 10 == 0 {
                user["files"] = serde_json::json!([{
                    "uri": "data:text/plain;base64,aGVsbG8=",
                    "name": format!("note-{index}.txt"),
                    "source": {"type": "inline"}
                }]);
            }
            items.push(user);
        } else {
            let mut content = vec![
                serde_json::json!({
                    "type": "text",
                    "text": format!("Working on step {index}. This is deterministic prose with enough \
                                     width to wrap across a normal desktop transcript viewport.")
                }),
                serde_json::json!({
                    "type": "reasoning",
                    "text": "Compare the requested anchor with the measured row heights."
                }),
            ];
            for tool in 0..3 {
                let name = if tool == 1 && index % 6 == 1 {
                    "edit"
                } else if tool == 2 && index % 20 == 1 {
                    "bash"
                } else {
                    "read"
                };
                let state = if name == "bash" {
                    serde_json::json!({
                        "status": "error",
                        "input": {"command": "false"},
                        "error": {"type": "exit", "message": "command failed deterministically"},
                        "content": [{"type": "text", "text": "failed as scripted"}]
                    })
                } else if name == "edit" {
                    serde_json::json!({
                        "status": "completed",
                        "input": {"filePath": format!("src/file_{index}.rs")},
                        "content": [{"type": "text", "text": "edit applied"}],
                        "metadata": {"diff": "@@ -1 +1 @@\n-old\n+new"}
                    })
                } else {
                    serde_json::json!({
                        "status": "completed",
                        "input": {"filePath": format!("src/file_{tool}_{index}.rs")},
                        "content": [{"type": "text", "text": "read result"}]
                    })
                };
                content.push(serde_json::json!({
                    "type": "tool",
                    "id": format!("call_{index}_{tool}"),
                    "name": name,
                    "executed": true,
                    "state": state,
                    "time": {"created": index as f64, "ran": index as f64 + 0.1}
                }));
            }
            items.push(serde_json::json!({
                "id": format!("msg_{index}"),
                "type": "assistant",
                "time": {"created": index as f64},
                "agent": "build",
                "model": {"id": "model", "providerID": "provider"},
                "content": content
            }));
        }
    }
    decode(items)
}

/// One thousand consecutive single-tool assistant messages that all merge.
fn tool_only_messages(count: usize) -> Vec<ConversationEntry> {
    let mut items = Vec::with_capacity(count);
    for index in 0..count {
        items.push(serde_json::json!({
            "id": format!("msg_tool_{index}"),
            "type": "assistant",
            "time": {"created": index as f64},
            "agent": "build",
            "content": [{
                "type": "tool",
                "id": format!("call_tool_{index}"),
                "name": "read",
                "executed": true,
                "state": {
                    "status": "completed",
                    "input": {"filePath": format!("src/file_{index}.rs")},
                    "content": [{"type": "text", "text": "read result"}]
                },
                "time": {"created": index as f64, "ran": index as f64 + 0.1}
            }]
        }));
    }
    decode(items)
}

fn conversation(count: usize) -> ConversationStore {
    let mut store = ConversationStore::new(session());
    let ticket = store.snapshot_ticket();
    store
        .apply_snapshot(ticket, messages(count))
        .expect("same session");
    store
}

/// A synthetic session family: one root and `count - 1` direct children.
fn session_summaries(count: usize) -> Vec<runtime::SessionSummary> {
    let server = session().server();
    let project = ProjectId::try_new("prj_bench").expect("constant project id");
    let root_id = SessionId::try_new("ses_bench").expect("constant session id");
    let mut items = Vec::with_capacity(count);
    for index in 0..count {
        let id = if index == 0 {
            root_id.clone()
        } else {
            SessionId::try_new(format!("ses_child_{index}")).expect("generated session id")
        };
        items.push(runtime::SessionSummary {
            permission_policy: None,
            permission_mode: None,
            revert: None,
            key: SessionKey::new(server, id),
            title: format!("Session {index}"),
            project_id: project.clone(),
            location: "/srv/repo".into(),
            parent: (index != 0).then(|| root_id.clone()),
            updated_ms: index as i64,
            agent: None,
            model: None,
            pending_agent: None,
            pending_model: None,
            cost: None,
            tokens: harness_api::Usage::default(),
            outcome: None,
            viewed: false,
            idle_ms: None,
            busy_ms: None,
            busy: false,
            activity: runtime::SessionActivity::Idle,
            last_execution: None,
            status_observed_ms: 0,
            archived: false,
            binding: identity::BindingRevision::INITIAL,
        });
    }
    items
}

/// One published snapshot whose active session is the synthetic family root.
fn family_snapshot(sessions: Vec<runtime::SessionSummary>) -> runtime::ServerSnapshot {
    let key = session();
    let active = runtime::ActiveConversation {
        target: OperationTarget::new(
            key.clone(),
            BindingRevision::INITIAL,
            ConnectionEpoch::INITIAL,
        ),
        key,
        items: projection::TranscriptRows::new(),
        older_available: false,
        usage: Default::default(),
        responses: std::sync::Arc::default(),
        requires_reconciliation: false,
    };
    runtime::ServerSnapshot {
        compaction: None,
        goal: Default::default(),
        revert_phase: None,
        jobs: Default::default(),
        server: session().server(),
        epoch: ConnectionEpoch::INITIAL,
        status: runtime::ConnectionStatus::Ready,
        version: None,
        server_now_ms: 0,
        sessions: Arc::from(sessions),
        resources: Arc::from(Vec::new()),
        models: Arc::from(Vec::new()),
        agents: Arc::from(Vec::new()),
        commands: Arc::from(Vec::new()),
        mcp_servers: Arc::from(Vec::new()),
        location_catalogs: std::sync::Arc::from(Vec::new()),
        capabilities: runtime::Capabilities::default(),
        prompt_policy: harness_api::PromptPolicy::default(),
        inbox: Arc::from(Vec::new()),
        queue: None,
        turn_work: None,
        live: None,
        live_revision: 0,
        active: Some(Arc::new(active)),
        permissions: Arc::from(Vec::new()),
        forms: Arc::from(Vec::new()),
        location_forms: Arc::from(Vec::new()),
        shell_outputs: Arc::from(Vec::new()),
        last_error: None,
        diagnostics: Arc::from(Vec::new()),
        child_activity: std::collections::BTreeMap::new(),
        transcript_revision: 1,
        sessions_revision: 1,
        resources_revision: 1,
        interactions_revision: 0,
        inbox_revision: 0,
        catalog_revision: 0,
        shell_output_revision: 0,
        connection_revision: 0,
        publication_revision: 1,
    }
}

fn row_metrics(count: usize) -> Vec<RowMetric> {
    (0..count)
        .map(|index| RowMetric {
            id: TranscriptItemId::from_encoded(format!("bench/row/{index}")),
            height: 24.0,
        })
        .collect()
}

fn redaction_document(count: usize) -> Value {
    let mut entries = Vec::with_capacity(count);
    for index in 0..count {
        entries.push(serde_json::json!({
            "name": format!("entry-{index}"),
            "endpoint": "https://user:sk-12345678901234567890@example.test:4096",
            "password": "should-be-dropped",
            "body": "x".repeat(64)
        }));
    }
    Value::Array(entries)
}

/// Builds a fresh projection and refreshes it once, so every call pays the
/// cold projection cost. Reusing one projection across iterations would let
/// revision-matched rows hit the cache and measure only the warm walk.
fn cold_projection_refresh(store: &ConversationStore) -> projection::Projection {
    let mut projection = projection::Projection::new(session());
    drop(projection.refresh(store));
    projection
}

/// Runs every benchmark and returns the measured stats.
fn run(iterations: Iterations) -> (Vec<Stats>, WorkCounts) {
    let mut results = Vec::new();

    results.push(crate::supervisor_bench::measure_burst(iterations));
    // The payload matches the text delta exercised by the adapter's event tests.
    let envelope = serde_json::from_value(serde_json::json!({
        "id": "evt_bench",
        "type": "session.text.delta",
        "data": {
            "sessionID": "ses_test",
            "assistantMessageID": "msg_1",
            "ordinal": 1,
            "delta": " token"
        }
    }))
    .expect("valid OpenCode event fixture");
    let server = ServerId::new();
    results.push(measure("opencode_sse_text_delta_100", iterations, || {
        for _ in 0..100 {
            let mut translated = backend_opencode::server_event(server, &envelope);
            assert_eq!(translated.len(), 1, "text delta translates to one event");
            let translated = translated.pop().expect("one text delta event");
            let content = translated.content.expect("text delta has content");
            assert!(content.streamed);
            let event = content.event.expect("text delta translates");
            assert!(event.is_some());
            std::hint::black_box(event);
        }
    }));

    let history: Vec<Value> = serde_json::from_str(include_str!(
        "../../../fixtures/opencode-v2/history-parity.json"
    ))
    .expect("valid OpenCode history fixture");
    let history_session = session();
    results.push(measure("opencode_history_page", iterations, || {
        let decoded = backend_opencode::decode_history(&history_session, &history)
            .expect("history fixture translates");
        assert_eq!(
            decoded.entries.len() + decoded.diagnostics.len(),
            history.len()
        );
        assert!(!decoded.entries.is_empty());
        std::hint::black_box(decoded);
    }));

    let store = conversation(10_000);
    results.push(measure("projection_refresh_10k", iterations, || {
        std::hint::black_box(cold_projection_refresh(&store).items().len());
    }));

    for (scale, name) in [
        (100_usize, "coding_refresh_100"),
        (1_000_usize, "coding_refresh_1k"),
        (10_000_usize, "coding_refresh_10k"),
    ] {
        let mut store = ConversationStore::new(session());
        let ticket = store.snapshot_ticket();
        store
            .apply_snapshot(ticket, coding_messages(scale))
            .expect("same session");
        results.push(measure(name, iterations, || {
            std::hint::black_box(cold_projection_refresh(&store).items().len());
        }));
    }

    // The sidebar/subagent paths rebuild this index on every snapshot. Measure
    // one-pass construction and constant-time child lookup at each scale.
    for (scale, name) in [
        (100_usize, "session_index_100"),
        (1_000_usize, "session_index_1k"),
        (10_000_usize, "session_index_10k"),
    ] {
        let summaries = session_summaries(scale);
        let root = session();
        results.push(measure(name, iterations, || {
            let index = client_core::SessionIndex::build(&summaries, std::iter::empty());
            let _ = index.child_count(&root);
        }));
    }

    // The cached path a transcript-only publication takes: compare the source
    // revision and return the already-derived family.
    for (scale, name) in [
        (100_usize, "family_cache_hit_100"),
        (1_000_usize, "family_cache_hit_1k"),
        (10_000_usize, "family_cache_hit_10k"),
    ] {
        let snapshot = family_snapshot(session_summaries(scale));
        let mut cache = client_core::FamilyCache::new();
        assert!(cache.update(Some(&snapshot)), "the warm-up builds once");
        let rebuilds = cache.rebuilds();
        results.push(measure(name, iterations, || {
            let _ = cache.update(Some(&snapshot));
        }));
        assert_eq!(cache.rebuilds(), rebuilds, "a cache hit never rebuilds");
    }

    let faulted_messages = fixture_messages().expect("fixture decodes");
    let faults = [
        projection::PlaybackFault::Duplicate { index: 2, times: 3 },
        projection::PlaybackFault::Reorder { from: 3, to: 0 },
    ];
    results.push(measure(
        "conformance_replay_with_faults",
        iterations,
        || {
            drop(replay(faulted_messages.clone(), &faults));
        },
    ));

    let initial = row_metrics(10_000);
    let mut changed = vec![RowMetric {
        id: TranscriptItemId::from_encoded("bench/prepended"),
        height: 24.0,
    }];
    changed.extend(row_metrics(10_000));
    results.push(measure("viewport_anchor_10k", iterations, || {
        let mut viewport = Viewport::new(
            session(),
            ViewportConfig {
                viewport_height: 600.0,
                overscan: 200.0,
                bottom_tolerance: 24.0,
            },
        );
        viewport.set_rows(initial.iter().cloned());
        viewport.scroll_to(120_000.0);
        viewport.set_rows(changed.iter().cloned());
        let _ = viewport.virtual_rows();
    }));

    let document = redaction_document(1_000);
    results.push(measure("redact_settings_1k", iterations, || {
        drop(redact_json(&document));
    }));

    // The workload the existing suite missed: a long session that keeps
    // streaming one message. Each iteration mutates one active message and runs
    // the full conversation -> projection -> presentation path, instead of
    // repeatedly refreshing an unchanged store.
    let mut store = ConversationStore::new(session());
    let ticket = store.snapshot_ticket();
    store
        .apply_snapshot(ticket, coding_messages(10_000))
        .expect("same session");
    let mut streamed_projection = projection::Projection::new(session());
    drop(streamed_projection.refresh(&store));
    let mut transcript = TranscriptState::new();
    let primed = active_conversation(&streamed_projection);
    drop(transcript.apply(Some(&primed), presentation::CallDetail::Grouped, &[]));

    let mut work = WorkCounts::default();
    let mut stream_index = 0_u64;
    results.push(measure("streamed_delta_10k", iterations, || {
        stream_index = stream_index.wrapping_add(1);
        let event = text_delta(
            format!("evt_stream_{stream_index}"),
            format!(" token{stream_index}"),
        );
        store
            .apply_event(&event)
            .expect("streamed delta applies to the seeded assistant message");
        let delta_changes = store.drain_changes();
        let changes = streamed_projection.refresh_changes(&store, &delta_changes);
        work.projected_messages_recomputed += streamed_projection.recomputed_last();
        work.projected_changes += changes.inserted.len()
            + changes.updated.len()
            + changes.removed.len()
            + usize::from(changes.reordered);
        let active = active_conversation(&streamed_projection);
        work.canonical_items_traversed += canonical_item_count(&active);
        let plan = transcript.apply(Some(&active), presentation::CallDetail::Grouped, &[]);
        work.presentation_rows_rebuilt += transcript.rows_rebuilt_last();
        work.changed_rows_returned += plan_changed_rows(&plan);
    }));

    // Isolate the pieces of `streamed_delta_10k`. Each workload starts from
    // the same seeded 10k conversation and applies one text delta per
    // iteration; only the measured step differs.
    let mut refresh_store = ConversationStore::new(session());
    let ticket = refresh_store.snapshot_ticket();
    refresh_store
        .apply_snapshot(ticket, coding_messages(10_000))
        .expect("same session");
    let mut refresh_projection = projection::Projection::new(session());
    drop(refresh_projection.refresh(&refresh_store));
    let mut refresh_index = 0_u64;
    results.push(measure("streamed_refresh_only_10k", iterations, || {
        refresh_index = refresh_index.wrapping_add(1);
        let event = text_delta(
            format!("evt_refresh_{refresh_index}"),
            format!(" token{refresh_index}"),
        );
        refresh_store
            .apply_event(&event)
            .expect("streamed delta applies to the seeded assistant message");
        let delta_changes = refresh_store.drain_changes();
        drop(refresh_projection.refresh_changes(&refresh_store, &delta_changes));
    }));

    let published = active_conversation(&refresh_projection);
    // One row changes, as for a streamed delta. Everything else must be reused
    // without allocating or copying its chunk.
    let mut changed_rows = published.items.to_vec();
    let changed_index = changed_rows.len() / 2;
    let mut changed_row = (*changed_rows[changed_index]).clone();
    changed_row.body.push_str(" changed");
    changed_row.content_rev = changed_row.content_rev.wrapping_add(1);
    changed_rows[changed_index] = Arc::new(changed_row);
    results.push(measure("streamed_items_reconcile_10k", iterations, || {
        let reconciled = projection::TranscriptRows::reconcile(&published.items, &changed_rows);
        std::hint::black_box(reconciled);
    }));

    let mut burst_index = 0_u64;
    results.push(measure("token_burst_100_10k", iterations, || {
        for _ in 0..100 {
            burst_index = burst_index.wrapping_add(1);
            let event = text_delta(format!("evt_burst_{burst_index}"), " token".to_owned());
            refresh_store
                .apply_event(&event)
                .expect("burst delta applies to the seeded assistant message");
        }
        let delta_changes = refresh_store.drain_changes();
        drop(refresh_projection.refresh_changes(&refresh_store, &delta_changes));
    }));

    let mut merge_store = ConversationStore::new(session());
    let ticket = merge_store.snapshot_ticket();
    merge_store
        .apply_snapshot(ticket, tool_only_messages(1_000))
        .expect("same session");
    let mut merge_projection = projection::Projection::new(session());
    drop(merge_projection.refresh(&merge_store));
    // Projection keeps one item per call; presentation owns the grouping.
    assert_eq!(
        merge_projection.items().len(),
        1_000,
        "projection keeps one item per tool call"
    );
    let mut merge_transcript = TranscriptState::new();
    drop(merge_transcript.apply(
        Some(&active_conversation(&merge_projection)),
        presentation::CallDetail::Grouped,
        &[],
    ));
    assert_eq!(
        merge_transcript.ids().len(),
        1,
        "the fixture must be one merged tool run"
    );
    results.push(measure("merge_tool_run_1k", iterations, || {
        std::hint::black_box(cold_projection_refresh(&merge_store).items().len());
    }));

    (results, work)
}

fn report(results: &[Stats], work: WorkCounts) -> Value {
    let benchmarks: Vec<Value> = results
        .iter()
        .map(|stats| {
            serde_json::json!({
                "name": stats.name,
                "iterations": stats.iterations,
                "min_ns": stats.min_ns,
                "p50_ns": stats.p50_ns,
                "p95_ns": stats.p95_ns,
                "p99_ns": stats.p99_ns,
                "max_ns": stats.max_ns,
            })
        })
        .collect();
    serde_json::json!({
        "schema_version": 1,
        "workload": "headless deterministic core paths; renderer frame timing not measured",
        "rust_version": env!("SANDCAT_BENCH_RUSTC_VERSION"),
        "rust_msrv": env!("CARGO_PKG_RUST_VERSION"),
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "build_profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "benchmarks": benchmarks,
        "streamed_delta_work": work.to_json(),
    })
}

pub(crate) fn main() {
    #[cfg(feature = "heap")]
    let _profiler = {
        let builder = dhat::Profiler::builder();
        match std::env::var_os("SANDCAT_BENCH_HEAP_PROFILE") {
            Some(path) => builder.file_name(path).build(),
            None => builder.testing().build(),
        }
    };
    let iterations = Iterations::from_env();
    let (results, work) = run(iterations);
    let encoded =
        serde_json::to_string_pretty(&report(&results, work)).expect("stats are serializable");
    println!("{encoded}");
}

#[cfg(test)]
mod tests {
    use harness_api::ContentPart;
    use harness_api::EntryContent;
    use harness_api::ItemId;
    use harness_api::ToolState;

    use super::measure;
    use super::run;
    use super::Iterations;

    #[test]
    fn percentiles_are_ordered_and_bounded() {
        let stats = measure("trivial", Iterations(7), || {
            let _ = 1_u64.wrapping_add(2);
        });
        assert_eq!(stats.iterations, 7);
        assert!(stats.min_ns <= stats.p50_ns);
        assert!(stats.p50_ns <= stats.p95_ns);
        assert!(stats.p95_ns <= stats.p99_ns);
        assert!(stats.p99_ns <= stats.max_ns);
    }

    #[test]
    fn invalid_iteration_counts_fall_back_with_a_warning() {
        let (iterations, warning) = Iterations::parse(Some("not-a-number"));
        assert_eq!(iterations, Iterations(64));
        assert!(warning.is_some(), "the fallback must be reported");

        let (iterations, warning) = Iterations::parse(Some("0"));
        assert_eq!(iterations, Iterations(1));
        assert!(warning.is_some(), "the clamp must be reported");

        let (iterations, warning) = Iterations::parse(Some("12"));
        assert_eq!(iterations, Iterations(12));
        assert!(warning.is_none());

        let (iterations, warning) = Iterations::parse(None);
        assert_eq!(iterations, Iterations(64));
        assert!(
            warning.is_none(),
            "an absent value is the default, not a fallback"
        );
    }

    #[test]
    fn cold_projection_refresh_recomputes_every_message_on_every_call() {
        let store = super::conversation(4);
        for _ in 0..2 {
            let projection = super::cold_projection_refresh(&store);
            assert_eq!(
                projection.recomputed_last(),
                4,
                "a reused projection would recompute zero messages on repeats"
            );
            assert_eq!(projection.items().len(), 4);
        }
    }

    #[test]
    fn report_records_the_build_toolchain_not_the_manifest_msrv() {
        let reported = super::report(&[], super::WorkCounts::default());
        let toolchain = reported["rust_version"]
            .as_str()
            .expect("report names the toolchain as a string");
        assert!(
            toolchain.starts_with("rustc "),
            "expected a full rustc version line, got {toolchain:?}"
        );
        assert_eq!(
            reported["rust_msrv"].as_str(),
            Some(env!("CARGO_PKG_RUST_VERSION")),
            "the declared minimum stays available under its own name"
        );
    }

    #[test]
    fn every_benchmark_reports_a_sample() {
        let (results, work) = run(Iterations(2));
        // 1 projection + 3 coding scales + 3 session-index scales + 3 family
        // cache scales + conformance + viewport + redaction + 4 streamed tools + token burst.
        assert_eq!(results.len(), 21);
        assert!(results.iter().all(|stats| stats.iterations == 2));
        assert!(results.iter().all(|stats| stats.max_ns > 0));
        assert!(
            work.changed_rows_returned <= work.presentation_rows_rebuilt,
            "every changed row must have been rebuilt, and no more"
        );
    }

    #[test]
    fn the_coding_fixture_contains_more_than_a_hundred_tools_and_edits() {
        let messages = super::coding_messages(100);
        let mut tools = 0;
        let mut edits = 0;
        let mut failures = 0;
        for message in &messages {
            if let EntryContent::Assistant(assistant) = &message.content {
                for part in &assistant.parts {
                    if let ContentPart::Tool(tool) = part {
                        tools += 1;
                        if tool.name == "edit" {
                            edits += 1;
                        }
                        if matches!(tool.state, ToolState::Error { .. }) {
                            failures += 1;
                        }
                    }
                }
            }
        }
        assert!(tools > 100, "tools={tools}");
        assert!(edits > 0, "edits={edits}");
        assert!(failures > 0, "failures={failures}");
    }

    #[test]
    fn a_generated_conversation_has_the_requested_size() {
        let store = super::conversation(32);
        assert_eq!(store.messages().count(), 32);
        assert!(store
            .message(&ItemId::try_new(super::session(), None, "msg_31").expect("id"))
            .is_some());
    }
}
