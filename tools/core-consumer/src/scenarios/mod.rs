//! Named, independently runnable conformance scenarios.
//!
//! Each function constructs its own harness, exercises one realistic failure
//! class through the shared coordinator and panics on the first broken
//! guarantee. `run()` executes the suite in a stable order for the binary.

mod admission;
mod catalog;
mod isolation;
mod lifecycle;
mod portable;

pub(crate) async fn run() {
    eprintln!("conformance: pair identity and event isolation");
    isolation::pair_identity_and_event_isolation().await;
    eprintln!("conformance: overview freshness for cached hosts");
    isolation::overview_freshness_marks_cached_hosts_stale().await;
    eprintln!("conformance: concurrent sessions on one server");
    isolation::concurrent_sessions_on_one_server().await;
    eprintln!("conformance: independent session readers");
    isolation::independent_session_readers().await;
    eprintln!("conformance: interaction ownership");
    isolation::interaction_ownership().await;
    eprintln!("conformance: prompt admission and out-of-order settlement");
    admission::prompt_admission_and_out_of_order_settlement().await;
    eprintln!("conformance: dropped dispatches are retired");
    admission::dropped_dispatches_are_retired().await;
    eprintln!("conformance: stopped supervisor preserves other submissions");
    admission::stopped_supervisor_preserves_other_submissions().await;
    eprintln!("conformance: composer commands classify without a renderer");
    admission::composer_commands_classify().await;
    eprintln!("conformance: a side question stays local");
    portable::a_btw_question_stays_local();
    eprintln!("conformance: a history boundary is exact");
    portable::a_history_boundary_is_exact();
    admission::compaction_follows_the_server().await;
    admission::location_forms_follow_their_directory().await;
    admission::usage_reads_the_open_session().await;
    admission::native_goal_is_only_read().await;
    admission::a_shell_command_is_sent_once().await;
    admission::file_search_asks_the_server().await;
    portable::a_plan_persists_and_conflicts_are_reported();
    portable::prompt_history_never_crosses_hosts();
    portable::a_default_never_changes_effort_silently();
    portable::an_idle_session_does_not_finish_a_queued_prompt();
    portable::references_follow_the_servers_paths();
    portable::a_headless_reader_recovers_drafts_like_the_desktop();
    admission::an_unconfirmed_stage_is_never_resent().await;
    eprintln!("conformance: lost command acknowledgement");
    admission::lost_command_acknowledgement().await;
    eprintln!("conformance: drafts follow sessions");
    admission::drafts_follow_sessions().await;
    eprintln!("conformance: reconnect during creation");
    catalog::reconnect_during_creation().await;
    eprintln!("conformance: session move during list refresh");
    catalog::session_move_during_list_refresh().await;
    eprintln!("conformance: transcript reorder");
    catalog::transcript_reorder().await;
    eprintln!("conformance: navigation route generation");
    catalog::navigation_intent_requires_the_same_route_generation().await;
    eprintln!("conformance: unloaded inbox is unknown");
    lifecycle::unloaded_inbox_is_unknown().await;
    eprintln!("conformance: one server disconnects");
    lifecycle::one_server_disconnect_leaves_the_other_operational().await;
    eprintln!("conformance: shutdown leaves server sessions running");
    lifecycle::shutdown_leaves_server_sessions_running().await;
    eprintln!("conformance: long transcript is on demand");
    lifecycle::long_transcript_is_on_demand().await;
    eprintln!("conformance: deleted session rejects a late result");
    lifecycle::deleted_session_rejects_a_late_result().await;
    eprintln!("conformance: shutdown with outstanding work");
    lifecycle::shutdown_with_outstanding_work().await;
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn location_forms_follow_their_directory() {
        super::admission::location_forms_follow_their_directory().await;
    }

    #[test]
    fn a_plan_persists_and_conflicts_are_reported() {
        super::portable::a_plan_persists_and_conflicts_are_reported();
    }

    #[test]
    fn prompt_history_never_crosses_hosts() {
        super::portable::prompt_history_never_crosses_hosts();
    }

    #[test]
    fn a_default_never_changes_effort_silently() {
        super::portable::a_default_never_changes_effort_silently();
    }

    #[test]
    fn an_idle_session_does_not_finish_a_queued_prompt() {
        super::portable::an_idle_session_does_not_finish_a_queued_prompt();
    }

    #[test]
    fn references_follow_the_servers_paths() {
        super::portable::references_follow_the_servers_paths();
    }

    #[test]
    fn a_btw_question_stays_local() {
        super::portable::a_btw_question_stays_local();
    }

    #[test]
    fn a_history_boundary_is_exact() {
        super::portable::a_history_boundary_is_exact();
    }

    #[test]
    fn a_headless_reader_recovers_drafts_like_the_desktop() {
        super::portable::a_headless_reader_recovers_drafts_like_the_desktop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pair_identity_and_event_isolation() {
        super::isolation::pair_identity_and_event_isolation().await;
    }

    #[tokio::test]
    async fn overview_freshness_marks_cached_hosts_stale() {
        super::isolation::overview_freshness_marks_cached_hosts_stale().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_sessions_on_one_server() {
        super::isolation::concurrent_sessions_on_one_server().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn independent_session_readers() {
        super::isolation::independent_session_readers().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn interaction_ownership() {
        super::isolation::interaction_ownership().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prompt_admission_and_out_of_order_settlement() {
        super::admission::prompt_admission_and_out_of_order_settlement().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_dispatches_are_retired() {
        super::admission::dropped_dispatches_are_retired().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stopped_supervisor_preserves_other_submissions() {
        super::admission::stopped_supervisor_preserves_other_submissions().await;
    }

    #[tokio::test]
    async fn compaction_follows_the_server() {
        super::admission::compaction_follows_the_server().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn usage_reads_the_open_session() {
        super::admission::usage_reads_the_open_session().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn file_search_asks_the_server() {
        super::admission::file_search_asks_the_server().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shell_command_is_sent_once() {
        super::admission::a_shell_command_is_sent_once().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_goal_is_only_read() {
        super::admission::native_goal_is_only_read().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unconfirmed_stage_is_never_resent() {
        super::admission::an_unconfirmed_stage_is_never_resent().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn composer_commands_classify() {
        super::admission::composer_commands_classify().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lost_command_acknowledgement() {
        super::admission::lost_command_acknowledgement().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drafts_follow_sessions() {
        super::admission::drafts_follow_sessions().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconnect_during_creation() {
        super::catalog::reconnect_during_creation().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_move_during_list_refresh() {
        super::catalog::session_move_during_list_refresh().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transcript_reorder() {
        super::catalog::transcript_reorder().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn navigation_route_generation() {
        super::catalog::navigation_intent_requires_the_same_route_generation().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unloaded_inbox_is_unknown() {
        super::lifecycle::unloaded_inbox_is_unknown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn one_server_disconnect_leaves_the_other_operational() {
        super::lifecycle::one_server_disconnect_leaves_the_other_operational().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_leaves_server_sessions_running() {
        super::lifecycle::shutdown_leaves_server_sessions_running().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn long_transcript_is_on_demand() {
        super::lifecycle::long_transcript_is_on_demand().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deleted_session_rejects_a_late_result() {
        super::lifecycle::deleted_session_rejects_a_late_result().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_with_outstanding_work() {
        super::lifecycle::shutdown_with_outstanding_work().await;
    }
}
