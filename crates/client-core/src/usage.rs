//! The one usage selector every client display reads.

use projection::responses::HistoryWindow;
use projection::usage::Staleness;
use projection::usage::UsageSnapshot;
use projection::ModelContextLimit;
use runtime::ConnectionStatus;
use runtime::ServerSnapshot;
use runtime::SessionViewSnapshot;

/// Usage for one resident session. The detailed view supplies canonical
/// message usage and history state; the overview supplies session lifetime
/// totals and the current model catalog.
#[must_use]
pub fn usage_snapshot(
    snapshot: &ServerSnapshot,
    detail: &SessionViewSnapshot,
) -> Option<UsageSnapshot> {
    if !detail.history_loaded || detail.resource.is_none() {
        return None;
    }
    let summary = snapshot
        .sessions
        .iter()
        .find(|summary| summary.key == detail.key)?;
    let limits: Vec<ModelContextLimit> = snapshot
        .models
        .iter()
        .map(|model| ModelContextLimit {
            provider: model.provider_id.clone(),
            model: model.model_id().to_owned(),
            context: model.limit.and_then(|limit| limit.context),
        })
        .collect();
    Some(projection::usage::usage_snapshot(
        &detail.usage,
        &summary.tokens,
        summary.cost,
        &limits,
        if detail.older_available {
            HistoryWindow::Partial
        } else {
            HistoryWindow::Complete
        },
        if snapshot.status != ConnectionStatus::Ready || detail.requires_reconciliation {
            Staleness::Stale
        } else {
            Staleness::Fresh
        },
    ))
}
