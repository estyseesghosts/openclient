# Service reload and restart

Reload and restart act on the backend service, not on the connection.
Reconnecting redials whatever is already running. A reload asks the running
service to re-read its configuration, and a restart replaces an owned process.
The three stay separate operations, and neither service operation is
implemented as a reconnect.

`ServerHandle::reload_service` and `ServerHandle::restart_service` send the
neutral `ServerCommand::ReloadService` and `ServerCommand::RestartService`
and settle one `CommandOutcome`. The adapter answers through
`harness_api::ServiceBackend`. `ServiceOperation` maps each command to its
`Feature`, and the runtime never invents success: an unreachable route is
`Rejected` with its reason, and a lost acknowledgement is `Unknown`.

## Who owns the process

The supervisor owns no backend process. Ownership, when it exists at all,
belongs to the adapter, and `ServiceBackend::owns_service` reports it. A
restart is only dispatched for a service the client owns. An attached daemon
or HTTP server is somebody else's process, even when its socket is on the same
machine, so the runtime refuses its restart with the owner-naming reason
instead of reconnecting under another name. A reload may still be offered for
an attached server when the harness documents a route that rebuilds its
configuration in place.

## Per-backend support

| Backend | Reload | Restart | Why |
| --- | --- | --- | --- |
| OpenCode | Yes | No | `POST /api/location/reload` shuts down and rebuilds every loaded location. The server is external, and the pin documents no restart route. |
| Codex | No | No | The app-server protocol documents no reload or restart. A daemon is attached; a private stdio app-server is a child closed with its connection. |
| Amaretto | No | No | The daemon protocol documents no reload or restart route, and the daemon runs outside this client. |

## What a reload does

OpenCode's route rebuilds every loaded location and answers once the
replacements settle. Pending permissions and forms are cancelled, and running
sessions continue at their next step boundary. The runtime treats a successful
reload as a reason to reconcile: it re-lists sessions, reloads the active
conversation, and re-reads pending interactions and catalogs from the server.
Cached state is never presented as if the reload had confirmed it.

A restart is entirely the adapter's. When it succeeds, the adapter has replaced
the process with the same configuration, and the runtime reports exactly that.
It does not redial, because reconnecting is a separate operation with its own
command.

## Settlement

The caller sees one of these:

- `NotAdmitted` when the supervisor is offline or the operation was cancelled
  before dispatch.
- `Rejected` when the adapter does not publish the feature, when a restart
  targets a service the client does not own, or when the adapter refused.
- `LocalOverload` when the local control queue is full and nothing was sent.
- `Unknown` when the request may have reached the service but its reply was
  lost.
- `Succeeded` only when the service acknowledged the operation.

## Tests

`crates/runtime/tests/service_lifecycle.rs` covers an owned restart that
respawns with the same configuration, an external reload that refuses with its
reason, a supported reload that re-reads configuration and reconciles, an
unowned restart that is refused, and a reconnect after a dropped stream that
performs neither service operation. `crates/backend-opencode/tests/service_lifecycle.rs`
covers the documented OpenCode reload route and its restart refusal.
