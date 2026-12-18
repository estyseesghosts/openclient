//! Persisted server profiles resolved into connection configurations.
//!
//! This crate is the boundary between platform discovery, local storage and
//! the transport. It has no rendering dependencies: the desktop shell asks for
//! a [`ResolvedServer`] and uses it to start a supervisor.

mod amaretto;
mod attach;
mod codex;
mod connector;
mod local;
mod manual;
mod pairing;
mod probe;
mod registry;

pub use amaretto::{
    add_amaretto_profile, add_amaretto_request, amaretto_autoconnect, amaretto_connector,
    amaretto_default_socket, amaretto_profiles, amaretto_socket_connector,
    set_amaretto_autoconnect, update_amaretto_request, AmarettoProfileError, AmarettoRequest,
};
pub use attach::{
    after_probe, local_state, plan_attach, probe_reason, AttachRefusal, AttachRequest, AttachStep,
    LocalState, PriorStart, StartPermission,
};
pub use backend_amaretto::probe_daemon as amaretto_probe_daemon;
pub use backend_amaretto::DaemonProbe as AmarettoDaemonProbe;
pub use backend_amaretto::SocketPathError as AmarettoSocketPathError;
pub use codex::add_codex_profile;
pub use codex::codex_autoconnect;
pub use codex::codex_connector;
pub use codex::codex_daemon_running;
pub use codex::codex_profiles;
pub use codex::set_codex_autoconnect;
pub use codex::CodexProfileError;
pub use codex::CodexRequest;
pub use connector::{opencode_connector, registered_connector, ProfileConnector};
pub use local::{
    adopt_local_source, discover_all_local_candidates, discover_all_local_candidates_at,
    discover_local_candidate, discover_local_candidate_for_generation,
    discover_local_candidate_for_generation_at, discover_local_candidate_for_source,
    ensure_local_server_id, rebind_local_source, repair_local, resolve_local, resolve_stored_local,
    resolve_stored_local_at, source_from_record, BindingPolicy, LocalCandidate, LocalSourceOption,
    ProfileError, ResolvedServer, LOCAL_SERVER_PREFERENCE,
};
pub use manual::{
    ensure_manual_server_id, manual_server_id, pair_manual, pair_manual_at,
    reset_manual_server_identity, resolve_manual, MANUAL_SERVER_PREFERENCE,
};
pub use pairing::{pair, PairError, PairOptions, PairOutcome, PairRequest};
pub use probe::{probe, CredentialPolicy, LocalProbe};
pub use registry::{
    recover_unpairs, registered_profiles, rename_server, resolve_stored, select_server,
    selected_server, stored_servers, unpair_server, StoredServer, SELECTED_SERVER_PREFERENCE,
};
/// Connection setup types, re-exported so frontends assemble a profile
/// without depending on the transport.
pub use transport::ClientLimits;
pub use transport::Credential;
pub use transport::SecretString;
pub use transport::ServerEndpoint;
pub use transport::TransportSecurity;

mod alias;
mod committed_successor;
mod credentials;
mod require_opencode;
mod secret_name;

pub(crate) use alias::validated_alias;
pub(crate) use committed_successor::is_committed_successor;
pub(crate) use credentials::{delete_displaced_secret, journal_credentials};
pub(crate) use require_opencode::require_opencode;
pub(crate) use secret_name::is_secret_variable_name;
