//! Command-line client over the shared Sandcat core.
//!
//! It never stops the OpenCode service, and starts one only under
//! `--start-server`. Leaving early leaves the session running on the server.

mod args;
mod connect;
mod run;

use run::main;
