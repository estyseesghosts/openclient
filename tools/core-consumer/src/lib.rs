//! The independent conformance consumer for Sandcat's shared application core.
//!
//! This tool is not a second application. It is a headless client that uses only
//! the public shared crates:
//!
//! - `runtime` owns supervisors, catalogs, connections and request settlement;
//! - `client-core` owns application decisions, drafts, navigation and overview;
//! - `presentation` owns renderer-free transcript rows;
//! - `identity`, `protocol-v2`, `transport` and `interactions` own shared types.
//!
//! It deliberately does not link GPUI, Silvestris, Makepad or Ratatui. Every
//! scenario constructs servers, injects deterministic failures, performs the
//! application workflow through `client_core::ClientCoordinator`, and inspects
//! the authoritative snapshots that the runtime publishes.

#![deny(clippy::all)]

mod fixtures;
mod harness;
mod run;
mod scenarios;

pub use run::run;
