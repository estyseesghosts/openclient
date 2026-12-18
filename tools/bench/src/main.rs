//! Deterministic headless benchmark harness.
//!
//! Every workload uses fixed fixtures and an explicit iteration count, so the
//! report can be reproduced with one command. The harness does not measure a
//! renderer: frame p95/p99 and input latency require device instrumentation and
//! are reported as unmeasured in `docs/performance-baseline.md`.

mod run;
mod supervisor_bench;

use run::main;
pub(crate) use run::{measure, Iterations, Stats};
