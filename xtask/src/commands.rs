//! The gates `cargo xtask` can run.

mod cargo_gates;
mod manifest_policy;
mod style_gate;

pub(crate) use cargo_gates::clippy;
pub(crate) use cargo_gates::doc;
pub(crate) use cargo_gates::fmt;
pub(crate) use cargo_gates::test;
pub(crate) use manifest_policy::deps;
pub(crate) use style_gate::style;
