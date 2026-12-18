//! The `run` entry point for the conformance suite.

use crate::scenarios;

/// Runs the complete conformance suite in a stable order.
///
/// Panicking is intentional: the binary is a proof, so a silent skip would let a
/// regression pass unnoticed.
pub async fn run() {
    scenarios::run().await;
}
