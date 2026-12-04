//! Runs the headless shared-core conformance suite.

#[tokio::main]
async fn main() {
    core_consumer::run().await;
    println!("core-consumer: conformance suite completed");
}
