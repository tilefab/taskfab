//! The `EngineApi` conformance suite, run against the engine in process.

#[tokio::test]
async fn the_engine_passes_the_conformance_suite_in_process() {
    taskfab_core::testing::conformance::check(|api| async move { api }).await;
}
