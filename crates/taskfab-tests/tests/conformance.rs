//! The `EngineApi` conformance suite through `taskfab-client` and `taskfab-server`, over the
//! in-memory transport: the same results as in process (TRN-023).

mod common;

use taskfab::server::{Role, ServerLimits};

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_passes_the_conformance_suite_through_client_and_server() {
    taskfab_core::testing::conformance::check(|api| async move {
        let stack = common::Stack::start(api, ServerLimits::default()).await;
        stack.client(Role::Admin).api()
    })
    .await;
}
