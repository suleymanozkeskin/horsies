//! Helpers of the tests of `workflow_engine::hooks::host_input_tests`.

use crate::worker::claim_pass::{
    run_claim_and_begin_pass, BeginRoom, BegunForChild, ClaimPassScope, RegisteredTaskBodies,
};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::claims::{ClaimAttemptsRequest, SkippedTaskNameIds};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::registries::registration_of;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Claims and begins the due attempts of `t.hook` through the worker's claim
/// pass, which builds each attempt's input with `codec`.
pub(crate) async fn begin_hook_attempts(
    h: &GraphTestHarness,
    codec: Option<&dyn ValueCodec>,
) -> Vec<BegunForChild> {
    let request = ClaimAttemptsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_attempt_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(16),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let bodies =
        RegisteredTaskBodies::from_ids([(h.ids.task_names["t.hook"], ExecutionMode::SharedAsync)]);
    run_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec,
            begin_room: BeginRoom::unbounded(),
            held_claims: &crate::worker::held_claims::HeldClaims::default(),
        },
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("claim pass")
    .ready_to_dispatch
}
