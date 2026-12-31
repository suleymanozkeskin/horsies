//! Live PostgreSQL test of a wake-up claim pass that meets a run whose lock
//! another session holds.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{run_wake_up_claim_and_begin_pass, RegisteredWorkflowVersions, WakeUpClaimPassOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_store::broker::claims::ClaimWakeUpsRequest;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    give_back_unbegun_wake_up, WakeUpReleaseOutcome,
};

const WORKFLOW: &str = "dur.locked";

/// More than the lock wait of one begin, and far below the time that a
/// statement of the pool has.
const PASS_BOUND: Duration = Duration::from_secs(10);

const GIVEN_BACK_FOR: Duration = Duration::from_secs(3_600);

async fn wake_up_pass(h: &GraphTestHarness) -> WakeUpClaimPassOutcome {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    run_wake_up_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
    )
    .await
    .expect("the wake-up claim pass")
}

/// Another session holds the first of two runs. The pass begins the other one, and
/// gives the claim of the first back: its entry waits, due after the delay.
#[tokio::test]
async fn a_locked_run_does_not_hold_back_the_other_wake_ups_of_a_claim() {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let locked = h.start_graph(WORKFLOW, 1, b"{}").await;
    let free = h.start_graph(WORKFLOW, 1, b"{}").await;
    let holder = h.db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &locked],
        )
        .await
        .expect("hold the first run");

    let started = Instant::now();
    let pass = wake_up_pass(&h).await;

    assert!(started.elapsed() < PASS_BOUND, "{:?}", started.elapsed());
    let begun: Vec<Uuid> = pass
        .ready_to_dispatch
        .iter()
        .map(|wake_up| wake_up.workflow_run_id)
        .collect();
    assert_eq!(begun, vec![free]);
    let [claimed] = pass.behind_a_lock.as_slice() else {
        panic!("one run is locked: {:?}", pass.behind_a_lock);
    };
    assert_eq!(claimed.workflow_run_id, locked);

    let given_back = give_back_unbegun_wake_up(
        &h.pool,
        StatementLog::Off,
        locked,
        h.ids.worker_id,
        claimed.claim_generation,
        GIVEN_BACK_FOR,
    )
    .await
    .expect("the claim goes back while the run is locked");
    assert_eq!(given_back, WakeUpReleaseOutcome::Released);
    let row = holder
        .query_one(
            "SELECT state, worker_id, due_at > perennial.perennial_now() + interval '30 minutes' \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&locked],
        )
        .await
        .expect("the entry of the locked run");
    let entry: (i16, Option<i32>, bool) = (row.get(0), row.get(1), row.get(2));
    assert_eq!(entry, (1, None, true));
    holder.batch_execute("ROLLBACK").await.expect("roll back");
    h.teardown().await;
}
