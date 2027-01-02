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

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    run_wake_up_claim_and_begin_pass, PreparedBegunWakeUp, RegisteredWorkflowVersions,
    WakeUpClaimPassOutcome,
};
use perennial_core_db::db::{CheckoutClass, CorePool};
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

/// Bound for observing the free wake-up arrive while the locked begin waits
/// inside its 1 s lock wait.
const HAND_OVER_BOUND: Duration = Duration::from_secs(5);

/// Bound for observing the open locked begin in `pg_stat_activity` after the
/// free wake-up has already been handed over.
const OPEN_BEGIN_OBSERVE_BOUND: Duration = Duration::from_millis(800);

const POLL_INTERVAL: Duration = Duration::from_millis(5);

async fn wake_up_pass(h: &GraphTestHarness) -> (WakeUpClaimPassOutcome, Vec<PreparedBegunWakeUp>) {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    let mut begun = Vec::new();
    let pass = run_wake_up_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
        |wake_up| begun.push(wake_up),
    )
    .await
    .expect("the wake-up claim pass");
    (pass, begun)
}

async fn hold_run_lock(holder: &Client, run: Uuid) {
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("hold the run lock");
}

async fn warm_batch_connections(pool: &CorePool, count: usize) {
    let deadline = pool.worker_parent_work_deadline();
    let mut held = Vec::with_capacity(count);
    for _ in 0..count {
        held.push(
            pool.checkout_before(CheckoutClass::Batch, deadline)
                .await
                .expect("warm batch connection"),
        );
    }
    drop(held);
}

async fn make_due_earlier(client: &Client, run: Uuid) {
    let updated = client
        .execute(
            "UPDATE perennial.perennial_wake_up_queue \
             SET due_at = perennial.perennial_now() - interval '1 minute' \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("order the locked run first");
    assert_eq!(updated, 1);
}

async fn assert_open_begin_is_waiting(
    observer: &Client,
    pass_task: &tokio::task::JoinHandle<
        Result<WakeUpClaimPassOutcome, perennial_core_store::broker::error::BrokerError>,
    >,
) {
    let deadline = Instant::now() + OPEN_BEGIN_OBSERVE_BOUND;
    while Instant::now() < deadline {
        let waiting: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND pid <> pg_backend_pid() \
                   AND wait_event_type = 'Lock' \
                   AND position('perennial_begin_wake_up' IN query) > 0",
                &[],
            )
            .await
            .expect("read pg_stat_activity")
            .get(0);
        if waiting >= 1 {
            assert!(
                !pass_task.is_finished(),
                "the pass still runs while the locked begin is visible in pg_stat_activity"
            );
            return;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    panic!("expected the locked begin to wait in pg_stat_activity after the free wake-up arrived");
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
    hold_run_lock(&holder, locked).await;

    let started = Instant::now();
    let (pass, ready) = wake_up_pass(&h).await;

    assert!(started.elapsed() < PASS_BOUND, "{:?}", started.elapsed());
    let begun: Vec<Uuid> = ready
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

/// Two runs claimed together, the first locked by another session: the free run
/// is handed to the receiver while the locked begin is still waiting in
/// `pg_stat_activity`.
#[tokio::test]
async fn the_free_run_is_handed_over_while_the_locked_begin_still_waits() {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let locked = h.start_graph(WORKFLOW, 1, b"{}").await;
    let free = h.start_graph(WORKFLOW, 1, b"{}").await;
    let observer = h.db.connect().await;
    make_due_earlier(&observer, locked).await;
    let holder = h.db.connect().await;
    hold_run_lock(&holder, locked).await;
    warm_batch_connections(&h.pool, 2).await;

    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    let pool = Arc::clone(&h.pool);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let pass_task = tokio::spawn(async move {
        run_wake_up_claim_and_begin_pass(
            &pool,
            StatementLog::Off,
            &request,
            &RegisteredWorkflowVersions::default(),
            None,
            &CancellationToken::new(),
            move |wake_up| {
                let _sent = tx.send(wake_up);
            },
        )
        .await
    });

    let begun = tokio::time::timeout(HAND_OVER_BOUND, rx.recv())
        .await
        .expect("the free wake-up arrives within the bound")
        .expect("the receiver gets the free wake-up");
    assert_eq!(begun.workflow_run_id, free);
    assert!(
        !pass_task.is_finished(),
        "the pass is still awaiting the locked begin when the free wake-up is handed over"
    );
    assert_open_begin_is_waiting(&observer, &pass_task).await;

    let pass = pass_task
        .await
        .expect("pass task joins")
        .expect("pass returns ok");
    assert_eq!(pass.begun_count, 1);
    assert!(!pass.left_claimed());
    assert_eq!(pass.end, super::ClaimPassEnd::Complete);
    let [claimed] = pass.behind_a_lock.as_slice() else {
        panic!("one run is locked: {:?}", pass.behind_a_lock);
    };
    assert_eq!(claimed.workflow_run_id, locked);
    holder.batch_execute("ROLLBACK").await.expect("roll back");
    h.teardown().await;
}
