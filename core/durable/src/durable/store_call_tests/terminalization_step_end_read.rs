//! What the end of a workflow step reads: the step number comes from the queue entry, and the facts of a workflow run are read once for all its steps in a batch, under the lock that keeps them.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_db::db::{CorePool, IsolationLevel, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::{query_in, StatementLog};
use perennial_core_store::broker::round_trip_ceilings::{
    READS_OF_A_RUN_BY_ITS_STEP_ENDS, READS_OF_THE_TASK_RUNS_BY_STEP_ENDS,
};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

const LOG: StatementLog = StatementLog::Off;

/// The scans of the workflow runs and of the task runs by this session, all leaves together. The server
/// keeps the counts of earlier transactions of the session for up to a second, so a test takes the
/// difference of two reads. A dynamic read of one row is one scan, and PostgreSQL plans it once.
static SCANS_OF_THE_SESSION: TypedStatement = TypedStatement::new(
    "test_scans_of_the_session",
    "SELECT coalesce(sum(coalesce(s.seq_scan, 0) + coalesce(s.idx_scan, 0)) \
                FILTER (WHERE s.relname LIKE 'perennial\\_workflow\\_runs%'), 0)::bigint, \
            coalesce(sum(coalesce(s.seq_scan, 0) + coalesce(s.idx_scan, 0)) \
                FILTER (WHERE s.relname LIKE 'perennial\\_task\\_runs%'), 0)::bigint \
     FROM pg_stat_xact_all_tables s WHERE s.schemaname = 'perennial'",
    &[],
);

/// Registers the graph `wf.main` of `width` task nodes that wait for nothing.
fn register_parallel_steps(h: &mut GraphTestHarness, width: usize) {
    h.register_builder("wf.main", 1, move |_| {
        let nodes = 1..=i32::try_from(width).expect("a node number");
        Ok(GraphBlueprint {
            nodes: nodes
                .clone()
                .map(|node| {
                    let name = format!("n{node}");
                    GraphNodeSpec::task(node, &name, GraphTaskNodeSpec::new("t.echo"), vec![])
                })
                .collect(),
            end: GraphEndRule::all_of(None, nodes.map(GraphEdge::succeeded).collect()),
        })
    });
}

/// Starts a run of `wf.main` and begins its `width` steps: the run and the ends of its steps.
async fn begun_run(h: &mut GraphTestHarness, width: usize) -> (Uuid, Vec<EndTaskRunItem>) {
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _dispatched = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let mut ends = Vec::with_capacity(width);
    for _ in 0..width {
        let step = h.claim_and_begin_one_task().await.expect("a begun step");
        let claimed = &step.claimed;
        let fence = AttemptFence::new(
            claimed.task_run_id,
            claimed.claim_generation,
            h.ids.worker_id,
            claimed.attempt,
        )
        .expect("a fence");
        let result = Some(b"{}".to_vec());
        ends.push(EndTaskRunItem::worker_completed(
            fence,
            claimed.retention_class_id,
            result,
        ));
    }
    (run, ends)
}

/// The scans of the workflow runs and of the task runs that the session of `tx` counted so far.
async fn scans_so_far(tx: &mut Transaction<'_>, deadline: WorkDeadline) -> (i64, i64) {
    let scans = SCANS_OF_THE_SESSION.bind().finish();
    let rows = query_in(tx, LOG, &scans, deadline)
        .await
        .expect("read the scans");
    (rows[0].get(0), rows[0].get(1))
}

/// The scans of the workflow runs and of the task runs by the end batch `ends`.
async fn scans_of(pool: &CorePool, ends: &[EndTaskRunItem]) -> (i64, i64) {
    let deadline = pool.worker_parent_work_deadline();
    let options = EndBatchOptions::default();
    let mut connection = pool
        .checkout_before(options.checkout_class, deadline)
        .await
        .expect("checkout");
    let mut tx = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let before = scans_so_far(&mut tx, deadline).await;
    let ended = end_task_run_batch_in_tx(&mut tx, LOG, None, ends, options, deadline)
        .await
        .expect("the batch");
    assert_eq!(ended.results.len(), ends.len());
    let after = scans_so_far(&mut tx, deadline).await;
    tx.commit(deadline).await.expect("commit");
    (after.0 - before.0, after.1 - before.1)
}

/// A batch of 1, 8 and 64 steps of one run reads the facts of the run the same number of times, and
/// it reads no task run: the queue entry of a step holds its number.
#[tokio::test]
async fn the_ends_of_many_steps_of_one_run_read_the_run_as_often_as_the_end_of_one() {
    let mut scans = Vec::new();
    for width in [1, 8, 64] {
        let mut h = GraphTestHarness::default_harness().await;
        register_parallel_steps(&mut h, width);
        let (_run, ends) = begun_run(&mut h, width).await;
        scans.push(scans_of(&h.pool, &ends).await);
        h.teardown().await;
    }
    let signed = (
        READS_OF_A_RUN_BY_ITS_STEP_ENDS,
        READS_OF_THE_TASK_RUNS_BY_STEP_ENDS,
    );
    assert_eq!(scans, [signed; 3], "1, 8 and 64 steps");
}

/// The steps of two runs end in one batch, in turns. Each inbox item names the step of its own task
/// run and its own workflow run.
#[tokio::test]
async fn each_step_of_a_mixed_batch_reaches_its_own_run_with_its_own_number() {
    let mut h = GraphTestHarness::default_harness().await;
    register_parallel_steps(&mut h, 3);
    let (first, first_ends) = begun_run(&mut h, 3).await;
    let (second, second_ends) = begun_run(&mut h, 3).await;
    let batch: Vec<EndTaskRunItem> = first_ends
        .into_iter()
        .zip(second_ends)
        .flat_map(|(one, other)| [one, other])
        .collect();

    let ended = end_task_run_batch(&h.pool, LOG, None, &batch, EndBatchOptions::default(), None)
        .await
        .expect("the batch");
    assert_eq!(ended.results.len(), 6);

    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let steps = |table: &'static str| {
        let client = &client;
        async move {
            let sql = format!(
                "SELECT workflow_run_id, step_seq FROM perennial.{table} \
                 WHERE workflow_run_id = ANY($1) ORDER BY workflow_run_id, step_seq"
            );
            let rows = client.query(&sql, &[&vec![first, second]]).await;
            let rows = rows.expect("read the steps");
            rows.iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect::<Vec<(Uuid, i32)>>()
        }
    };
    let recorded = steps("perennial_task_runs").await;
    assert_eq!(recorded.len(), 6);
    assert_eq!(steps("perennial_workflow_run_inbox").await, recorded);
    assert_eq!(
        steps(
            "perennial_task_runs JOIN perennial.perennial_task_run_ends e \
             ON e.task_run_id = id AND num_nonnulls(e.result, e.error_code_id) = 1"
        )
        .await,
        recorded
    );
    drop(client);
    h.teardown().await;
}

/// The facts of a run stay while a batch that ended a step of it is not committed: a pause of the run
/// waits for the commit.
#[tokio::test]
async fn a_change_of_the_state_of_a_run_waits_for_the_batch_that_ends_its_steps() {
    let mut h = GraphTestHarness::default_harness().await;
    register_parallel_steps(&mut h, 2);
    let (run, ends) = begun_run(&mut h, 2).await;
    let pool = Arc::clone(&h.pool);
    let deadline = pool.worker_parent_work_deadline();
    let options = EndBatchOptions::default();
    let mut connection = pool
        .checkout_before(options.checkout_class, deadline)
        .await
        .expect("checkout");
    let mut tx = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let _ended = end_task_run_batch_in_tx(&mut tx, LOG, None, &ends[..1], options, deadline)
        .await
        .expect("the end of one step");

    {
        let pausing = h.command_applies(run, WorkflowRunCommandAction::Pause);
        tokio::pin!(pausing);
        let early = tokio::time::timeout(Duration::from_millis(500), &mut pausing).await;
        assert!(early.is_err(), "the pause changed the run beside the batch");
        tx.commit(deadline).await.expect("commit");
        pausing.await;
    }
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Paused
    );
    h.teardown().await;
}
