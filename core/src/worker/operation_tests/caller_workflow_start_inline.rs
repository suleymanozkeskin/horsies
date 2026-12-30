//! Live PostgreSQL tests of an unkeyed start and start batch in the caller's
//! transaction on the Perennial database: they are written inline, so their runs
//! exist when, and only when, the caller commits, a refusal comes before the
//! commit, and an open caller's transaction makes no worker wait.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::Utc;
use tokio::time::Instant;
use uuid::Uuid;

use crate::worker::operation_tests::caller_workflow_start::{main_database, run_driver};
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    connected, row_count,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::refusal::{BatchItemCause, RefusalCode, RefusalKind};
use perennial_core_operations::operations::caller::test_adapter::{
    TestCallerTransaction, TestDriverError,
};
use perennial_core_operations::operations::caller::workflow_start::answer::{
    CallerStartAnswer, CallerStartBatchAnswer,
};
use perennial_core_operations::operations::caller::workflow_start::start::{
    StartWorkflowBatchInCaller, StartWorkflowInCaller,
};
use perennial_core_operations::operations::dispatch_caller;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::test_definition_of;
use perennial_core_store::broker::run_limits::run_workflow_arrival_pass;
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::history::rerun::{CallerResult, CallerStatement, CallerTransaction};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartDeadline,
    WorkflowStartItem,
};

/// A graph of one task step.
const PLAIN: &str = "wf.inline.plain";
/// The same graph, with a run limit of one place that refuses.
const REFUSES: &str = "wf.inline.refuses";
/// The same graph, with a run limit of one place that lets a run wait.
const WAITS: &str = "wf.inline.waits";
const REFUSE_LIMIT: &str = "lim.inline_refuse";
const WAIT_LIMIT: &str = "lim.inline_wait";

fn limit(name: &str, when_full: RunLimitWhenFull) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

fn bound(limit_name: &str) -> RunLimitBinding {
    RunLimitBinding {
        limit_name: limit_name.to_owned(),
        scope: RunLimitScope::WholeLimit,
    }
}

fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.echo"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_run_limit(limit(REFUSE_LIMIT, RunLimitWhenFull::Refuse))
        .with_run_limit(limit(WAIT_LIMIT, RunLimitWhenFull::Wait))
        .with_workflow(WorkflowSpecConfig::graph(PLAIN))
        .with_workflow(WorkflowSpecConfig::graph(REFUSES).with_run_limit(bound(REFUSE_LIMIT)))
        .with_workflow(WorkflowSpecConfig::graph(WAITS).with_run_limit(bound(WAIT_LIMIT)));
    let mut h = GraphTestHarness::new(cfg).await;
    for workflow in [PLAIN, REFUSES, WAITS] {
        h.register_builder(workflow, 1, |_| Ok(one_task_graph()));
    }
    h
}

fn item_of(h: &GraphTestHarness, workflow: &str) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(mint_workflow_id().expect("a run id"));
    item.declared_run_limit = match workflow {
        REFUSES => Some(DeclaredRunLimitBinding::whole(REFUSE_LIMIT)),
        WAITS => Some(DeclaredRunLimitBinding::whole(WAIT_LIMIT)),
        _ => None,
    };
    item
}

fn prepared(item: &WorkflowStartItem) -> PreparedWorkflowStart {
    prepare_workflow_start(item, &PrepareWorkflowStartConfig::default()).expect("a valid start")
}

fn start_op(start: PreparedWorkflowStart) -> StartWorkflowInCaller {
    let definition = test_definition_of(std::slice::from_ref(&start));
    StartWorkflowInCaller::new(start, definition, main_database())
}

fn batch_of(h: &GraphTestHarness, count: usize) -> PreparedWorkflowStartBatch {
    let items = (0..count).map(|_| item_of(h, PLAIN)).collect();
    prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a valid batch")
}

fn batch_op(batch: PreparedWorkflowStartBatch) -> StartWorkflowBatchInCaller {
    let definition = test_definition_of(&batch.items);
    StartWorkflowBatchInCaller::new(batch, definition, main_database())
}

fn ids_of(batch: &PreparedWorkflowStartBatch) -> Vec<Uuid> {
    batch
        .items
        .iter()
        .map(|item| item.workflow_run_id)
        .collect()
}

/// How many of `runs` a connection of its own sees.
async fn seen(h: &GraphTestHarness, runs: &[Uuid]) -> i64 {
    perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = ANY($1)",
            &[&runs],
        )
        .await
        .expect("count the runs")
        .get(0)
}

/// The state of the wake-up entry of `run`, and whether the run ended.
async fn entry_and_end(h: &GraphTestHarness, run: Uuid) -> (Option<i16>, bool) {
    let row = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT q.state, w.ended_at IS NOT NULL \
             FROM perennial.perennial_workflow_runs w \
             LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = w.id \
             WHERE w.id = $1",
            &[&run],
        )
        .await
        .expect("the run and its entry");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn a_start_is_written_in_the_callers_transaction_and_runs_after_its_commit() {
    let h = harness().await;
    let on = connected(&h).await;
    let start = prepared(&item_of(&h, PLAIN));
    let run = start.workflow_run_id;
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;

    let answer = dispatch_caller(&on, start_op(start), &mut caller, &FaultSeam::Production)
        .await
        .expect("written");

    let CallerStartAnswer::Written { start: written, .. } = answer else {
        panic!("an unkeyed start is written: {answer:?}");
    };
    assert_eq!(written.workflow_run_id, run);
    assert_eq!(seen(&h, &[run]).await, 0, "before the commit");
    caller.commit().await;
    assert_eq!(seen(&h, &[run]).await, 1);
    assert_eq!(row_count(&h, "perennial_caller_commands").await, 0);
    let _drive = h.drive_until_quiescent(None, 10).await;
    assert_eq!(entry_and_end(&h, run).await, (None, true), "the run ended");
    h.teardown().await;
}

#[tokio::test]
async fn a_start_and_a_batch_that_roll_back_leave_no_run() {
    let h = harness().await;
    let on = connected(&h).await;
    let start = prepared(&item_of(&h, PLAIN));
    let batch = batch_of(&h, 3);
    let mut runs = ids_of(&batch);
    runs.push(start.workflow_run_id);
    let before = row_count(&h, "perennial_feed_pending").await;

    let one = run_driver(&h, &on, start_op(start), false).await;
    let many = run_driver(&h, &on, batch_op(batch), false).await;

    assert!(matches!(one, Ok(CallerStartAnswer::Written { .. })));
    assert!(matches!(many, Ok(CallerStartBatchAnswer::Written { .. })));
    assert_eq!(seen(&h, &runs).await, 0);
    assert_eq!(row_count(&h, "perennial_wake_up_queue").await, 0);
    assert_eq!(row_count(&h, "perennial_feed_pending").await, before);
    h.teardown().await;
}

#[tokio::test]
async fn a_batch_of_three_is_written_in_item_order_and_every_run_ends() {
    let h = harness().await;
    let on = connected(&h).await;
    let batch = batch_of(&h, 3);
    let runs = ids_of(&batch);

    let answer = run_driver(&h, &on, batch_op(batch), true).await;

    let Ok(CallerStartBatchAnswer::Written { starts, .. }) = answer else {
        panic!("an unkeyed batch is written: {answer:?}");
    };
    let written: Vec<Uuid> = starts.iter().map(|start| start.workflow_run_id).collect();
    assert_eq!(written, runs);
    let _drive = h.drive_until_quiescent(None, 20).await;
    for run in runs {
        assert_eq!(entry_and_end(&h, run).await, (None, true));
    }
    h.teardown().await;
}

/// A caller transaction that records the name of each statement.
struct Recording {
    inner: TestCallerTransaction,
    ran: Vec<&'static str>,
}

impl CallerTransaction for Recording {
    type Error = TestDriverError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, TestDriverError> {
        self.ran.push(statement.name());
        self.inner.run(statement).await
    }

    fn sql_state(error: &TestDriverError) -> SqlStateOf {
        TestCallerTransaction::sql_state(error)
    }
}

/// The statements that a batch of `count` starts runs on the caller's connection.
async fn statements_of_a_batch(
    h: &GraphTestHarness,
    on: &Connected,
    count: usize,
) -> Vec<&'static str> {
    let batch = batch_of(h, count);
    let runs = ids_of(&batch);
    let mut caller = Recording {
        inner: TestCallerTransaction::begin(h.db.url()).await,
        ran: Vec::new(),
    };
    let answer = dispatch_caller(on, batch_op(batch), &mut caller, &FaultSeam::Production).await;
    assert!(answer.is_ok(), "{answer:?}");
    caller.inner.commit().await;
    let written = i64::try_from(count).expect("a small count");
    assert_eq!(seen(h, &runs).await, written);
    caller.ran
}

#[tokio::test]
async fn a_batch_of_a_thousand_runs_the_statements_of_a_batch_of_one() {
    let h = harness().await;
    let on = connected(&h).await;
    let of_one = statements_of_a_batch(&h, &on, 1).await;
    let of_a_thousand = statements_of_a_batch(&h, &on, 1_000).await;
    assert_eq!(of_one, of_a_thousand);
    h.teardown().await;
}

#[tokio::test]
async fn a_start_of_a_version_that_no_worker_registered_is_refused_before_the_commit() {
    let h = harness().await;
    let on = connected(&h).await;
    let mut start = prepared(&item_of(&h, PLAIN));
    start.version = Some(9);
    let run = start.workflow_run_id;

    let refusal = run_driver(&h, &on, start_op(start), true)
        .await
        .expect_err("no such version");

    assert_eq!(refusal.code(), RefusalCode::WorkflowVersionNotRegistered);
    assert_eq!(seen(&h, &[run]).await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn one_refused_item_refuses_the_batch_by_its_index_and_writes_nothing() {
    let h = harness().await;
    let on = connected(&h).await;
    let mut batch = batch_of(&h, 3);
    batch.items[1].deadline = WorkflowStartDeadline::At(Utc::now() - chrono::TimeDelta::hours(1));
    let runs = ids_of(&batch);

    let refusal = run_driver(&h, &on, batch_op(batch), true)
        .await
        .expect_err("the second item is refused");

    let RefusalKind::BatchItemRefused { item, cause } = refusal.kind else {
        panic!("a refused item names itself: {refusal:?}");
    };
    assert_eq!(item.get(), 1);
    assert!(matches!(cause, BatchItemCause::InvalidCall { .. }));
    assert_eq!(seen(&h, &runs).await, 0);
    h.teardown().await;
}

/// The run limit has one place, and a run holds it. The start does not read the
/// limit: its run arrives there after the commit.
#[tokio::test]
async fn a_start_at_a_full_run_limit_is_written_and_meets_the_limit_after_the_commit() {
    let h = harness().await;
    let on = connected(&h).await;
    for (workflow, refused, waiting) in [(REFUSES, 1, 0), (WAITS, 0, 1)] {
        let holder = prepared(&item_of(&h, workflow));
        let held = run_driver(&h, &on, start_op(holder), true).await;
        assert!(held.is_ok(), "{held:?}");
        let first = run_workflow_arrival_pass(&h.pool, StatementLog::Off, 16)
            .await
            .expect("the holder arrives");
        assert_eq!(first.admitted_waiting, 1, "{workflow}: {first:?}");

        let start = prepared(&item_of(&h, workflow));
        let run = start.workflow_run_id;
        let written = run_driver(&h, &on, start_op(start), true).await;
        assert!(matches!(written, Ok(CallerStartAnswer::Written { .. })));
        assert_eq!(entry_and_end(&h, run).await, (Some(7), false));
        let second = run_workflow_arrival_pass(&h.pool, StatementLog::Off, 16)
            .await
            .expect("the run arrives");

        assert_eq!(
            (second.refused_ended, second.queued_waiter),
            (refused, waiting),
            "{workflow}: {second:?}"
        );
        assert_eq!(entry_and_end(&h, run).await.1, refused == 1, "{workflow}");
    }
    h.teardown().await;
}

/// A priority that no run of the version had yet: its route priority pair is
/// committed before the caller commits, so no other start waits for it.
#[tokio::test]
async fn the_route_pair_of_a_new_priority_is_committed_before_the_caller() {
    let h = harness().await;
    let on = connected(&h).await;
    let mut item = item_of(&h, PLAIN);
    item.priority_override = Some(7);
    let start = prepared(&item);
    let run = start.workflow_run_id;
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let answer = dispatch_caller(&on, start_op(start), &mut caller, &FaultSeam::Production).await;
    assert!(answer.is_ok(), "{answer:?}");

    let pairs: i64 = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_route_priorities WHERE priority = 7",
            &[],
        )
        .await
        .expect("read the pair")
        .get(0);

    assert_eq!(pairs, 1);
    caller.commit().await;
    let _drive = h.drive_until_quiescent(None, 10).await;
    assert_eq!(entry_and_end(&h, run).await, (None, true));
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The open transaction of a caller beside the work of the workers
// ---------------------------------------------------------------------------

/// How long the caller's transaction stays open after its start.
const STAYS_OPEN: Duration = Duration::from_secs(2);
/// The other runs that the workers finish in that time.
const OTHER_RUNS: usize = 5;
/// Engine tuning: the time between two looks at the blocked sessions.
const LOOK_EVERY: Duration = Duration::from_millis(5);
/// Engine tuning: a wait on the open transaction never ends, so the test gives
/// up on it here instead of never.
const GIVES_UP: Duration = Duration::from_secs(60);

/// The kinds of the locks that the session `pid` holds: the lock type and the
/// mode, without the locks of the transaction on its own ids.
async fn locks_of(h: &GraphTestHarness, pid: i32) -> Vec<(String, String)> {
    perennial_core_store::test_support::connect(h.db.url())
        .await
        .query(
            "SELECT DISTINCT locktype, mode FROM pg_locks \
             WHERE pid = $1 AND locktype NOT IN ('virtualxid', 'transactionid') ORDER BY 1, 2",
            &[&pid],
        )
        .await
        .expect("read the locks")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// Looks at the sessions that wait for the session `pid`, until `until`. Gives
/// the count of looks and the statements that waited.
async fn sessions_waiting_for(
    h: &GraphTestHarness,
    pid: i32,
    until: Instant,
) -> (usize, Vec<String>) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let (mut looks, mut waited) = (0, Vec::new());
    while Instant::now() < until {
        let rows = client
            .query(
                "SELECT query FROM pg_stat_activity \
                 WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
                &[&pid],
            )
            .await
            .expect("look at the blocked sessions");
        waited.extend(rows.iter().map(|row| row.get::<_, String>(0)));
        looks += 1;
        tokio::time::sleep(LOOK_EVERY).await;
    }
    (looks, waited)
}

/// Other runs of the same version, on the same route and in the same id range:
/// starts by the engine, wake-ups, a step for each run, the claims and the ends
/// of the tasks, and the ends of the runs.
async fn finish_other_runs(h: &GraphTestHarness) -> Vec<Uuid> {
    let mut runs = Vec::with_capacity(OTHER_RUNS);
    for _ in 0..OTHER_RUNS {
        runs.push(h.start_graph(PLAIN, 1, b"{}").await);
    }
    let report = h.drive_until_quiescent(None, 4 * OTHER_RUNS).await;
    assert_eq!(report.tasks_executed, OTHER_RUNS);
    runs
}

/// The caller's transaction ends only after the other runs ended, so a statement
/// of a worker that waited for it would never go on. The locks say why none
/// waits: they conflict with no lock of a worker's statement.
#[tokio::test]
async fn an_open_transaction_with_a_start_makes_no_worker_wait() {
    let h = harness().await;
    let on = connected(&h).await;
    let start = prepared(&item_of(&h, PLAIN));
    let run = start.workflow_run_id;
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let pid: i32 = caller
        .client()
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("the session of the caller")
        .get(0);
    let answer = dispatch_caller(&on, start_op(start), &mut caller, &FaultSeam::Production).await;
    assert!(answer.is_ok(), "{answer:?}");
    let until = Instant::now() + STAYS_OPEN;

    let (others, (looks, waited)) = tokio::join!(
        tokio::time::timeout(GIVES_UP, finish_other_runs(&h)),
        sessions_waiting_for(&h, pid, until),
    );

    let others = others.expect("the other runs end while the caller's transaction is open");
    for other in others {
        assert_eq!(entry_and_end(&h, other).await, (None, true));
    }
    assert!(looks > 1, "the sessions were looked at {looks} times");
    assert_eq!(waited, Vec::<String>::new(), "no session waits");
    let shared_advisory = ("advisory".to_owned(), "ShareLock".to_owned());
    for lock in locks_of(&h, pid).await {
        let (kind, mode) = (lock.0.as_str(), lock.1.as_str());
        assert!(
            lock == shared_advisory
                || (kind == "relation"
                    && ["AccessShareLock", "RowShareLock", "RowExclusiveLock"].contains(&mode)),
            "the caller's transaction holds a {mode} on a {kind}"
        );
    }
    assert_eq!(seen(&h, &[run]).await, 0, "the caller did not commit yet");
    caller.commit().await;
    let _drive = h.drive_until_quiescent(None, 10).await;
    assert_eq!(entry_and_end(&h, run).await, (None, true));
    h.teardown().await;
}
