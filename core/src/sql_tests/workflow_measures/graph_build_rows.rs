//! The rows that the build of a graph writes: each step row once, in its
//! state at the end of the build, and no confirm record of an insert of the
//! dispatch (each insert of a started step names a key that no row can hold,
//! so none runs with `ON CONFLICT`; a row that does hold it fails the build).
//!
//! The graph has a root of each kind of start: a sleep whose instant has
//! passed (it ends in the build, and the step after it becomes ready), a
//! sleep and a signal wait (waiting, each with its open wait), a child
//! workflow, and four task roots, of which the start bound starts two (the
//! other two are ready). The step after a started task root stays pending.
//!
//! Not a measure: the WAL checks assert that the build writes no record of a
//! kind (`pg_walinspect`, as the measures) and run in the regression set.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Row};
use uuid::Uuid;

use super::support::{install_window_reads, wal_parts, wal_position};
use perennial_core_db::db::StatementFailure;
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowStepState;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};

const GRAPH: &str = "wf.build_rows";
/// The child workflow of the child root (a graph of the default harness).
const CHILD: &str = "wf.child";
const NODE_TASK: &str = "t.a";
const SIGNAL: &str = "approval";
const SIGNAL_BUFFER: i32 = 8;
const MATCH_KEY: Uuid = Uuid::from_u128(0x5e7_0002);
/// The wait of the sleep root and of the signal wait root.
const WAIT: Duration = Duration::from_secs(3_600);
/// How far before the build the instant of the past sleep lies.
const PAST_SLEEP_AGE_MINUTES: i64 = 5;
const PAST_SLEEP: i32 = 1;
const SLEEP: i32 = 2;
const SIGNAL_WAIT: i32 = 3;
const CHILD_STEP: i32 = 4;
/// The task roots that the build starts (within the start bound).
const STARTED_TASKS: [i32; 2] = [5, 6];
/// The task roots past the start bound: ready at the end of the build.
const READY_TASKS: [i32; 2] = [7, 8];
/// The task after the past sleep: ready at the end of the build.
const AFTER_PAST_SLEEP: i32 = 9;
/// The task after the first started task root: pending.
const AFTER_STARTED_TASK: i32 = 10;
const NODES: i64 = 10;
/// The start bound of the build: the sleep, the signal wait, the child and
/// the two started task roots.
const STARTS_PER_SLICE: usize = 5;
/// The steps that the build leaves open: every started step.
const OPEN_STEPS: i32 = 5;
/// The ended rank of the past sleep, and the next rank after the build.
const FIRST_ENDED_RANK: i32 = 1;
/// The record types of a row update in the heap: the row's new version and
/// the lock that an update to another page writes on the old one.
const UPDATE_RECORDS: [&str; 5] = [
    "UPDATE",
    "HOT_UPDATE",
    "UPDATE+INIT",
    "HOT_UPDATE+INIT",
    "LOCK",
];
/// The record types of a row insert in the heap.
const INSERT_RECORDS: [&str; 2] = ["INSERT", "INSERT+INIT"];
/// The confirm record of a row that an `ON CONFLICT` insert wrote.
const CONFIRM_RECORDS: [&str; 1] = ["HEAP_CONFIRM"];
/// The tables of the build and dispatch inserts, with the rows that this
/// build inserts into each.
const BUILD_INSERTS: [(&str, i64); 8] = [
    ("perennial_workflow_run_steps", NODES),
    ("perennial_task_runs", 2),
    ("perennial_attempt_queue", 2),
    ("perennial_workflow_runs", 1),
    ("perennial_wake_up_queue", 1),
    ("perennial_workflow_run_open_waits", 2),
    ("perennial_workflow_run_ready_steps", 3),
    ("perennial_workflow_run_step_outcomes", 1),
];

fn task(step: i32, dependencies: Vec<GraphEdge>) -> GraphNodeSpec {
    GraphNodeSpec::task(
        step,
        format!("task{step}"),
        GraphTaskNodeSpec::new(NODE_TASK),
        dependencies,
    )
}

/// The graph of the module doc; the past sleep's instant is `past`.
fn blueprint(past: DateTime<Utc>) -> GraphBlueprint {
    let wait = GraphSignalWaitNodeSpec {
        signal_name: SIGNAL.to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::Required,
        match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::Given {
            digest: MATCH_KEY,
        },
        until: GraphTimerTarget::after_duration(WAIT),
        publish_as: None,
    };
    let after_duration = GraphTimerTarget::after_duration(WAIT);
    let mut nodes = vec![
        GraphNodeSpec::sleep(
            PAST_SLEEP,
            "past_sleep",
            GraphTimerTarget::until(past),
            vec![],
        ),
        GraphNodeSpec::sleep(SLEEP, "sleep", after_duration, vec![]),
        GraphNodeSpec::signal_wait(SIGNAL_WAIT, "wait", wait, vec![]),
        GraphNodeSpec::child(CHILD_STEP, "child", GraphChildNodeSpec::new(CHILD), vec![]),
    ];
    nodes.extend(
        STARTED_TASKS
            .iter()
            .chain(&READY_TASKS)
            .map(|&step| task(step, vec![])),
    );
    nodes.push(task(
        AFTER_PAST_SLEEP,
        vec![GraphEdge::succeeded(PAST_SLEEP)],
    ));
    nodes.push(task(
        AFTER_STARTED_TASK,
        vec![GraphEdge::succeeded(STARTED_TASKS[0])],
    ));
    let sinks = [SLEEP, SIGNAL_WAIT, CHILD_STEP, STARTED_TASKS[1]]
        .into_iter()
        .chain(READY_TASKS)
        .chain([AFTER_PAST_SLEEP, AFTER_STARTED_TASK]);
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, sinks.map(GraphEdge::succeeded).collect()),
    }
}

async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_signal(SIGNAL, SIGNAL_BUFFER));
    let mut h = GraphTestHarness::new(cfg).await;
    let past = Utc::now() - TimeDelta::minutes(PAST_SLEEP_AGE_MINUTES);
    h.register_builder(GRAPH, 1, move |_| Ok(blueprint(past)));
    h.wake_up_options.max_starts_per_slice = STARTS_PER_SLICE;
    h
}

/// Runs the next due wake-up of [`GRAPH`]: the build of the run started last.
async fn build(h: &GraphTestHarness) -> Result<GraphWakeUpOutcome, BrokerError> {
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await
}

/// The step rows of one run as the build wrote them.
#[derive(Debug)]
struct BuiltStep {
    step_seq: i32,
    state: i16,
    task_run_id: Option<Uuid>,
    child_workflow_run_id: Option<Uuid>,
    due_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    ended_at: Option<DateTime<Utc>>,
    ended_rank: Option<i32>,
    input_rank_bound: Option<i32>,
    counters: (i16, i16, i16),
    signal_name_ids: Option<Vec<i32>>,
    match_key_digests: Option<Vec<Uuid>>,
}

impl BuiltStep {
    fn of(row: &Row) -> Self {
        Self {
            step_seq: row.get("step_seq"),
            state: row.get("state"),
            task_run_id: row.get("task_run_id"),
            child_workflow_run_id: row.get("child_workflow_run_id"),
            due_at: row.get("due_at"),
            started_at: row.get("started_at"),
            ended_at: row.get("ended_at"),
            ended_rank: row.get("ended_rank"),
            input_rank_bound: row.get("input_rank_bound"),
            counters: (
                row.get("remaining_dependencies"),
                row.get("succeeded_dependencies"),
                row.get("failed_dependencies"),
            ),
            signal_name_ids: row.get("signal_name_ids"),
            match_key_digests: row.get("signal_match_key_digests"),
        }
    }

    fn is(&self, state: WorkflowStepState) -> bool {
        self.state == state as i16
    }
}

async fn built_steps(observer: &Client, run: Uuid) -> Vec<BuiltStep> {
    observer
        .query(
            "SELECT * FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the steps")
        .iter()
        .map(BuiltStep::of)
        .collect()
}

/// The `i32` column of every row of `sql` for `run`.
async fn numbers_of(observer: &Client, sql: &str, run: Uuid) -> Vec<i32> {
    observer
        .query(sql, &[&run])
        .await
        .expect("read the rows of the run")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn approval_id(observer: &Client) -> i32 {
    observer
        .query_one(
            "SELECT s.signal_name_id FROM perennial.perennial_signal_names s \
             JOIN perennial.perennial_workflows w ON w.workflow_id = s.workflow_id \
             WHERE w.name = $1 AND s.name = $2",
            &[&GRAPH, &SIGNAL],
        )
        .await
        .expect("the signal name of the graph")
        .get(0)
}

/// Asserts the rows of the steps that the build started or ended: the
/// columns of their state, at the build's clock `at`.
fn assert_started_and_ended(steps: &[BuiltStep], at: DateTime<Utc>, approval: i32) {
    let wait_end = at + TimeDelta::from_std(WAIT).expect("the wait as a time delta");
    for step in steps {
        let rows = format!("{steps:?}");
        match step.step_seq {
            PAST_SLEEP => {
                assert!(step.is(WorkflowStepState::Succeeded), "{rows}");
                assert_eq!((step.started_at, step.ended_at), (Some(at), Some(at)));
                assert_eq!(step.ended_rank, Some(FIRST_ENDED_RANK));
                assert!(step.due_at.is_some_and(|due| due < at), "{rows}");
            }
            SLEEP | SIGNAL_WAIT => {
                assert!(step.is(WorkflowStepState::Started), "{rows}");
                assert_eq!((step.started_at, step.due_at), (Some(at), Some(wait_end)));
                assert_eq!((step.ended_at, step.ended_rank), (None, None), "{rows}");
            }
            CHILD_STEP => {
                assert!(step.is(WorkflowStepState::Started), "{rows}");
                assert_eq!(step.started_at, Some(at));
                assert!(step.child_workflow_run_id.is_some(), "{rows}");
            }
            started if STARTED_TASKS.contains(&started) => {
                assert!(step.is(WorkflowStepState::Started), "{rows}");
                assert_eq!(step.started_at, Some(at));
                assert!(step.task_run_id.is_some(), "{rows}");
                assert_eq!(step.input_rank_bound, Some(FIRST_ENDED_RANK + 1));
            }
            _not_started => continue,
        }
        let signal = (step.step_seq == SIGNAL_WAIT).then(|| (vec![approval], vec![MATCH_KEY]));
        assert_eq!(
            (step.signal_name_ids.clone(), step.match_key_digests.clone()),
            signal.map_or((None, None), |(ids, keys)| (Some(ids), Some(keys))),
            "{rows}"
        );
    }
}

/// Asserts the rows of the steps that the build did not start: the ready
/// roots, the ready step after the past sleep and the pending step.
fn assert_not_started(steps: &[BuiltStep]) {
    for step in steps {
        let rows = format!("{steps:?}");
        let (state, counters) = match step.step_seq {
            ready if READY_TASKS.contains(&ready) => (WorkflowStepState::Ready, (0, 0, 0)),
            AFTER_PAST_SLEEP => (WorkflowStepState::Ready, (0, 1, 0)),
            AFTER_STARTED_TASK => (WorkflowStepState::Pending, (1, 0, 0)),
            _started_or_ended => continue,
        };
        assert!(step.is(state), "step {}: {rows}", step.step_seq);
        assert_eq!(step.counters, counters, "step {}: {rows}", step.step_seq);
        assert!(
            step.task_run_id.is_none()
                && step.started_at.is_none()
                && step.ended_at.is_none()
                && step.input_rank_bound.is_none(),
            "step {}: {rows}",
            step.step_seq
        );
    }
}

/// Asserts the rows that the build wrote beside the steps: the work of each
/// started step, the open waits, the ready step rows, the outcome of the past
/// sleep and the run's counters.
async fn assert_side_rows(observer: &Client, run: Uuid, steps: &[BuiltStep]) {
    let task_runs: Vec<Uuid> = steps.iter().filter_map(|step| step.task_run_id).collect();
    let entries: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs t JOIN perennial.perennial_attempt_queue q \
             ON q.task_run_id = t.id WHERE t.id = ANY($1) AND t.workflow_run_id = $2",
            &[&task_runs, &run],
        )
        .await
        .expect("count the task runs and their entries")
        .get(0);
    assert_eq!(
        entries,
        i64::try_from(STARTED_TASKS.len()).expect("a count")
    );
    let child = steps
        .iter()
        .find_map(|step| step.child_workflow_run_id)
        .expect("the child step names its run");
    let child_entry = "SELECT r.build_stage::int4 FROM perennial.perennial_workflow_runs r \
                       JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
                       WHERE r.id = $1";
    assert_eq!(numbers_of(observer, child_entry, child).await, vec![2]);
    let waits = "SELECT step_seq FROM perennial.perennial_workflow_run_open_waits \
                 WHERE workflow_run_id = $1 ORDER BY step_seq";
    assert_eq!(
        numbers_of(observer, waits, run).await,
        vec![SLEEP, SIGNAL_WAIT]
    );
    let ready = "SELECT step_seq FROM perennial.perennial_workflow_run_ready_steps \
                 WHERE workflow_run_id = $1 ORDER BY step_seq";
    let expected_ready = vec![READY_TASKS[0], READY_TASKS[1], AFTER_PAST_SLEEP];
    assert_eq!(numbers_of(observer, ready, run).await, expected_ready);
    let outcomes = "SELECT step_seq FROM perennial.perennial_workflow_run_step_outcomes \
                    WHERE workflow_run_id = $1 AND outcome_kind = 1";
    assert_eq!(numbers_of(observer, outcomes, run).await, vec![PAST_SLEEP]);
    let counters = "SELECT unnest(ARRAY[open_steps, failed_steps, next_ended_rank]) \
                    FROM perennial.perennial_workflow_runs WHERE id = $1";
    assert_eq!(
        numbers_of(observer, counters, run).await,
        vec![OPEN_STEPS, 0, FIRST_ENDED_RANK + 1]
    );
}

#[tokio::test]
async fn a_graph_build_inserts_each_step_row_once_in_its_final_state_with_started_ready_and_waiting_roots(
) {
    let h = harness().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let outcome = build(&h).await.expect("the build");
    assert!(
        matches!(outcome, GraphWakeUpOutcome::Yielded),
        "{outcome:?}"
    );
    let observer = h.db.connect().await;
    let steps = built_steps(&observer, run).await;
    assert_eq!(
        steps.len(),
        usize::try_from(NODES).expect("a count"),
        "{steps:?}"
    );
    let at = steps
        .iter()
        .find(|step| step.step_seq == STARTED_TASKS[0])
        .and_then(|step| step.started_at)
        .expect("the build started the first task root");
    assert_started_and_ended(&steps, at, approval_id(&observer).await);
    assert_not_started(&steps);
    assert_side_rows(&observer, run, &steps).await;
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The WAL of the build
// ---------------------------------------------------------------------------

/// Runs the build of a new run in a WAL window; answers the window's records
/// by part.
async fn build_in_a_window(h: &GraphTestHarness) -> serde_json::Value {
    let observer = h.db.connect().await;
    install_window_reads(&observer).await;
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let from = wal_position(&observer).await;
    let outcome = build(h).await.expect("the build");
    let to = wal_position(&observer).await;
    assert!(
        matches!(outcome, GraphWakeUpOutcome::Yielded),
        "{outcome:?}"
    );
    wal_parts(&observer, &from, &to).await
}

/// The records in `parts` of `table` (its heap: the part is the table name,
/// a space and the record type) of the types `types`.
fn records_of(parts: &serde_json::Value, table: &str, types: &[&str]) -> i64 {
    parts
        .as_array()
        .expect("the parts of the window")
        .iter()
        .filter(|entry| {
            entry[0].as_str().is_some_and(|part| {
                types
                    .iter()
                    .any(|record| part == format!("{table} {record}"))
            })
        })
        .map(|entry| entry[1].as_i64().expect("a record count"))
        .sum()
}

/// The WAL of a window stays readable after checkpoints that would remove it. Each round
/// ends a WAL segment and forces a checkpoint, as the drop of a database in another test
/// does.
#[tokio::test]
async fn the_wal_of_a_window_outlives_the_checkpoints_of_other_tests() {
    let h = harness().await;
    let observer = h.db.connect().await;
    install_window_reads(&observer).await;
    let from = wal_position(&observer).await;
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let to = wal_position(&observer).await;
    for _round in 0..3 {
        let _position = wal_position(&observer).await;
        for command in ["SELECT pg_switch_wal()", "CHECKPOINT"] {
            observer.batch_execute(command).await.expect(command);
        }
    }
    let parts = wal_parts(&observer, &from, &to).await;
    let runs = records_of(&parts, "perennial_workflow_runs", &INSERT_RECORDS);
    assert_eq!(runs, 1, "{parts}");
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_build_writes_no_update_record_of_a_step_row() {
    let h = harness().await;
    let parts = build_in_a_window(&h).await;
    let steps = "perennial_workflow_run_steps";
    assert_eq!(records_of(&parts, steps, &INSERT_RECORDS), NODES, "{parts}");
    assert_eq!(records_of(&parts, steps, &UPDATE_RECORDS), 0, "{parts}");
    h.teardown().await;
}

/// The row versions that the build's wake-up writes of its run row: one in
/// the build transaction (the frozen build with the step counters, in the
/// flush; it sets the indexed `shape_id`, so it is not heap-only), and two
/// heap-only ones after the build. Measured on PostgreSQL 18.2; the build
/// that wrote the frozen build in a second update wrote 4.
const RUN_ROW_VERSIONS_OF_A_BUILD_WAKE_UP: i64 = 3;

/// The build updates its run row once: the flush writes the step counters
/// with the frozen build (`build_stage = 1` and the shape), where an earlier
/// form wrote the frozen build in a second update.
#[tokio::test]
async fn a_graph_build_updates_its_run_row_once_with_its_counters_and_its_shape() {
    let h = harness().await;
    let parts = build_in_a_window(&h).await;
    let versions = ["UPDATE", "HOT_UPDATE", "UPDATE+INIT", "HOT_UPDATE+INIT"];
    assert_eq!(
        records_of(&parts, "perennial_workflow_runs", &versions),
        RUN_ROW_VERSIONS_OF_A_BUILD_WAKE_UP,
        "{parts}"
    );
    let observer = h.db.connect().await;
    let frozen = observer
        .query_one(
            "SELECT build_stage::int4, shape_id IS NOT NULL FROM perennial.perennial_workflow_runs \
             WHERE form = 1 AND parent_workflow_run_id IS NULL",
            &[],
        )
        .await
        .expect("read the built run");
    assert_eq!(frozen.get::<_, i32>(0), 1);
    assert!(frozen.get::<_, bool>(1));
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_build_writes_no_confirm_record_of_an_insert_of_the_build_or_its_dispatch() {
    let h = harness().await;
    let parts = build_in_a_window(&h).await;
    for (table, rows) in BUILD_INSERTS {
        assert!(
            records_of(&parts, table, &INSERT_RECORDS) >= rows,
            "{table}: {parts}"
        );
        assert_eq!(
            records_of(&parts, table, &CONFIRM_RECORDS),
            0,
            "{table}: {parts}"
        );
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_build_whose_open_wait_row_already_exists_fails_on_the_key_and_writes_no_step() {
    let h = harness().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let observer = h.db.connect().await;
    let _inserted = observer
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind) \
             VALUES ($1, perennial.perennial_now() + interval '1 hour', $2, 5)",
            &[&run, &SLEEP],
        )
        .await
        .expect("an open wait row of the sleep root before the build");
    let refused = build(&h)
        .await
        .expect_err("the build meets the open wait row");
    let BrokerError::Statement(StatementFailure::StatementRefused { statement, cause }) = &refused
    else {
        panic!("expected a refused statement, got {refused:?}");
    };
    assert_eq!(*statement, "graph_steps_insert_open_wait", "{refused}");
    assert_eq!(
        cause.server_error().code(),
        &SqlState::UNIQUE_VIOLATION,
        "{refused}"
    );
    let steps =
        "SELECT step_seq FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";
    assert_eq!(numbers_of(&observer, steps, run).await, Vec::<i32>::new());
    let stage = "SELECT build_stage::int4 FROM perennial.perennial_workflow_runs WHERE id = $1";
    assert_eq!(numbers_of(&observer, stage, run).await, vec![2]);
    h.teardown().await;
}
