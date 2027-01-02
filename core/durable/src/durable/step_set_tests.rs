//! Live PostgreSQL tests of the wake-ups of a durable run that end many steps, or
//! that replay many cancelled ones: such a wake-up runs the statements that it runs
//! for a few steps, each as often. The end batches of `terminalization` are the one
//! exception: one batch ends at most 64 task runs (`END_BATCH_MAXIMUM`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::step_ends::{
    end_step_rows_sql, write_step_ends_in, StepEnd, StepEndLeaves, StepEndValue, END_STEP_ROWS,
};
use super::*;
use crate::durable::waits::{WaitAllAnswer, WaitMember, WaitUntil};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use crate::durable_test_support::run_end::durable_spec;
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_db::db_test_support::errors::test_deadline;
use perennial_core_model::catalog::{CancelCause, EndingTaskPolicy, WorkflowEventKind};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::test_support::queue_plans::{
    assert_no_whole_read_of_a_leaf_of_the_run, logged_texts_of, plan_in_a_core_session,
    whole_relation_reads,
};
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::workflow_engine::graph_runtime::ChildAtParentEnd;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::step_events::StepEventScope;

/// The durable function of these tests, and the durable function that it starts as
/// a child.
const PARENT: &str = "dur.fans_out";
const CHILD: &str = "dur.child";
const STEP_TASK: &str = "t.echo";

/// The steps of the runs of each test. The first run fills the caches of the pool
/// and registers the error codes. The other two are compared: a few steps, and more
/// than four end batches hold.
const STEPS: [usize; 3] = [1, 3, 300];
/// The child runs of the runs of each test: each child has its own wake-ups.
const CHILDREN: [usize; 3] = [1, 3, 40];

/// The time of a wake-up that starts every step on a slow host.
const LONG_WAKE_UP: Duration = Duration::from_secs(300);
/// Each sleep of the function, and what the test clock moves for it.
const SLEEP: Duration = Duration::from_secs(3_600);
const PAST_THE_SLEEP_SECONDS: i64 = 7_200;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("step_set_tests_checkout", "SELECT 1", &[]);

/// How often a wake-up ran each statement, by its name.
type Statements = BTreeMap<String, usize>;

async fn harness() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_workflow(durable_spec(PARENT))
        .with_workflow(durable_spec(CHILD));
    let h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    h
}

/// Runs the due wake-up of `workflow` with `body`, and keeps its statement log.
async fn logged_turn<F>(
    h: &GraphTestHarness,
    workflow: &str,
    body: F,
) -> (DurableTurnOutcome, LogCapture)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let begun = h.begin_next_wake_up_of(workflow).await;
    let options = DurableRunOptions {
        wake_up_time_limit: LONG_WAKE_UP,
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let capture = LogCapture::new();
    let report = {
        let _capturing = capture.set_default();
        let pool = Arc::clone(&h.pool);
        Box::pin(run_durable_wake_up(
            pool,
            StatementLog::Info,
            &begun,
            &options,
            body,
        ))
        .await
        .expect("the wake-up")
    };
    assert_eq!(capture.events_past_bound(), 0, "the capture holds them all");
    (report.outcome, capture)
}

/// Runs the due wake-up of `workflow` with `body`, and counts its statements.
async fn counted_turn<F>(
    h: &GraphTestHarness,
    workflow: &str,
    body: F,
) -> (DurableTurnOutcome, Statements)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let (outcome, capture) = logged_turn(h, workflow, body).await;
    let mut statements = Statements::new();
    for event in capture.events() {
        if let Some(name) = event.field("statement") {
            *statements.entry(name.to_owned()).or_default() += 1;
        }
    }
    (outcome, statements)
}

/// The statements that no end batch runs.
fn beside_the_end_batches(mut statements: Statements) -> Statements {
    statements.retain(|name, _count| !name.starts_with("terminalization_"));
    statements
}

fn null() -> DurableBodyResult {
    DurableBodyResult::Completed(b"null".to_vec())
}

async fn starts_tasks(
    ctx: &mut DurableContext,
    count: usize,
) -> Result<Vec<DurableHandle>, DurableBodyError> {
    let mut steps = Vec::with_capacity(count);
    for _step in 0..count {
        let request = DurableTaskRequest::new(STEP_TASK, b"1".to_vec());
        steps.push(ctx.start_task(request).await?);
    }
    Ok(steps)
}

/// The code that starts `count` task steps and waits for all of them.
fn waits_for_tasks(
    count: usize,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let steps = starts_tasks(ctx, count).await?;
            let members: Vec<WaitMember> = steps.into_iter().map(WaitMember::Step).collect();
            let _answers = ctx.wait_all(&members, &[], WaitUntil::NoTimeBound).await?;
            Ok(null())
        })
    }
}

/// The code that starts `count` task steps, stops them after a sleep, and reads why
/// each of them ended after another sleep.
fn stops_tasks_between_two_sleeps(
    count: usize,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let steps = starts_tasks(ctx, count).await?;
            ctx.sleep(DurableSleepRequest::after(SLEEP)).await?;
            ctx.stop_steps(&steps).await?;
            ctx.sleep(DurableSleepRequest::after(SLEEP)).await?;
            for step in steps {
                let outcome = ctx.await_step(step)?;
                assert!(
                    matches!(
                        outcome,
                        DurableStepOutcome::Cancelled {
                            cancel_cause: Some(CancelCause::StoppedByWorkflowCode),
                            ..
                        }
                    ),
                    "got {outcome:?}"
                );
            }
            Ok(null())
        })
    }
}

/// The code that starts `count` child runs, each with `at_parent_end`, and waits
/// for all of them.
fn waits_for_children(
    count: usize,
    at_parent_end: ChildAtParentEnd,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let mut members = Vec::with_capacity(count);
            for _child in 0..count {
                let mut request = DurableChildRequest::new(CHILD, b"{}".to_vec());
                request.when_parent_ends = at_parent_end;
                members.push(WaitMember::Step(ctx.start_child(request).await?));
            }
            let answers = ctx.wait_all(&members, &[], WaitUntil::NoTimeBound).await?;
            assert!(
                matches!(&answers, WaitAllAnswer::AllEnded { members: ends } if ends.len() == count),
                "got {answers:?}"
            );
            Ok(null())
        })
    }
}

/// The code of a child that returns its own run id.
fn returns_its_run_id(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let own_id = format!("\"{}\"", ctx.workflow_run_id());
        Ok(DurableBodyResult::Completed(own_id.into_bytes()))
    })
}

/// Runs and ends the `count` task steps that wait.
async fn end_tasks(h: &GraphTestHarness, count: usize) {
    for _task in 0..count {
        let running = h.claim_and_begin_one_task().await.expect("a step task");
        let result = TaskHandlerOutcome::ok_json(&json!(1));
        h.finish_running_attempt(&running, result, None).await;
    }
}

async fn cancel(h: &GraphTestHarness, run: Uuid) {
    let action = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, action).await;
}

/// The steps of `run` in the order in which they ended: the places of the ends, and
/// the state of each step.
async fn ended_steps(h: &GraphTestHarness, run: Uuid) -> Vec<(i32, i16)> {
    h.db.client()
        .query(
            "SELECT ended_rank, state FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND ended_at IS NOT NULL ORDER BY ended_rank",
            &[&run],
        )
        .await
        .expect("read the ended steps")
        .iter()
        .map(|row| (row.get("ended_rank"), row.get("state")))
        .collect()
}

/// Asserts that the first `count` ends of `run` have the places from `first` on,
/// each once, and the state `state`.
fn assert_ends(ends: &[(i32, i16)], first: i32, count: usize, state: DurableStepState) {
    let expected: Vec<(i32, i16)> = (first..)
        .take(count)
        .map(|rank| (rank, state.to_db_code()))
        .collect();
    let from = usize::try_from(first).expect("a place from 1 on") - 1;
    assert_eq!(ends[from..from + count], expected);
}

#[tokio::test]
async fn the_ends_of_task_steps_run_the_same_statements_for_three_and_for_three_hundred() {
    let h = harness().await;
    let mut counts = Vec::new();
    for steps in STEPS {
        let run = h.start_graph(PARENT, 1, b"{}").await;
        let _started = counted_turn(&h, PARENT, waits_for_tasks(steps)).await;
        end_tasks(&h, steps).await;
        let (outcome, statements) = counted_turn(&h, PARENT, waits_for_tasks(steps)).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
        let ends = ended_steps(&h, run).await;
        assert_ends(&ends, 1, steps, DurableStepState::Succeeded);
        counts.push(statements);
    }
    assert_eq!(counts[1], counts[2]);
}

/// The first counted wake-up stops the steps. The second one replays them, so it
/// reads why each of them ended.
#[tokio::test]
async fn a_stop_and_the_replay_of_its_steps_run_the_same_statements_for_three_and_for_three_hundred(
) {
    let mut stops = Vec::new();
    let mut replays = Vec::new();
    for steps in STEPS {
        // The clock of the database moves on, so each round has a database of its own.
        let h = harness().await;
        let run = h.start_graph(PARENT, 1, b"{}").await;
        let code = || stops_tasks_between_two_sleeps(steps);
        let _started = counted_turn(&h, PARENT, code()).await;
        h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
        let (stopped, statements) = counted_turn(&h, PARENT, code()).await;
        assert!(
            matches!(stopped, DurableTurnOutcome::Suspend { .. }),
            "{stopped:?}"
        );
        // The first sleep ended before the steps.
        let ends = ended_steps(&h, run).await;
        assert_ends(&ends, 2, steps, DurableStepState::Cancelled);
        stops.push(beside_the_end_batches(statements));

        h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
        let (replayed, statements) = counted_turn(&h, PARENT, code()).await;
        assert!(
            matches!(replayed, DurableTurnOutcome::Completed { .. }),
            "{replayed:?}"
        );
        replays.push(statements);
    }
    assert_eq!((&stops[1], &replays[1]), (&stops[2], &replays[2]));
}

#[tokio::test]
async fn the_drain_of_an_ending_runs_the_same_statements_for_three_and_for_three_hundred_steps() {
    let h = harness().await;
    let mut counts = Vec::new();
    for steps in STEPS {
        let run = h.start_graph(PARENT, 1, b"{}").await;
        let _started = counted_turn(&h, PARENT, waits_for_tasks(steps)).await;
        cancel(&h, run).await;
        let (outcome, statements) = counted_turn(&h, PARENT, waits_for_tasks(steps)).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
            "{outcome:?}"
        );
        // The open wait ends before the steps.
        let ends = ended_steps(&h, run).await;
        assert_ends(&ends, 2, steps, DurableStepState::Cancelled);
        counts.push(beside_the_end_batches(statements));
    }
    assert_eq!(counts[1], counts[2]);
}

/// A wake-up reads the stored input of its run one time, for its body. The drain of
/// the ending reads the row of the run again, and it does not read the input.
#[tokio::test]
async fn the_drain_of_an_ending_reads_no_input_of_the_run() {
    let h = harness().await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    let _started = counted_turn(&h, PARENT, waits_for_tasks(3)).await;
    cancel(&h, run).await;
    let (outcome, capture) = logged_turn(&h, PARENT, waits_for_tasks(3)).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
        "{outcome:?}"
    );
    let reads_of = |statement: &str| -> Vec<bool> {
        capture
            .events()
            .into_iter()
            .filter(|event| event.field("statement") == Some(statement))
            .map(|event| event.message.contains(" input,"))
            .collect()
    };
    assert_eq!(reads_of("durable_load_run_row"), vec![true]);
    assert_eq!(reads_of("durable_drain_load_ending_run"), vec![false]);
}

/// The outcome of a child step is the output of its child run.
async fn assert_outputs_of_the_children(h: &GraphTestHarness, run: Uuid, count: usize) {
    let own_outputs: i64 =
        h.db.client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_steps s \
                 WHERE s.workflow_run_id = $1 AND s.kind = 4 AND s.state = 4 \
                   AND s.envelope = '\\x00'::bytea \
                       || convert_to('\"' || s.child_workflow_run_id::text || '\"', 'UTF8')",
                &[&run],
            )
            .await
            .expect("compare the outcomes with the children")
            .get(0);
    assert_eq!(usize::try_from(own_outputs), Ok(count));
}

#[tokio::test]
async fn the_ends_of_completed_children_run_the_same_statements_for_three_and_for_forty() {
    let h = harness().await;
    let mut counts = Vec::new();
    for children in CHILDREN {
        let run = h.start_graph(PARENT, 1, b"{}").await;
        let code = || waits_for_children(children, ChildAtParentEnd::Cancel);
        let _started = counted_turn(&h, PARENT, code()).await;
        for _child in 0..children {
            let ended = h.durable_turn_of(CHILD, returns_its_run_id).await;
            assert!(
                matches!(ended.outcome, DurableTurnOutcome::Completed { .. }),
                "{:?}",
                ended.outcome
            );
        }
        let (outcome, statements) = counted_turn(&h, PARENT, code()).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
        let ends = ended_steps(&h, run).await;
        assert_ends(&ends, 1, children, DurableStepState::Succeeded);
        assert_outputs_of_the_children(&h, run, children).await;
        counts.push(statements);
    }
    assert_eq!(counts[1], counts[2]);
}

/// The events of `run` of the kind `kind` that name a child step with its child: as
/// the data of the event for a kept child, and with the state after the change
/// for a step change.
async fn events_of_children(h: &GraphTestHarness, run: Uuid) -> (i64, i64) {
    let row =
        h.db.client()
            .query_one(
                "SELECT count(*) FILTER (WHERE e.kind = $2 AND e.data = uuid_send(s.child_workflow_run_id)), \
                        count(*) FILTER (WHERE e.kind = $3 AND e.code = 8) \
                 FROM perennial.perennial_workflow_run_events e \
                 JOIN perennial.perennial_workflow_run_steps s \
                   ON s.workflow_run_id = e.workflow_run_id AND s.step_seq = e.step_seq \
                 WHERE e.workflow_run_id = $1",
                &[
                    &run,
                    &WorkflowEventKind::ChildStepKeptRunning.to_db_code(),
                    &WorkflowEventKind::NonTaskStepChange.to_db_code(),
                ],
            )
            .await
            .expect("count the events of the children");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn the_release_of_children_runs_the_same_statements_for_three_and_for_forty() {
    let h = harness().await;
    let mut counts = Vec::new();
    for children in CHILDREN {
        let run = h.start_graph(PARENT, 1, b"{}").await;
        let code = || waits_for_children(children, ChildAtParentEnd::KeepRunning);
        let _started = counted_turn(&h, PARENT, code()).await;
        cancel(&h, run).await;
        let (outcome, statements) = counted_turn(&h, PARENT, code()).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
            "{outcome:?}"
        );
        let released = i64::try_from(children).expect("a small count");
        assert_eq!(events_of_children(&h, run).await, (released, released));
        counts.push(statements);
    }
    assert_eq!(counts[1], counts[2]);
}

/// The answer of [`write_step_ends_in`] for `ends` of `run`, in a transaction that is
/// rolled back.
async fn written_and_rolled_back(
    h: &GraphTestHarness,
    run: Uuid,
    ends: &[StepEnd],
) -> Result<(), BrokerError> {
    let deadline = test_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a pool connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    let scope = StepEventScope {
        events_leaf: "perennial_workflow_run_events",
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
        wake_up_generation: 1,
    };
    let leaves = StepEndLeaves {
        steps: "perennial_workflow_run_steps",
        runs: "perennial_workflow_runs",
    };
    let (log, at) = (StatementLog::Info, chrono::Utc::now());
    let written = write_step_ends_in(&mut tx, log, leaves, scope, ends, at, deadline).await;
    let _ended = tx.rollback(deadline).await;
    written
}

/// Only the wake-up that holds the claim of a run writes its step rows, so an end of
/// a step with no started row is a defect, never an end that nobody sees.
#[tokio::test]
async fn an_end_of_a_step_with_no_started_row_is_a_defect() {
    let h = harness().await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    for (kind, state, value) in [
        (
            DurableStepKind::QueuedTask,
            DurableStepState::Failed,
            StepEndValue::NotOnTheStepRow,
        ),
        // The run stands for a completed child here: its row is there, and the step is not.
        (
            DurableStepKind::ChildWorkflow,
            DurableStepState::Succeeded,
            StepEndValue::OutputOfChild(run),
        ),
    ] {
        let end = StepEnd {
            step_seq: 7,
            kind,
            task_run_id: None,
            state,
            ended_rank: 1,
            value,
        };
        let written = written_and_rolled_back(&h, run, &[end]).await;
        assert!(
            matches!(&written, Err(BrokerError::ReadContract(breach)) if breach.subject().contains("[7]")),
            "{kind:?}: {written:?}"
        );
    }
}

/// The output of a completed child is copied from its row. A child with no row is a
/// defect that names the child: its step never succeeds with a value that is made up.
#[tokio::test]
async fn a_completed_child_with_no_row_is_a_defect_that_names_the_child() {
    let h = harness().await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    let child = perennial_core_store::history::identity::uuid7::mint_task_id().expect("an id");
    let end = StepEnd {
        step_seq: 1,
        kind: DurableStepKind::ChildWorkflow,
        task_run_id: None,
        state: DurableStepState::Succeeded,
        ended_rank: 1,
        value: StepEndValue::OutputOfChild(child),
    };

    let written = written_and_rolled_back(&h, run, &[end]).await;

    assert!(
        matches!(&written, Err(BrokerError::ReadContract(breach)) if breach.subject().contains(&child.to_string())),
        "{written:?}"
    );
}

/// The large errors of a wake-up, and the bytes of each: one statement holds two of them.
const LARGE_ERRORS: usize = 5;
const LARGE_ERROR_BYTES: usize = 3 << 20;

/// The message of one statement holds 1 GiB at most, and the errors of the children that
/// one wake-up ends can be more than that together.
#[tokio::test]
async fn the_errors_of_ended_children_go_out_in_statements_of_bounded_bytes() {
    let h = harness().await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    let children = || waits_for_children(LARGE_ERRORS, ChildAtParentEnd::Cancel);
    let _started = counted_turn(&h, PARENT, children()).await;
    let error_code_id: i32 =
        h.db.client()
            .query_one(
                "SELECT min(error_code_id) FROM perennial.perennial_error_codes",
                &[],
            )
            .await
            .expect("an error code")
            .get(0);
    let failed = |step_seq| StepEnd {
        step_seq,
        kind: DurableStepKind::ChildWorkflow,
        task_run_id: None,
        state: DurableStepState::Failed,
        ended_rank: step_seq,
        value: StepEndValue::Error {
            error_code_id,
            envelope: vec![1; LARGE_ERROR_BYTES],
        },
    };
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let ends: Vec<StepEnd> = (1..).map(failed).take(LARGE_ERRORS).collect();
        written_and_rolled_back(&h, run, &ends)
            .await
            .expect("each child step was started");
    }
    let events = capture.events();
    let written = events
        .iter()
        .filter(|event| event.field("statement") == Some(END_STEP_ROWS));
    assert_eq!(written.count(), 3);
}

/// The runs of the tests that count the prepares of the statements of a queued
/// step: more than the connections of the pool of the harness.
const RUNS_OF_ONE_LEAF: usize = 20;

/// The update of the ended steps names the steps leaf of its run, and a
/// connection holds it prepared for the leaf. Many runs on one leaf prepare it
/// at least once and at most once for each connection of the pool: not once
/// for each wake-up.
#[tokio::test]
async fn the_update_of_the_ended_steps_is_prepared_once_for_a_connection_and_a_leaf() {
    let h = harness().await;
    for _run in 0..RUNS_OF_ONE_LEAF {
        let _run_id = h.start_graph(PARENT, 1, b"{}").await;
        let _started = counted_turn(&h, PARENT, waits_for_tasks(1)).await;
        end_tasks(&h, 1).await;
        let (outcome, statements) = counted_turn(&h, PARENT, waits_for_tasks(1)).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
        assert!(
            statements.contains_key(END_STEP_ROWS),
            "the wake-up wrote no end of a step: {statements:?}"
        );
    }
    let connections = h.pool.status().max_size;
    assert!(
        connections < RUNS_OF_ONE_LEAF,
        "the test has more runs than {connections} prepares can explain"
    );
    let prepared = h.pool.leaf_statements_prepared_of(END_STEP_ROWS);
    let most = u64::try_from(connections).expect("the size of the pool fits u64");
    assert!(
        (1..=most).contains(&prepared),
        "{prepared} prepares for {RUNS_OF_ONE_LEAF} runs on at most {connections} connections"
    );
}

/// The statements that the wake-ups of a run with a queued step send, and that a
/// connection holds prepared for the leaves of the run. The first wake-up stores the
/// step limit of the segment, looks for an accepted stop and writes the step: its row,
/// and one more open step on the run. The second wake-up writes the counters of the run
/// with the end of the step. Both read the steps of the segment. The insert of the task
/// run of the step names no leaf, so it is not one of them.
const HELD_STATEMENTS_OF_A_QUEUED_STEP: [&str; 6] = [
    "durable_phase1_store_segment_step_limit",
    "durable_frontier_read_stop_accepted",
    "durable_insert_queued_task_step",
    "durable_task_bump_open_steps",
    "durable_load_active_segment_steps",
    "durable_phase1_update_run_counters",
];

/// The wake-ups of many runs on one leaf, each run with one queued step, prepare
/// each held statement at least once and at most once for each connection of the
/// pool: not once for each run.
#[tokio::test]
async fn the_statements_of_a_queued_step_are_prepared_once_for_a_connection_and_a_leaf() {
    let h = harness().await;
    for _run in 0..RUNS_OF_ONE_LEAF {
        let _run_id = h.start_graph(PARENT, 1, b"{}").await;
        let _started = counted_turn(&h, PARENT, waits_for_tasks(1)).await;
        end_tasks(&h, 1).await;
        let (outcome, _statements) = counted_turn(&h, PARENT, waits_for_tasks(1)).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
    }
    let connections = h.pool.status().max_size;
    assert!(
        connections < RUNS_OF_ONE_LEAF,
        "the test has more runs than {connections} prepares can explain"
    );
    let most = u64::try_from(connections).expect("the size of the pool fits u64");
    for statement in HELD_STATEMENTS_OF_A_QUEUED_STEP {
        let prepared = h.pool.leaf_statements_prepared_of(statement);
        assert!(
            (1..=most).contains(&prepared),
            "{statement}: {prepared} prepares for {RUNS_OF_ONE_LEAF} runs on at most \
             {connections} connections"
        );
    }
}

/// A connection keeps the plan that the server made at the first use of a held
/// statement: perhaps for leaves with no row. The plan for any values of each held
/// statement of a queued step reads no leaf of the run as a whole.
#[tokio::test]
async fn the_kept_plans_of_the_statements_of_a_queued_step_read_no_leaf_as_a_whole() {
    let h = harness().await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    let [limit, stop, insert, bump, steps, counters] = HELD_STATEMENTS_OF_A_QUEUED_STEP;

    let (_waits, first) = logged_turn(&h, PARENT, waits_for_tasks(1)).await;
    end_tasks(&h, 1).await;
    let (_ended, second) = logged_turn(&h, PARENT, waits_for_tasks(1)).await;

    let mut texts = logged_texts_of(&first, &[limit, stop, insert, bump, steps]);
    texts.extend(logged_texts_of(&second, &[counters]));
    let client = h.db.connect().await;
    assert_no_whole_read_of_a_leaf_of_the_run(&client, run, &texts).await;
}

/// Checks that the plan of the update of the ended steps of `leaf`, for any
/// values and under the settings of a kept session, reads the leaf and never
/// reads the whole of it.
async fn assert_the_update_of_ended_steps_reads_no_whole_leaf(
    client: &tokio_postgres::Client,
    leaf: &str,
    state: &str,
) {
    let plan = plan_in_a_core_session(client, &end_step_rows_sql(leaf)).await;
    assert!(
        plan.iter().any(|line| line.contains(leaf)),
        "{state}: the plan does not name the leaf: {plan:#?}"
    );
    let whole: Vec<&str> = whole_relation_reads(&plan)
        .into_iter()
        .filter(|line| line.contains(leaf))
        .collect();
    assert!(
        whole.is_empty(),
        "{state}: the update of the ended steps reads a whole leaf {whole:?}: {plan:#?}"
    );
}

/// The count of the rows of the steps leaf `leaf`.
async fn steps_in(client: &tokio_postgres::Client, leaf: &str) -> i64 {
    client
        .query_one(&format!("SELECT count(*) FROM perennial.{leaf}"), &[])
        .await
        .expect("count the steps of the leaf")
        .get(0)
}

/// A connection holds the update of the ended steps prepared for a steps leaf,
/// and the server can keep the plan that it made for an empty leaf. The plan
/// for any values reads no leaf as a whole: an empty leaf with no statistics,
/// and a grown leaf with statistics.
///
/// The steps leaf of a run differs from the leaf of its row only in the name
/// of its table, and it is empty until the code of the run starts a step.
#[tokio::test]
async fn the_kept_plan_of_the_update_of_the_ended_steps_reads_no_leaf_as_a_whole() {
    let h = harness().await;
    let client = h.db.connect().await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    let leaf = h
        .run_leaf_of(run)
        .await
        .replace("perennial_workflow_runs", "perennial_workflow_run_steps");
    assert_eq!(steps_in(&client, &leaf).await, 0, "the run started no step");
    assert_the_update_of_ended_steps_reads_no_whole_leaf(&client, &leaf, "an empty leaf").await;

    let _started = counted_turn(&h, PARENT, waits_for_tasks(STEPS[2])).await;
    let grown = steps_in(&client, &leaf).await;
    assert!(grown > 0, "the wake-up wrote no step into {leaf}");
    client
        .batch_execute(&format!("ANALYZE perennial.{leaf}"))
        .await
        .expect("the statistics of the leaf");
    assert_the_update_of_ended_steps_reads_no_whole_leaf(
        &client,
        &leaf,
        "a grown leaf with statistics",
    )
    .await;
}
