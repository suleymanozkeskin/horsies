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

use super::step_ends::{write_step_ends_in, StepEnd};
use super::*;
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::error::BrokerError;
use crate::catalog::{CancelCause, EndingTaskPolicy, WorkflowEventKind};
use crate::db::{IsolationLevel, TypedStatement};
use crate::test_support::{test_deadline, LogCapture};
use crate::workflow_engine::durable::waits::{WaitAllAnswer, WaitMember, WaitUntil};
use crate::workflow_engine::graph_runtime::ChildAtParentEnd;
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use crate::workflow_engine::step_events::StepEventScope;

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

/// Runs the due wake-up of `workflow` with `body`, and counts its statements.
async fn counted_turn<F>(
    h: &GraphTestHarness,
    workflow: &str,
    body: F,
) -> (DurableTurnOutcome, Statements)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a>,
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
    let mut statements = Statements::new();
    for event in capture.events() {
        if let Some(name) = event.field("statement") {
            *statements.entry(name.to_owned()).or_default() += 1;
        }
    }
    (report.outcome, statements)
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
            "SELECT ended_rank, state FROM horsies.horsies_workflow_run_steps \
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

/// The outcome of a child step is the output of its child run.
async fn assert_outputs_of_the_children(h: &GraphTestHarness, run: Uuid, count: usize) {
    let own_outputs: i64 =
        h.db.client()
            .query_one(
                "SELECT count(*) FROM horsies.horsies_workflow_run_steps s \
                 JOIN horsies.horsies_workflow_run_step_outcomes o \
                   ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
                 WHERE s.workflow_run_id = $1 AND s.kind = 4 AND o.outcome_kind = 1 \
                   AND o.envelope = '\\x00'::bytea \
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
/// the data of the event for a released child, and with the state after the change
/// for a step change.
async fn events_of_children(h: &GraphTestHarness, run: Uuid) -> (i64, i64) {
    let row =
        h.db.client()
            .query_one(
                "SELECT count(*) FILTER (WHERE e.kind = $2 AND e.data = uuid_send(s.child_workflow_run_id)), \
                        count(*) FILTER (WHERE e.kind = $3 AND e.code = 8) \
                 FROM horsies.horsies_workflow_run_events e \
                 JOIN horsies.horsies_workflow_run_steps s \
                   ON s.workflow_run_id = e.workflow_run_id AND s.step_seq = e.step_seq \
                 WHERE e.workflow_run_id = $1",
                &[
                    &run,
                    &WorkflowEventKind::ReleasedChildStep.to_db_code(),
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

/// Only the wake-up that holds the claim of a run writes its step rows, so an end of
/// a step with no started row is a defect, never an end that nobody sees.
#[tokio::test]
async fn an_end_of_a_step_with_no_started_row_is_a_defect() {
    let h = harness().await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    let deadline = test_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a pool connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    let scope = StepEventScope {
        events_leaf: "horsies_workflow_run_events",
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
        wake_up_generation: 1,
    };
    let end = StepEnd {
        step_seq: 7,
        kind: DurableStepKind::QueuedTask,
        task_run_id: None,
        state: DurableStepState::Failed,
        ended_rank: 1,
    };
    let written = write_step_ends_in(
        &mut tx,
        StatementLog::Off,
        "horsies_workflow_run_steps",
        scope,
        &[end],
        chrono::Utc::now(),
        deadline,
    )
    .await;
    let _ended = tx.rollback(deadline).await;
    assert!(
        matches!(&written, Err(BrokerError::ReadContract(breach)) if breach.subject().contains("[7]")),
        "{written:?}"
    );
}
