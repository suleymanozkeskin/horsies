//! A wake-up, a call and a dry replay that find one leaf of their run gone.
//!
//! PostgreSQL aborts the transaction of a statement whose leaf is gone, and the
//! pool then refuses each later statement and the commit. So the transaction
//! rolls back, and the answer is the one of a run with no row:
//! - a turn whose phase 1 finds it answers that the run is absent, and runs no
//!   code of the function;
//! - a call that writes the end of the step before it writes nothing, and
//!   answers that the run is absent;
//! - a call that opens a wait, and the end of a wake-up that refuses a version
//!   move, write nothing, and answer that the run is absent;
//! - a dry replay answers that the run is gone.
//!
//! A statement that names another table too, or a function of the baseline that finds the
//! leaf gone, gives a failure. The entry of the engine reads then whether a leaf of the
//! run is gone, and else gives the failure.
//!
//! Each test drops one leaf from another session and runs the engine's
//! production path on PostgreSQL. [`drop_leaf`] checks that the leaf was there
//! and is gone.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::error::SqlState;
use tokio_postgres::Client;
use uuid::Uuid;

use super::lost_inline_end_tests::{leave_the_attempt, Cause};
use super::step_batch_tests::{batch, item};
use super::tests::DurableFixture;
use super::waits::{SignalArrival, WaitFirstAnswer, WaitMember, WaitUntil};
use super::*;
use crate::durable::child_cascade::ChildCommand;
use crate::durable::frontier::dry_replay::{
    dry_replay_run, DryReplayEnd, DryReplayInputs, NotReplayableKind,
};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::{durable_spec, send_test_signal};
use crate::durable_test_support::step_attempts::{
    flaky_inline_failure, long_wake_up, pass_a_minute, retry_in_a_minute, turn, turn_of,
};
use crate::host::hosted_steps::CodeAccess;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{TaskSendDeadline, TaskSendItem};
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::port_tests::dropped_leaf::{
    assert_no_read_of_the_leaves, drop_leaf, is_of_a_step_change_with_no_table,
    repeat_the_end_of_a_step, take_the_feed_table_away, RUNS,
};
use perennial_core_store::workflow_engine::signals::SignalMatchKey;

const STEPS: &str = "perennial_workflow_run_steps";
const OUTCOMES: &str = "perennial_workflow_run_step_outcomes";
const SIGNALS: &str = "perennial_workflow_run_signals";
const EVENTS: &str = "perennial_workflow_run_events";
const WAKE_UPS: &str = "perennial_workflow_run_wake_ups";
const TASK_RUNS: &str = "perennial_task_runs";
const SUPERSEDED_ATTEMPTS: &str = "perennial_task_run_superseded_attempts";
const TASK_RUN_ENDS: &str = "perennial_task_run_ends";
const PUBLISHED_VALUES: &str = "perennial_workflow_run_published_values";
const REPLIES: &str = "perennial_workflow_run_signal_replies";

/// The signal that a run waits for and replies to.
const APPROVAL: &str = "approval";

/// The durable function whose run moves to another version.
const MOVED: &str = "dur.moved";
/// The durable function whose run waits for a child run, and the one of the child.
const WAITS: &str = "dur.waits";
const WAITED_FOR: &str = "dur.waited_for";

const CANCEL: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::IncludeRunning,
};

/// The time of the sleep and of the linger window of these tests: longer than a
/// test runs.
const HOUR: Duration = Duration::from_secs(3_600);

/// The body of a wake-up and of a dry replay that must run no code of the
/// function.
fn runs_no_code(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { panic!("a run whose leaf is gone runs no code of its function") })
}

/// Begins the due wake-up of `run`, drops the leaf of `table`, and runs the
/// turn.
async fn turn_without_the_leaf(
    fx: &DurableFixture,
    run: Uuid,
    table: &str,
) -> Result<DurableTurnOutcome, BrokerError> {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    drop_leaf(fx.db.client(), run, table).await;
    let options = long_wake_up(fx);
    Box::pin(turn_of(fx, &begun, &options, runs_no_code)).await
}

/// Checks that the turn answered that the run is absent, and no broker error.
fn assert_run_absent(outcome: &Result<DurableTurnOutcome, BrokerError>) {
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::RunAbsent)),
        "the turn of a run whose leaf is gone: {outcome:?}"
    );
}

/// A run whose inline step has an attempt that its wake-up left in flight, with
/// the next wake-up due.
async fn run_with_a_lost_attempt(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    Box::pin(leave_the_attempt(
        fx,
        StepRetry::NoRetry,
        Cause::FailedDatabaseCall,
    ))
    .await;
    run
}

/// A run that waits for its step at most half a minute. A minute passed, so its next
/// wake-up is due.
async fn run_with_a_wait_whose_time_passed(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let waits = turn(fx, &long_wake_up(fx), |ctx| {
        Box::pin(async move {
            let step = ctx.start_task(echo()).await?;
            let half_a_minute = GraphTimerTarget::after_duration(Duration::from_secs(30));
            let until = WaitUntil::Bound(half_a_minute);
            let _answer = ctx.wait_all(&[WaitMember::Step(step)], &[], until).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(
            waits,
            Ok(DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            })
        ),
        "the function waits until a time: {waits:?}"
    );
    pass_a_minute(fx).await;
    run
}

/// A run that waits for its child run, which ended with the end of `child`. The next
/// wake-up of the run is due.
async fn run_with_an_ended_child(
    fx: &DurableFixture,
    child: for<'a> fn(&'a mut DurableContext) -> DurableBodyFuture<'a>,
) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let options = long_wake_up(fx);
    let waits = turn(fx, &options, |ctx| {
        Box::pin(async move {
            let child = DurableChildRequest::new("dur.child", b"{}".to_vec());
            let _ended = ctx.run_child(child).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "the function waits for its child: {waits:?}"
    );
    let begun = fx.claim_and_begin(fx.child_route_id, fx.child_vid).await;
    let ended = Box::pin(turn_of(fx, &begun, &options, child)).await;
    assert!(
        matches!(
            ended,
            Ok(DurableTurnOutcome::Completed { .. } | DurableTurnOutcome::Failed { .. })
        ),
        "the child ends: {ended:?}"
    );
    run
}

/// A run with two queued steps: its code stopped the first one, and waits for the second
/// one.
async fn run_with_a_stopped_step(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let waits = turn(fx, &long_wake_up(fx), |ctx| {
        Box::pin(async move {
            let stopped = ctx.start_task(echo()).await?;
            let open = ctx.start_task(echo()).await?;
            ctx.stop_steps(&[stopped]).await?;
            let ended = ctx.await_step(stopped)?;
            assert!(
                matches!(ended, DurableStepOutcome::Cancelled { .. }),
                "the stopped step: {ended:?}"
            );
            let _open = ctx.await_step(open)?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "the function waits for its open step: {waits:?}"
    );
    run
}

/// A harness with a run of [`WAITS`] that waits for its child run of [`WAITED_FOR`]. The
/// child has not begun, and `at_parent_end` says what it does at the end of the run.
async fn harness_with_a_run_that_waits_for_its_child_of(
    at_parent_end: ChildAtParentEnd,
) -> (GraphTestHarness, Uuid) {
    let config = HarnessConfig::default()
        .with_workflow(durable_spec(WAITS))
        .with_workflow(durable_spec(WAITED_FOR));
    let h = GraphTestHarness::new(config).await;
    let run = h.start_graph(WAITS, 1, b"{}").await;
    let waits = h
        .durable_turn_of(WAITS, move |ctx| {
            Box::pin(async move {
                let mut child = DurableChildRequest::new(WAITED_FOR, b"{}".to_vec());
                child.when_parent_ends = at_parent_end;
                let _ended = ctx.run_child(child).await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        })
        .await;
    assert!(
        matches!(waits.outcome, DurableTurnOutcome::Suspend { .. }),
        "the function waits for its child: {:?}",
        waits.outcome
    );
    (h, run)
}

// ---------------------------------------------------------------------------
// Phase 1 of a turn
// ---------------------------------------------------------------------------

/// The leaf of the run row is gone: `durable_load_run_row`, the first statement
/// of phase 1 on a leaf, meets it.
#[tokio::test]
async fn a_turn_whose_run_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    let outcome = turn_without_the_leaf(&fx, run, RUNS).await;

    assert_run_absent(&outcome);
}

/// The leaf of the steps is gone: `durable_waits_load_open_wait` meets it. It is
/// the first statement of phase 1 that names this leaf, before
/// `durable_load_active_segment_steps`. After it the transaction holds the leaf,
/// so no drop can come between the two.
#[tokio::test]
async fn a_turn_whose_steps_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    let outcome = turn_without_the_leaf(&fx, run, STEPS).await;

    assert_run_absent(&outcome);
}

/// The time of the open wait of the run has passed, so the wake-up looks at the wait
/// before phase 1, in autocommit. The leaf of the steps is gone:
/// `durable_waits_load_open_wait` meets it there, and phase 1 does not run. The look gives
/// the answer itself, with no read of the leaves after it.
#[tokio::test]
async fn a_look_before_phase_one_whose_steps_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_wait_whose_time_passed(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, STEPS).await;

    assert_run_absent(&outcome);
    assert_no_read_of_the_leaves(&fx.pool);
}

/// The time of the open wait of the run has passed, and phase 1 answers the wait. The
/// outcome of the wait (`durable_waits_insert_outcome`) has no leaf: the wait gets no
/// answer.
#[tokio::test]
async fn a_wait_whose_time_passed_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_wait_whose_time_passed(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, OUTCOMES).await;

    assert_run_absent(&outcome);
}

/// The open wait of the run takes a signal too, and its step ended. Phase 1 looks for
/// the oldest signal of the wait (`signals_read_oldest_of_members`), whose leaf is gone:
/// the step does not answer the wait.
#[tokio::test]
async fn a_wait_for_a_signal_with_no_signals_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let waits = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let step = ctx.start_task(echo()).await?;
            let approval = WaitMember::Signal(SignalArrival::Declared {
                name: "approval".to_owned(),
                match_key: SignalMatchKey::NoKey,
            });
            let members = [WaitMember::Step(step), approval];
            // A wait with a signal member needs a time bound.
            let until = WaitUntil::Bound(GraphTimerTarget::after_duration(HOUR));
            let _answer = ctx.wait_first(&members, until).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "the function waits for its step or for the signal: {waits:?}"
    );
    let _task_run = fx.complete_one_queued_task(b"1").await;

    let outcome = turn_without_the_leaf(&fx, run, SIGNALS).await;

    assert_run_absent(&outcome);
}

/// The child run of the run completed. Phase 1 copies its output to the step
/// (`durable_phase1_mirror_completed_children`), whose outcomes have no leaf.
#[tokio::test]
async fn a_completed_child_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_an_ended_child(&fx, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
    })
    .await;

    let outcome = turn_without_the_leaf(&fx, run, OUTCOMES).await;

    assert_run_absent(&outcome);
}

/// The child run of the run failed. Phase 1 stores its failure as the outcome of the
/// step (`durable_phase1_insert_child_failed_outcome`), whose leaf is gone.
#[tokio::test]
async fn a_failed_child_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_an_ended_child(&fx, |_ctx| {
        Box::pin(async move {
            Ok(DurableBodyResult::Failed {
                error_code: "APP_DECLARED_ERR".to_owned(),
                error_message: None,
                error_data: None,
            })
        })
    })
    .await;

    let outcome = turn_without_the_leaf(&fx, run, OUTCOMES).await;

    assert_run_absent(&outcome);
}

/// An inline step of the run waits for its next attempt, so the replay of the
/// body needs the values of its steps, and the signals that its waits took. The leaf of
/// the signals is gone: `durable_load_segment_values_on_step_rows` meets it.
#[tokio::test]
async fn a_turn_whose_signals_leaf_is_gone_at_its_replay_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let waits = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: retry_in_a_minute(),
                ..InlineStepConfig::default()
            };
            let _step = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], |_input| async {
                    Err(flaky_inline_failure())
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(
            waits,
            Ok(DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            })
        ),
        "the function waits for the next attempt: {waits:?}"
    );
    pass_a_minute(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, SIGNALS).await;

    assert_run_absent(&outcome);
}

/// The child run of the run was cancelled, and stores no error. Its cause is in its
/// events, whose leaf is gone: `end_hooks_resolve_ending_event` meets it. The step of
/// the child does not fail with no cause. That read gives the answer itself, with no read
/// of the leaves after the rollback.
#[tokio::test]
async fn a_cancelled_child_with_no_events_leaf_answers_that_the_run_is_absent() {
    let (h, run) = harness_with_a_run_that_waits_for_its_child_of(ChildAtParentEnd::Cancel).await;
    let children = "SELECT id FROM perennial.perennial_workflow_runs \
                    WHERE parent_workflow_run_id = $1";
    let child = h.db.client().query_one(children, &[&run]).await;
    let child: Uuid = child.expect("the one child of the run").get(0);
    h.command_applies(child, CANCEL).await;
    let cancelled = h.durable_turn_of(WAITED_FOR, runs_no_code).await;
    assert!(
        matches!(cancelled.outcome, DurableTurnOutcome::Cancelled { .. }),
        "the child ends cancelled: {:?}",
        cancelled.outcome
    );

    let outcome = turn_on_the_harness_without_events(&h, run).await;

    assert_run_absent(&outcome);
    assert_no_read_of_the_leaves(&h.pool);
    h.teardown().await;
}

/// The code of the run stopped a step, and another step ended. The replay of the body
/// needs the cause of the stopped one (`cancel_causes_read_task_run_stoppers`), which is
/// in the end of its task run. The leaf of the task run ends is gone.
#[tokio::test]
async fn a_stopped_step_with_no_task_run_ends_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_stopped_step(&fx).await;
    let _task_run = fx.complete_one_queued_task(b"1").await;

    let outcome = turn_without_the_leaf(&fx, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
}

/// The wake-up before left an inline attempt in flight, and the leaf of its
/// record is gone: `durable_inline_recover_read_wake_up` meets it. The run is
/// absent, and the attempt is no defect of the record.
#[tokio::test]
async fn a_turn_whose_wake_ups_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_lost_attempt(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, WAKE_UPS).await;

    assert_run_absent(&outcome);
}

/// The wake-up before left an inline attempt in flight, and the leaf of its task
/// run is gone: `durable_inline_recover_read_task` meets it, after the read of
/// the wake-up record.
#[tokio::test]
async fn a_turn_whose_task_runs_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_lost_attempt(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, TASK_RUNS).await;

    assert_run_absent(&outcome);
}

/// The wake-up before left an inline attempt in flight, and the leaf of the
/// superseded attempts is gone: `durable_inline_recover_count_sup` meets it. The
/// lost attempt gets no number and no end.
#[tokio::test]
async fn a_turn_whose_superseded_attempts_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_lost_attempt(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, SUPERSEDED_ATTEMPTS).await;

    assert_run_absent(&outcome);
}

/// The wake-up before left an inline attempt in flight, and the leaf of the task run
/// ends is gone. The end statement (`terminalization_call_end_direct_step_task_batch`)
/// inserts into the partitioned table, which has no partition for the row: SQLSTATE
/// 23514, and not 42P01. The lost attempt gets no end.
#[tokio::test]
async fn a_turn_whose_task_run_ends_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_lost_attempt(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
}

/// The wake-up before left an inline attempt in flight, whose end fails its step. The
/// outcome of the step (`durable_inline_recover_insert_outcome`) has no leaf: the lost
/// attempt gets no end.
#[tokio::test]
async fn a_lost_attempt_whose_step_has_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_lost_attempt(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, OUTCOMES).await;

    assert_run_absent(&outcome);
}

// ---------------------------------------------------------------------------
// The leaf of the events: the writes, which name the table of the feed groups too
// ---------------------------------------------------------------------------

/// The time of an open wait passed, and phase 1 answers it. The event of the end of its
/// step (`step_events_record_step_changes`) has no leaf.
#[tokio::test]
async fn a_wait_whose_time_passed_with_no_events_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_wait_whose_time_passed(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, EVENTS).await;

    assert_run_absent(&outcome);
}

/// The end of the step is in the inbox two times. Phase 1 drops the second one with an
/// event (`durable_insert_workflow_event_with_feed`), which has no leaf.
#[tokio::test]
async fn a_repeated_step_end_with_no_events_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let waits = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let _step = ctx.run_task(echo()).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "the function waits for its step: {waits:?}"
    );
    let _task_run = fx.complete_one_queued_task(b"1").await;
    repeat_the_end_of_a_step(fx.db.client(), run, 1).await;

    let outcome = turn_without_the_leaf(&fx, run, EVENTS).await;

    assert_run_absent(&outcome);
}

/// Begins the due wake-up of `run`, a run of [`WAITS`], drops its leaf of the events, and
/// runs the turn.
async fn turn_on_the_harness_without_events(
    h: &GraphTestHarness,
    run: Uuid,
) -> Result<DurableTurnOutcome, BrokerError> {
    let begun = h.begin_next_wake_up_of(WAITS).await;
    drop_leaf(h.db.client(), run, EVENTS).await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let pool = Arc::clone(&h.pool);
    let wake_up = run_durable_wake_up(pool, StatementLog::Off, &begun, &options, runs_no_code);
    Box::pin(wake_up).await.map(|report| report.outcome)
}

/// The parent of the run paused it. Phase 1 applies the pause, and its event
/// (`durable_insert_workflow_event_with_feed`) has no leaf.
#[tokio::test]
async fn a_pause_by_the_parent_with_no_events_leaf_answers_that_the_run_is_absent() {
    let (h, run) = harness_with_a_run_that_waits_for_its_child_of(ChildAtParentEnd::Cancel).await;
    h.deliver_from_a_parent(run, ChildCommand::Pause).await;

    let outcome = turn_on_the_harness_without_events(&h, run).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The run was cancelled, and its child goes on. The drain releases the step of the child
/// with events that have no leaf (`step_events_record_step_changes`, and
/// `step_events_record_released_children` after it).
#[tokio::test]
async fn a_released_child_with_no_events_leaf_answers_that_the_run_is_absent() {
    let (h, run) =
        harness_with_a_run_that_waits_for_its_child_of(ChildAtParentEnd::KeepRunning).await;
    h.command_applies(run, CANCEL).await;

    let outcome = turn_on_the_harness_without_events(&h, run).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The leaf of the events is dropped while the body runs. The start of a sleep writes an
/// event in the transaction of its call (`step_events_record_step_changes`), and the turn
/// answers that the run is absent.
#[tokio::test]
async fn a_call_whose_event_has_no_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            drop_leaf(&dropper, run, EVENTS).await;
            ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// Every leaf of the run is there, and the table of the feed groups is missing. The event
/// of the sleep meets the same SQLSTATE as with no leaf of the events, and the turn gives
/// the failure of the statement: the run is not absent.
#[tokio::test]
async fn a_call_with_no_feed_table_gives_the_failure_of_its_statement() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let other = fx.db.connect().await;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            take_the_feed_table_away(&other).await;
            ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert!(
        matches!(&outcome, Err(error) if is_of_a_step_change_with_no_table(error)),
        "the turn of a run whose leaves are all there: {outcome:?}"
    );
}

/// The function fails while its step is open, so its return moves the run to its ending.
/// `perennial_enter_workflow_ending` looks for the leaf of the events, and raises an
/// exception of its own when it is gone.
#[tokio::test]
async fn a_return_with_an_open_step_and_no_events_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let _open = ctx.start_task(echo()).await?;
            drop_leaf(&dropper, run, EVENTS).await;
            Ok(DurableBodyResult::Failed {
                error_code: "APP_DECLARED_ERR".to_owned(),
                error_message: None,
                error_data: None,
            })
        })
    })
    .await;

    assert_run_absent(&outcome);
}

// ---------------------------------------------------------------------------
// The end of a step that the body saw and that is not written yet
// ---------------------------------------------------------------------------

/// What the body does after the end of its first step.
#[derive(Debug, Clone, Copy)]
enum NextCall {
    /// It writes the pending end in a transaction of its own before it.
    Sleep,
    /// It writes the pending end in its own transaction.
    StartTask,
    /// The body returns with no other call, and the end of the turn writes the pending
    /// end in a transaction of its own.
    Return,
}

fn echo() -> DurableTaskRequest {
    DurableTaskRequest::new("work.echo", b"1".to_vec())
}

/// The options of a turn of a wake-up that lingers, after `steps_before`
/// recorded steps. Only a turn after the first one lets an end wait.
fn lingering(fx: &DurableFixture, steps_before: i32) -> DurableRunOptions {
    DurableRunOptions {
        linger: LingerWindow::open_for(HOUR),
        steps_recorded_before: steps_before,
        ..long_wake_up(fx)
    }
}

/// How many items the inbox of `run` holds.
async fn inbox_items(client: &Client, run: Uuid) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the inbox items")
        .get(0)
}

/// The body reads the end of its queued step, which is not written yet. Then the
/// leaf of `table` is dropped, and the body does `next`: it gives the error of a call on.
/// Gives the end of that turn.
///
/// Checks that a sleep itself answers that the run is absent: the entry of the engine reads
/// the leaves too after a failure, and can give the same end without that answer.
async fn turn_of_a_call_after_an_unwritten_end(
    next: NextCall,
    table: &'static str,
) -> Result<DurableTurnOutcome, BrokerError> {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let first = Box::pin(turn_of(&fx, &begun, &lingering(&fx, 0), |ctx| {
        Box::pin(async move {
            let _step = ctx.run_task(echo()).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    }))
    .await;
    assert!(
        matches!(first, Ok(DurableTurnOutcome::Lingering { .. })),
        "the wake-up lingers at its step: {first:?}"
    );
    let _task_run = fx.complete_one_queued_task(b"1").await;

    let dropper = fx.db.connect().await;
    let options = lingering(&fx, 1);
    let call_found_no_run = Arc::new(AtomicBool::new(false));
    let found_no_run = Arc::clone(&call_found_no_run);
    let outcome = Box::pin(turn_of(&fx, &begun, &options, move |ctx| {
        Box::pin(async move {
            let ended = ctx.run_task(echo()).await?;
            assert_eq!(ended, DurableStepOutcome::Succeeded(b"1".to_vec()));
            let unwritten = inbox_items(&dropper, run).await;
            assert_eq!(unwritten, 1, "the end of the step is not written yet");
            drop_leaf(&dropper, run, table).await;
            let called = match next {
                NextCall::Sleep => ctx.sleep(DurableSleepRequest::after(HOUR)).await,
                NextCall::StartTask => ctx.start_task(echo()).await.map(|_step| ()),
                NextCall::Return => return Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec())),
            };
            match called {
                Ok(()) => panic!("{next:?} of a run whose leaf is gone went through"),
                Err(refused) => {
                    let absent = matches!(refused, DurableBodyError::RunAbsent);
                    found_no_run.store(absent, Ordering::SeqCst);
                    Err(refused)
                }
            }
        })
    }))
    .await;
    match next {
        NextCall::Sleep => assert!(
            call_found_no_run.load(Ordering::SeqCst),
            "the sleep itself answers that the run is absent"
        ),
        NextCall::StartTask | NextCall::Return => {}
    }
    outcome
}

/// The transaction that a sleep opens for the pending end meets the missing leaf
/// at `durable_load_run_row`. It writes nothing and rolls back, and the sleep
/// answers that the run is absent.
#[tokio::test]
async fn a_pending_end_of_a_run_whose_leaf_is_gone_writes_nothing_before_the_call() {
    let outcome = turn_of_a_call_after_an_unwritten_end(NextCall::Sleep, RUNS).await;

    assert_run_absent(&outcome);
}

/// The leaf of the run is there, and the leaf of its steps is gone. The transaction
/// that a sleep opens for the pending end meets it at `durable_end_step_rows`, after
/// it deleted the item of the inbox. It rolls back, and the sleep answers that the
/// run is absent.
#[tokio::test]
async fn a_pending_end_of_a_run_whose_steps_leaf_is_gone_writes_nothing_before_the_call() {
    let outcome = turn_of_a_call_after_an_unwritten_end(NextCall::Sleep, STEPS).await;

    assert_run_absent(&outcome);
}

/// The body returns while the end of its step is not written, and the leaf of the steps
/// is gone. The end of the turn writes the pending end before the end of the run, and
/// meets the missing leaf at `durable_end_step_rows`.
#[tokio::test]
async fn a_return_before_the_pending_end_of_a_run_whose_steps_leaf_is_gone_ends_the_turn_absent() {
    let outcome = turn_of_a_call_after_an_unwritten_end(NextCall::Return, STEPS).await;

    assert_run_absent(&outcome);
}

/// The transaction of the start of a queued step writes the pending end first,
/// and meets the missing leaf at `durable_load_run_row`. The start gets no
/// transaction, and answers that the run is absent.
#[tokio::test]
async fn a_call_that_writes_the_pending_end_of_a_run_whose_leaf_is_gone_begins_no_transaction() {
    let outcome = turn_of_a_call_after_an_unwritten_end(NextCall::StartTask, RUNS).await;

    assert_run_absent(&outcome);
}

/// The leaf of the run is there, and the leaf of its steps is gone. The transaction
/// of the start of a queued step meets it at `durable_end_step_rows`, when it writes
/// the pending end. The start gets no transaction, and gives the failure of that write.
/// The entry of the engine reads that the leaf is gone.
#[tokio::test]
async fn a_call_that_writes_the_pending_end_of_a_run_whose_steps_leaf_is_gone_begins_nothing() {
    let outcome = turn_of_a_call_after_an_unwritten_end(NextCall::StartTask, STEPS).await;

    assert_run_absent(&outcome);
}

// ---------------------------------------------------------------------------
// The fence of a wait, and the refusal of a version move
// ---------------------------------------------------------------------------

/// The body starts a step, and then the leaf of the run is dropped. The
/// transaction that opens the wait meets the missing leaf at its fence
/// (`durable_load_run_row`), and the call answers that the run is absent.
#[tokio::test]
async fn a_wait_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let step = ctx.start_task(echo()).await?;
            drop_leaf(&dropper, run, RUNS).await;
            let members = [WaitMember::Step(step)];
            match ctx.wait_all(&members, &[], WaitUntil::NoTimeBound).await {
                Ok(answer) => panic!("a wait of a run whose leaf is gone answered {answer:?}"),
                Err(refused) => Err(refused),
            }
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The body starts a step, and then the leaf of the outcomes is dropped. The time of the
/// wait passed already, so the transaction that opens the wait answers it too. It meets
/// the missing leaf at `durable_waits_insert_outcome`, and the call answers that the run
/// is absent.
#[tokio::test]
async fn a_wait_that_its_call_answers_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;
    let passed = chrono::Utc::now() - chrono::TimeDelta::minutes(5);

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let step = ctx.start_task(echo()).await?;
            drop_leaf(&dropper, run, OUTCOMES).await;
            let members = [WaitMember::Step(step)];
            let until = WaitUntil::Bound(GraphTimerTarget::until(passed));
            match ctx.wait_all(&members, &[], until).await {
                Ok(answer) => panic!("a wait of a run whose leaf is gone answered {answer:?}"),
                Err(refused) => Err(refused),
            }
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// A harness with a run of version 1 of [`MOVED`], which has a version 2 too.
async fn harness_with_two_versions() -> (GraphTestHarness, Uuid) {
    let version = |version: i16| WorkflowSpecConfig {
        version,
        ..durable_spec(MOVED)
    };
    let config = HarnessConfig::default()
        .with_workflow(version(1))
        .with_workflow(version(2));
    let h = GraphTestHarness::new(config).await;
    let run = h.start_graph(MOVED, 1, b"{}").await;
    (h, run)
}

/// A run of [`MOVED`] whose version 1 recorded one call, and whose move to version 2 is
/// pending.
async fn harness_with_a_pending_move() -> (GraphTestHarness, Uuid) {
    let (h, run) = harness_with_two_versions().await;
    let recorded = h
        .durable_turn_of(MOVED, |ctx| {
            Box::pin(async move {
                let _now = ctx.now().await?;
                Ok(DurableBodyResult::Yield)
            })
        })
        .await;
    assert!(
        matches!(recorded.outcome, DurableTurnOutcome::Yield { .. }),
        "the code of version 1 records one call: {:?}",
        recorded.outcome
    );
    let to_version_2 = WorkflowRunCommandAction::MoveToVersion { version: 2 };
    let moved = h.command(run, to_version_2).await;
    assert!(moved.is_ok(), "the move is recorded: {moved:?}");
    (h, run)
}

/// The code of version 2 differs from the recorded call, so the wake-up refuses the move,
/// after the leaf of `table` is dropped. Gives the end of that turn.
async fn refused_move_without(table: &'static str) -> DurableTurnOutcome {
    let (h, run) = harness_with_a_pending_move().await;
    let dropper = h.db.connect().await;
    let replay = h
        .durable_turn_of(MOVED, move |ctx| {
            Box::pin(async move {
                drop_leaf(&dropper, run, table).await;
                let another_call = DurableTaskRequest::new("t.a", b"1".to_vec());
                match ctx.start_task(another_call).await {
                    Ok(_step) => panic!("the start of a step replays the read of the time"),
                    Err(refused @ DurableBodyError::VersionMoveRefused(_)) => Err(refused),
                    Err(other) => panic!("the replay does not refuse the move: {other:?}"),
                }
            })
        })
        .await;

    h.teardown().await;
    replay.outcome
}

/// The leaf of the run is dropped before the wake-up refuses the move. The transaction
/// of the refusal meets the missing leaf at its fence, and the wake-up answers
/// that the run is absent, and not that it refused the move.
#[tokio::test]
async fn a_refused_move_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    assert_eq!(
        refused_move_without(RUNS).await,
        DurableTurnOutcome::RunAbsent
    );
}

/// The event of the refusal (`version_move_insert_event`) has no leaf.
#[tokio::test]
async fn a_refused_move_with_no_events_leaf_answers_that_the_run_is_absent() {
    assert_eq!(
        refused_move_without(EVENTS).await,
        DurableTurnOutcome::RunAbsent
    );
}

/// The code of version 2 replays the recorded call and starts new work, so the run moves
/// before that work. The event of the move (`version_move_insert_event`) has no leaf.
#[tokio::test]
async fn a_move_with_no_events_leaf_answers_that_the_run_is_absent() {
    let (h, run) = harness_with_a_pending_move().await;
    let dropper = h.db.connect().await;

    let replay = h
        .durable_turn_of(MOVED, move |ctx| {
            Box::pin(async move {
                drop_leaf(&dropper, run, EVENTS).await;
                let _now = ctx.now().await?;
                ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
                Ok(DurableBodyResult::Yield)
            })
        })
        .await;

    assert_eq!(replay.outcome, DurableTurnOutcome::RunAbsent);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The statements with no answer of their own: the entry of the engine gives it
// ---------------------------------------------------------------------------

/// Starts a run and gives it one turn. Its body drops the leaves of `tables`, and then
/// does `calls`. Gives the end of that turn.
async fn turn_of_calls_without<F>(
    tables: &'static [&'static str],
    calls: F,
) -> Result<DurableTurnOutcome, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send + 'static,
{
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;
    let options = long_wake_up(&fx);
    Box::pin(turn(&fx, &options, move |ctx| {
        Box::pin(async move {
            for table in tables {
                drop_leaf(&dropper, run, table).await;
            }
            calls(ctx).await
        })
    }))
    .await
}

/// The end of a body with no more work.
fn completed() -> DurableBodyResult {
    DurableBodyResult::Completed(b"\"ok\"".to_vec())
}

/// The run ends with no open step. `perennial_end_workflow_run` raises an exception for the
/// missing leaf of the events.
#[tokio::test]
async fn the_end_of_a_run_with_no_events_leaf_answers_that_the_run_is_absent() {
    let outcome =
        turn_of_calls_without(&[EVENTS], |_ctx| Box::pin(async move { Ok(completed()) })).await;

    assert_run_absent(&outcome);
}

/// As the test before it, for the leaf of the wake-up records.
#[tokio::test]
async fn the_end_of_a_run_with_no_wake_ups_leaf_answers_that_the_run_is_absent() {
    let outcome =
        turn_of_calls_without(&[WAKE_UPS], |_ctx| Box::pin(async move { Ok(completed()) })).await;

    assert_run_absent(&outcome);
}

/// The attempt of an inline step ended, and its end (`durable_inline_end_success`) names
/// the leaf of the outcomes, which is gone.
#[tokio::test]
async fn an_inline_step_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[OUTCOMES], |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let _ended = ctx
                .inline_step(
                    "work.inline",
                    b"1".to_vec(),
                    config,
                    &[],
                    |input| async move { Ok(input) },
                )
                .await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The record of a value (`durable_insert_recorded_value_outcome`) has no leaf of the
/// outcomes.
#[tokio::test]
async fn a_recorded_value_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[OUTCOMES], |ctx| {
        Box::pin(async move {
            let _value = ctx.record(|| b"1".to_vec()).await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// A deadline that passed: a step with it fails at its start.
fn passed_deadline() -> Option<TaskSendDeadline> {
    Some(TaskSendDeadline::At {
        instant: chrono::Utc::now() - chrono::TimeDelta::minutes(5),
        scope: DeadlineScope::BeforeFirstAttempt,
    })
}

/// The step fails at its start. Its outcome (`durable_insert_failed_step_outcome`) has no
/// leaf.
#[tokio::test]
async fn a_step_that_fails_at_its_start_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[OUTCOMES], |ctx| {
        Box::pin(async move {
            let mut late = echo();
            late.deadline = passed_deadline();
            let _step = ctx.start_task(late).await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The steps of one call fail at their start. Their outcomes
/// (`durable_batch_insert_refused_outcomes`) have no leaf.
#[tokio::test]
async fn a_batch_that_fails_at_its_start_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[OUTCOMES], |ctx| {
        Box::pin(async move {
            let mut late = item(b"1");
            late.deadline = passed_deadline();
            let _steps = ctx.start_tasks(batch(vec![late], 0)).await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The outcome of a publish step (`durable_insert_publish_outcome`) has no leaf.
#[tokio::test]
async fn a_publish_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[OUTCOMES], publishes_a_status).await;

    assert_run_absent(&outcome);
}

/// The published value (`durable_upsert_published_value`) has no leaf.
#[tokio::test]
async fn a_publish_with_no_published_values_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[PUBLISHED_VALUES], publishes_a_status).await;

    assert_run_absent(&outcome);
}

fn publishes_a_status(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"1").await?;
        Ok(completed())
    })
}

/// The run goes on in a new segment on another version. The event of that move
/// (`durable_insert_workflow_event_with_feed`) has no leaf.
#[tokio::test]
async fn a_new_segment_with_no_events_leaf_answers_that_the_run_is_absent() {
    let (h, run) = harness_with_two_versions().await;
    let dropper = h.db.connect().await;

    let turn = h
        .durable_turn_of(MOVED, move |ctx| {
            Box::pin(async move {
                drop_leaf(&dropper, run, EVENTS).await;
                ctx.new_segment(b"{}".to_vec(), Some(2))
            })
        })
        .await;

    assert_eq!(turn.outcome, DurableTurnOutcome::RunAbsent);
    h.teardown().await;
}

/// A new segment on the same version writes no event. `perennial_release_wake_up` raises an
/// exception for the missing leaf of the wake-up records, in the transaction of the engine.
#[tokio::test]
async fn a_new_segment_with_no_wake_ups_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[WAKE_UPS], |ctx| {
        Box::pin(async move { ctx.new_segment(b"{}".to_vec(), None) })
    })
    .await;

    assert_run_absent(&outcome);
}

/// A sleep of no length is an invalid call, which quarantines the run.
/// `perennial_quarantine_workflow_run` raises an exception for the missing leaf of the
/// wake-up records.
#[tokio::test]
async fn a_quarantine_with_no_wake_ups_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[WAKE_UPS], |ctx| {
        Box::pin(async move {
            ctx.sleep(DurableSleepRequest::after(Duration::ZERO))
                .await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The outcome of a recorded call (`durable_recorded_call_insert_outcome`) has no leaf.
#[tokio::test]
async fn a_recorded_send_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;
    let task_class = fx.task_rc_id;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            drop_leaf(&dropper, run, OUTCOMES).await;
            let sent = TaskSendItem::new("work.echo", task_class, b"1".to_vec());
            let _sent = ctx.send(sent).await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The outcome of a database step (`durable_db_step_insert_outcome`) has no leaf.
#[tokio::test]
async fn a_database_step_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").expect("a database name"),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            drop_leaf(&dropper, run, OUTCOMES).await;
            let config = DatabaseStepConfig::default();
            let _ended = ctx
                .database_step(&target, "work.db", b"{}".to_vec(), config, &[], |_db_tx| {
                    Box::pin(async move { Ok(b"1".to_vec()) })
                })
                .await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The run pauses its child run. The two runs have one leaf of each table, so the event of
/// the command (`workflow_command_insert_event`) has no leaf, and the run is absent too.
#[tokio::test]
async fn a_command_to_a_child_with_no_events_leaf_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;
    let class = fx.wf_rc_id;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let child = DurableChildRequest::new("dur.child", b"{}".to_vec());
            let child = ctx.start_child(child).await?;
            let location = WorkflowRunLocation {
                workflow_run_id: child.child_workflow_run_id.expect("the id of the child"),
                retention_class_id: class,
            };
            drop_leaf(&dropper, run, EVENTS).await;
            let _paused = ctx
                .command_workflow_run(location, WorkflowRunCommandAction::Pause, "wait")
                .await?;
            Ok(completed())
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// The code of a run that waits for the signal `approval` and replies to it. It drops the
/// leaf of the replies before the reply.
fn replies_with_no_leaf(
    dropper: Client,
    run: Uuid,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx: &mut DurableContext| -> DurableBodyFuture<'_> {
        Box::pin(async move {
            let approval = WaitMember::Signal(SignalArrival::Declared {
                name: APPROVAL.to_owned(),
                match_key: SignalMatchKey::NoKey,
            });
            let until = WaitUntil::Bound(GraphTimerTarget::after_duration(HOUR));
            let answer = ctx.wait_first(&[approval], until).await?;
            let WaitFirstAnswer::SignalReceived { signal, .. } = answer else {
                panic!("the approval answers the wait: {answer:?}")
            };
            drop_leaf(&dropper, run, REPLIES).await;
            ctx.reply(&signal, b"1").await?;
            Ok(completed())
        })
    }
}

/// The run took a signal, and its reply (`durable_reply_insert_reply`) has no leaf.
#[tokio::test]
async fn a_reply_with_no_replies_leaf_answers_that_the_run_is_absent() {
    let spec = durable_spec(WAITS).with_signal(APPROVAL, 2);
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let run = h.start_graph(WAITS, 1, b"{}").await;
    let first = replies_with_no_leaf(h.db.connect().await, run);
    let waits = h.durable_turn_of(WAITS, first).await;
    assert!(
        matches!(waits.outcome, DurableTurnOutcome::Suspend { .. }),
        "the function waits for the signal: {:?}",
        waits.outcome
    );
    let sent = send_test_signal(&h, run, WAITS, APPROVAL, b"1").await;
    let _accepted = sent.expect("the signal is accepted");

    let second = replies_with_no_leaf(h.db.connect().await, run);
    let replies = h.durable_turn_of(WAITS, second).await;

    assert_eq!(replies.outcome, DurableTurnOutcome::RunAbsent);
    h.teardown().await;
}

/// Whether `error` is the refusal of the task run of a step
/// (`durable_frontier_insert_step_task_run_with_feed`), which has no partition.
fn is_of_a_task_run_with_no_leaf(error: &BrokerError) -> bool {
    let BrokerError::Statement(StatementFailure::StatementRefused { statement, cause }) = error
    else {
        return false;
    };
    *statement == "durable_frontier_insert_step_task_run_with_feed"
        && *cause.server_error().code() == SqlState::CHECK_VIOLATION
}

fn starts_a_step(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _step = ctx.start_task(echo()).await?;
        Ok(completed())
    })
}

/// The leaf of the task runs is gone, and every leaf of the workflow run is there. The
/// insert through the partitioned table gives SQLSTATE 23514, and the turn gives that
/// failure: the run is not absent.
#[tokio::test]
async fn a_step_with_no_task_runs_leaf_gives_the_failure_of_its_statement() {
    let outcome = turn_of_calls_without(&[TASK_RUNS], starts_a_step).await;

    assert!(
        matches!(&outcome, Err(error) if is_of_a_task_run_with_no_leaf(error)),
        "the turn of a run whose workflow leaves are all there: {outcome:?}"
    );
}

/// The same failure, with SQLSTATE 23514, while a leaf of the workflow run is gone that no
/// statement of the turn named: the run is absent.
#[tokio::test]
async fn a_step_with_no_task_runs_leaf_and_no_replies_leaf_answers_that_the_run_is_absent() {
    let outcome = turn_of_calls_without(&[TASK_RUNS, REPLIES], starts_a_step).await;

    assert_run_absent(&outcome);
}

/// A turn that succeeds does not read whether the leaves are there.
#[tokio::test]
async fn a_turn_that_succeeds_sends_no_read_of_the_leaves() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;

    let outcome = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let _value = ctx.record(|| b"1".to_vec()).await?;
            Ok(completed())
        })
    })
    .await;

    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "{outcome:?}"
    );
    assert_no_read_of_the_leaves(&fx.pool);
}

// ---------------------------------------------------------------------------
// The dry replay
// ---------------------------------------------------------------------------

/// Drops the leaf of `table` and runs the dry replay of `run`. Checks that the
/// replay answers that the run is gone, and no broker error.
async fn assert_replay_finds_the_run_gone(fx: &DurableFixture, run: Uuid, table: &str) {
    drop_leaf(fx.db.client(), run, table).await;
    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: fx.wf_rc_id,
    };
    assert_replay_is_of_a_run_that_is_gone(&fx.pool, long_wake_up(fx), location).await;
}

/// Runs the dry replay of `run`, and checks that it answers that the run is gone, and no
/// broker error.
async fn assert_replay_is_of_a_run_that_is_gone(
    pool: &Arc<CorePool>,
    options: DurableRunOptions,
    run: WorkflowRunLocation,
) {
    let inputs = DryReplayInputs {
        pool,
        log: StatementLog::Off,
        codec: options.codec,
        notice_pump: options.notice_pump,
        max_steps_per_segment: options.max_steps_per_segment,
        run,
        code: CodeAccess::NoCode,
    };

    let replay = Box::pin(dry_replay_run(&inputs, runs_no_code)).await;

    assert!(
        matches!(
            replay,
            Ok(DryReplayEnd::NotReplayable {
                kind: NotReplayableKind::RunGone,
                ..
            })
        ),
        "the replay of a run whose leaf is gone: {replay:?}"
    );
}

/// The leaf of the steps is gone: `durable_load_active_segment_steps` meets it.
#[tokio::test]
async fn a_dry_replay_whose_steps_leaf_is_gone_answers_that_the_run_is_gone() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    assert_replay_finds_the_run_gone(&fx, run, STEPS).await;
}

/// The run has a cancelled step, so the replay reads a cause after the values of the
/// steps. The leaf of the signals is gone: `durable_load_segment_values_on_step_rows`
/// meets it, and no cause is read.
#[tokio::test]
async fn a_dry_replay_whose_signals_leaf_is_gone_answers_that_the_run_is_gone() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_stopped_step(&fx).await;

    assert_replay_finds_the_run_gone(&fx, run, SIGNALS).await;
}

/// The run has a cancelled step, whose cause is in the end of its task run. The leaf of
/// the task run ends is gone: `cancel_causes_read_task_run_stoppers` meets it.
#[tokio::test]
async fn a_dry_replay_whose_task_run_ends_leaf_is_gone_answers_that_the_run_is_gone() {
    let fx = DurableFixture::new().await;
    let run = run_with_a_stopped_step(&fx).await;

    assert_replay_finds_the_run_gone(&fx, run, TASK_RUN_ENDS).await;
}

/// The run was cancelled, and its child run ended with it. The cause of the cancelled
/// step is in the events of the child. Their leaf is gone:
/// `end_hooks_resolve_ending_event` meets it.
#[tokio::test]
async fn a_dry_replay_whose_events_leaf_is_gone_answers_that_the_run_is_gone() {
    let (h, run) = harness_with_a_run_that_waits_for_its_child_of(ChildAtParentEnd::Cancel).await;
    h.command_applies(run, CANCEL).await;
    let ending = h.durable_turn_of(WAITS, runs_no_code).await;
    assert!(
        matches!(ending.outcome, DurableTurnOutcome::Ending { .. }),
        "the run waits for the end of its child: {:?}",
        ending.outcome
    );
    for workflow in [WAITED_FOR, WAITS] {
        let ended = h.durable_turn_of(workflow, runs_no_code).await;
        assert!(
            matches!(ended.outcome, DurableTurnOutcome::Cancelled { .. }),
            "the run of {workflow}: {:?}",
            ended.outcome
        );
    }

    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    };
    let options = DurableRunOptions::for_test_url(h.db.url());
    drop_leaf(h.db.client(), run, EVENTS).await;
    assert_replay_is_of_a_run_that_is_gone(&h.pool, options, location).await;
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// Durable drain and stop_steps when a queued task run's ends leaf is missing
// ---------------------------------------------------------------------------

/// A harness with a durable run of [`WAITS`] that started one queued task `t.a`
/// and was cancelled (so its next wake-up drains that queued task).
async fn harness_with_cancelled_durable_queued_task() -> (GraphTestHarness, Uuid) {
    let config = HarnessConfig::default().with_workflow(durable_spec(WAITS));
    let h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    let run = h.start_graph(WAITS, 1, b"{}").await;
    let waits = h
        .durable_turn_of(WAITS, |ctx| {
            Box::pin(async move {
                let _ended = ctx
                    .run_task(DurableTaskRequest::new("t.a", b"{}".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        })
        .await;
    assert!(
        matches!(waits.outcome, DurableTurnOutcome::Suspend { .. }),
        "the function waits for its task: {:?}",
        waits.outcome
    );
    h.command_applies(run, CANCEL).await;
    (h, run)
}

/// The durable drain cancels a queued task whose `perennial_task_run_ends` leaf
/// is gone from an uncovered window: it rolls back and answers `RunAbsent`.
#[tokio::test]
async fn a_durable_drain_whose_task_run_ends_leaf_is_gone_answers_that_the_run_is_absent() {
    let (h, run) = harness_with_cancelled_durable_queued_task().await;
    h.advance_clock(3 * 86_400).await;
    let begun = h.begin_next_wake_up_of(WAITS).await;
    drop_leaf(h.db.client(), run, TASK_RUN_ENDS).await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let pool = Arc::clone(&h.pool);

    let outcome = Box::pin(run_durable_wake_up(
        pool,
        StatementLog::Off,
        &begun,
        &options,
        runs_no_code,
    ))
    .await
    .map(|report| report.outcome);

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The durable drain cancels a queued task whose `perennial_task_run_ends` leaf
/// is missing in today's covered window: it suspends with a due time instead of
/// stalling forever on its inbox, and finishes cancelling once maintenance
/// recreates the leaf.
#[tokio::test]
async fn a_durable_drain_whose_task_run_ends_leaf_is_not_made_yet_suspends_and_ends_after_maintenance(
) {
    use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
    use perennial_core_store::history::commands::CoverageOptions;

    let (h, run) = harness_with_cancelled_durable_queued_task().await;
    let begun = h.begin_next_wake_up_of(WAITS).await;
    drop_leaf(h.db.client(), run, TASK_RUN_ENDS).await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let pool = Arc::clone(&h.pool);

    let deferred = Box::pin(run_durable_wake_up(
        pool,
        StatementLog::Off,
        &begun,
        &options,
        runs_no_code,
    ))
    .await
    .expect("drain defers when leaf is not made yet");
    assert!(
        matches!(
            deferred.outcome,
            DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            }
        ),
        "drain must suspend with a due time: {:?}",
        deferred.outcome
    );

    let _report =
        ensure_partition_coverage(&h.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("maintenance recreates today end leaf");
    h.advance_clock(60).await;

    let ended = h.durable_turn_of(WAITS, runs_no_code).await;
    assert!(
        matches!(ended.outcome, DurableTurnOutcome::Cancelled { .. }),
        "run must end cancelled after maintenance: {:?}",
        ended.outcome
    );
    h.teardown().await;
}

/// `ctx.stop_steps` stops a queued task whose `perennial_task_run_ends` leaf is
/// gone from an uncovered window: it rolls back and answers `RunAbsent`.
#[tokio::test]
async fn a_durable_stop_steps_whose_task_run_ends_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let step = ctx.start_task(echo()).await?;
            dropper
                .execute(
                    "SELECT perennial.perennial_test_clock_advance(interval '3 days')",
                    &[],
                )
                .await
                .expect("advance clock past window");
            drop_leaf(&dropper, run, TASK_RUN_ENDS).await;
            ctx.stop_steps(&[step]).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert_run_absent(&outcome);
}

/// `ctx.stop_steps` stops a queued task whose `perennial_task_run_ends` leaf is
/// missing in today's covered window: it defers via
/// `DeferredCallCause::TaskRunEndLeafMissing` (suspending with a due time) and
/// succeeds on replay once maintenance recreates the leaf.
#[tokio::test]
async fn a_durable_stop_steps_whose_task_run_ends_leaf_is_not_made_yet_defers_and_succeeds_after_maintenance(
) {
    use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
    use perennial_core_store::history::commands::CoverageOptions;

    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = fx.db.connect().await;

    let deferred = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let step = ctx.start_task(echo()).await?;
            drop_leaf(&dropper, run, TASK_RUN_ENDS).await;
            ctx.stop_steps(&[step]).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await
    .expect("stop_steps defers when leaf is not made yet");
    assert!(
        matches!(
            deferred,
            DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            }
        ),
        "stop_steps must suspend with due time: {deferred:?}"
    );

    let _report =
        ensure_partition_coverage(&fx.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("maintenance recreates today end leaf");
    fx.db
        .client()
        .execute(
            "SELECT perennial.perennial_test_clock_advance(interval '60 seconds')",
            &[],
        )
        .await
        .expect("advance clock past defer delay");

    let completed = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let step = ctx.start_task(echo()).await?;
            ctx.stop_steps(&[step]).await?;
            let ended = ctx.await_step(step)?;
            assert!(
                matches!(ended, DurableStepOutcome::Cancelled { .. }),
                "expected cancelled step after maintenance, got {ended:?}"
            );
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await
    .expect("replay succeeds after maintenance");
    assert!(
        matches!(completed, DurableTurnOutcome::Completed { .. }),
        "expected Completed after maintenance, got {completed:?}"
    );
}
