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

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::lost_inline_end_tests::{leave_the_attempt, Cause};
use super::step_attempt_tests::{
    flaky_inline_failure, long_wake_up, pass_a_minute, retry_in_a_minute, turn, turn_of,
};
use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::host::hosted_steps::CodeAccess;
use crate::workflow_engine::durable::frontier::dry_replay::{
    dry_replay_run, DryReplayEnd, DryReplayInputs, NotReplayableKind,
};
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::dropped_leaf::{drop_leaf, RUNS};
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};

const STEPS: &str = "horsies_workflow_run_steps";
const OUTCOMES: &str = "horsies_workflow_run_step_outcomes";
const WAKE_UPS: &str = "horsies_workflow_run_wake_ups";
const TASK_RUNS: &str = "horsies_task_runs";
const SUPERSEDED_ATTEMPTS: &str = "horsies_task_run_superseded_attempts";

/// The durable function whose run moves to another version.
const MOVED: &str = "dur.moved";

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
/// `durable_waits_load_open_wait` meets it there, and phase 1 does not run.
#[tokio::test]
async fn a_look_before_phase_one_whose_steps_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let waits = turn(&fx, &long_wake_up(&fx), |ctx| {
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
    pass_a_minute(&fx).await;

    let outcome = turn_without_the_leaf(&fx, run, STEPS).await;

    assert_run_absent(&outcome);
}

/// An inline step of the run waits for its next attempt, so the replay of the
/// body needs the outcomes. Their leaf is gone:
/// `durable_load_active_segment_outcomes` meets it.
#[tokio::test]
async fn a_turn_whose_outcomes_leaf_is_gone_answers_that_the_run_is_absent() {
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

    let outcome = turn_without_the_leaf(&fx, run, OUTCOMES).await;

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

// ---------------------------------------------------------------------------
// The end of a step that the body saw and that is not written yet
// ---------------------------------------------------------------------------

/// The call of the body after the end of its first step.
#[derive(Debug, Clone, Copy)]
enum NextCall {
    /// It writes the pending end in a transaction of its own before it.
    Sleep,
    /// It writes the pending end in its own transaction.
    StartTask,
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
            "SELECT count(*) FROM horsies.horsies_workflow_run_inbox WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the inbox items")
        .get(0)
}

/// The body reads the end of its queued step, which is not written yet. Then the
/// leaf of `table` is dropped, and the body makes the call `next` and gives its
/// error on. Gives the end of that turn.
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
    Box::pin(turn_of(&fx, &begun, &options, move |ctx| {
        Box::pin(async move {
            let ended = ctx.run_task(echo()).await?;
            assert_eq!(ended, DurableStepOutcome::Succeeded(b"1".to_vec()));
            let unwritten = inbox_items(&dropper, run).await;
            assert_eq!(unwritten, 1, "the end of the step is not written yet");
            drop_leaf(&dropper, run, table).await;
            let called = match next {
                NextCall::Sleep => ctx.sleep(DurableSleepRequest::after(HOUR)).await,
                NextCall::StartTask => ctx.start_task(echo()).await.map(|_step| ()),
            };
            match called {
                Ok(()) => panic!("{next:?} of a run whose leaf is gone went through"),
                Err(refused) => Err(refused),
            }
        })
    }))
    .await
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
/// the pending end. The start gets no transaction, and answers that the run is
/// absent.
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

/// The code of the new version differs from the recorded call, so the wake-up
/// refuses the move. The leaf of the run is dropped before that. The transaction
/// of the refusal meets the missing leaf at its fence, and the wake-up answers
/// that the run is absent, and not that it refused the move.
#[tokio::test]
async fn a_refused_move_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let version = |version: i16| WorkflowSpecConfig {
        version,
        ..durable_spec(MOVED)
    };
    let config = HarnessConfig::default()
        .with_workflow(version(1))
        .with_workflow(version(2));
    let h = GraphTestHarness::new(config).await;
    let run = h.start_graph(MOVED, 1, b"{}").await;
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
    let dropper = h.db.connect().await;

    let replay = h
        .durable_turn_of(MOVED, move |ctx| {
            Box::pin(async move {
                drop_leaf(&dropper, run, RUNS).await;
                let another_call = DurableTaskRequest::new("t.a", b"1".to_vec());
                match ctx.start_task(another_call).await {
                    Ok(_step) => panic!("the start of a step replays the read of the time"),
                    Err(refused @ DurableBodyError::VersionMoveRefused(_)) => Err(refused),
                    Err(other) => panic!("the replay does not refuse the move: {other:?}"),
                }
            })
        })
        .await;

    assert_eq!(replay.outcome, DurableTurnOutcome::RunAbsent);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The dry replay
// ---------------------------------------------------------------------------

/// Drops the leaf of `table` and runs the dry replay of `run`. Checks that the
/// replay answers that the run is gone, and no broker error.
async fn assert_replay_finds_the_run_gone(fx: &DurableFixture, run: Uuid, table: &str) {
    drop_leaf(fx.db.client(), run, table).await;
    let options = long_wake_up(fx);
    let inputs = DryReplayInputs {
        pool: &fx.pool,
        log: StatementLog::Off,
        codec: options.codec,
        notice_pump: options.notice_pump,
        max_steps_per_segment: options.max_steps_per_segment,
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        },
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
        "the replay of a run whose leaf of {table} is gone: {replay:?}"
    );
}

/// The leaf of the steps is gone: `durable_load_active_segment_steps` meets it.
#[tokio::test]
async fn a_dry_replay_whose_steps_leaf_is_gone_answers_that_the_run_is_gone() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    assert_replay_finds_the_run_gone(&fx, run, STEPS).await;
}

/// The run has a cancelled step, so the replay reads a cause after the outcomes.
/// The leaf of the outcomes is gone: `durable_load_active_segment_outcomes`
/// meets it, and no cause is read.
#[tokio::test]
async fn a_dry_replay_whose_outcomes_leaf_is_gone_answers_that_the_run_is_gone() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let waits = turn(&fx, &long_wake_up(&fx), |ctx| {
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

    assert_replay_finds_the_run_gone(&fx, run, OUTCOMES).await;
}
