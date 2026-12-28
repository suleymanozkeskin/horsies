//! Live PostgreSQL tests of a call that starts work after its run accepted a
//! stop: nothing starts, the body suspends, and the next wake-up, which
//! applies the stop, is due at once. The stop is a deadline that passes while
//! the body runs, after the wake-up read the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use uuid::Uuid;

use crate::broker::registries::WorkflowForm;
use crate::catalog::EndingTaskPolicy;
use crate::core::defaults::{
    DEFAULT_STORED_VALUE_LIMIT_BYTES, LOCK_NS_DATABASE_STEP, LOCK_NS_WORKFLOW_RUN,
};
use crate::test_support::isolation::answer_after_a_lock_wait;
use crate::workflow_engine::durable::claim_fence_tests::database_target;
use crate::workflow_engine::durable::database_step::{
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTarget,
};
use crate::workflow_engine::durable::pause_new_work_tests::command;
use crate::workflow_engine::durable::step_attempt_tests::turn;
use crate::workflow_engine::durable::stop_in_the_begin_tests::{
    begin_and_take_the_lock_of, ACCEPT_A_STOP,
};
use crate::workflow_engine::durable::tests::{flaky_retry_options, DurableFixture};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext, DurableRunOptions,
    DurableStepOutcome, DurableTaskRequest, DurableTurnOutcome, InlineStepBodyError,
    InlineStepConfig, StepRetry,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};

/// The seconds between the failure of an attempt of [`flaky_step`] and the
/// next attempt.
const RETRY_DELAY_SECONDS: u32 = 60;

/// Lets the deadline of `run` pass.
async fn pass_the_deadline(url: &str, run: Uuid) {
    let client = crate::test_support::connect(url).await;
    let changed = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs \
             SET deadline = due_at + interval '1 millisecond' WHERE id = $1",
            &[&run],
        )
        .await
        .expect("set the deadline");
    assert_eq!(changed, 1);
}

/// Whether the next wake-up of `run` waits and is due.
async fn next_wake_up_is_due(url: &str, run: Uuid) -> bool {
    let client = crate::test_support::connect(url).await;
    client
        .query_one(
            "SELECT due_at <= perennial.perennial_now() FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("the waiting wake-up entry of the run")
        .get(0)
}

// ---------------------------------------------------------------------------
// The first new step after a version move
// ---------------------------------------------------------------------------

const MOVED_WORKFLOW: &str = "dur.stop";

/// `dur.stop` versions 1 and 2.
async fn two_versions() -> GraphTestHarness {
    let version = |version: i16| WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(MOVED_WORKFLOW)
    };
    let config = HarnessConfig::default()
        .with_workflow(version(1))
        .with_workflow(version(2));
    GraphTestHarness::new(config).await
}

fn records_the_time(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// Replays the recorded time, lets the deadline of `run` pass, and records a
/// new time.
fn passes_its_deadline_before_a_new_step(
    url: String,
    run: Uuid,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let _recorded = ctx.now().await?;
            pass_the_deadline(&url, run).await;
            let _new = ctx.now().await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

/// The wake-up that replays a version move moves the run at its first new
/// step, and does not start the step of a run that accepted a stop.
#[tokio::test]
async fn a_moved_run_that_accepted_a_stop_starts_no_new_step() {
    let h = two_versions().await;
    let run = h.start_graph(MOVED_WORKFLOW, 1, b"{}").await;
    let _first = h.durable_turn_of(MOVED_WORKFLOW, records_the_time).await;
    let recorded = h
        .command(run, WorkflowRunCommandAction::MoveToVersion { version: 2 })
        .await;
    assert!(recorded.is_ok(), "{recorded:?}");

    let body = passes_its_deadline_before_a_new_step(h.db.url().to_owned(), run);
    let report = h.durable_turn_of(MOVED_WORKFLOW, body).await;

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "the new step suspends the body: {:?}",
        report.outcome
    );
    let steps: i64 =
        h.db.client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("count the steps")
            .get(0);
    assert_eq!(steps, 1, "no new step is recorded");
    assert_eq!(
        h.read_run(run, None).await.run.workflow_version_id,
        h.ids.workflow_versions[&(MOVED_WORKFLOW.to_owned(), 2)],
        "the replay matched: the run moved"
    );
    assert!(next_wake_up_is_due(h.db.url(), run).await);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The next attempt of a step that runs in its wake-up
// ---------------------------------------------------------------------------

/// The kind of a step that runs inside its wake-up.
#[derive(Debug, Clone, Copy)]
enum StepInWakeUp {
    Inline,
    Database,
}

/// Runs one step of `kind`: each attempt adds 1 to `attempts` and fails with
/// `FLAKY`, which its policy retries once, [`RETRY_DELAY_SECONDS`] later.
async fn flaky_step(
    ctx: &mut DurableContext,
    kind: StepInWakeUp,
    target: &DatabaseStepTarget,
    attempts: Arc<AtomicUsize>,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let retry = StepRetry::from_stored_options(&flaky_retry_options(1, RETRY_DELAY_SECONDS));
    let input = b"{}".to_vec();
    match kind {
        StepInWakeUp::Inline => {
            let config = InlineStepConfig {
                retry,
                ..InlineStepConfig::default()
            };
            ctx.inline_step("work.inline", input, config, &[], move |_input| {
                let _before = attempts.fetch_add(1, Ordering::SeqCst);
                async {
                    Err::<Vec<u8>, _>(InlineStepBodyError::Declared {
                        error_code: "FLAKY".to_owned(),
                        error_message: None,
                        error_data: None,
                        retryable: true,
                    })
                }
            })
            .await
        }
        StepInWakeUp::Database => {
            let config = DatabaseStepConfig {
                retry,
                ..DatabaseStepConfig::default()
            };
            ctx.database_step(target, "work.db", input, config, &[], move |_db_tx| {
                let _before = attempts.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    Err::<Vec<u8>, _>(DatabaseStepBodyError::Declared {
                        error_code: "FLAKY".to_owned(),
                        error_message: None,
                        error_data: None,
                    })
                })
            })
            .await
        }
    }
}

/// When the deadline of the run passes, for the wake-up that runs the step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Deadline {
    Stays,
    PassesBeforeTheStep,
}

/// Runs the next wake-up of `run`, whose code is one [`flaky_step`].
async fn step_turn(
    fx: &DurableFixture,
    run: Uuid,
    kind: StepInWakeUp,
    deadline: Deadline,
    attempts: &Arc<AtomicUsize>,
) -> DurableTurnOutcome {
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let target = database_target(fx);
    let url = fx.db.url().to_owned();
    let attempts = Arc::clone(attempts);
    turn(fx, &options, move |ctx| {
        Box::pin(async move {
            match deadline {
                Deadline::Stays => {}
                Deadline::PassesBeforeTheStep => pass_the_deadline(&url, run).await,
            }
            let _ended = flaky_step(ctx, kind, &target, attempts).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await
    .expect("the wake-up runs")
}

/// A new run whose step of `kind` failed its first attempt and waits for the next one, which
/// is due: the test clock is past the delay of the retry. Gives the run.
async fn run_with_a_due_next_attempt(
    fx: &DurableFixture,
    kind: StepInWakeUp,
    attempts: &Arc<AtomicUsize>,
) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let failed = step_turn(fx, run, kind, Deadline::Stays, attempts).await;
    assert!(
        matches!(
            failed,
            DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            }
        ),
        "{kind:?}: the step waits for its next attempt: {failed:?}"
    );
    let _moved = fx
        .db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(make_interval(secs => $1::int + 1))",
            &[&i32::try_from(RETRY_DELAY_SECONDS).expect("a small delay")],
        )
        .await
        .expect("the next attempt is due");
    run
}

/// A step waits for its next attempt, and the attempt is due. The run accepts
/// a stop before the body comes to the step: the attempt does not run.
#[tokio::test]
async fn a_run_that_accepted_a_stop_starts_no_next_attempt_of_its_step() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let run = run_with_a_due_next_attempt(&fx, kind, &attempts).await;

        let stopped = step_turn(&fx, run, kind, Deadline::PassesBeforeTheStep, &attempts).await;

        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "{kind:?}: no attempt runs after the stop: {stopped:?}"
        );
        assert!(
            matches!(stopped, DurableTurnOutcome::Suspend { .. }),
            "{kind:?}: {stopped:?}"
        );
        assert!(next_wake_up_is_due(fx.db.url(), run).await, "{kind:?}");
    }
}

/// The lock namespace of the lock that the begin of an attempt of a step of `kind` waits for.
const fn lock_of_the_begin(kind: StepInWakeUp) -> i32 {
    match kind {
        StepInWakeUp::Inline => LOCK_NS_WORKFLOW_RUN,
        StepInWakeUp::Database => LOCK_NS_DATABASE_STEP,
    }
}

/// A step waits for its next attempt, and the attempt is due. Another session holds the lock
/// that the begin of the attempt waits for, accepts a cancel for the run, and commits while
/// the begin waits. The statement that waited has a snapshot without the stop. The look is in
/// a later statement of the begin, so the attempt does not run.
#[tokio::test]
async fn a_stop_that_commits_while_the_next_attempt_waits_for_its_lock_starts_no_attempt() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = Arc::new(DurableFixture::new().await);
        let attempts = Arc::new(AtomicUsize::new(0));
        let run = run_with_a_due_next_attempt(&fx, kind, &attempts).await;
        let holder = fx.db.connect().await;
        let options = DurableRunOptions::for_test_url(fx.db.url());
        let target = database_target(&fx);
        let (in_the_body, counted) = (Arc::clone(&fx), Arc::clone(&attempts));

        let stopped = turn(&fx, &options, move |ctx| {
            Box::pin(async move {
                holder
                    .batch_execute(&begin_and_take_the_lock_of(lock_of_the_begin(kind), run))
                    .await
                    .expect("the holder takes the lock");
                let accepted = holder
                    .execute(ACCEPT_A_STOP, &[&run])
                    .await
                    .expect("the holder accepts the stop");
                assert_eq!(accepted, 1);
                let waits = flaky_step(ctx, kind, &target, counted);
                let observer = in_the_body.db.client();
                let _ended = answer_after_a_lock_wait(observer, &holder, waits).await?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await
        .expect("the wake-up runs");

        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "{kind:?}: no attempt runs after the stop: {stopped:?}"
        );
        assert!(
            matches!(stopped, DurableTurnOutcome::Suspend { .. }),
            "{kind:?}: {stopped:?}"
        );
        assert!(next_wake_up_is_due(fx.db.url(), run).await, "{kind:?}");
    }
}

// ---------------------------------------------------------------------------
// The start of a queued step and of a child run
// ---------------------------------------------------------------------------

/// A call whose own transaction looks for the stop.
#[derive(Debug, Clone, Copy)]
enum StartCall {
    QueuedStep,
    /// Its input is above the stored value limit: refused before the transaction.
    QueuedStepTooLarge,
    ChildRun,
}

/// How the run accepts a stop while its body runs.
#[derive(Debug, Clone, Copy)]
enum Stop {
    DeadlinePasses,
    CancelCommand,
}

async fn start_by(ctx: &mut DurableContext, call: StartCall) -> Result<(), DurableBodyError> {
    let _handle = match call {
        StartCall::QueuedStep => {
            ctx.start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?
        }
        StartCall::QueuedStepTooLarge => {
            let input =
                vec![b'1'; usize::try_from(DEFAULT_STORED_VALUE_LIMIT_BYTES).expect("a size") + 1];
            ctx.start_task(DurableTaskRequest::new("work.echo", input))
                .await?
        }
        StartCall::ChildRun => {
            ctx.start_child(DurableChildRequest::new("dur.child", b"1".to_vec()))
                .await?
        }
    };
    Ok(())
}

/// A stop that comes while the body runs is found by the transaction of the start:
/// nothing starts, the call suspends the body, and the next wake-up, which applies
/// the stop, is due. A call that is refused for another cause gives the same answer.
#[tokio::test]
async fn a_run_that_accepted_a_stop_starts_no_queued_step_and_no_child_run() {
    for call in [
        StartCall::QueuedStep,
        StartCall::QueuedStepTooLarge,
        StartCall::ChildRun,
    ] {
        for stop in [Stop::DeadlinePasses, Stop::CancelCommand] {
            let case = format!("{call:?} after {stop:?}");
            let fx = DurableFixture::new().await;
            let run = fx.start_parent(b"{}").await;
            let options = DurableRunOptions::for_test_url(fx.db.url());
            let (url, pool, class) = (fx.db.url().to_owned(), Arc::clone(&fx.pool), fx.wf_rc_id);
            let outcome = turn(&fx, &options, move |ctx| {
                Box::pin(async move {
                    match stop {
                        Stop::DeadlinePasses => pass_the_deadline(&url, run).await,
                        Stop::CancelCommand => {
                            let running_steps = EndingTaskPolicy::IncludeRunning;
                            let cancel = WorkflowRunCommandAction::Cancel { running_steps };
                            command(&pool, run, class, cancel).await;
                        }
                    }
                    start_by(ctx, call).await?;
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                })
            })
            .await
            .expect("the wake-up runs");
            assert!(
                matches!(outcome, DurableTurnOutcome::Suspend { .. }),
                "{case}: {outcome:?}"
            );
            let started: i64 = fx
                .db
                .client()
                .query_one(
                    "SELECT (SELECT count(*) FROM perennial.perennial_workflow_run_steps) \
                          + (SELECT count(*) FROM perennial.perennial_attempt_queue) \
                          + (SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id <> $1)",
                    &[&run],
                )
                .await
                .expect("count the started work")
                .get(0);
            assert_eq!(started, 0, "{case}");
            assert!(next_wake_up_is_due(fx.db.url(), run).await, "{case}");
        }
    }
}
