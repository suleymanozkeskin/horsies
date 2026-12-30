//! The host contract on real wake-ups: a Rust host runs durable bodies over
//! [`DurableContextHandle`] through the engine's hosted entry, and the engine
//! decides every end of a body by its one rule.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use uuid::Uuid;

use super::context_wire_tests::advance_past_the_sleep;
use super::segments::NewSegmentError;
use super::tests::DurableFixture;
use super::{
    run_hosted_wake_up, CallInput, DurableBodyError, DurableBodyResult, DurableHandle,
    DurableRunOptions, DurableSleepRequest, DurableStepOutcome, DurableTaskRequest,
    DurableTurnOutcome, DurableWakeUpReport, RecordBegun, RecordComputed,
};
use crate::durable::frontier::dry_replay::{dry_replay_hosted, DryReplayEnd, DryReplayInputs};
use crate::host::hosted_steps::CodeAccess;
use crate::host::{
    AppCode, ContextAnswer, ContextCall, ContextReply, DurableBody, DurableBodyFuture,
    DurableContextHandle, DurableSuspendToken, HostedCode,
};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::value_codec::{
    CodecContext, CodecOperation, CodecRole, NoValueCodec, ValueCodec, CODEC_HEADER_CUSTOM,
};
use perennial_core_model::refusal::{BoundedText, DefectCause, PerennialDefect};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::quarantine::UnreadableRecord;
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The way that a Rust host turns a suspend into a body that never ends: the
/// future of the call stays pending, and the engine drops the body.
pub(super) async fn or_pend<T>(call: Result<T, DurableBodyError>) -> Result<T, DurableBodyError> {
    match call {
        Err(DurableBodyError::Suspend(_)) => std::future::pending().await,
        other => other,
    }
}

/// The output of a step that the test expects to succeed.
fn succeeded_output(outcome: DurableStepOutcome) -> Vec<u8> {
    match outcome {
        DurableStepOutcome::Succeeded(output) => output,
        other @ (DurableStepOutcome::Failed { .. }
        | DurableStepOutcome::Cancelled { .. }
        | DurableStepOutcome::KeptRunning { .. }) => panic!("the echo step ended {other:?}"),
    }
}

/// The answer of a wire reply that the test expects to answer.
fn answer_of(reply: ContextReply) -> ContextAnswer {
    match reply {
        ContextReply::Answer(answer) => answer,
        other @ (ContextReply::Suspended
        | ContextReply::Stopped
        | ContextReply::Failed(_)
        | ContextReply::Defect(_)) => panic!("the call did not answer: {other:?}"),
    }
}

pub(super) fn echo_request() -> DurableTaskRequest {
    DurableTaskRequest::new("work.echo", b"1".to_vec())
}

/// The longest that a test waits for a wake-up. A body that never ends would
/// otherwise hang the test: the engine alone enforces no time limit on a body
/// that stays pending (the child host does).
const WAKE_UP_WAIT: Duration = Duration::from_secs(20);

/// The code of an app with no task and no step body.
pub(super) fn hosted_without_steps() -> HostedCode {
    HostedCode::of_test(Arc::new(AppCode::of_tasks(
        perennial_core_model::core::TaskRegistry::new(),
    )))
}

async fn run_hosted(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    body: &dyn DurableBody,
) -> DurableWakeUpReport {
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let run = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &options,
        hosted_without_steps(),
        body,
    );
    tokio::time::timeout(WAKE_UP_WAIT, run)
        .await
        .expect("the wake-up ends within the wait of the test")
        .expect("the wake-up runs")
}

/// The journal of `run`: `(step, kind, state)` in step order.
pub(super) async fn journal(fx: &DurableFixture, run: Uuid) -> Vec<(i32, i16, i16)> {
    fx.db
        .client()
        .query(
            "SELECT step_seq, kind, state FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the journal")
        .iter()
        .map(|row| (row.get("step_seq"), row.get("kind"), row.get("state")))
        .collect()
}

pub(super) async fn begin(fx: &DurableFixture) -> BegunWakeUp {
    fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await
}

/// The run's quarantine: `(state, reason)`.
pub(super) async fn quarantine_of(fx: &DurableFixture, run: Uuid) -> (i16, Option<i16>) {
    fx.read_run_state_and_quarantine(run).await
}

/// A body that records a value, runs the echo step and returns its output.
fn record_then_echo(computed: Arc<AtomicUsize>) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let computed = Arc::clone(&computed);
        Box::pin(async move {
            assert_eq!(ctx.facts().input, b"{}");
            assert!(ctx.segment_steps_left().expect("a synchronous read") > 0);
            let _seed = ctx
                .record(|| {
                    computed.fetch_add(1, Ordering::SeqCst);
                    b"\"seed\"".to_vec()
                })
                .await?;
            let outcome = or_pend(ctx.run_step(echo_request()).await).await?;
            Ok(DurableBodyResult::Completed(succeeded_output(outcome)))
        })
    }
}

/// A body that suspends at its first step ends the wake-up as a suspend with
/// the journal at its frontier; the next wake-up replays to the same frontier
/// (the record is not computed again, no row is added or changed) and goes on.
#[tokio::test]
async fn a_body_that_suspends_replays_to_the_same_frontier() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let computed = Arc::new(AtomicUsize::new(0));
    let body = record_then_echo(Arc::clone(&computed));

    let first = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );
    let at_suspend = journal(&fx, run).await;
    let record = DurableStepKind::RecordedValue.to_db_code();
    let queued = DurableStepKind::QueuedTask.to_db_code();
    assert_eq!(
        at_suspend
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        vec![(1, record), (2, queued)]
    );

    fx.complete_one_queued_task(b"\"echoed\"").await;
    let second = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let at_end = journal(&fx, run).await;
    assert_eq!(at_end.len(), at_suspend.len(), "the replay adds no step");
    assert_eq!(at_end[0], at_suspend[0], "the recorded step is unchanged");
    assert_eq!(
        computed.load(Ordering::SeqCst),
        1,
        "the replay does not compute"
    );
}

/// A second context call while one is in flight meets the latch: the body gets
/// the defect as a quarantine, and the run ends as `WORKFLOW_CODE_RAISED`.
#[tokio::test]
async fn a_context_call_while_another_runs_quarantines_the_run_with_the_defect_text() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let seen = Arc::new(Mutex::new(String::new()));
    let body = {
        let seen = Arc::clone(&seen);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                let (first, second) = tokio::join!(ctx.now(), ctx.new_id());
                first.expect("the first call runs to its end");
                let refused = second.expect_err("the second call meets the latch");
                *seen.lock().expect("the text lock") = refused.to_string();
                Err(refused)
            })
        }
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::WorkflowCodeRaised,
            ..
        }
    ));
    assert!(seen
        .lock()
        .expect("the text lock")
        .contains("another context call"));
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(raised)));
}

/// A synchronous read while a call is in flight meets the same latch.
#[tokio::test]
async fn a_synchronous_read_while_a_call_runs_meets_the_latch() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let (call, read) = tokio::join!(ctx.now(), async { ctx.segment_steps_left() });
            call.expect("the call runs to its end");
            Err(read.expect_err("the read meets the latch"))
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::WorkflowCodeRaised,
            ..
        }
    ));
}

/// A body that handles the refusal of a second call, and then calls again and
/// returns a value, does not complete: the refusal ended the wake-up, and the
/// later call records nothing.
#[tokio::test]
async fn a_body_that_handles_the_refusal_of_a_second_call_is_quarantined_and_records_no_more() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let (first, second) = tokio::join!(ctx.now(), ctx.new_id());
            first.expect("the first call runs to its end");
            let _handled = second.expect_err("the second call meets the latch");
            let _again = ctx
                .new_id()
                .await
                .expect_err("a later call gets the refusal again");
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    let recorded = DurableStepKind::RecordedValue.to_db_code();
    assert_eq!(
        journal(&fx, run)
            .await
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        vec![(1, recorded)],
        "the step of the first call, and no other"
    );
}

/// The client keeps a record that it could not read, and the body takes the
/// panic of that record: it calls again and returns a value. The run
/// quarantines with the record, and the later call records nothing.
#[tokio::test]
async fn a_body_that_goes_on_after_an_unreadable_record_is_quarantined_and_records_no_more() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _recorded = ctx.now().await.expect("the call runs to its end");
            ctx.keep_unreadable_record(
                UnreadableRecord::RecordedValue,
                &BoundedText::new("i64"),
                &BoundedText::new("the type changed"),
            );
            let _again = ctx
                .new_id()
                .await
                .expect_err("a later call gets the unreadable record");
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::RecordUnreadable,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    let recorded = DurableStepKind::RecordedValue.to_db_code();
    assert_eq!(
        journal(&fx, run)
            .await
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        vec![(1, recorded)],
        "the step of the first call, and no other"
    );
}

/// The client refuses a call before the core gets it, and the body takes the
/// refusal: it calls again and returns a value. The run quarantines with the
/// text of the refusal, and the later call records nothing.
#[tokio::test]
async fn a_body_that_goes_on_after_a_refusal_of_the_client_is_quarantined_and_records_no_more() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _recorded = ctx.now().await.expect("the call runs to its end");
            ctx.keep_refused_call(&BoundedText::new("the step input does not encode"));
            let _again = ctx
                .new_id()
                .await
                .expect_err("a later call gets the refusal");
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    let recorded = DurableStepKind::RecordedValue.to_db_code();
    assert_eq!(
        journal(&fx, run)
            .await
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        vec![(1, recorded)],
        "the step of the first call, and no other"
    );
}

/// The same for a synchronous read: a body that handles its refusal does not
/// complete.
#[tokio::test]
async fn a_body_that_handles_the_refusal_of_a_synchronous_read_is_quarantined() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let (call, read) = tokio::join!(ctx.now(), async { ctx.segment_steps_left() });
            call.expect("the call runs to its end");
            let _handled = read.expect_err("the read meets the latch");
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(raised)));
}

/// A body that drops its awaitable: the call still commits, the latch
/// releases, the next call proceeds, and the replay gives the same journal.
#[tokio::test]
async fn a_dropped_context_awaitable_still_commits_and_the_replay_gives_the_same_journal() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let lost = tokio::time::timeout(Duration::ZERO, ctx.now()).await;
            assert!(
                lost.is_err() || lost.is_ok(),
                "the awaitable may be dropped"
            );
            while ctx.call_is_in_flight() {
                tokio::task::yield_now().await;
            }
            let _id = ctx.new_id().await?;
            let outcome = or_pend(ctx.run_step(echo_request()).await).await?;
            Ok(DurableBodyResult::Completed(succeeded_output(outcome)))
        })
    };
    let first = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );
    let at_suspend = journal(&fx, run).await;
    let recorded = DurableStepKind::RecordedValue.to_db_code();
    let queued = DurableStepKind::QueuedTask.to_db_code();
    assert_eq!(
        at_suspend
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        vec![(1, recorded), (2, recorded), (3, queued)],
        "the dropped call committed as step 1"
    );
    fx.complete_one_queued_task(b"\"echoed\"").await;
    let second = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let at_end = journal(&fx, run).await;
    assert_eq!(
        at_end.iter().map(|row| (row.0, row.1)).collect::<Vec<_>>(),
        at_suspend
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>()
    );
}

/// A body that ignores the suspend of a call and calls again, then returns:
/// the run quarantines as a swallowed suspend, not as a raised error.
#[tokio::test]
async fn a_body_that_swallows_the_suspend_and_returns_is_quarantined() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _ignored = ctx.run_step(echo_request()).await;
            let _after = ctx.record(|| b"1".to_vec()).await;
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::DurableSuspendSwallowed,
            ..
        }
    ));
    let swallowed = QuarantineReason::DurableSuspendSwallowed.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(swallowed)));
}

/// A `select!` that drops a pending call and calls again ends with the
/// quarantine of a swallowed suspend at the next pending poll, long before the
/// time limit of the wake-up.
#[tokio::test]
async fn a_select_that_drops_a_pending_call_and_calls_again_is_quarantined_before_the_time_limit() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let first = ctx.run_step(echo_request()).await;
            tokio::select! {
                biased;
                _ = or_pend(first) => {}
                () = std::future::ready(()) => {}
            }
            let _second = ctx.now().await;
            std::future::pending::<()>().await;
            Ok(DurableBodyResult::Completed(b"not reached".to_vec()))
        })
    };
    let begun = begin(&fx).await;
    let report = tokio::time::timeout(Duration::from_secs(10), run_hosted(&fx, &begun, &body))
        .await
        .expect("the wake-up ends before its time limit");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::DurableSuspendSwallowed,
            ..
        }
    ));
    let swallowed = QuarantineReason::DurableSuspendSwallowed.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(swallowed)));
}

/// A blocking body suspends by unwinding with the token: the wake-up ends as
/// a suspend. Another panic is a raised error.
#[tokio::test]
async fn a_suspend_token_unwind_suspends_and_another_panic_quarantines_as_raised() {
    let fx = DurableFixture::new().await;
    let _first_run = fx.start_parent(b"{}").await;
    let token_body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _suspended = ctx.run_step(echo_request()).await;
            std::panic::resume_unwind(Box::new(DurableSuspendToken))
        })
    };
    let first = run_hosted(&fx, &begin(&fx).await, &token_body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );

    let second_run = fx.start_parent(b"{}").await;
    let panic_body = |_ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move { std::panic::resume_unwind(Box::new("the body broke")) })
    };
    let second = run_hosted(&fx, &begin(&fx).await, &panic_body).await;
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::WorkflowCodeRaised,
            ..
        }
    ));
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, second_run).await, (3, Some(raised)));
}

/// A body whose start panics, before there is a future to run.
fn start_that_panics(_context: DurableContextHandle) -> DurableBodyFuture {
    std::panic::resume_unwind(Box::new("the start failed"))
}

/// The panic of the call that makes the future of a body is a panic of the body: the wake-up
/// quarantines the run, and the panic does not leave the driver.
#[tokio::test]
async fn a_panic_at_the_start_of_a_body_quarantines_as_raised() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    let report = run_hosted(&fx, &begin(&fx).await, &start_that_panics).await;

    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(raised)));
}

/// The dry replay reports the same panic as a difference of the code, with its text.
#[tokio::test]
async fn a_panic_at_the_start_of_a_body_is_a_difference_of_the_dry_replay() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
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

    let end = dry_replay_hosted(&inputs, &start_that_panics)
        .await
        .expect("the dry replay");

    let DryReplayEnd::Differs { reason, text, .. } = end else {
        panic!("the panic is a difference: {end:?}");
    };
    assert_eq!(reason, QuarantineReason::WorkflowCodeRaised);
    assert!(text.contains("the start failed"), "{text}");
}

/// The token with no suspend armed is the defect `SuspendTokenWithoutSuspend`:
/// it raises out of the engine instead of becoming a quarantine.
#[tokio::test]
async fn a_suspend_token_with_no_suspend_armed_raises_the_defect() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let body = |_ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move { std::panic::resume_unwind(Box::new(DurableSuspendToken)) })
    };
    let begun = begin(&fx).await;
    let unwound = AssertUnwindSafe(run_hosted(&fx, &begun, &body))
        .catch_unwind()
        .await;
    let defect = unwound
        .expect_err("the engine raises the defect")
        .downcast::<PerennialDefect>()
        .expect("the payload is the defect");
    assert_eq!(defect.cause, DefectCause::SuspendTokenWithoutSuspend);
}

/// `record_begin` answers the stored value on a replay and never asks for a
/// compute.
#[tokio::test]
async fn record_begin_replays_a_recorded_value_and_asks_for_no_compute() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let computes = Arc::new(AtomicUsize::new(0));
    let body = {
        let computes = Arc::clone(&computes);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let computes = Arc::clone(&computes);
            Box::pin(async move {
                match ctx.record_begin().await? {
                    RecordBegun::Recorded(outcome) => {
                        assert_eq!(outcome, DurableStepOutcome::Succeeded(b"\"v\"".to_vec()));
                    }
                    RecordBegun::ComputeNow(slot) => {
                        computes.fetch_add(1, Ordering::SeqCst);
                        let _stored = ctx
                            .record_finish(slot, RecordComputed::Value(b"\"v\"".to_vec()))
                            .await?;
                    }
                }
                let outcome = or_pend(ctx.run_step(echo_request()).await).await?;
                Ok(DurableBodyResult::Completed(succeeded_output(outcome)))
            })
        }
    };
    let first = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );
    fx.complete_one_queued_task(b"\"echoed\"").await;
    let second = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(computes.load(Ordering::SeqCst), 1);
}

/// A compute function that raised quarantines the run with the code raised in
/// the compute function.
#[tokio::test]
async fn a_raised_record_compute_quarantines_with_the_recorded_function_place() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let RecordBegun::ComputeNow(slot) = ctx.record_begin().await? else {
                panic!("a new record asks for its compute");
            };
            ctx.record_finish(
                slot,
                RecordComputed::Raised {
                    error_type: BoundedText::new("ValueError"),
                    message: BoundedText::new("the seed is odd"),
                },
            )
            .await?;
            Ok(DurableBodyResult::Completed(Vec::new()))
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::WorkflowCodeRaised,
            ..
        }
    ));
    let stored: Vec<u8> = fx
        .db
        .client()
        .query_one(
            "SELECT quarantine_detail FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the quarantine detail")
        .get("quarantine_detail");
    let text = String::from_utf8_lossy(&stored);
    assert!(text.contains("RECORDED_FUNCTION"), "{text}");
    assert!(text.contains("ValueError: the seed is odd"), "{text}");
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(raised)));
}

/// A codec that counts its encodes.
struct CountingCodec {
    encodes: Arc<AtomicUsize>,
}

impl ValueCodec for CountingCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        self.encodes.fetch_add(1, Ordering::SeqCst);
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

/// `new_segment` calls no codec: the encode of the carry happens at the commit
/// of the body end.
#[tokio::test]
async fn new_segment_calls_no_codec_and_the_commit_encodes_the_carry_once() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let encodes = Arc::new(AtomicUsize::new(0));
    let during_call = Arc::new(AtomicUsize::new(usize::MAX));
    let body = {
        let (encodes, during_call) = (Arc::clone(&encodes), Arc::clone(&during_call));
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let (encodes, during_call) = (Arc::clone(&encodes), Arc::clone(&during_call));
            Box::pin(async move {
                let result = ctx.new_segment(b"{\"round\":2}".to_vec(), None)?;
                during_call.store(encodes.load(Ordering::SeqCst), Ordering::SeqCst);
                Ok(result)
            })
        }
    };
    let mut options = DurableRunOptions::for_test_url(fx.db.url());
    options.codec = Arc::new(CountingCodec {
        encodes: Arc::clone(&encodes),
    });
    let report = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begin(&fx).await,
        &options,
        hosted_without_steps(),
        &body,
    )
    .await
    .expect("the wake-up runs");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::NewSegment { .. }
    ));
    assert_eq!(
        during_call.load(Ordering::SeqCst),
        0,
        "the call encodes nothing"
    );
    assert_eq!(
        encodes.load(Ordering::SeqCst),
        1,
        "the commit encodes the carry"
    );
}

/// The input of a new segment that is one byte over the default limit.
fn carry_over_the_limit() -> Vec<u8> {
    let limit =
        usize::try_from(perennial_core_model::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES)
            .expect("the limit fits memory");
    vec![b'x'; limit + 1]
}

/// An input over the stored value limit is an answer of `new_segment`. The call
/// itself runs no codec, so the end of the body finds the size: it records the
/// refusal at the step of the call, and the run is due again at once. The replay
/// gives the refusal, also when the limit is higher by then, and the body goes on.
#[tokio::test]
async fn an_oversized_carry_is_the_answer_of_new_segment_in_the_next_wake_up() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let answers = Arc::new(Mutex::new(Vec::new()));
    let body = {
        let answers = Arc::clone(&answers);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let answers = Arc::clone(&answers);
            Box::pin(async move {
                let answer = ctx.new_segment(carry_over_the_limit(), None);
                let refused = matches!(
                    &answer,
                    Err(DurableBodyError::NewSegment(
                        NewSegmentError::CarryValueTooLarge { stored_bytes, limit_bytes }
                    )) if stored_bytes > limit_bytes
                );
                answers.lock().expect("the lock").push(refused);
                match answer {
                    Ok(segment) => Ok(segment),
                    Err(_) => Ok(DurableBodyResult::Completed(b"\"smaller\"".to_vec())),
                }
            })
        }
    };
    let first = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(
            first.outcome,
            DurableTurnOutcome::Yield { steps_recorded: 1 }
        ),
        "{:?}",
        first.outcome
    );
    fx.db
        .client()
        .batch_execute(
            "UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 16777216",
        )
        .await
        .expect("raise the limit");
    let second = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        second.outcome
    );
    assert_eq!(*answers.lock().expect("the lock"), [false, true]);
    assert_eq!(
        journal(&fx, run).await.len(),
        1,
        "the refusal is the one step"
    );
}

/// An input above the stored maximum needs no codec to be refused: `new_segment`
/// answers in the call, and the replay reads the same refusal.
#[tokio::test]
async fn a_carry_above_the_stored_maximum_is_refused_in_the_call_and_in_the_replay() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let answer = ctx.new_segment(CallInput::AboveStoredMaximum, None);
            assert!(
                matches!(
                    &answer,
                    Err(DurableBodyError::NewSegment(
                        NewSegmentError::CarryValueAboveStoredMaximum
                    ))
                ),
                "{answer:?}"
            );
            let _recorded = ctx.record(|| b"1".to_vec()).await?;
            let length = Duration::from_secs(30);
            or_pend(ctx.sleep(DurableSleepRequest::after(length)).await).await?;
            Ok(DurableBodyResult::Completed(b"\"smaller\"".to_vec()))
        })
    };
    for _wake_up in 0..2 {
        let report = run_hosted(&fx, &begin(&fx).await, &body).await;
        assert!(
            !matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
            "{:?}",
            report.outcome
        );
        advance_past_the_sleep(&fx).await;
    }
    assert_eq!(quarantine_of(&fx, run).await.1, None);
}

/// A call after `new_segment` takes the step that the refusal needs, so the record
/// cannot hold the refusal: the run is held with the code raised in the body.
#[tokio::test]
async fn an_oversized_carry_with_a_call_after_new_segment_holds_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let segment = ctx.new_segment(carry_over_the_limit(), None)?;
            let _recorded = ctx.record(|| b"1".to_vec()).await?;
            Ok(segment)
        })
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::WorkflowCodeRaised,
            ..
        }
    ));
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(raised)));
}

/// `stop_steps` takes 1 to 1,000 members: none and 1,001 are refused before
/// any step is written, and the refusal quarantines the run.
#[tokio::test]
async fn stop_steps_refuses_no_member_and_more_than_a_thousand() {
    assert_eq!(
        perennial_core_model::core::defaults::STOP_STEPS_MAXIMUM,
        1_000
    );
    let fx = DurableFixture::new().await;
    for given in [0, 1_001] {
        let run = fx.start_parent(b"{}").await;
        let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
            Box::pin(async move {
                let handle = DurableHandle {
                    step_seq: 1,
                    kind: DurableStepKind::QueuedTask,
                    task_run_id: None,
                    child_workflow_run_id: None,
                };
                let _refused = ctx.stop_steps(vec![handle; given]).await;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        };
        let report = run_hosted(&fx, &begin(&fx).await, &body).await;
        assert!(
            matches!(
                report.outcome,
                DurableTurnOutcome::Quarantined {
                    reason: QuarantineReason::WorkflowCodeRaised,
                    ..
                }
            ),
            "{given} members: {:?}",
            report.outcome
        );
        let detail = fx.quarantine_text(run).await;
        let refused = format!(
            "ctx.stop_steps is refused: stop_steps takes 1..=1000 handles, got {given} \
             (COUNT_OUT_OF_RANGE)"
        );
        assert!(detail.contains(&refused), "{detail}");
        assert!(journal(&fx, run).await.is_empty());
    }
}

/// The wire entry runs the same calls as the typed methods: two runs, one
/// through each, give the same journal.
#[tokio::test]
async fn the_wire_entry_gives_the_same_journal_as_the_typed_methods() {
    let fx = DurableFixture::new().await;
    let typed_run = fx.start_parent(b"{}").await;
    let typed = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            ctx.patch_applies("fix".to_owned()).await?;
            let RecordBegun::ComputeNow(slot) = ctx.record_begin().await? else {
                panic!("a new record asks for its compute");
            };
            ctx.record_finish(slot, RecordComputed::Value(b"1".to_vec()))
                .await?;
            ctx.publish("status".to_owned(), b"\"s\"".to_vec()).await?;
            ctx.now().await?;
            ctx.new_id().await?;
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    };
    let typed_report = run_hosted(&fx, &begin(&fx).await, &typed).await;
    assert!(matches!(
        typed_report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));

    let wire_run = fx.start_parent(b"{}").await;
    let wire = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let answered = answer_of;
            answered(
                ctx.dispatch_wire(ContextCall::PatchApplies("fix".to_owned()))
                    .await,
            );
            let ContextAnswer::RecordBegun(RecordBegun::ComputeNow(slot)) =
                answered(ctx.dispatch_wire(ContextCall::RecordBegin).await)
            else {
                panic!("a new record asks for its compute");
            };
            answered(
                ctx.dispatch_wire(ContextCall::RecordFinish {
                    slot,
                    computed: RecordComputed::Value(b"1".to_vec()),
                })
                .await,
            );
            answered(
                ctx.dispatch_wire(ContextCall::Publish {
                    name: "status".to_owned(),
                    plain_value: b"\"s\"".to_vec(),
                })
                .await,
            );
            answered(ctx.dispatch_wire(ContextCall::Now).await);
            answered(ctx.dispatch_wire(ContextCall::NewId).await);
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    };
    let wire_report = run_hosted(&fx, &begin(&fx).await, &wire).await;
    assert!(matches!(
        wire_report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(journal(&fx, typed_run).await, journal(&fx, wire_run).await);
}

/// The wire entry answers `Suspended` for a call that suspends, and `Stopped`
/// for a call after the suspend: the host unwinds its body on both.
#[tokio::test]
async fn the_wire_entry_replies_suspended_then_stopped_after_a_suspend() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let replies = Arc::new(Mutex::new(Vec::new()));
    let body = {
        let replies = Arc::clone(&replies);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let replies = Arc::clone(&replies);
            Box::pin(async move {
                let first = ctx
                    .dispatch_wire(ContextCall::RunStep(echo_request()))
                    .await;
                let after = ctx.dispatch_wire(ContextCall::Now).await;
                *replies.lock().expect("the reply lock") = vec![first, after];
                std::future::pending().await
            })
        }
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    let seen = replies.lock().expect("the reply lock");
    assert!(
        matches!(seen[0], ContextReply::Suspended),
        "the call that suspends: {seen:?}"
    );
    assert!(
        matches!(seen[1], ContextReply::Stopped),
        "the call after the suspend: {seen:?}"
    );
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::DurableSuspendSwallowed,
            ..
        }
    ));
}

/// A call that fails with a database error seals the context with that
/// failure: a body that stays pending afterwards (a Rust host that waits for
/// an answer that never comes) ends the wake-up at once with the error, and
/// does not wait for the time limit of the wake-up.
#[tokio::test]
async fn a_body_that_stays_pending_after_a_broker_failure_ends_the_wake_up_at_once() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let pool = Arc::clone(&fx.pool);
    let seen = Arc::new(Mutex::new(None));
    let body = {
        let seen = Arc::clone(&seen);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let pool = Arc::clone(&pool);
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                pool.close();
                let failed = ctx.record(|| b"1".to_vec()).await;
                *seen.lock().expect("the lock") = Some(matches!(
                    failed,
                    Err(DurableBodyError::DatabaseFailureOfCall { .. })
                ));
                std::future::pending::<()>().await;
                Ok(DurableBodyResult::Completed(b"not reached".to_vec()))
            })
        }
    };
    let begun = begin(&fx).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let run = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        hosted_without_steps(),
        &body,
    );
    let ended = tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("the wake-up ends at once, long before its time limit");
    let error = ended.expect_err("the wake-up ends with the database failure of the call");
    assert!(
        matches!(error, BrokerError::Statement(_)),
        "the wake-up ends with the error of the failed statement, not a rebuilt one: {error:?}"
    );
    assert!(
        !error.is_retryable(),
        "a closed pool is a failure that the same call meets again: the engine does not retry"
    );
    assert_eq!(
        *seen.lock().expect("the lock"),
        Some(true),
        "the call of the body saw a database failure"
    );
}

/// A call between a record begin and its finish is the defect of the one-call
/// latch: the call answers the quarantine of that defect and the run ends
/// quarantined.
#[tokio::test]
async fn a_call_between_a_record_begin_and_its_finish_quarantines_the_run() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let seen = Arc::new(Mutex::new(None));
    let body = {
        let seen = Arc::clone(&seen);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                if let RecordBegun::ComputeNow(slot) = ctx.record_begin().await? {
                    let between = ctx.now().await;
                    *seen.lock().expect("lock") =
                        Some(matches!(between, Err(DurableBodyError::Quarantine(_))));
                    let _stored = ctx
                        .record_finish(slot, RecordComputed::Value(b"\"v\"".to_vec()))
                        .await;
                }
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let report = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert_eq!(*seen.lock().expect("lock"), Some(true));
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
        "{:?}",
        report.outcome
    );
}

/// Installs a one-shot `BEFORE INSERT` trigger on `perennial_workflow_run_steps`
/// that raises `SQLSTATE 40001` (serialization failure) on the first insert
/// only, using a non-transactional sequence so the rollback still consumes the
/// first shot.
async fn arm_one_shot_step_serialization_failure(fx: &DurableFixture) {
    fx.db
        .client()
        .batch_execute(
            "CREATE SEQUENCE perennial.test_seal_40001_once;
             CREATE OR REPLACE FUNCTION perennial.test_fail_first_step_40001()
             RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF nextval('perennial.test_seal_40001_once') = 1 THEN
                     RAISE EXCEPTION 'simulated serialization failure' USING ERRCODE = '40001';
                 END IF;
                 RETURN NEW;
             END;
             $$;
             CREATE TRIGGER test_fail_first_step_40001
             BEFORE INSERT ON perennial.perennial_workflow_run_steps
             FOR EACH ROW EXECUTE FUNCTION perennial.test_fail_first_step_40001();",
        )
        .await
        .expect("install one-shot 40001 trigger");
}

/// A retryable server error (`40001`, not a lost connection) on a context call
/// seals the wake-up with that exact retryable `BrokerError` even if the body
/// ignores the call error, and rearming + re-running the wake-up completes cleanly.
#[tokio::test]
async fn a_retryable_server_error_on_a_context_call_seals_for_retry_and_the_next_wake_up_completes()
{
    use perennial_core_db::db::{RefusalCause, StatementFailure};

    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    arm_one_shot_step_serialization_failure(&fx).await;

    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            // Even if a faulty body swallows the call error and returns Completed,
            // the seal wins and ends the wake-up with the original retryable BrokerError.
            let _ignored = ctx.record(|| b"\"seed\"".to_vec()).await;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    };

    let first_begun = begin(&fx).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let first_err = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first_begun,
        &options,
        hosted_without_steps(),
        &body,
    )
    .await
    .expect_err("first wake-up must fail with the sealed 40001 server error");
    assert!(
        matches!(
            &first_err,
            BrokerError::Statement(StatementFailure::StatementRefused {
                cause: RefusalCause::Server(db_err),
                ..
            }) if db_err.code().code() == "40001"
        ),
        "expected SQLSTATE 40001 server failure, got {first_err:?}"
    );
    assert!(
        first_err.is_retryable(),
        "SQLSTATE 40001 must classify as retryable: {first_err:?}"
    );

    rearm_after_a_failure(&fx, &first_begun).await;
    let second = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "second wake-up must complete cleanly: {:?}",
        second.outcome
    );
    assert_eq!(journal(&fx, run).await.len(), 1);
}

/// A body that passes the failure of a call on with `?` ends the wake-up with the
/// original failure too: the run is due again, and it is not quarantined as code
/// that raised.
#[tokio::test]
async fn a_body_that_passes_a_failure_of_a_call_on_ends_the_wake_up_with_the_original_failure() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    arm_one_shot_step_serialization_failure(&fx).await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _recorded = ctx.record(|| b"\"seed\"".to_vec()).await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    };

    let first_begun = begin(&fx).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let failed = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first_begun,
        &options,
        hosted_without_steps(),
        &body,
    )
    .await
    .expect_err("the wake-up ends with the failure of the call");
    assert!(failed.is_retryable(), "{failed:?}");

    rearm_after_a_failure(&fx, &first_begun).await;
    let second = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        second.outcome
    );
}

/// A body that catches the failure of a call and goes on: the wake-up is over,
/// so its later calls record nothing and give the same failure again. The step
/// of the failed call has no record, so a record after it would be a hole that
/// no replay matches. The next wake-up makes the calls again and completes.
#[tokio::test]
async fn a_call_after_a_failure_that_ends_the_wake_up_records_nothing_and_gives_the_failure_again()
{
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    arm_one_shot_step_serialization_failure(&fx).await;
    let replies = Arc::new(Mutex::new(Vec::new()));
    let body = {
        let replies = Arc::clone(&replies);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let replies = Arc::clone(&replies);
            Box::pin(async move {
                let charge = ctx.record(|| b"\"charge\"".to_vec()).await;
                let refund = ctx.record(|| b"\"refund\"".to_vec()).await;
                let rolled = ctx.new_segment(b"{}".to_vec(), None);
                replies.lock().expect("the lock").push(
                    [charge.err(), refund.err(), rolled.err()].map(|error| {
                        error.map_or_else(|| "answered".to_owned(), |error| format!("{error:?}"))
                    }),
                );
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };

    let first_begun = begin(&fx).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let failed = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first_begun,
        &options,
        hosted_without_steps(),
        &body,
    )
    .await
    .expect_err("the wake-up ends with the failure of the first call");
    assert!(failed.is_retryable(), "{failed:?}");
    let recorded = journal(&fx, run).await;
    assert!(
        recorded.is_empty(),
        "the call after the failure recorded nothing: {recorded:?}"
    );

    rearm_after_a_failure(&fx, &first_begun).await;
    let second = run_hosted(&fx, &begin(&fx).await, &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        second.outcome
    );
    assert_eq!(
        journal(&fx, run)
            .await
            .iter()
            .map(|step| step.0)
            .collect::<Vec<_>>(),
        [1, 2]
    );

    let replies = replies.lock().expect("the lock");
    let [charge, refund, rolled] = &replies[0];
    assert!(charge.contains("DatabaseFailureOfCall"), "{charge}");
    assert_eq!(charge, refund, "the later call gives the failure again");
    assert_eq!(charge, rolled, "new_segment gives the failure again");
    assert_eq!(replies[1], ["answered", "answered", "answered"]);
}

/// A value codec that asks a key service. While the service is down, the codec
/// fails on the operation `fails_on` of an input.
struct KeyServiceCodec {
    is_down: Arc<AtomicBool>,
    fails_on: CodecOperation,
}

impl KeyServiceCodec {
    /// Panics while the key service is down, for `operation` on an input.
    fn ask_the_key_service(&self, operation: CodecOperation, context: &CodecContext) {
        let refuses = context.role == CodecRole::Input
            && operation == self.fails_on
            && self.is_down.load(Ordering::SeqCst);
        assert!(!refuses, "the key service is down");
    }
}

impl ValueCodec for KeyServiceCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        self.ask_the_key_service(CodecOperation::Encode, context);
        data.to_vec()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        self.ask_the_key_service(CodecOperation::Decode, context);
        Some(data.to_vec())
    }
}

/// Runs the next wake-up of the fixture's run with the codec `codec`.
async fn run_with_codec(
    fx: &DurableFixture,
    codec: &Arc<dyn ValueCodec>,
    body: &dyn DurableBody,
) -> DurableWakeUpReport {
    let mut options = DurableRunOptions::for_test_url(fx.db.url());
    options.codec = Arc::clone(codec);
    run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begin(fx).await,
        &options,
        hosted_without_steps(),
        body,
    )
    .await
    .expect("the wake-up runs")
}

/// The codec fails on the input of the first step, and the body hides the
/// failure and goes on. The step has no record, and the codec can encode its
/// input later. So the next call records nothing, and the run is due again
/// after a delay with no quarantine. The next wake-up starts the step with its
/// own number.
#[tokio::test]
async fn a_body_that_goes_on_after_the_codec_refused_a_step_input_leaves_no_hole_in_the_journal() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let is_down = Arc::new(AtomicBool::new(true));
    let codec: Arc<dyn ValueCodec> = Arc::new(KeyServiceCodec {
        is_down: Arc::clone(&is_down),
        fails_on: CodecOperation::Encode,
    });
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _hidden = or_pend(ctx.run_step(echo_request()).await).await;
            let later = DurableSleepRequest::after(Duration::from_secs(5));
            or_pend(ctx.sleep(later).await).await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    };

    let refused = run_with_codec(&fx, &codec, &body).await;
    let recorded = journal(&fx, run).await;
    assert!(recorded.is_empty(), "{recorded:?} after {refused:?}");
    assert_due_again(&refused);

    is_down.store(false, Ordering::SeqCst);
    after_the_release_delay(&fx).await;
    let started = run_with_codec(&fx, &codec, &body).await;
    assert!(
        matches!(started.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        started.outcome
    );
    let recorded = journal(&fx, run).await;
    let queued = DurableStepKind::QueuedTask.to_db_code();
    assert!(
        matches!(recorded.as_slice(), [(1, kind, _)] if *kind == queued),
        "{recorded:?}"
    );
}

/// The codec fails on the input of the run itself: the worker has no answer
/// about the run, so the run is due again after a delay and is not
/// quarantined. The next wake-up, with a codec that works, runs the body.
#[tokio::test]
async fn a_run_whose_input_the_codec_fails_on_is_due_again_and_is_not_quarantined() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    store_input_with_the_header_of_a_codec(&fx, run).await;
    let is_down = Arc::new(AtomicBool::new(true));
    let failing: Arc<dyn ValueCodec> = Arc::new(KeyServiceCodec {
        is_down: Arc::clone(&is_down),
        fails_on: CodecOperation::Decode,
    });
    let without_codec: Arc<dyn ValueCodec> = Arc::new(NoValueCodec);
    let body = |_ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"\"done\"".to_vec())) })
    };

    for codec in [&failing, &without_codec] {
        assert_due_again(&run_with_codec(&fx, codec, &body).await);
        after_the_release_delay(&fx).await;
    }

    is_down.store(false, Ordering::SeqCst);
    let ended = run_with_codec(&fx, &failing, &body).await;
    assert!(
        matches!(ended.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        ended.outcome
    );
}

/// Advances the test clock past the delay of a deferred call.
async fn after_the_release_delay(fx: &DurableFixture) {
    fx.db
        .client()
        .execute(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("advance the test clock");
}

/// Gives the stored input of `run` the header of a value that a codec encoded.
async fn store_input_with_the_header_of_a_codec(fx: &DurableFixture, run: Uuid) {
    let changed = fx
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET input = set_byte(input, 0, $2) WHERE id = $1",
            &[&run, &i32::from(CODEC_HEADER_CUSTOM)],
        )
        .await
        .expect("change the header of the stored input");
    assert_eq!(changed, 1);
}

/// Asserts that the wake-up of `report` released its run with a due time.
fn assert_due_again(report: &DurableWakeUpReport) {
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
}

/// Makes the wake-up entry of `begun` due again, as the worker does after a
/// wake-up that a database failure ended.
async fn rearm_after_a_failure(fx: &DurableFixture, begun: &BegunWakeUp) {
    use crate::durable::wake_up::{rearm_wake_up, RearmWakeUpRequest};
    use perennial_core_store::workflow_engine::unbegun_wake_up::WakeUpReleaseOutcome;

    let rearmed = rearm_wake_up(
        &fx.pool,
        StatementLog::Off,
        &RearmWakeUpRequest {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
            worker_id: fx.ids.worker_id,
            claim_generation: begun.claim_generation,
            steps_recorded: 0,
            next_due_at: chrono::Utc::now() - chrono::Duration::seconds(1),
            owed_work:
                perennial_core_store::workflow_engine::unbegun_wake_up::OwedWork::MakesTheRunDueNow,
            next_route_id: None,
        },
    )
    .await
    .expect("rearm after a database failure");
    assert_eq!(rearmed, WakeUpReleaseOutcome::Released);
}

/// Settling a body end a second time on a context whose ending failure was
/// already moved out panics instead of silently answering `Open`.
#[tokio::test]
async fn a_second_settle_body_end_after_an_ending_failure_panics() {
    use crate::host::HostBodyEnd;

    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let pool = Arc::clone(&fx.pool);
    let captured: Arc<Mutex<Option<DurableContextHandle>>> = Arc::new(Mutex::new(None));
    let body = {
        let captured = Arc::clone(&captured);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let pool = Arc::clone(&pool);
            let captured = Arc::clone(&captured);
            Box::pin(async move {
                *captured.lock().expect("capture lock") = Some(ctx.clone());
                pool.close();
                let _failed = ctx.record(|| b"1".to_vec()).await;
                std::future::pending::<()>().await;
                Ok(DurableBodyResult::Completed(b"unreachable".to_vec()))
            })
        }
    };
    let begun = begin(&fx).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let first_err = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        hosted_without_steps(),
        &body,
    )
    .await
    .expect_err("first settle moves the ending failure out");
    assert!(matches!(first_err, BrokerError::Statement(_)));

    let handle = captured
        .lock()
        .expect("capture lock")
        .take()
        .expect("body captured handle");
    let panic_payload = AssertUnwindSafe(handle.settle_body_end(HostBodyEnd::Suspended))
        .catch_unwind()
        .await
        .expect_err("second settle_body_end after EndingFailure must panic");
    let message = panic_payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic_payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("");
    assert!(
        message.contains("settled its body end twice"),
        "unexpected panic message: {message:?}"
    );
}
