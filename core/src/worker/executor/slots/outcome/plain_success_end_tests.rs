//! The end of a plain success from the answer of its row in the finalize
//! batcher ([`plain_success_end`]): one test per answer, and the count of a
//! row refused at the queue bound.

use std::num::NonZeroUsize;

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::*;
use crate::core::lifecycle::{ObservedTaskState, TerminalizationKind};
use crate::core::types::TaskStatus;
use crate::failure_cause::FailureCause;
use crate::telemetry::catalog::MetricId;
use crate::telemetry::registry::SampleValue;
use crate::test_support::telemetry::WatchedTelemetry;

/// The queue bound of the refusals of these tests.
const QUEUE_BOUND: usize = 16;

fn observed() -> ObservedTaskState {
    ObservedTaskState {
        status: Some(TaskStatus::Running),
        worker_id: Some("worker-1".to_owned()),
        claimed_at: Utc.with_ymd_and_hms(2026, 12, 1, 9, 0, 0).single(),
    }
}

fn applied(task_id: Uuid) -> TerminalizationOutcome {
    TerminalizationOutcome::Applied {
        task_id,
        ordinality: Some(1),
        terminal_at: Utc::now(),
        kind: TerminalizationKind::CompleteFused,
        observed: observed(),
    }
}

/// The failure of an answer that must be an error.
fn failure_of(end: Result<FinalizeOutcome, FinalizeError>) -> FinalizeError {
    match end {
        Ok(_) => panic!("expected a finalize error, got an outcome"),
        Err(error) => error,
    }
}

/// The count of `horsies.finalize.queue_full` in `watched`.
fn queue_full_count(watched: &WatchedTelemetry) -> u64 {
    match watched.series(MetricId::FinalizeQueueFull).as_slice() {
        [] => 0,
        [(labels, SampleValue::Counter(value))] if labels.is_empty() => *value,
        other => panic!("the queue-full counter has the series {other:?}"),
    }
}

/// An applied row, and a row applied before, are finalized.
#[test]
fn an_applied_row_is_finalized() {
    let task_id = Uuid::new_v4();
    let watched = WatchedTelemetry::new();
    assert!(matches!(
        plain_success_end(task_id, Ok(applied(task_id)), &watched.telemetry),
        Ok(FinalizeOutcome::Finalized),
    ));
    assert_eq!(queue_full_count(&watched), 0);
}

/// A row whose claim is lost is refused: the writer writes nothing more.
#[test]
fn a_lost_claim_is_refused() {
    let task_id = Uuid::new_v4();
    let lost = TerminalizationOutcome::LostClaim {
        task_id,
        ordinality: Some(1),
        observed: observed(),
    };
    assert!(matches!(
        plain_success_end(task_id, Ok(lost), &WorkerTelemetry::Off),
        Ok(FinalizeOutcome::Refused),
    ));
}

/// A failed batch statement gives the failure of its error: an unknown
/// commit stays unknown.
#[test]
fn a_failed_batch_statement_keeps_its_failure() {
    let task_id = Uuid::new_v4();
    let error = failure_of(plain_success_end(
        task_id,
        Err(RowNotWritten::WriteFailed(BatchWriteError::CommitUnknown {
            detail: "the reply was lost".to_owned(),
            cause: FailureCause::Connection,
        })),
        &WorkerTelemetry::Off,
    ));
    assert_eq!(error.task_id, task_id);
    assert_eq!(error.stage, FinalizeStage::Phase1Persist);
    assert_eq!(error.failure, WriteFailure::CommitUnknown);
}

/// A span that ended in the queue leaves the row unchanged and counts no
/// full queue.
#[test]
fn a_span_ended_in_the_queue_leaves_the_row_unchanged_uncounted() {
    let task_id = Uuid::new_v4();
    let watched = WatchedTelemetry::new();
    let error = failure_of(plain_success_end(
        task_id,
        Err(RowNotWritten::SpanEndedInQueue),
        &watched.telemetry,
    ));
    assert_eq!(error.failure, WriteFailure::RowUnchanged);
    assert_eq!(queue_full_count(&watched), 0);
}

/// A row refused at the queue bound is counted once in
/// `horsies.finalize.queue_full`, then ends with the row unchanged: a held
/// end sends it again within its span, an end that is not held ends its
/// span.
#[test]
fn a_row_refused_at_the_queue_bound_is_counted_then_unchanged() {
    let task_id = Uuid::new_v4();
    let watched = WatchedTelemetry::new();
    let bound = NonZeroUsize::new(QUEUE_BOUND).expect("the test bound is not zero");
    let error = failure_of(plain_success_end(
        task_id,
        Err(RowNotWritten::QueueFull { bound }),
        &watched.telemetry,
    ));
    assert_eq!(queue_full_count(&watched), 1);
    assert_eq!(error.task_id, task_id);
    assert_eq!(error.stage, FinalizeStage::Phase1Persist);
    assert_eq!(error.failure, WriteFailure::RowUnchanged);
    assert!(
        error.message.contains("held 16 rows, its bound"),
        "{}",
        error.message
    );
}

/// The worker stop that cancelled the statement or the send ends the write
/// refused.
#[test]
fn a_write_cancelled_at_the_stop_is_refused() {
    for stopped in [
        RowNotWritten::StatementCancelledAtStop,
        RowNotWritten::NotSentAtStop,
    ] {
        let error = failure_of(plain_success_end(
            Uuid::new_v4(),
            Err(stopped.clone()),
            &WorkerTelemetry::Off,
        ));
        assert_eq!(error.failure, WriteFailure::Refused, "{stopped:?}");
    }
}

/// The span of the held ends of the tests of a cancelled replication wait.
const HELD_SPAN: Duration = Duration::from_secs(4);

/// The answer of a row whose statement committed on the primary only: the
/// server cancelled its wait for synchronous replication (a cancel request
/// at the end-write deadline), so the core read the reply as an unknown
/// outcome (`UnknownOutcomeCause::ReplicationWaitCancelled`).
fn replication_wait_cancelled() -> RowAnswer {
    Err(RowNotWritten::WriteFailed(BatchWriteError::from(
        &crate::db::StatementFailure::OutcomeUnknown {
            statement: "complete_plain_successes",
            cause: crate::db::UnknownOutcomeCause::ReplicationWaitCancelled,
        },
    )))
}

/// The answer of a send that finds its own committed end. Migration 1027
/// makes the commit of that answer wait for synchronous replication, so a
/// reply with no warning confirms the earlier commit on the standbys.
fn already_applied(task_id: Uuid) -> TerminalizationOutcome {
    TerminalizationOutcome::AlreadyApplied {
        task_id,
        ordinality: Some(1),
        terminal_at: Utc::now(),
        kind: TerminalizationKind::CompleteFused,
        observed: observed(),
    }
}

/// One held end of a span of [`HELD_SPAN`] and the held ends that hold it.
fn held_end() -> (EndHold, crate::worker::held_ends::HeldEnds) {
    use crate::core::config::{HeldResultsBudget, ResolvedHeldResults};
    use crate::worker::end_write_span::{HeldSpan, SingleSendSpan};
    use crate::worker::held_ends::{HeldEnds, HeldEndsCapacity};
    let budget = HeldResultsBudget::new(ByteSize::from_bytes(1_000))
        .expect("1000 bytes is a budget in its bound");
    let ends = HeldEnds::new(
        HeldEndsCapacity::of_count(NonZeroUsize::new(1).expect("1 is not zero")),
        ResolvedHeldResults::Budget(budget),
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    );
    let hold = EndHolding::new(
        ends.clone(),
        HeldSpan::of_config(HELD_SPAN, HELD_SPAN),
        SingleSendSpan::of_config(HELD_SPAN, HELD_SPAN),
    )
    .hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    (hold, ends)
}

/// The sends of one held plain success whose send number `n` gets the row
/// answer `answer(n)`, each read by [`plain_success_end`]: the outcome of
/// the stage and the count of sends.
async fn held_plain_success_sends(
    task_id: Uuid,
    answer: impl Fn(u32) -> RowAnswer,
) -> (StageOutcome<FinalizeOutcome>, u32) {
    let (hold, ends) = held_end();
    let mut sends = 0_u32;
    let outcome = send_within_span(
        &hold,
        StageStart::First,
        StageSends::WithinSpan,
        &ends,
        |send: EndSend| {
            sends += 1;
            let end = plain_success_end(task_id, answer(send.number), &WorkerTelemetry::Off);
            async move { end }
        },
        |_again: SendAgain<'_>| {},
    )
    .await;
    (outcome, sends)
}

/// A cancelled wait for synchronous replication is an unknown commit that
/// another send can clear: the row may be on the primary only, so the end
/// is never read as written.
#[test]
fn a_cancelled_replication_wait_is_an_unknown_commit_that_a_send_can_clear() {
    let task_id = Uuid::new_v4();
    let error = failure_of(plain_success_end(
        task_id,
        replication_wait_cancelled(),
        &WorkerTelemetry::Off,
    ));
    assert_eq!(error.failure, WriteFailure::CommitUnknown);
    assert!(error.retryable());
}

/// A held end whose first send answers with a cancelled replication wait
/// keeps its hold and is sent again; the answer of the second send, whose
/// commit waited, settles it.
#[tokio::test(start_paused = true)]
async fn a_cancelled_replication_wait_keeps_the_held_end_until_a_later_send_settles_it() {
    let task_id = Uuid::new_v4();
    let (outcome, sends) = held_plain_success_sends(task_id, |number| match number {
        0 => replication_wait_cancelled(),
        _ => Ok(already_applied(task_id)),
    })
    .await;
    assert!(matches!(
        outcome,
        StageOutcome::Applied(FinalizeOutcome::Finalized)
    ));
    assert_eq!(sends, 2);
}

/// While every send answers with a cancelled replication wait, the held end
/// is never settled as written: its span ends with the commit unknown.
#[tokio::test(start_paused = true)]
async fn an_end_whose_every_replication_wait_is_cancelled_ends_its_span_unknown() {
    let task_id = Uuid::new_v4();
    let (outcome, sends) =
        held_plain_success_sends(task_id, |_number| replication_wait_cancelled()).await;
    assert!(matches!(
        outcome,
        StageOutcome::SpanEnded(FailedSends {
            left: crate::events::SpanEndState::CommitUnknown,
            ..
        })
    ));
    assert!(sends >= 2, "{sends} sends");
}
