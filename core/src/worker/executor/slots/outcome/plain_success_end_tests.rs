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
