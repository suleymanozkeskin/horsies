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
        Err(RowNotWritten::WriteFailed {
            error: BatchWriteError::CommitUnknown {
                detail: "the reply was lost".to_owned(),
                cause: FailureCause::Connection,
            },
            next_send: RowBatching::Batchable,
        }),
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
    Err(RowNotWritten::WriteFailed {
        error: BatchWriteError::from(&crate::db::StatementFailure::OutcomeUnknown {
            statement: "complete_plain_successes",
            cause: crate::db::UnknownOutcomeCause::ReplicationWaitCancelled,
        }),
        next_send: RowBatching::Batchable,
    })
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

/// The statement bound `I` of the batcher of the stage batching test.
const STAGE_STATEMENT_BOUND: Duration = Duration::from_secs(1);

/// A batch write whose first `cancelled` statements the core cancelled at
/// their end-write deadline; every later statement applies its rows. It
/// notes the task ids of each statement.
struct CancelledThenApplied {
    cancelled: usize,
    statements: Arc<Mutex<Vec<Vec<Uuid>>>>,
}

impl SuccessBatchWrite for CancelledThenApplied {
    fn worker_id_bytes(&self) -> ByteSize {
        ByteSize::from_bytes(36)
    }

    async fn write(
        &self,
        batch: &crate::worker::finalize_batch::SuccessBatch,
        _span_end: crate::worker::finalize_batch::SpanEnd,
    ) -> Result<
        crate::worker::finalize_batch::BatchOutcomes,
        crate::worker::finalize_batch::BatchFailure,
    > {
        use crate::worker::finalize_batch::{BatchFailure, BatchOutcomes, DeadlineCancel};
        let index = {
            let mut statements = self
                .statements
                .lock()
                .expect("the statements lock is not poisoned");
            statements.push(batch.rows().iter().map(|row| row.task_id).collect());
            statements.len() - 1
        };
        match index < self.cancelled {
            true => Err(BatchFailure::CancelledAtDeadline(DeadlineCancel {
                transience: Transience::Transient,
                detail: "cancelled after the bound of 1s: canceling statement due to user request"
                    .to_owned(),
                server_error: crate::failure_cause::ServerErrorFacts::new(
                    tokio_postgres::error::SqlState::QUERY_CANCELED,
                    "canceling statement due to user request".to_owned(),
                ),
            })),
            false => BatchOutcomes::for_batch(
                batch,
                batch
                    .rows()
                    .iter()
                    .map(|row| applied(row.task_id))
                    .collect(),
            )
            .map_err(BatchFailure::Failed),
        }
    }
}

/// The sends of one held plain success of `task_id` within the span of
/// `hold`, as the outcome writer sends them: one [`StageBatching`] for the
/// stage, each answer read by [`plain_success_end`].
async fn plain_success_stage(
    hold: &EndHold,
    ends: &crate::worker::held_ends::HeldEnds,
    batcher: &FinalizeBatcher<CancelledThenApplied>,
    task_id: Uuid,
) -> StageOutcome<FinalizeOutcome> {
    let batching = StageBatching::batchable();
    send_within_span(
        hold,
        StageStart::First,
        StageSends::WithinSpan,
        ends,
        |send: EndSend| {
            let row = PlainSuccess {
                task_id,
                claimed_at: Utc::now(),
                result_json: r#"{"__type":"ok","value":1}"#.into(),
                placement: AttemptPlacement::NotObserved,
            };
            let span_end = Instant::now() + send.span_left;
            let batching = &batching;
            async move {
                let answer = batching.send(batcher, row, span_end).await;
                plain_success_end(task_id, answer, &WorkerTelemetry::Off)
            }
        },
        |_again: SendAgain<'_>| {},
    )
    .await
}

/// Two held plain successes whose first sends share one statement, which
/// the core cancels at its end-write deadline; the write of each row alone
/// that follows is cancelled too. The stage batching of each end then keeps
/// `AloneAfterDeadline`: the next sends of the two ends, at the same
/// instant, are two statements of one row each, and both ends are written.
#[tokio::test(start_paused = true)]
async fn the_sends_of_an_end_after_a_deadline_cancel_of_its_batch_go_alone() {
    use crate::db::{PoolSizing, Reserve, WORKER_RESERVED_CONNECTIONS};
    use crate::worker::end_write_span::{HeldSpan, SingleSendSpan};
    use crate::worker::finalize_batch::FlusherBound;
    let statements = Arc::new(Mutex::new(Vec::new()));
    let one_flusher = PoolSizing::new(4, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS))
        .expect("a pool of 4 keeps a batch connection");
    let batcher = FinalizeBatcher::new(
        CancelledThenApplied {
            cancelled: 3,
            statements: Arc::clone(&statements),
        },
        STAGE_STATEMENT_BOUND,
        NonZeroUsize::new(QUEUE_BOUND).expect("the queue bound is not zero"),
        FlusherBound::of_worker_pool(&one_flusher).expect("a pool of 4 leaves a flusher"),
    );
    let ends = crate::worker::held_ends::test_held_ends();
    let holding = EndHolding::new(
        ends.clone(),
        HeldSpan::of_config(HELD_SPAN, HELD_SPAN),
        SingleSendSpan::of_config(STAGE_STATEMENT_BOUND, HELD_SPAN),
    );
    let task_ids = [Uuid::new_v4(), Uuid::new_v4()];
    let stages: Vec<tokio::task::JoinHandle<StageOutcome<FinalizeOutcome>>> = task_ids
        .iter()
        .map(|task_id| {
            let hold = holding.hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
            let (ends, batcher, task_id) = (ends.clone(), batcher.clone(), *task_id);
            tokio::spawn(async move { plain_success_stage(&hold, &ends, &batcher, task_id).await })
        })
        .collect();

    for stage in stages {
        let outcome = stage.await.expect("the stage task ends without a panic");
        assert!(matches!(
            outcome,
            StageOutcome::Applied(FinalizeOutcome::Finalized)
        ));
    }
    let [first, second] = task_ids;
    assert_eq!(
        *statements
            .lock()
            .expect("the statements lock is not poisoned"),
        vec![
            vec![first, second],
            vec![first],
            vec![second],
            vec![first],
            vec![second],
        ]
    );
}
