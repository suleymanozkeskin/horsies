//! The resend rule of the end path, with a scripted batch write and the
//! tokio clock paused: one test per outcome of [`write_held_end`], the waits
//! between sends, the wake of a confirmation of liveness after a loss, the
//! end that takes the place of one that cannot be stored, and the answer of
//! each batcher outcome.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::broker::terminalization::{EndTaskRunBatchOutcome, EndTaskRunKind};
use crate::catalog::BuiltInCode;
use crate::core::config::ByteSize;
use crate::core::lifecycle::AttemptFence;
use crate::db::{Transience, WorkDeadline};
use crate::failure_cause::FailureCause;
use crate::worker::finalize_batch::EndBatch;
use crate::worker::held_ends::{test_held_ends_bounded, test_held_ends_on, HeldEndsBounds};
use crate::worker::liveness::{EndPathStopSeen, LivenessState};
use crate::worker::reconnect_flush::{JitterFraction, LockRegains};

/// `T_self` of the stores of these tests.
const SELF_STOP_AFTER: Duration = Duration::from_secs(10);

/// What the scripted write answers to one send.
#[derive(Debug, Clone)]
enum Planned {
    Apply,
    FindItsCommit,
    Fail(EndBatchWriteError),
    /// The codec refuses each result: the send fails while an end of its
    /// batch holds one, and applies when none does.
    RefuseResults,
}

/// A batch write that answers each send by its script, then by `after`,
/// and keeps the instant and the ends of each send.
#[derive(Clone)]
struct ScriptedWrite {
    script: Arc<Mutex<VecDeque<Planned>>>,
    after: Planned,
    sends: Arc<Mutex<Vec<Instant>>>,
    sent: Arc<Mutex<Vec<EndTaskRunItem>>>,
}

impl ScriptedWrite {
    fn new(script: Vec<Planned>, after: Planned) -> Self {
        Self {
            script: Arc::new(Mutex::new(script.into())),
            after,
            sends: Arc::new(Mutex::new(Vec::new())),
            sent: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// The ends of the sends, in their order.
    fn sent(&self) -> Vec<EndTaskRunItem> {
        self.sent
            .lock()
            .expect("the sent lock is not poisoned")
            .clone()
    }

    /// The instants of the sends, from `start`.
    fn sends_after(&self, start: Instant) -> Vec<Duration> {
        self.sends
            .lock()
            .expect("the sends lock is not poisoned")
            .iter()
            .map(|at| at.duration_since(start))
            .collect()
    }
}

impl EndBatchWriter for ScriptedWrite {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        self.sends
            .lock()
            .expect("the sends lock is not poisoned")
            .push(Instant::now());
        self.sent
            .lock()
            .expect("the sent lock is not poisoned")
            .extend_from_slice(batch.items());
        let planned = self
            .script
            .lock()
            .expect("the script lock is not poisoned")
            .pop_front()
            .unwrap_or_else(|| self.after.clone());
        match planned {
            Planned::Apply => Ok(answered(batch, &applied())),
            Planned::FindItsCommit => Ok(answered(
                batch,
                &EndTaskRunItemOutcome::AlreadyApplied {
                    ended_at: DateTime::<Utc>::UNIX_EPOCH,
                    next_attempt: None,
                    retry_due_at: None,
                },
            )),
            Planned::Fail(error) => Err(error),
            Planned::RefuseResults => match batch.items().iter().any(holds_result) {
                true => Err(unstorable(RowFault::ValueRefusedByCodec)),
                false => Ok(answered(batch, &applied())),
            },
        }
    }
}

/// The answer of a batch write that gave `outcome` to each end of `batch`.
fn answered(batch: &EndBatch, outcome: &EndTaskRunItemOutcome) -> EndTaskRunBatchOutcome {
    EndTaskRunBatchOutcome {
        results: batch
            .items()
            .iter()
            .map(|item| (item.task_run_id, outcome.clone()))
            .collect(),
        emitted_notices: false,
        waited_for_replication: false,
    }
}

fn holds_result(item: &EndTaskRunItem) -> bool {
    matches!(item.kind, EndTaskRunKind::Completed { result: Some(_) })
}

/// The refusal of a row for `fault`.
fn unstorable(fault: RowFault) -> EndBatchWriteError {
    EndBatchWriteError::RowUnstorable {
        fault,
        detail: "the row is refused".to_owned(),
    }
}

fn applied() -> EndTaskRunItemOutcome {
    EndTaskRunItemOutcome::Applied {
        ended_at: DateTime::<Utc>::UNIX_EPOCH,
        next_attempt: None,
        retry_due_at: None,
        converted_to_result_too_large: false,
        dropped_oversized_error_data: false,
    }
}

fn not_sent() -> Planned {
    Planned::Fail(EndBatchWriteError::NotSent {
        transience: Transience::Transient,
        detail: "the database is down".to_owned(),
        cause: FailureCause::Connection,
    })
}

fn reply_lost() -> Planned {
    Planned::Fail(EndBatchWriteError::OutcomeUnknown {
        detail: "the reply was lost".to_owned(),
        cause: FailureCause::Connection,
    })
}

fn refused_for_good() -> EndBatchWriteError {
    EndBatchWriteError::Refused {
        transience: Transience::Permanent,
        detail: "a check constraint refused the row".to_owned(),
        sqlstate: Some("23514".to_owned()),
        cause: FailureCause::Connection,
    }
}

fn item() -> EndTaskRunItem {
    let fence = AttemptFence::new(Uuid::new_v4(), 1, 1, 1).expect("a valid fence");
    EndTaskRunItem::worker_completed(fence, 1, Some(b"\"done\"".to_vec()))
}

fn batcher_on(write: &ScriptedWrite) -> FinalizeBatcher<ScriptedWrite> {
    FinalizeBatcher::new(
        write.clone(),
        NonZeroUsize::MIN,
        64,
        LockRegains::with_fixed_jitter(JitterFraction::of(0.0)),
    )
}

/// A store of 64 seats with `T_self` of [`SELF_STOP_AFTER`], sharing the
/// confirmations of `batcher`.
fn store_for(state: &LivenessState, batcher: &FinalizeBatcher<ScriptedWrite>) -> HeldEnds {
    test_held_ends_on(state.gate(), batcher.regains().clone(), SELF_STOP_AFTER)
}

fn liveness() -> LivenessState {
    LivenessState::new(CancellationToken::new())
}

/// An end whose first send applies is written once, and its hold ends.
#[tokio::test(start_paused = true)]
async fn an_end_whose_first_send_applies_is_written_once_and_its_hold_ends() {
    let write = ScriptedWrite::new(vec![], Planned::Apply);
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(written, HeldEndWrite::Written(applied()));
    assert_eq!(write.sends_after(start), vec![Duration::ZERO]);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// A send that may clear is sent again after waits of 0.5, 1, 2 and 4 s
/// until a send applies; the end is held while it waits.
#[tokio::test(start_paused = true)]
async fn a_send_that_may_clear_is_sent_again_after_doubling_waits_until_it_applies() {
    let write = ScriptedWrite::new(
        vec![not_sent(), not_sent(), not_sent(), not_sent()],
        Planned::Apply,
    );
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    let (written, held_while_waiting) =
        tokio::join!(write_held_end(&batcher, &ends, item()), async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            ends.held().0
        },);

    assert_eq!(written, HeldEndWrite::Written(applied()));
    assert_eq!(held_while_waiting, 1);
    assert_eq!(
        write.sends_after(start),
        [0, 500, 1_500, 3_500, 7_500]
            .map(Duration::from_millis)
            .to_vec()
    );
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// The wait after the n-th failed send: 0.5 s doubled, at most 5 s.
#[test]
fn the_wait_doubles_from_the_first_wait_up_to_the_longest_wait() {
    let waits: Vec<Duration> = [1, 2, 3, 4, 5, 6, 40, u32::MAX]
        .into_iter()
        .map(wait_after)
        .collect();
    assert_eq!(
        waits,
        [500, 1_000, 2_000, 4_000, 5_000, 5_000, 5_000, 5_000]
            .map(Duration::from_millis)
            .to_vec()
    );
}

/// A send whose reply was lost is sent again, and the replay finds its own
/// commit: the end is written once.
#[tokio::test(start_paused = true)]
async fn a_send_whose_reply_was_lost_is_sent_again_and_finds_its_commit() {
    let write = ScriptedWrite::new(vec![reply_lost()], Planned::FindItsCommit);
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(
        written,
        HeldEndWrite::Written(EndTaskRunItemOutcome::AlreadyApplied {
            ended_at: DateTime::<Utc>::UNIX_EPOCH,
            next_attempt: None,
            retry_due_at: None,
        })
    );
    assert_eq!(write.sends_after(Instant::now()).len(), 2);
}

/// A send refused for good is not sent again; the state keeps a lost reply
/// of an earlier send.
#[tokio::test(start_paused = true)]
async fn a_send_refused_for_good_is_not_sent_again() {
    let write = ScriptedWrite::new(vec![reply_lost()], Planned::Fail(refused_for_good()));
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(
        written,
        HeldEndWrite::Refused {
            error: refused_for_good(),
            sends: 2,
            left: SpanEndState::CommitUnknown,
        }
    );
    assert_eq!(write.sends_after(Instant::now()).len(), 2);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// The error code and the message of a failed end with no error data and no
/// retry; any other end ends the test.
fn bare_failure_of(item: &EndTaskRunItem) -> (&str, &str) {
    match &item.kind {
        EndTaskRunKind::Failed {
            error_code,
            error_message: Some(message),
            error_data: None,
            retry: None,
        } => (error_code.as_str(), message.as_str()),
        other @ (EndTaskRunKind::Failed { .. }
        | EndTaskRunKind::Completed { .. }
        | EndTaskRunKind::Cancelled { .. }
        | EndTaskRunKind::DeadlinePassed { .. }) => {
            panic!("expected a failed end with a message only, got {other:?}")
        }
    }
}

/// A codec that refuses the result of a run may work again: the end is sent
/// again as it is for one half of `T_self` (10 s), by the waits of the resend
/// rule. The first refusal after that puts a failed end in its place, sent at
/// once, so the run ends before the worker would stop.
#[tokio::test(start_paused = true)]
async fn a_result_that_the_codec_refuses_for_half_of_t_self_ends_its_run_as_failed() {
    let write = ScriptedWrite::new(vec![], Planned::RefuseResults);
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(written, HeldEndWrite::ReplacementWritten(applied()));
    assert_eq!(
        write.sends_after(start),
        [0, 500, 1_500, 3_500, 7_500, 7_500]
            .map(Duration::from_millis)
            .to_vec()
    );
    let sent = write.sent();
    assert!(sent[..5].iter().all(holds_result), "{sent:?}");
    let (code, message) = bare_failure_of(&sent[5]);
    assert_eq!(code, BuiltInCode::WorkerSerializationError.as_str());
    assert!(message.contains("the row is refused"), "{message}");
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// A codec that works again within one half of `T_self` stores the result
/// that the attempt reported.
#[tokio::test(start_paused = true)]
async fn a_codec_that_works_again_stores_the_reported_result() {
    let write = ScriptedWrite::new(
        vec![Planned::RefuseResults, Planned::RefuseResults],
        Planned::Apply,
    );
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let reported = item();

    let written = write_held_end(&batcher, &ends, reported.clone()).await;

    assert_eq!(written, HeldEndWrite::Written(applied()));
    assert_eq!(
        write.sent(),
        vec![reported.clone(), reported.clone(), reported]
    );
}

/// An end whose content the server refuses is refused again however often it
/// is sent: a failed end takes its place at once.
#[tokio::test(start_paused = true)]
async fn an_end_whose_content_is_refused_is_replaced_at_once() {
    let write = ScriptedWrite::new(
        vec![Planned::Fail(unstorable(RowFault::ContentRefused))],
        Planned::Apply,
    );
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(written, HeldEndWrite::ReplacementWritten(applied()));
    assert_eq!(write.sends_after(start), vec![Duration::ZERO; 2]);
    let sent = write.sent();
    let (code, message) = bare_failure_of(&sent[1]);
    assert_eq!(code, BuiltInCode::WorkerSerializationError.as_str());
    assert!(message.contains("the row is refused"), "{message}");
}

/// An end that takes the place of another and is refused too has no further
/// one: the sends end, and the state keeps a lost reply of an earlier send.
#[tokio::test(start_paused = true)]
async fn a_replacement_that_is_refused_too_ends_the_sends() {
    let write = ScriptedWrite::new(
        vec![reply_lost()],
        Planned::Fail(unstorable(RowFault::ContentRefused)),
    );
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(
        written,
        HeldEndWrite::Refused {
            error: unstorable(RowFault::ContentRefused),
            sends: 3,
            left: SpanEndState::CommitUnknown,
        }
    );
    assert_eq!(write.sent().len(), 3);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// An end that no send writes is sent again until it was held for
/// `T_self`; then it asks the worker to stop by the liveness rule (the
/// claim gate closes), no send starts at or after the bound, and its hold
/// ends. Waits: 0.5, 1, 2, 4 s, then the 2.5 s left.
#[tokio::test(start_paused = true)]
async fn an_end_held_for_t_self_asks_the_worker_to_stop_and_no_send_starts_after_it() {
    let write = ScriptedWrite::new(vec![], not_sent());
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();
    let end = item();
    let task_run_id = end.task_run_id;

    let written = write_held_end(&batcher, &ends, end).await;

    let stop = EndPathStop::PastSelfStop {
        subject: EndSubject::TaskRun(task_run_id),
        held_for: SELF_STOP_AFTER,
        self_stop_after: SELF_STOP_AFTER,
    };
    assert_eq!(
        written,
        HeldEndWrite::ReachedSelfStop {
            stop,
            sends: 5,
            left: SpanEndState::RowUnchanged,
        }
    );
    assert_eq!(
        write.sends_after(start),
        [0, 500, 1_500, 3_500, 7_500]
            .map(Duration::from_millis)
            .to_vec()
    );
    assert_eq!(start.elapsed(), SELF_STOP_AFTER);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::Requested(stop));
    assert!(!state.is_claim_allowed());
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// Once a send may have committed, the state that the sends left stays
/// unknown, whatever the sends after it gave.
#[tokio::test(start_paused = true)]
async fn a_lost_reply_keeps_the_commit_unknown_up_to_the_self_stop() {
    let write = ScriptedWrite::new(vec![not_sent(), reply_lost()], not_sent());
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);

    let written = write_held_end(&batcher, &ends, item()).await;

    match written {
        HeldEndWrite::ReachedSelfStop { left, .. } => {
            assert_eq!(left, SpanEndState::CommitUnknown);
        }
        other @ (HeldEndWrite::Written(_)
        | HeldEndWrite::ReplacementWritten(_)
        | HeldEndWrite::Refused { .. }
        | HeldEndWrite::BatcherClosed { .. }
        | HeldEndWrite::StoreAtBound(_)) => panic!("expected the self-stop, got {other:?}"),
    }
}

/// A confirmation of liveness after a loss wakes an end that waits between
/// two sends: with a jitter of 0 it is sent at the confirmation, and the
/// waits start again from the first wait.
#[tokio::test(start_paused = true)]
async fn a_confirmation_of_liveness_wakes_a_waiting_end_and_its_waits_start_again() {
    let write = ScriptedWrite::new(
        vec![not_sent(), not_sent(), not_sent(), not_sent()],
        Planned::Apply,
    );
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    // Sends at 0, 0.5 and 1.5 s; the wait after the third ends at 3.5 s.
    let (written, ()) = tokio::join!(write_held_end(&batcher, &ends, item()), async {
        tokio::time::sleep(Duration::from_millis(2_000)).await;
        batcher.regains().note();
    },);

    assert_eq!(written, HeldEndWrite::Written(applied()));
    assert_eq!(
        write.sends_after(start),
        [0, 500, 1_500, 2_000, 2_500]
            .map(Duration::from_millis)
            .to_vec()
    );
}

/// A batcher that closed ends the sends of a held end: nothing was written,
/// and the row waits for recovery.
#[tokio::test(start_paused = true)]
async fn a_closed_batcher_ends_the_sends() {
    let write = ScriptedWrite::new(vec![], Planned::Apply);
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    assert_eq!(
        batcher.close(Duration::from_secs(1)).await,
        crate::worker::finalize_batch::CloseReport::FlushersDrained
    );

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(
        written,
        HeldEndWrite::BatcherClosed {
            sends: 0,
            left: SpanEndState::RowUnchanged,
        }
    );
    assert!(write.sends_after(Instant::now()).is_empty());
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// An end that does not fit the store is not sent, and the worker is asked
/// to stop by the liveness rule.
#[tokio::test(start_paused = true)]
async fn an_end_that_does_not_fit_the_store_is_not_sent_and_asks_the_stop() {
    let write = ScriptedWrite::new(vec![], Planned::Apply);
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = test_held_ends_bounded(
        NonZeroUsize::MIN,
        HeldEndsBounds::of(NonZeroUsize::MIN, ByteSize::from_bytes(16)),
        state.gate(),
    );
    let end = item();
    let task_run_id = end.task_run_id;

    let written = write_held_end(&batcher, &ends, end).await;

    let HeldEndWrite::StoreAtBound(stop) = written else {
        panic!("expected the store bound, got {written:?}");
    };
    assert!(
        matches!(
            stop,
            EndPathStop::StoreBytesAtBound { subject: EndSubject::TaskRun(id), .. }
                if id == task_run_id
        ),
        "{stop:?}"
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::Requested(stop));
    assert!(write.sends_after(Instant::now()).is_empty());
}

/// Each batcher outcome has its answer: a failure that may clear gives its
/// item back with the state it left, a full queue gives the item back with
/// the row unchanged, a failure for good is refused, and a span that ended
/// or a closed batcher end the sends.
#[test]
fn each_batcher_outcome_has_its_answer() {
    let may_clear = |submitted: SubmitOutcome| match answer_of(submitted, RowBatching::Batchable) {
        SendAnswer::MayClear {
            next_batching,
            this_send,
            ..
        } => Some((next_batching, this_send)),
        SendAnswer::Written(_)
        | SendAnswer::Unstorable { .. }
        | SendAnswer::Refused(_)
        | SendAnswer::ReachedSelfStop
        | SendAnswer::BatcherClosed => None,
    };
    let failed = |error: EndBatchWriteError| SubmitOutcome::Failed {
        error,
        next_batching: RowBatching::Alone,
        item: item(),
    };
    for (error, left) in [
        (not_sent(), SpanEndState::RowUnchanged),
        (reply_lost(), SpanEndState::CommitUnknown),
        (
            Planned::Fail(EndBatchWriteError::CancelledAtDeadline),
            SpanEndState::CommitUnknown,
        ),
    ] {
        let Planned::Fail(error) = error else {
            unreachable!("every case is a failure");
        };
        assert_eq!(may_clear(failed(error)), Some((RowBatching::Alone, left)));
    }
    assert_eq!(
        may_clear(SubmitOutcome::QueueFull { item: item() }),
        Some((RowBatching::Batchable, SpanEndState::RowUnchanged))
    );
    assert!(matches!(
        answer_of(failed(refused_for_good()), RowBatching::Batchable),
        SendAnswer::Refused(_)
    ));
    assert!(matches!(
        answer_of(
            failed(EndBatchWriteError::Validation(
                "two rows of one task run".to_owned()
            )),
            RowBatching::Batchable
        ),
        SendAnswer::Refused(_)
    ));
    assert!(matches!(
        answer_of(
            SubmitOutcome::NotWritten(RowNotWritten::SpanEndedInQueue),
            RowBatching::Batchable
        ),
        SendAnswer::ReachedSelfStop
    ));
    assert!(matches!(
        answer_of(
            SubmitOutcome::NotWritten(RowNotWritten::Closed),
            RowBatching::Batchable
        ),
        SendAnswer::BatcherClosed
    ));
    assert!(matches!(
        answer_of(SubmitOutcome::Written(applied()), RowBatching::Batchable),
        SendAnswer::Written(_)
    ));
}

/// An end that cannot be stored comes back with its item and its fault: the
/// send loop decides whether it is sent again or replaced.
#[test]
fn an_end_that_cannot_be_stored_comes_back_with_its_fault() {
    let reported = item();
    let submitted = SubmitOutcome::Failed {
        error: unstorable(RowFault::ErrorCodeNotRegistered),
        next_batching: RowBatching::Alone,
        item: reported.clone(),
    };

    let answer = answer_of(submitted, RowBatching::Batchable);

    assert!(
        matches!(
            &answer,
            SendAnswer::Unstorable {
                item,
                next_batching: RowBatching::Alone,
                fault: RowFault::ErrorCodeNotRegistered,
                ..
            } if *item == reported
        ),
        "{answer:?}"
    );
}
