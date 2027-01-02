//! The resend rule of the end path, with a scripted batch write and the
//! tokio clock paused: one test per outcome of [`write_held_end`], the waits
//! between sends, the wake of a confirmation of liveness after a loss, the
//! bounds of the held end store, the end that takes the place of one that
//! cannot be stored, and the answer of each batcher outcome.

use std::collections::{HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use futures::future::join_all;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::worker::finalize_batch::{BatchLocks, EndBatch};
use crate::worker::held_ends::{test_held_ends_bounded, test_held_ends_on};
use crate::worker::liveness::{EndPathStopSeen, LivenessState};
use crate::worker::reconnect_flush::{JitterFraction, LockRegains};
use perennial_core_db::db::failure_cause::FailureCause;
use perennial_core_db::db::{
    CheckoutFailure, NotSentCause, PoolRole, RefusalCause, StatementFailure, Transience,
    WorkDeadline,
};
use perennial_core_db::db_test_support::errors::raised_server_error;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::terminalization::{EndTaskRunBatchOutcome, EndTaskRunKind};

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

/// A batch write that waits for a lock until `lock_is_gone`: until then the
/// server cancels each send at its deadline.
struct WriteBehindALock {
    lock_is_gone: Instant,
}

impl EndBatchWriter for WriteBehindALock {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let cancelled_at = Instant::now() + deadline.bound();
        if self.lock_is_gone > cancelled_at {
            tokio::time::sleep_until(cancelled_at).await;
            return Err(EndBatchWriteError::CancelledAtDeadline);
        }
        tokio::time::sleep_until(self.lock_is_gone).await;
        Ok(answered(batch, &applied()))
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
        held: Vec::new(),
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
/// until a send applies; the end is held while it waits. `T_self` is far.
#[tokio::test(start_paused = true)]
async fn a_send_that_may_clear_is_sent_again_after_doubling_waits_until_it_applies() {
    let write = ScriptedWrite::new(
        vec![not_sent(), not_sent(), not_sent(), not_sent()],
        Planned::Apply,
    );
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = test_held_ends_on(
        state.gate(),
        batcher.regains().clone(),
        Duration::from_secs(120),
    );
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

/// The wait within the span: the backoff, at most half of the time left
/// while two first waits remain, then at most the time left.
#[test]
fn the_wait_is_at_most_half_the_time_left_until_two_first_waits_remain() {
    let second = Duration::from_secs(1);
    let first = END_RESEND_FIRST_WAIT;
    let longest = END_RESEND_LONGEST_WAIT;
    let just_below = 2 * first - Duration::from_millis(1);
    for (backoff, time_left, wait) in [
        (longest, 60 * second, longest),
        (longest, 10 * second, longest),
        (longest, 4 * second, 2 * second),
        (longest, 2 * first, first),
        (first, 60 * second, first),
        (longest, just_below, just_below),
        (first, just_below, first),
        (longest, Duration::ZERO, Duration::ZERO),
    ] {
        assert_eq!(
            wait_within_span(backoff, time_left),
            wait,
            "backoff {backoff:?}, {time_left:?} left"
        );
    }
}

/// A batch write on a database that is down until the instant `up_at`.
struct DownUntil {
    up_at: Instant,
}

impl EndBatchWriter for DownUntil {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        match Instant::now() < self.up_at {
            true => Err(EndBatchWriteError::NotSent {
                transience: Transience::Transient,
                detail: "the database is down".to_owned(),
                cause: FailureCause::Connection,
            }),
            false => Ok(answered(batch, &applied())),
        }
    }
}

/// A database that answers again 2 s before the self-stop instant of an end,
/// while the wait of the backoff is longer than that, still gets a send: the
/// end is written, and the worker is not asked to stop.
#[tokio::test(start_paused = true)]
async fn a_database_that_answers_again_shortly_before_the_self_stop_gets_a_send() {
    for self_stop_after in [Duration::from_secs(120), SELF_STOP_AFTER] {
        let start = Instant::now();
        let writer = DownUntil {
            up_at: start + self_stop_after - Duration::from_secs(2),
        };
        let regains = LockRegains::with_fixed_jitter(JitterFraction::of(0.0));
        let batcher = FinalizeBatcher::new(writer, NonZeroUsize::MIN, 64, regains.clone());
        let state = liveness();
        let ends = test_held_ends_on(state.gate(), regains, self_stop_after);

        let written = write_held_end(&batcher, &ends, item()).await;

        assert_eq!(
            written,
            HeldEndWrite::Written(applied()),
            "T_self {self_stop_after:?}"
        );
        assert!(start.elapsed() < self_stop_after, "{:?}", start.elapsed());
        assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
    }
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

/// An end that the database refuses for a cause that stays is sent again as it is
/// for one half of `T_self` (10 s), by the waits of the resend rule, and then
/// given up: the worker does not stop for it. The state keeps a lost reply of an
/// earlier send.
#[tokio::test(start_paused = true)]
async fn an_end_that_the_database_refuses_for_half_of_t_self_is_given_up() {
    let write = ScriptedWrite::new(vec![reply_lost()], Planned::Fail(refused_for_good()));
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(
        written,
        HeldEndWrite::Refused {
            error: refused_for_good(),
            sends: 5,
            left: SpanEndState::CommitUnknown,
        }
    );
    assert_eq!(
        write.sends_after(start),
        [0, 500, 1_500, 3_500, 6_750]
            .map(Duration::from_millis)
            .to_vec()
    );
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// A cause that somebody repaired within one half of `T_self` (a right given
/// back) loses no result: the reported end is stored.
#[tokio::test(start_paused = true)]
async fn an_end_that_the_database_takes_again_is_stored_as_reported() {
    let refused = Planned::Fail(refused_for_good());
    let write = ScriptedWrite::new(vec![refused.clone(), refused], Planned::Apply);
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

/// A batch that does not validate is the same at each send: it is not sent
/// again.
#[tokio::test(start_paused = true)]
async fn an_end_that_does_not_validate_is_not_sent_again() {
    let invalid = EndBatchWriteError::Validation("two rows of one task run".to_owned());
    let write = ScriptedWrite::new(vec![], Planned::Fail(invalid.clone()));
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(
        written,
        HeldEndWrite::Refused {
            error: invalid,
            sends: 1,
            left: SpanEndState::RowUnchanged,
        }
    );
    assert_eq!(write.sent().len(), 1);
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
/// rule (0.5, 1, 2 s, then half of the 6.5 s left). The first refusal after
/// that puts a failed end in its place, sent at once, so the run ends before
/// the worker would stop.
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
        [0, 500, 1_500, 3_500, 6_750, 6_750]
            .map(Duration::from_millis)
            .to_vec()
    );
    let sent = write.sent();
    assert!(sent[..5].iter().all(holds_result), "{sent:?}");
    let (code, message) = bare_failure_of(&sent[5]);
    assert_eq!(code, BuiltInCode::ResultRefusedByValueCodec.as_str());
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
    assert_eq!(code, BuiltInCode::ResultRefusedByDatabase.as_str());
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
/// ends. Waits: 0.5, 1 and 2 s, then half of the time left (3.25, 1.625 and
/// 0.8125 s, which the timer ends at a whole millisecond), then the rest.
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
            sends: 7,
            left: SpanEndState::RowUnchanged,
        }
    );
    assert_eq!(
        write.sends_after(start),
        [0, 500, 1_500, 3_500, 6_750, 8_375, 9_188]
            .map(Duration::from_millis)
            .to_vec()
    );
    assert_eq!(start.elapsed(), SELF_STOP_AFTER);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::Requested(stop));
    assert!(!state.is_claim_allowed());
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// Each send of an end waits in the database until it is cancelled, for five
/// times `T_self`: another transaction holds the workflow run of the end. The
/// database works, so the worker is not asked to stop, and the end is written
/// once the lock is gone.
#[tokio::test(start_paused = true)]
async fn an_end_that_waits_for_a_lock_longer_than_t_self_is_sent_until_it_applies() {
    let lock_is_gone = Instant::now() + SELF_STOP_AFTER * 5;
    let write = WriteBehindALock { lock_is_gone };
    let batcher = FinalizeBatcher::new(write, NonZeroUsize::MIN, 64, LockRegains::new());
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), batcher.regains().clone(), SELF_STOP_AFTER);

    let written = write_held_end(&batcher, &ends, item()).await;

    assert_eq!(written, HeldEndWrite::Written(applied()));
    assert!(Instant::now() >= lock_is_gone);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// More ends than the flusher can send in `T_self`: the first batch is cancelled
/// while it waits for the lock of the workflow run, then each end is sent alone
/// and waits 5 s, so the ends behind them wait in the queue for more than
/// `T_self` with no send of their own. The database answers the sends all the
/// time, so the worker is not asked to stop, and each end is written once the
/// lock is gone.
#[tokio::test(start_paused = true)]
async fn ends_that_queue_behind_sends_that_wait_for_a_lock_stop_no_worker() {
    let lock_is_gone = Instant::now() + SELF_STOP_AFTER * 5;
    let write = WriteBehindALock { lock_is_gone };
    let batcher = FinalizeBatcher::new(write, NonZeroUsize::MIN, 64, LockRegains::new());
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), batcher.regains().clone(), SELF_STOP_AFTER);

    let written = join_all((0..8).map(|_| write_held_end(&batcher, &ends, item()))).await;

    assert_eq!(written, vec![HeldEndWrite::Written(applied()); 8]);
    assert!(Instant::now() >= lock_is_gone);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// A batch write on a database that gives no answer: each send ends at its
/// deadline with its outcome unknown.
struct SilentDatabase;

impl EndBatchWriter for SilentDatabase {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        _batch: &EndBatch,
        deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        tokio::time::sleep(deadline.bound()).await;
        Err(EndBatchWriteError::OutcomeUnknown {
            detail: "no reply".to_owned(),
            cause: FailureCause::Connection,
        })
    }
}

/// The same queue on a database that gives no answer to any send: every end
/// asks the worker to stop at `T_self`, those with no send of their own too.
#[tokio::test(start_paused = true)]
async fn ends_that_queue_behind_sends_with_no_answer_ask_the_worker_to_stop() {
    let start = Instant::now();
    let batcher = FinalizeBatcher::new(SilentDatabase, NonZeroUsize::MIN, 64, LockRegains::new());
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), batcher.regains().clone(), SELF_STOP_AFTER);

    let written = join_all((0..8).map(|_| write_held_end(&batcher, &ends, item()))).await;

    assert!(
        written
            .iter()
            .all(|end| matches!(end, HeldEndWrite::ReachedSelfStop { .. })),
        "{written:?}"
    );
    assert_eq!(start.elapsed(), SELF_STOP_AFTER);
    assert_ne!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// How long a batch waits for a held lock in [`OneRunIsHeld`].
const HELD_LOCK_WAIT: Duration = Duration::from_secs(1);

/// A batch write in which another transaction holds the workflow run of the ends `held` until
/// `lock_is_gone`. A batch with such an end that may wait takes [`HELD_LOCK_WAIT`]; one that only
/// tries takes no time. The other rows are written.
struct OneRunIsHeld {
    held: HashSet<Uuid>,
    lock_is_gone: Instant,
}

impl EndBatchWriter for OneRunIsHeld {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let mut outcome = answered(batch, &applied());
        let ids = batch.items().iter().map(|item| item.task_run_id);
        let held: Vec<Uuid> = ids.filter(|id| self.held.contains(id)).collect();
        if Instant::now() >= self.lock_is_gone || held.is_empty() {
            return Ok(outcome);
        }
        match batch.locks() {
            BatchLocks::WaitShortly => tokio::time::sleep(HELD_LOCK_WAIT).await,
            BatchLocks::OnlyTry => {}
        }
        outcome.results.retain(|(id, _)| !self.held.contains(id));
        outcome.held = held;
        Ok(outcome)
    }
}

/// The run of 60 ends is held for five times `T_self`, and the worker has one flusher. Each held end
/// waits for the lock with its first send only. So an end of another run that comes while they are sent
/// again is written at once, at every moment of three times the longest wait between two sends. The
/// held ends are sent again until the lock is gone, and each answer counts as an answer of the
/// database, so the worker is not asked to stop.
#[tokio::test(start_paused = true)]
async fn many_ends_of_a_held_run_hold_up_no_end_of_another_run() {
    let start = Instant::now();
    let held: Vec<EndTaskRunItem> = (0..60).map(|_| item()).collect();
    let lock_is_gone = start + SELF_STOP_AFTER * 5;
    let write = OneRunIsHeld {
        held: held.iter().map(|item| item.task_run_id).collect(),
        lock_is_gone,
    };
    let batcher = FinalizeBatcher::new(write, NonZeroUsize::MIN, 64, LockRegains::new());
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), batcher.regains().clone(), SELF_STOP_AFTER);

    let free_ends = async {
        // After the first sends of the held ends, which wait for the lock.
        tokio::time::sleep(HELD_LOCK_WAIT * 3).await;
        let mut longest = Duration::ZERO;
        while start.elapsed() < HELD_LOCK_WAIT * 3 + END_RESEND_LONGEST_WAIT * 3 {
            let sent = Instant::now();
            let written = write_held_end(&batcher, &ends, item()).await;
            assert_eq!(written, HeldEndWrite::Written(applied()));
            longest = longest.max(sent.elapsed());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        longest
    };
    let held_ends = join_all(
        held.into_iter()
            .map(|item| write_held_end(&batcher, &ends, item)),
    );
    let (held_ends, longest_free_end) = tokio::join!(held_ends, free_ends);

    assert_eq!(longest_free_end, Duration::ZERO);
    assert_eq!(held_ends, vec![HeldEndWrite::Written(applied()); 60]);
    assert!(Instant::now() >= lock_is_gone);
    assert!(Instant::now() <= lock_is_gone + END_RESEND_LONGEST_WAIT);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// A lock that lives for a while and a database that goes away after it: the
/// self-stop time counts from the last send that waited.
#[tokio::test(start_paused = true)]
async fn the_self_stop_time_counts_from_the_last_send_that_waited() {
    let write = ScriptedWrite::new(
        vec![
            Planned::Fail(EndBatchWriteError::CancelledAtDeadline),
            Planned::Fail(EndBatchWriteError::CancelledAtDeadline),
            Planned::Fail(EndBatchWriteError::CancelledAtDeadline),
        ],
        not_sent(),
    );
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    let written = write_held_end(&batcher, &ends, item()).await;

    assert!(
        matches!(written, HeldEndWrite::ReachedSelfStop { .. }),
        "{written:?}"
    );
    let last_that_waited = write.sends_after(start)[2];
    assert_eq!(start.elapsed(), last_that_waited + SELF_STOP_AFTER);
    assert_ne!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// The refusal of an end batch that PostgreSQL ended to break a deadlock.
fn deadlocked() -> Planned {
    Planned::Fail(EndBatchWriteError::Refused {
        transience: Transience::Transient,
        detail: "deadlock detected".to_owned(),
        sqlstate: Some("40P01".to_owned()),
        cause: FailureCause::Connection,
    })
}

/// Sends that end in deadlocks and a database that goes away after them: the
/// self-stop time counts from the last send that ended in a deadlock.
#[tokio::test(start_paused = true)]
async fn the_self_stop_time_counts_from_the_last_send_that_ended_in_a_deadlock() {
    let write = ScriptedWrite::new(vec![deadlocked(), deadlocked(), deadlocked()], not_sent());
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_for(&state, &batcher);
    let start = Instant::now();

    let written = write_held_end(&batcher, &ends, item()).await;

    assert!(
        matches!(written, HeldEndWrite::ReachedSelfStop { .. }),
        "{written:?}"
    );
    let last_deadlock = write.sends_after(start)[2];
    assert_eq!(start.elapsed(), last_deadlock + SELF_STOP_AFTER);
    assert_ne!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// How long a send of [`DeadlocksThenDown`] runs until the server ends it for a
/// deadlock: shorter than the deadline of a send (5 s).
const DEADLOCK_FOUND_AFTER: Duration = Duration::from_secs(4);

/// A batch write whose sends end in a deadlock while they start before
/// `down_at`. From `down_at` on, the database is away. `answers` keeps the ends
/// and the instant of each answer.
struct DeadlocksThenDown {
    down_at: Instant,
    answers: ScriptedWrite,
}

impl EndBatchWriter for DeadlocksThenDown {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        self.answers.end_write_deadline(span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        if Instant::now() < self.down_at {
            tokio::time::sleep(DEADLOCK_FOUND_AFTER).await;
        }
        self.answers.write_batch(batch, deadline).await
    }
}

/// An end waits in the queue for more than `T_self` (10 s) with no send of its
/// own, while four sends before it end in deadlocks at 4, 8, 12 and 16 s. The
/// database goes away after them. The self-stop time of the end counts from the
/// last deadlock, and not from the start of its hold.
#[tokio::test(start_paused = true)]
async fn an_end_that_queues_behind_deadlocks_counts_its_self_stop_time_from_the_last_one() {
    const DEADLOCKS: usize = 4;
    let start = Instant::now();
    let last_deadlock = DEADLOCK_FOUND_AFTER * 4;
    let answers = ScriptedWrite::new(vec![deadlocked(); DEADLOCKS], not_sent());
    let write = DeadlocksThenDown {
        down_at: start + last_deadlock,
        answers: answers.clone(),
    };
    let batcher = FinalizeBatcher::new(write, NonZeroUsize::MIN, 64, LockRegains::new());
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), batcher.regains().clone(), SELF_STOP_AFTER);
    let queued = item();
    let queued_id = queued.task_run_id;

    let sends_before = join_all(
        (0..DEADLOCKS)
            .map(|_| batcher.submit(item(), start + SELF_STOP_AFTER * 5, RowBatching::Alone)),
    );
    let (before, written) =
        futures::future::join(sends_before, write_held_end(&batcher, &ends, queued)).await;

    for answer in &before {
        assert!(
            matches!(
                answer,
                SubmitOutcome::Failed {
                    error: EndBatchWriteError::Refused { sqlstate: Some(code), .. },
                    ..
                } if code == "40P01"
            ),
            "{answer:?}"
        );
    }
    let first_send_of_the_end = answers
        .sent()
        .iter()
        .position(|sent| sent.task_run_id == queued_id);
    assert_eq!(first_send_of_the_end, Some(DEADLOCKS));
    assert_eq!(answers.sends_after(start)[DEADLOCKS - 1], last_deadlock);
    assert!(
        matches!(written, HeldEndWrite::ReachedSelfStop { .. }),
        "{written:?}"
    );
    assert_eq!(start.elapsed(), last_deadlock + SELF_STOP_AFTER);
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
        | HeldEndWrite::StoreAtBound { .. }) => panic!("expected the self-stop, got {other:?}"),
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

/// A store of one seat with a place for ends of `most` bytes, on the liveness gate of
/// `state`.
fn store_of_one_end(state: &LivenessState, most: ByteSize) -> HeldEnds {
    test_held_ends_bounded(NonZeroUsize::MIN, most, state.gate())
}

/// Results that pass the byte bound of the store together while their first
/// sends run are all written by a database that answers, and the worker is
/// not asked to stop.
#[tokio::test(start_paused = true)]
async fn ends_past_the_bound_of_the_store_are_written_by_their_first_sends() {
    let write = ScriptedWrite::new(vec![], Planned::Apply);
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_of_one_end(&state, ByteSize::from_bytes(16));

    let (first, second, third) = tokio::join!(
        write_held_end(&batcher, &ends, item()),
        write_held_end(&batcher, &ends, item()),
        write_held_end(&batcher, &ends, item()),
    );

    for written in [first, second, third] {
        assert_eq!(written, HeldEndWrite::Written(applied()));
    }
    assert_eq!(write.sent().len(), 3, "each end is sent once");
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// An end that its first send did not write and that the store cannot keep is
/// not sent again: the worker is asked to stop by the liveness rule, and the
/// answer says what the send left.
#[tokio::test(start_paused = true)]
async fn an_end_that_the_store_cannot_keep_after_a_failed_send_asks_the_stop() {
    let write = ScriptedWrite::new(vec![reply_lost()], Planned::Apply);
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_of_one_end(&state, ByteSize::from_bytes(16));
    let end = item();
    let task_run_id = end.task_run_id;

    let written = write_held_end(&batcher, &ends, end).await;

    let HeldEndWrite::StoreAtBound { stop, sends, left } = written else {
        panic!("expected the store bound, got {written:?}");
    };
    assert_eq!((sends, left), (1, SpanEndState::CommitUnknown));
    assert!(
        matches!(
            stop,
            EndPathStop::StoreAtByteBound { subject: EndSubject::TaskRun(id), .. }
                if id == task_run_id
        ),
        "{stop:?}"
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::Requested(stop));
    assert_eq!(write.sent().len(), 1);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// An end that is sent again takes one place in the store for all its waits,
/// and gives it back when it is written.
#[tokio::test(start_paused = true)]
async fn an_end_that_is_sent_again_takes_one_place_until_it_is_written() {
    let write = ScriptedWrite::new(vec![not_sent(), not_sent()], Planned::Apply);
    let batcher = batcher_on(&write);
    let state = liveness();
    let end = item();
    let bytes = held_bytes_of(&end);
    let ends = store_of_one_end(&state, bytes);

    // Sends at 0, 0.5 and 1.5 s: the reading falls in the second wait.
    let (written, kept) = tokio::join!(write_held_end(&batcher, &ends, end), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        ends.kept()
    });

    assert_eq!(written, HeldEndWrite::Written(applied()));
    assert_eq!(kept, (1, bytes));
    assert_eq!(ends.kept(), (0, ByteSize::from_bytes(0)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// The failure of a statement that got no connection: a later send may write
/// it.
fn no_connection() -> BrokerError {
    BrokerError::Statement(StatementFailure::NotSent {
        statement: "a_held_statement",
        cause: NotSentCause::Checkout(CheckoutFailure::TimedOut {
            role: PoolRole::Main,
            waited: Duration::ZERO,
        }),
    })
}

/// A held statement has the rule of an attempt end: its first send needs no
/// place in the store, and one that the store cannot keep after a failed send
/// asks the worker to stop.
#[tokio::test(start_paused = true)]
async fn a_held_statement_past_the_bounds_of_the_store_has_its_first_send() {
    let state = liveness();
    let ends = store_of_one_end(&state, ByteSize::from_bytes(16));
    let subject = EndSubject::WakeUp(Uuid::new_v4());

    let written = write_held_statement(&ends, subject, || async { Ok::<_, BrokerError>(7) }).await;

    assert!(
        matches!(written, HeldStatementWrite::Written(7)),
        "{written:?}"
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);

    let refused =
        write_held_statement(&ends, subject, || async { Err::<u8, _>(no_connection()) }).await;

    let HeldStatementWrite::StoreAtBound { stop, sends } = refused else {
        panic!("expected the store bound, got {refused:?}");
    };
    assert_eq!(sends, 1);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::Requested(stop));
}

/// A held statement has the rule of an attempt end: a send that waited in the
/// database until it was cancelled starts the self-stop time again. The self-stop
/// time is the shortest one that a worker takes, 2 s.
#[tokio::test]
async fn a_held_statement_that_waits_for_a_lock_longer_than_t_self_is_sent_until_it_applies() {
    let mut waits = Vec::new();
    while waits.len() < 4 {
        let error = raised_server_error("57014", "canceling statement").await;
        waits.push(BrokerError::Statement(StatementFailure::StatementRefused {
            statement: "a_held_statement",
            cause: RefusalCause::CancelledAfterBound {
                bound: Duration::from_millis(1),
                error: Box::new(error),
            },
        }));
    }
    let self_stop_after = Duration::from_secs(2);
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), self_stop_after);
    let subject = EndSubject::WakeUp(Uuid::new_v4());
    let started = Instant::now();

    let written = write_held_statement(&ends, subject, || {
        let answer = waits.pop().map_or(Ok(7), Err);
        async move { answer }
    })
    .await;

    assert!(
        matches!(written, HeldStatementWrite::Written(7)),
        "{written:?}"
    );
    assert!(started.elapsed() > self_stop_after);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// A held statement has the rule of an attempt end: a send that PostgreSQL ended
/// to break a deadlock starts the self-stop time again. The self-stop time is the
/// shortest one that a worker takes, 2 s.
#[tokio::test]
async fn a_held_statement_that_ends_in_deadlocks_longer_than_t_self_is_sent_until_it_applies() {
    let mut deadlocks = Vec::new();
    while deadlocks.len() < 4 {
        let error = raised_server_error("40P01", "deadlock detected").await;
        deadlocks.push(BrokerError::Statement(StatementFailure::StatementRefused {
            statement: "a_held_statement",
            cause: RefusalCause::Server(Box::new(error)),
        }));
    }
    let self_stop_after = Duration::from_secs(2);
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), self_stop_after);
    let subject = EndSubject::WakeUp(Uuid::new_v4());
    let started = Instant::now();

    let written = write_held_statement(&ends, subject, || {
        let answer = deadlocks.pop().map_or(Ok(7), Err);
        async move { answer }
    })
    .await;

    assert!(
        matches!(written, HeldStatementWrite::Written(7)),
        "{written:?}"
    );
    assert!(started.elapsed() > self_stop_after);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// The warning of a long hold names what held the last send back.
#[test]
fn what_a_failed_send_says_of_the_database_follows_its_error() {
    let conflict = EndBatchWriteError::Refused {
        transience: Transience::Transient,
        detail: "could not serialize access".to_owned(),
        sqlstate: Some("40001".to_owned()),
        cause: FailureCause::Connection,
    };
    let seen = |error| ResendCause::Failed(error).database_seen();

    assert_eq!(
        seen(EndBatchWriteError::CancelledAtDeadline),
        DatabaseSeen::Works(HeldBackBy::Wait)
    );
    assert_eq!(seen(conflict), DatabaseSeen::Works(HeldBackBy::Conflict));
    assert_eq!(seen(refused_for_good()), DatabaseSeen::NoSuchAnswer);
    assert_eq!(
        ResendCause::QueueFull.database_seen(),
        DatabaseSeen::NoSuchAnswer
    );
    assert!(HeldBackBy::Conflict.to_string().contains("deadlock"));
    assert!(!HeldBackBy::Conflict.to_string().contains("DDL"));
}

/// A span that ended in the queue gives its end back, with the batching of the
/// send and the last answer of the database.
#[test]
fn a_span_that_ended_in_the_queue_gives_its_end_back() {
    assert!(matches!(
        answer_of(
            SubmitOutcome::SpanEndedInQueue {
                item: item(),
                last_answer: LastAnswer::NoneYet
            },
            RowBatching::Alone
        ),
        SendAnswer::SpanEndedInQueue {
            batching: RowBatching::Alone,
            last_answer: LastAnswer::NoneYet,
            ..
        }
    ));
}

/// Each batcher outcome has its answer: a failure that may clear gives its
/// item back with the state it left, a full queue gives the item back with
/// the row unchanged, a refusal of the database for a cause that stays gives it
/// back too, a failure that each send meets is refused, and a closed batcher ends
/// the sends.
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
        | SendAnswer::RefusedByTheDatabase { .. }
        | SendAnswer::Refused(_)
        | SendAnswer::SpanEndedInQueue { .. }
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
        may_clear(SubmitOutcome::LockHeld { item: item() }),
        Some((RowBatching::AfterHeldLock, SpanEndState::RowUnchanged))
    );
    assert_eq!(
        may_clear(SubmitOutcome::QueueFull { item: item() }),
        Some((RowBatching::Batchable, SpanEndState::RowUnchanged))
    );
    assert!(matches!(
        answer_of(failed(refused_for_good()), RowBatching::Batchable),
        SendAnswer::RefusedByTheDatabase {
            next_batching: RowBatching::Alone,
            ..
        }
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
        answer_of(SubmitOutcome::Closed, RowBatching::Batchable),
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

/// A batch write that waits for a lock until `lock_is_gone`, with the part of
/// `T_self` that one send of a worker has by default: one quarter (a beat
/// interval of 30 s in a `T_self` of 120 s).
struct WriteBehindALockForAQuarter {
    lock_is_gone: Instant,
}

impl EndBatchWriter for WriteBehindALockForAQuarter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(SELF_STOP_AFTER / 4, span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let cancelled_at = Instant::now() + deadline.bound();
        if self.lock_is_gone > cancelled_at {
            tokio::time::sleep_until(cancelled_at).await;
            return Err(EndBatchWriteError::CancelledAtDeadline);
        }
        tokio::time::sleep_until(self.lock_is_gone).await;
        Ok(answered(batch, &applied()))
    }
}

/// Twelve ends wait for one lock for five times `T_self`: the ends of the
/// steps of one workflow run that another transaction holds. The worker has
/// its two flushers. The database works, and it answers each send at its
/// deadline. So the worker is not asked to stop, and each end is written once
/// the lock is gone.
#[tokio::test(start_paused = true)]
async fn the_ends_of_one_locked_run_are_all_written_once_the_lock_is_gone() {
    use perennial_core_model::core::config::child_sizing::FINALIZE_BATCH_FLUSHERS;

    let lock_is_gone = Instant::now() + SELF_STOP_AFTER * 5;
    let write = WriteBehindALockForAQuarter { lock_is_gone };
    let flushers = NonZeroUsize::new(FINALIZE_BATCH_FLUSHERS as usize).expect("flushers");
    let batcher = FinalizeBatcher::new(write, flushers, 64, LockRegains::new());
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), batcher.regains().clone(), SELF_STOP_AFTER);

    let writes = (0..12).map(|_| write_held_end(&batcher, &ends, item()));
    let written = futures::future::join_all(writes).await;

    let not_written: Vec<&HeldEndWrite> = written
        .iter()
        .filter(|write| **write != HeldEndWrite::Written(applied()))
        .collect();
    assert!(
        not_written.is_empty(),
        "{} of 12 ends were not written; worker stop: {:?}; the ends: {not_written:?}",
        not_written.len(),
        state.end_path_stop(),
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}
