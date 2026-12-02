//! The bytes of a held result while the outcome writer holds it and sends
//! its write, with no database: one live copy from the read to the commit,
//! and at most two copies at one time while the result is read.
//!
//! The heap count of the test thread (`test_support::allocator`) sees every
//! heap byte that the read, the hold, the sends and the finalize batcher
//! keep: the test runs on a tokio runtime of one thread, so the write of the
//! end and the flusher tasks of the batcher run on the test thread. The
//! batcher writes with a scripted batch write; the broker has no server, and
//! the plain-success path reads only the end-write deadline of its pools.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::outcome::{test_claim_holder, TEST_END_WRITE_SPAN, TEST_STATEMENT_BOUND};
use super::scripted::{ok_envelope, task};
use super::*;
use crate::broker::PostgresBroker;
use crate::core::config::payload::PayloadPolicy;
use crate::core::config::ByteSize;
use crate::core::lifecycle::{
    AttemptPlacement, ObservedTaskState, TerminalizationKind, TerminalizationOutcome,
};
use crate::core::types::TaskStatus;
use crate::db::{PoolSizing, Reserve, Transience, WORKER_RESERVED_CONNECTIONS};
use crate::events::AttemptStart;
use crate::test_support::allocator::{
    held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
};
use crate::worker::end_write_span::{
    wait_after, EndHolding, HeldSpan, SingleSendSpan, END_SEND_FIRST_WAIT,
};
use crate::worker::executor::protocol::ResultEnvelopeText;
use crate::worker::finalize_batch::{
    BatchFailure, BatchOutcomes, BatchWriteError, FinalizeBatcher, FlusherBound, SpanEnd,
    SuccessBatch, SuccessBatchWrite,
};
use crate::worker::held_ends::test_held_ends_with;
use crate::worker::reconnect_flush::{JitterFraction, LockRegains};

/// The bytes of the value text of the measured result: 4 MiB. One more
/// copy of its stored envelope is 64 times [`END_OVERHEAD_BOUND_BYTES`].
const RESULT_VALUE_BYTES: usize = 4 * 1024 * 1024;

/// The most heap bytes above the stored envelope that the end may keep at
/// a reading: its bookkeeping (the hold, the queued row and its answer
/// channel, the boxed future of a send, the flusher task, the batch of one
/// row).
const END_OVERHEAD_BOUND_BYTES: isize = 64 * 1024;

/// The most copies of the measured result that its read holds at one time:
/// the reported envelope and the stored envelope while the stored envelope
/// is built, then the stored envelope and its shared copy.
const READ_COPIES_AT_ONCE: isize = 2;

/// The most heap bytes above [`READ_COPIES_AT_ONCE`] copies of the stored
/// envelope that the read may hold at its peak: the slots of the envelope
/// read, the hold and the read end.
const READ_OVERHEAD_BOUND_BYTES: isize = 64 * 1024;

/// The most heap bytes above the reading before the end that may stay after
/// its commit. The end keeps nothing; the bound covers what the batcher
/// keeps between two ends, for example the task of a finished flusher until
/// the next submit takes it.
const AFTER_COMMIT_BOUND_BYTES: isize = 4 * 1024;

/// The sends of the measured end: not sent, the commit unknown, then the
/// commit found.
const MEASURED_SENDS: usize = 3;

/// The worker of the writer under test.
const WORKER: &str = "held-result-copy-worker";

/// No server listens on port 1. The broker opens its pools with no
/// connection; the plain-success path reads only their end-write deadline.
const NO_SERVER_URL: &str = "postgresql://horsies@127.0.0.1:1/horsies";

/// The heap count of the test thread at each send of the measured end,
/// read while the batch of the send holds its row.
struct SendReadings(Mutex<Vec<isize>>);

impl SendReadings {
    /// Readings with room for every measured send, so that a reading adds
    /// no allocation.
    fn with_room() -> SendReadings {
        SendReadings(Mutex::new(Vec::with_capacity(MEASURED_SENDS)))
    }

    /// Keep `reading`; the number of the send, from 1.
    fn note(&self, reading: isize) -> usize {
        let mut readings = self.lock();
        readings.push(reading);
        readings.len()
    }

    fn all(&self) -> Vec<isize> {
        self.lock().clone()
    }

    fn count(&self) -> usize {
        self.lock().len()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<isize>> {
        self.0
            .lock()
            .expect("no critical section of the readings panics")
    }
}

/// The batch write of the batcher under test. Each send of the measured end
/// reads the heap count of the thread, then answers in order: not sent (the
/// database is down), the commit unknown (the reply is lost), then the
/// commit that the second send made (`AlreadyApplied`). Any other row
/// applies at once.
struct ScriptedSends {
    measured: Uuid,
    readings: Arc<SendReadings>,
}

impl SuccessBatchWrite for ScriptedSends {
    fn worker_id_bytes(&self) -> ByteSize {
        ByteSize::from_bytes(u64::try_from(WORKER.len()).expect("a worker id length fits u64"))
    }

    async fn write(
        &self,
        batch: &SuccessBatch,
        _span_end: SpanEnd,
    ) -> Result<BatchOutcomes, BatchFailure> {
        let reading = held_bytes_of_this_thread();
        let measured_send = match batch.rows() {
            [row] if row.task_id == self.measured => Some(self.readings.note(reading)),
            _ => None,
        };
        let written = match measured_send {
            Some(1) => Err(BatchWriteError::NotSent {
                transience: Transience::Transient,
                detail: "the database is down".to_owned(),
                cause: crate::failure_cause::FailureCause::Connection,
            }),
            Some(2) => Err(BatchWriteError::CommitUnknown {
                detail: "the reply was lost".to_owned(),
                cause: crate::failure_cause::FailureCause::Connection,
            }),
            Some(_) => answer_every_row(batch, TerminalOutcome::FoundCommitted),
            None => answer_every_row(batch, TerminalOutcome::Applied),
        };
        written.map_err(BatchFailure::Failed)
    }
}

/// How a scripted send that commits answers its rows.
#[derive(Debug, Clone, Copy)]
enum TerminalOutcome {
    Applied,
    /// The replay of a send whose reply was lost finds its own commit.
    FoundCommitted,
}

fn answer_every_row(
    batch: &SuccessBatch,
    outcome: TerminalOutcome,
) -> Result<BatchOutcomes, BatchWriteError> {
    let observed = ObservedTaskState {
        status: Some(TaskStatus::Running),
        worker_id: Some(WORKER.to_owned()),
        claimed_at: Some(DateTime::<Utc>::UNIX_EPOCH),
    };
    let outcomes = batch
        .rows()
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let ordinality = Some(i64::try_from(index + 1).expect("a batch position fits i64"));
            match outcome {
                TerminalOutcome::Applied => TerminalizationOutcome::Applied {
                    task_id: row.task_id,
                    ordinality,
                    terminal_at: DateTime::<Utc>::UNIX_EPOCH,
                    kind: TerminalizationKind::CompleteFused,
                    observed: observed.clone(),
                },
                TerminalOutcome::FoundCommitted => TerminalizationOutcome::AlreadyApplied {
                    task_id: row.task_id,
                    ordinality,
                    terminal_at: DateTime::<Utc>::UNIX_EPOCH,
                    kind: TerminalizationKind::CompleteFused,
                    observed: observed.clone(),
                },
            }
        })
        .collect();
    BatchOutcomes::for_batch(batch, outcomes)
}

/// The outcome writer of a worker with no server: plain successes go to a
/// batcher on `sends` (a worker pool of 5 connections: 2 flushers); ends are
/// held for [`TEST_END_WRITE_SPAN`], and a confirmation of the liveness
/// lock after a loss sends a woken end at once (a jitter of 0).
fn writer_on(sends: ScriptedSends) -> OutcomeWriter<ScriptedSends> {
    let sizing = PoolSizing::new(5, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS))
        .expect("a worker pool of 5 keeps batch connections");
    let successes = FinalizeBatcher::new(
        sends,
        TEST_STATEMENT_BOUND,
        NonZeroUsize::new(16).expect("16 is not zero"),
        FlusherBound::of_worker_pool(&sizing).expect("a pool of 5 leaves 2 flushers"),
    );
    let holding = EndHolding::new(
        test_held_ends_with(LockRegains::with_fixed_jitter(JitterFraction::of(0.0))),
        HeldSpan::of_config(TEST_END_WRITE_SPAN, TEST_END_WRITE_SPAN),
        SingleSendSpan::of_config(TEST_END_WRITE_SPAN, TEST_END_WRITE_SPAN),
    );
    OutcomeWriter::new(
        Arc::new(PostgresBroker::from_test_url(
            NO_SERVER_URL,
            crate::ClientFamily::Rust,
        )),
        crate::test_support::child_specs::no_child_specs(),
        WORKER.to_owned(),
        PayloadPolicy::default(),
        successes,
        holding,
        test_claim_holder(),
    )
}

/// The result envelope that a child reports for a string value of
/// `value_bytes` bytes (quotes included), as the parent reads it from the
/// frame: a text of its own size.
fn reported_envelope(value_bytes: usize) -> ResultEnvelopeText {
    const HEAD: &str = r#"{"__h_task_result__":true,"ok":""#;
    const TAIL: &str = r#"","err":null}"#;
    let filler = value_bytes
        .checked_sub(2)
        .expect("a string value has its two quotes");
    let mut text = String::with_capacity(HEAD.len() + filler + TAIL.len());
    text.push_str(HEAD);
    text.extend(std::iter::repeat_n('x', filler));
    text.push_str(TAIL);
    ResultEnvelopeText::new(text)
}

fn reported(envelope: ResultEnvelopeText) -> AttemptEnd {
    AttemptEnd::Result {
        envelope,
        start: AttemptStart::Reported {
            started_at: DateTime::<Utc>::UNIX_EPOCH,
        },
    }
}

/// `bytes` as a heap count.
fn count_of(bytes: u64) -> isize {
    isize::try_from(bytes).expect("a test payload fits an isize")
}

/// A held result of 4 MiB keeps one live copy of its bytes from its read to
/// its commit, through two failed sends and the wait of a database outage:
///
/// - the read: the reported envelope (counted first, as a control) becomes
///   the stored envelope, and the end is held with its bytes; then the
///   thread holds the stored envelope and at most
///   [`END_OVERHEAD_BOUND_BYTES`] more;
/// - the peak of the read: at most [`READ_COPIES_AT_ONCE`] copies of the
///   stored envelope and [`READ_OVERHEAD_BOUND_BYTES`] more; at least the
///   reported and the stored envelope, as a control of the peak count;
/// - each send, read inside the batch write while the batch holds the row:
///   the same bound (send 1 not sent, send 2 with its reply lost, send 3
///   finds the commit of send 2);
/// - the wait after send 2, while the end is held and its liveness lock is
///   lost: the same bound; the confirmation of the lock then wakes the end;
/// - after the commit: the held ends are empty, and the thread holds at most
///   [`AFTER_COMMIT_BOUND_BYTES`] above the reading before the end.
///
/// A copy of the payload that the read, the hold, a send, the writer or the
/// batcher keeps while the end lives adds 4 MiB to a reading.
#[tokio::test(start_paused = true)]
async fn a_held_result_keeps_one_copy_from_its_read_to_its_commit() {
    let measured = task(1, ExecutionClass::Isolated);
    let readings = Arc::new(SendReadings::with_room());
    let writer = writer_on(ScriptedSends {
        measured: measured.task_id,
        readings: Arc::clone(&readings),
    });
    // One small end first: the one-time allocations of the path (the
    // batcher's queue, answer map and task set) come before the readings.
    let warm_up = task(2, ExecutionClass::Isolated);
    assert_eq!(
        writer.settle(&warm_up, reported(ok_envelope(3))).await,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)),
    );
    assert_eq!(readings.count(), 0, "the small end is not measured");
    let no_end = held_bytes_of_this_thread();

    let envelope = reported_envelope(RESULT_VALUE_BYTES);
    let reported_bytes = isize::try_from(envelope.as_str().len()).expect("fits an isize");
    let with_report = held_bytes_of_this_thread() - no_end;
    assert!(
        with_report >= reported_bytes,
        "the count of the thread rose by {with_report} bytes for a reported envelope of \
         {reported_bytes} bytes"
    );

    start_peak_of_this_thread();
    let read = writer.read_end(&measured, reported(envelope));
    let read_peak = peak_bytes_of_this_thread() - no_end;
    let (held_count, held_bytes) = writer.held_ends().held();
    assert_eq!(held_count, 1, "the read holds the end");
    let stored = count_of(held_bytes.size_bytes());
    assert_eq!(
        stored, reported_bytes,
        "the reported envelope is in the stored form, so both have the bytes S"
    );
    assert!(
        read_peak >= stored + reported_bytes,
        "the peak of the read is {read_peak} bytes; the read holds the reported and the stored \
         envelope at one time, {} bytes",
        stored + reported_bytes,
    );
    assert!(
        read_peak <= READ_COPIES_AT_ONCE * stored + READ_OVERHEAD_BOUND_BYTES,
        "while the end was read the thread held up to {read_peak} bytes for a stored envelope \
         of {stored} bytes; the bound is {} bytes",
        READ_COPIES_AT_ONCE * stored + READ_OVERHEAD_BOUND_BYTES,
    );
    let after_read = held_bytes_of_this_thread() - no_end;
    assert!(
        after_read >= stored,
        "the thread holds {after_read} bytes after the read of an end held with {stored} bytes"
    );
    assert!(
        after_read <= stored + END_OVERHEAD_BOUND_BYTES,
        "after the read the thread holds {after_read} bytes for a stored envelope of {stored} \
         bytes; the bound is {} bytes",
        stored + END_OVERHEAD_BOUND_BYTES,
    );

    // Send 1 at 0 s, send 2 after the first wait; the reading falls inside
    // the wait after send 2, before that wait ends.
    let hold_reading_at = END_SEND_FIRST_WAIT + wait_after(2) / 2;
    let (settled, (during_hold, held_during_hold, sends_before_wake)) = tokio::join!(
        writer.write_end(&measured, read, AttemptPlacement::NotObserved),
        async {
            tokio::time::sleep(hold_reading_at).await;
            let reading = held_bytes_of_this_thread() - no_end;
            let held = writer.held_ends().held();
            let sends = readings.count();
            writer.held_ends().note_lock_regained();
            (reading, held, sends)
        },
    );
    let after_commit = held_bytes_of_this_thread() - no_end;
    let in_flight: Vec<isize> = readings.all().iter().map(|at| at - no_end).collect();

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)),
    );
    assert_eq!(in_flight.len(), MEASURED_SENDS, "sends: {in_flight:?}");
    for (number, reading) in in_flight.iter().enumerate() {
        assert!(
            *reading <= stored + END_OVERHEAD_BOUND_BYTES,
            "during send {} the thread holds {reading} bytes for a stored envelope of {stored} \
             bytes; the bound is {} bytes",
            number + 1,
            stored + END_OVERHEAD_BOUND_BYTES,
        );
    }
    assert_eq!(
        sends_before_wake, 2,
        "the hold is read in the wait after send 2"
    );
    assert_eq!(
        held_during_hold,
        (1, held_bytes),
        "the end is held while it waits"
    );
    assert!(
        during_hold <= stored + END_OVERHEAD_BOUND_BYTES,
        "while the end waits for its next send the thread holds {during_hold} bytes for a \
         stored envelope of {stored} bytes; the bound is {} bytes",
        stored + END_OVERHEAD_BOUND_BYTES,
    );
    assert_eq!(
        writer.held_ends().held(),
        (0, ByteSize::from_bytes(0)),
        "the commit ends the hold",
    );
    assert!(
        after_commit <= AFTER_COMMIT_BOUND_BYTES,
        "after the commit the thread holds {after_commit} bytes above the reading before the \
         end; the bound is {AFTER_COMMIT_BOUND_BYTES} bytes"
    );
}
