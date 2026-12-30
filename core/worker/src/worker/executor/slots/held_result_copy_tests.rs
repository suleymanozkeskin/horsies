//! The bytes of a held result while the end path holds it and sends its
//! write, with no database: one live copy from the read to the commit, and
//! at most one copy at one time while the result is read.
//!
//! The heap count of the test thread (`test_support::allocator`) sees every
//! heap byte that the read, the item, the hold, the sends and the end
//! batcher keep: the test runs on a tokio runtime of one thread, so the
//! write of the end and the flusher tasks of the batcher run on the test
//! thread. The batcher writes with a scripted batch write. The path is the
//! one of `OutcomeWriter::write_end`: the read of the end, the item built
//! from the read bytes, and the resend rule ([`write_held_end`]), whose
//! batcher gives the item back after a failed send.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::outcome::{read_attempt_end, ReadEnd};
use super::scripted::{ok_envelope, task};
use super::*;
use crate::worker::end_write_span::{wait_after, write_held_end, HeldEndWrite};
use crate::worker::executor::protocol::{ReportedResult, ReportedValue};
use crate::worker::finalize_batch::{
    EndBatch, EndBatchWriteError, EndBatchWriter, FinalizeBatcher,
};
use crate::worker::held_ends::{test_held_ends_on, HeldEnds};
use crate::worker::liveness::LivenessState;
use crate::worker::reconnect_flush::{JitterFraction, LockRegains};
use perennial_core_db::db::{Transience, WorkDeadline};
use perennial_core_durable::durable::inline_step::END_RESEND_FIRST_WAIT;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::value_codec::{
    PlainStoredValue, CODEC_HEADER_PLAIN, VALUE_CODEC_HEADER_LENGTH,
};
use perennial_core_model::events::AttemptStart;
use perennial_core_model::model_test_support::allocator::{
    held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
};
use perennial_core_store::broker::terminalization::{
    EndTaskRunBatchOutcome, EndTaskRunItem, EndTaskRunItemOutcome,
};

/// The bytes of the value text of the measured result: 4 MiB. One more
/// copy of it is 64 times [`END_OVERHEAD_BOUND_BYTES`].
const RESULT_VALUE_BYTES: usize = 4 * 1024 * 1024;

/// The most heap bytes above the result that the end may keep at a reading:
/// its bookkeeping (the hold, the queued row and its answer channel, the
/// waiting send, the flusher task, the batch of one row).
const END_OVERHEAD_BOUND_BYTES: isize = 64 * 1024;

/// The most copies of the measured result that its read holds at one time:
/// the bytes of the frame body, which the item then holds.
const READ_COPIES_AT_ONCE: isize = 1;

/// The most heap bytes above [`READ_COPIES_AT_ONCE`] copies that the read
/// may hold at its peak: the check of the text.
const READ_OVERHEAD_BOUND_BYTES: isize = 64 * 1024;

/// The most heap bytes above the reading before the end that may stay
/// after its commit: what the batcher keeps between two ends, for example
/// the task of a finished flusher until the next submit takes it.
const AFTER_COMMIT_BOUND_BYTES: isize = 4 * 1024;

/// The sends of the measured end: not sent, the reply lost, then the replay
/// finds the commit of the second send.
const MEASURED_SENDS: usize = 3;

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
/// reads the heap count of the thread, then answers in order: not sent, the
/// reply lost, then the commit of the second send (`AlreadyApplied`). Any
/// other row applies at once.
struct ScriptedSends {
    measured: Uuid,
    readings: Arc<SendReadings>,
}

impl EndBatchWriter for ScriptedSends {
    fn end_write_deadline(&self, span_left: std::time::Duration) -> WorkDeadline {
        WorkDeadline::end_write(std::time::Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let reading = held_bytes_of_this_thread();
        let measured_send = match batch.items() {
            [row] if row.task_run_id == self.measured => Some(self.readings.note(reading)),
            _ => None,
        };
        let outcome = match measured_send {
            Some(1) => {
                return Err(EndBatchWriteError::NotSent {
                    transience: Transience::Transient,
                    detail: "the database is down".to_owned(),
                    cause: perennial_core_db::db::failure_cause::FailureCause::Connection,
                })
            }
            Some(2) => {
                return Err(EndBatchWriteError::OutcomeUnknown {
                    detail: "the reply was lost".to_owned(),
                    cause: perennial_core_db::db::failure_cause::FailureCause::Connection,
                })
            }
            Some(_) => EndTaskRunItemOutcome::AlreadyApplied {
                ended_at: DateTime::<Utc>::UNIX_EPOCH,
                next_attempt: None,
                retry_due_at: None,
            },
            None => EndTaskRunItemOutcome::Applied {
                ended_at: DateTime::<Utc>::UNIX_EPOCH,
                next_attempt: None,
                retry_due_at: None,
                converted_to_result_too_large: false,
            },
        };
        Ok(EndTaskRunBatchOutcome {
            results: batch
                .items()
                .iter()
                .map(|item| (item.task_run_id, outcome.clone()))
                .collect(),
            held: Vec::new(),
            emitted_notices: false,
            waited_for_replication: false,
        })
    }
}

/// The string value of `value_bytes` bytes (quotes included) that a child
/// reports, as the parent reads it from the frame: a buffer of its own size.
fn reported_value(value_bytes: usize) -> ReportedResult {
    let mut stored = vec![b'x'; VALUE_CODEC_HEADER_LENGTH + value_bytes];
    stored[0] = CODEC_HEADER_PLAIN;
    stored[1] = b'"';
    stored[value_bytes] = b'"';
    let value = PlainStoredValue::of_stored(stored).expect("a plain header byte");
    ReportedResult::Value(ReportedValue::Owned(value))
}

fn reported(envelope: ReportedResult) -> AttemptEnd {
    AttemptEnd::Result {
        result: envelope,
        start: AttemptStart::Reported {
            started_at: DateTime::<Utc>::UNIX_EPOCH,
        },
    }
}

/// The read of a reported end and its item, as `OutcomeWriter::write_end`
/// builds it.
fn read_item(claimed: &ClaimedTask, end: AttemptEnd) -> EndTaskRunItem {
    let ReadEnd::Completed { value } = read_attempt_end(claimed, end, &PayloadPolicy::default())
    else {
        panic!("a reported value reads as completed");
    };
    let fence =
        AttemptFence::new(claimed.task_id, claimed.claim_generation, 1, 1).expect("a valid fence");
    EndTaskRunItem::worker_completed_with_value(fence, claimed.retention_class_id, Some(value))
}

/// A store and a batcher of one flusher, sharing one record of
/// confirmations whose every jitter is 0.
fn path_on(sends: ScriptedSends) -> (FinalizeBatcher<ScriptedSends>, HeldEnds) {
    let regains = LockRegains::with_fixed_jitter(JitterFraction::of(0.0));
    let batcher = FinalizeBatcher::new(sends, NonZeroUsize::MIN, 64, regains.clone());
    let ends = test_held_ends_on(
        LivenessState::new(CancellationToken::new()).gate(),
        regains,
        std::time::Duration::from_secs(120),
    );
    (batcher, ends)
}

/// `bytes` as a heap count.
fn count_of(bytes: u64) -> isize {
    isize::try_from(bytes).expect("a test payload fits an isize")
}

/// A held result of 4 MiB keeps one live copy of its bytes from its read to
/// its commit, through two failed sends and a wait of a database outage:
///
/// - the read: the reported envelope (counted first, as a control) becomes
///   the value bytes of the item; then the thread holds the item and at
///   most [`END_OVERHEAD_BOUND_BYTES`] more; the peak of the read holds at
///   most [`READ_COPIES_AT_ONCE`] copies and [`READ_OVERHEAD_BOUND_BYTES`];
/// - each send, read inside the batch write while the batch holds the row:
///   the same bound (send 1 not sent, send 2 with its reply lost, send 3
///   finds the commit of send 2): the batcher gives the item back after a
///   failed send, and no send copies it;
/// - the wait after send 2, while the end is held: the same bound; a
///   confirmation of liveness then wakes the end;
/// - after the commit: the store is empty, and the thread holds at most
///   [`AFTER_COMMIT_BOUND_BYTES`] above the reading before the end.
#[tokio::test(start_paused = true)]
async fn a_held_result_keeps_one_copy_from_its_read_to_its_commit() {
    let measured = task(1, ExecutionMode::Isolated);
    let readings = Arc::new(SendReadings::with_room());
    let (batcher, ends) = path_on(ScriptedSends {
        measured: measured.task_id,
        readings: Arc::clone(&readings),
    });
    // One small end first: the one-time allocations of the path (the
    // batcher's queue and its flusher) come before the readings.
    let warm_up = task(2, ExecutionMode::Isolated);
    let warm_item = read_item(&warm_up, reported(ok_envelope(3)));
    assert!(matches!(
        write_held_end(&batcher, &ends, warm_item).await,
        HeldEndWrite::Written(_)
    ));
    assert_eq!(readings.count(), 0, "the small end is not measured");
    let no_end = held_bytes_of_this_thread();

    let envelope = reported_value(RESULT_VALUE_BYTES);
    let reported_bytes = isize::try_from(envelope.byte_len()).expect("fits an isize");
    let with_report = held_bytes_of_this_thread() - no_end;
    assert!(
        with_report >= reported_bytes,
        "the count rose by {with_report} bytes for a reported envelope of {reported_bytes} bytes"
    );

    start_peak_of_this_thread();
    let item = read_item(&measured, reported(envelope));
    let read_peak = peak_bytes_of_this_thread() - no_end;
    let value = count_of(RESULT_VALUE_BYTES as u64);
    assert!(
        read_peak >= value,
        "the peak of the read is {read_peak} bytes, below one value"
    );
    assert!(
        read_peak <= READ_COPIES_AT_ONCE * reported_bytes + READ_OVERHEAD_BOUND_BYTES,
        "the read held up to {read_peak} bytes for an envelope of {reported_bytes} bytes"
    );
    let after_read = held_bytes_of_this_thread() - no_end;
    assert!(
        (value..=value + END_OVERHEAD_BOUND_BYTES).contains(&after_read),
        "after the read the thread holds {after_read} bytes for a value of {value} bytes"
    );

    // Send 1 at 0 s, send 2 after the first wait; the reading falls inside
    // the wait after send 2, before that wait ends.
    let hold_reading_at = END_RESEND_FIRST_WAIT + wait_after(2) / 2;
    let (written, (during_hold, held_during_hold, sends_before_wake)) =
        tokio::join!(write_held_end(&batcher, &ends, item), async {
            tokio::time::sleep(hold_reading_at).await;
            let reading = held_bytes_of_this_thread() - no_end;
            let held = ends.held();
            let sends = readings.count();
            ends.regains().note();
            (reading, held, sends)
        },);
    let after_commit = held_bytes_of_this_thread() - no_end;
    let in_flight: Vec<isize> = readings.all().iter().map(|at| at - no_end).collect();

    assert!(matches!(written, HeldEndWrite::Written(_)), "{written:?}");
    assert_eq!(in_flight.len(), MEASURED_SENDS, "sends: {in_flight:?}");
    for (number, reading) in in_flight.iter().enumerate() {
        assert!(
            *reading <= value + END_OVERHEAD_BOUND_BYTES,
            "during send {} the thread holds {reading} bytes for a value of {value} bytes",
            number + 1,
        );
    }
    assert_eq!(
        sends_before_wake, 2,
        "the hold is read in the wait after send 2"
    );
    assert_eq!(held_during_hold.0, 1, "the end is held while it waits");
    assert!(
        held_during_hold.1.size_bytes() >= RESULT_VALUE_BYTES as u64,
        "the end is held with its bytes: {:?}",
        held_during_hold.1
    );
    assert!(
        during_hold <= value + END_OVERHEAD_BOUND_BYTES,
        "while the end waits the thread holds {during_hold} bytes for a value of {value} bytes"
    );
    assert_eq!(
        ends.held(),
        (0, ByteSize::from_bytes(0)),
        "the commit ends the hold"
    );
    assert!(
        after_commit <= AFTER_COMMIT_BOUND_BYTES,
        "after the commit the thread holds {after_commit} bytes above the reading before the end"
    );
}
