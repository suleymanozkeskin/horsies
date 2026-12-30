//! The ends of attempts and of wake-ups that the worker holds while their
//! writes run: the claim gate that counts them, and a store, bounded by
//! bytes, of those that wait for a resend.
//!
//! - Every attempt end and every wake-up end that the worker writes is held
//!   from the start of its write to the end of its write ([`HeldEnds::hold`]
//!   gives a [`HeldEnd`] of its [`EndSubject`]; dropping it gives its count
//!   and its bytes back). The resend rule of the end path
//!   ([`crate::worker::end_write_span`]) sends it again until a send
//!   applies, a send is refused for good, or the end was held for the
//!   self-stop bound `T_self`.
//! - An end that a send did not write is kept for a resend
//!   ([`HeldEnd::keep_for_resend`] gives its [`KeptEnd`]). The kept ends have
//!   at most [`HELD_ENDS_BYTE_BOUND`] bytes, the library's own bound; it is
//!   checked and charged in one critical section. Each end charges its fixed
//!   memory too ([`HELD_END_FIXED_BYTES`]), so the byte bound also bounds
//!   the number of kept ends. An end that would pass the bound is not kept,
//!   and the store asks the worker to stop by the liveness rule
//!   ([`LivenessGate::request_end_path_stop`]): the worker fails closed, and
//!   the reaper recovers the row after the stop.
//! - The first send of an end takes no place in the store: a database that
//!   writes each end at its first send stops no worker, however many bytes of
//!   results are in flight at once. The seats that run bound these ends, and
//!   the claim gate counts them.
//! - An end about which the database gave no answer for `T_self` asks the
//!   same stop ([`HeldEnd::stop_past_self_stop`]). No end is dropped silently.
//!   A send that waited in the database until it was cancelled, that gave up its
//!   wait for a lock, or that ended for a conflict with another transaction (a
//!   deadlock, a serialization failure) is an answer
//!   ([`HeldEnd::count_self_stop_again`]): a transaction that holds the workflow run of
//!   the end, or a DDL statement on the table of the ends, stops no worker.
//!   The same holds for an end that waits in the queue of the batcher behind
//!   such sends ([`HeldEnd::waited_behind_others`]).
//! - The claim gate ([`HeldEnds::claim_gate`]) lets no claim start while
//!   the liveness gate of the worker is closed, while the held ends and the
//!   ends in transit reach the claim budget of the worker
//!   ([`HeldEndsCapacity`], `H`), or while the held ends leave less than one
//!   share of the byte bound free (the byte bound divided by `H`).
//! - An attempt is handed over from its slot to its writer with an
//!   [`EndHandOver`]: it is taken when a child takes the run, while the slot
//!   still holds the dispatch, and it drops after the end was written. The
//!   slot keeps the [`HandOverSlotGuard`] while it holds the run; when the
//!   guard drops, the end is in transit to its writer, and the claim gate
//!   counts it. The hold of the same end ends the transit ([`HeldEnds::hold`]),
//!   so the claim gate counts each end once. A hand-over charges no bytes.
//! - The store shares the [`LockRegains`] of the worker's end batcher: a
//!   confirmation of liveness after a loss wakes the ends that wait between
//!   two sends, and starts the reconnect ramp of the batcher.
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::worker::liveness::{EndPathStop, EndPathStopRequest, LivenessGate};
use crate::worker::reconnect_flush::LockRegains;
use crate::worker::telemetry::WorkerTelemetry;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::config::ByteSize;

#[cfg(test)]
mod tests;

/// The most bytes of ends that one worker keeps for a resend at once
/// ([`held_bytes_of`] of each end). Two values of the largest stored size
/// (`STORED_VALUE_MAXIMUM`, 256 MiB) fit, so one end of that size is kept
/// beside any ends below it.
pub const HELD_ENDS_BYTE_BOUND: ByteSize = ByteSize::from_mebibytes(512);

/// The memory of a held end beside its stored values: its item, its queued row
/// and its waiting send, rounded up to 1 KiB. Engine tuning: a larger value
/// lets the store keep fewer small ends. The byte bound holds with any value.
pub const HELD_END_FIXED_BYTES: ByteSize = ByteSize::from_kibibytes(1);

/// Whose end the store holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndSubject {
    /// A write about an attempt of this task run: its end, its release, or
    /// the begin of its fresh-process confirmation.
    TaskRun(Uuid),
    /// The end of a wake-up of this workflow run.
    WakeUp(Uuid),
}

impl fmt::Display for EndSubject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TaskRun(task_run_id) => write!(formatter, "task run {task_run_id}"),
            Self::WakeUp(workflow_run_id) => {
                write!(formatter, "the wake-up of workflow run {workflow_run_id}")
            }
        }
    }
}

/// `H`: the claim budget of the worker, the held ends at which its claim gate
/// closes. Built only by [`HeldEndsCapacity::of_claim_budget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldEndsCapacity(NonZeroUsize);

impl HeldEndsCapacity {
    /// The capacity of a worker of the claim budget `budget`: its seats and the
    /// attempts that it claims ahead of them. An attempt whose end is in its write
    /// is still one that the worker holds, and its seat runs the next one
    /// meanwhile. A capacity of the seats alone would let the writes of the ends
    /// stop the seats. Pure.
    pub fn of_claim_budget(budget: ClaimLimit) -> Self {
        match NonZeroUsize::new(budget.get()) {
            Some(count) => Self(count),
            None => panic!("a claim budget is at least 1"),
        }
    }

    /// The capacity of `count` ends: a store with no worker profile (the
    /// tests of the store and the in-process worker of a test runtime).
    pub(crate) const fn of_count(count: NonZeroUsize) -> Self {
        Self(count)
    }

    /// The count.
    pub const fn get(self) -> NonZeroUsize {
        self.0
    }
}

/// Whether a claim pass may claim now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimGate {
    /// The pass may claim.
    Open,
    /// The liveness gate of the worker is closed (a drain, a declared
    /// death, a release line change, a self-stop, or an end path stop).
    LivenessClosed,
    /// The held ends and the ends in transit to their writer reached
    /// [`HeldEndsCapacity`]: `held` is their sum.
    HeldEndsFull { held: NonZeroUsize },
    /// The held ends leave less than one share of the byte bound free.
    HeldBytesFull { held_bytes: ByteSize },
}

/// Why an end was not kept for a resend: ends of `kept_bytes` are kept, the end
/// needs `needed` more, and that passes the byte bound `bound` of the store.
/// The store asked the worker to stop by the liveness rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldEndsAtBound {
    pub kept_bytes: ByteSize,
    pub needed: ByteSize,
    pub bound: ByteSize,
}

impl HeldEndsAtBound {
    /// The liveness stop of this refusal for the end of `subject`. Pure.
    pub const fn stop_of(self, subject: EndSubject) -> EndPathStop {
        EndPathStop::StoreAtByteBound {
            subject,
            kept_bytes: self.kept_bytes,
            needed: self.needed,
            bound: self.bound,
        }
    }
}

/// The time an end may still be held before its self-stop bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldTimeLeft {
    /// The bound is this far ahead.
    Left(Duration),
    /// The database gave no answer about the end for `T_self`.
    ReachedSelfStop,
}

/// Whether a hold passed one more `T_self` since its self-stop time started
/// last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LongHold {
    NoneMore,
    /// It did, and it is this long now.
    PassedOneMore {
        held_for: Duration,
    },
}

/// The count and the bytes of the held ends and of those kept for a resend,
/// and the attempts in hand-over.
#[derive(Debug)]
struct Ledger {
    /// The ends whose write runs ([`HeldEnd`]).
    held_count: usize,
    /// Read by the claim gate; the bound of the store does not hold it.
    held_bytes: ByteSize,
    /// Of `held_count`: the ends that a send did not write ([`KeptEnd`]).
    kept_count: usize,
    /// At most the byte bound: [`HeldEnd::keep_for_resend`] checks it.
    kept_bytes: ByteSize,
    /// The attempts between the dispatch to their child and the hold of
    /// their end ([`EndHandOver`]).
    handed_over: usize,
    /// Of `handed_over`: the attempts whose slot let go of the run and whose
    /// end no writer holds yet. Read by the claim gate.
    in_transit: usize,
    /// Next monotonic id assigned to a hand-over.
    next_hand_over_id: u64,
    /// Stage of every active hand-over, stored by value under the ledger lock
    /// with zero per-hand-over heap allocation.
    hand_over_stages: HashMap<u64, HandOverStage>,
    /// The newest hand-over id of each subject, so that the hold of its end
    /// ends its transit.
    latest_hand_over: HashMap<EndSubject, u64>,
}

/// Where one hand-over is. Read and changed only under the ledger lock, so
/// `in_transit` counts each hand-over in transit exactly once. Absence from
/// [`Ledger::hand_over_stages`] means the hand-over already ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandOverStage {
    /// The slot holds the run.
    WithSlot,
    /// The slot let go of the run; its end is on its way to the writer.
    InTransit,
    /// The writer holds or held the end, so it is counted there.
    Held,
}

struct Shared {
    capacity: HeldEndsCapacity,
    /// The most bytes of the ends that are kept for a resend.
    byte_bound: ByteSize,
    /// `T_self`: how long the database may give no answer about an end.
    self_stop_after: Duration,
    liveness: LivenessGate,
    regains: LockRegains,
    /// The points of the held end gauges, the refused ends and the resends.
    telemetry: WorkerTelemetry,
    ledger: Mutex<Ledger>,
}

/// The ends that this worker holds while their writes run. Clones share one
/// store. One lock guards every read and write; no caller holds it across
/// an await.
#[derive(Clone)]
pub struct HeldEnds(Arc<Shared>);

impl fmt::Debug for HeldEnds {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HeldEnds")
            .field("capacity", &self.0.capacity)
            .field("byte_bound", &self.0.byte_bound)
            .field("self_stop_after", &self.0.self_stop_after)
            .field("ledger", &*self.lock())
            .finish()
    }
}

/// One held end. Dropping it gives its count and its bytes back. Built only
/// by [`HeldEnds::hold`].
#[must_use = "dropping the held end ends its hold at once"]
pub struct HeldEnd {
    ends: HeldEnds,
    subject: EndSubject,
    bytes: ByteSize,
    held_at: Instant,
    /// The start of the self-stop time: the hold, or the last answer of a
    /// database that works, to a send of the end
    /// ([`Self::count_self_stop_again`]) or to other ends while this one waited
    /// in the queue ([`Self::waited_behind_others`]).
    counted_from: Mutex<Instant>,
}

impl fmt::Debug for HeldEnd {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HeldEnd")
            .field("subject", &self.subject)
            .field("bytes", &self.bytes)
            .field("held_at", &self.held_at)
            .finish()
    }
}

/// The place of a held end among the ends that the store keeps for a resend,
/// under its byte bound. Dropping it gives the place back. Built only by
/// [`HeldEnd::keep_for_resend`].
#[derive(Debug)]
#[must_use = "dropping the kept end gives its place in the store back at once"]
pub struct KeptEnd<'held> {
    held: &'held HeldEnd,
}

/// One attempt between the dispatch to its child and the hold of its end.
/// While it is in transit ([`HandOverSlotGuard`] dropped) the claim gate
/// counts it as a held end. It charges no bytes. Built only by
/// [`HeldEnds::hand_over`].
#[must_use = "dropping the hand-over ends it at once"]
pub struct EndHandOver {
    ends: HeldEnds,
    subject: EndSubject,
    id: u64,
}

impl fmt::Debug for EndHandOver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EndHandOver")
            .finish_non_exhaustive()
    }
}

/// The slot's side of one hand-over: the slot keeps it while it holds the
/// run. Dropping it puts the end in transit to its writer, unless the
/// hand-over already ended. Built only by [`HeldEnds::hand_over`].
#[must_use = "dropping the slot guard puts the end in transit at once"]
pub struct HandOverSlotGuard {
    ends: HeldEnds,
    id: u64,
}

impl fmt::Debug for HandOverSlotGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HandOverSlotGuard")
            .finish_non_exhaustive()
    }
}

/// The bytes that an end charges in the store: the estimated bytes of its
/// item and [`HELD_END_FIXED_BYTES`]. Pure.
pub fn held_bytes_of(
    item: &perennial_core_store::broker::terminalization::EndTaskRunItem,
) -> ByteSize {
    let estimated = crate::worker::finalize_batch::estimated_item_bytes(item);
    let estimated = u64::try_from(estimated).unwrap_or(u64::MAX);
    ByteSize::from_bytes(estimated.saturating_add(HELD_END_FIXED_BYTES.size_bytes()))
}

impl HeldEnds {
    /// An empty store with the claim gate capacity `capacity`, the byte bound
    /// [`HELD_ENDS_BYTE_BOUND`], and the self-stop bound `self_stop_after`
    /// (`T_self`) of each held end. `liveness` is the gate of the worker,
    /// which the claim gate reads and which the byte bound asks to stop;
    /// `regains` is shared with the end batcher of the worker.
    pub fn new(
        capacity: HeldEndsCapacity,
        self_stop_after: Duration,
        liveness: LivenessGate,
        regains: LockRegains,
        telemetry: WorkerTelemetry,
    ) -> Self {
        Self::with_byte_bound(
            capacity,
            HELD_ENDS_BYTE_BOUND,
            self_stop_after,
            liveness,
            regains,
            telemetry,
        )
    }

    fn with_byte_bound(
        capacity: HeldEndsCapacity,
        byte_bound: ByteSize,
        self_stop_after: Duration,
        liveness: LivenessGate,
        regains: LockRegains,
        telemetry: WorkerTelemetry,
    ) -> Self {
        Self(Arc::new(Shared {
            capacity,
            byte_bound,
            self_stop_after,
            liveness,
            regains,
            telemetry,
            ledger: Mutex::new(Ledger {
                held_count: 0,
                held_bytes: ByteSize::from_bytes(0),
                kept_count: 0,
                kept_bytes: ByteSize::from_bytes(0),
                handed_over: 0,
                in_transit: 0,
                next_hand_over_id: 0,
                hand_over_stages: HashMap::new(),
                latest_hand_over: HashMap::new(),
            }),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Ledger> {
        // A poisoned lock means a panic while the ledger was held; its counts
        // are still valid values, so they are used as they are.
        self.0.ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hold the end of `subject`, of `bytes` bytes, while its write runs. The
    /// hold starts now: its self-stop bound is `T_self` from now. No bound
    /// refuses it: the end is in memory before its write starts, and a send
    /// can write it at once. An end of `subject` in transit is held from now
    /// on, so the claim gate counts it once. Never waits.
    pub fn hold(&self, subject: EndSubject, bytes: ByteSize) -> HeldEnd {
        let mut ledger = self.lock();
        end_the_transit_of(subject, &mut ledger);
        ledger.held_count += 1;
        ledger.held_bytes =
            ByteSize::from_bytes(ledger.held_bytes.size_bytes() + bytes.size_bytes());
        self.0
            .telemetry
            .held_ends_changed(ledger.held_count, ledger.held_bytes);
        let held_at = Instant::now();
        HeldEnd {
            ends: self.clone(),
            subject,
            bytes,
            held_at,
            counted_from: Mutex::new(held_at),
        }
    }

    /// Whether a claim pass may claim now: [`ClaimGate::LivenessClosed`]
    /// while the liveness gate is closed, else the gate of the held ends
    /// ([`gate_of`]). Reads the two shared records, one after the other;
    /// never waits.
    pub fn claim_gate(&self) -> ClaimGate {
        match self.0.liveness.is_claim_allowed() {
            false => ClaimGate::LivenessClosed,
            true => gate_of(self.0.capacity, self.0.byte_bound, &self.lock()),
        }
    }

    /// Above 0 while the write of an end has not ended: the held ends and the
    /// hand-overs, which live until their end is written. The worker stop waits
    /// for 0. An end in its write can count twice here, once for each.
    pub fn ends_in_flight(&self) -> usize {
        let ledger = self.lock();
        ledger.held_count.saturating_add(ledger.handed_over)
    }

    /// Count the attempt `subject` as handed over from now until the returned
    /// hand-over drops. The slot keeps the returned guard while it holds the
    /// run; from the drop of the guard to the hold of the end, the claim gate
    /// counts the end as one in transit. Charges no bytes. Never waits.
    pub fn hand_over(&self, subject: EndSubject) -> (EndHandOver, HandOverSlotGuard) {
        let mut ledger = self.lock();
        ledger.handed_over += 1;
        let id = ledger.next_hand_over_id;
        ledger.next_hand_over_id = id.wrapping_add(1);
        let _replaced_stage = ledger.hand_over_stages.insert(id, HandOverStage::WithSlot);
        let _older = ledger.latest_hand_over.insert(subject, id);
        drop(ledger);
        (
            EndHandOver {
                ends: self.clone(),
                subject,
                id,
            },
            HandOverSlotGuard {
                ends: self.clone(),
                id,
            },
        )
    }

    /// The confirmations of liveness after a loss of this worker, shared
    /// with its end batcher.
    pub fn regains(&self) -> &LockRegains {
        &self.0.regains
    }

    /// The telemetry of the worker, for the points of the end path.
    pub fn telemetry(&self) -> &WorkerTelemetry {
        &self.0.telemetry
    }

    /// `T_self`: how long the database may give no answer about an end.
    pub fn self_stop_after(&self) -> Duration {
        self.0.self_stop_after
    }

    fn request_stop(&self, stop: EndPathStop) {
        match self.0.liveness.request_end_path_stop(stop) {
            EndPathStopRequest::First => tracing::error!(
                cause = %stop,
                "the worker stops by the liveness rule: {stop}",
            ),
            EndPathStopRequest::AlreadyRequested(kept) => tracing::error!(
                cause = %stop,
                kept = %kept,
                "the end path asked again for the stop of the worker: {stop}",
            ),
        }
    }

    /// The held count and the held bytes, for the tests of the accounting.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn held(&self) -> (usize, ByteSize) {
        let ledger = self.lock();
        (ledger.held_count, ledger.held_bytes)
    }

    /// The count and the bytes of the ends kept for a resend, for the tests of
    /// the bound.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn kept(&self) -> (usize, ByteSize) {
        let ledger = self.lock();
        (ledger.kept_count, ledger.kept_bytes)
    }

    /// The attempts in hand-over, for the tests of the hand-over order.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn handed_over(&self) -> usize {
        self.lock().handed_over
    }

    /// The ends in transit to their writer, for the tests of the gate.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn in_transit(&self) -> usize {
        self.lock().in_transit
    }
}

impl HeldEnd {
    /// Whose end it is.
    pub fn subject(&self) -> EndSubject {
        self.subject
    }

    /// The telemetry of the worker, for the points of the end path.
    pub fn telemetry(&self) -> &WorkerTelemetry {
        self.ends.telemetry()
    }

    /// A send of the end waited in the database until it was cancelled, gave up
    /// its wait for a lock, or ended for a conflict with another transaction (a
    /// deadlock, a serialization failure), and the server said so at `now`: the
    /// self-stop time counts from `now` again. The database works, so a stop of
    /// the worker would lose the end and all other work of the worker, and no
    /// other worker could write the end sooner. Says whether the hold passed one
    /// more `T_self`.
    pub fn count_self_stop_again(&self, now: Instant) -> LongHold {
        self.count_again_from(now)
    }

    /// The end waited in the queue of the batcher and had no send, while the
    /// database wrote a batch of other ends, held it back, or ended it for a
    /// deadlock or a serialization failure at `answered_at`: the time of the
    /// self-stop bound counts from then on, or from its present start when that
    /// is later. Answers as [`Self::count_self_stop_again`].
    pub fn waited_behind_others(&self, answered_at: Instant) -> LongHold {
        let counted_from = *self.lock_counted_from();
        self.count_again_from(answered_at.max(counted_from))
    }

    /// Start the time of the self-stop bound at `from`, and say whether the
    /// hold passed one more `T_self` since the start before it.
    fn count_again_from(&self, from: Instant) -> LongHold {
        let mut counted_from = self.lock_counted_from();
        let self_stop_times = |until: Instant| {
            self.held_for(until).as_nanos() / self.ends.0.self_stop_after.as_nanos().max(1)
        };
        let passed_before = self_stop_times(*counted_from);
        *counted_from = from;
        match self_stop_times(from) > passed_before {
            true => LongHold::PassedOneMore {
                held_for: self.held_for(from),
            },
            false => LongHold::NoneMore,
        }
    }

    fn lock_counted_from(&self) -> MutexGuard<'_, Instant> {
        // A poisoned lock means a panic while the instant was held; it is
        // still a valid value, so it is used as it is.
        self.counted_from
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The time since the hold.
    pub fn held_for(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.held_at)
    }

    /// The instant at which the end reaches its self-stop bound: `T_self`
    /// after its hold, or after the last send that waited in the database or that
    /// the database ended for a deadlock or a serialization failure
    /// ([`Self::count_self_stop_again`]), or after the last answer to other ends
    /// while this one waited in the queue ([`Self::waited_behind_others`]).
    pub fn self_stop_at(&self) -> Instant {
        *self.lock_counted_from() + self.ends.0.self_stop_after
    }

    /// The time left before the self-stop bound at `now`. Pure.
    pub fn time_left(&self, now: Instant) -> HoldTimeLeft {
        match self.self_stop_at().checked_duration_since(now) {
            Some(left) if !left.is_zero() => HoldTimeLeft::Left(left),
            Some(_) | None => HoldTimeLeft::ReachedSelfStop,
        }
    }

    /// The confirmations of liveness after a loss that wake this end
    /// between two sends.
    pub fn regains(&self) -> &LockRegains {
        self.ends.regains()
    }

    /// Keep the end, which a send did not write, for a resend, until the
    /// returned place drops: the bytes of the kept ends are checked and
    /// charged in one critical section. An end takes one place, whatever the
    /// number of its sends.
    ///
    /// Errors: [`HeldEndsAtBound`] when the end would pass the bound; nothing
    /// is charged, and the store has asked the worker to stop by the
    /// liveness rule (the claim gate is closed at once). Never waits.
    pub fn keep_for_resend(&self) -> Result<KeptEnd<'_>, HeldEndsAtBound> {
        let refused = {
            let mut ledger = self.ends.lock();
            match past_the_bound(self.ends.0.byte_bound, &ledger, self.bytes) {
                Some(refused) => refused,
                None => {
                    ledger.kept_count += 1;
                    ledger.kept_bytes = ByteSize::from_bytes(
                        ledger.kept_bytes.size_bytes() + self.bytes.size_bytes(),
                    );
                    return Ok(KeptEnd { held: self });
                }
            }
        };
        self.telemetry().held_end_refused();
        self.ends.request_stop(refused.stop_of(self.subject));
        Err(refused)
    }

    /// The database gave no answer about the end for `T_self`: ask the
    /// worker to stop by the liveness rule (the claim gate closes at once).
    /// Returns the cause it asked with. Never waits.
    pub fn stop_past_self_stop(&self) -> EndPathStop {
        let stop = EndPathStop::PastSelfStop {
            subject: self.subject,
            held_for: self.held_at.elapsed(),
            self_stop_after: self.ends.0.self_stop_after,
        };
        self.ends.request_stop(stop);
        stop
    }
}

impl Drop for HeldEnd {
    fn drop(&mut self) {
        let mut ledger = self.ends.lock();
        // Only `hold` charges, and only its held end gives back what it
        // charged: both counts cover this end.
        let (Some(held_count), Some(held_bytes)) = (
            ledger.held_count.checked_sub(1),
            ledger
                .held_bytes
                .size_bytes()
                .checked_sub(self.bytes.size_bytes()),
        ) else {
            panic!(
                "the held end of {} ({} bytes) gives back more than the ledger holds ({:?})",
                self.subject,
                self.bytes.size_bytes(),
                *ledger,
            );
        };
        ledger.held_count = held_count;
        ledger.held_bytes = ByteSize::from_bytes(held_bytes);
        self.ends
            .0
            .telemetry
            .held_ends_changed(ledger.held_count, ledger.held_bytes);
    }
}

impl Drop for KeptEnd<'_> {
    fn drop(&mut self) {
        let HeldEnd {
            ends,
            subject,
            bytes,
            held_at: _,
            counted_from: _,
        } = self.held;
        let mut ledger = ends.lock();
        // Only `keep_for_resend` charges, and only its kept end gives back
        // what it charged: both counts cover this end.
        let (Some(kept_count), Some(kept_bytes)) = (
            ledger.kept_count.checked_sub(1),
            ledger
                .kept_bytes
                .size_bytes()
                .checked_sub(bytes.size_bytes()),
        ) else {
            panic!(
                "the kept end of {subject} ({} bytes) gives back more than the ledger holds \
                 ({:?})",
                bytes.size_bytes(),
                *ledger,
            );
        };
        ledger.kept_count = kept_count;
        ledger.kept_bytes = ByteSize::from_bytes(kept_bytes);
    }
}

/// The end of `subject` is held from now on: an end in transit leaves the
/// count of the transit, and a slot that still holds the run puts nothing in
/// transit when it lets go.
fn end_the_transit_of(subject: EndSubject, ledger: &mut Ledger) {
    let Some(&id) = ledger.latest_hand_over.get(&subject) else {
        return;
    };
    let Some(stage) = ledger.hand_over_stages.get_mut(&id) else {
        return;
    };
    match *stage {
        HandOverStage::WithSlot => *stage = HandOverStage::Held,
        HandOverStage::InTransit => {
            let Some(in_transit) = ledger.in_transit.checked_sub(1) else {
                panic!("the end of {subject} leaves a transit that the ledger does not count");
            };
            ledger.in_transit = in_transit;
            *stage = HandOverStage::Held;
        }
        HandOverStage::Held => {}
    }
}

impl Drop for HandOverSlotGuard {
    fn drop(&mut self) {
        let mut ledger = self.ends.lock();
        let Some(stage) = ledger.hand_over_stages.get_mut(&self.id) else {
            // The hand-over already ended before the slot let go: nothing is
            // in transit.
            return;
        };
        match *stage {
            HandOverStage::WithSlot => {
                *stage = HandOverStage::InTransit;
                ledger.in_transit += 1;
            }
            // The writer held the end before the slot let go: nothing is in
            // transit.
            HandOverStage::Held => {}
            HandOverStage::InTransit => {
                panic!("a hand-over has one slot guard, and it drops once")
            }
        }
    }
}

impl Drop for EndHandOver {
    fn drop(&mut self) {
        let mut ledger = self.ends.lock();
        // A later hand-over of the same subject has its own id in the ledger.
        if ledger.latest_hand_over.get(&self.subject) == Some(&self.id) {
            let _own = ledger.latest_hand_over.remove(&self.subject);
        }
        let stage = ledger.hand_over_stages.remove(&self.id);
        // Only `hand_over` counts one up, and each hand-over drops once; only
        // its slot guard counts it in transit, and only the hold takes it out.
        let in_transit = match stage {
            Some(HandOverStage::WithSlot | HandOverStage::Held) => Some(ledger.in_transit),
            Some(HandOverStage::InTransit) => ledger.in_transit.checked_sub(1),
            None => None,
        };
        let (Some(handed_over), Some(in_transit)) = (ledger.handed_over.checked_sub(1), in_transit)
        else {
            panic!(
                "an end hand-over at {:?} gives back more than the ledger holds ({:?})",
                stage, *ledger
            );
        };
        ledger.handed_over = handed_over;
        ledger.in_transit = in_transit;
    }
}

/// The refusal of one more end of `needed` bytes, when it would pass
/// `byte_bound` among the kept ends of `ledger`, or none. Pure.
fn past_the_bound(
    byte_bound: ByteSize,
    ledger: &Ledger,
    needed: ByteSize,
) -> Option<HeldEndsAtBound> {
    let kept = ledger.kept_bytes.size_bytes();
    let free = byte_bound.size_bytes().saturating_sub(kept);
    (needed.size_bytes() > free).then_some(HeldEndsAtBound {
        kept_bytes: ledger.kept_bytes,
        needed,
        bound: byte_bound,
    })
}

/// The gate of a ledger. Pure.
///
/// - [`ClaimGate::HeldEndsFull`] when the held count plus the ends in
///   transit to their writer is at `capacity`: an end in transit is held in
///   a moment, and its slot is free already;
/// - else [`ClaimGate::HeldBytesFull`] when the held bytes leave less than one
///   share of the byte bound free, `byte_bound / capacity`;
/// - else [`ClaimGate::Open`].
fn gate_of(capacity: HeldEndsCapacity, byte_bound: ByteSize, ledger: &Ledger) -> ClaimGate {
    let count_full = match NonZeroUsize::new(ledger.held_count + ledger.in_transit) {
        Some(held) if held >= capacity.get() => Some(held),
        Some(_) | None => None,
    };
    let seats = u64::try_from(capacity.get().get()).unwrap_or(u64::MAX);
    let share = byte_bound.size_bytes() / seats;
    let free = byte_bound
        .size_bytes()
        .saturating_sub(ledger.held_bytes.size_bytes());
    match (count_full, free < share) {
        (Some(held), _) => ClaimGate::HeldEndsFull { held },
        (None, true) => ClaimGate::HeldBytesFull {
            held_bytes: ledger.held_bytes,
        },
        (None, false) => ClaimGate::Open,
    }
}

/// A store of 64 seats with the library's byte bound, a self-stop bound of
/// 120 s and a liveness gate of its own, for the tests that need a store.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_held_ends() -> HeldEnds {
    test_held_ends_with(LockRegains::new(), Duration::from_secs(120))
}

/// [`test_held_ends`] whose confirmations after a loss go to `regains` and
/// whose ends reach their self-stop bound after `self_stop_after`.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_held_ends_with(regains: LockRegains, self_stop_after: Duration) -> HeldEnds {
    test_held_ends_on(
        crate::worker::liveness::LivenessState::new(tokio_util::sync::CancellationToken::new())
            .gate(),
        regains,
        self_stop_after,
    )
}

/// [`test_held_ends_with`] on the liveness gate `liveness`.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_held_ends_on(
    liveness: LivenessGate,
    regains: LockRegains,
    self_stop_after: Duration,
) -> HeldEnds {
    const TEST_SEATS: NonZeroUsize = match NonZeroUsize::new(64) {
        Some(count) => count,
        None => panic!("64 is not zero"),
    };
    HeldEnds::new(
        HeldEndsCapacity::of_count(TEST_SEATS),
        self_stop_after,
        liveness,
        regains,
        WorkerTelemetry::Off,
    )
}

/// [`test_held_ends_bounded`] whose points record in `telemetry`.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_held_ends_watched(
    seats: NonZeroUsize,
    byte_bound: ByteSize,
    telemetry: WorkerTelemetry,
) -> HeldEnds {
    HeldEnds::with_byte_bound(
        HeldEndsCapacity::of_count(seats),
        byte_bound,
        Duration::from_secs(120),
        crate::worker::liveness::LivenessState::new(tokio_util::sync::CancellationToken::new())
            .gate(),
        LockRegains::new(),
        telemetry,
    )
}

/// A store of `seats` seats and at most `byte_bound` bytes, on `liveness`, for
/// the tests that reach the bound.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_held_ends_bounded(
    seats: NonZeroUsize,
    byte_bound: ByteSize,
    liveness: LivenessGate,
) -> HeldEnds {
    HeldEnds::with_byte_bound(
        HeldEndsCapacity::of_count(seats),
        byte_bound,
        Duration::from_secs(120),
        liveness,
        LockRegains::new(),
        WorkerTelemetry::Off,
    )
}
