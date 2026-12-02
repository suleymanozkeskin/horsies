//! The ends of attempts that the worker holds while their writes wait: a
//! registry bounded by a count and by bytes.
//!
//! - The slot of an attempt is free once its end is read. The end then
//!   waits for its write outside the slot. A held end takes a
//!   [`HeldEndTicket`] from [`HeldEnds::reserve`]; the ticket gives its
//!   count and its bytes back when it drops.
//! - Two bounds, both checked in one critical section: the count bound
//!   [`HeldEndsCapacity`] (`H`, the seats of the profile) and the byte bound
//!   `M`, the resolved `held_results_budget` of the worker
//!   ([`ResolvedHeldResults`]). A worker with no budget holds no end.
//! - The claim pass reads [`claim_gate`]: it claims nothing while the
//!   liveness lock of the worker is not confirmed held, while the held ends
//!   and the ends in transit (below) are at `H`, or while the free bytes are
//!   below one share of the budget, `floor(M / H)`.
//! - The liveness watchdog counts a held end as a task at risk. The runner
//!   beats, the stop routing and the fail-closed kill never read this
//!   registry: a held end has no child and no beat.
//! - An attempt is handed over from its slot to its end writer with an
//!   [`EndHandOver`]: it is taken when a child takes the run, before the
//!   dispatch guard of the run can drop, and it drops after the writer read
//!   the end and took its hold. The slot keeps the [`HandOverSlotGuard`] of
//!   the hand-over while it holds the run; when the guard drops, the end is
//!   in transit to its writer, and the claim gate counts it as a held end
//!   until the hand-over drops. A hand-over charges no bytes.
//! - An end that the writer does not hold (no budget, the held ends full, a
//!   payload larger than the free bytes) keeps an [`UnheldEndSend`] while
//!   its one send runs. It counts for liveness only: it charges no count and
//!   no bytes, and the claim gate does not read it.
//! - So the liveness watchdog sees the attempt held at every moment from its
//!   dispatch to the end of its write, held or not.
//! - A confirmation of the liveness lock after a loss wakes the ends that
//!   wait between two sends ([`HeldEnds::lock_regained`]), starts their
//!   waits between sends again ([`HeldEnds::last_lock_regain`]), and starts
//!   the reconnect ramp of the finalize batcher: all read one
//!   [`LockRegains`].
//! - Each change of the held count and bytes sets the gauges
//!   `horsies.finalize.held_ends` and `horsies.finalize.held_bytes`, inside
//!   the same critical section, so the gauges hold the last state.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::futures::Notified;

use crate::core::config::{ByteSize, HeldResultsBudget, ResolvedHeldResults, WorkerProfile};
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::liveness::{LockHold, LockHoldView};
use crate::worker::reconnect_flush::{JitterFraction, LastRegain, LockRegains};

#[cfg(test)]
mod tests;

/// The most ends that the worker holds at once: the tasks that its children
/// run at once (one per isolated child, the seats of each shared child).
/// Built only by [`HeldEndsCapacity::of_profile`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeldEndsCapacity(NonZeroUsize);

impl HeldEndsCapacity {
    /// The capacity of a worker of `profile`: its seat count. Pure.
    ///
    /// Panics on a profile with no seat: the app config refuses a profile
    /// with no child, so a validated profile has a seat.
    pub(crate) fn of_profile(profile: &WorkerProfile) -> Self {
        let seats = usize::try_from(profile.seat_count()).unwrap_or(usize::MAX);
        match NonZeroUsize::new(seats) {
            Some(seats) => Self(seats),
            None => panic!("a validated worker profile has at least one seat"),
        }
    }

    /// The capacity of `count` ends, for the tests of the registry.
    #[cfg(test)]
    pub(crate) const fn of_count(count: NonZeroUsize) -> Self {
        Self(count)
    }

    /// The count.
    pub(crate) const fn get(self) -> NonZeroUsize {
        self.0
    }
}

/// Whether a claim pass may claim, with the liveness lock and the held
/// ends counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimGate {
    /// The pass may claim.
    Open,
    /// The liveness lock of the worker is not confirmed held: lost, or
    /// taken again with no confirmation yet. A task claimed now has no lock
    /// that keeps a peer from recovering its row, so the pass claims
    /// nothing.
    LivenessNotHeld,
    /// The held ends and the ends in transit to their writer reached
    /// [`HeldEndsCapacity`]: the pass claims nothing. `held` is their sum.
    HeldEndsFull { held: NonZeroUsize },
    /// The free bytes are below one share of the budget: the pass claims
    /// nothing.
    HeldBytesFull {
        held_bytes: ByteSize,
        budget: HeldResultsBudget,
    },
}

/// The answer of the reservation that an end asks for when its writer reads
/// it.
#[derive(Debug)]
pub(crate) enum Reservation {
    /// The end fits: it is held, and its count and bytes count until the
    /// ticket drops.
    Held(HeldEndTicket),
    /// Held ends are at [`HeldEndsCapacity`]: nothing is held.
    HeldEndsFull { capacity: HeldEndsCapacity },
    /// The end does not fit the free bytes: nothing is held.
    DoesNotFit { free: ByteSize, needed: ByteSize },
    /// The worker has no budget (`OutageTolerance::None`): nothing is held.
    NoBudget,
}

/// The count and the bytes of the held ends, the attempts in hand-over,
/// and the ends that are not held while their one send runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Ledger {
    held_count: usize,
    /// At most the budget: [`HeldEnds::reserve`] checks it.
    held_bytes: ByteSize,
    /// The attempts between the dispatch to their child and the read of
    /// their end ([`EndHandOver`]). Read by the liveness watchdog.
    handed_over: usize,
    /// Of `handed_over`: the attempts whose slot let go of the run, so their
    /// end is in transit to its writer ([`HandOverStage::InTransit`]). Read
    /// by the claim gate.
    in_transit: usize,
    /// The ends that are not held, while their one send runs
    /// ([`UnheldEndSend`]). Read by the liveness watchdog only.
    unheld_sends: usize,
}

/// Where one hand-over is. Read and changed only under the ledger lock, so
/// `in_transit` counts each hand-over in transit exactly once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandOverStage {
    /// The slot holds the run.
    WithSlot,
    /// The slot let go of the run; its end is on its way to the writer.
    InTransit,
    /// The hand-over dropped: the writer read the end, or the submitter left.
    Ended,
}

struct Shared {
    capacity: HeldEndsCapacity,
    budget: ResolvedHeldResults,
    ledger: Mutex<Ledger>,
    telemetry: WorkerTelemetry,
    /// The confirmations of the liveness lock after a loss, shared with the
    /// finalize batcher of the worker.
    regains: LockRegains,
}

/// The ends that this worker holds while their writes wait. Clones share
/// one registry. One lock guards every read and write; no caller holds it
/// across I/O.
#[derive(Clone)]
pub(crate) struct HeldEnds(Arc<Shared>);

impl fmt::Debug for HeldEnds {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HeldEnds")
            .field("capacity", &self.0.capacity)
            .field("budget", &self.0.budget)
            .field("ledger", &*self.lock())
            .finish()
    }
}

/// One held end. Dropping it gives its count and its bytes back. Built only
/// by a [`Reservation::Held`] answer.
#[must_use = "dropping the ticket ends the hold at once"]
pub(crate) struct HeldEndTicket {
    ends: HeldEnds,
    bytes: ByteSize,
}

/// One attempt between the dispatch to its child and the read of its end.
/// While it lives the liveness watchdog counts the attempt as held; while it
/// is in transit ([`HandOverSlotGuard`]) the claim gate counts it as a held
/// end. It charges no bytes. Built only by [`HeldEnds::hand_over`].
#[must_use = "dropping the hand-over ends it at once"]
pub(crate) struct EndHandOver {
    ends: HeldEnds,
    stage: Arc<Mutex<HandOverStage>>,
}

/// The slot's side of one hand-over: the slot keeps it while it holds the
/// run. Dropping it puts the end in transit to its writer, unless the
/// hand-over already ended. Built only by [`HeldEnds::hand_over`].
#[must_use = "dropping the slot guard puts the end in transit at once"]
pub(crate) struct HandOverSlotGuard {
    ends: HeldEnds,
    stage: Arc<Mutex<HandOverStage>>,
}

impl fmt::Debug for HandOverSlotGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HandOverSlotGuard")
            .finish_non_exhaustive()
    }
}

/// One end that the writer does not hold, while its one send runs. While it
/// lives the liveness watchdog counts the end as held; it charges no count
/// and no bytes, and the claim gate does not read it. Built only by
/// [`HeldEnds::unheld_send`].
#[must_use = "dropping it ends the liveness count of the send at once"]
pub(crate) struct UnheldEndSend {
    ends: HeldEnds,
}

impl fmt::Debug for UnheldEndSend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UnheldEndSend")
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for EndHandOver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EndHandOver")
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for HeldEndTicket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HeldEndTicket")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl HeldEnds {
    /// An empty registry with `capacity` and `budget`, whose count and byte
    /// changes go to `telemetry`, and whose lock confirmations after a loss
    /// go to `regains`. Sets `horsies.finalize.held_ends` and
    /// `horsies.finalize.held_bytes` to 0.
    pub(crate) fn new(
        capacity: HeldEndsCapacity,
        budget: ResolvedHeldResults,
        regains: LockRegains,
        telemetry: WorkerTelemetry,
    ) -> Self {
        let empty = Ledger {
            held_count: 0,
            held_bytes: ByteSize::from_bytes(0),
            handed_over: 0,
            in_transit: 0,
            unheld_sends: 0,
        };
        telemetry.held_ends_changed(empty.held_count, empty.held_bytes);
        Self(Arc::new(Shared {
            capacity,
            budget,
            ledger: Mutex::new(empty),
            telemetry,
            regains,
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Ledger> {
        // A poisoned lock means a panic while the ledger was held; its two
        // counts are still valid values, so they are used as they are.
        self.0.ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hold an end whose stored payload is `needed` bytes: the count and
    /// the bytes are checked and charged in one critical section. The
    /// count is checked first.
    ///
    /// Outcomes: [`Reservation::Held`] (count and bytes charged, the gauge
    /// set); [`Reservation::HeldEndsFull`], [`Reservation::DoesNotFit`],
    /// [`Reservation::NoBudget`] (nothing changed). Never waits.
    pub(crate) fn reserve(&self, needed: ByteSize) -> Reservation {
        let budget = match self.0.budget {
            ResolvedHeldResults::NotHeld => return Reservation::NoBudget,
            ResolvedHeldResults::Budget(budget) => budget,
        };
        let mut ledger = self.lock();
        let free = free_bytes(budget, ledger.held_bytes);
        match (
            ledger.held_count < self.0.capacity.get().get(),
            needed <= free,
        ) {
            (false, _) => Reservation::HeldEndsFull {
                capacity: self.0.capacity,
            },
            (true, false) => Reservation::DoesNotFit { free, needed },
            (true, true) => {
                ledger.held_count += 1;
                ledger.held_bytes =
                    ByteSize::from_bytes(ledger.held_bytes.size_bytes() + needed.size_bytes());
                self.0
                    .telemetry
                    .held_ends_changed(ledger.held_count, ledger.held_bytes);
                Reservation::Held(HeldEndTicket {
                    ends: self.clone(),
                    bytes: needed,
                })
            }
        }
    }

    /// Whether a claim pass may claim now, with the held ends counted
    /// ([`gate_of`]). The claim loop reads [`claim_gate`], which also counts
    /// the liveness lock.
    pub(crate) fn claim_gate(&self) -> ClaimGate {
        let ledger = *self.lock();
        gate_of(self.0.capacity, self.0.budget, ledger)
    }

    /// Whether an end is held, handed over, or in its one send now: a task
    /// whose row a peer must not recover while its end write waits, runs, or
    /// is about to.
    pub(crate) fn holds_any(&self) -> bool {
        let ledger = *self.lock();
        ledger.held_count > 0 || ledger.handed_over > 0 || ledger.unheld_sends > 0
    }

    /// The ends whose write has not settled now: held, handed over to their
    /// writer and not read yet, or in their one send. The worker stop reads
    /// it when its outcome write drain ends with writes still running.
    pub(crate) fn ends_in_flight(&self) -> usize {
        let ledger = *self.lock();
        ledger
            .held_count
            .saturating_add(ledger.handed_over)
            .saturating_add(ledger.unheld_sends)
    }

    /// Count one attempt as held for liveness from now until the returned
    /// hand-over drops. The slot keeps the returned guard while it holds the
    /// run; from the drop of the guard to the drop of the hand-over, the
    /// claim gate counts the end as held. Charges no bytes. Never waits.
    pub(crate) fn hand_over(&self) -> (EndHandOver, HandOverSlotGuard) {
        self.lock().handed_over += 1;
        let stage = Arc::new(Mutex::new(HandOverStage::WithSlot));
        (
            EndHandOver {
                ends: self.clone(),
                stage: Arc::clone(&stage),
            },
            HandOverSlotGuard {
                ends: self.clone(),
                stage,
            },
        )
    }

    /// Count one end that is not held as held for liveness from now until
    /// the returned value drops: while its one send runs. Charges no count
    /// and no bytes; the claim gate does not read it. Never waits.
    pub(crate) fn unheld_send(&self) -> UnheldEndSend {
        self.lock().unheld_sends += 1;
        UnheldEndSend { ends: self.clone() }
    }

    /// The liveness lock was confirmed after a loss: record it in the
    /// shared [`LockRegains`], which starts the reconnect ramp, and wake
    /// every end that waits between two sends now.
    pub(crate) fn note_lock_regained(&self) {
        self.0.regains.note();
    }

    /// A future that completes at the next [`HeldEnds::note_lock_regained`]
    /// after this call. It listens from the call, not from its first poll.
    pub(crate) fn lock_regained(&self) -> Notified<'_> {
        self.0.regains.regained()
    }

    /// The last confirmation of the liveness lock after a loss, as the
    /// shared [`LockRegains`] records it now. Never waits.
    pub(crate) fn last_lock_regain(&self) -> LastRegain {
        self.0.regains.last()
    }

    /// The fraction of the reconnect jitter of an end that a lock
    /// confirmation after a loss woke now.
    pub(crate) fn reconnect_jitter_fraction(&self) -> JitterFraction {
        self.0.regains.draw_jitter()
    }

    /// The attempts in hand-over, for the tests of the hand-over order.
    #[cfg(test)]
    pub(crate) fn handed_over(&self) -> usize {
        self.lock().handed_over
    }

    /// The ends in transit to their writer, for the tests of the gate.
    #[cfg(test)]
    pub(crate) fn in_transit(&self) -> usize {
        self.lock().in_transit
    }

    /// The ends that are not held while their one send runs, for the tests
    /// of the liveness count.
    #[cfg(test)]
    pub(crate) fn unheld_sends(&self) -> usize {
        self.lock().unheld_sends
    }

    /// The held count and the held bytes, for the tests of the accounting.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, ByteSize) {
        let ledger = *self.lock();
        (ledger.held_count, ledger.held_bytes)
    }
}

impl Drop for HeldEndTicket {
    fn drop(&mut self) {
        let mut ledger = self.ends.lock();
        // Only a reservation charges, and only its ticket gives back what it
        // charged: both counts cover this ticket.
        let (Some(held_count), Some(held_bytes)) = (
            ledger.held_count.checked_sub(1),
            ledger
                .held_bytes
                .size_bytes()
                .checked_sub(self.bytes.size_bytes()),
        ) else {
            panic!(
                "a held end ticket of {} bytes gives back more than the ledger holds ({:?})",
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

/// The stage of one hand-over, under the ledger lock that the caller holds.
fn lock_stage(stage: &Mutex<HandOverStage>) -> MutexGuard<'_, HandOverStage> {
    // A poisoned lock means a panic while the stage was held; the stage is
    // still a valid value, so it is used as it is.
    stage.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Drop for HandOverSlotGuard {
    fn drop(&mut self) {
        let mut ledger = self.ends.lock();
        let mut stage = lock_stage(&self.stage);
        match *stage {
            HandOverStage::WithSlot => {
                *stage = HandOverStage::InTransit;
                ledger.in_transit += 1;
            }
            // The writer read the end, or the submitter left, before the slot
            // let go: nothing is in transit.
            HandOverStage::Ended => {}
            HandOverStage::InTransit => {
                panic!("a hand-over has one slot guard, and it drops once")
            }
        }
    }
}

impl Drop for EndHandOver {
    fn drop(&mut self) {
        let mut ledger = self.ends.lock();
        let mut stage = lock_stage(&self.stage);
        // Only `hand_over` counts one up, and each hand-over drops once; only
        // its slot guard counts it in transit.
        let in_transit = match *stage {
            HandOverStage::WithSlot => Some(ledger.in_transit),
            HandOverStage::InTransit => ledger.in_transit.checked_sub(1),
            HandOverStage::Ended => None,
        };
        let (Some(handed_over), Some(in_transit)) = (ledger.handed_over.checked_sub(1), in_transit)
        else {
            panic!(
                "an end hand-over at {:?} gives back more than the ledger holds ({:?})",
                *stage, *ledger
            );
        };
        *stage = HandOverStage::Ended;
        ledger.handed_over = handed_over;
        ledger.in_transit = in_transit;
    }
}

impl Drop for UnheldEndSend {
    fn drop(&mut self) {
        let mut ledger = self.ends.lock();
        // Only `unheld_send` counts one up, and each drops once.
        let Some(unheld_sends) = ledger.unheld_sends.checked_sub(1) else {
            panic!(
                "an unheld end send gives back more than the ledger holds ({:?})",
                *ledger
            );
        };
        ledger.unheld_sends = unheld_sends;
    }
}

/// Held ends of 64 ends and 64 MiB with telemetry off, for the tests that
/// need a registry and do not read it.
#[cfg(test)]
pub(crate) fn test_held_ends() -> HeldEnds {
    test_held_ends_with(LockRegains::new())
}

/// [`test_held_ends`] whose lock confirmations after a loss go to `regains`.
#[cfg(test)]
pub(crate) fn test_held_ends_with(regains: LockRegains) -> HeldEnds {
    const TEST_CAPACITY: NonZeroUsize = match NonZeroUsize::new(64) {
        Some(count) => count,
        None => panic!("64 is not zero"),
    };
    const TEST_BUDGET_BYTES: u64 = 64 * 1_048_576;
    let budget = HeldResultsBudget::new(ByteSize::from_bytes(TEST_BUDGET_BYTES))
        .expect("64 MiB is a valid held results budget");
    HeldEnds::new(
        HeldEndsCapacity::of_count(TEST_CAPACITY),
        ResolvedHeldResults::Budget(budget),
        regains,
        WorkerTelemetry::Off,
    )
}

/// Whether a claim pass may claim now: [`ClaimGate::LivenessNotHeld`] while
/// `lock` is not confirmed held, else the gate of `held_ends`
/// ([`HeldEnds::claim_gate`]). Reads the two shared records, one after the
/// other; never waits on the database.
pub(crate) fn claim_gate(lock: &LockHoldView, held_ends: &HeldEnds) -> ClaimGate {
    match lock.hold() {
        LockHold::Held => held_ends.claim_gate(),
        LockHold::NotHeld { .. } => ClaimGate::LivenessNotHeld,
    }
}

/// The bytes of `budget` that `held` leaves free. Pure. `held` never
/// exceeds the budget; a ledger that did would give 0, which holds and
/// claims nothing more.
fn free_bytes(budget: HeldResultsBudget, held: ByteSize) -> ByteSize {
    ByteSize::from_bytes(budget.size().size_bytes().saturating_sub(held.size_bytes()))
}

/// One share of the budget: `floor(M / H)`, the part of the budget for one
/// seat. Pure.
fn share_of(budget: HeldResultsBudget, capacity: HeldEndsCapacity) -> u64 {
    let seats = u64::try_from(capacity.get().get()).unwrap_or(u64::MAX);
    budget.size().size_bytes() / seats
}

/// The gate of a ledger. Pure.
///
/// - [`ClaimGate::HeldEndsFull`] when the held count plus the ends in
///   transit to their writer is at `capacity`: an end in transit is read
///   and held in a moment, and its slot is free already;
/// - else [`ClaimGate::HeldBytesFull`] when the worker has a budget and its
///   free bytes are below one share ([`share_of`]);
/// - else [`ClaimGate::Open`].
fn gate_of(capacity: HeldEndsCapacity, budget: ResolvedHeldResults, ledger: Ledger) -> ClaimGate {
    let count_full = match NonZeroUsize::new(ledger.held_count + ledger.in_transit) {
        Some(held) if held >= capacity.get() => Some(held),
        Some(_) | None => None,
    };
    match (count_full, budget) {
        (Some(held), _) => ClaimGate::HeldEndsFull { held },
        (None, ResolvedHeldResults::NotHeld) => ClaimGate::Open,
        (None, ResolvedHeldResults::Budget(budget)) => {
            match free_bytes(budget, ledger.held_bytes).size_bytes() < share_of(budget, capacity) {
                true => ClaimGate::HeldBytesFull {
                    held_bytes: ledger.held_bytes,
                    budget,
                },
                false => ClaimGate::Open,
            }
        }
    }
}
