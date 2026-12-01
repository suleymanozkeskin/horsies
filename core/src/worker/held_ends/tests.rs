//! The accounting of the held ends: one test per answer of the reservation
//! and per variant of the claim gate (the liveness lock held and not held
//! included), and the gauge of the held bytes.

use super::*;
use crate::telemetry::catalog::MetricId;
use crate::telemetry::registry::SampleValue;
use crate::test_support::telemetry::{series_of, WatchedTelemetry};

const MIB: u64 = 1_048_576;

fn capacity(count: usize) -> HeldEndsCapacity {
    HeldEndsCapacity::of_count(NonZeroUsize::new(count).expect("a capacity above zero"))
}

fn budget(bytes: u64) -> HeldResultsBudget {
    HeldResultsBudget::new(ByteSize::from_bytes(bytes)).expect("a budget in its bound")
}

/// A registry of `count` ends and a budget of `bytes`, with telemetry off.
fn registry(count: usize, bytes: u64) -> HeldEnds {
    HeldEnds::new(
        capacity(count),
        ResolvedHeldResults::Budget(budget(bytes)),
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    )
}

fn held(reservation: Reservation) -> HeldEndTicket {
    match reservation {
        Reservation::Held(ticket) => ticket,
        other => panic!("the end was not held: {other:?}"),
    }
}

fn bytes(count: u64) -> ByteSize {
    ByteSize::from_bytes(count)
}

/// A held end charges one count and its bytes; its ticket gives both back
/// when it drops.
#[test]
fn a_held_end_charges_its_count_and_bytes_until_its_ticket_drops() {
    let ends = registry(4, 1_000);
    let first = held(ends.reserve(bytes(300)));
    let second = held(ends.reserve(bytes(200)));
    assert_eq!(ends.held(), (2, bytes(500)));
    assert!(ends.holds_any());

    drop(first);
    assert_eq!(ends.held(), (1, bytes(200)));
    drop(second);
    assert_eq!(ends.held(), (0, bytes(0)));
    assert!(!ends.holds_any());
}

/// The byte bound: ends that fill the budget exactly are held; one byte
/// more does not fit, and the refused reservation changes nothing.
#[test]
fn an_end_past_the_free_bytes_does_not_fit_and_holds_nothing() {
    let ends = registry(4, 1_000);
    let _first = held(ends.reserve(bytes(600)));
    let _second = held(ends.reserve(bytes(400)));
    assert_eq!(ends.held(), (2, bytes(1_000)));

    match ends.reserve(bytes(1)) {
        Reservation::DoesNotFit { free, needed } => {
            assert_eq!((free, needed), (bytes(0), bytes(1)));
        }
        other => panic!("a byte past the budget was answered {other:?}"),
    }
    assert_eq!(ends.held(), (2, bytes(1_000)));
}

/// A result larger than the whole budget is never held, also in an empty
/// registry.
#[test]
fn a_result_larger_than_the_budget_does_not_fit_an_empty_registry() {
    let ends = registry(4, 1_000);
    match ends.reserve(bytes(1_001)) {
        Reservation::DoesNotFit { free, needed } => {
            assert_eq!((free, needed), (bytes(1_000), bytes(1_001)));
        }
        other => panic!("a result above the budget was answered {other:?}"),
    }
    assert_eq!(ends.held(), (0, bytes(0)));
    assert!(!ends.holds_any());
}

/// The count bound: at the capacity, a reservation is refused even when its
/// bytes fit, and nothing changes.
#[test]
fn an_end_past_the_capacity_is_refused_with_the_capacity() {
    let ends = registry(2, 1_000);
    let _first = held(ends.reserve(bytes(1)));
    let _second = held(ends.reserve(bytes(1)));

    match ends.reserve(bytes(1)) {
        Reservation::HeldEndsFull { capacity: refused } => assert_eq!(refused, capacity(2)),
        other => panic!("an end past the capacity was answered {other:?}"),
    }
    assert_eq!(ends.held(), (2, bytes(2)));
}

/// A worker with no budget holds no end: every reservation is `NoBudget`.
#[test]
fn a_worker_with_no_budget_holds_no_end() {
    let ends = HeldEnds::new(
        capacity(4),
        ResolvedHeldResults::NotHeld,
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    );
    assert!(matches!(ends.reserve(bytes(1)), Reservation::NoBudget));
    assert_eq!(ends.held(), (0, bytes(0)));
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// The gate is open while the count is below the capacity and the free
/// bytes are at least one share of the budget.
#[test]
fn the_gate_is_open_with_room_for_one_share() {
    // Share: 1,000 / 4 = 250 bytes.
    let ends = registry(4, 1_000);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    let _held = held(ends.reserve(bytes(750)));
    // Free: 250 bytes, exactly one share.
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// The gate closes on the count at the capacity, whatever the bytes.
#[test]
fn the_gate_closes_when_the_held_ends_reach_the_capacity() {
    let ends = registry(2, 1_000);
    let _first = held(ends.reserve(bytes(1)));
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    let second = held(ends.reserve(bytes(1)));
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldEndsFull {
            held: NonZeroUsize::new(2).expect("two"),
        },
    );
    drop(second);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// The gate closes on the bytes when the free part of the budget is below
/// one share, before the count is full: 16 seats, 32 MiB, results of 4 MiB
/// close it at the 8th held end.
#[test]
fn the_gate_closes_when_the_free_bytes_are_below_one_share() {
    let ends = registry(16, 32 * MIB);
    let mut tickets = Vec::new();
    for _ in 0..7 {
        tickets.push(held(ends.reserve(bytes(4 * MIB))));
    }
    // Free: 4 MiB, above the share of 2 MiB.
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    tickets.push(held(ends.reserve(bytes(4 * MIB))));
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldBytesFull {
            held_bytes: bytes(32 * MIB),
            budget: budget(32 * MIB),
        },
    );
    // One byte below one share is enough to close it.
    drop(tickets.pop());
    let _filler = held(ends.reserve(bytes(2 * MIB + 1)));
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldBytesFull {
            held_bytes: bytes(30 * MIB + 1),
            budget: budget(32 * MIB),
        },
    );
}

/// With the liveness lock confirmed held, the claim gate is the gate of the
/// held ends: open with room, closed on a full count.
#[test]
fn a_held_liveness_lock_leaves_the_gate_to_the_held_ends() {
    let lock = LockHoldView::held_for_test();
    let ends = registry(1, 1_000);
    assert_eq!(claim_gate(&lock, &ends), ClaimGate::Open);
    let _held = held(ends.reserve(bytes(1)));
    assert_eq!(
        claim_gate(&lock, &ends),
        ClaimGate::HeldEndsFull {
            held: NonZeroUsize::new(1).expect("one"),
        },
    );
}

/// With the liveness lock not confirmed held, the claim gate is closed for
/// the lock, also when the held ends leave room, and it names the lock when
/// the held ends are full too.
#[test]
fn a_liveness_lock_not_held_closes_the_gate() {
    let lock = LockHoldView::lost_for_test("the session ended");
    let ends = registry(1, 1_000);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    assert_eq!(claim_gate(&lock, &ends), ClaimGate::LivenessNotHeld);
    let _held = held(ends.reserve(bytes(1)));
    assert_eq!(claim_gate(&lock, &ends), ClaimGate::LivenessNotHeld);
}

/// The gauge of the held bytes follows each reservation and each ticket
/// drop, from 0 at the start.
#[test]
fn the_held_bytes_gauge_follows_the_reservations() {
    let watched = WatchedTelemetry::new();
    let gauge = || match series_of(&watched.registry, MetricId::FinalizeHeldBytes).as_slice() {
        [(labels, SampleValue::Gauge(value))] if labels.is_empty() => *value,
        other => panic!("the held bytes gauge has the series {other:?}"),
    };
    let ends = HeldEnds::new(
        capacity(4),
        ResolvedHeldResults::Budget(budget(1_000)),
        crate::worker::reconnect_flush::LockRegains::new(),
        watched.telemetry.clone(),
    );
    assert_eq!(gauge(), 0.0);
    let first = held(ends.reserve(bytes(300)));
    let second = held(ends.reserve(bytes(200)));
    assert_eq!(gauge(), 500.0);
    let _refused = ends.reserve(bytes(501));
    assert_eq!(gauge(), 500.0);
    drop(first);
    assert_eq!(gauge(), 200.0);
    drop(second);
    assert_eq!(gauge(), 0.0);
}

/// Threads that reserve and drop at once never take the held ends past
/// their count or their budget, and the ledger is empty after the last
/// ticket drops.
#[test]
fn reserves_and_drops_on_many_threads_stay_in_the_bounds_and_end_at_zero() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 2_000;
    const SEATS: usize = 3;
    const BUDGET_BYTES: u64 = 1_000;
    let ends = registry(SEATS, BUDGET_BYTES);
    let watcher_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let ends = ends.clone();
        let stop = std::sync::Arc::clone(&watcher_stop);
        std::thread::spawn(move || {
            let mut reads: u64 = 0;
            while !stop.load(std::sync::atomic::Ordering::Acquire) {
                let (count, held_bytes) = ends.held();
                assert!(count <= SEATS, "{count} ends held");
                assert!(
                    held_bytes.size_bytes() <= BUDGET_BYTES,
                    "{held_bytes:?} held"
                );
                reads += 1;
            }
            reads
        })
    };
    let workers: Vec<std::thread::JoinHandle<()>> = (0..THREADS)
        .map(|thread| {
            let ends = ends.clone();
            std::thread::spawn(move || {
                for round in 0..ROUNDS {
                    // 1 to 600 bytes: some fit, some do not.
                    let needed =
                        u64::try_from((thread * 97 + round * 31) % 600 + 1).expect("a small size");
                    let reservation = ends.reserve(bytes(needed));
                    let (count, held_bytes) = ends.held();
                    assert!(count <= SEATS, "{count} ends held");
                    assert!(
                        held_bytes.size_bytes() <= BUDGET_BYTES,
                        "{held_bytes:?} held"
                    );
                    drop(reservation);
                }
            })
        })
        .collect();
    for worker in workers {
        worker
            .join()
            .expect("a reserving thread ends without a panic");
    }
    watcher_stop.store(true, std::sync::atomic::Ordering::Release);
    let reads = watcher.join().expect("the watcher ends without a panic");
    assert!(reads > 0);
    assert_eq!(ends.held(), (0, bytes(0)));
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// A hand-over whose slot holds the run counts the attempt for liveness
/// only: it charges no count and no bytes, and the gate stays open, so a
/// worker whose seats all run tasks still claims ahead.
#[test]
fn a_hand_over_counts_for_liveness_only_while_the_slot_holds_the_run() {
    let ends = registry(1, 1_000);
    let (hand_over, slot_guard) = ends.hand_over();
    assert!(ends.holds_any());
    assert_eq!(ends.handed_over(), 1);
    assert_eq!(ends.in_transit(), 0);
    assert_eq!(ends.held(), (0, bytes(0)));
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    drop(hand_over);
    drop(slot_guard);
    assert!(!ends.holds_any());
    assert_eq!(ends.handed_over(), 0);
    assert_eq!(ends.in_transit(), 0);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// An end in transit counts in the claim gate as a held end: from the drop
/// of the slot guard (the slot let go of the run) to the drop of the
/// hand-over (after the read). With one seat, the gate is closed in that
/// window, so no claim passes before the end is read and held.
#[test]
fn an_end_in_transit_counts_in_the_claim_gate_until_its_read() {
    let ends = registry(1, 1_000);
    let (hand_over, slot_guard) = ends.hand_over();
    drop(slot_guard);
    assert_eq!(ends.in_transit(), 1);
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldEndsFull {
            held: NonZeroUsize::MIN,
        }
    );
    // The read: the end is held before its hand-over drops.
    let ticket = held(ends.reserve(bytes(10)));
    drop(hand_over);
    assert_eq!(ends.in_transit(), 0);
    assert_eq!(ends.handed_over(), 0);
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldEndsFull {
            held: NonZeroUsize::MIN,
        }
    );
    drop(ticket);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// A hand-over that ends before its slot lets go (the submitter left) puts
/// nothing in transit when the slot guard drops later.
#[test]
fn a_hand_over_that_ended_before_its_slot_let_go_puts_nothing_in_transit() {
    let ends = registry(1, 1_000);
    let (hand_over, slot_guard) = ends.hand_over();
    drop(hand_over);
    drop(slot_guard);
    assert_eq!(ends.in_transit(), 0);
    assert_eq!(ends.handed_over(), 0);
    assert!(!ends.holds_any());
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// An end that is not held counts for liveness while its one send runs; it
/// charges no count and no bytes, and the gate does not read it.
#[test]
fn an_unheld_send_counts_for_liveness_only() {
    let ends = registry(1, 1_000);
    let send = ends.unheld_send();
    assert!(ends.holds_any());
    assert_eq!(ends.unheld_sends(), 1);
    assert_eq!(ends.held(), (0, bytes(0)));
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    drop(send);
    assert!(!ends.holds_any());
    assert_eq!(ends.unheld_sends(), 0);
}

/// The gauge of the held ends follows each reservation and each ticket
/// drop, from 0 at the start.
#[test]
fn the_held_ends_gauge_follows_the_reservations() {
    let watched = WatchedTelemetry::new();
    let gauge = || match series_of(&watched.registry, MetricId::FinalizeHeldEnds).as_slice() {
        [(labels, SampleValue::Gauge(value))] if labels.is_empty() => *value,
        other => panic!("the held ends gauge has the series {other:?}"),
    };
    let ends = HeldEnds::new(
        capacity(4),
        ResolvedHeldResults::Budget(budget(1_000)),
        crate::worker::reconnect_flush::LockRegains::new(),
        watched.telemetry.clone(),
    );
    assert_eq!(gauge(), 0.0);
    let first = held(ends.reserve(bytes(300)));
    let second = held(ends.reserve(bytes(200)));
    assert_eq!(gauge(), 2.0);
    drop(first);
    assert_eq!(gauge(), 1.0);
    drop(second);
    assert_eq!(gauge(), 0.0);
}

/// A confirmation of the liveness lock after a loss wakes every waiter, and
/// only the waiters that wait at that moment.
#[tokio::test]
async fn a_lock_regain_wakes_every_waiting_end() {
    let ends = registry(4, 1_000);
    let first = tokio::spawn({
        let ends = ends.clone();
        async move { ends.lock_regained().await }
    });
    let second = tokio::spawn({
        let ends = ends.clone();
        async move { ends.lock_regained().await }
    });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    ends.note_lock_regained();
    let wait = std::time::Duration::from_secs(5);
    tokio::time::timeout(wait, first)
        .await
        .expect("the first waiter wakes")
        .expect("the first waiter ends");
    tokio::time::timeout(wait, second)
        .await
        .expect("the second waiter wakes")
        .expect("the second waiter ends");
}
