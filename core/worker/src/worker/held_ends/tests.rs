//! The held end store: one test per answer of a keep for a resend (kept, at
//! the byte bound), the ends in their first send, one test per variant of the
//! claim gate, the hand-over of an attempt, and the
//! self-stop bound of a held end.

use tokio_util::sync::CancellationToken;

use super::*;
use crate::worker::liveness::{EndPathStopSeen, LivenessState};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::terminalization::EndTaskRunItem;

const MIB: u64 = 1_048_576;

fn seats(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("a seat count above zero")
}

fn bytes(count: u64) -> ByteSize {
    ByteSize::from_bytes(count)
}

fn liveness() -> LivenessState {
    LivenessState::new(CancellationToken::new())
}

/// A store of `seat_count` seats and at most `byte_bound` bytes, on
/// `liveness`.
fn store(liveness: &LivenessState, seat_count: usize, byte_bound: u64) -> HeldEnds {
    test_held_ends_bounded(seats(seat_count), bytes(byte_bound), liveness.gate())
}

fn held(ends: &HeldEnds, needed: u64) -> HeldEnd {
    ends.hold(EndSubject::TaskRun(Uuid::new_v4()), bytes(needed))
}

/// The bytes of an end cover its values and its fixed memory, so the byte bound
/// also bounds the number of the ends: 512 MiB hold less than 524,288 of them.
#[test]
fn an_end_charges_its_fixed_memory_beside_its_values() {
    use crate::worker::finalize_batch::estimated_item_bytes;
    let fence = AttemptFence::new(Uuid::new_v4(), 1, 1, 1).expect("a valid fence");
    let item = EndTaskRunItem::worker_completed(fence, 1, Some(b"7".to_vec()));
    let estimated = u64::try_from(estimated_item_bytes(&item)).expect("a small size");
    assert_eq!(held_bytes_of(&item), bytes(estimated + 1_024));
    assert_eq!(HELD_ENDS_BYTE_BOUND, bytes(512 * MIB));
}

/// A worker that loses the database holds the end of each attempt that it
/// claimed: ends above its seats and its claim budget are kept too, and the
/// worker does not stop.
#[test]
fn many_small_ends_are_kept_for_a_resend_while_their_bytes_fit() {
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), Duration::from_secs(10));
    let small: Vec<HeldEnd> = (0..1_000)
        .map(|_| held(&ends, HELD_END_FIXED_BYTES.size_bytes()))
        .collect();
    let kept: Vec<KeptEnd<'_>> = small
        .iter()
        .map(|end| end.keep_for_resend().expect("the end fits the store"))
        .collect();
    assert_eq!(ends.kept(), (1_000, bytes(1_000 * 1_024)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
    drop(kept);
}

/// A held end charges one count and its bytes until it drops.
#[test]
fn a_held_end_charges_its_count_and_bytes_until_it_drops() {
    let state = liveness();
    let ends = store(&state, 4, 1_000);
    let first = held(&ends, 300);
    let second = held(&ends, 200);
    assert_eq!(ends.held(), (2, bytes(500)));
    assert_eq!(ends.ends_in_flight(), 2);

    drop(first);
    assert_eq!(ends.held(), (1, bytes(200)));
    drop(second);
    assert_eq!(ends.held(), (0, bytes(0)));
    assert_eq!(ends.ends_in_flight(), 0);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// Ends whose first send runs pass the bound of the store, and the worker
/// is not asked to stop. The claim gate counts them: it closes while they are
/// many, and opens when they are written.
#[test]
fn ends_in_their_first_send_pass_the_byte_bound_and_only_close_the_claim_gate() {
    let state = liveness();
    let ends = store(&state, 8, 1_000);
    let in_first_send: Vec<HeldEnd> = (0..3).map(|_| held(&ends, 900)).collect();

    assert_eq!(ends.held(), (3, bytes(2_700)));
    assert_eq!(ends.kept(), (0, bytes(0)));
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldBytesFull {
            held_bytes: bytes(2_700),
        }
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);

    drop(in_first_send);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// An end that is kept for a resend charges its bytes against the bound until its place drops; the end stays held.
#[test]
fn an_end_kept_for_a_resend_charges_the_bound_until_its_place_drops() {
    let state = liveness();
    let ends = store(&state, 4, 1_000);
    let end = held(&ends, 300);

    let kept = end.keep_for_resend().expect("the end fits the store");
    assert_eq!(ends.kept(), (1, bytes(300)));
    drop(kept);

    assert_eq!(ends.kept(), (0, bytes(0)));
    assert_eq!(ends.held(), (1, bytes(300)));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// Ends that fill the byte bound exactly are kept for a resend; one byte more
/// is not kept, changes nothing, and asks the worker to stop by the liveness
/// rule: the claim gate closes at once and the cause names the bytes.
#[test]
fn an_end_past_the_byte_bound_is_not_kept_and_asks_the_worker_to_stop() {
    let state = liveness();
    let ends = store(&state, 4, 1_000);
    let full = held(&ends, 1_000);
    let _kept = full.keep_for_resend().expect("the end fits the store");
    let task_run_id = Uuid::new_v4();
    let one_more = ends.hold(EndSubject::TaskRun(task_run_id), bytes(1));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);

    let refused = one_more
        .keep_for_resend()
        .expect_err("one byte more does not fit");

    let expected = HeldEndsAtBound {
        kept_bytes: bytes(1_000),
        needed: bytes(1),
        bound: bytes(1_000),
    };
    assert_eq!(refused, expected);
    assert_eq!(ends.kept(), (1, bytes(1_000)));
    assert_eq!(
        state.end_path_stop(),
        EndPathStopSeen::Requested(expected.stop_of(EndSubject::TaskRun(task_run_id)))
    );
    assert!(!state.is_claim_allowed());
    assert_eq!(ends.claim_gate(), ClaimGate::LivenessClosed);
}

/// The first stop cause stays the one that the watchdog reads when the store
/// refuses a second end.
#[test]
fn the_first_stop_stays_when_the_store_refuses_a_second_end() {
    let state = liveness();
    let ends = store(&state, 8, 1_000);
    let first = held(&ends, 1_000);
    let _kept = first.keep_for_resend().expect("the first end fits");
    let task_run_id = Uuid::new_v4();
    let second = ends.hold(EndSubject::TaskRun(task_run_id), bytes(1));
    let refused = second.keep_for_resend().expect_err("the store is full");
    let first_stop = refused.stop_of(EndSubject::TaskRun(task_run_id));

    let third = held(&ends, 5_000);
    let _again = third
        .keep_for_resend()
        .expect_err("the store is still full");

    assert_eq!(
        state.end_path_stop(),
        EndPathStopSeen::Requested(first_stop)
    );
    assert_eq!(ends.kept(), (1, bytes(1_000)));
}

/// The gate is open while the count is below the seats and the free bytes
/// are at least one share of the byte bound.
#[test]
fn the_gate_is_open_with_room_for_one_share() {
    // Share: 1,000 / 4 = 250 bytes.
    let state = liveness();
    let ends = store(&state, 4, 1_000);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    let _held = held(&ends, 750);
    // Free: 250 bytes, exactly one share.
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// The gate closes on the count at the seats, whatever the bytes, and opens
/// when an end drops.
#[test]
fn the_gate_closes_when_the_held_ends_reach_the_seat_count() {
    let state = liveness();
    let ends = store(&state, 2, 1_000);
    let _first = held(&ends, 1);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    let second = held(&ends, 1);
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldEndsFull { held: seats(2) }
    );
    drop(second);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// The gate closes on the bytes when the free bytes are below one share,
/// before the count is full: 16 seats, 32 MiB, ends of 4 MiB close it at
/// the 8th held end; one byte below one share is enough.
#[test]
fn the_gate_closes_when_the_free_bytes_are_below_one_share() {
    let state = liveness();
    let ends = store(&state, 16, 32 * MIB);
    let mut kept = Vec::new();
    for _ in 0..7 {
        kept.push(held(&ends, 4 * MIB));
    }
    // Free: 4 MiB, above the share of 2 MiB.
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    kept.push(held(&ends, 4 * MIB));
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldBytesFull {
            held_bytes: bytes(32 * MIB),
        }
    );
    drop(kept.pop());
    let _filler = held(&ends, 2 * MIB + 1);
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldBytesFull {
            held_bytes: bytes(30 * MIB + 1),
        }
    );
}

/// A closed liveness gate closes the claim gate, also when the held ends
/// leave room; an open liveness gate leaves the gate to the held ends.
#[test]
fn a_closed_liveness_gate_closes_the_claim_gate() {
    let state = liveness();
    let ends = store(&state, 1, 1_000);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    let held_one = held(&ends, 1);
    assert_eq!(
        ends.claim_gate(),
        ClaimGate::HeldEndsFull { held: seats(1) }
    );
    drop(held_one);
    state.close_claim_gate();
    assert_eq!(ends.claim_gate(), ClaimGate::LivenessClosed);
}

/// Threads that keep and drop ends at once never take the store past its
/// byte bound, and the ledger is empty after the last end drops.
#[test]
fn keeps_and_drops_on_many_threads_stay_in_the_bound_and_end_at_zero() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 2_000;
    const BYTE_BOUND: u64 = 1_000;
    let state = liveness();
    let ends = store(&state, THREADS, BYTE_BOUND);
    let workers: Vec<std::thread::JoinHandle<()>> = (0..THREADS)
        .map(|thread| {
            let ends = ends.clone();
            std::thread::spawn(move || {
                for round in 0..ROUNDS {
                    // 1 to 600 bytes: some fit, some do not.
                    let needed =
                        u64::try_from((thread * 97 + round * 31) % 600 + 1).expect("a small size");
                    let end = held(&ends, needed);
                    let place = end.keep_for_resend();
                    let (_count, kept_bytes) = ends.kept();
                    assert!(kept_bytes.size_bytes() <= BYTE_BOUND, "{kept_bytes:?} kept");
                    drop(place);
                }
            })
        })
        .collect();
    for worker in workers {
        worker
            .join()
            .expect("a holding thread ends without a panic");
    }
    assert_eq!(ends.kept(), (0, bytes(0)));
    assert_eq!(ends.held(), (0, bytes(0)));
}

/// A hand-over whose slot holds the run counts the attempt in flight only:
/// it charges no count and no bytes, and the gate stays open, so a worker
/// whose seats all run tasks still claims ahead.
#[test]
fn a_hand_over_counts_in_flight_only_while_the_slot_holds_the_run() {
    let state = liveness();
    let ends = store(&state, 1, 1_000);
    let (hand_over, slot_guard) = ends.hand_over(EndSubject::TaskRun(Uuid::from_u128(1)));
    assert_eq!(ends.ends_in_flight(), 1);
    assert_eq!(ends.handed_over(), 1);
    assert_eq!(ends.in_transit(), 0);
    assert_eq!(ends.held(), (0, bytes(0)));
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
    drop(hand_over);
    drop(slot_guard);
    assert_eq!(ends.ends_in_flight(), 0);
    assert_eq!(ends.in_transit(), 0);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// An end in transit counts in the claim gate, and the hold of the same end takes
/// its place: the end counts once while its write runs, although its hand-over
/// lives until the write ended. With one seat the gate stays closed until then.
#[test]
fn an_end_counts_once_in_the_claim_gate_from_its_transit_to_the_end_of_its_write() {
    let state = liveness();
    let one_seat = store(&state, 1, 1_000);
    let two_seats = store(&state, 2, 1_000);
    let subject = EndSubject::TaskRun(Uuid::from_u128(1));
    let closed = ClaimGate::HeldEndsFull {
        held: NonZeroUsize::MIN,
    };
    for (ends, gate) in [(&one_seat, closed), (&two_seats, ClaimGate::Open)] {
        let (hand_over, slot_guard) = ends.hand_over(subject);
        drop(slot_guard);
        assert_eq!((ends.in_transit(), ends.claim_gate()), (1, gate));

        let held_end = ends.hold(subject, bytes(10));
        assert_eq!((ends.in_transit(), ends.held().0), (0, 1));
        assert_eq!(ends.claim_gate(), gate, "the end counts once in its write");

        drop(held_end);
        assert_eq!(ends.claim_gate(), ClaimGate::Open);
        assert_eq!(ends.ends_in_flight(), 1, "the hand-over still counts");
        drop(hand_over);
        assert_eq!((ends.handed_over(), ends.ends_in_flight()), (0, 0));
    }
}

/// The writer can hold the end before the slot lets go of the run: the slot then
/// puts nothing in transit. The hold of another end changes nothing about it.
#[test]
fn an_end_that_is_held_before_its_slot_lets_go_is_never_in_transit() {
    let state = liveness();
    let ends = store(&state, 8, 1_000);
    let subject = EndSubject::TaskRun(Uuid::from_u128(1));
    let (hand_over, slot_guard) = ends.hand_over(subject);
    let held_end = ends.hold(subject, bytes(10));
    drop(slot_guard);
    assert_eq!((ends.in_transit(), ends.held().0), (0, 1));
    drop(hand_over);
    drop(held_end);

    let (other, its_guard) = ends.hand_over(subject);
    drop(its_guard);
    let _unrelated = held(&ends, 10);
    assert_eq!((ends.in_transit(), ends.held().0), (1, 1));
    drop(other);
    assert_eq!((ends.in_transit(), ends.handed_over()), (0, 0));
}

/// A hand-over that ends before its slot lets go (the submitter left) puts
/// nothing in transit when the slot guard drops later.
#[test]
fn a_hand_over_that_ended_before_its_slot_let_go_puts_nothing_in_transit() {
    let state = liveness();
    let ends = store(&state, 1, 1_000);
    let (hand_over, slot_guard) = ends.hand_over(EndSubject::TaskRun(Uuid::from_u128(1)));
    drop(hand_over);
    drop(slot_guard);
    assert_eq!(ends.in_transit(), 0);
    assert_eq!(ends.handed_over(), 0);
    assert_eq!(ends.ends_in_flight(), 0);
    assert_eq!(ends.claim_gate(), ClaimGate::Open);
}

/// A held end has `T_self` from its hold: time is left before, none at and
/// after the bound; its stop asks the worker to stop with the time it was
/// held.
#[tokio::test(start_paused = true)]
async fn a_held_end_reaches_its_self_stop_bound_after_t_self_and_asks_the_stop() {
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), Duration::from_secs(10));
    let task_run_id = Uuid::new_v4();
    let held_end = ends.hold(EndSubject::TaskRun(task_run_id), bytes(64));
    assert_eq!(
        held_end.time_left(Instant::now()),
        HoldTimeLeft::Left(Duration::from_secs(10))
    );
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(
        held_end.time_left(Instant::now()),
        HoldTimeLeft::Left(Duration::from_secs(6))
    );
    tokio::time::advance(Duration::from_secs(6)).await;
    assert_eq!(
        held_end.time_left(Instant::now()),
        HoldTimeLeft::ReachedSelfStop
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);

    let stop = held_end.stop_past_self_stop();

    assert_eq!(
        stop,
        EndPathStop::PastSelfStop {
            subject: EndSubject::TaskRun(task_run_id),
            held_for: Duration::from_secs(10),
            self_stop_after: Duration::from_secs(10),
        }
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::Requested(stop));
    assert_eq!(ends.claim_gate(), ClaimGate::LivenessClosed);
}

/// An end that waited behind other ends counts its self-stop time from the last
/// answer that they got, and never from before its present start.
#[tokio::test(start_paused = true)]
async fn an_end_that_waited_behind_others_counts_from_their_last_answer() {
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), Duration::from_secs(10));
    let before_the_hold = Instant::now();
    tokio::time::advance(Duration::from_secs(3)).await;
    let held_end = held(&ends, 64);
    assert_eq!(
        held_end.waited_behind_others(before_the_hold),
        LongHold::NoneMore
    );
    assert_eq!(
        held_end.time_left(Instant::now()),
        HoldTimeLeft::Left(Duration::from_secs(10))
    );
    tokio::time::advance(Duration::from_secs(12)).await;
    let answered_at = Instant::now();
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(
        held_end.waited_behind_others(answered_at),
        LongHold::PassedOneMore {
            held_for: Duration::from_secs(12),
        }
    );
    assert_eq!(
        held_end.time_left(Instant::now()),
        HoldTimeLeft::Left(Duration::from_secs(6))
    );
}

/// A send that waited in the database starts the self-stop time again, and the
/// hold says each time that it passed one more `T_self`.
#[tokio::test(start_paused = true)]
async fn a_send_that_waited_in_the_database_starts_the_self_stop_time_again() {
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), Duration::from_secs(10));
    let held_end = held(&ends, 64);
    tokio::time::advance(Duration::from_secs(9)).await;
    assert_eq!(
        held_end.count_self_stop_again(Instant::now()),
        LongHold::NoneMore
    );
    assert_eq!(
        held_end.time_left(Instant::now()),
        HoldTimeLeft::Left(Duration::from_secs(10))
    );
    tokio::time::advance(Duration::from_secs(9)).await;
    assert_eq!(
        held_end.count_self_stop_again(Instant::now()),
        LongHold::PassedOneMore {
            held_for: Duration::from_secs(18),
        }
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(
        held_end.count_self_stop_again(Instant::now()),
        LongHold::NoneMore
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(
        held_end.time_left(Instant::now()),
        HoldTimeLeft::ReachedSelfStop
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// The gauges follow each hold and each release of an end, also of ends in
/// their first send, and a refusal at the byte bound counts
/// (`perennial.end_path.held_ends`, `perennial.end_path.held_bytes`,
/// `perennial.end_path.held_ends.refused`).
#[test]
fn the_held_end_gauges_follow_each_hold_and_release_and_a_refusal_counts() {
    use crate::worker_test_support::telemetry::WatchedTelemetry;
    use perennial_core_telemetry::telemetry::catalog::MetricId;
    use perennial_core_telemetry::telemetry::registry::SampleValue;
    let watched = WatchedTelemetry::new();
    let ends = test_held_ends_watched(seats(2), bytes(500), watched.telemetry.clone());
    let gauges = || {
        (
            watched.series(MetricId::EndPathHeldEnds),
            watched.series(MetricId::EndPathHeldBytes),
        )
    };

    let first = held(&ends, 300);
    let second = held(&ends, 200);
    assert_eq!(
        gauges(),
        (
            vec![(Vec::new(), SampleValue::Gauge(2.0))],
            vec![(Vec::new(), SampleValue::Gauge(500.0))]
        )
    );

    {
        let third = held(&ends, 1);
        let _first_kept = first.keep_for_resend().expect("the first end fits");
        let _second_kept = second.keep_for_resend().expect("the second end fits");
        let refused = third.keep_for_resend();
        assert!(refused.is_err(), "{refused:?}");
    }
    assert_eq!(
        watched.counted_series(MetricId::EndPathHeldEndsRefused),
        vec![(Vec::new(), SampleValue::Counter(1))]
    );

    drop(first);
    assert_eq!(
        gauges(),
        (
            vec![(Vec::new(), SampleValue::Gauge(1.0))],
            vec![(Vec::new(), SampleValue::Gauge(200.0))]
        )
    );
    drop(second);
    assert_eq!(gauges().0, vec![(Vec::new(), SampleValue::Gauge(0.0))]);
}

/// Exact-count test: `HeldEnds::hand_over` stores `HandOverStage` by
/// value inside the ledger without allocating an `Arc<Mutex<HandOverStage>>`
/// per dispatch, while keeping overlapping hand-overs of the same subject
/// independent.
#[test]
fn hand_over_and_overlapping_subject_make_zero_heap_allocs_after_warmup() {
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    let state = liveness();
    let ends = store(&state, 4, 1_000);
    let subject = EndSubject::TaskRun(Uuid::from_u128(42));

    // Verify overlapping hand-overs for the same subject stay independent.
    let (older, older_guard) = ends.hand_over(subject);
    let (newer, newer_guard) = ends.hand_over(subject);
    drop(older_guard);
    assert_eq!(ends.in_transit(), 1);
    let held_newest = ends.hold(subject, bytes(10));
    // Holding `subject` ends the newest hand-over's transit, not the older one.
    assert_eq!(ends.in_transit(), 1);
    drop(newer_guard);
    assert_eq!(ends.in_transit(), 1);
    drop(older);
    assert_eq!(ends.in_transit(), 0);
    drop(newer);
    drop(held_newest);
    assert_eq!(
        (ends.handed_over(), ends.in_transit(), ends.ends_in_flight()),
        (0, 0, 0)
    );

    // After map table warmup, 1,000 hand_over + hold + drop cycles allocate 0
    // heap blocks (previously 1,000 `Arc<Mutex<HandOverStage>>` allocations).
    let before = alloc_count_of_this_thread();
    for i in 0..1_000_u128 {
        let s = EndSubject::TaskRun(Uuid::from_u128(100 + i));
        let (hand_over, slot_guard) = ends.hand_over(s);
        drop(slot_guard);
        let held_end = ends.hold(s, bytes(16));
        drop(held_end);
        drop(hand_over);
    }
    let allocs = alloc_count_of_this_thread() - before;
    assert_eq!(
        allocs, 0,
        "1,000 hand_over + hold + drop cycles must make 0 heap allocations after warmup, got {allocs}"
    );
    assert_eq!(
        (ends.handed_over(), ends.in_transit(), ends.ends_in_flight()),
        (0, 0, 0)
    );
}
