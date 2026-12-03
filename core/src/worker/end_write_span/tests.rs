//! The end-write span: its length, the hold of an end at its read (one test
//! per answer of the reservation), and the one send loop (one test per
//! outcome, the send bound, the wait and the wake).

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use uuid::Uuid;

use super::*;
use crate::core::config::{HeldResultsBudget, ResolvedHeldResults};
use crate::db::WorkDeadline;
use crate::telemetry::catalog::MetricId;
use crate::telemetry::registry::SampleValue;
use crate::test_support::telemetry::{series_of, WatchedTelemetry};
use crate::worker::execution::FinalizeStage;
use crate::worker::reconnect_flush::{reconnect_jitter_bound, LockRegains};

const SECOND: Duration = Duration::from_secs(1);
/// The span of a held end in these tests.
const SPAN: Duration = Duration::from_secs(4);
/// `min(I, F)` of these tests: the span of the one send of an end that is
/// not held.
const SINGLE_SEND_BOUND: Duration = Duration::from_secs(30);

fn capacity(count: usize) -> HeldEndsCapacity {
    HeldEndsCapacity::of_count(NonZeroUsize::new(count).expect("a capacity above zero"))
}

fn ends_of(count: usize, budget_bytes: u64, telemetry: WorkerTelemetry) -> HeldEnds {
    let budget =
        HeldResultsBudget::new(ByteSize::from_bytes(budget_bytes)).expect("a budget in its bound");
    HeldEnds::new(
        capacity(count),
        ResolvedHeldResults::Budget(budget),
        crate::worker::reconnect_flush::LockRegains::new(),
        telemetry,
    )
}

fn holding(ends: &HeldEnds) -> EndHolding {
    EndHolding::new(
        ends.clone(),
        HeldSpan::of_config(SPAN, SPAN),
        SingleSendSpan::of_config(SINGLE_SEND_BOUND, SINGLE_SEND_BOUND),
    )
}

fn error(failure: WriteFailure) -> FinalizeError {
    FinalizeError {
        stage: FinalizeStage::Phase1Persist,
        task_id: Uuid::nil(),
        message: format!("scripted {failure:?}"),
        failure,
        leaf_refusal: HistoryLeafRefusal::OtherCause,
    }
}

/// The error of a send that the database refused with `55H01`: a history
/// leaf is missing. Nothing of it committed.
fn leaf_missing() -> FinalizeError {
    FinalizeError {
        stage: FinalizeStage::Phase1Persist,
        task_id: Uuid::nil(),
        message: "scripted 55H01".to_owned(),
        failure: WriteFailure::RowUnchanged,
        leaf_refusal: HistoryLeafRefusal::LeafMissing,
    }
}

/// The sends that a scripted loop made: the time of each from the start,
/// and its time left in the span.
#[derive(Default)]
struct Sends(Mutex<Vec<(Duration, Duration)>>);

impl Sends {
    fn note(&self, started: Instant, send: EndSend) {
        self.0
            .lock()
            .expect("the sends lock is not poisoned")
            .push((started.elapsed(), send.span_left));
    }

    fn all(&self) -> Vec<(Duration, Duration)> {
        self.0
            .lock()
            .expect("the sends lock is not poisoned")
            .clone()
    }
}

/// Run one first stage whose sends answer `answer(send number)`.
async fn run_stage(
    hold: &EndHold,
    wake: &HeldEnds,
    stage: StageSends,
    answer: impl Fn(u32) -> Result<u32, FinalizeError>,
) -> (StageOutcome<u32>, Vec<(Duration, Duration)>) {
    run_stage_from(hold, StageStart::First, wake, stage, answer).await
}

/// Run one stage at `start` whose sends answer `answer(send number)`.
async fn run_stage_from(
    hold: &EndHold,
    start: StageStart,
    wake: &HeldEnds,
    stage: StageSends,
    answer: impl Fn(u32) -> Result<u32, FinalizeError>,
) -> (StageOutcome<u32>, Vec<(Duration, Duration)>) {
    let started = Instant::now();
    let sends = Sends::default();
    let outcome = send_within_span(
        hold,
        start,
        stage,
        wake,
        |send: EndSend| {
            sends.note(started, send);
            let answer = answer(send.number);
            async move { answer }
        },
        |_again: SendAgain<'_>| {},
    )
    .await;
    (outcome, sends.all())
}

/// `min(RB, F)`: the regain bound when it is shorter, the finalizing
/// threshold when it is.
#[test]
fn the_held_span_is_the_shorter_of_the_regain_bound_and_the_finalizing_threshold() {
    assert_eq!(
        HeldSpan::of_config(25 * SECOND, 30 * SECOND).get(),
        25 * SECOND
    );
    assert_eq!(
        HeldSpan::of_config(95 * SECOND, 30 * SECOND).get(),
        30 * SECOND
    );
}

/// `min(I, F)`: the end-write statement bound when it is shorter, the
/// finalizing threshold when it is.
#[test]
fn the_single_send_span_is_the_shorter_of_the_statement_bound_and_the_finalizing_threshold() {
    assert_eq!(
        SingleSendSpan::of_config(30 * SECOND, 300 * SECOND).get(),
        30 * SECOND
    );
    assert_eq!(
        SingleSendSpan::of_config(30 * SECOND, 2 * SECOND).get(),
        2 * SECOND
    );
}

/// An end that fits is held with the span `Until(min(RB, F))`.
#[tokio::test(start_paused = true)]
async fn an_end_that_fits_is_held_until_its_span_ends() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(600), &WorkerTelemetry::Off);
    assert_eq!(hold.span(), EndWriteSpan::Until(SPAN));
    assert!(hold.is_held());
    assert_eq!(ends.held(), (1, ByteSize::from_bytes(600)));
    drop(hold);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// Each answer of the reservation that holds nothing gives `SingleSend`
/// and counts `horsies.finalize.unheld_ends`: no budget, the held ends at
/// the seat count, a payload larger than the free bytes.
#[tokio::test(start_paused = true)]
async fn an_end_that_is_not_held_gets_one_send_and_is_counted() {
    let watched = WatchedTelemetry::new();
    let unheld = || match series_of(&watched.registry, MetricId::FinalizeUnheldEnds).as_slice() {
        [] => 0,
        [(labels, SampleValue::Counter(value))] if labels.is_empty() => *value,
        other => panic!("the unheld ends counter has the series {other:?}"),
    };
    let no_budget = HeldEnds::new(
        capacity(2),
        ResolvedHeldResults::NotHeld,
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    );
    let hold = holding(&no_budget).hold(ByteSize::from_bytes(1), &watched.telemetry);
    assert!(matches!(
        hold,
        EndHold::NotHeld {
            cause: NotHeldCause::NoBudget,
            single_send_bound: SINGLE_SEND_BOUND,
            ..
        }
    ));
    assert_eq!(hold.span(), EndWriteSpan::SingleSend);
    assert_eq!(unheld(), 1);

    let one_seat = ends_of(1, 1_000, WorkerTelemetry::Off);
    let first = holding(&one_seat).hold(ByteSize::from_bytes(10), &watched.telemetry);
    assert!(first.is_held());
    let full = holding(&one_seat).hold(ByteSize::from_bytes(10), &watched.telemetry);
    assert!(matches!(
        full,
        EndHold::NotHeld {
            cause: NotHeldCause::HeldEndsFull { .. },
            ..
        }
    ));
    assert_eq!(full.span(), EndWriteSpan::SingleSend);
    assert_eq!(unheld(), 2);

    let small = ends_of(4, 1_000, WorkerTelemetry::Off);
    let large = holding(&small).hold(ByteSize::from_bytes(1_001), &watched.telemetry);
    assert!(matches!(
        large,
        EndHold::NotHeld {
            cause: NotHeldCause::DoesNotFit { .. },
            ..
        }
    ));
    assert_eq!(large.span(), EndWriteSpan::SingleSend);
    assert_eq!(small.held(), (0, ByteSize::from_bytes(0)));
    assert_eq!(unheld(), 3);
}

/// An end that is not held counts for liveness from its read until its
/// hold drops, that is, while its one send runs; it charges no count and no
/// bytes, and the claim gate does not read it.
#[tokio::test(start_paused = true)]
async fn an_end_that_is_not_held_counts_for_liveness_until_its_send_ends() {
    let no_budget = HeldEnds::new(
        capacity(1),
        ResolvedHeldResults::NotHeld,
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    );
    assert!(!no_budget.holds_any());
    let hold = holding(&no_budget).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    assert_eq!(hold.span(), EndWriteSpan::SingleSend);
    assert!(no_budget.holds_any(), "the one send is not counted");
    assert_eq!(no_budget.unheld_sends(), 1);
    assert_eq!(no_budget.held(), (0, ByteSize::from_bytes(0)));
    assert_eq!(
        no_budget.claim_gate(),
        crate::worker::held_ends::ClaimGate::Open
    );

    let (outcome, _sends) = run_stage(&hold, &no_budget, StageSends::WithinSpan, |_| {
        Err(error(WriteFailure::RowUnchanged))
    })
    .await;
    assert!(matches!(outcome, StageOutcome::SpanEnded(_)));
    assert!(
        no_budget.holds_any(),
        "the count ends before the hold drops"
    );
    drop(hold);
    assert!(!no_budget.holds_any());
    assert_eq!(no_budget.unheld_sends(), 0);
}

/// The wait between two sends starts at 0.5 s, doubles, and stops at one
/// liveness probe interval.
#[test]
fn the_wait_between_sends_doubles_up_to_one_probe_interval() {
    let waits: Vec<Duration> = (1..=6).map(wait_after).collect();
    assert_eq!(
        waits,
        vec![
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
            LIVENESS_PROBE_INTERVAL,
            LIVENESS_PROBE_INTERVAL,
        ]
    );
    assert_eq!(wait_after(u32::MAX), LIVENESS_PROBE_INTERVAL);
}

/// A send that answers ends the stage at once.
#[tokio::test(start_paused = true)]
async fn a_send_that_answers_is_the_outcome() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let (outcome, sends) = run_stage(&hold, &ends, StageSends::WithinSpan, Ok).await;
    assert!(matches!(outcome, StageOutcome::Applied(0)));
    assert_eq!(sends.len(), 1);
}

/// Failures that may clear are sent again after 0.5 s, 1 s and half of the
/// time left (1.25 s, 0.625 s) until the span ends; then the span ends
/// with the row unchanged. Each send has
/// at most the time left in the span; no send starts after the span.
#[tokio::test(start_paused = true)]
async fn sends_are_bounded_by_the_span_and_end_with_the_row_unchanged() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let started = Instant::now();
    let (outcome, sends) = run_stage(&hold, &ends, StageSends::WithinSpan, |_| {
        Err(error(WriteFailure::RowUnchanged))
    })
    .await;
    match outcome {
        StageOutcome::SpanEnded(FailedSends { left, sends, .. }) => {
            assert_eq!(left, SpanEndState::RowUnchanged);
            assert_eq!(sends, 5);
        }
        other => panic!("the span did not end: {other:?}"),
    }
    let at: Vec<Duration> = sends.iter().map(|(at, _left)| *at).collect();
    assert_eq!(
        at,
        vec![
            Duration::ZERO,
            Duration::from_millis(500),
            Duration::from_millis(1_500),
            Duration::from_millis(2_750),
            Duration::from_millis(3_375),
        ]
    );
    for (at, left) in &sends {
        assert_eq!(*at + *left, SPAN, "a send at {at:?} has {left:?} left");
    }
    assert_eq!(started.elapsed(), SPAN);
}

/// A span whose last send lost its answer ends with the commit unknown.
#[tokio::test(start_paused = true)]
async fn a_span_whose_last_send_lost_its_answer_ends_with_the_commit_unknown() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let (outcome, _sends) = run_stage(
        &hold,
        &ends,
        StageSends::WithinSpan,
        |number| match number {
            0 | 1 => Err(error(WriteFailure::RowUnchanged)),
            _ => Err(error(WriteFailure::CommitUnknown)),
        },
    )
    .await;
    assert!(matches!(
        outcome,
        StageOutcome::SpanEnded(FailedSends {
            left: SpanEndState::CommitUnknown,
            ..
        })
    ));
}

/// A send that may have committed keeps the commit unknown to the span end:
/// send 1 loses its answer, the sends after it are not sent, and the span
/// ends with the commit unknown, not with the row unchanged.
#[tokio::test(start_paused = true)]
async fn a_send_that_may_have_committed_keeps_the_commit_unknown_to_the_span_end() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let (outcome, sends) = run_stage(
        &hold,
        &ends,
        StageSends::WithinSpan,
        |number| match number {
            0 => Err(error(WriteFailure::CommitUnknown)),
            _ => Err(error(WriteFailure::RowUnchanged)),
        },
    )
    .await;
    assert_eq!(sends.len(), 5);
    assert!(
        matches!(
            outcome,
            StageOutcome::SpanEnded(FailedSends {
                left: SpanEndState::CommitUnknown,
                sends: 5,
                ..
            })
        ),
        "{outcome:?}"
    );
}

/// A stage spent with a send that may have committed hands that state to
/// the next stage: the next stage's sends are not sent, and its span end
/// keeps the commit unknown, with the sends of both stages counted.
#[tokio::test(start_paused = true)]
async fn the_commit_unknown_of_a_spent_stage_carries_to_the_next_stage() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let two = NonZeroU32::new(2).expect("2 is not zero");
    let (spent, _sends) = run_stage(
        &hold,
        &ends,
        StageSends::AtMost(two),
        |number| match number {
            0 => Err(error(WriteFailure::RowUnchanged)),
            _ => Err(error(WriteFailure::CommitUnknown)),
        },
    )
    .await;
    let spent = match spent {
        StageOutcome::StageSendsSpent(spent) => spent,
        other => panic!("the stage did not hand over: {other:?}"),
    };
    assert_eq!((spent.sends, spent.left), (2, SpanEndState::CommitUnknown));
    let (outcome, sends) = run_stage_from(
        &hold,
        StageStart::After(spent),
        &ends,
        StageSends::WithinSpan,
        |_| Err(error(WriteFailure::RowUnchanged)),
    )
    .await;
    assert!(!sends.is_empty());
    let next_stage_sends = u32::try_from(sends.len()).expect("a few sends fit u32");
    match outcome {
        StageOutcome::SpanEnded(FailedSends { left, sends, .. }) => {
            assert_eq!(left, SpanEndState::CommitUnknown);
            assert_eq!(sends, 2 + next_stage_sends);
        }
        other => panic!("the span did not end: {other:?}"),
    }
}

/// A stage after an earlier stage of the same end sends nothing when the
/// span ended before it starts: the earlier sends' state (the commit
/// unknown) is the span end, not a send with no time that would read as
/// the row unchanged.
#[tokio::test(start_paused = true)]
async fn a_stage_after_the_span_ended_sends_nothing_and_keeps_the_earlier_state() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    tokio::time::advance(SPAN).await;
    let earlier = FailedSends {
        sends: 4,
        left: SpanEndState::CommitUnknown,
        error: error(WriteFailure::CommitUnknown),
    };
    let (outcome, sends) = run_stage_from(
        &hold,
        StageStart::After(earlier),
        &ends,
        StageSends::WithinSpan,
        |_| Err(error(WriteFailure::RowUnchanged)),
    )
    .await;
    assert_eq!(sends, Vec::new(), "a send started after the span ended");
    assert!(
        matches!(
            outcome,
            StageOutcome::SpanEnded(FailedSends {
                left: SpanEndState::CommitUnknown,
                sends: 4,
                ..
            })
        ),
        "{outcome:?}"
    );
}

/// The state of the sends of an end: the commit stays unknown once a send
/// may have committed; only sends that left the row unchanged leave it
/// unchanged.
#[test]
fn the_state_of_the_sends_keeps_a_commit_unknown() {
    use SpanEndState::{CommitUnknown, RowUnchanged};
    assert_eq!(left_after(RowUnchanged, RowUnchanged), RowUnchanged);
    assert_eq!(left_after(RowUnchanged, CommitUnknown), CommitUnknown);
    assert_eq!(left_after(CommitUnknown, RowUnchanged), CommitUnknown);
    assert_eq!(left_after(CommitUnknown, CommitUnknown), CommitUnknown);
}

/// A failure that no send can clear ends the stage at its first send.
#[tokio::test(start_paused = true)]
async fn a_failure_that_no_send_can_clear_is_not_sent_again() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let started = Instant::now();
    let (outcome, sends) = run_stage(&hold, &ends, StageSends::WithinSpan, |_| {
        Err(error(WriteFailure::Refused))
    })
    .await;
    assert!(matches!(outcome, StageOutcome::Refused { .. }));
    assert_eq!(sends.len(), 1);
    assert_eq!(started.elapsed(), Duration::ZERO);
}

/// An end that is not held gets one send at once, with `F` as its span
/// left (its deadline is `min(I, F)`); a failure ends its span with no wait.
#[tokio::test(start_paused = true)]
async fn an_end_that_is_not_held_takes_one_send() {
    let ends = HeldEnds::new(
        capacity(2),
        ResolvedHeldResults::NotHeld,
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    );
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let started = Instant::now();
    let (outcome, sends) = run_stage(&hold, &ends, StageSends::WithinSpan, |_| {
        Err(error(WriteFailure::CommitUnknown))
    })
    .await;
    assert!(matches!(
        outcome,
        StageOutcome::SpanEnded(FailedSends {
            left: SpanEndState::CommitUnknown,
            sends: 1,
            ..
        })
    ));
    assert_eq!(sends, vec![(Duration::ZERO, SINGLE_SEND_BOUND)]);
    assert_eq!(started.elapsed(), Duration::ZERO);
}

/// A stage with a send bound hands over after its sends while the span has
/// time left.
#[tokio::test(start_paused = true)]
async fn a_stage_with_a_send_bound_hands_over_after_its_sends() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let two = NonZeroU32::new(2).expect("2 is not zero");
    let (outcome, sends) = run_stage(&hold, &ends, StageSends::AtMost(two), |_| {
        Err(error(WriteFailure::RowUnchanged))
    })
    .await;
    assert!(matches!(outcome, StageOutcome::StageSendsSpent(_)));
    assert_eq!(sends.len(), 2);
}

/// Held ends of `count` ends and 1,000 bytes whose every reconnect jitter
/// takes `fraction` of its window.
fn ends_with_jitter(count: usize, fraction: f64) -> HeldEnds {
    let (ends, _regains) = ends_and_regains_with_jitter(count, fraction);
    ends
}

/// [`ends_with_jitter`], and the record of lock confirmations that the held
/// ends share, for the tests that place the two steps of a confirmation.
fn ends_and_regains_with_jitter(count: usize, fraction: f64) -> (HeldEnds, LockRegains) {
    let budget =
        HeldResultsBudget::new(ByteSize::from_bytes(1_000)).expect("a budget in its bound");
    let regains = LockRegains::with_fixed_jitter(
        crate::worker::reconnect_flush::JitterFraction::of(fraction),
    );
    let ends = HeldEnds::new(
        capacity(count),
        ResolvedHeldResults::Budget(budget),
        regains.clone(),
        WorkerTelemetry::Off,
    );
    (ends, regains)
}

/// The times of the sends of one held end whose first send fails and whose
/// second applies, with a lock confirmation after a loss at `wake_at`.
async fn sends_woken_at(ends: &HeldEnds, wake_at: Duration) -> Vec<Duration> {
    let hold = holding(ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    let regained = ends.clone();
    let waker = tokio::spawn(async move {
        tokio::time::sleep(wake_at).await;
        regained.note_lock_regained();
    });
    let (outcome, sends) = run_stage(&hold, ends, StageSends::WithinSpan, |number| match number {
        0 => Err(error(WriteFailure::RowUnchanged)),
        _ => Ok(number),
    })
    .await;
    waker.await.expect("the waker ends");
    assert!(matches!(outcome, StageOutcome::Applied(1)));
    sends.iter().map(|(at, _left)| *at).collect()
}

/// A confirmation of the liveness lock after a loss wakes an end that waits
/// between two sends: with a jitter of 0, the next send starts at the wake,
/// not after the wait of 0.5 s.
#[tokio::test(start_paused = true)]
async fn a_lock_confirmation_after_a_loss_wakes_the_wait_between_sends() {
    let wake_at = Duration::from_millis(100);
    let at = sends_woken_at(&ends_with_jitter(2, 0.0), wake_at).await;
    assert_eq!(at, vec![Duration::ZERO, wake_at]);
}

/// A woken end waits its reconnect jitter before its send: with the
/// fraction 1, the whole window `min(J, left / 2)`, with `left` the span
/// left at the wake (4 s less 0.1 s, so 1.95 s), after the wake and after
/// the wait of 0.5 s that the wake cut.
#[tokio::test(start_paused = true)]
async fn a_woken_end_waits_its_whole_jitter_at_the_fraction_one() {
    let wake_at = Duration::from_millis(100);
    let at = sends_woken_at(&ends_with_jitter(2, 1.0), wake_at).await;
    let jitter_bound = crate::worker::reconnect_flush::reconnect_jitter_bound(SPAN - wake_at);
    assert_eq!(jitter_bound, Duration::from_millis(1_950));
    assert_eq!(at, vec![Duration::ZERO, wake_at + jitter_bound]);
}

/// The ends that one confirmation of the liveness lock after a loss wakes
/// do not send all at once: each sends after its own jitter from the wake,
/// within `min(J, left / 2)`, so their sends spread over the window.
#[tokio::test(start_paused = true)]
async fn ends_woken_by_one_lock_confirmation_spread_their_sends_over_the_jitter() {
    const ENDS: usize = 16;
    let ends = ends_of(ENDS, 1_000, WorkerTelemetry::Off);
    let wake_at = Duration::from_millis(100);
    let woken_sends: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let stages: Vec<_> = (0..ENDS)
        .map(|_| {
            let ends = ends.clone();
            let woken_sends = Arc::clone(&woken_sends);
            tokio::spawn(async move {
                let hold = holding(&ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
                let (outcome, sends) =
                    run_stage(
                        &hold,
                        &ends,
                        StageSends::WithinSpan,
                        |number| match number {
                            0 => Err(error(WriteFailure::RowUnchanged)),
                            _ => Ok(number),
                        },
                    )
                    .await;
                assert!(matches!(outcome, StageOutcome::Applied(1)));
                // The stage starts with the test: the paused clock does not
                // move before the first wait.
                woken_sends
                    .lock()
                    .expect("the sends lock is not poisoned")
                    .push(sends[1].0);
            })
        })
        .collect();
    tokio::time::sleep(wake_at).await;
    ends.note_lock_regained();
    for stage in stages {
        stage.await.expect("each stage ends without a panic");
    }

    let jitter_bound = crate::worker::reconnect_flush::reconnect_jitter_bound(SPAN - wake_at);
    let mut at = woken_sends
        .lock()
        .expect("the sends lock is not poisoned")
        .clone();
    at.sort_unstable();
    at.dedup();
    assert!(
        at.iter()
            .all(|send| *send >= wake_at && *send <= wake_at + jitter_bound),
        "a woken send outside [{wake_at:?}, {:?}]: {at:?}",
        wake_at + jitter_bound,
    );
    assert!(
        at.len() > 1,
        "the {ENDS} woken ends sent at one instant: {at:?}"
    );
}

/// The span of the tests of the waits after a confirmation of the liveness
/// lock after a loss: an outage of 15 s fits it with 6 s left.
const REGAIN_SPAN: Duration = Duration::from_secs(21);

/// A held end of `ends` with the span [`REGAIN_SPAN`], read now.
fn held_for_regain_span(ends: &HeldEnds) -> EndHold {
    EndHolding::new(
        ends.clone(),
        HeldSpan::of_config(REGAIN_SPAN, REGAIN_SPAN),
        SingleSendSpan::of_config(SINGLE_SEND_BOUND, SINGLE_SEND_BOUND),
    )
    .hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off)
}

/// Confirm the liveness lock of `ends` again after a loss, `at` from now.
fn regain_lock_at(ends: &HeldEnds, at: Duration) -> tokio::task::JoinHandle<()> {
    let ends = ends.clone();
    tokio::spawn(async move {
        tokio::time::sleep(at).await;
        ends.note_lock_regained();
    })
}

/// One scripted send: how long it takes, then its answer.
type TimedAnswer = (Duration, Result<u32, FinalizeError>);

/// A send that fails at once and leaves the row unchanged.
fn fails_at_once() -> TimedAnswer {
    (Duration::ZERO, Err(error(WriteFailure::RowUnchanged)))
}

/// Run one first stage of `hold` whose send `number` takes and answers
/// `script(number)`. Returns the outcome and the start of each send from
/// the start of the stage.
async fn run_timed_stage(
    hold: &EndHold,
    ends: &HeldEnds,
    script: impl Fn(u32) -> TimedAnswer,
) -> (StageOutcome<u32>, Vec<Duration>) {
    run_timed_stage_told(hold, ends, script, |_again: SendAgain<'_>| {}).await
}

/// [`run_timed_stage`], with `told` as the `send_again` of the loop: it runs
/// after the read of the regain record of a failed send and before its wait.
async fn run_timed_stage_told(
    hold: &EndHold,
    ends: &HeldEnds,
    script: impl Fn(u32) -> TimedAnswer,
    told: impl FnMut(SendAgain<'_>),
) -> (StageOutcome<u32>, Vec<Duration>) {
    let started = Instant::now();
    let starts = Mutex::new(Vec::new());
    let outcome = send_within_span(
        hold,
        StageStart::First,
        StageSends::WithinSpan,
        ends,
        |send: EndSend| {
            starts
                .lock()
                .expect("the starts lock is not poisoned")
                .push(started.elapsed());
            let (takes, answer) = script(send.number);
            async move {
                tokio::time::sleep(takes).await;
                answer
            }
        },
        told,
    )
    .await;
    let starts = starts
        .into_inner()
        .expect("the starts lock is not poisoned");
    (outcome, starts)
}

/// The starts of the six sends of an outage of 15 s: each fails at once,
/// and the waits grow 0.5 s, 1 s, 2 s, 4 s, then 5 s.
fn outage_starts() -> Vec<Duration> {
    [0, 500, 1_500, 3_500, 7_500, 12_500]
        .into_iter()
        .map(Duration::from_millis)
        .collect()
}

/// A send that fails after a confirmation of the liveness lock after a
/// loss waits the first wait, not the wait that the outage grew to. Span
/// 21 s; the six sends of the outage fail at once, until 15 s; the lock is
/// confirmed at 15.5 s and wakes the end (jitter 0); its send takes 1 s
/// and fails at 16.5 s; the next send starts 0.5 s later, at 17 s, and
/// applies. With the wait of the outage (5 s) no send starts before the
/// span ends at 21 s.
#[tokio::test(start_paused = true)]
async fn a_send_that_fails_after_a_regain_waits_the_first_wait() {
    let ends = ends_with_jitter(2, 0.0);
    let hold = held_for_regain_span(&ends);
    let regain_at = Duration::from_millis(15_500);
    let regain = regain_lock_at(&ends, regain_at);
    let (outcome, starts) = run_timed_stage(&hold, &ends, |number| match number {
        0..=5 => fails_at_once(),
        6 => (SECOND, Err(error(WriteFailure::RowUnchanged))),
        _ => (Duration::ZERO, Ok(number)),
    })
    .await;
    regain.await.expect("the regain ends");

    let mut expected = outage_starts();
    expected.push(regain_at);
    expected.push(regain_at + SECOND + END_SEND_FIRST_WAIT);
    assert_eq!(starts, expected);
    assert_eq!(
        expected.last().copied(),
        Some(Duration::from_millis(17_000))
    );
    assert!(matches!(outcome, StageOutcome::Applied(7)), "{outcome:?}");
}

/// An end that is in a send at a confirmation of the liveness lock after a
/// loss waits the first wait after that send fails: the confirmation wakes
/// no wait, and the send that fails after it is the first failed send
/// since. Span 21 s; the sends at 0 to 7.5 s fail at once; the send at
/// 12.5 s takes 3 s and fails at 15.5 s; the lock is confirmed at 14 s,
/// inside that send; the next send starts 0.5 s after the failure, at 16 s
/// (with the wait of the outage, at 20.5 s), and applies.
#[tokio::test(start_paused = true)]
async fn an_end_in_a_send_at_the_regain_waits_the_first_wait() {
    let ends = ends_with_jitter(2, 0.0);
    let hold = held_for_regain_span(&ends);
    let regain = regain_lock_at(&ends, Duration::from_secs(14));
    let in_send_takes = 3 * SECOND;
    let (outcome, starts) = run_timed_stage(&hold, &ends, |number| match number {
        0..=4 => fails_at_once(),
        5 => (in_send_takes, Err(error(WriteFailure::RowUnchanged))),
        _ => (Duration::ZERO, Ok(number)),
    })
    .await;
    regain.await.expect("the regain ends");

    let mut expected = outage_starts();
    let in_send_started = *expected.last().expect("the outage has sends");
    expected.push(in_send_started + in_send_takes + END_SEND_FIRST_WAIT);
    assert_eq!(starts, expected);
    assert_eq!(
        expected.last().copied(),
        Some(Duration::from_millis(16_000))
    );
    assert!(matches!(outcome, StageOutcome::Applied(6)), "{outcome:?}");
}

/// A confirmation of the liveness lock after a loss that lands after a
/// failed send read the regain record, and before its wait starts, wakes
/// that wait: the wait listens from before the read. The confirmation comes
/// from the report of the sixth failed send (at 12.5 s, wait 5 s), which
/// runs between the read and the wait. With jitter 0 the next send starts
/// at once, at 12.5 s; it fails at once, and the wait after it is the first
/// wait, so the send after it starts at 13 s and applies. A wait that
/// listened only from its start would miss the confirmation and send at
/// 17.5 s.
#[tokio::test(start_paused = true)]
async fn a_regain_between_the_read_and_the_wait_wakes_the_wait() {
    const OUTAGE_SENDS: u32 = 6;
    let ends = ends_with_jitter(2, 0.0);
    let hold = held_for_regain_span(&ends);
    let regain_after_the_read = |again: SendAgain<'_>| {
        if again.sends == OUTAGE_SENDS {
            // The backoff is 5 s; half of the 8.5 s left is shorter.
            assert_eq!(
                again.wait,
                Duration::from_millis(4_250),
                "the read saw no regain"
            );
            ends.note_lock_regained();
        }
    };
    let (outcome, starts) = run_timed_stage_told(
        &hold,
        &ends,
        |number| match number {
            0..=6 => fails_at_once(),
            _ => (Duration::ZERO, Ok(number)),
        },
        regain_after_the_read,
    )
    .await;

    let mut expected = outage_starts();
    let regain_at = *expected.last().expect("the outage has sends");
    expected.push(regain_at);
    expected.push(regain_at + END_SEND_FIRST_WAIT);
    assert_eq!(starts, expected);
    assert_eq!(
        expected.last().copied(),
        Some(Duration::from_millis(13_000))
    );
    assert!(matches!(outcome, StageOutcome::Applied(7)), "{outcome:?}");
}

/// The sends of one held end of `ends` whose every send fails at once,
/// with no confirmation of the liveness lock after a loss during them: the
/// waits grow to 5 s; from the sixth send (12.5 s, 8.5 s left) each wait is
/// half of the time left, and the span ends with the row unchanged after
/// the tenth send (the last at 20.469 s).
async fn assert_the_waits_of_an_outage_grow(ends: &HeldEnds) {
    let hold = held_for_regain_span(ends);
    let started = Instant::now();
    let (outcome, starts) = run_timed_stage(&hold, ends, |_| fails_at_once()).await;
    let mut expected = outage_starts();
    // After the sixth send (8.5 s left) the wait is half of the time left:
    // 4.25 s, 2.125 s, 1.0625 s, 0.53125 s, then the span end (the paused
    // clock rounds a timer up to a millisecond).
    expected.extend([16_750, 18_875, 19_938, 20_469].map(Duration::from_millis));
    assert_eq!(starts, expected);
    assert!(
        matches!(
            outcome,
            StageOutcome::SpanEnded(FailedSends {
                left: SpanEndState::RowUnchanged,
                sends: 10,
                ..
            })
        ),
        "{outcome:?}"
    );
    assert_eq!(started.elapsed(), REGAIN_SPAN);
}

/// With no confirmation of the liveness lock after a loss during the sends
/// of an end, the waits grow as before: 0.5 s, 1 s, 2 s, 4 s, then 5 s each
/// while at least 10 s of the span is left, then half of the time left
/// until the span ends. A confirmation of an earlier loss, before the end
/// was read, does not start them again.
#[tokio::test(start_paused = true)]
async fn without_a_regain_the_waits_of_an_outage_keep_growing() {
    let never_regained = ends_with_jitter(2, 0.0);
    assert_the_waits_of_an_outage_grow(&never_regained).await;

    let regained_before_the_read = ends_with_jitter(2, 0.0);
    regained_before_the_read.note_lock_regained();
    tokio::time::advance(SECOND).await;
    assert_the_waits_of_an_outage_grow(&regained_before_the_read).await;
}

/// After a confirmation of the liveness lock after a loss, the waits
/// between the failed sends double again from the first wait, and the span
/// still caps them. Span 21 s; the sends of the outage fail at once until
/// 15 s; the lock is confirmed at 15.5 s and wakes the end (jitter 0); its
/// send takes 1 s and fails at 16.5 s; every later send fails at once. The
/// waits after the confirmation are 0.5 s, 1 s, then half of the time left
/// (1.5 s at 18 s, 0.75 s at 19.5 s); the end waits 0.75 s to the span end
/// at 21 s after 11 sends.
#[tokio::test(start_paused = true)]
async fn the_waits_after_a_regain_double_until_the_span_ends() {
    let ends = ends_with_jitter(2, 0.0);
    let hold = held_for_regain_span(&ends);
    let regain = regain_lock_at(&ends, Duration::from_millis(15_500));
    let started = Instant::now();
    let mut waits = Vec::new();
    let mut wait_ends = Vec::new();
    let (outcome, starts) = run_timed_stage_told(
        &hold,
        &ends,
        |number| match number {
            6 => (SECOND, Err(error(WriteFailure::RowUnchanged))),
            _ => fails_at_once(),
        },
        |again: SendAgain<'_>| {
            waits.push(again.wait);
            wait_ends.push(again.wait_end);
        },
    )
    .await;
    regain.await.expect("the regain ends");

    let mut expected = outage_starts();
    expected.extend([15_500, 17_000, 18_000, 19_500, 20_250].map(Duration::from_millis));
    assert_eq!(starts, expected);
    let after_the_regain = waits.get(6..).expect("eleven failed sends were told");
    assert_eq!(
        after_the_regain,
        [500, 1_000, 1_500, 750, 750].map(Duration::from_millis),
    );
    // Only the last wait ends at the span end: the earlier ones leave time
    // for a timed send.
    let ends_of_the_waits = wait_ends.get(6..).expect("eleven failed sends were told");
    assert_eq!(
        ends_of_the_waits,
        [
            WaitEnd::BeforeSpanEnd,
            WaitEnd::BeforeSpanEnd,
            WaitEnd::BeforeSpanEnd,
            WaitEnd::BeforeSpanEnd,
            WaitEnd::AtSpanEnd,
        ],
    );
    assert!(
        matches!(
            outcome,
            StageOutcome::SpanEnded(FailedSends {
                left: SpanEndState::RowUnchanged,
                sends: 11,
                ..
            })
        ),
        "{outcome:?}"
    );
    assert_eq!(started.elapsed(), REGAIN_SPAN);
}

/// An end that a confirmation of the liveness lock after a loss woke in its
/// wait takes its reconnect jitter once; the waits after its later failed
/// sends double again from the first wait, with no second jitter. Span
/// 21 s, jitter fraction 1; the sends of the outage fail at once; the lock
/// is confirmed at 8 s, in the wait after the send at 7.5 s; the jitter is
/// min(5 s, 13 s / 2) = 5 s, so the next send starts at 13 s. It and the
/// two sends after it fail at once; those start at 13.5 s, 14.5 s and
/// 16.5 s (the waits 0.5 s, 1 s, 2 s), and the send at 16.5 s applies.
#[tokio::test(start_paused = true)]
async fn a_woken_end_takes_its_jitter_once_and_its_waits_double_after() {
    let ends = ends_with_jitter(2, 1.0);
    let hold = held_for_regain_span(&ends);
    let regain_at = Duration::from_secs(8);
    let regain = regain_lock_at(&ends, regain_at);
    let (outcome, starts) = run_timed_stage(&hold, &ends, |number| match number {
        0..=7 => fails_at_once(),
        _ => (Duration::ZERO, Ok(number)),
    })
    .await;
    regain.await.expect("the regain ends");

    let jitter = reconnect_jitter_bound(REGAIN_SPAN - regain_at);
    assert_eq!(jitter, Duration::from_secs(5));
    let woken_send = regain_at + jitter;
    let mut expected: Vec<Duration> = outage_starts().into_iter().take(5).collect();
    expected.extend([0, 500, 1_500, 3_500].map(|after| woken_send + Duration::from_millis(after)));
    assert_eq!(starts, expected);
    assert!(matches!(outcome, StageOutcome::Applied(8)), "{outcome:?}");
}

/// A confirmation of the liveness lock after a loss records itself before
/// it wakes. When its record lands before the listener and the read of a
/// failed send, and its wake after both, the read starts the count again
/// and the wake belongs to that same confirmation: it cuts no wait and
/// gives no jitter. The lock is confirmed in the send at 12.5 s (the
/// record), which fails at once; the read sees the record (wait 0.5 s);
/// the wake comes from the report of that send, after the read. The sends
/// after it start at 13 s, 14 s and 16 s: the waits 0.5 s, 1 s, 2 s. With
/// jitter fraction 1, a wake taken as a new confirmation would send at
/// 16.75 s (the jitter of 4.25 s, half the 8.5 s left).
#[tokio::test(start_paused = true)]
async fn the_wake_of_a_regain_that_the_read_saw_cuts_no_wait() {
    const RECORDED_IN_SEND: u32 = 5;
    let (ends, regains) = ends_and_regains_with_jitter(2, 1.0);
    let hold = held_for_regain_span(&ends);
    let script = |number: u32| match number {
        RECORDED_IN_SEND => {
            regains.note_record_step();
            fails_at_once()
        }
        0..=7 => fails_at_once(),
        _ => (Duration::ZERO, Ok(number)),
    };
    let wake_after_the_read = |again: SendAgain<'_>| {
        if again.sends == RECORDED_IN_SEND + 1 {
            assert_eq!(again.wait, END_SEND_FIRST_WAIT, "the read saw the regain");
            regains.note_wake_step();
        }
    };
    let (outcome, starts) = run_timed_stage_told(&hold, &ends, script, wake_after_the_read).await;

    let mut expected = outage_starts();
    expected.extend([13_000, 14_000, 16_000].map(Duration::from_millis));
    assert_eq!(starts, expected);
    assert!(matches!(outcome, StageOutcome::Applied(8)), "{outcome:?}");
}

/// Two confirmations of the liveness lock after a loss at one instant are
/// two confirmations: each starts the count of failed sends again. The
/// paused clock gives both the same instant.
#[tokio::test(start_paused = true)]
async fn two_regains_at_one_instant_each_start_the_waits_again() {
    let regains = LockRegains::new();
    let before = regains.last();
    regains.note();
    let first = regains.last();
    regains.note();
    let second = regains.last();
    match (first, second) {
        (LastRegain::Regained { at: first_at, .. }, LastRegain::Regained { at: second_at, .. }) => {
            assert_eq!(first_at, second_at, "one instant for both");
        }
        records => panic!("two confirmations left the records {records:?}"),
    }

    let mut since_regain = FailedSinceRegain::start(before);
    let mut waits = Vec::new();
    for regain in [before, before, first, first, second] {
        since_regain = since_regain.after_failed_send(regain);
        waits.push(since_regain.wait());
    }
    assert_eq!(
        waits,
        [500, 1_000, 500, 1_000, 500].map(Duration::from_millis),
    );
}

/// One envelope per end across its sends: every send of the stage gets the
/// one shared envelope that the read built, and no send copies it.
#[tokio::test(start_paused = true)]
async fn every_send_of_an_end_gets_the_one_envelope_of_its_read() {
    let ends = ends_of(2, 1_000, WorkerTelemetry::Off);
    let hold = holding(&ends).hold(ByteSize::from_bytes(16), &WorkerTelemetry::Off);
    let envelope: Arc<str> = Arc::from(r#"{"ok":"one envelope"}"#);
    let pointers = Mutex::new(Vec::new());
    let outcome = send_within_span(
        &hold,
        StageStart::First,
        StageSends::WithinSpan,
        &ends,
        |send: EndSend| {
            // As the writer's send: the row takes a clone of the pointer.
            let row_envelope = Arc::clone(&envelope);
            pointers
                .lock()
                .expect("the pointers lock is not poisoned")
                .push(Arc::as_ptr(&row_envelope));
            async move {
                drop(row_envelope);
                match send.number {
                    0..=2 => Err(error(WriteFailure::CommitUnknown)),
                    _ => Ok(send.number),
                }
            }
        },
        |_again: SendAgain<'_>| {},
    )
    .await;
    assert!(matches!(outcome, StageOutcome::Applied(3)));
    let pointers = pointers
        .into_inner()
        .expect("the pointers lock is not poisoned");
    assert_eq!(pointers.len(), 4);
    assert!(pointers
        .iter()
        .all(|pointer| std::ptr::addr_eq(*pointer, Arc::as_ptr(&envelope))));
    assert_eq!(Arc::strong_count(&envelope), 1);
}

/// A held end of `ends` with the span `span`, read now.
fn held_for_span(ends: &HeldEnds, span: Duration) -> EndHold {
    EndHolding::new(
        ends.clone(),
        HeldSpan::of_config(span, span),
        SingleSendSpan::of_config(SINGLE_SEND_BOUND, SINGLE_SEND_BOUND),
    )
    .hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off)
}

/// The wait within the span: the backoff, at most half of the time left
/// while twice the first wait is left, else at most the time left.
#[test]
fn the_wait_within_the_span_is_at_most_half_the_time_left_until_two_first_waits_remain() {
    let first = END_SEND_FIRST_WAIT;
    let longest = END_SEND_LONGEST_WAIT;
    assert_eq!(wait_within_span(longest, 60 * SECOND), longest);
    assert_eq!(wait_within_span(longest, 10 * SECOND), longest);
    assert_eq!(wait_within_span(longest, 4 * SECOND), 2 * SECOND);
    assert_eq!(wait_within_span(longest, 2 * first), first);
    assert_eq!(wait_within_span(first, 2 * first), first);
    assert_eq!(
        wait_within_span(longest, 2 * first - Duration::from_nanos(1)),
        2 * first - Duration::from_nanos(1)
    );
    assert_eq!(wait_within_span(first, first), first);
    assert_eq!(wait_within_span(longest, Duration::ZERO), Duration::ZERO);
}

/// A database that answers 4.3 s before the span ends, while the backoff
/// is 5 s: the end sends again inside the span and the stage applies. The
/// sixth send fails when the database answers again (the sends before it
/// fail at once, so the backoff is at its longest); the wait after it is
/// half of the 4.3 s left. A wait of the backoff capped at the time left
/// would sleep to the span end with no send.
#[tokio::test(start_paused = true)]
async fn a_database_that_answers_in_the_tail_of_the_span_gets_a_send_inside_the_span() {
    let tail = Duration::from_millis(4_300);
    let sixth_send_starts = Duration::from_millis(12_500);
    for span in [95 * SECOND, 25 * SECOND] {
        let ends = ends_with_jitter(2, 0.0);
        let hold = held_for_span(&ends, span);
        let answers_again_at = span - tail;
        let (outcome, starts) = run_timed_stage(&hold, &ends, |number| match number {
            0..=4 => fails_at_once(),
            5 => (
                answers_again_at - sixth_send_starts,
                Err(error(WriteFailure::RowUnchanged)),
            ),
            _ => (Duration::ZERO, Ok(number)),
        })
        .await;

        assert_eq!(
            starts.last().copied(),
            Some(answers_again_at + tail / 2),
            "span {span:?}"
        );
        assert!(
            starts.last().is_some_and(|last| *last < span),
            "span {span:?}"
        );
        assert!(matches!(outcome, StageOutcome::Applied(6)), "{outcome:?}");
    }
}

/// A database that never answers: for each send bound `I`, every gap
/// between two sends is at least the first wait, at most five sends start
/// in the last 10 s, every send starts with span left and a statement
/// deadline inside the span, and the stage ends as the span ended, exactly
/// at the span end. A send that starts while 10 s or more of the span is
/// left (after it) waits the backoff, as before the tail rule.
#[tokio::test(start_paused = true)]
async fn a_database_that_never_answers_gets_spaced_sends_and_ends_at_the_span_end() {
    let span = 95 * SECOND;
    let tail = 10 * SECOND;
    for send_bound in [SECOND, 30 * SECOND] {
        let ends = ends_with_jitter(2, 0.0);
        let hold = held_for_span(&ends, span);
        let started = Instant::now();
        let sends = Mutex::new(Vec::new());
        let outcome = send_within_span(
            &hold,
            StageStart::First,
            StageSends::WithinSpan,
            &ends,
            |send: EndSend| {
                let start = started.elapsed();
                let deadline = WorkDeadline::end_write(send_bound, send.span_left);
                let takes = deadline.left().expect("the deadline starts with time left");
                sends.lock().expect("the sends lock is not poisoned").push((
                    start,
                    send.span_left,
                    takes,
                ));
                async move {
                    tokio::time::sleep(takes).await;
                    Err::<u32, _>(error(WriteFailure::RowUnchanged))
                }
            },
            |_again: SendAgain<'_>| {},
        )
        .await;
        let sends = sends.into_inner().expect("the sends lock is not poisoned");

        assert!(
            matches!(outcome, StageOutcome::SpanEnded(_)),
            "I {send_bound:?}: {outcome:?}"
        );
        assert_eq!(started.elapsed(), span, "I {send_bound:?}");
        for (start, span_left, takes) in &sends {
            assert!(!span_left.is_zero(), "I {send_bound:?}");
            assert_eq!(*span_left, span - *start, "I {send_bound:?}");
            assert!(*takes <= *span_left, "I {send_bound:?}");
        }
        for (number, pair) in sends.windows(2).enumerate() {
            let [(start, _, takes), (next_start, ..)] = pair else {
                continue;
            };
            let failed_at = *start + *takes;
            assert!(
                *next_start - failed_at >= END_SEND_FIRST_WAIT,
                "I {send_bound:?}: gap after send {number}"
            );
            let backoff = wait_after(u32::try_from(number + 1).expect("few sends"));
            let left_after_failure = span - failed_at;
            if left_after_failure >= 2 * END_SEND_LONGEST_WAIT {
                assert_eq!(
                    *next_start - failed_at,
                    backoff,
                    "I {send_bound:?}: the wait after send {number} is the backoff"
                );
            }
        }
        let in_the_tail = sends
            .iter()
            .filter(|(_, span_left, _)| *span_left <= tail)
            .count();
        assert!(in_the_tail <= 5, "I {send_bound:?}: {in_the_tail} sends");
    }
}

/// A database that fails every send at once (`ECONNREFUSED`) gets at most
/// five sends in the last 10 s of a 95 s span, and exactly five when a send
/// starts with 10 s left (span 97.5 s). The stage ends at the span end.
#[tokio::test(start_paused = true)]
async fn instant_failures_get_at_most_five_sends_in_the_last_ten_seconds() {
    let tail = 10 * SECOND;
    for (span, exactly_five) in [(95 * SECOND, false), (Duration::from_millis(97_500), true)] {
        let ends = ends_with_jitter(2, 0.0);
        let hold = held_for_span(&ends, span);
        let started = Instant::now();
        let mut tail_sends = 0_usize;
        let outcome = send_within_span(
            &hold,
            StageStart::First,
            StageSends::WithinSpan,
            &ends,
            |send: EndSend| {
                if send.span_left <= tail {
                    tail_sends += 1;
                }
                async { Err::<u32, _>(error(WriteFailure::RowUnchanged)) }
            },
            |_again: SendAgain<'_>| {},
        )
        .await;
        assert!(
            matches!(outcome, StageOutcome::SpanEnded(_)),
            "span {span:?}: {outcome:?}"
        );
        assert_eq!(started.elapsed(), span, "span {span:?}");
        assert!(tail_sends <= 5, "span {span:?}: {tail_sends} sends");
        if exactly_five {
            assert_eq!(tail_sends, 5, "span {span:?}");
        }
    }
}

/// The wait of a failed send ends at the span end when it is as long as the
/// time left, and before it when it is shorter.
#[test]
fn a_wait_ends_at_the_span_end_only_when_it_is_the_time_left() {
    let cases = [
        (
            Duration::from_millis(500),
            Duration::from_millis(1_500),
            WaitEnd::BeforeSpanEnd,
        ),
        (
            Duration::from_millis(750),
            Duration::from_millis(750),
            WaitEnd::AtSpanEnd,
        ),
        (
            Duration::from_millis(500),
            Duration::from_millis(750),
            WaitEnd::BeforeSpanEnd,
        ),
    ];
    for (wait, time_left, expected) in cases {
        assert_eq!(
            wait_end_of(wait, time_left),
            expected,
            "{wait:?} of {time_left:?}"
        );
    }
    // With 0.9 s left and the backoff at 2 s, the wait is the time left.
    let time_left = Duration::from_millis(900);
    let wait = wait_within_span(2 * SECOND, time_left);
    assert_eq!(wait_end_of(wait, time_left), WaitEnd::AtSpanEnd);
}

/// A confirmation of the liveness lock after a loss in the last second of
/// the span wakes the end, and its send applies. Span 25 s; the sends fail
/// at once; the end waits to the span end after its send at 24.0625 s
/// (0.9375 s left); the lock is confirmed at 24.2 s and wakes it (jitter 0).
#[tokio::test(start_paused = true)]
async fn a_regain_in_the_last_second_wakes_the_end_and_its_send_applies() {
    let span = 25 * SECOND;
    let regain_at = span - Duration::from_millis(800);
    let ends = ends_with_jitter(2, 0.0);
    let hold = held_for_span(&ends, span);
    let regain = regain_lock_at(&ends, regain_at);
    let (outcome, starts) = run_timed_stage(&hold, &ends, |number| match number {
        0..=9 => fails_at_once(),
        _ => (Duration::ZERO, Ok(number)),
    })
    .await;
    regain.await.expect("the regain ends");

    assert!(starts
        .get(9)
        .is_some_and(|last_timed| *last_timed > 24 * SECOND && *last_timed < regain_at));
    assert_eq!(starts.last().copied(), Some(regain_at));
    assert!(matches!(outcome, StageOutcome::Applied(10)), "{outcome:?}");
}

/// An end that is not held, with no budget: the hold of one send.
fn unheld_hold(ends: &HeldEnds) -> EndHold {
    let hold = holding(ends).hold(ByteSize::from_bytes(1), &WorkerTelemetry::Off);
    assert_eq!(hold.span(), EndWriteSpan::SingleSend);
    hold
}

fn no_budget_ends() -> HeldEnds {
    HeldEnds::new(
        capacity(1),
        ResolvedHeldResults::NotHeld,
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    )
}

/// An end that is not held whose send a missing history leaf refuses
/// (`55H01`) is sent again within its one span, with the waits of a held
/// end; the send after the cause cleared applies. Each send has the time
/// left in the same span, from the read.
#[tokio::test(start_paused = true)]
async fn an_unheld_end_refused_for_a_missing_leaf_is_sent_again_within_its_span() {
    let ends = no_budget_ends();
    let hold = unheld_hold(&ends);
    let (outcome, sends) = run_stage(
        &hold,
        &ends,
        StageSends::WithinSpan,
        |number| match number {
            0 | 1 => Err(leaf_missing()),
            _ => Ok(number),
        },
    )
    .await;
    assert!(matches!(outcome, StageOutcome::Applied(2)), "{outcome:?}");
    assert_eq!(sends.len(), 3);
    for (at, left) in &sends {
        assert_eq!(
            *at + *left,
            SINGLE_SEND_BOUND,
            "a send at {at:?} has {left:?} left"
        );
    }
}

/// An end that is not held, refused for a missing leaf at every send, ends
/// with its one span: no send starts after `min(I, F)` from the read.
#[tokio::test(start_paused = true)]
async fn an_unheld_end_refused_for_a_missing_leaf_ends_with_its_span() {
    let ends = no_budget_ends();
    let hold = unheld_hold(&ends);
    let started = Instant::now();
    let (outcome, sends) = run_stage(
        &hold,
        &ends,
        StageSends::WithinSpan,
        |_| Err(leaf_missing()),
    )
    .await;
    match outcome {
        StageOutcome::SpanEnded(FailedSends { left, .. }) => {
            assert_eq!(left, SpanEndState::RowUnchanged);
        }
        other => panic!("the span did not end: {other:?}"),
    }
    assert!(sends.len() > 1, "the end was not sent again: {sends:?}");
    assert_eq!(started.elapsed(), SINGLE_SEND_BOUND);
}

/// The resend of an end that is not held is only for a missing leaf: a
/// later send that fails for another cause (not sent, lost reply, another
/// refusal that may clear) ends the span at once.
#[tokio::test(start_paused = true)]
async fn an_unheld_end_is_not_sent_again_after_a_failure_of_another_cause() {
    for other in [WriteFailure::RowUnchanged, WriteFailure::CommitUnknown] {
        let ends = no_budget_ends();
        let hold = unheld_hold(&ends);
        let (outcome, sends) = run_stage(
            &hold,
            &ends,
            StageSends::WithinSpan,
            |number| match number {
                0 => Err(leaf_missing()),
                _ => Err(error(other)),
            },
        )
        .await;
        assert!(
            matches!(
                outcome,
                StageOutcome::SpanEnded(FailedSends { sends: 2, .. })
            ),
            "{other:?}: {outcome:?}"
        );
        assert_eq!(sends.len(), 2, "{other:?}");
    }
}
