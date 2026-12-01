//! The end-write span: its length, the hold of an end at its read (one test
//! per answer of the reservation), and the one send loop (one test per
//! outcome, the send bound, the wait and the wake).

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use uuid::Uuid;

use super::*;
use crate::core::config::{HeldResultsBudget, ResolvedHeldResults};
use crate::telemetry::catalog::MetricId;
use crate::telemetry::registry::SampleValue;
use crate::test_support::telemetry::{series_of, WatchedTelemetry};
use crate::worker::execution::FinalizeStage;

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

/// Failures that may clear are sent again after 0.5 s, 1 s and 2 s until
/// the span ends; then the span ends with the row unchanged. Each send has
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
            assert_eq!(sends, 4);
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
            Duration::from_millis(3_500),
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
    assert_eq!(sends.len(), 4);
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
    let budget =
        HeldResultsBudget::new(ByteSize::from_bytes(1_000)).expect("a budget in its bound");
    HeldEnds::new(
        capacity(count),
        ResolvedHeldResults::Budget(budget),
        crate::worker::reconnect_flush::LockRegains::with_fixed_jitter(
            crate::worker::reconnect_flush::JitterFraction::of(fraction),
        ),
        WorkerTelemetry::Off,
    )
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
