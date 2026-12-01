//! The reconnect flush: the jitter range of a woken end, and the ramp in
//! which the finalize batcher runs its steady flushers only.

use super::*;
use crate::worker::held_ends::test_held_ends_with;

const SECOND: Duration = Duration::from_secs(1);

/// `min(J, left / 2)`: half the span left while it is below `2·J`, `J`
/// above it.
#[test]
fn the_jitter_bound_is_the_smaller_of_the_jitter_and_half_the_span_left() {
    assert_eq!(reconnect_jitter_bound(4 * SECOND), 2 * SECOND);
    assert_eq!(
        reconnect_jitter_bound(2 * RECONNECT_JITTER),
        RECONNECT_JITTER
    );
    assert_eq!(reconnect_jitter_bound(95 * SECOND), RECONNECT_JITTER);
    assert_eq!(reconnect_jitter_bound(Duration::ZERO), Duration::ZERO);
}

/// The jitter of an end is in `[0, min(J, left / 2)]`: 0 at the fraction
/// 0, the bound at the fraction 1.
#[test]
fn the_jitter_spans_from_zero_to_its_bound() {
    let left = 4 * SECOND;
    assert_eq!(
        reconnect_jitter(left, JitterFraction::of(0.0)),
        Duration::ZERO
    );
    assert_eq!(reconnect_jitter(left, JitterFraction::of(0.5)), SECOND);
    assert_eq!(
        reconnect_jitter(left, JitterFraction::of(1.0)),
        reconnect_jitter_bound(left)
    );
    assert_eq!(
        reconnect_jitter(95 * SECOND, JitterFraction::of(1.0)),
        RECONNECT_JITTER
    );
}

/// Every drawn fraction is from 0 to 1, so every jitter is in its range.
#[test]
fn a_drawn_jitter_is_in_its_range() {
    const DRAWS: usize = 1_000;
    let left = 4 * SECOND;
    for _ in 0..DRAWS {
        let jitter = reconnect_jitter(left, JitterFraction::random());
        assert!(
            jitter <= reconnect_jitter_bound(left),
            "a jitter of {jitter:?} above {:?}",
            reconnect_jitter_bound(left)
        );
    }
}

/// A worker whose lock was never lost and confirmed again runs its surge
/// flushers by the flush rule.
#[tokio::test(start_paused = true)]
async fn surge_flushers_are_allowed_before_any_regain() {
    let regains = LockRegains::new();
    assert_eq!(
        regains.surge_flushers_at(Instant::now()),
        SurgeFlushers::Allowed
    );
}

/// After a confirmation after a loss, surge flushers are held back for
/// `RECONNECT_RAMP` and allowed from its end.
#[tokio::test(start_paused = true)]
async fn surge_flushers_are_held_back_for_the_ramp_after_a_regain() {
    let regains = LockRegains::new();
    regains.note();
    let at = Instant::now();
    assert_eq!(regains.surge_flushers_at(at), SurgeFlushers::HeldInRamp);
    assert_eq!(
        regains.surge_flushers_at(at + RECONNECT_RAMP - Duration::from_millis(1)),
        SurgeFlushers::HeldInRamp
    );
    assert_eq!(
        regains.surge_flushers_at(at + RECONNECT_RAMP),
        SurgeFlushers::Allowed
    );
}

/// A regain that the held ends note is the one that the record holds: the
/// held ends and the finalize batcher share it.
#[tokio::test(start_paused = true)]
async fn a_regain_noted_by_the_held_ends_starts_the_ramp_of_the_shared_record() {
    let regains = LockRegains::new();
    let ends = test_held_ends_with(regains.clone());
    assert_eq!(
        regains.surge_flushers_at(Instant::now()),
        SurgeFlushers::Allowed
    );

    ends.note_lock_regained();

    assert_eq!(
        regains.surge_flushers_at(Instant::now()),
        SurgeFlushers::HeldInRamp
    );
}
