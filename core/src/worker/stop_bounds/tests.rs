use std::num::NonZeroUsize;
use std::time::Duration;

use super::*;
use crate::core::config::RecoveryConfig;

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

fn millis(count: u64) -> Duration {
    Duration::from_millis(count)
}

#[test]
fn claim_pass_bound_scales_by_statement_chunks() {
    let bound = |budget: usize, beat_s: u64| {
        ClaimPassBound::of_worker(
            NonZeroUsize::new(budget).expect("budget > 0"),
            seconds(beat_s),
        )
        .get()
    };
    assert_eq!(WORST_END_AFTER_DEADLINE, seconds(10));
    assert_eq!(bound(1, 1), seconds(11));
    assert_eq!(bound(16, 30), seconds(40));
    assert_eq!(bound(MAX_CLAIM_STEP_ROWS, 30), seconds(40));
    assert_eq!(bound(MAX_CLAIM_STEP_ROWS + 1, 30), seconds(80));
}

#[test]
fn own_claims_release_bounds_short_and_multi_batch_returns() {
    let release = |budget: usize| {
        OwnClaimsRelease::of_worker(NonZeroUsize::new(budget).expect("budget > 0"), seconds(30))
    };

    let small = release(16);
    assert_eq!(small.batch_rows().get(), 17);
    assert_eq!(small.statements().get(), 1);
    assert_eq!(small.bound(), seconds(40));

    let at_batch = release(OWN_CLAIMS_RELEASE_BATCH_LIMIT - 1);
    assert_eq!(
        at_batch.batch_rows().get(),
        u32::try_from(OWN_CLAIMS_RELEASE_BATCH_LIMIT).expect("fits u32")
    );
    assert_eq!(at_batch.statements().get(), 1);

    let above = release(OWN_CLAIMS_RELEASE_BATCH_LIMIT * 2);
    assert_eq!(above.statements().get(), 3);
    assert_eq!(above.bound(), seconds(120));
}

#[test]
fn stop_bounds_from_default_recovery_config_sum_every_phase() {
    let recovery = RecoveryConfig::default();
    let bounds =
        StopBounds::from_recovery_config(NonZeroUsize::new(16).expect("budget > 0"), &recovery);

    assert_eq!(bounds.claim_pass().get(), seconds(40));
    assert_eq!(bounds.shutdown_wait_limit(), seconds(300));
    assert_eq!(bounds.child_kill_wait(), CHILD_KILL_WAIT);
    assert_eq!(bounds.outcome_write_drain().get(), seconds(40));
    assert_eq!(bounds.own_claims().bound(), seconds(40));
    assert_eq!(bounds.liveness_stop().get(), millis(40_100));

    // 40s + 300s + 5s + 40s + 40s + 40.1s = 465.1s
    assert_eq!(bounds.worker_stop(), millis(465_100));

    let line = bounds.boot_line();
    assert!(line.contains("ends within 465.10s"), "{line}");
    assert!(line.contains("shutdown_wait_limit 300s"), "{line}");
    assert!(line.contains("child_kill_wait 5s"), "{line}");
    assert!(line.contains("stop grace of at least 466s"), "{line}");
}

#[test]
fn explicit_stop_bounds_add_steps_in_order() {
    let claims = StopClaims {
        claim_pass: ClaimPassBound::of_length(seconds(7)),
        own_claims: OwnClaimsRelease::of_worker(
            NonZeroUsize::new(16).expect("budget > 0"),
            seconds(2),
        ),
    };
    let bounds = StopBounds::of_worker(
        claims,
        seconds(15),
        seconds(5),
        OutcomeWriteDrain::of_length(seconds(12)),
        LivenessStopBound::of_work_bound(seconds(2)),
    );
    assert_eq!(
        bounds.worker_stop(),
        seconds(7) + seconds(15) + seconds(5) + seconds(12) + seconds(12) + millis(12_100)
    );
}
