use super::*;
use crate::core::config::{ByteSize, HeldResultsBudget};

const SECOND: Duration = Duration::from_secs(1);

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

fn tolerate(duration: Duration) -> OutageTolerance {
    OutageTolerance::tolerate(duration, ByteSize::from_mebibytes(256)).unwrap()
}

fn budget(mebibytes: u64) -> HeldResultsBudget {
    HeldResultsBudget::new(ByteSize::from_mebibytes(mebibytes)).unwrap()
}

/// A recovery config with the interval `interval_s` and the window
/// `window_s` (the threshold is twice the window).
fn recovery(interval_s: u64, window_s: u64) -> RecoveryConfig {
    RecoveryConfig {
        runner_heartbeat_interval_ms: interval_s * 1_000,
        running_stale_threshold_ms: window_s * 2 * 1_000,
        ..RecoveryConfig::default()
    }
}

fn resolve(
    outage: OutageTolerance,
    recovery: &RecoveryConfig,
    connect_bound_s: u64,
) -> Result<RideThrough, RecoveryConfigError> {
    RideThrough::resolve(
        outage,
        HeldResultsBudgetOverride::NoOverride,
        "web",
        recovery,
        seconds(connect_bound_s),
    )
}

/// One row of the table of values: the declared duration gives the regain
/// bound `T + O` and the owner-gone span `RB + 15 s`.
fn assert_row(
    outage: OutageTolerance,
    interval_s: u64,
    window_s: u64,
    connect_bound_s: u64,
    overhead_s: u64,
    regain_bound_s: u64,
    owner_gone_s: u64,
) {
    let ride = resolve(outage, &recovery(interval_s, window_s), connect_bound_s).unwrap();
    assert_eq!(
        regain_overhead(seconds(connect_bound_s)),
        seconds(overhead_s)
    );
    assert_eq!(ride.regain_bound(), seconds(regain_bound_s));
    assert_eq!(ride.owner_gone_span(), seconds(owner_gone_s));
}

#[test]
fn default_bounds_with_one_host() {
    assert_row(tolerate(seconds(60)), 30, 150, 10, 35, 95, 110);
}

#[test]
fn default_bounds_with_two_hosts() {
    assert_row(tolerate(seconds(60)), 30, 150, 20, 55, 115, 130);
}

#[test]
fn a_declared_25_seconds_keeps_the_earlier_recovery_time() {
    assert_row(tolerate(seconds(25)), 30, 150, 10, 35, 60, 75);
}

#[test]
fn the_fast_profile() {
    assert_row(tolerate(seconds(8)), 1, 25, 1, 17, 25, 40);
}

#[test]
fn the_fast_profile_with_a_peer_threshold_of_40_seconds() {
    assert_row(tolerate(seconds(3)), 1, 20, 1, 17, 20, 35);
}

#[test]
fn default_bounds_with_a_peer_threshold_of_120_seconds() {
    assert_row(tolerate(seconds(15)), 30, 60, 10, 35, 50, 65);
}

#[test]
fn none_has_a_regain_bound_equal_to_the_overhead() {
    assert_row(OutageTolerance::none(), 30, 150, 10, 35, 35, 50);
    assert_row(OutageTolerance::none(), 1, 25, 1, 17, 17, 32);
}

#[test]
fn the_largest_valid_duration_gives_a_regain_bound_equal_to_the_window_or_less() {
    let default = recovery(30, 150);
    let one_host = resolve(tolerate(seconds(105)), &default, 10).unwrap();
    assert_eq!(one_host.regain_bound(), seconds(140));
    let two_hosts = resolve(tolerate(seconds(95)), &default, 20).unwrap();
    assert_eq!(two_hosts.regain_bound(), seconds(150));
}

#[test]
fn a_duration_one_millisecond_above_the_beat_side_maximum_is_refused_with_it() {
    let default = recovery(30, 150);
    let declared = seconds(105) + Duration::from_millis(1);
    let refused = resolve(tolerate(declared), &default, 10).unwrap_err();
    match refused {
        RecoveryConfigError::OutageToleranceAboveMaximum {
            declared: got,
            maximum,
            limit,
        } => {
            assert_eq!(got, declared);
            assert_eq!(maximum, seconds(105));
            assert_eq!(limit, OutageLimit::BeatWindow);
        }
        other => panic!("wrong refusal: {other:?}"),
    }
}

#[test]
fn a_duration_above_the_regain_side_maximum_is_refused_with_it() {
    let default = recovery(30, 150);
    let refused = resolve(tolerate(seconds(96)), &default, 20).unwrap_err();
    match refused {
        RecoveryConfigError::OutageToleranceAboveMaximum { maximum, limit, .. } => {
            assert_eq!(maximum, seconds(95));
            assert_eq!(limit, OutageLimit::RegainWithinWindow);
        }
        other => panic!("wrong refusal: {other:?}"),
    }
}

#[test]
fn a_window_with_no_room_beside_a_frozen_connection_takes_none_only() {
    // I = 30 s, W = 40 s: I + E + R = 45 s is above W, so no duration fits.
    let tight = recovery(30, 40);
    let refused = resolve(tolerate(SECOND), &tight, 1).unwrap_err();
    match refused {
        RecoveryConfigError::OutageToleranceAboveMaximum { maximum, limit, .. } => {
            assert_eq!(maximum, Duration::ZERO);
            assert_eq!(limit, OutageLimit::BeatWindow);
        }
        other => panic!("wrong refusal: {other:?}"),
    }
    assert!(resolve(OutageTolerance::none(), &tight, 1).is_ok());
}

#[test]
fn a_window_below_the_regain_overhead_is_refused_with_both_values() {
    // W = 34 s, O = 35 s at one host.
    let narrow = recovery(1, 34);
    for outage in [tolerate(SECOND), OutageTolerance::none()] {
        let refused = resolve(outage, &narrow, 10).unwrap_err();
        match refused {
            RecoveryConfigError::WindowBelowRegainFloor {
                window,
                regain_overhead,
            } => {
                assert_eq!(window, seconds(34));
                assert_eq!(regain_overhead, seconds(35));
                let text = RecoveryConfigError::WindowBelowRegainFloor {
                    window,
                    regain_overhead,
                }
                .to_string();
                assert!(text.contains("70s"), "{text}");
            }
            other => panic!("wrong refusal: {other:?}"),
        }
    }
}

#[test]
fn a_window_equal_to_the_regain_overhead_is_valid_for_none() {
    let exact = recovery(1, 35);
    assert!(resolve(OutageTolerance::none(), &exact, 10).is_ok());
}

#[test]
fn with_stale_running_recovery_off_nothing_caps_the_duration() {
    let off = RecoveryConfig {
        fail_stale_running: false,
        ..recovery(30, 40)
    };
    let ride = resolve(tolerate(seconds(3_000)), &off, 10).unwrap();
    assert_eq!(ride.regain_bound(), seconds(3_035));
    assert!(resolve(
        OutageTolerance::none(),
        &RecoveryConfig {
            running_stale_threshold_ms: 60_000,
            runner_heartbeat_interval_ms: 30_000,
            fail_stale_running: false,
            ..RecoveryConfig::default()
        },
        10
    )
    .is_ok());
}

#[test]
fn the_held_results_table_resolves_each_row() {
    let default = recovery(30, 150);
    let app = OutageTolerance::tolerate(seconds(60), ByteSize::from_mebibytes(256)).unwrap();
    let resolve_with = |outage, profile_budget| {
        RideThrough::resolve(outage, profile_budget, "web", &default, seconds(10))
    };

    let none_absent = resolve_with(
        OutageTolerance::none(),
        HeldResultsBudgetOverride::NoOverride,
    )
    .unwrap();
    assert_eq!(none_absent.held_results(), ResolvedHeldResults::NotHeld);

    let none_present = resolve_with(
        OutageTolerance::none(),
        HeldResultsBudgetOverride::Budget { bytes: budget(64) },
    )
    .unwrap_err();
    assert!(matches!(
        none_present,
        RecoveryConfigError::HeldResultsBudgetWithoutTolerance { ref profile } if profile == "web"
    ));

    let tolerate_absent = resolve_with(app, HeldResultsBudgetOverride::NoOverride).unwrap();
    assert_eq!(
        tolerate_absent.held_results(),
        ResolvedHeldResults::Budget(budget(256))
    );

    let tolerate_present =
        resolve_with(app, HeldResultsBudgetOverride::Budget { bytes: budget(64) }).unwrap();
    assert_eq!(
        tolerate_present.held_results(),
        ResolvedHeldResults::Budget(budget(64))
    );
}

#[test]
fn a_profile_budget_without_tolerance_is_refused_with_stale_running_recovery_off() {
    let off = RecoveryConfig {
        fail_stale_running: false,
        ..RecoveryConfig::default()
    };
    let refused = RideThrough::resolve(
        OutageTolerance::none(),
        HeldResultsBudgetOverride::Budget { bytes: budget(1) },
        "batch",
        &off,
        seconds(10),
    )
    .unwrap_err();
    assert!(matches!(
        refused,
        RecoveryConfigError::HeldResultsBudgetWithoutTolerance { .. }
    ));
}

#[test]
fn the_owner_gone_span_is_the_regain_bound_plus_the_margin() {
    let ride = resolve(tolerate(seconds(60)), &recovery(30, 150), 10).unwrap();
    assert_eq!(
        ride.owner_gone_span(),
        ride.regain_bound() + OWNER_GONE_MARGIN
    );
}

#[test]
fn the_regain_overhead_adds_the_four_steps_of_a_regain() {
    assert_eq!(
        regain_overhead(seconds(10)),
        LIVENESS_PROBE_INTERVAL
            + seconds(20)
            + SESSION_LOCK_RECONNECT_LIMIT
            + SESSION_LOCK_STATEMENT_BOUND
    );
}

/// Drift guard for `faults/tier1/app/config.py` (`FAST_TIMING`, `DEFAULT_BOUNDS_TIMING`):
/// both Tier 1 harness profiles assume single-host session URLs and mirror the worker bounds
/// computed by `RideThrough::resolve`. The reaper judges an owner by the regain bound that the
/// owner recorded plus [`OWNER_GONE_MARGIN`], which is the owner-gone span of its ride-through.
#[test]
fn tier1_fault_harness_profiles_match_core_bounds() {
    use crate::broker::stale_recovery::OwnerRegainBound;
    use crate::worker::recovery::owner_gone::owner_gone_span;

    let fast = resolve(tolerate(seconds(8)), &recovery(1, 25), 1).unwrap();
    assert_eq!(fast.regain_bound(), seconds(25));
    assert_eq!(fast.owner_gone_span(), seconds(40));

    let default_bounds = resolve(tolerate(seconds(60)), &recovery(30, 150), 10).unwrap();
    assert_eq!(default_bounds.regain_bound(), seconds(95));
    assert_eq!(default_bounds.owner_gone_span(), seconds(110));

    for ride in [fast, default_bounds] {
        assert_eq!(
            owner_gone_span(
                OwnerRegainBound::Recorded(ride.regain_bound()),
                OWNER_GONE_MARGIN
            ),
            ride.owner_gone_span()
        );
    }
}
