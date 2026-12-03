//! Tests of the reaper gate: the idle bound of its transaction, its lease as
//! the fence of a pass, its keeper, and the reports of a long pass and of a
//! run of busy intervals.

use super::*;
use crate::db::CheckoutClass;
use crate::telemetry::labels::RecoveryStep;
use crate::test_support::sql;
use crate::test_support::LogCapture;

/// The keep-alive interval of the short timing of the database tests.
const SHORT_KEEPALIVE_INTERVAL: Duration = Duration::from_millis(200);

/// The keep-alive bound of the short timing of the database tests.
const SHORT_KEEPALIVE_BOUND: Duration = Duration::from_millis(300);

/// Each unit bound of the short timing of the database tests.
const SHORT_UNIT_BOUND: Duration = Duration::from_millis(100);

/// The margin of the short timing of the database tests.
const SHORT_MARGIN: Duration = Duration::from_millis(300);

/// The client slack of the short timing of the database tests.
const SHORT_SLACK: Duration = Duration::from_millis(100);

/// The pause between two units of a test pass.
const PASS_TICK: Duration = Duration::from_millis(50);

/// The longest wait of a test pass for its lease to be lost.
const LOSS_WAIT_BOUND: Duration = Duration::from_secs(5);

/// The idle bound of a silent holder of the gate.
const SILENT_HOLDER_IDLE_BOUND: Duration = Duration::from_secs(2);

/// The time after the idle bound of a silent holder within which a peer
/// takes the gate: the server's timeout check and one retry of the peer.
const PEER_TAKE_SLACK: Duration = Duration::from_secs(3);

/// The pause between two tries of the peer.
const PEER_RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// The unit bounds of a worker with the default configuration: the runner
/// heartbeat interval `D` of 30 s, a `pool_timeout_seconds` of 30 s, a leaf
/// creation of its lock waits plus `D`, and the detach statement.
fn default_unit_bounds() -> PassUnitBounds {
    let unit = Duration::from_secs(30);
    PassUnitBounds {
        worker_parent_work: unit,
        caller_work: unit,
        leaf_creation: LEAF_CREATE_LOCK_WAIT
            .saturating_mul(LEAF_CREATE_LOCK_STEPS.get())
            .saturating_add(unit),
        detach_statement: detach_statement_bound(),
    }
}

/// A timing with each term under one second: `T` is 1.3 s, and the lease
/// lasts 1 s after each keep-alive send.
fn short_timing() -> GateTiming {
    GateTiming {
        keepalive_interval: SHORT_KEEPALIVE_INTERVAL,
        keepalive_bound: SHORT_KEEPALIVE_BOUND,
        unit_bounds: PassUnitBounds {
            worker_parent_work: SHORT_UNIT_BOUND,
            caller_work: SHORT_UNIT_BOUND,
            leaf_creation: SHORT_UNIT_BOUND,
            detach_statement: SHORT_UNIT_BOUND,
        },
        margin: SHORT_MARGIN,
        slack: SHORT_SLACK,
        check_interval: Duration::ZERO,
    }
}

/// The failure of a keep-alive whose connection closed.
fn closed_keepalive() -> StatementFailure {
    StatementFailure::NotSent {
        statement: "reaper_gate_keepalive",
        cause: NotSentCause::ConnectionClosed,
    }
}

/// A test pass that asks the fence for one unit per [`PASS_TICK`] for
/// `length`, and stops at the first refusal.
async fn ticking_pass(lease: &GateLease, length: Duration) -> PassEnd<FenceRefusal> {
    lease.enter(PassPlace::Step(RecoveryStep::PendingExpiry));
    let started = Instant::now();
    while started.elapsed() < length {
        if let Err(refusal) = lease.admit(PassUnit::WorkerParentWork) {
            return PassEnd::StoppedAt {
                place: lease.place(),
                refusal,
            };
        }
        tokio::time::sleep(PASS_TICK).await;
    }
    PassEnd::Completed
}

/// Whether a session other than the gate's can take the gate now.
async fn gate_is_free(pool: &sql::TestPool) -> bool {
    sql::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(advisory_key_reaper())
        .fetch_one(pool)
        .await
        .expect("try the gate from another session")
}

#[test]
fn the_idle_bound_is_the_sum_of_its_terms() {
    let bounds = default_unit_bounds();
    assert_eq!(bounds.leaf_creation, Duration::from_secs(38));
    assert_eq!(bounds.detach_statement, Duration::from_secs(15));
    let timing = GateTiming {
        keepalive_interval: GATE_KEEPALIVE_INTERVAL,
        keepalive_bound: GATE_KEEPALIVE_INTERVAL,
        unit_bounds: bounds,
        margin: GATE_IDLE_MARGIN,
        slack: GATE_CLIENT_SLACK,
        check_interval: Duration::from_secs(30),
    };
    // K + 2E + U + M + S = 5 + 10 + 38 + 5 + 1.
    assert_eq!(timing.idle_bound(), Duration::from_secs(59));
    assert_eq!(timing.report_after(), Duration::from_secs(89));
    assert_eq!(short_timing().idle_bound(), Duration::from_millis(1300));
}

#[test]
fn the_longest_unit_is_the_longest_of_each_class() {
    let short = Duration::from_secs(1);
    let long = Duration::from_secs(40);
    let all_short = PassUnitBounds {
        worker_parent_work: short,
        caller_work: short,
        leaf_creation: short,
        detach_statement: short,
    };
    let each_long = [
        PassUnitBounds {
            worker_parent_work: long,
            ..all_short
        },
        PassUnitBounds {
            caller_work: long,
            ..all_short
        },
        PassUnitBounds {
            leaf_creation: long,
            ..all_short
        },
        PassUnitBounds {
            detach_statement: long,
            ..all_short
        },
    ];
    for bounds in each_long {
        assert_eq!(bounds.longest(), long, "{bounds:?}");
    }
}

#[tokio::test]
async fn the_timing_of_a_pool_takes_the_unit_bounds_of_the_pool() {
    let lazy = sql::TestPoolOptions::new().connect_lazy(&crate::test_support::server_url());
    let pool = crate::broker::pools::session_core_pool_for_test_url(lazy.url(), 2);
    let timing = GateTiming::of_pool(&pool, Duration::from_secs(1));
    let unit = pool.worker_parent_work_bound();
    assert_eq!(timing.keepalive_bound, unit.min(GATE_KEEPALIVE_INTERVAL));
    assert_eq!(
        timing.unit_bounds,
        PassUnitBounds {
            worker_parent_work: unit,
            caller_work: pool.caller_work_bound(),
            leaf_creation: pool.leaf_creation_bound(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS),
            detach_statement: detach_statement_bound(),
        },
    );
    pool.close();
}

#[tokio::test]
async fn the_fence_admits_a_unit_only_when_its_own_bound_fits_the_lease() {
    let bounds = PassUnitBounds {
        worker_parent_work: Duration::from_secs(5),
        caller_work: Duration::from_secs(5),
        leaf_creation: Duration::from_secs(38),
        detach_statement: Duration::from_secs(15),
    };
    let lease = GateLease::held_until(Instant::now() + Duration::from_secs(20), bounds);
    assert_eq!(lease.admit(PassUnit::WorkerParentWork), Ok(()));
    assert_eq!(lease.admit(PassUnit::CallerWork), Ok(()));
    assert_eq!(lease.admit(PassUnit::DetachStatement), Ok(()));
    assert_eq!(
        lease.admit(PassUnit::LeafCreation),
        Err(FenceRefusal::LeaseEnded),
        "a unit longer than the rest of the lease is refused",
    );
    lease.renew(Instant::now() + Duration::from_secs(60));
    assert_eq!(lease.admit(PassUnit::LeafCreation), Ok(()));
}

#[tokio::test]
async fn a_lost_lease_admits_no_unit_and_stays_lost() {
    let lease = GateLease::held_until(
        Instant::now() + Duration::from_secs(60),
        default_unit_bounds(),
    );
    lease.lose(closed_keepalive());
    assert_eq!(
        lease.admit(PassUnit::WorkerParentWork),
        Err(FenceRefusal::KeepaliveFailed),
    );
    lease.renew(Instant::now() + Duration::from_secs(60));
    assert_eq!(
        lease.admit(PassUnit::WorkerParentWork),
        Err(FenceRefusal::KeepaliveFailed),
        "a reply after a loss does not renew the lease",
    );
    assert!(matches!(
        lease.outcome(PassEnd::Completed),
        Err(GateLoss::KeepaliveFailed(_)),
    ));
}

#[tokio::test]
async fn a_held_lease_ends_its_pass_by_how_the_pass_ended() {
    let lease = GateLease::held_until(
        Instant::now() + Duration::from_secs(60),
        default_unit_bounds(),
    );
    assert!(matches!(lease.outcome(PassEnd::Completed), Ok(())));
    let stopped = PassEnd::StoppedAt {
        place: PassPlace::Step(RecoveryStep::PendingExpiry),
        refusal: FenceRefusal::LeaseEnded,
    };
    assert!(matches!(lease.outcome(stopped), Err(GateLoss::LeaseEnded)));
}

#[test]
fn a_long_pass_is_reported_once() {
    let bound = Duration::from_secs(10);
    let report = LongPassReport::NotReported;
    let (report, event) = report.after_keepalive(Duration::from_secs(9), bound);
    assert_eq!(
        (report, event),
        (LongPassReport::NotReported, LongPassEvent::Nothing),
    );
    let (report, event) = report.after_keepalive(bound, bound);
    assert_eq!(
        (report, event),
        (LongPassReport::Reported, LongPassEvent::PastBound),
    );
    let (report, event) = report.after_keepalive(Duration::from_secs(20), bound);
    assert_eq!(
        (report, event),
        (LongPassReport::Reported, LongPassEvent::Nothing),
    );
}

#[tokio::test]
async fn a_busy_run_is_reported_once_past_its_bound_and_once_when_it_ends() {
    let bound = Duration::from_secs(10);
    let start = Instant::now();
    let at = |seconds: u64| start + Duration::from_secs(seconds);
    let (run, event) = BusyRun::Free.after_interval(IntervalGate::Busy, at(0), bound);
    assert_eq!(event, BusyEvent::Nothing);
    let (run, event) = run.after_interval(IntervalGate::Busy, at(9), bound);
    assert_eq!(event, BusyEvent::Nothing);
    let (run, event) = run.after_interval(IntervalGate::Busy, at(10), bound);
    assert_eq!(event, BusyEvent::PastBound { busy_for: bound });
    let (run, event) = run.after_interval(IntervalGate::Busy, at(20), bound);
    assert_eq!(event, BusyEvent::Nothing, "a run is reported once");
    let (run, event) = run.after_interval(IntervalGate::NotTried, at(25), bound);
    assert_eq!(event, BusyEvent::Nothing);
    let (run, event) = run.after_interval(IntervalGate::Ran, at(30), bound);
    assert_eq!(
        event,
        BusyEvent::FreeAgain {
            busy_for: Duration::from_secs(30),
        },
        "an interval that was not tried does not end the run",
    );
    assert_eq!(run, BusyRun::Free);
}

#[tokio::test]
async fn a_short_busy_run_reports_nothing() {
    let bound = Duration::from_secs(10);
    let start = Instant::now();
    let (run, event) = BusyRun::Free.after_interval(IntervalGate::Ran, start, bound);
    assert_eq!((run, event), (BusyRun::Free, BusyEvent::Nothing));
    let (run, _event) = run.after_interval(IntervalGate::Busy, start, bound);
    let (run, event) =
        run.after_interval(IntervalGate::Busy, start + Duration::from_secs(5), bound);
    assert_eq!(event, BusyEvent::Nothing);
    let (run, event) = run.after_interval(IntervalGate::Ran, start + Duration::from_secs(6), bound);
    assert_eq!((run, event), (BusyRun::Free, BusyEvent::Nothing));
}

/// A pass that runs past the idle bound of its gate keeps the gate: the
/// keeper's keep-alives keep the gate transaction from being idle for the
/// bound, and renew the lease, so every unit is admitted.
#[tokio::test]
async fn a_held_gate_is_kept_alive_past_its_idle_bound() {
    let pool = crate::test_support::migrated_pool().await;
    let core = crate::broker::pools::session_core_pool_for_test_url(pool.url(), 2);
    let timing = short_timing();
    let pass_length = timing.idle_bound().saturating_mul(2);
    let probe = &pool;
    let gated = run_under_gate(
        &core,
        StatementLog::Off,
        advisory_key_reaper(),
        timing,
        move |lease| async move {
            let end = ticking_pass(&lease, pass_length).await;
            assert!(
                !gate_is_free(probe).await,
                "the gate is held during the pass"
            );
            end
        },
    )
    .await;
    assert!(matches!(gated, GatedPass::Held), "{gated:?}");
    assert!(gate_is_free(&pool).await, "the commit released the gate");
    core.close();
}

/// A keep-alive that fails marks the lease lost: the pass stops at its next
/// unit, and the gate transaction is discarded.
#[tokio::test]
async fn a_failed_keepalive_loses_the_gate_and_stops_the_pass() {
    let pool = crate::test_support::migrated_pool().await;
    let core = crate::broker::pools::session_core_pool_for_test_url(pool.url(), 2);
    let probe = &pool;
    let gated = run_under_gate(
        &core,
        StatementLog::Off,
        advisory_key_reaper(),
        short_timing(),
        move |lease| async move {
            let ended: bool = sql::query_scalar(
                "SELECT pg_terminate_backend(pid) FROM pg_locks
                 WHERE locktype = 'advisory' AND granted
                   AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
            )
            .fetch_one(probe)
            .await
            .expect("end the session of the gate");
            assert!(ended, "setup: the session of the gate ends");
            ticking_pass(&lease, LOSS_WAIT_BOUND).await
        },
    )
    .await;
    assert!(
        matches!(
            gated,
            GatedPass::Lost {
                loss: GateLoss::KeepaliveFailed(_),
                end: PassEnd::StoppedAt {
                    refusal: FenceRefusal::KeepaliveFailed,
                    ..
                },
            },
        ),
        "{gated:?}",
    );
    core.close();
}

/// A pass that holds the gate past `T + I` is reported once, at WARN, by its
/// own keeper, with the place of the pass.
#[tokio::test]
async fn a_long_pass_logs_one_warning_from_its_holder() {
    let pool = crate::test_support::migrated_pool().await;
    let core = crate::broker::pools::session_core_pool_for_test_url(pool.url(), 2);
    let timing = short_timing();
    let pass_length = timing.report_after().saturating_mul(2);
    let capture = LogCapture::new();
    let _default = capture.set_default();
    let gated = run_under_gate(
        &core,
        StatementLog::Off,
        advisory_key_reaper(),
        timing,
        move |lease| async move { ticking_pass(&lease, pass_length).await },
    )
    .await;
    assert!(matches!(gated, GatedPass::Held), "{gated:?}");
    let warnings: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.level == tracing::Level::WARN)
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0]
            .message
            .contains("has held the cluster-wide reaper gate"),
        "{warnings:?}",
    );
    assert_eq!(warnings[0].field("place"), Some("step pending_expiry"));
    core.close();
}

/// A holder that sends nothing after it took the gate (a stopped process)
/// keeps the gate only for the idle bound that its try-lock set: the server
/// ends its session, and a peer takes the gate within the bound and the
/// slack of one retry.
#[tokio::test]
async fn the_server_ends_a_silent_holder_and_a_peer_takes_the_gate() {
    let pool = crate::test_support::migrated_pool().await;
    let holder_pool = crate::broker::pools::session_core_pool_for_test_url(pool.url(), 2);
    let deadline = holder_pool.worker_parent_work_deadline();
    let mut connection = holder_pool
        .checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .expect("check out the holder's connection");
    let mut holder = connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await
        .expect("begin the holder's gate transaction");
    let taken = try_gate_lock(
        &mut holder,
        StatementLog::Off,
        advisory_key_reaper(),
        SILENT_HOLDER_IDLE_BOUND,
        deadline,
    )
    .await
    .expect("take the gate");
    assert!(taken, "setup: the holder takes the gate");
    let silent_since = Instant::now();

    let peer = crate::broker::pools::session_core_pool_for_test_url(pool.url(), 2);
    let mut busy_tries: u32 = 0;
    let taken_after = loop {
        let gated = run_under_gate(
            &peer,
            StatementLog::Off,
            advisory_key_reaper(),
            short_timing(),
            |_lease| async { PassEnd::Completed },
        )
        .await;
        match gated {
            GatedPass::Busy => busy_tries += 1,
            GatedPass::Held => break silent_since.elapsed(),
            other => panic!("the peer's try ended with {other:?}"),
        }
        assert!(
            silent_since.elapsed() < SILENT_HOLDER_IDLE_BOUND + PEER_TAKE_SLACK,
            "the gate of the silent holder is still held after {:?}",
            silent_since.elapsed(),
        );
        tokio::time::sleep(PEER_RETRY_INTERVAL).await;
    };
    assert!(busy_tries > 0, "the peer found the gate busy first");
    assert!(
        taken_after >= SILENT_HOLDER_IDLE_BOUND,
        "the peer took the gate after {taken_after:?}, before the idle bound",
    );
    let commit = holder
        .commit(holder_pool.worker_parent_work_deadline())
        .await;
    assert!(commit.is_err(), "the server ended the holder's session");
    drop(connection);
    holder_pool.close();
    peer.close();
}
