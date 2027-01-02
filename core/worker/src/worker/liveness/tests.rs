use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::worker::runner_beats::suspend::{
    BootInstant, ClockReading, SuspendWatch, WatchClockReader, WatchClocks,
};
use crate::worker::runner_beats::{
    test_beat_pool, ChildKillOutcome, FnChildKillHook, FnLeaseSink, FnSelfStopHook, SelfStopReason,
    SelfStopTrigger, WorkerBeatRuntime, WorkerBeatRuntimeConfig,
};
use perennial_core_db::db::{
    parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
    CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol, WorkDeadline,
};
use perennial_core_model::core::config::recovery::RecoveryConfig;
use perennial_core_model::core::declarations::ClusterSettingsDeclaration;
use perennial_core_model::core::defaults::{
    DEFAULT_BEAT_INTERVAL_MICROS, DEFAULT_SELF_STOP_AFTER_MICROS,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::migrations::{
    expected_schema_version, BASELINE_MIGRATION_VERSION, BASELINE_MIN_COMPATIBLE_VERSION,
};
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, WorkerRegistration, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use perennial_core_store::test_support::registries::registration_on;
use perennial_core_store::test_support::{LogCapture, TestDatabase};

/// What a beat reads of the baseline schema chain.
const BASELINE_SCHEMA_READ: SchemaRead = SchemaRead {
    newest_version: BASELINE_MIGRATION_VERSION,
    newest_minimum: BASELINE_MIN_COMPATIBLE_VERSION,
};

fn registration_request(name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: std::process::id() as i32,
            hostname: "liveness-test-host".to_owned(),
            process_name: name.to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![],
        error_codes: vec![],
        queues: vec![],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 7,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

fn main_pool_for(url: &str) -> CorePool {
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env)
        .expect("valid test url")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let plan = PoolPlan {
        role: PoolRole::WorkerProfile,
        sizing: PoolSizing::new(2, Reserve::NoReserve).expect("valid pool sizing"),
        checkout_wait: Duration::from_secs(5),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

#[test]
fn timing_validation_and_death_span_formula() {
    let default = WorkerLivenessTiming::default();
    assert_eq!(default.beat_interval, Duration::from_secs(30));
    assert_eq!(default.self_stop_after, Duration::from_secs(120));
    assert_eq!(default.child_kill_wait, Duration::from_secs(5));
    assert_eq!(default.liveness_margin, Duration::from_secs(30));
    assert_eq!(default.death_span(), Duration::from_secs(185));

    let from_cfg = WorkerLivenessTiming::from_recovery_config(&RecoveryConfig::default())
        .expect("default RecoveryConfig produces valid timing");
    assert_eq!(from_cfg, default);

    assert_eq!(
        WorkerLivenessTiming::with_default_kill_wait(
            Duration::ZERO,
            Duration::from_secs(10),
            Duration::from_secs(1),
        ),
        Err(LivenessTimingError::ZeroBeatInterval)
    );
    assert_eq!(
        WorkerLivenessTiming::with_default_kill_wait(
            Duration::from_secs(10),
            Duration::from_secs(10),
            Duration::from_secs(1),
        ),
        Err(LivenessTimingError::SelfStopNotAboveBeatInterval {
            self_stop_after: Duration::from_secs(10),
            beat_interval: Duration::from_secs(10),
        })
    );
    assert_eq!(
        WorkerLivenessTiming::with_default_kill_wait(
            Duration::from_secs(1),
            Duration::from_secs(10),
            Duration::ZERO,
        ),
        Err(LivenessTimingError::ZeroLivenessMargin)
    );
    assert_eq!(
        WorkerLivenessTiming::new(
            Duration::from_secs(1),
            Duration::from_secs(10),
            Duration::from_secs(1),
            Duration::ZERO,
        ),
        Err(LivenessTimingError::ZeroChildKillWait)
    );
}

#[test]
fn compute_seat_occupant_lease_tracks_remaining_monotonic_budget() {
    let sent = Instant::now();
    let self_stop = Duration::from_secs(120);

    assert_eq!(
        compute_seat_occupant_lease(sent, sent, self_stop),
        Some(Duration::from_secs(120))
    );
    assert_eq!(
        compute_seat_occupant_lease(sent + Duration::from_secs(45), sent, self_stop),
        Some(Duration::from_secs(75))
    );
    assert_eq!(
        compute_seat_occupant_lease(sent + Duration::from_secs(120), sent, self_stop),
        Some(Duration::ZERO)
    );
    assert_eq!(
        compute_seat_occupant_lease(sent + Duration::from_millis(120_001), sent, self_stop),
        None
    );

    let wire = seat_occupant_run_lease_micros(sent + Duration::from_secs(10), sent, self_stop);
    assert_eq!(wire.get(), 110_000_000);
    let expired = seat_occupant_run_lease_micros(sent + Duration::from_secs(125), sent, self_stop);
    assert_eq!(expired.get(), 0);
}

#[test]
fn liveness_state_counter_is_strictly_monotonic_and_gate_closes_on_drain_or_death() {
    let drain_token = CancellationToken::new();
    let state = LivenessState::new(drain_token.clone());
    let gate = state.gate();

    assert!(gate.is_claim_allowed());
    assert_eq!(state.current_beat_count(), 0);
    assert_eq!(state.next_beat_count(), 1);
    assert_eq!(state.next_beat_count(), 2);
    assert_eq!(gate.next_beat_count(), 3);
    assert_eq!(state.current_beat_count(), 3);

    let requested_at = Utc::now();
    assert!(state.mark_drain_requested(requested_at));
    assert!(!state.mark_drain_requested(requested_at));
    assert_eq!(gate.drain_requested_at(), Some(requested_at));
    assert!(!gate.is_claim_allowed());
    assert!(drain_token.is_cancelled());

    let state2 = LivenessState::new(CancellationToken::new());
    let gate2 = state2.gate();
    assert!(gate2.is_claim_allowed());
    state2.mark_declared_dead();
    assert!(!gate2.is_claim_allowed());
    assert!(gate2.is_declared_dead());
}

#[tokio::test]
async fn register_worker_allocates_fresh_worker_id_per_start() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;

    let first = register_worker(&mut client, &registration_request("worker-a"))
        .await
        .expect("first worker registers");
    let second = register_worker(&mut client, &registration_request("worker-b"))
        .await
        .expect("second worker registers");

    assert!(second.worker_id > first.worker_id);

    let beat_counts: Vec<i64> = client
        .query(
            "SELECT beat_count FROM perennial.perennial_workers WHERE worker_id = ANY($1) ORDER BY worker_id",
            &[&vec![first.worker_id, second.worker_id]],
        )
        .await
        .expect("read worker rows")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(beat_counts, vec![0, 0]);
}

#[tokio::test]
async fn write_worker_beat_updates_counter_returns_drain_and_detects_declared_dead() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("beat-direct"))
        .await
        .expect("register worker");

    let beat_pool = test_beat_pool(db.url());
    let deadline = WorkDeadline::runner_beat(Duration::from_secs(5));

    let own = registration_on(&client, ids.worker_id).await;
    let first = write_worker_beat(&beat_pool, StatementLog::Off, own, 1, deadline)
        .await
        .expect("beat 1");
    assert_eq!(
        first,
        BeatOutcome::Alive {
            drain_requested_at: None,
            schema: BASELINE_SCHEMA_READ,
        }
    );

    let second = write_worker_beat(&beat_pool, StatementLog::Off, own, 2, deadline)
        .await
        .expect("beat 2");
    assert_eq!(
        second,
        BeatOutcome::Alive {
            drain_requested_at: None,
            schema: BASELINE_SCHEMA_READ,
        }
    );

    let stored_count: i64 = client
        .query_one(
            "SELECT beat_count FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("query beat_count")
        .get(0);
    assert_eq!(stored_count, 2);

    // Operator requests drain without touching indexed columns.
    let drain_cmd_id = uuid::Uuid::new_v4();
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET drain_requested_at = perennial.perennial_now(), drain_command_id = $2 \
             WHERE worker_id = $1",
            &[&ids.worker_id, &drain_cmd_id],
        )
        .await
        .expect("set drain_requested_at");

    let third = write_worker_beat(&beat_pool, StatementLog::Off, own, 3, deadline)
        .await
        .expect("beat 3 observes drain");
    assert!(matches!(
        third,
        BeatOutcome::Alive {
            drain_requested_at: Some(_),
            ..
        }
    ));

    // Reaper marks worker dead: next beat returns DeclaredDead (0 rows).
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("declare worker dead");

    let fourth = write_worker_beat(&beat_pool, StatementLog::Off, own, 4, deadline)
        .await
        .expect("beat 4 sees 0 rows");
    assert_eq!(fourth, BeatOutcome::DeclaredDead);
}

#[tokio::test]
async fn beat_runtime_advances_beats_emits_leases_and_triggers_drain_token() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("runtime-healthy"))
        .await
        .expect("register worker");

    let beat_pool = Arc::new(test_beat_pool(db.url()));
    let drain_token = CancellationToken::new();
    let liveness = LivenessState::new(drain_token.clone());

    let leases: Arc<Mutex<Vec<Option<Duration>>>> = Arc::new(Mutex::new(Vec::new()));
    let leases_clone = Arc::clone(&leases);
    let self_stopped = Arc::new(AtomicBool::new(false));
    let self_stopped_clone = Arc::clone(&self_stopped);

    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(80),
        Duration::from_millis(2_000),
        Duration::from_millis(200),
        Duration::from_millis(100),
    )
    .expect("valid timing");

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(move |lease| {
                leases_clone.lock().unwrap().push(lease);
            })),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::AllExited {
                    killed: 0,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |_| {
                self_stopped_clone.store(true, Ordering::Release);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");

    let gate = runtime.gate();

    // Wait for at least 3 leases. The count in the database is no sign of them: a
    // beat with no answer within its interval (80 ms) gives no lease, and its
    // number is used up.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let count: i64 = client
            .query_one(
                "SELECT beat_count FROM perennial.perennial_workers WHERE worker_id = $1",
                &[&ids.worker_id],
            )
            .await
            .expect("read beat_count")
            .get(0);
        let recorded = leases.lock().unwrap().len();
        if count >= 3 && recorded >= 3 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "beats did not advance in time: beat count {count}, {recorded} lease(s)"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    assert!(gate.is_claim_allowed());
    {
        let recorded = leases.lock().unwrap();
        for lease in recorded.iter() {
            let remaining = lease.expect("healthy beat emits Some(lease)");
            assert!(remaining <= timing.self_stop_after);
        }
    }

    // Trigger operator drain on perennial_workers and verify drain_token + gate close.
    let drain_cmd_id = uuid::Uuid::new_v4();
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET drain_requested_at = perennial.perennial_now(), drain_command_id = $2 \
             WHERE worker_id = $1",
            &[&ids.worker_id, &drain_cmd_id],
        )
        .await
        .expect("request worker drain");

    tokio::time::timeout(Duration::from_secs(3), drain_token.cancelled())
        .await
        .expect("drain_token cancels on next beat");
    assert!(!gate.is_claim_allowed());
    assert!(gate.drain_requested_at().is_some());
    assert!(
        !self_stopped.load(Ordering::Acquire),
        "drain request must not trigger fail-closed self-stop"
    );

    runtime.stop();
}

#[tokio::test]
async fn watchdog_self_stops_when_beats_blocked_while_main_pool_remains_healthy() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("runtime-blocked"))
        .await
        .expect("register worker");

    let beat_pool = Arc::new(test_beat_pool(db.url()));
    let main_pool = main_pool_for(db.url());
    let liveness = LivenessState::new(CancellationToken::new());

    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(80),
        Duration::from_millis(500),
        Duration::from_millis(250),
        Duration::from_millis(120),
    )
    .expect("valid timing");
    let death_span = timing.death_span();
    assert_eq!(death_span, Duration::from_millis(950));

    let kill_calls = Arc::new(AtomicUsize::new(0));
    let kill_calls_clone = Arc::clone(&kill_calls);
    let kill_wait_seen = Arc::new(Mutex::new(None));
    let kill_wait_clone = Arc::clone(&kill_wait_seen);
    let (stop_tx, stop_rx) = mpsc::sync_channel::<(SelfStopTrigger, usize)>(1);
    let kill_calls_for_stop = Arc::clone(&kill_calls);

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(20),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                move |_reason: &SelfStopReason, kill_wait: Duration| {
                    kill_calls_clone.fetch_add(1, Ordering::AcqRel);
                    *kill_wait_clone.lock().unwrap() = Some(kill_wait);
                    ChildKillOutcome::AllExited { killed: 2 }
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let kills_before_stop = kill_calls_for_stop.load(Ordering::Acquire);
                let _ = stop_tx.try_send((trigger, kills_before_stop));
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");

    let gate = runtime.gate();

    // Wait for first committed beat.
    let wait_first = Instant::now() + Duration::from_secs(5);
    while liveness.current_beat_count() < 1 {
        assert!(Instant::now() < wait_first, "first beat did not commit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Block all beat updates on perennial_workers using an exclusive table lock
    // in a separate transaction while keeping the main pool healthy.
    let mut blocker = db.connect().await;
    let blocker_tx = blocker.transaction().await.expect("start lock tx");
    blocker_tx
        .execute(
            "LOCK TABLE perennial.perennial_workers IN EXCLUSIVE MODE",
            &[],
        )
        .await
        .expect("acquire exclusive lock on perennial_workers");

    // Verify main pool remains completely healthy while beats are blocked.
    let ping_stmt =
        perennial_core_db::db::TypedStatement::new("main_pool_ping", "SELECT 1::int4 AS ok", &[]);
    let ping_bound = ping_stmt.bind().finish();
    let ping_rows = main_pool
        .query(
            CheckoutClass::Batch,
            &ping_bound,
            WorkDeadline::caller_work(Duration::from_secs(5)),
        )
        .await
        .expect("main pool stays healthy while perennial_workers is locked");
    assert_eq!(ping_rows.len(), 1);

    // Wait for the monotonic watchdog to fire self-stop.
    let (trigger, kills_before_stop) = tokio::task::spawn_blocking(move || {
        stop_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("watchdog must fire self-stop")
    })
    .await
    .expect("recv task joins");

    // Release lock immediately so pool cleanup finishes promptly.
    blocker_tx.rollback().await.expect("release table lock");

    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert_eq!(trigger.exit_code, 5);
    assert!(
        matches!(trigger.reason, SelfStopReason::BeatSilenceElapsed { .. }),
        "expected BeatSilenceElapsed, got {:?}",
        trigger.reason
    );
    assert!(
        trigger.elapsed_since_last_beat >= timing.self_stop_after,
        "self-stop fired too early: {:?}",
        trigger.elapsed_since_last_beat
    );
    assert!(
        trigger.elapsed_since_last_beat < death_span,
        "self-stop must fire strictly before death_span ({death_span:?}), got {:?}",
        trigger.elapsed_since_last_beat
    );
    assert!(!gate.is_claim_allowed(), "claim gate must be closed");
    assert_eq!(
        kills_before_stop, 1,
        "ChildKillHook must run before SelfStopHook"
    );
    assert_eq!(
        *kill_wait_seen.lock().unwrap(),
        Some(timing.child_kill_wait)
    );
    assert_eq!(
        trigger.child_kill_outcome,
        ChildKillOutcome::AllExited { killed: 2 }
    );

    // Main pool is STILL healthy after claim gate closes!
    let ping_rows_after = main_pool
        .query(
            CheckoutClass::Batch,
            &ping_bound,
            WorkDeadline::caller_work(Duration::from_secs(5)),
        )
        .await
        .expect("main pool stays healthy after self-stop");
    assert_eq!(ping_rows_after.len(), 1);

    runtime.stop();
}

/// An idle worker sends this for each beat: one statement and no other.
#[tokio::test]
async fn a_beat_is_one_statement() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("beat-count"))
        .await
        .expect("register worker");
    let own = registration_on(&client, ids.worker_id).await;
    let beat_pool = test_beat_pool(db.url());
    let deadline = WorkDeadline::runner_beat(Duration::from_secs(5));
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let beat = write_worker_beat(&beat_pool, StatementLog::Info, own, 1, deadline).await;
        assert!(matches!(beat, Ok(BeatOutcome::Alive { .. })), "{beat:?}");
    }
    let events = capture.events();
    let sent: Vec<&str> = events
        .iter()
        .filter_map(|event| event.field("statement"))
        .collect();
    assert_eq!(sent, ["write_worker_beat"]);
}

/// A failover lost the registration of a worker, and the new primary gave its number to
/// another process. The first beat of the worker changes nothing in the row of the other
/// one, and stops its own worker as a declared death does.
#[tokio::test]
async fn the_beat_of_a_lost_registration_stops_its_worker_and_leaves_the_other_one_alive() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("the-other-process"))
        .await
        .expect("register worker");
    let other = registration_on(&client, ids.worker_id).await;
    let lost = WorkerRegistration {
        booted_at: other.booted_at - Duration::from_micros(1),
        ..other
    };
    let (stop_tx, stop_rx) = mpsc::sync_channel::<SelfStopTrigger>(1);
    let liveness = LivenessState::new(CancellationToken::new());
    let timing = WorkerLivenessTiming::new(
        Duration::from_micros(DEFAULT_BEAT_INTERVAL_MICROS),
        Duration::from_micros(DEFAULT_SELF_STOP_AFTER_MICROS),
        Duration::from_secs(5),
        Duration::from_millis(100),
    )
    .expect("valid timing");
    let runtime = WorkerBeatRuntime::start(
        Arc::new(test_beat_pool(db.url())),
        liveness,
        WorkerBeatRuntimeConfig {
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let _first = stop_tx.try_send(trigger);
            })),
            ..WorkerBeatRuntimeConfig::production(
                lost,
                timing,
                StatementLog::Off,
                perennial_core_model::process_exit::ProcessExit::Standard,
            )
        },
    )
    .expect("start beat runtime");
    runtime.trigger_beat_now();

    let wait = move || stop_rx.recv_timeout(Duration::from_secs(5));
    let trigger = tokio::task::spawn_blocking(wait)
        .await
        .expect("the wait ends")
        .expect("the worker stops itself");

    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    let worker_id = other.worker_id;
    assert_eq!(trigger.reason, SelfStopReason::DeclaredDead { worker_id });
    assert!(!runtime.gate().is_claim_allowed());
    let untouched: bool = client
        .query_one(
            "SELECT beat_count = 0 AND dead_at IS NULL AND stopped_at IS NULL \
             FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("the row of the other process")
        .get(0);
    assert!(untouched);
    let deadline = WorkDeadline::runner_beat(Duration::from_secs(5));
    let beat = write_worker_beat(
        &test_beat_pool(db.url()),
        StatementLog::Off,
        other,
        1,
        deadline,
    )
    .await;
    assert!(matches!(beat, Ok(BeatOutcome::Alive { .. })), "{beat:?}");
    runtime.stop();
}

#[tokio::test]
async fn beat_runtime_self_stops_immediately_when_declared_dead_by_reaper() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("runtime-declared-dead"))
        .await
        .expect("register worker");

    let beat_pool = Arc::new(test_beat_pool(db.url()));
    let liveness = LivenessState::new(CancellationToken::new());
    let (stop_tx, stop_rx) = mpsc::sync_channel::<SelfStopTrigger>(1);

    // The interval is the time limit of one beat too. A beat past it is cancelled, and the
    // next beat waits for that cancel, so a short interval makes this test wait on a loaded
    // machine. The beat that finds the death is the one that the test asks for.
    let timing = WorkerLivenessTiming::new(
        Duration::from_micros(DEFAULT_BEAT_INTERVAL_MICROS),
        Duration::from_micros(DEFAULT_SELF_STOP_AFTER_MICROS),
        Duration::from_secs(5),
        Duration::from_millis(100),
    )
    .expect("valid timing");

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::ExitNotSeen {
                    killed: 1,
                    not_seen: 1,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let _ = stop_tx.try_send(trigger);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");

    let gate = runtime.gate();

    let wait_first = Instant::now() + Duration::from_secs(5);
    while liveness.current_beat_count() < 1 {
        assert!(Instant::now() < wait_first, "first beat did not commit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Reaper marks this worker dead.
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("set dead_at");
    runtime.trigger_beat_now();

    let trigger = tokio::task::spawn_blocking(move || {
        stop_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("watchdog triggers DeclaredDead")
    })
    .await
    .expect("recv task joins");

    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert_eq!(
        trigger.reason,
        SelfStopReason::DeclaredDead {
            worker_id: ids.worker_id
        }
    );
    assert_eq!(
        trigger.child_kill_outcome,
        ChildKillOutcome::ExitNotSeen {
            killed: 1,
            not_seen: 1,
        }
    );
    assert!(!gate.is_claim_allowed());
    assert!(gate.is_declared_dead());

    runtime.stop();
}

/// A held end store at its bound asks the worker to stop: the watchdog
/// reads the request at its next tick, closes the claim gate, kills the
/// children and stops the worker with exit 5, naming the end path cause.
/// The beats cannot land (no server), but `self_stop_after` is far: the
/// stop comes from the end path.
#[tokio::test]
async fn an_end_path_stop_request_stops_the_worker_by_the_liveness_rule_with_exit_5() {
    const NO_SERVER_URL: &str = "postgresql://perennial@127.0.0.1:1/perennial";
    const STOP_SEEN_WITHIN: Duration = Duration::from_secs(5);
    let beat_pool = Arc::new(test_beat_pool(NO_SERVER_URL));
    let liveness = LivenessState::new(CancellationToken::new());
    let (stop_tx, stop_rx) = mpsc::sync_channel::<SelfStopTrigger>(1);
    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(80),
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_millis(100),
    )
    .expect("valid timing");
    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: WorkerRegistration {
                worker_id: 1,
                booted_at: chrono::DateTime::UNIX_EPOCH,
            },
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::AllExited {
                    killed: 1,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let _ = stop_tx.try_send(trigger);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let ends = crate::worker::held_ends::test_held_ends_bounded(
        std::num::NonZeroUsize::MIN,
        perennial_core_model::core::config::ByteSize::from_bytes(8),
        runtime.gate(),
    );
    let first = ends.hold(
        EndSubject::TaskRun(uuid::Uuid::new_v4()),
        perennial_core_model::core::config::ByteSize::from_bytes(8),
    );
    let _kept = first.keep_for_resend().expect("the first end fits");
    let subject = EndSubject::TaskRun(uuid::Uuid::new_v4());
    let second = ends.hold(
        subject,
        perennial_core_model::core::config::ByteSize::from_bytes(8),
    );
    let refused = second
        .keep_for_resend()
        .expect_err("the second end passes the byte bound");

    let trigger = tokio::task::spawn_blocking(move || {
        stop_rx
            .recv_timeout(STOP_SEEN_WITHIN)
            .expect("the watchdog stops the worker for the end path")
    })
    .await
    .expect("recv task joins");

    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert_eq!(
        trigger.reason,
        SelfStopReason::EndPath(refused.stop_of(subject))
    );
    assert_eq!(
        trigger.child_kill_outcome,
        ChildKillOutcome::AllExited { killed: 1 }
    );
    assert!(!runtime.gate().is_claim_allowed());
    runtime.stop();
}

#[tokio::test]
async fn watchdog_self_stops_on_host_suspend_jump() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("runtime-suspend"))
        .await
        .expect("register worker");

    let beat_pool = Arc::new(test_beat_pool(db.url()));
    let liveness = LivenessState::new(CancellationToken::new());
    let (stop_tx, stop_rx) = mpsc::sync_channel::<SelfStopTrigger>(1);

    let timing = WorkerLivenessTiming::new(
        Duration::from_secs(10),
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_millis(100),
    )
    .expect("valid timing");

    struct TriggerableSuspendClocks {
        origin: Instant,
        suspended_ns: Arc<AtomicU64>,
    }

    impl WatchClockReader for TriggerableSuspendClocks {
        fn read(&mut self) -> ClockReading {
            let monotonic = Instant::now();
            let extra = Duration::from_nanos(self.suspended_ns.load(Ordering::Acquire));
            ClockReading::Read(WatchClocks {
                monotonic,
                boot: BootInstant::after_boot(
                    monotonic.saturating_duration_since(self.origin) + extra,
                ),
            })
        }
    }

    let suspended_ns = Arc::new(AtomicU64::new(0));
    let clocks = TriggerableSuspendClocks {
        origin: Instant::now(),
        suspended_ns: Arc::clone(&suspended_ns),
    };
    let suspend_watch = SuspendWatch::from_reader(Box::new(clocks), Duration::from_millis(25));

    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                |_reason: &SelfStopReason, _wait: Duration| ChildKillOutcome::AllExited {
                    killed: 0,
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let _ = stop_tx.try_send(trigger);
            })),
            suspend_watch: Some(suspend_watch),
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");

    let gate = runtime.gate();

    let wait_first = Instant::now() + Duration::from_secs(5);
    while liveness.current_beat_count() < 1 {
        assert!(Instant::now() < wait_first, "first beat did not commit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Simulate a 40-second kernel suspend jump (> 30s self_stop_after).
    suspended_ns.store(
        u64::try_from(Duration::from_secs(40).as_nanos()).expect("fits u64"),
        Ordering::Release,
    );

    let trigger = tokio::task::spawn_blocking(move || {
        stop_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("watchdog triggers HostSuspendElapsed")
    })
    .await
    .expect("recv task joins");

    assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    assert!(
        matches!(trigger.reason, SelfStopReason::HostSuspendElapsed { .. }),
        "expected HostSuspendElapsed, got {:?}",
        trigger.reason
    );
    assert!(!gate.is_claim_allowed());

    runtime.stop();
}

/// The beat reads the newest version and the highest minimum of the chain
/// in the statement that writes the beat, and the worker row records the
/// schema version of its build at registration.
#[tokio::test]
async fn a_beat_reads_the_schema_maxima_and_the_worker_records_its_schema_version() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("beat-schema-read"))
        .await
        .expect("register worker");
    let recorded: i64 = client
        .query_one(
            "SELECT schema_version FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("read the schema version of the worker")
        .get(0);
    assert_eq!(recorded, expected_schema_version());

    let (compatible, breaking) = (expected_schema_version() + 1, expected_schema_version() + 2);
    client
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'compatible later', now(), '\\x00'::bytea, 0, 1), \
                    ($2, 'breaking later', now(), '\\x01'::bytea, 0, $2)",
            &[&compatible, &breaking],
        )
        .await
        .expect("record two later versions");
    let beat_pool = test_beat_pool(db.url());
    let deadline = WorkDeadline::runner_beat(Duration::from_secs(5));
    let own = registration_on(&client, ids.worker_id).await;
    let beat = write_worker_beat(&beat_pool, StatementLog::Off, own, 1, deadline)
        .await
        .expect("beat 1");
    assert_eq!(
        beat,
        BeatOutcome::Alive {
            drain_requested_at: None,
            schema: SchemaRead {
                newest_version: breaking,
                newest_minimum: breaking,
            },
        }
    );
}

/// A pure rule: a minimum above the build's version is a stop; a minimum at
/// or below it is not, however far the newest version is above the build.
#[test]
fn a_schema_read_asks_a_stop_only_when_the_minimum_is_above_the_build() {
    let read = |newest_version, newest_minimum| SchemaRead {
        newest_version,
        newest_minimum,
    };
    assert_eq!(SchemaStop::of_read(read(1, 1), 1), None);
    assert_eq!(SchemaStop::of_read(read(9, 2), 2), None);
    assert_eq!(
        SchemaStop::of_read(read(9, 3), 2),
        Some(SchemaStop {
            newest_version: 9,
            own_version: 2,
            minimum_compatible: 3,
        })
    );
}

/// A beat that reads a minimum above the build stops the worker at once: the
/// claim gate closes, the watchdog kills the held children as on a death
/// declaration, it raises the schema stop token, and it does not call the
/// self-stop hook (serve ends with the schema refusal instead).
#[tokio::test]
async fn a_beat_that_reads_a_minimum_above_the_build_stops_the_worker_without_the_exit_hook() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("beat-schema-stop"))
        .await
        .expect("register worker");
    let beat_pool = Arc::new(test_beat_pool(db.url()));
    let liveness = LivenessState::new(CancellationToken::new());
    let (killed_tx, killed_rx) = mpsc::sync_channel::<SelfStopReason>(1);
    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_seen = Arc::clone(&hook_calls);
    let timing = WorkerLivenessTiming::new(
        Duration::from_millis(80),
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_millis(100),
    )
    .expect("valid timing");
    let runtime = WorkerBeatRuntime::start(
        beat_pool,
        liveness.clone(),
        WorkerBeatRuntimeConfig {
            registration: registration_on(&client, ids.worker_id).await,
            timing,
            watch_interval: Duration::from_millis(25),
            statement_log: StatementLog::Off,
            lease_sink: Arc::new(FnLeaseSink(|_| {})),
            child_kill_hook: Arc::new(FnChildKillHook(
                move |reason: &SelfStopReason, _wait: Duration| {
                    let _ = killed_tx.try_send(reason.clone());
                    ChildKillOutcome::AllExited { killed: 2 }
                },
            )),
            self_stop_hook: Arc::new(FnSelfStopHook(move |_trigger| {
                hook_seen.fetch_add(1, Ordering::SeqCst);
            })),
            suspend_watch: None,
            regains: crate::worker::reconnect_flush::LockRegains::new(),
        },
    )
    .expect("start beat runtime");
    let wait_first = Instant::now() + Duration::from_secs(5);
    while liveness.current_beat_count() < 1 {
        assert!(Instant::now() < wait_first, "first beat did not commit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        liveness.is_claim_allowed(),
        "the claim gate is open before the migration"
    );

    let newer = expected_schema_version() + 1;
    client
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'breaking later', now(), '\\x00'::bytea, 0, $1)",
            &[&newer],
        )
        .await
        .expect("record a breaking version");
    runtime.trigger_beat_now();

    let reason = tokio::task::spawn_blocking(move || {
        killed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the watchdog kills the held children for the schema stop")
    })
    .await
    .expect("recv task joins");
    let expected = SchemaStop {
        newest_version: newer,
        own_version: expected_schema_version(),
        minimum_compatible: newer,
    };
    assert_eq!(reason, SelfStopReason::SchemaMinimumAboveBuild(expected));
    tokio::time::timeout(
        Duration::from_secs(5),
        liveness.schema_stop_token().cancelled(),
    )
    .await
    .expect("the schema stop token is raised after the children were killed");
    assert!(!liveness.is_claim_allowed());
    assert_eq!(liveness.schema_stop(), Some(expected));
    assert_eq!(
        hook_calls.load(Ordering::SeqCst),
        0,
        "the self-stop hook does not run for a schema stop"
    );
    runtime.stop();
}

/// A worker that a reaper declared dead stops at the notice of the declaration
/// and not at its next beat, which is a minute away.
#[tokio::test]
async fn a_worker_that_is_declared_dead_stops_at_the_notice() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let ids = register_worker(&mut client, &registration_request("told-to-stop"))
        .await
        .expect("register worker");
    let timing = WorkerLivenessTiming::new(
        Duration::from_secs(60),
        Duration::from_secs(120),
        Duration::from_secs(5),
        Duration::from_millis(100),
    )
    .expect("valid timing");
    let liveness = LivenessState::new(CancellationToken::new());
    let (stop_tx, stop_rx) = mpsc::sync_channel::<SelfStopTrigger>(1);
    let runtime = WorkerBeatRuntime::start(
        Arc::new(test_beat_pool(db.url())),
        liveness,
        WorkerBeatRuntimeConfig {
            self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                let _first = stop_tx.try_send(trigger);
            })),
            ..WorkerBeatRuntimeConfig::production(
                registration_on(&client, ids.worker_id).await,
                timing,
                StatementLog::Off,
                perennial_core_model::process_exit::ProcessExit::Standard,
            )
        },
    )
    .expect("start beat runtime");
    let listener = perennial_core_store::broker::process_listener::ProcessListener::on_session_url(
        db.url(),
        perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let notice = crate::worker::death_notice::subscribe_death_notice(&listener, ids.worker_id)
        .await
        .expect("subscribe the death notice");
    let _beat_at_notice =
        crate::worker::death_notice::BeatAtDeathNotice::start(notice, runtime.beat_now());
    let first_beat_by = Instant::now() + Duration::from_secs(10);
    while beat_count_of(&client, ids.worker_id).await == 0 {
        assert!(
            Instant::now() < first_beat_by,
            "the first beat did not commit"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The first beat and a second one that a gap of the listener asked for are over.
    tokio::time::sleep(Duration::from_millis(300)).await;

    declare_dead_as_a_reaper(&db, &client).await;

    let trigger =
        tokio::task::spawn_blocking(move || stop_rx.recv_timeout(Duration::from_secs(10)))
            .await
            .expect("the wait for the stop joins")
            .expect("the worker stops long before its next beat");
    assert_eq!(
        trigger.reason,
        SelfStopReason::DeclaredDead {
            worker_id: ids.worker_id
        }
    );
    runtime.stop();
}

async fn beat_count_of(client: &tokio_postgres::Client, worker_id: i32) -> i64 {
    client
        .query_one(
            "SELECT beat_count FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("read the beat count")
        .get(0)
}

/// Two reads of a reaper, a death span apart on its clock, declare the one
/// worker of `db` dead; then the notices that the declaration owes are sent.
async fn declare_dead_as_a_reaper(db: &TestDatabase, client: &tokio_postgres::Client) {
    let pool = perennial_core_store::broker::pools::core_pool_for_test_url(db.url());
    let mut tracker = crate::worker::recovery::owner_gone::OwnerDeathTracker::new();
    let first = Instant::now();
    let mut declared = Vec::new();
    for now in [first, first + TEST_DEATH_SPAN] {
        declared = crate::worker::recovery::declare_stalled_workers_dead(
            &pool,
            StatementLog::Off,
            &mut tracker,
            now,
            None,
        )
        .await
        .expect("a read of the reaper");
    }
    assert_eq!(declared.len(), 1);
    client
        .batch_execute("SELECT perennial.perennial_send_owed_notices(100)")
        .await
        .expect("send the owed notices");
    pool.close();
}

/// The recovery turn is the shortest of the check interval, the claim lease and
/// the beat interval.
#[test]
fn the_shortest_of_the_three_intervals_is_the_recovery_turn() {
    let (check, long, short) = (
        Duration::from_secs(30),
        Duration::from_secs(60),
        Duration::from_secs(5),
    );
    assert_eq!(recovery_turn_interval(check, long, check), check);
    assert_eq!(recovery_turn_interval(check, short, check), short);
    assert_eq!(recovery_turn_interval(check, long, short), short);
}

/// The bound of the recovery is the death span, the settle span and three
/// recovery turns: 185 + 35 + 3 * 30 s with the default settings.
#[test]
fn a_lost_worker_is_recovered_within_its_two_spans_and_three_recovery_turns() {
    let default = LostWorkerTimes::from_recovery_config(&RecoveryConfig::default())
        .expect("the default times are valid");
    assert_eq!(default.recovery_turn, Duration::from_secs(30));
    assert_eq!(default.recovered_within(), Duration::from_secs(310));

    let long_silence = RecoveryConfig {
        self_stop_after_micros: 150_000_000,
        liveness_margin_micros: 10_000_000,
        ..RecoveryConfig::default()
    };
    let times = LostWorkerTimes::from_recovery_config(&long_silence).expect("valid times");
    assert_eq!(times.timing.death_span(), Duration::from_secs(195));
    assert_eq!(times.recovered_within(), Duration::from_secs(320));

    let short_lease = RecoveryConfig {
        claim_lease_micros: 10_000_000,
        ..RecoveryConfig::default()
    };
    let times = LostWorkerTimes::from_recovery_config(&short_lease).expect("valid times");
    assert_eq!(times.recovered_within(), Duration::from_secs(250));
}
