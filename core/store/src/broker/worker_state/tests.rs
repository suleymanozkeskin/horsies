use perennial_core_model::core::task::ExecutionMode;
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use sysinfo::System;

use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use crate::test_support::TestDatabase;
use perennial_core_db::db::{
    parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
    CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol,
};
use perennial_core_model::core::declarations::ClusterSettingsDeclaration;

fn core_pool_for(url: &str) -> CorePool {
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

fn worker_req(name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: std::process::id() as i32,
            hostname: "snapshot-host".to_owned(),
            process_name: name.to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration: crate::broker::registries::StartedConfiguration::NoProfile,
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

fn base_snapshot(worker_id: i32) -> WorkerStateSnapshot {
    WorkerStateSnapshot {
        worker_id,
        snapshot_at: Some(Utc.with_ymd_and_hms(2026, 12, 8, 12, 0, 0).unwrap()),
        worker_started_at: Utc.with_ymd_and_hms(2026, 12, 8, 11, 0, 0).unwrap(),
        memory_bytes: Some(64 * 1024 * 1024),
        children_memory_bytes: Some(256 * 1024 * 1024),
        pid: 4242,
        cpu_millicores: Some(1_250),
        children_cpu_millicores: Some(2_500),
        attempts_running: 5,
        attempts_claimed: 2,
        wake_ups_running: 3,
        seats_isolated: 2,
        seats_shared_async: 16,
        seats_shared_thread: 8,
        seats_down: 1,
        child_process_count: 0,
        tasks_without_body_count: 0,
        telemetry_state: TelemetryState::Serving,
        handler_child_state: HandlerChildSnapshotState::Up,
        queue_ids: vec![1, 2, 3],
        children: vec![],
        tasks_without_body: vec![],
        hostname: "worker-node-01.internal".to_owned(),
        profile_name: Some("web-prod_1.0".to_owned()),
        app_databases_without_listen: ["billing", "orders"]
            .map(|name| AppDatabaseWithoutListen {
                name: name.to_owned(),
                since: chrono::DateTime::from_timestamp(1_800_000_000, 0).expect("a time"),
            })
            .to_vec(),
    }
}

#[test]
fn validation_rejects_invalid_snapshot_fields() {
    let mut bad = base_snapshot(1);
    bad.attempts_running = -1;
    assert!(matches!(
        bad.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));

    let mut bad_mem = base_snapshot(1);
    bad_mem.memory_bytes = Some(-10);
    assert!(matches!(
        bad_mem.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));

    let mut bad_host = base_snapshot(1);
    bad_host.hostname.clear();
    assert!(matches!(
        bad_host.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));

    let mut bad_profile = base_snapshot(1);
    bad_profile.profile_name = Some("in\0valid".to_owned());
    assert!(matches!(
        bad_profile.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));

    let mut too_many_queues = base_snapshot(1);
    too_many_queues.queue_ids = (1..=101).collect();
    assert!(matches!(
        too_many_queues.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));

    let mut bad_occupants = base_snapshot(1);
    bad_occupants.children.push(ChildProcessFact {
        pid: 10,
        mode: ExecutionMode::SharedAsync,
        state: ChildState::Serving,
        occupants: MAX_CHILD_OCCUPANTS + 1,
        stuck: 0,
        drain: ChildDrainClock::NoDrainClock,
    });
    assert!(matches!(
        bad_occupants.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));

    let mut bad_stuck = base_snapshot(1);
    bad_stuck.children.push(ChildProcessFact {
        pid: 10,
        mode: ExecutionMode::SharedAsync,
        state: ChildState::Draining,
        occupants: 1,
        stuck: -1,
        drain: drain_clock_of(ChildState::Draining, 0),
    });
    assert!(matches!(
        bad_stuck.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));
}

/// When the drain clocks of the test children start, in seconds of the
/// Unix epoch; the clock of child `n` starts `n` seconds later.
const TEST_DRAIN_START_SECONDS: i64 = 1_800_000_000;

/// The `max_drain_time` of the test drain clocks, in seconds.
const TEST_MAX_DRAIN_SECONDS: i64 = 300;

/// The drain clock of a test child `n` in `state`: a draining child has a
/// clock of its own; every other child has none.
fn drain_clock_of(state: ChildState, n: i64) -> ChildDrainClock {
    let at = |seconds: i64| chrono::DateTime::from_timestamp(seconds, 0).expect("a time");
    match state {
        ChildState::Draining => ChildDrainClock::Running {
            started_at: at(TEST_DRAIN_START_SECONDS + n),
            deadline: at(TEST_DRAIN_START_SECONDS + n + TEST_MAX_DRAIN_SECONDS),
        },
        ChildState::Serving | ChildState::Killed | ChildState::Closing => {
            ChildDrainClock::NoDrainClock
        }
    }
}

/// A child of `state` with the drain clock `drain`.
fn child_with_clock(state: ChildState, drain: ChildDrainClock) -> ChildProcessFact {
    ChildProcessFact {
        pid: 10,
        mode: ExecutionMode::SharedAsync,
        state,
        occupants: 1,
        stuck: 0,
        drain,
    }
}

/// The writer takes a drain clock only beside a draining child, never a
/// draining child without one, and never a deadline before its start.
#[test]
fn a_drain_clock_is_written_exactly_for_a_draining_child() {
    let running = drain_clock_of(ChildState::Draining, 0);
    let ChildDrainClock::Running {
        started_at,
        deadline,
    } = running
    else {
        panic!("a draining test child has a clock");
    };
    let backwards = ChildDrainClock::Running {
        started_at: deadline,
        deadline: started_at,
    };
    let cases = [
        (ChildState::Draining, running, true),
        (ChildState::Draining, ChildDrainClock::NoDrainClock, false),
        (ChildState::Draining, backwards, false),
        (ChildState::Serving, running, false),
        (ChildState::Closing, running, false),
        (ChildState::Killed, running, false),
        (ChildState::Serving, ChildDrainClock::NoDrainClock, true),
        (ChildState::Closing, ChildDrainClock::NoDrainClock, true),
        (ChildState::Killed, ChildDrainClock::NoDrainClock, true),
    ];
    for (state, drain, written) in cases {
        let mut snapshot = base_snapshot(1);
        snapshot.children = vec![child_with_clock(state, drain)];
        match snapshot.validated_and_normalized() {
            Ok(_) => assert!(written, "{state:?} with {drain:?} is written"),
            Err(error) => {
                assert!(!written, "{state:?} with {drain:?} is refused: {error:?}");
                assert!(
                    matches!(error, WorkerStateError::Validation(_)),
                    "{error:?}"
                );
            }
        }
    }
}

/// The stored drain clocks go to the draining children in list order; a row
/// whose clocks do not pair with its draining children is refused with the
/// shape it breaks.
#[test]
fn stored_drain_clocks_pair_with_the_draining_children_in_list_order() {
    let at = |seconds: i64| chrono::DateTime::from_timestamp(seconds, 0).expect("a time");
    let states = [
        ChildState::Serving,
        ChildState::Draining,
        ChildState::Closing,
        ChildState::Draining,
    ];
    let started = [at(10), at(20)];
    let deadlines = [at(310), at(320)];
    assert_eq!(
        drain_clocks_of(&states, &started, &deadlines),
        Ok(vec![
            ChildDrainClock::NoDrainClock,
            ChildDrainClock::Running {
                started_at: at(10),
                deadline: at(310),
            },
            ChildDrainClock::NoDrainClock,
            ChildDrainClock::Running {
                started_at: at(20),
                deadline: at(320),
            },
        ])
    );
    assert_eq!(
        drain_clocks_of(&states, &started, &deadlines[..1]),
        Err(DrainClockShape::ArraysDiffer {
            started_at: 2,
            deadlines: 1,
        })
    );
    assert_eq!(
        drain_clocks_of(&states, &started[..1], &deadlines[..1]),
        Err(DrainClockShape::DrainingChildWithoutClock {
            index: 3,
            clocks: 1,
        })
    );
    assert_eq!(
        drain_clocks_of(&states[..2], &started, &deadlines),
        Err(DrainClockShape::ClocksWithoutDrainingChild {
            clocks: 2,
            draining: 1,
        })
    );
}

#[test]
fn the_two_drain_states_have_their_own_stored_codes() {
    assert_eq!(ChildState::Serving.as_i16(), 1);
    assert_eq!(ChildState::Draining.as_i16(), 2);
    assert_eq!(ChildState::Killed.as_i16(), 3);
    assert_eq!(ChildState::Closing.as_i16(), 4);
    for (code, state) in [
        (1, ChildState::Serving),
        (2, ChildState::Draining),
        (3, ChildState::Killed),
        (4, ChildState::Closing),
    ] {
        assert_eq!(ChildState::from_i16(code).ok(), Some(state));
    }
    assert!(ChildState::from_i16(5).is_err());
}

#[test]
fn normalization_caps_lists_at_64_preserving_true_uncapped_totals() {
    let mut snap = base_snapshot(7);
    snap.children = (0..75)
        .map(|i| ChildProcessFact {
            pid: 10_000 + i,
            mode: match i % 3 {
                0 => ExecutionMode::Isolated,
                1 => ExecutionMode::SharedAsync,
                _ => ExecutionMode::SharedThread,
            },
            state: match i % 3 {
                0 => ChildState::Serving,
                1 => ChildState::Draining,
                _ => ChildState::Killed,
            },
            occupants: (i % 5) as i16,
            stuck: if i % 3 == 1 { 1 } else { 0 },
            drain: drain_clock_of(
                match i % 3 {
                    0 => ChildState::Serving,
                    1 => ChildState::Draining,
                    _ => ChildState::Killed,
                },
                i64::from(i),
            ),
        })
        .collect();
    snap.tasks_without_body = (1..=80).collect();

    let normalized = snap.validated_and_normalized().expect("valid snapshot");
    assert_eq!(normalized.child_process_count, 75);
    assert_eq!(normalized.children.len(), MONITORING_LIST_CAP);
    assert_eq!(normalized.children[0].pid, 10_000);
    assert_eq!(normalized.children[63].pid, 10_063);

    assert_eq!(normalized.tasks_without_body_count, 80);
    assert_eq!(normalized.tasks_without_body.len(), MONITORING_LIST_CAP);
    assert_eq!(normalized.tasks_without_body[0], 1);
    assert_eq!(normalized.tasks_without_body[63], 64);
}

#[tokio::test]
async fn write_and_read_latest_worker_states_round_trips_all_27_columns_and_caps_lists() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());

    let w1 = register_worker(&mut client, &worker_req("state-worker-1"))
        .await
        .expect("register worker 1");
    let w2 = register_worker(&mut client, &worker_req("state-worker-2"))
        .await
        .expect("register worker 2");

    let t_old = Utc.with_ymd_and_hms(2026, 12, 8, 11, 59, 0).unwrap();
    let t_new = Utc.with_ymd_and_hms(2026, 12, 8, 12, 0, 0).unwrap();

    // Older snapshot for worker 1 (should be superseded by DISTINCT ON).
    let mut w1_old = base_snapshot(w1.worker_id);
    w1_old.snapshot_at = Some(t_old);
    w1_old.attempts_running = 999;
    write_worker_state_snapshot(&pool, StatementLog::Off, &w1_old)
        .await
        .expect("write older w1 snapshot");

    // Newer snapshot for worker 1 with 75 children across all modes & states
    // and 80 tasks_without_body (both capped at 64 in DB arrays, true counts preserved).
    let mut w1_new = base_snapshot(w1.worker_id);
    w1_new.snapshot_at = Some(t_new);
    w1_new.children = (0..75)
        .map(|i| ChildProcessFact {
            pid: 20_000 + i,
            mode: match i % 3 {
                0 => ExecutionMode::Isolated,
                1 => ExecutionMode::SharedAsync,
                _ => ExecutionMode::SharedThread,
            },
            state: match i % 3 {
                0 => ChildState::Serving,
                1 => ChildState::Draining,
                _ => ChildState::Killed,
            },
            occupants: (i % 4) as i16,
            stuck: if i % 3 == 1 { 2 } else { 0 },
            drain: drain_clock_of(
                match i % 3 {
                    0 => ChildState::Serving,
                    1 => ChildState::Draining,
                    _ => ChildState::Killed,
                },
                i64::from(i),
            ),
        })
        .collect();
    w1_new.tasks_without_body = (100..180).collect();

    let persisted_ts = write_worker_state_snapshot(&pool, StatementLog::Off, &w1_new)
        .await
        .expect("write newer w1 snapshot");
    assert_eq!(persisted_ts, t_new);

    // Worker 2 snapshot with NULL optional metrics and default perennial_now() timestamp.
    let w2_snap = WorkerStateSnapshot {
        worker_id: w2.worker_id,
        snapshot_at: None,
        worker_started_at: t_old,
        memory_bytes: None,
        children_memory_bytes: None,
        pid: 9009,
        cpu_millicores: None,
        children_cpu_millicores: None,
        attempts_running: 0,
        attempts_claimed: 0,
        wake_ups_running: 0,
        seats_isolated: 1,
        seats_shared_async: 0,
        seats_shared_thread: 0,
        seats_down: 0,
        child_process_count: 0,
        tasks_without_body_count: 0,
        telemetry_state: TelemetryState::Off,
        handler_child_state: HandlerChildSnapshotState::Down,
        queue_ids: vec![],
        children: vec![],
        tasks_without_body: vec![],
        hostname: "worker-node-02".to_owned(),
        profile_name: None,
        app_databases_without_listen: vec![],
    };
    let w2_ts = write_worker_state_snapshot(&pool, StatementLog::Off, &w2_snap)
        .await
        .expect("write w2 snapshot");

    // Verify DISTINCT ON returns only latest row per worker in worker_id order.
    let latest = read_latest_worker_states(&pool, StatementLog::Off)
        .await
        .expect("read latest worker states");
    assert_eq!(latest.len(), 2);

    let row1 = &latest[0];
    assert_eq!(row1.worker_id, w1.worker_id);
    assert_eq!(row1.snapshot_at, t_new);
    assert_eq!(row1.worker_started_at, w1_new.worker_started_at);
    assert_eq!(row1.memory_bytes, w1_new.memory_bytes);
    assert_eq!(row1.children_memory_bytes, w1_new.children_memory_bytes);
    assert_eq!(row1.pid, w1_new.pid);
    assert_eq!(row1.cpu_millicores, w1_new.cpu_millicores);
    assert_eq!(row1.children_cpu_millicores, w1_new.children_cpu_millicores);
    assert_eq!(row1.attempts_running, 5);
    assert_eq!(row1.attempts_claimed, 2);
    assert_eq!(row1.wake_ups_running, 3);
    assert_eq!(row1.seats_isolated, 2);
    assert_eq!(row1.seats_shared_async, 16);
    assert_eq!(row1.seats_shared_thread, 8);
    assert_eq!(row1.seats_down, 1);
    assert_eq!(row1.child_process_count, 75);
    assert_eq!(row1.children.len(), 64);
    assert_eq!(row1.children[0].mode, ExecutionMode::Isolated);
    assert_eq!(row1.children[0].state, ChildState::Serving);
    assert_eq!(row1.children[1].mode, ExecutionMode::SharedAsync);
    assert_eq!(row1.children[1].state, ChildState::Draining);
    assert_eq!(row1.children[2].mode, ExecutionMode::SharedThread);
    assert_eq!(row1.children[2].state, ChildState::Killed);
    assert_eq!(
        row1.children,
        w1_new.children[..MONITORING_LIST_CAP],
        "every child reads back with its own drain clock, in list order"
    );
    assert_eq!(row1.tasks_without_body_count, 80);
    assert_eq!(row1.tasks_without_body.len(), 64);
    assert_eq!(row1.tasks_without_body[0], 100);
    assert_eq!(row1.tasks_without_body[63], 163);
    assert_eq!(row1.telemetry_state, TelemetryState::Serving);
    assert_eq!(row1.handler_child_state, HandlerChildSnapshotState::Up);
    assert_eq!(row1.queue_ids, vec![1, 2, 3]);
    assert_eq!(row1.hostname, "worker-node-01.internal");
    assert_eq!(row1.profile_name.as_deref(), Some("web-prod_1.0"));

    // Verify pure gauge_facts derivation against decoded row.
    assert_eq!(
        seats_of_row(row1),
        ClassCounts {
            isolated: 2,
            shared_async: 16,
            shared_thread: 8,
        }
    );
    let states = child_counts_by_state(&row1.children);
    assert_eq!(
        states.serving + states.closing + states.draining + states.killed,
        64
    );
    assert_eq!(states.closing, 0);
    assert_eq!(states.serving, 22);
    assert_eq!(states.draining, 21);
    assert_eq!(states.killed, 21);

    let row2 = &latest[1];
    assert_eq!(row2.worker_id, w2.worker_id);
    assert_eq!(row2.snapshot_at, w2_ts);
    assert_eq!(row2.memory_bytes, None);
    assert_eq!(row2.children_memory_bytes, None);
    assert_eq!(row2.cpu_millicores, None);
    assert_eq!(row2.children_cpu_millicores, None);
    assert_eq!(row2.telemetry_state, TelemetryState::Off);
    assert_eq!(row2.handler_child_state, HandlerChildSnapshotState::Down);
    assert!(row2.queue_ids.is_empty());
    assert!(row2.children.is_empty());
    assert!(row2.tasks_without_body.is_empty());
    assert_eq!(row2.profile_name, None);
}

#[test]
fn collect_resource_metrics_reads_current_process_via_sysinfo() {
    let mut sys = System::new().expect("sysinfo System initializes");
    let current_pid = sysinfo::get_current_pid().expect("current pid");

    let metrics = collect_resource_metrics(&mut sys, current_pid, &[]);
    assert!(
        metrics.memory_bytes.is_some_and(|bytes| bytes > 0),
        "expected positive RSS for current process, got {:?}",
        metrics.memory_bytes
    );
    assert!(
        metrics.cpu_millicores.is_some_and(|cpu| cpu >= 0),
        "expected non-negative CPU millicores, got {:?}",
        metrics.cpu_millicores
    );
    assert_eq!(metrics.children_memory_bytes, None);
    assert_eq!(metrics.children_cpu_millicores, None);

    // Passing current_pid as a simulated child exercises children_memory_bytes sum.
    let with_child = collect_resource_metrics(&mut sys, current_pid, &[current_pid]);
    assert!(
        with_child
            .children_memory_bytes
            .is_some_and(|bytes| bytes > 0),
        "expected positive children RSS sum, got {:?}",
        with_child.children_memory_bytes
    );
    assert!(
        with_child
            .children_cpu_millicores
            .is_some_and(|cpu| cpu >= 0),
        "expected the CPU use of the child, got {:?}",
        with_child.children_cpu_millicores
    );
}

/// 100 percent is one full core. A reading that is no such number is no value.
#[test]
fn a_cpu_percentage_becomes_millicores() {
    assert_eq!(millicores_of(0.0), Some(0));
    assert_eq!(millicores_of(250.04), Some(2_500));
    assert_eq!(millicores_of(f64::MAX), Some(i32::MAX));
    assert_eq!(
        [f64::NAN, f64::INFINITY, -1.0].map(millicores_of),
        [None; 3]
    );
}

/// The names and the times of the app databases without a LISTEN go together by
/// their position, and arrays of two lengths are refused.
#[test]
fn the_app_databases_without_a_listen_pair_their_names_and_times() {
    let since = chrono::DateTime::from_timestamp(1_800_000_000, 0).expect("a time");
    let paired = app_databases_without_listen_of(vec!["orders".to_owned()], &[since]);
    let orders = AppDatabaseWithoutListen {
        name: "orders".to_owned(),
        since,
    };
    assert_eq!(paired, Ok(vec![orders]));
    assert_eq!(
        app_databases_without_listen_of(vec!["orders".to_owned()], &[]),
        Err(WithoutListenShape { names: 1, times: 0 })
    );
}
