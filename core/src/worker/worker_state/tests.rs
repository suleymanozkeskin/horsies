use crate::core::task::ExecutionMode;
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use sysinfo::System;

use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::{
    register_worker, ClusterSettingsDeclaration, RegistrationRequest, WorkerIdentity,
};
use crate::db::{
    parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
    CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol,
};
use crate::test_support::TestDatabase;

fn core_pool_for(url: &str) -> CorePool {
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env)
        .expect("valid test url")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &crate::db::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let plan = PoolPlan {
        role: PoolRole::WorkerProfile,
        sizing: PoolSizing::new(2, Reserve::NoReserve).expect("valid pool sizing"),
        checkout_wait: Duration::from_secs(5),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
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
        },
        prefetch_buffer: 0,
        retention_classes: vec![],
        error_codes: vec![],
        queues: vec![],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: vec![],
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 7,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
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
    }
}

#[test]
fn profile_name_validation_matches_ddl_regex() {
    assert!(is_valid_profile_name("default"));
    assert!(is_valid_profile_name("_worker.prod-1"));
    assert!(is_valid_profile_name(&"a".repeat(64)));

    assert!(!is_valid_profile_name(""));
    assert!(!is_valid_profile_name("-starts-with-dash"));
    assert!(!is_valid_profile_name(".starts-with-dot"));
    assert!(!is_valid_profile_name("has space"));
    assert!(!is_valid_profile_name(&"a".repeat(65)));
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
    bad_profile.profile_name = Some("-invalid".to_owned());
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
    });
    assert!(matches!(
        bad_stuck.validated_and_normalized(),
        Err(WorkerStateError::Validation(_))
    ));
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
    let db = TestDatabase::create().await;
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
        })
        .collect();
    w1_new.tasks_without_body = (100..180).collect();

    let persisted_ts = write_worker_state_snapshot(&pool, StatementLog::Off, &w1_new)
        .await
        .expect("write newer w1 snapshot");
    assert_eq!(persisted_ts, t_new);

    // Worker 2 snapshot with NULL optional metrics and default horsies_now() timestamp.
    let w2_snap = WorkerStateSnapshot {
        worker_id: w2.worker_id,
        snapshot_at: None,
        worker_started_at: t_old,
        memory_bytes: None,
        children_memory_bytes: None,
        pid: 9009,
        cpu_millicores: None,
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

    // Passing current_pid as a simulated child exercises children_memory_bytes sum.
    let with_child = collect_resource_metrics(&mut sys, current_pid, &[current_pid]);
    assert!(
        with_child
            .children_memory_bytes
            .is_some_and(|bytes| bytes > 0),
        "expected positive children RSS sum, got {:?}",
        with_child.children_memory_bytes
    );
}
