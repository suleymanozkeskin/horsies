use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Barrier;

use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::schedules::{
    create_data_schedule, get_schedule, list_fires, pause_schedule, CodeScheduleInput,
    CreateDataScheduleRequest, PauseScheduleRequest, ScheduleFiresPageRequest, ScheduleTarget,
};
use crate::core::config::{IntervalSchedule, SchedulePattern};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::scheduler::service::{
    run_scheduler_tick, SchedulerConfig, SchedulerConfigError, SchedulerService, SchedulerStop,
};
use crate::worker::scheduler::state::read_due_schedules;

fn interval_pattern(secs: u64) -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(secs),
    })
}

fn task_target(name: &str) -> ScheduleTarget {
    ScheduleTarget::Task {
        task_name: name.to_owned(),
        priority: None,
        deadline_after: None,
    }
}

#[test]
fn scheduler_config_validates_check_interval_and_batch_bounds() {
    assert!(SchedulerConfig::default().validate().is_ok());

    let mut bad = SchedulerConfig {
        check_interval_seconds: 0,
        ..Default::default()
    };
    assert_eq!(
        bad.validate(),
        Err(SchedulerConfigError::CheckIntervalOutOfRange { seconds: 0 })
    );

    bad.check_interval_seconds = 61;
    assert_eq!(
        bad.validate(),
        Err(SchedulerConfigError::CheckIntervalOutOfRange { seconds: 61 })
    );

    bad.check_interval_seconds = 60;
    assert!(bad.validate().is_ok());

    bad.fire_batch_size = 0;
    assert_eq!(
        bad.validate(),
        Err(SchedulerConfigError::FireBatchOutOfRange { size: 0 })
    );

    bad.fire_batch_size = 101;
    assert_eq!(
        bad.validate(),
        Err(SchedulerConfigError::FireBatchOutOfRange { size: 101 })
    );

    bad.fire_batch_size = 10;
    bad.due_scan_batch_size = 0;
    assert_eq!(
        bad.validate(),
        Err(SchedulerConfigError::DueScanBatchOutOfRange { size: 0 })
    );

    bad.due_scan_batch_size = 10;
    bad.max_schedules_per_tick = 0;
    assert_eq!(
        bad.validate(),
        Err(SchedulerConfigError::MaxSchedulesPerTickZero { limit: 0 })
    );
}

#[tokio::test]
async fn two_concurrent_scheduler_ticks_produce_zero_duplicate_task_runs() {
    let fx = TaskSendFixture::new().await;

    let stop1 = SchedulerStop::new();
    let svc1 = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        stop1,
    )
    .unwrap();

    // Sync 3 code-owned schedules.
    let schedules = vec![
        CodeScheduleInput {
            name: "multi.one".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"s":1}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 3,
        },
        CodeScheduleInput {
            name: "multi.two".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"s":2}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 3,
        },
        CodeScheduleInput {
            name: "multi.three".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"s":3}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 3,
        },
    ];
    svc1.sync_code_schedules(&schedules, None).await.unwrap();

    // Advance 35 seconds -> 3 due slots per schedule = 9 total expected runs.
    fx.advance_clock(Duration::from_secs(35)).await;

    let barrier = Arc::new(Barrier::new(3));
    let mut tasks = Vec::new();
    for _ in 0..3 {
        let pool = session_core_pool_for_test_url(fx.pool.url(), 4);
        let b = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            let cfg = SchedulerConfig::default();
            b.wait().await;
            let res = run_scheduler_tick(&pool, StatementLog::Off, None, &cfg).await;
            pool.close();
            res
        }));
    }

    let mut total_fired = 0usize;
    for t in tasks {
        let report = t.await.unwrap().expect("tick must succeed");
        assert!(
            report.failures.is_empty(),
            "no failures: {:?}",
            report.failures
        );
        total_fired += report.slots_fired;
    }
    assert_eq!(
        total_fired, 9,
        "3 concurrent schedulers across 3 schedules x 3 slots must produce exactly 9 runs"
    );

    let db_runs: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs WHERE origin = 2")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(db_runs, 9);

    // Another tick immediately after produces 0 runs and scans 0 due schedules.
    let quiet = svc1.tick().await.unwrap();
    assert_eq!(quiet.schedules_scanned, 0);
    assert_eq!(quiet.slots_fired, 0);
}

#[tokio::test]
async fn tick_isolates_paused_and_refused_schedules_without_stalling_healthy_ones() {
    let fx = TaskSendFixture::new().await;

    // Schedule A: paused.
    let cmd_a = fx.mint_id_at_db_now().await;
    create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "iso.paused".to_owned(),
            command_id: cmd_a,
            operator_reason: "create paused".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let pause_cmd = fx.mint_id_at_db_now().await;
    pause_schedule(
        &fx.core,
        StatementLog::Off,
        &PauseScheduleRequest {
            name: "iso.paused".to_owned(),
            command_id: pause_cmd,
            operator_reason: "pause".to_owned(),
        },
    )
    .await
    .unwrap();

    // Schedule B: healthy active.
    let cmd_b = fx.mint_id_at_db_now().await;
    create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "iso.healthy".to_owned(),
            command_id: cmd_b,
            operator_reason: "create healthy".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"ok":true}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 2,
        },
        None,
    )
    .await
    .unwrap();

    // Schedule C: target with InputField run limit (returns per-schedule error, must NOT stall B).
    let cmd_c = fx.mint_id_at_db_now().await;
    create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "iso.unsupported_limit".to_owned(),
            command_id: cmd_c,
            operator_reason: "create input-field limit schedule".to_owned(),
            pattern: interval_pattern(10),
            timezone: "UTC".to_owned(),
            target: task_target("wait_per_field_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();

    fx.advance_clock(Duration::from_secs(25)).await;

    let due_before = read_due_schedules(&fx.core, StatementLog::Off, None, 100)
        .await
        .unwrap();
    assert_eq!(due_before.len(), 3);

    let report = run_scheduler_tick(
        &fx.core,
        StatementLog::Off,
        None,
        &SchedulerConfig::default(),
    )
    .await
    .expect("tick isolates per-schedule failure");
    assert_eq!(report.schedules_scanned, 3);
    assert_eq!(report.paused_schedules_skipped, 1);
    assert_eq!(report.slots_fired, 2);
    assert_eq!(report.failures.len(), 1);

    let healthy_fires = list_fires(
        &fx.core,
        StatementLog::Off,
        &ScheduleFiresPageRequest::first("iso.healthy", 10).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(healthy_fires.entries.len(), 2);

    let paused_rec = get_schedule(&fx.core, StatementLog::Off, "iso.paused")
        .await
        .unwrap();
    assert_eq!(paused_rec.fire_count, 0);
    assert_eq!(paused_rec.skipped_since_fire, 2);
}

#[tokio::test]
async fn large_catch_up_drains_cleanly_across_bounded_ticks_and_service_loop_stops() {
    let fx = TaskSendFixture::new().await;

    // Schedule with interval = 60s and catch_up = 50_000. The interval is
    // longer than any wall time of the test, so only the clock moves of the
    // test make slots due.
    let cmd = fx.mint_id_at_db_now().await;
    create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "drain.50k".to_owned(),
            command_id: cmd,
            operator_reason: "large catch_up drain".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: br#"{"drain":true}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 50_000,
        },
        None,
    )
    .await
    .unwrap();

    // Advance 12 intervals -> 12 due slots. Configure fire_batch_size = 5 so 3 ticks drain 5 + 5 + 2 = 12.
    fx.advance_clock(Duration::from_secs(12 * 60)).await;

    let cfg = SchedulerConfig {
        check_interval_seconds: 1,
        due_scan_batch_size: 10,
        fire_batch_size: 5,
        max_schedules_per_tick: 10,
    };
    let stop = SchedulerStop::new();
    let svc = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        cfg,
        stop.clone(),
    )
    .unwrap();

    let r1 = svc.tick().await.unwrap();
    assert_eq!(r1.slots_fired, 5);
    assert!(r1.has_more_due);

    let r2 = svc.tick().await.unwrap();
    assert_eq!(r2.slots_fired, 5);
    assert!(r2.has_more_due);

    let r3 = svc.tick().await.unwrap();
    assert_eq!(r3.slots_fired, 2);
    assert!(!r3.has_more_due);

    let rec = get_schedule(&fx.core, StatementLog::Off, "drain.50k")
        .await
        .unwrap();
    assert_eq!(rec.fire_count, 12);
    assert_eq!(rec.skipped_since_fire, 0);

    // Verify SchedulerService::run executes a tick and exits cleanly when stopped.
    fx.advance_clock(Duration::from_secs(2 * 60)).await;
    let svc = Arc::new(svc);
    let svc_bg = Arc::clone(&svc);
    let handle = tokio::spawn(async move {
        svc_bg.run().await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop.stop();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("service loop stops promptly")
        .expect("service task joined cleanly");

    let rec_after = get_schedule(&fx.core, StatementLog::Off, "drain.50k")
        .await
        .unwrap();
    assert!(rec_after.fire_count >= 14);
}

/// Registers the task `unserved_mode_task` on the queue `secondary`, which no
/// claim route serves for its execution mode: the fire of a schedule that
/// targets it is refused.
async fn register_unserved_mode_task(fx: &TaskSendFixture) {
    let options_id: i32 =
        sql::query_scalar("SELECT MIN(options_id) FROM horsies.horsies_task_options")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    let task_name_id: i32 = sql::query_scalar(
        "SELECT COALESCE(MAX(task_name_id), 0) + 1 FROM horsies.horsies_task_names",
    )
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    sql::query(
        "INSERT INTO horsies.horsies_task_names ( \
             task_name_id, options_id, registered_by, queue_id, kind, execution_mode, \
             name, run_limit_id, run_limit_scope \
         ) VALUES ($1, $2, $3, $4, 1, 2, 'unserved_mode_task', NULL, NULL)",
    )
    .bind(task_name_id)
    .bind(options_id)
    .bind(fx.ids.worker_id)
    .bind(fx.ids.queues["secondary"])
    .execute(&fx.pool)
    .await
    .unwrap();
}

/// A scheduler service with telemetry on a registry that declares
/// `schedule_names`, and the telemetry that watches it.
fn watched_scheduler(
    fx: &TaskSendFixture,
    schedule_names: &[&str],
) -> (
    SchedulerService,
    crate::test_support::telemetry::WatchedTelemetry,
) {
    use crate::core::task::DeclaredErrorCodes;
    use crate::telemetry::declared::{DeclaredNames, ErrorCodeValues};
    use crate::telemetry::registry::{ProcessFacts, Registry, RegistryLabels, WorkerFacts};
    use crate::test_support::telemetry::WatchedTelemetry;

    let registry = Registry::for_worker(RegistryLabels {
        tasks: DeclaredNames::none(),
        queues: DeclaredNames::none(),
        workflows: DeclaredNames::none(),
        schedules: DeclaredNames::new(schedule_names.iter().copied()).declared,
        error_codes: ErrorCodeValues::new([&DeclaredErrorCodes::parse(["X"]).unwrap()]).declared,
        process: ProcessFacts::Worker(WorkerFacts {
            version: "0.9.0".to_owned(),
            profile: "default".to_owned(),
            worker_id: "worker-1".to_owned(),
        }),
    })
    .unwrap();
    let watched = WatchedTelemetry::with(Arc::new(registry));
    let service = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        SchedulerStop::new(),
    )
    .unwrap()
    .with_telemetry(watched.telemetry.clone());
    (service, watched)
}

/// A tick that refuses the fire of a schedule counts the refusal under the
/// name of the schedule and the cause, once; a fire that succeeds counts none.
#[tokio::test]
async fn a_tick_that_refuses_a_fire_counts_it_under_its_schedule_name_and_cause() {
    use crate::telemetry::catalog::MetricId;
    use crate::telemetry::registry::SampleValue;

    let fx = TaskSendFixture::new().await;
    register_unserved_mode_task(&fx).await;
    let schedules: Vec<CodeScheduleInput> = [
        ("refused.nightly", "unserved_mode_task"),
        ("served.hourly", "plain_task"),
    ]
    .into_iter()
    .map(|(name, target)| CodeScheduleInput {
        name: name.to_owned(),
        pattern: interval_pattern(60),
        timezone: "UTC".to_owned(),
        target: task_target(target),
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    })
    .collect();
    crate::broker::schedules::sync_code_schedules(&fx.core, StatementLog::Off, &schedules, None)
        .await
        .unwrap();
    let (service, watched) = watched_scheduler(&fx, &["refused.nightly", "served.hourly"]);
    fx.advance_clock(Duration::from_secs(65)).await;

    let report = service.tick().await.expect("the tick");

    assert_eq!(report.slots_refused, 1);
    assert_eq!(report.slots_fired, 1);
    assert_eq!(
        watched.series(MetricId::ScheduleFiresRefused),
        vec![(
            vec![
                "refused.nightly".to_owned(),
                "QUEUE_NOT_SERVED_FOR_TASK_MODE".to_owned()
            ],
            SampleValue::Counter(1)
        )]
    );
}

/// A refused fire of a schedule that data owns counts under the fallback
/// value `(data_schedule)` of the label, never under its own name, and under
/// its cause.
#[tokio::test]
async fn a_tick_that_refuses_the_fire_of_a_data_owned_schedule_counts_it_under_the_data_schedule_value(
) {
    use crate::telemetry::catalog::MetricId;
    use crate::telemetry::labels::DATA_SCHEDULE_LABEL;
    use crate::telemetry::registry::SampleValue;

    let fx = TaskSendFixture::new().await;
    register_unserved_mode_task(&fx).await;
    create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "data.refused".to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "a schedule that targets an unserved route".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("unserved_mode_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .unwrap();
    let (service, watched) = watched_scheduler(&fx, &[]);
    fx.advance_clock(Duration::from_secs(65)).await;

    let report = service.tick().await.expect("the tick");

    assert_eq!(report.slots_refused, 1);
    assert_eq!(
        watched.series(MetricId::ScheduleFiresRefused),
        vec![(
            vec![
                DATA_SCHEDULE_LABEL.to_owned(),
                "QUEUE_NOT_SERVED_FOR_TASK_MODE".to_owned()
            ],
            SampleValue::Counter(1)
        )]
    );
}
