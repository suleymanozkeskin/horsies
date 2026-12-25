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
use crate::core::history::enqueue::DeclaredRunLimitBinding;
use crate::core::value_codec::{CodecContext, ValueCodec};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::scheduler::service::{
    run_scheduler_tick, SchedulerConfig, SchedulerConfigError, SchedulerService, SchedulerStop,
};
use crate::worker::scheduler::state::read_due_schedules;

/// A value codec that XORs every byte with one mask: it hides the plain input
/// and fails to decode without the codec.
struct XorMaskCodec;

impl ValueCodec for XorMaskCodec {
    fn encode(&self, data: &[u8], _ctx: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte ^ 0x5a).collect()
    }

    fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        Some(data.iter().map(|byte| byte ^ 0x5a).collect())
    }
}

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
    svc1.sync_code_schedules("test-set", &schedules, None)
        .await
        .unwrap();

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

    let paused_next_fire_at = get_schedule(&fx.core, StatementLog::Off, "iso.paused")
        .await
        .unwrap()
        .next_fire_at;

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
    assert_eq!(
        due_before.len(),
        2,
        "the scan leaves the paused schedule out"
    );

    let report = run_scheduler_tick(
        &fx.core,
        StatementLog::Off,
        None,
        &SchedulerConfig::default(),
    )
    .await
    .expect("tick isolates per-schedule failure");
    assert_eq!(report.schedules_scanned, 2);
    assert_eq!(report.paused_races, 0);
    assert_eq!(report.slots_fired, 2);
    assert_eq!(
        report.failures.len(),
        0,
        "a missing limit key writes a refused-fire row instead of failing the tick"
    );

    let refused_fires = list_fires(
        &fx.core,
        StatementLog::Off,
        &ScheduleFiresPageRequest::first("iso.unsupported_limit", 10).unwrap(),
    )
    .await
    .unwrap();
    assert!(refused_fires.entries.iter().any(|entry| matches!(
        entry.kind,
        crate::broker::schedules::ScheduleFireEntryKind::Refused {
            cause: crate::broker::schedules::ScheduleRefusalCause::LimitKeyInvalid,
            ..
        }
    )));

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
    assert_eq!(
        paused_rec.skipped_since_fire, 0,
        "the missed fire times wait for the resume"
    );
    assert_eq!(
        paused_rec.next_fire_at, paused_next_fire_at,
        "a paused schedule keeps its next fire time"
    );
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
pub(super) async fn register_unserved_mode_task(fx: &TaskSendFixture) {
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
             name, run_limit_id, run_limit_scope, retention_class_id \
         ) VALUES ($1, $2, $3, $4, 1, 2, 'unserved_mode_task', NULL, NULL, $5)",
    )
    .bind(task_name_id)
    .bind(options_id)
    .bind(fx.ids.worker_id)
    .bind(fx.ids.queues["secondary"])
    .bind(fx.period_14d_class)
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
    crate::broker::schedules::sync_code_schedules(
        &fx.core,
        StatementLog::Off,
        "test-set",
        &schedules,
        None,
    )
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

#[tokio::test]
async fn a_failing_schedule_fire_is_isolated_in_failures_while_other_due_schedules_fire() {
    let fx = TaskSendFixture::new().await;
    let svc = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        SchedulerStop::new(),
    )
    .expect("service");
    let schedules = vec![
        CodeScheduleInput {
            name: "iso.broken".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        CodeScheduleInput {
            name: "iso.healthy".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
    ];
    svc.sync_code_schedules("test-set", &schedules, None)
        .await
        .expect("sync");

    let broken_id: i32 = sql::query_scalar(
        "SELECT schedule_name_id FROM horsies.horsies_schedule_names WHERE name = 'iso.broken'",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("broken id");
    // Corrupt the stored time_zone of iso.broken so fire_schedule_slot returns Err(InvalidTimezone).
    sql::query(
        "UPDATE horsies.horsies_schedule_definitions SET time_zone = 'Not/A_Zone' \
         WHERE schedule_name_id = $1",
    )
    .bind(broken_id)
    .execute(&fx.pool)
    .await
    .expect("corrupt timezone");

    fx.advance_clock(Duration::from_secs(65)).await;
    let report = svc.tick().await.expect("tick completes");

    assert_eq!(report.schedules_scanned, 2);
    assert_eq!(report.slots_fired, 1);
    assert_eq!(report.failures.len(), 1, "{:?}", report.failures);
    assert_eq!(report.failures[0].schedule_name_id, broken_id);
}

#[tokio::test]
async fn a_schedule_pattern_with_no_computable_next_fire_is_refused() {
    let fx = TaskSendFixture::new().await;
    let svc = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        SchedulerStop::new(),
    )
    .expect("service");
    let uncomputable = CodeScheduleInput {
        name: "sched.never".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(u64::MAX),
        }),
        timezone: "UTC".to_owned(),
        target: task_target("plain_task"),
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };

    let err = svc
        .sync_code_schedules("test-set", &[uncomputable], None)
        .await
        .expect_err("uncomputable pattern must be refused");
    assert!(
        matches!(
            err,
            crate::broker::schedules::ScheduleError::NoComputableNextFire { ref name }
                if name == "sched.never"
        ),
        "expected NoComputableNextFire, got {err:?}"
    );
}

#[tokio::test]
async fn a_scheduled_run_stores_max_attempts_and_links_the_tasks_options() {
    let fx = TaskSendFixture::new().await;
    let options_json = r#"{"timeout_micros":5000000,"retry_policy":{"max_retries":2,"intervals_micros":[60000000,120000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["UNHANDLED_EXCEPTION"]}}"#;
    let options_id: i32 = 9101;
    sql::query(
        "INSERT INTO horsies.horsies_task_options (options_id, options_digest, options) \
         VALUES ($1, $2, $3)",
    )
    .bind(options_id)
    .bind(uuid::Uuid::new_v4())
    .bind(options_json.as_bytes().to_vec())
    .execute(&fx.pool)
    .await
    .expect("insert task options");
    sql::query("UPDATE horsies.horsies_task_names SET options_id = $1 WHERE name = 'plain_task'")
        .bind(options_id)
        .execute(&fx.pool)
        .await
        .expect("link task options");

    let svc = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        SchedulerStop::new(),
    )
    .expect("service");
    svc.sync_code_schedules(
        "test-set",
        &[CodeScheduleInput {
            name: "sched.with_opts".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        }],
        None,
    )
    .await
    .expect("sync");

    fx.advance_clock(Duration::from_secs(65)).await;
    let report = svc.tick().await.expect("tick");
    assert_eq!(report.slots_fired, 1);

    let (max_attempts, run_options_id, stored_options): (i16, i32, Vec<u8>) = sql::query_as(
        "SELECT r.max_attempts, r.options_id, o.options \
         FROM horsies.horsies_task_runs r \
         JOIN horsies.horsies_task_names n ON n.task_name_id = r.task_name_id \
         JOIN horsies.horsies_task_options o ON o.options_id = r.options_id \
         WHERE n.name = 'plain_task'",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("task run");
    assert_eq!(max_attempts, 3, "1 initial attempt + 2 retries");
    assert_eq!(run_options_id, options_id);
    assert_eq!(stored_options, options_json.as_bytes());
}

#[tokio::test]
async fn a_tick_fires_a_due_slot_on_a_pool_of_one_connection() {
    let fx = TaskSendFixture::new().await;
    let one_conn_pool = session_core_pool_for_test_url(fx.pool.url(), 1);
    assert_eq!(one_conn_pool.status().max_size, 1);

    create_data_schedule(
        &one_conn_pool,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "sched.one_conn".to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "test one connection pool".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("plain_task"),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect("create schedule");

    fx.advance_clock(Duration::from_secs(65)).await;
    let report = run_scheduler_tick(
        &one_conn_pool,
        StatementLog::Off,
        None,
        &SchedulerConfig::default(),
    )
    .await
    .expect("tick on one connection");

    assert_eq!(report.slots_fired, 1);
    let view = get_schedule(&one_conn_pool, StatementLog::Off, "sched.one_conn")
        .await
        .expect("get schedule");
    assert_eq!(view.fire_count, 1);
    one_conn_pool.close();
}

#[tokio::test]
async fn a_failed_tick_is_logged_and_the_service_loop_ticks_again() {
    let fx = TaskSendFixture::new().await;
    let broken_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 1));
    broken_pool.close();
    let stop = SchedulerStop::new();
    let cfg = SchedulerConfig {
        check_interval_seconds: 1,
        ..Default::default()
    };
    let svc = SchedulerService::new(
        broken_pool,
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        cfg,
        stop.clone(),
    )
    .expect("service");

    let capture = crate::test_support::LogCapture::new();
    let _default = capture.set_default();
    let handle = tokio::spawn(async move { svc.run().await });

    tokio::time::timeout(Duration::from_secs(5), async {
        while capture
            .lines_starting(tracing::Level::WARN, "scheduler tick due-scan failed")
            .len()
            < 2
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("service logs at least two failed ticks");

    assert!(!handle.is_finished(), "failed ticks do not stop the loop");
    stop.stop();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("service stops")
        .expect("no panic");
}

#[tokio::test]
async fn a_schedule_config_change_recomputes_next_fire_and_keeps_the_run_record() {
    let fx = TaskSendFixture::new().await;
    let svc = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        SchedulerStop::new(),
    )
    .expect("service");
    let first = CodeScheduleInput {
        name: "sched.keep_record".to_owned(),
        pattern: interval_pattern(60),
        timezone: "UTC".to_owned(),
        target: task_target("plain_task"),
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };
    svc.sync_code_schedules("test-set", &[first], None)
        .await
        .expect("first sync");
    fx.advance_clock(Duration::from_secs(65)).await;
    let report = svc.tick().await.expect("tick");
    assert_eq!(report.slots_fired, 1);

    let before = get_schedule(&fx.core, StatementLog::Off, "sched.keep_record")
        .await
        .expect("get before");
    assert_eq!(before.fire_count, 1);
    assert!(before.last_fire_at.is_some());
    assert!(before.last_fire_subject_id.is_some());

    // Change the pattern; sync must recompute next_fire_at while keeping fire_count and last-fire facts.
    let updated = CodeScheduleInput {
        name: "sched.keep_record".to_owned(),
        pattern: interval_pattern(300),
        timezone: "UTC".to_owned(),
        target: task_target("plain_task"),
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };
    let synced = svc
        .sync_code_schedules("test-set", &[updated], None)
        .await
        .expect("second sync");
    assert_eq!(synced.upserted.len(), 1);

    let after = get_schedule(&fx.core, StatementLog::Off, "sched.keep_record")
        .await
        .expect("get after");
    assert_ne!(after.next_fire_at, before.next_fire_at);
    assert_eq!(after.fire_count, before.fire_count);
    assert_eq!(after.last_fire_at, before.last_fire_at);
    assert_eq!(after.last_fire_subject_id, before.last_fire_subject_id);
}

/// The scheduler service decodes the stored schedule input with its codec and
/// keys an input-field run limit from the target field.
#[tokio::test]
async fn a_scheduler_service_with_a_codec_fires_a_task_with_an_input_field_run_limit() {
    let fx = TaskSendFixture::new().await;
    let cmd = fx.mint_id_at_db_now().await;
    let created = create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "service.keyed.limit".to_owned(),
            command_id: cmd,
            operator_reason: "task with input-field limit".to_owned(),
            pattern: interval_pattern(60),
            timezone: "UTC".to_owned(),
            target: task_target("wait_per_field_task"),
            plain_input: br#"{"tenant":"acme"}"#.to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        },
        Some(&XorMaskCodec),
    )
    .await
    .unwrap();
    assert!(matches!(
        created,
        crate::broker::schedules::CreateDataScheduleOutcome::Applied { .. }
    ));
    fx.advance_clock(Duration::from_secs(65)).await;
    let service = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4)),
        StatementLog::Off,
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        SchedulerStop::new(),
    )
    .expect("service")
    .with_codec(Some(Arc::new(XorMaskCodec) as Arc<dyn ValueCodec>));
    let report = service.tick().await.expect("tick");
    assert_eq!(report.slots_fired, 1);
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let run_id: uuid::Uuid = sql::query_scalar("SELECT id FROM horsies.horsies_task_runs LIMIT 1")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let stored: Option<uuid::Uuid> =
        sql::query_scalar("SELECT limit_key_digest FROM horsies.horsies_task_runs WHERE id = $1")
            .bind(run_id)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(
        stored,
        Some(
            DeclaredRunLimitBinding::input_field("wait_per_field", "tenant", br#""acme""#)
                .limit_key_digest
        )
    );
}
