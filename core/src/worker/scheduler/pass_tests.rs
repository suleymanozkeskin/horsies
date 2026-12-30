//! Live PostgreSQL tests of the passes of the scheduler over the due
//! schedules. Each due schedule has one turn in a pass, so neither a schedule
//! that cannot fire nor a schedule with a long backlog keeps another schedule
//! from its turn; a schedule that is refused at each fire time moves on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::tests::register_unserved_mode_task;
use crate::worker::scheduler::service::{
    run_scheduler_tick, SchedulerConfig, SchedulerService, SchedulerStop,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use perennial_core_store::broker::pools::{
    open_pools_with_held_pump_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::broker::schedules::{
    create_data_schedule, CreateDataScheduleOutcome, CreateDataScheduleRequest, ScheduleTarget,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::LogCapture;

const MINUTE: Duration = Duration::from_secs(60);

/// The longest wait of a test for a run of the scheduler loop.
const RUN_WAIT_LIMIT: Duration = Duration::from_secs(20);

/// A tick that reads `schedules` due schedules, one page of them, and fires
/// `fire_times` fire times of each.
fn small_ticks(schedules: usize, fire_times: usize) -> SchedulerConfig {
    SchedulerConfig {
        check_interval_seconds: 1,
        due_scan_batch_size: schedules,
        fire_batch_size: fire_times,
        max_schedules_per_tick: schedules,
    }
}

/// A schedule of a test: `task` with `input` each `every`.
struct Scheduled<'a> {
    name: &'a str,
    task: &'a str,
    input: &'a [u8],
    every: Duration,
    retention_class_id: i16,
    catch_up: i32,
}

impl<'a> Scheduled<'a> {
    /// `task` each minute with an empty input, in the class that is kept
    /// forever (it has no id ranges), one missed fire time at most.
    fn each_minute(fx: &TaskSendFixture, name: &'a str, task: &'a str) -> Self {
        Self {
            name,
            task,
            input: b"{}",
            every: MINUTE,
            retention_class_id: fx.forever_class,
            catch_up: 1,
        }
    }

    async fn create(self, fx: &TaskSendFixture) -> i32 {
        let request = CreateDataScheduleRequest {
            name: self.name.to_owned(),
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "a pass test".to_owned(),
            pattern: SchedulePattern::Interval(IntervalSchedule { every: self.every }),
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Task {
                task_name: self.task.to_owned(),
                priority: None,
                deadline_after: None,
            },
            plain_input: self.input.to_vec(),
            retention_class_id: self.retention_class_id,
            catch_up: self.catch_up,
        };
        match create_data_schedule(&fx.core, StatementLog::Off, &request, None)
            .await
            .unwrap_or_else(|refused| panic!("create {}: {refused}", self.name))
        {
            CreateDataScheduleOutcome::Applied {
                schedule_name_id, ..
            } => schedule_name_id,
            other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
            | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
                panic!("expected a new schedule, got {other:?}")
            }
        }
    }
}

/// Moves the clock to noon (UTC) five days from now. No id range is made for
/// that day yet, and no step of a test comes near its end.
async fn five_days_later(fx: &TaskSendFixture) {
    let now = fx.db_now().await;
    let noon = (now.date_naive() + chrono::Days::new(5))
        .and_hms_opt(12, 0, 0)
        .expect("a noon")
        .and_utc();
    let ahead = (noon - now).to_std().expect("the noon is ahead");
    let _noon = fx.advance_clock(ahead).await;
}

/// Makes `task` a database step task, as a registration of a later deploy
/// does: it has no queue any more, and no fire can send it.
async fn redeploy_as_a_database_step_task(fx: &TaskSendFixture, task: &str) {
    let changed = sql::query(
        "UPDATE perennial.perennial_task_names \
         SET kind = 2, queue_id = NULL, execution_mode = NULL, retention_class_id = NULL \
         WHERE name = $1",
    )
    .bind(task)
    .execute(&fx.pool)
    .await
    .expect("register the task again");
    assert_eq!(changed.rows_affected(), 1);
}

/// The number of runs of `schedule`.
async fn runs_of(fx: &TaskSendFixture, schedule: i32) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .expect("count the runs of a schedule")
}

/// The scheduler loop of a worker, on a pool of its own.
struct RunningScheduler {
    pool: Arc<CorePool>,
    stop: SchedulerStop,
    run: tokio::task::JoinHandle<()>,
}

impl RunningScheduler {
    fn start(fx: &TaskSendFixture, config: SchedulerConfig) -> Self {
        let pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));
        let stop = SchedulerStop::new();
        let service = SchedulerService::new(
            Arc::clone(&pool),
            StatementLog::Off,
            open_pools_with_held_pump_for_test_url(fx.pool.url()),
            config,
            stop.clone(),
        )
        .expect("a scheduler");
        Self {
            pool,
            stop,
            run: tokio::spawn(async move { service.run().await }),
        }
    }

    /// Waits until `schedule` has a run; `false` after [`RUN_WAIT_LIMIT`].
    async fn makes_a_run_of(&self, fx: &TaskSendFixture, schedule: i32) -> bool {
        tokio::time::timeout(RUN_WAIT_LIMIT, async {
            while runs_of(fx, schedule).await == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok()
    }

    async fn stop(self) {
        self.stop.stop();
        tokio::time::timeout(RUN_WAIT_LIMIT, self.run)
            .await
            .expect("the scheduler loop stops")
            .expect("the scheduler loop did not panic");
        self.pool.close();
    }
}

/// Three schedules that cannot fire: the id range of today is not made for two of
/// them, which stay due, and a later deploy made the task of the third one a
/// database step task, so its fire is refused. A tick reads two schedules, the
/// oldest due ones first.
#[tokio::test]
async fn schedules_that_cannot_fire_never_keep_another_schedule_from_its_turn() {
    let fx = TaskSendFixture::new().await;
    for name in ["stuck.range.one", "stuck.range.two"] {
        let _stuck = Scheduled {
            retention_class_id: fx.period_14d_class,
            ..Scheduled::each_minute(&fx, name, "plain_task")
        }
        .create(&fx)
        .await;
    }
    let _stuck = Scheduled::each_minute(&fx, "stuck.target", "shared_task")
        .create(&fx)
        .await;
    redeploy_as_a_database_step_task(&fx, "shared_task").await;
    five_days_later(&fx).await;
    let stuck = run_scheduler_tick(
        &fx.core,
        StatementLog::Off,
        None,
        &SchedulerConfig::default(),
    )
    .await
    .expect("a tick");
    assert_eq!(
        (
            stuck.slots_deferred,
            stuck.slots_refused,
            stuck.failures.len(),
            stuck.slots_fired
        ),
        (2, 1, 0, 0),
        "{stuck:?}"
    );
    let healthy = Scheduled::each_minute(&fx, "healthy", "plain_task")
        .create(&fx)
        .await;
    let _now = fx.advance_clock(MINUTE + Duration::from_secs(5)).await;

    let scheduler = RunningScheduler::start(&fx, small_ticks(2, 1));
    let fired = scheduler.makes_a_run_of(&fx, healthy).await;
    scheduler.stop().await;

    assert!(
        fired,
        "the healthy schedule had no turn in {RUN_WAIT_LIMIT:?} beside three schedules that cannot fire"
    );
}

/// The loop pauses for its check interval (one second here) after a pass in
/// which no schedule could fire, also when a tick read as many schedules as it
/// reads at most.
#[tokio::test]
async fn a_pass_of_schedules_that_cannot_fire_ends_in_the_pause_of_the_loop() {
    let fx = TaskSendFixture::new().await;
    for name in ["stuck.range.one", "stuck.range.two"] {
        let _stuck = Scheduled {
            retention_class_id: fx.period_14d_class,
            ..Scheduled::each_minute(&fx, name, "plain_task")
        }
        .create(&fx)
        .await;
    }
    five_days_later(&fx).await;
    let two_turns = {
        let before = fx.core.statements_sent();
        let tick = run_scheduler_tick(&fx.core, StatementLog::Off, None, &small_ticks(2, 1))
            .await
            .expect("a tick");
        assert_eq!((tick.slots_deferred, tick.schedules_scanned), (2, 2));
        fx.core.statements_sent() - before
    };

    let scheduler = RunningScheduler::start(&fx, small_ticks(2, 1));
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let sent = scheduler.pool.statements_sent();
    scheduler.stop().await;

    let passes = sent / two_turns;
    assert!(sent > 0, "the loop ran");
    assert!(
        passes <= 4,
        "{passes} passes in 2.5 seconds with a pause of one second after each pass"
    );
}

/// A schedule each second that catches up each fire time is due at a time
/// before the other schedule until its whole backlog is fired.
#[tokio::test]
async fn a_schedule_with_a_long_backlog_never_keeps_another_schedule_from_its_turn() {
    let fx = TaskSendFixture::new().await;
    let backlog = Scheduled {
        every: Duration::from_secs(1),
        catch_up: i32::MAX,
        ..Scheduled::each_minute(&fx, "backlog", "plain_task")
    }
    .create(&fx)
    .await;
    let other = Scheduled::each_minute(&fx, "other", "plain_task")
        .create(&fx)
        .await;
    let _now = fx.advance_clock(MINUTE + Duration::from_secs(5)).await;

    let scheduler = RunningScheduler::start(&fx, small_ticks(1, 1));
    let fired = scheduler.makes_a_run_of(&fx, other).await;
    scheduler.stop().await;

    assert!(fired, "the other schedule has a run");
    let backlog_runs_before: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_runs \
         WHERE schedule_name_id = $1 \
           AND sent_at < (SELECT min(sent_at) FROM perennial.perennial_task_runs WHERE schedule_name_id = $2)",
    )
    .bind(backlog)
    .bind(other)
    .fetch_one(&fx.pool)
    .await
    .expect("count the backlog runs before the other schedule");
    assert_eq!(
        backlog_runs_before, 1,
        "each schedule has one turn in the first pass"
    );
}

/// Occupies the one place of the limit `refuse_whole`, which refuses when it
/// is full.
async fn occupy_the_refusing_limit(fx: &TaskSendFixture) {
    let mut holder = TaskSendItem::new("refuse_whole_task", fx.forever_class, b"{}".to_vec());
    holder.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    let prepared = prepare_task_send(&holder, &PrepareSendConfig::default()).expect("prepare");
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("occupy the place");
}

/// Stores an input that is no JSON object for `schedule`.
async fn make_the_stored_input_unreadable(fx: &TaskSendFixture, schedule: i32) {
    let mut stored = vec![CODEC_HEADER_PLAIN];
    stored.extend_from_slice(b"42");
    let changed = sql::query(
        "UPDATE perennial.perennial_schedule_definitions SET input = $2 WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .bind(stored)
    .execute(&fx.pool)
    .await
    .expect("store the input");
    assert_eq!(changed.rows_affected(), 1);
}

/// One schedule for each cause that can refuse each fire time of a schedule.
async fn schedules_refused_each_time(fx: &TaskSendFixture) -> Vec<(i32, ScheduleRefusalCause)> {
    register_unserved_mode_task(fx).await;
    occupy_the_refusing_limit(fx).await;
    let over_one_kibibyte = format!("\"{}\"", "a".repeat(2_000));
    let limit = Scheduled::each_minute(fx, "refused.limit", "refuse_whole_task");
    let queue = Scheduled::each_minute(fx, "refused.queue", "unserved_mode_task");
    let size = Scheduled {
        input: over_one_kibibyte.as_bytes(),
        ..Scheduled::each_minute(fx, "refused.size", "plain_task")
    };
    let key = Scheduled::each_minute(fx, "refused.key", "wait_per_field_task");
    let input = Scheduled {
        input: br#"{"tenant":"acme"}"#,
        ..Scheduled::each_minute(fx, "refused.input", "wait_per_field_task")
    };
    let mut made = Vec::new();
    for (schedule, cause) in [
        (limit, ScheduleRefusalCause::RunLimitFull),
        (queue, ScheduleRefusalCause::QueueNotServedForTaskMode),
        (size, ScheduleRefusalCause::ValueOverRegisteredLimit),
        (key, ScheduleRefusalCause::LimitKeyInvalid),
        (input, ScheduleRefusalCause::StoredInputUnreadable),
    ] {
        let id = schedule.create(fx).await;
        if cause == ScheduleRefusalCause::StoredInputUnreadable {
            make_the_stored_input_unreadable(fx, id).await;
        }
        made.push((id, cause));
    }
    sql::query("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .execute(&fx.pool)
        .await
        .expect("lower the registered limit");
    made
}

#[tokio::test]
async fn a_schedule_that_is_refused_at_each_fire_time_moves_on_and_stops_no_other_schedule() {
    let fx = TaskSendFixture::new().await;
    let refused = schedules_refused_each_time(&fx).await;
    let healthy = Scheduled::each_minute(&fx, "healthy", "plain_task")
        .create(&fx)
        .await;
    let _now = fx.advance_clock(Duration::from_secs(5)).await;

    for minute in 1..=3 {
        let _now = fx.advance_clock(MINUTE).await;
        let tick = run_scheduler_tick(
            &fx.core,
            StatementLog::Off,
            None,
            &SchedulerConfig::default(),
        )
        .await
        .expect("a tick");
        assert_eq!(
            (tick.slots_refused, tick.slots_fired, tick.failures.len()),
            (refused.len(), 1, 0),
            "minute {minute}: {tick:?}"
        );
    }

    assert_eq!(runs_of(&fx, healthy).await, 3);
    for (schedule, cause) in refused {
        let causes: Vec<i16> = sql::query_scalar(
            "SELECT refusal_cause FROM perennial.perennial_schedule_fire_refusals \
             WHERE schedule_name_id = $1 ORDER BY fire_time",
        )
        .bind(schedule)
        .fetch_all(&fx.pool)
        .await
        .expect("read the refused fires");
        assert_eq!(causes, vec![cause.to_db_code(); 3], "{cause}");
        let next_fire_at: DateTime<Utc> = sql::query_scalar(
            "SELECT next_fire_at FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1",
        )
        .bind(schedule)
        .fetch_one(&fx.pool)
        .await
        .expect("read the next fire time");
        assert!(next_fire_at > fx.db_now().await, "{cause}: it moved on");
    }
}

/// A scheduler service with its statements in the log, on a pool of its own.
fn logged_service(fx: &TaskSendFixture) -> SchedulerService {
    SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2)),
        StatementLog::Info,
        open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        SchedulerStop::new(),
    )
    .expect("a scheduler")
}

/// Exact-count test: counting refused fires reuses the schedule name and
/// owner already joined by `SCAN_DUE_SCHEDULES`, issuing 0 `READ_SCHEDULE_NAME`
/// queries regardless of how many fire times or schedules were refused.
#[tokio::test]
async fn a_tick_that_refuses_many_fire_times_of_one_schedule_reads_its_name_once() {
    let fx = TaskSendFixture::new().await;
    register_unserved_mode_task(&fx).await;
    let _refused = Scheduled {
        catch_up: 5,
        ..Scheduled::each_minute(&fx, "refused.backlog", "unserved_mode_task")
    }
    .create(&fx)
    .await;
    let _now = fx.advance_clock(5 * MINUTE + Duration::from_secs(5)).await;
    let service = logged_service(&fx);
    let capture = LogCapture::new();
    let tick = {
        let _installed = capture.set_default();
        service.tick().await.expect("a tick")
    };

    assert_eq!(tick.slots_refused, 5, "{tick:?}");
    let name_reads = capture
        .events()
        .iter()
        .filter(|event| event.target == "perennial.sql")
        .filter(|event| event.field("statement") == Some("scheduler_read_refused_schedule_name"))
        .count();
    assert_eq!(name_reads, 0);
}

#[tokio::test]
async fn a_deferred_fire_is_logged_once_with_its_schedule_and_its_fire_time() {
    let fx = TaskSendFixture::new().await;
    let schedule = Scheduled {
        retention_class_id: fx.period_14d_class,
        ..Scheduled::each_minute(&fx, "late.range", "plain_task")
    }
    .create(&fx)
    .await;
    five_days_later(&fx).await;
    let service = logged_service(&fx);
    let capture = LogCapture::new();
    {
        let _installed = capture.set_default();
        for _ in 0..3 {
            let tick = service.tick().await.expect("a tick");
            assert_eq!(tick.slots_deferred, 1, "{tick:?}");
        }
    }

    let deferred_at: DateTime<Utc> = sql::query_scalar(
        "SELECT next_fire_at FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1",
    )
    .bind(schedule)
    .fetch_one(&fx.pool)
    .await
    .expect("read the deferred fire time");
    let start = format!("the fire of schedule late.range at {deferred_at} is deferred");
    let warned = capture.lines_starting(tracing::Level::WARN, &start);
    assert_eq!(warned.len(), 1, "{:?}", capture.events());
    let start = format!("the fire of schedule late.range at {deferred_at} is still deferred");
    let repeated = capture.lines_starting(tracing::Level::DEBUG, &start);
    assert_eq!(repeated.len(), 2, "{:?}", capture.events());
}
