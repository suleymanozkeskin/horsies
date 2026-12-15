//! Layer 3: live v0.9 scheduler firing interval & args schedules, schedule
//! state/list/pause/resume/fire_now/fires operations.

use std::time::Duration;

use horsies::{PageRequest, ScheduleStateCode};
use horsies_test_support::poll;
use horsies_test_support::rows;
use horsies_test_worker::harness::Suite;
use horsies_test_worker::instance::{
    Instance, Profile, SCHEDULE_CRON_EVERY_MINUTE, SCHEDULE_SIMPLE_INTERVAL, SCHEDULE_WITH_ARGS,
};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const FIRE_WAIT: Duration = Duration::from_secs(20);

#[tokio::test]
#[serial]
async fn test_scheduler_fires_interval_and_args_schedules_and_supports_control() {
    let suite = Suite::start(BIN, Instance::Scheduler).await;
    let _worker = suite.worker(Profile::Isolated2).await;
    let _scheduler = suite.scheduler().await;

    let client = suite.client().await;
    poll::poll_until(
        FIRE_WAIT,
        "interval and args schedules complete at least once",
        async || {
            let simple_done = rows::count_tasks(&client, "e2e_scheduled_simple", "COMPLETED").await;
            let args_done =
                rows::count_tasks(&client, "e2e_scheduled_with_args", "COMPLETED").await;
            (simple_done >= 1 && args_done >= 1).then_some(())
        },
    )
    .await;

    let simple_state = suite
        .app
        .schedules()
        .state(SCHEDULE_SIMPLE_INTERVAL)
        .await
        .expect("read simple schedule state");
    assert_eq!(simple_state.state, ScheduleStateCode::Firing);
    let args_state = suite
        .app
        .schedules()
        .state(SCHEDULE_WITH_ARGS)
        .await
        .expect("read args schedule state");
    assert_eq!(args_state.state, ScheduleStateCode::Firing);

    suite
        .app
        .schedules()
        .pause(SCHEDULE_CRON_EVERY_MINUTE, "layer3 pause")
        .await
        .expect("pause cron schedule");
    let state = suite
        .app
        .schedules()
        .state(SCHEDULE_CRON_EVERY_MINUTE)
        .await
        .expect("read cron state");
    assert_eq!(state.state, ScheduleStateCode::Paused);

    suite
        .app
        .schedules()
        .resume(SCHEDULE_CRON_EVERY_MINUTE, "layer3 resume")
        .await
        .expect("resume cron schedule");
    let now = suite
        .app
        .ops()
        .database_time()
        .await
        .expect("read database time");
    let valid_fire = horsies::SchedulePattern::cron("* * * * *")
        .fire_times(
            chrono_tz::Tz::UTC,
            now,
            now + chrono::Duration::minutes(2),
            1,
        )
        .expect("compute valid cron fire time")[0];
    let _fired = suite
        .app
        .schedules()
        .fire(SCHEDULE_CRON_EVERY_MINUTE, valid_fire, "layer3 manual fire")
        .await
        .expect("fire cron schedule");

    poll::poll_until(FIRE_WAIT, "manual fire completes", async || {
        let done = rows::count_tasks(&client, "e2e_cron_task", "COMPLETED").await;
        (done >= 1).then_some(())
    })
    .await;

    let fires = suite
        .app
        .schedules()
        .fires(SCHEDULE_SIMPLE_INTERVAL, None, None, PageRequest::first(20))
        .await
        .expect("read schedule fires");
    assert!(!fires.items.is_empty());
}
