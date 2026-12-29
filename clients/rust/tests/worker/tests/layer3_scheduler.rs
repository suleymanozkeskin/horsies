//! Layer 3: live v0.9 scheduler firing interval & args schedules, schedule
//! state/list/pause/resume/fire_now/fires operations.

use std::time::Duration;

use perennial::{Fire, PageRequest, RunId, ScheduleStateCode, Task};
use perennial_test_support::poll;
use perennial_test_support::rows;
use perennial_test_worker::harness::{Must, Suite, succeeded};
use perennial_test_worker::instance::{
    Instance, Profile, SCHEDULE_CRON_EVERY_MINUTE, SCHEDULE_SIMPLE_INTERVAL, SCHEDULE_WITH_ARGS,
    SCHEDULED_VALUE,
};
use perennial_test_worker::tasks::scheduled::ScheduledWithArgs;
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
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
        .must("read simple schedule state");
    assert_eq!(simple_state.state, ScheduleStateCode::Firing);
    let args_state = suite
        .app
        .schedules()
        .state(SCHEDULE_WITH_ARGS)
        .await
        .must("read args schedule state");
    assert_eq!(args_state.state, ScheduleStateCode::Firing);

    suite
        .app
        .schedules()
        .pause(SCHEDULE_CRON_EVERY_MINUTE, "layer3 pause")
        .await
        .must("pause cron schedule");
    let state = suite
        .app
        .schedules()
        .state(SCHEDULE_CRON_EVERY_MINUTE)
        .await
        .must("read cron state");
    assert_eq!(state.state, ScheduleStateCode::Paused);

    suite
        .app
        .schedules()
        .resume(SCHEDULE_CRON_EVERY_MINUTE, "layer3 resume")
        .await
        .must("resume cron schedule");
    let now = suite
        .app
        .ops()
        .database_time()
        .await
        .must("read database time");
    let valid_fire = perennial::SchedulePattern::cron("* * * * *")
        .fire_times(
            chrono_tz::Tz::UTC,
            now,
            now + chrono::Duration::minutes(2),
            1,
        )
        .must("compute valid cron fire time")[0];
    suite
        .app
        .schedules()
        .fire(SCHEDULE_CRON_EVERY_MINUTE, valid_fire, "layer3 manual fire")
        .await
        .must("fire cron schedule");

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
        .must("read schedule fires");
    assert!(!fires.items.is_empty());
}

#[tokio::test]
#[serial]
async fn test_schedule_life() {
    let suite = Suite::start(BIN, Instance::Scheduler).await;
    let _worker = suite.worker(Profile::Isolated2).await;
    let mut scheduler = suite.scheduler().await;
    let client = suite.client().await;

    // (a) the schedules of the code are firing, and a restart of the scheduler keeps their state: the next fire
    // time of the cron schedule is never moved back.
    let before = suite
        .app
        .schedules()
        .state(SCHEDULE_CRON_EVERY_MINUTE)
        .await
        .must("read the cron state");
    assert_eq!(before.state, ScheduleStateCode::Firing);
    let next_before = before
        .next_fire_at
        .must("a firing schedule has a next fire time");
    let _end = scheduler.stop().await;
    let _scheduler = suite.scheduler().await;
    let after = suite
        .app
        .schedules()
        .state(SCHEDULE_CRON_EVERY_MINUTE)
        .await
        .must("read the cron state after the restart");
    assert_eq!(after.state, ScheduleStateCode::Firing);
    let next_after = after
        .next_fire_at
        .must("a firing schedule has a next fire time after the restart");
    assert!(
        next_after >= next_before,
        "the restart moved the next fire time back: {next_before} then {next_after}"
    );

    // (d) a fired run holds the input of its schedule and completes with the product of it.
    let fired = poll::poll_until(FIRE_WAIT, "the schedule with args fired", async || {
        let page = suite
            .app
            .schedules()
            .fires(SCHEDULE_WITH_ARGS, None, None, PageRequest::first(20))
            .await
            .ok()?;
        page.items.into_iter().find_map(|fire| match fire {
            Fire::Fired {
                run_id: RunId::Task(id),
                ..
            } => Some(id),
            Fire::Fired { .. } | Fire::Refused(_) => None,
        })
    })
    .await;
    let run = ScheduledWithArgs::ref_of(fired);
    assert_eq!(
        suite
            .app
            .input(&run)
            .await
            .must("input of a fired run")
            .value,
        SCHEDULED_VALUE
    );
    assert_eq!(
        succeeded(&suite.app, &run, FIRE_WAIT).await,
        SCHEDULED_VALUE * 2
    );

    // (c) a paused schedule fires nothing; a resumed one fires again.
    suite
        .app
        .schedules()
        .pause(SCHEDULE_SIMPLE_INTERVAL, "layer3 pause")
        .await
        .must("pause the interval schedule");
    tokio::time::sleep(Duration::from_secs(4)).await;
    let paused_at = rows::read_tasks_named(&client, "e2e_scheduled_simple")
        .await
        .len();
    poll::never_during(
        Duration::from_secs(7),
        "a paused schedule fires",
        async || {
            rows::read_tasks_named(&client, "e2e_scheduled_simple")
                .await
                .len()
                > paused_at
        },
    )
    .await;
    suite
        .app
        .schedules()
        .resume(SCHEDULE_SIMPLE_INTERVAL, "layer3 resume")
        .await
        .must("resume the interval schedule");
    poll::poll_until(FIRE_WAIT, "a resumed schedule fires again", async || {
        (rows::read_tasks_named(&client, "e2e_scheduled_simple")
            .await
            .len()
            > paused_at)
            .then_some(())
    })
    .await;

    // (g) the cron schedule fires at the next minute boundary by itself, with no manual fire.
    poll::poll_until(
        Duration::from_secs(80),
        "the cron schedule fires by itself",
        async || {
            (rows::count_tasks(&client, "e2e_cron_task", "COMPLETED").await >= 1).then_some(())
        },
    )
    .await;
}
