//! The race of the stop of a scheduler against its tick. A tick gives each
//! due schedule its turn, one after the other, and each turn is one fire
//! transaction. A stop that comes during a turn waits for that transaction
//! and not for the rest of the tick: the stop of a worker waits for its
//! scheduler loop before it drains its children.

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

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::{
    open_pools_with_held_pump_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::broker::schedules::{
    create_data_schedule, CreateDataScheduleOutcome, CreateDataScheduleRequest, ScheduleTarget,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_worker::worker::scheduler::service::{
    SchedulerConfig, SchedulerService, SchedulerStop,
};

/// The longest time the loop may take to end after its last transaction.
const LOOP_END_LIMIT: Duration = Duration::from_secs(20);

/// A data schedule `name` of `plain_task` with a fire time every minute;
/// returns its id.
async fn minute_schedule(fx: &TaskSendFixture, name: &str) -> i32 {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a race test".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };
    match create_data_schedule(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("create the schedule")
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

#[tokio::test]
async fn a_stop_during_a_tick_ends_the_loop_after_the_fire_under_way() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let first = minute_schedule(&fx, "first").await;
    let later = [
        minute_schedule(&fx, "second").await,
        minute_schedule(&fx, "third").await,
    ];
    let _now = fx.advance_clock(Duration::from_secs(90)).await;
    let holder = Holder::connect(fx.pool.url()).await;
    holder.begin().await;
    let held = holder
        .query(
            "SELECT 1 FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1 FOR UPDATE",
            &[&first],
        )
        .await;
    assert_eq!(held.len(), 1, "the schedule has its state row");
    let stop = SchedulerStop::new();
    let service = SchedulerService::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2)),
        StatementLog::Off,
        open_pools_with_held_pump_for_test_url(fx.pool.url()),
        SchedulerConfig::default(),
        stop.clone(),
    )
    .expect("a scheduler");

    let scheduler_loop = tokio::spawn(async move { service.run().await });
    let _fire_waits = wait_until_blocked_by(&observer, holder.pid(), LockWait::Row).await;
    stop.stop();
    holder.rollback().await;
    tokio::time::timeout(LOOP_END_LIMIT, scheduler_loop)
        .await
        .expect("the loop ends")
        .expect("the loop did not panic");

    let runs_sql = "SELECT count(*) FROM perennial.perennial_task_runs WHERE schedule_name_id = $1";
    assert_eq!(
        count(&observer, runs_sql, &[&first]).await,
        1,
        "the fire under way commits its run"
    );
    for schedule in later {
        assert_eq!(
            count(&observer, runs_sql, &[&schedule]).await,
            0,
            "a schedule after the stop has no turn"
        );
    }
}
