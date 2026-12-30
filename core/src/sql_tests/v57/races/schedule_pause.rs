//! The race of a schedule's pause against a fire of the schedule. Both lock
//! the schedule's state row first: a fire that holds it commits its run, and
//! the pause that waited for it applies after it, so the schedule's last
//! fire is that fire.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::harness::{count, wait_until_blocked_by, LockWait};
use super::support::{checkout_statement, pid_in};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_slot_in_tx, get_schedule, pause_schedule,
    CreateDataScheduleOutcome, CreateDataScheduleRequest, FireScheduleSlotOutcome, FireSlotOutcome,
    PauseScheduleOutcome, PauseScheduleRequest, ScheduleFiringState, ScheduleTarget,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The schedule of the race.
const SCHEDULE: &str = "pause.race";

/// A data schedule of `plain_task` with a fire time every minute; returns
/// its id.
async fn minute_schedule(fx: &TaskSendFixture) -> i32 {
    let request = CreateDataScheduleRequest {
        name: SCHEDULE.to_owned(),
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

/// The fire time of the one run that `outcome` fired.
fn fired_time(outcome: &FireScheduleSlotOutcome) -> DateTime<Utc> {
    match outcome {
        FireScheduleSlotOutcome::Processed { slots, .. } => match slots.as_slice() {
            [FireSlotOutcome::Fired { fire_time, .. }] => *fire_time,
            other => panic!("expected one fired run, got {other:?}"),
        },
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a fire, got {other:?}")
        }
    }
}

#[tokio::test]
async fn a_pause_that_waits_for_a_held_fire_applies_after_it_and_the_schedule_names_that_fire_last()
{
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let schedule = minute_schedule(&fx).await;
    let _now = fx.advance_clock(Duration::from_secs(90)).await;
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let scheduler = pid_in(&mut tx, deadline).await;
    let (fired, commits, _notify) =
        fire_schedule_slot_in_tx(&mut tx, StatementLog::Off, schedule, 1, deadline)
            .await
            .expect("the fire");
    assert!(commits, "a fire that wrote a run commits");
    let fire_time = fired_time(&fired);
    let pause = PauseScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a race test".to_owned(),
    };
    let (paused, ()) = tokio::join!(pause_schedule(&fx.core, StatementLog::Off, &pause), async {
        let _pause_waits = wait_until_blocked_by(&observer, scheduler, LockWait::Row).await;
        tx.commit(deadline).await.expect("commit the fire");
    });
    assert!(
        matches!(paused, Ok(PauseScheduleOutcome::Applied { .. })),
        "got {paused:?}"
    );
    let record = get_schedule(&fx.core, StatementLog::Off, SCHEDULE)
        .await
        .expect("read the schedule");
    assert_eq!(record.firing_state, ScheduleFiringState::Paused);
    assert_eq!(
        record.last_fire_at,
        Some(fire_time),
        "the pause comes after the fire"
    );
    assert_eq!(record.fire_count, 1);
    assert_eq!(
        record.skipped_since_fire, 0,
        "the fire that held the row skipped nothing"
    );
    let runs = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE schedule_name_id = $1",
        &[&schedule],
    )
    .await;
    assert_eq!(runs, 1);
}
