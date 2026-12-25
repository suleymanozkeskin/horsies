//! A code schedule that the newest registration does not list: it has no
//! definition, and its state row stays with the pause and the counts. It never
//! fires, a command on it is refused as on a removed schedule, and the schedule
//! goes on with its pause when a later registration lists it again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::*;
use crate::core::config::IntervalSchedule;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::scheduler::state::read_due_schedules;

/// The schedule that a registration removes.
const NAME: &str = "removed";

/// A schedule that stays in the registry.
const KEPT: &str = "kept";

/// The time between two fire times of the schedule.
const EVERY: Duration = Duration::from_secs(60);

fn every_minute() -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule { every: EVERY })
}

fn plain_task() -> ScheduleTarget {
    ScheduleTarget::Task {
        task_name: "plain_task".to_owned(),
        priority: None,
        deadline_after: None,
    }
}

/// Registers the code schedules of a build that lists `names`.
async fn register(fx: &TaskSendFixture, names: &[&str]) {
    let listed: Vec<CodeScheduleInput> = names
        .iter()
        .map(|name| CodeScheduleInput {
            name: (*name).to_owned(),
            pattern: every_minute(),
            timezone: "UTC".to_owned(),
            target: plain_task(),
            plain_input: b"{}".to_vec(),
            retention_class_id: fx.period_14d_class,
            catch_up: 1,
        })
        .collect();
    let _registered = sync_code_schedules(&fx.core, StatementLog::Off, "test-set", &listed, None)
        .await
        .expect("register the code schedules");
}

/// Leaves the schedule [`NAME`] as a registration that does not list it: the
/// state row with no definition.
async fn remove_definition(fx: &TaskSendFixture) {
    let removed = sql::query(
        "DELETE FROM horsies.horsies_schedule_definitions d \
         USING horsies.horsies_schedule_names n \
         WHERE n.schedule_name_id = d.schedule_name_id AND n.name = $1",
    )
    .bind(NAME)
    .execute(&fx.pool)
    .await
    .expect("delete the definition");
    assert_eq!(removed.rows_affected(), 1);
}

async fn pause(fx: &TaskSendFixture) -> Result<PauseScheduleOutcome, ScheduleError> {
    let request = PauseScheduleRequest {
        name: NAME.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a holiday".to_owned(),
    };
    pause_schedule(&fx.core, StatementLog::Off, &request).await
}

async fn schedule(fx: &TaskSendFixture) -> ScheduleRecord {
    get_schedule(&fx.core, StatementLog::Off, NAME)
        .await
        .expect("read the schedule")
}

/// The count of the operator commands that applied, and the stored firing state
/// of the schedule [`NAME`].
async fn commands_and_firing_state(fx: &TaskSendFixture) -> (i64, i16) {
    let commands: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_operator_commands")
        .fetch_one(&fx.pool)
        .await
        .expect("count the operator commands");
    let firing_state: i16 = sql::query_scalar(
        "SELECT s.firing_state FROM horsies.horsies_schedule_state s \
         JOIN horsies.horsies_schedule_names n USING (schedule_name_id) WHERE n.name = $1",
    )
    .bind(NAME)
    .fetch_one(&fx.pool)
    .await
    .expect("read the firing state");
    (commands, firing_state)
}

#[tokio::test]
async fn a_removed_code_schedule_is_not_due_and_does_not_fire() {
    let fx = TaskSendFixture::new().await;
    register(&fx, &[NAME, KEPT]).await;
    let removed = schedule(&fx).await.schedule_name_id;
    remove_definition(&fx).await;
    let _now = fx.advance_clock(EVERY * 2).await;

    let fired = fire_schedule_slot(&fx.core, StatementLog::Off, None, removed, 32)
        .await
        .expect("a fire of the removed schedule");
    assert_eq!(fired, FireScheduleSlotOutcome::NotFoundOrRemoved);
    let due: Vec<String> = read_due_schedules(&fx.core, StatementLog::Off, None, 100)
        .await
        .expect("read the due schedules")
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    assert_eq!(
        due,
        vec![KEPT.to_owned()],
        "a tick reads no schedule that cannot fire"
    );
}

#[tokio::test]
async fn a_pause_of_a_removed_code_schedule_is_refused_and_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    register(&fx, &[NAME]).await;
    remove_definition(&fx).await;

    let paused = pause(&fx).await;

    assert!(
        matches!(paused, Err(ScheduleError::ScheduleWasRemoved { .. })),
        "got {paused:?}"
    );
    assert_eq!(
        commands_and_firing_state(&fx).await,
        (0, SCHEDULE_FIRING_STATE_FIRING)
    );
}

#[tokio::test]
async fn a_resume_of_a_removed_code_schedule_is_refused_and_keeps_the_pause() {
    let fx = TaskSendFixture::new().await;
    register(&fx, &[NAME]).await;
    let _paused = pause(&fx).await.expect("pause the schedule");
    remove_definition(&fx).await;
    let request = ResumeScheduleRequest {
        name: NAME.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "the holiday is over".to_owned(),
    };

    let resumed = resume_schedule(&fx.core, StatementLog::Off, &request).await;

    assert!(
        matches!(resumed, Err(ScheduleError::ScheduleWasRemoved { .. })),
        "got {resumed:?}"
    );
    assert_eq!(
        commands_and_firing_state(&fx).await,
        (1, SCHEDULE_FIRING_STATE_PAUSED),
        "the one command is the pause"
    );
}

#[tokio::test]
async fn a_code_schedule_that_comes_back_keeps_its_pause_and_no_fire_time_of_its_absence() {
    let fx = TaskSendFixture::new().await;
    register(&fx, &[NAME]).await;
    let _paused = pause(&fx).await.expect("pause the schedule");
    let before = schedule(&fx).await;
    register(&fx, &[]).await;
    let now = fx.advance_clock(EVERY * 10).await;

    register(&fx, &[NAME]).await;

    let after = schedule(&fx).await;
    assert_eq!(
        (after.firing_state, after.paused_at, after.pause_command_id),
        (
            ScheduleFiringState::Paused,
            before.paused_at,
            before.pause_command_id
        ),
        "the pause is a fact of the operator, not of the definition"
    );
    assert!(
        after.next_fire_at > now,
        "the next fire time is {}, and the schedule came back at {now}",
        after.next_fire_at
    );
}

#[tokio::test]
async fn a_data_schedule_that_takes_the_name_of_a_removed_code_schedule_starts_with_no_pause() {
    let fx = TaskSendFixture::new().await;
    register(&fx, &[NAME]).await;
    let _paused = pause(&fx).await.expect("pause the schedule");
    remove_definition(&fx).await;
    let request = CreateDataScheduleRequest {
        name: NAME.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "run it as data".to_owned(),
        pattern: every_minute(),
        timezone: "UTC".to_owned(),
        target: plain_task(),
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };

    let created = create_data_schedule(&fx.core, StatementLog::Off, &request, None).await;

    assert!(
        matches!(created, Ok(CreateDataScheduleOutcome::Applied { .. })),
        "got {created:?}"
    );
    let record = schedule(&fx).await;
    assert_eq!(
        (record.owner, record.firing_state, record.pause_command_id),
        (ScheduleOwner::Data, ScheduleFiringState::Firing, None)
    );
}
