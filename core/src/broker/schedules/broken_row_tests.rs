//! A stored row of a schedule that breaks its contract is an error that names the
//! row: the fire of its schedule fails and the other schedules fire, and the list
//! of the fires answers no page.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::{
    create_data_schedule, list_fires, CreateDataScheduleRequest, ScheduleError,
    ScheduleFiresPageRequest, ScheduleTarget, StatementLog,
};
use crate::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::scheduler::service::{run_scheduler_tick, SchedulerConfig};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};

/// Creates the schedule `name` that sends `plain_task` each minute.
async fn create_schedule(fx: &TaskSendFixture, name: &str) {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a broken row test".to_owned(),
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
        retention_class_id: fx.forever_class,
        catch_up: 1,
    };
    let _created = create_data_schedule(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("create the schedule");
}

/// The definition of one of two due schedules breaks its CHECK. The tick
/// reports the failure of that schedule with the broken fact, and fires the
/// other one.
async fn a_tick_fails_only_the_schedule_broken_by(broken: &str, text: &str) {
    let fx = TaskSendFixture::new().await;
    create_schedule(&fx, "broken").await;
    create_schedule(&fx, "healthy").await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let checks = ["perennial_schedule_definitions_shape"];
    lift_checks(&client, "perennial_schedule_definitions", &checks).await;
    let update = format!(
        "UPDATE perennial.perennial_schedule_definitions SET {broken} WHERE schedule_name_id = \
         (SELECT schedule_name_id FROM perennial.perennial_schedule_names WHERE name = 'broken')"
    );
    change_one_row(&client, &update, &[]).await;
    let _now = fx.advance_clock(Duration::from_secs(65)).await;

    let config = SchedulerConfig::default();
    let report = run_scheduler_tick(&fx.core, StatementLog::Off, None, &config)
        .await
        .expect("a tick");

    assert_eq!(report.slots_fired, 1, "{report:?}");
    let [failure] = report.failures.as_slice() else {
        panic!("one schedule is broken: {report:?}");
    };
    assert!(failure.error.starts_with(text), "{}", failure.error);
}

#[tokio::test]
async fn a_definition_outside_its_check_is_the_failure_of_its_own_schedule_in_a_tick() {
    let text = "schedule \"broken\" has the target kind 9, outside its CHECK";
    a_tick_fails_only_the_schedule_broken_by("target_kind = 9", text).await;
}

#[tokio::test]
async fn a_definition_with_the_wrong_target_is_the_failure_of_its_own_schedule_in_a_tick() {
    let text = "schedule \"broken\" breaks its contract: its target kind Workflow comes with the \
                task Some(";
    a_tick_fails_only_the_schedule_broken_by("target_kind = 2", text).await;
}

/// The cause of a refused fire is outside its CHECK. The list says which fire is
/// broken.
#[tokio::test]
async fn a_refused_fire_with_a_broken_cause_is_an_error_of_the_list() {
    let fx = TaskSendFixture::new().await;
    create_schedule(&fx, "broken").await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let checks = ["perennial_schedule_fire_refusals_shape"];
    lift_checks(&client, "perennial_schedule_fire_refusals", &checks).await;
    change_one_row(
        &client,
        "INSERT INTO perennial.perennial_schedule_fire_refusals \
             (fire_time, refused_at, schedule_name_id, skipped_before, refusal_cause) \
         SELECT '2026-06-01 12:00:00+00', '2026-06-01 12:00:01+00', schedule_name_id, 0, 99 \
         FROM perennial.perennial_schedule_names WHERE name = 'broken'",
        &[],
    )
    .await;

    let request = ScheduleFiresPageRequest::first("broken", 10).expect("a page request");
    let refused = list_fires(&fx.core, StatementLog::Off, &request)
        .await
        .expect_err("a broken refused fire has no entry");

    let ScheduleError::Broker(refused) = refused else {
        panic!("expected a broken row, got {refused:?}");
    };
    let text = breach_text(&refused);
    assert!(
        text.ends_with("at 2026-06-01 12:00:00 UTC has the refusal cause 99, outside its CHECK"),
        "{text}"
    );
}
