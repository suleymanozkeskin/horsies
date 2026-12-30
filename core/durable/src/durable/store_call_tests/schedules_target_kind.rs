//! A live PostgreSQL test of a schedule whose target task a later deploy made a database step task: no fire can send it any more.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use chrono::Duration as ChronoDuration;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_slot, get_schedule, CreateDataScheduleRequest,
    ScheduleTarget,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use std::time::Duration;

const TASK: &str = "t.scheduled";

const SCHEDULE: &str = "moved.kind";

/// A repeated refusal never stops its own schedule: the fire time gets one
/// refused fire, and the schedule goes on with its next fire time.
#[tokio::test]
async fn a_schedule_whose_task_became_a_database_step_task_records_a_refused_fire_and_moves_on() {
    let h = GraphTestHarness::new(HarnessConfig::default().with_task(TASK, None)).await;
    let request = CreateDataScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "a schedule of a queued task".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: TASK.to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: h.task_class_id,
        catch_up: 1,
    };
    let _created = create_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("create");
    let mut later_deploy = HarnessConfig::default().with_database_step_task(TASK);
    later_deploy.workflows.clear();
    let registered = h.register(later_deploy).await;
    assert!(registered.is_ok(), "{registered:?}");
    let before = get_schedule(&h.pool, StatementLog::Off, SCHEDULE)
        .await
        .expect("read the schedule");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let due_at = before.next_fire_at - ChronoDuration::minutes(2);
    let moved = client
        .execute(
            "UPDATE perennial.perennial_schedule_state SET next_fire_at = $2 WHERE schedule_name_id = $1",
            &[&before.schedule_name_id, &due_at],
        )
        .await
        .expect("make the schedule due");
    assert_eq!(moved, 1);

    let fired = fire_schedule_slot(
        &h.pool,
        StatementLog::Off,
        None,
        before.schedule_name_id,
        32,
    )
    .await;

    let after = get_schedule(&h.pool, StatementLog::Off, SCHEDULE)
        .await
        .expect("read the schedule");
    assert!(
        after.next_fire_at > due_at,
        "the schedule stays due at {due_at} for ever: {fired:?}"
    );
    let causes: Vec<i16> = client
        .query(
            "SELECT refusal_cause FROM perennial.perennial_schedule_fire_refusals \
             WHERE schedule_name_id = $1",
            &[&before.schedule_name_id],
        )
        .await
        .expect("read the refused fires")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        causes,
        vec![ScheduleRefusalCause::TargetIsNotAQueuedTask.to_db_code()],
        "{fired:?}"
    );
    h.teardown().await;
}
