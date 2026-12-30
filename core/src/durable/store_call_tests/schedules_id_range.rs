//! The tests of `broker::schedules::id_range_tests` that use the layer durable.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::durable_test_support::schedules_id_range::WORKFLOW;
use chrono::{DateTime, Utc};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::partition_maintenance::{
    close_eligible_ranges, ensure_partition_coverage,
};
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_now, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    FireScheduleNowOutcome, FireScheduleNowRequest, ScheduleError, ScheduleFireTime,
    ScheduleTarget,
};
use perennial_core_store::history::commands::{CloseOptions, CoverageOptions};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::schedules_id_range::{days, every, fire, fired_at, DAY};

/// The two kinds of a schedule's target.
#[derive(Clone, Copy, Debug)]
enum Target {
    Task,
    Workflow,
}

impl Target {
    const BOTH: [Self; 2] = [Self::Task, Self::Workflow];

    fn schedule_target(self) -> ScheduleTarget {
        match self {
            Self::Task => ScheduleTarget::Task {
                task_name: "t.echo".to_owned(),
                priority: None,
                deadline_after: None,
            },
            Self::Workflow => ScheduleTarget::Workflow {
                workflow_name: WORKFLOW.to_owned(),
                version: 1,
            },
        }
    }

    fn retention_class_id(self, h: &GraphTestHarness) -> i16 {
        match self {
            Self::Task => h.task_class_id,
            Self::Workflow => h.workflow_class_id,
        }
    }
}

/// The id range that holds a fire time of a day that is over.
#[derive(Clone, Copy, Debug)]
enum RangeOfTheDay {
    Closed,
    NeverMade,
}

async fn harness() -> GraphTestHarness {
    GraphTestHarness::new(HarnessConfig::default().with_workflow(WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    }))
    .await
}

/// Makes a closed range of the day of `at` in each class when `range` asks for
/// one.
async fn give_the_day_its_range(h: &GraphTestHarness, range: RangeOfTheDay, at: DateTime<Utc>) {
    match range {
        RangeOfTheDay::NeverMade => {}
        RangeOfTheDay::Closed => {
            let that_day = CoverageOptions {
                explicit_dates: Some((at.date_naive(), at.date_naive())),
                ..CoverageOptions::default()
            };
            let made = ensure_partition_coverage(&h.pool, StatementLog::Off, &that_day)
                .await
                .expect("make the range of the day");
            assert!(made.failures.is_empty(), "{:?}", made.failures);
            let closed =
                close_eligible_ranges(&h.pool, StatementLog::Off, &CloseOptions::default())
                    .await
                    .expect("close the range of the day");
            assert!(closed.failures.is_empty(), "{:?}", closed.failures);
        }
    }
}

/// A schedule `name` of `target` every 30 days whose one due fire time was
/// `days_ago` days ago: its id and that fire time.
async fn due_days_ago(
    h: &GraphTestHarness,
    name: &str,
    target: Target,
    days_ago: i64,
) -> (i32, DateTime<Utc>) {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "a schedule with an old fire time".to_owned(),
        pattern: every(30 * DAY),
        timezone: "UTC".to_owned(),
        target: target.schedule_target(),
        plain_input: br#"{"n":1}"#.to_vec(),
        retention_class_id: target.retention_class_id(h),
        catch_up: 1,
    };
    let created = create_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("create");
    let CreateDataScheduleOutcome::Applied {
        schedule_name_id,
        next_fire_at,
        ..
    } = created
    else {
        panic!("expected a new schedule, got {created:?}");
    };
    let due_at = next_fire_at - days(30 + days_ago);
    let moved = perennial_core_store::test_support::connect(h.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_schedule_state SET next_fire_at = $2 WHERE schedule_name_id = $1",
            &[&schedule_name_id, &due_at],
        )
        .await
        .expect("make the fire time due");
    assert_eq!(moved, 1);
    (schedule_name_id, due_at)
}

/// The answer of a fire by hand of `fire_time`.
async fn fire_by_hand(
    h: &GraphTestHarness,
    name: &str,
    fire_time: DateTime<Utc>,
) -> Result<FireScheduleNowOutcome, ScheduleError> {
    let request = FireScheduleNowRequest {
        name: name.to_owned(),
        fire_time: ScheduleFireTime::new(fire_time).expect("a fire time in whole microseconds"),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "fire by hand".to_owned(),
    };
    fire_schedule_now(&h.pool, StatementLog::Off, None, &request).await
}

/// A task fire and a workflow fire, each by the scheduler and by hand, at a
/// fire time of a day that is over: the day has a closed range, or it never
/// got one.
#[tokio::test]
async fn a_fire_time_of_a_day_that_is_over_fires_for_both_targets_by_both_fires() {
    let h = harness().await;
    // A day of its own for each fire: the run of one keeps its day open.
    let mut day = 2;
    for (index, range) in [RangeOfTheDay::NeverMade, RangeOfTheDay::Closed]
        .into_iter()
        .enumerate()
    {
        for target in Target::BOTH {
            day += 1;
            let name = format!("over.{index}.{target:?}");
            let (schedule, fire_time) = due_days_ago(&h, &name, target, day).await;
            give_the_day_its_range(&h, range, fire_time).await;
            let (slots, next_fire_at, has_more_due) = fire(&h.pool, schedule).await;
            let times: Vec<_> = slots.iter().map(fired_at).collect();
            assert_eq!(times, vec![Some(fire_time)], "{name}: {slots:?}");
            assert_eq!(
                (next_fire_at, has_more_due),
                (fire_time + days(30), false),
                "{name}"
            );
            day += 1;
            let name = format!("over.{index}.{target:?}.by.hand");
            let (_schedule, fire_time) = due_days_ago(&h, &name, target, day).await;
            give_the_day_its_range(&h, range, fire_time).await;
            let by_hand = fire_by_hand(&h, &name, fire_time).await;
            assert!(
                matches!(by_hand, Ok(FireScheduleNowOutcome::Fired { fire_time: at, .. }) if at == fire_time),
                "{name}: by hand: {by_hand:?}"
            );
        }
    }
    h.teardown().await;
}

/// The range of a fire time that is far ahead opens later: the refusal by hand
/// says so, and it is another refusal than that of a day that is over.
#[tokio::test]
async fn a_fire_by_hand_of_a_fire_time_whose_range_opens_later_says_that_it_is_not_open_yet() {
    let h = harness().await;
    for target in Target::BOTH {
        let name = format!("ahead.{target:?}");
        let (_schedule, ten_days_ago) = due_days_ago(&h, &name, target, 10).await;
        let twenty_days_ahead = ten_days_ago + days(30);
        let by_hand = fire_by_hand(&h, &name, twenty_days_ahead).await;
        assert!(
            matches!(by_hand, Err(ScheduleError::IdRangeNotOpen { fire_time, .. }) if fire_time == twenty_days_ahead),
            "{name}: {by_hand:?}"
        );
    }
    h.teardown().await;
}
