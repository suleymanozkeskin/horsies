//! Live PostgreSQL tests of one fire time across a change of a schedule's target between a task and a workflow: the fire time's fixed id is held by the run of the old target's family, so the scheduler's fire and the manual fire of that fire time refuse it with `FireTimeTakenByAnotherRun` and write no run of the new target's family.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::durable_test_support::schedules_target_change::{TASK, WORKFLOW};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_now, fire_schedule_slot, update_data_schedule,
    CreateDataScheduleOutcome, CreateDataScheduleRequest, FireScheduleNowRequest,
    FireScheduleSlotOutcome, FireSlotOutcome, FiredRun, ScheduleError, ScheduleTarget,
    UpdateDataScheduleRequest,
};
use perennial_core_store::history::identity::uuid7::{mint_workflow_id, try_mint_schedule_fire_id};
use std::time::Duration;
use uuid::Uuid;

const SCHEDULE: &str = "moved.target";

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    });
    GraphTestHarness::new(cfg).await
}

fn every_minute() -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(60),
    })
}

/// One of the two target kinds, with the retention class of its family.
#[derive(Clone, Copy, Debug)]
enum Target {
    Task,
    Workflow,
}

impl Target {
    fn schedule_target(self) -> ScheduleTarget {
        match self {
            Self::Task => ScheduleTarget::Task {
                task_name: TASK.to_owned(),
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

    fn run(self, id: Uuid) -> FiredRun {
        match self {
            Self::Task => FiredRun::Task { task_run_id: id },
            Self::Workflow => FiredRun::Workflow {
                workflow_run_id: id,
            },
        }
    }

    /// The run table of this target's family.
    const fn runs_table(self) -> &'static str {
        match self {
            Self::Task => "perennial_task_runs",
            Self::Workflow => "perennial_workflow_runs",
        }
    }
}

async fn create(h: &GraphTestHarness, target: Target) -> (i32, DateTime<Utc>) {
    let request = CreateDataScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "a schedule whose target changes".to_owned(),
        pattern: every_minute(),
        timezone: "UTC".to_owned(),
        target: target.schedule_target(),
        plain_input: br#"{"n":1}"#.to_vec(),
        retention_class_id: target.retention_class_id(h),
        catch_up: 1,
    };
    match create_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("create")
    {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id,
            next_fire_at,
            ..
        } => (schedule_name_id, next_fire_at),
        other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
        | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
            panic!("expected a new schedule, got {other:?}")
        }
    }
}

async fn change_target(h: &GraphTestHarness, target: Target) {
    let update = UpdateDataScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "the target changes its family".to_owned(),
        pattern: every_minute(),
        timezone: "UTC".to_owned(),
        target: target.schedule_target(),
        plain_input: br#"{"n":1}"#.to_vec(),
        retention_class_id: target.retention_class_id(h),
        catch_up: 1,
    };
    let _changed = update_data_schedule(&h.pool, StatementLog::Off, &update, None)
        .await
        .expect("change the target");
}

async fn make_due(h: &GraphTestHarness, schedule_name_id: i32, at: DateTime<Utc>) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let changed = client
        .execute(
            "UPDATE perennial.perennial_schedule_state SET next_fire_at = $2 WHERE schedule_name_id = $1",
            &[&schedule_name_id, &at],
        )
        .await
        .expect("make due");
    assert_eq!(changed, 1);
}

async fn scheduler_fire(h: &GraphTestHarness, schedule_name_id: i32) -> FireSlotOutcome {
    match fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule_name_id, 32)
        .await
        .expect("fire")
    {
        FireScheduleSlotOutcome::Processed { slots, .. } => match slots.as_slice() {
            [one] => *one,
            other => panic!("expected one fire time, got {other:?}"),
        },
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a processed fire, got {other:?}")
        }
    }
}

async fn runs_with_id(h: &GraphTestHarness, target: Target, id: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let sql = format!(
        "SELECT count(*) FROM perennial.{} WHERE id = $1",
        target.runs_table()
    );
    client
        .query_one(&sql, &[&id])
        .await
        .expect("count the runs")
        .get(0)
}

async fn refusals_of(h: &GraphTestHarness, schedule: i32, fire_time: DateTime<Utc>) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_schedule_fire_refusals \
             WHERE schedule_name_id = $1 AND fire_time = $2 AND refusal_cause = 5",
            &[&schedule, &fire_time],
        )
        .await
        .expect("refusals")
        .get(0)
}

/// Fires one fire time on `before`, changes the target to `after`, and
/// fires the same fire time again by hand and by the scheduler.
async fn a_fire_time_fired_before_the_change_is_held(before: Target, after: Target) {
    let h = fixture().await;
    let (schedule, next_fire_at) = create(&h, before).await;
    let slot = next_fire_at - ChronoDuration::minutes(10);
    make_due(&h, schedule, slot).await;
    let (fire_time, fired) = match scheduler_fire(&h, schedule).await {
        FireSlotOutcome::Fired { fire_time, run, .. } => (fire_time, run),
        other @ (FireSlotOutcome::AlreadyFired { .. }
        | FireSlotOutcome::Refused { .. }
        | FireSlotOutcome::Deferred { .. }) => {
            panic!("{before:?}: expected a fired run, got {other:?}")
        }
    };
    let fire_id = try_mint_schedule_fire_id(SCHEDULE, fire_time).expect("fire id");
    assert_eq!(fired, before.run(fire_id));

    change_target(&h, after).await;
    let manual = FireScheduleNowRequest {
        name: SCHEDULE.to_owned(),
        fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(fire_time)
            .expect("a fire time in whole microseconds"),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "fire the held fire time".to_owned(),
    };
    match fire_schedule_now(&h.pool, StatementLog::Off, None, &manual).await {
        Err(ScheduleError::FireTimeTakenByAnotherRun { existing_run, .. }) => {
            assert_eq!(existing_run, before.run(fire_id), "the holder's family");
        }
        Err(other) => panic!("{before:?} -> {after:?}: expected the refusal, got {other:?}"),
        Ok(fired) => panic!("{before:?} -> {after:?}: a second run of one fire time: {fired:?}"),
    }
    make_due(&h, schedule, fire_time).await;
    assert!(matches!(
        scheduler_fire(&h, schedule).await,
        FireSlotOutcome::Refused {
            cause: ScheduleRefusalCause::FireTimeTakenByAnotherRun,
            ..
        }
    ));
    assert_eq!(refusals_of(&h, schedule, fire_time).await, 1);
    assert_eq!(runs_with_id(&h, before, fire_id).await, 1);
    assert_eq!(
        runs_with_id(&h, after, fire_id).await,
        0,
        "one fire time makes one run"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_fire_time_that_a_task_run_holds_is_refused_after_the_target_changes_to_a_workflow() {
    a_fire_time_fired_before_the_change_is_held(Target::Task, Target::Workflow).await;
}

#[tokio::test]
async fn a_fire_time_that_a_workflow_run_holds_is_refused_after_the_target_changes_to_a_task() {
    a_fire_time_fired_before_the_change_is_held(Target::Workflow, Target::Task).await;
}
