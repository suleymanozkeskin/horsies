//! Helpers of the tests of `broker::schedules::workflow_target_tests`.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::schedules::{
    create_data_schedule, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    FireScheduleSlotOutcome, FireSlotOutcome, FiredRun, ScheduleTarget,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use std::time::Duration;
use uuid::Uuid;

pub(crate) const PLAIN_INPUT: &[u8] = br#"{"n":5}"#;

/// A codec whose bytes depend on the role and the root of their context: a
/// value decoded under another context than its encode reads as other bytes.
pub(crate) struct ContextKeyedCodec;

impl ContextKeyedCodec {
    pub(crate) fn mask(ctx: &CodecContext) -> u8 {
        let root = ctx.root.uuid().into_bytes();
        root[0] ^ root[15] ^ ctx.role.as_str().as_bytes()[0] ^ 0x5a
    }
}

impl ValueCodec for ContextKeyedCodec {
    fn encode(&self, data: &[u8], ctx: &CodecContext) -> Vec<u8> {
        let mask = Self::mask(ctx);
        data.iter().map(|byte| byte ^ mask).collect()
    }

    fn decode(&self, data: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
        let mask = Self::mask(ctx);
        Some(data.iter().map(|byte| byte ^ mask).collect())
    }
}

pub(crate) async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph("dur.sched")
        })
        .with_workflow(WorkflowSpecConfig::graph("wf.sched"));
    GraphTestHarness::new(cfg).await
}

pub(crate) fn every_minute() -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(60),
    })
}

/// Creates the data schedule `name` of `workflow` with [`PLAIN_INPUT`],
/// encoded by [`ContextKeyedCodec`].
pub(crate) async fn create(
    h: &GraphTestHarness,
    name: &str,
    workflow: &str,
    input: &[u8],
) -> (i32, DateTime<Utc>) {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "a workflow schedule".to_owned(),
        pattern: every_minute(),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Workflow {
            workflow_name: workflow.to_owned(),
            version: 1,
        },
        plain_input: input.to_vec(),
        retention_class_id: h.workflow_class_id,
        catch_up: 1,
    };
    match create_data_schedule(
        &h.pool,
        StatementLog::Off,
        &request,
        Some(&ContextKeyedCodec),
    )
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

/// Moves the schedule's next fire time to `at`, so that it is due.
pub(crate) async fn make_due(h: &GraphTestHarness, schedule_name_id: i32, at: DateTime<Utc>) {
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

/// A fire time of the every-minute pattern in the past.
pub(crate) fn past_fire_time(next_fire_at: DateTime<Utc>) -> DateTime<Utc> {
    next_fire_at - ChronoDuration::minutes(10)
}

pub(crate) fn the_fired_run(outcome: &FireScheduleSlotOutcome) -> (DateTime<Utc>, Uuid) {
    match outcome {
        FireScheduleSlotOutcome::Processed { slots, .. } => match slots.as_slice() {
            [FireSlotOutcome::Fired {
                fire_time,
                run: FiredRun::Workflow { workflow_run_id },
                ..
            }] => (*fire_time, *workflow_run_id),
            other => panic!("expected one fired workflow run, got {other:?}"),
        },
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a processed fire, got {other:?}")
        }
    }
}

/// Fires `fire_time` of schedule `name` by a ‹fire_slot› command: the run
/// and the command id.
/// The fire time `time`, as a request holds it.
pub(crate) fn whole(
    time: DateTime<Utc>,
) -> perennial_core_store::broker::schedules::ScheduleFireTime {
    perennial_core_store::broker::schedules::ScheduleFireTime::new(time)
        .expect("a fire time in whole microseconds")
}
