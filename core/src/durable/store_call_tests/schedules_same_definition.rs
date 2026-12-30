//! Live PostgreSQL tests of a second create of a schedule name: the same definition finds the schedule of the first create, and any other definition finds a taken name.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use chrono::{DateTime, Utc};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::schedules::{
    create_data_schedule, pause_schedule, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    PauseScheduleRequest, ScheduleDeadline, ScheduleError, ScheduleOwner, ScheduleTarget,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::sql;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

const SCHEDULE: &str = "same.name";

const TASK: &str = "t.same";

const OTHER_TASK: &str = "t.other";

const WORKFLOW: &str = "dur.same";

/// A codec that writes other bytes for the same value each time.
struct NonceCodec(AtomicU8);

impl ValueCodec for NonceCodec {
    fn encode(&self, plain: &[u8], _ctx: &CodecContext) -> Vec<u8> {
        let nonce = self.0.fetch_add(1, Ordering::Relaxed);
        let mut stored = vec![nonce];
        stored.extend(plain.iter().map(|byte| byte ^ nonce));
        stored
    }

    fn decode(&self, stored: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        let (nonce, body) = stored.split_first()?;
        Some(body.iter().map(|byte| byte ^ nonce).collect())
    }
}

async fn fixture() -> GraphTestHarness {
    let durable = |version| WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    };
    GraphTestHarness::new(
        HarnessConfig::default()
            .with_task(TASK, None)
            .with_task(OTHER_TASK, None)
            .with_workflow(durable(1))
            .with_workflow(durable(2)),
    )
    .await
}

fn every(seconds: u64) -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(seconds),
    })
}

fn task(name: &str, priority: Option<i16>, deadline_seconds: Option<u64>) -> ScheduleTarget {
    ScheduleTarget::Task {
        task_name: name.to_owned(),
        priority,
        deadline_after: deadline_seconds.map(|seconds| {
            ScheduleDeadline::new(Duration::from_secs(seconds)).expect("a whole deadline")
        }),
    }
}

/// A create of the task schedule, with a command id of its own.
fn request(h: &GraphTestHarness) -> CreateDataScheduleRequest {
    CreateDataScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a create".to_owned(),
        pattern: every(3_600),
        timezone: "UTC".to_owned(),
        target: task(TASK, Some(5), Some(60)),
        plain_input: br#"{"n":1}"#.to_vec(),
        retention_class_id: h.task_class_id,
        catch_up: 2,
    }
}

async fn create(
    h: &GraphTestHarness,
    request: &CreateDataScheduleRequest,
) -> Result<CreateDataScheduleOutcome, ScheduleError> {
    create_data_schedule(&h.pool, StatementLog::Off, request, None).await
}

/// The id and the first fire time of a schedule that `request` made.
async fn created(
    h: &GraphTestHarness,
    request: &CreateDataScheduleRequest,
) -> (i32, DateTime<Utc>) {
    let outcome = create(h, request).await;
    let Ok(CreateDataScheduleOutcome::Applied {
        schedule_name_id,
        next_fire_at,
        ..
    }) = outcome
    else {
        panic!("expected a new schedule, got {outcome:?}")
    };
    (schedule_name_id, next_fire_at)
}

fn assert_taken(outcome: &Result<CreateDataScheduleOutcome, ScheduleError>, what: &str) {
    assert!(
        matches!(
            outcome,
            Err(ScheduleError::ScheduleNameTaken {
                existing_owner: ScheduleOwner::Data,
                ..
            })
        ),
        "{what}: {outcome:?}"
    );
}

#[tokio::test]
async fn a_second_create_of_the_same_definition_finds_the_schedule_and_writes_nothing() {
    let h = fixture().await;
    let (schedule_name_id, next_fire_at) = created(&h, &request(&h)).await;
    let again = request(&h);

    let outcome = create(&h, &again).await.expect("the second create answers");

    assert_eq!(
        outcome,
        CreateDataScheduleOutcome::SameDefinitionExists {
            schedule_name_id,
            next_fire_at: Some(next_fire_at),
        }
    );
    let commands: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE command_id = $1",
    )
    .bind(again.command_id)
    .fetch_one(h.db.client())
    .await
    .expect("count the commands");
    assert_eq!(commands, 0, "the second create records no command");
}

#[tokio::test]
async fn a_codec_that_writes_other_bytes_each_time_does_not_make_another_definition() {
    let h = fixture().await;
    let codec = NonceCodec(AtomicU8::new(1));
    let first = create_data_schedule(&h.pool, StatementLog::Off, &request(&h), Some(&codec)).await;
    assert!(
        matches!(first, Ok(CreateDataScheduleOutcome::Applied { .. })),
        "{first:?}"
    );

    let again = create_data_schedule(&h.pool, StatementLog::Off, &request(&h), Some(&codec)).await;

    assert!(
        matches!(
            again,
            Ok(CreateDataScheduleOutcome::SameDefinitionExists { .. })
        ),
        "{again:?}"
    );
}

#[tokio::test]
async fn each_part_of_the_definition_that_differs_finds_a_taken_name() {
    let h = fixture().await;
    let _schedule = created(&h, &request(&h)).await;
    let base = request(&h);
    let cases = [
        (
            "the pattern",
            CreateDataScheduleRequest {
                pattern: every(60),
                ..base.clone()
            },
        ),
        (
            "the time zone",
            CreateDataScheduleRequest {
                timezone: "Europe/Berlin".to_owned(),
                ..base.clone()
            },
        ),
        (
            "the task",
            CreateDataScheduleRequest {
                target: task(OTHER_TASK, Some(5), Some(60)),
                ..base.clone()
            },
        ),
        (
            "the priority",
            CreateDataScheduleRequest {
                target: task(TASK, None, Some(60)),
                ..base.clone()
            },
        ),
        (
            "the deadline",
            CreateDataScheduleRequest {
                target: task(TASK, Some(5), None),
                ..base.clone()
            },
        ),
        (
            "the input",
            CreateDataScheduleRequest {
                plain_input: br#"{"n":2}"#.to_vec(),
                ..base.clone()
            },
        ),
        (
            "the catch-up",
            CreateDataScheduleRequest {
                catch_up: 3,
                ..base
            },
        ),
    ];
    for (what, other) in cases {
        assert_taken(&create(&h, &other).await, what);
    }
}

#[tokio::test]
async fn another_version_of_the_workflow_finds_a_taken_name() {
    let h = fixture().await;
    let of_version = |version| CreateDataScheduleRequest {
        target: ScheduleTarget::Workflow {
            workflow_name: WORKFLOW.to_owned(),
            version,
        },
        retention_class_id: h.workflow_class_id,
        ..request(&h)
    };
    let _schedule = created(&h, &of_version(1)).await;

    let same = create(&h, &of_version(1)).await;
    let other = create(&h, &of_version(2)).await;

    assert!(
        matches!(
            same,
            Ok(CreateDataScheduleOutcome::SameDefinitionExists { .. })
        ),
        "{same:?}"
    );
    assert_taken(&other, "version 2");
}

#[tokio::test]
async fn a_paused_schedule_of_the_same_definition_has_no_next_fire_time() {
    let h = fixture().await;
    let (schedule_name_id, _) = created(&h, &request(&h)).await;
    let pause = PauseScheduleRequest {
        name: SCHEDULE.to_owned(),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a pause".to_owned(),
    };
    let _paused = pause_schedule(&h.pool, StatementLog::Off, &pause)
        .await
        .expect("the pause applies");

    let again = create(&h, &request(&h)).await.expect("the create answers");

    assert_eq!(
        again,
        CreateDataScheduleOutcome::SameDefinitionExists {
            schedule_name_id,
            next_fire_at: None,
        }
    );
}

#[tokio::test]
async fn of_two_creates_at_one_time_one_makes_the_schedule_and_one_finds_it() {
    let h = fixture().await;
    let (left, right) = (request(&h), request(&h));

    let (left, right) = tokio::join!(create(&h, &left), create(&h, &right));

    let outcomes = [left, right];
    let made = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, Ok(CreateDataScheduleOutcome::Applied { .. })))
        .count();
    let found = outcomes
        .iter()
        .filter(|outcome| {
            matches!(
                outcome,
                Ok(CreateDataScheduleOutcome::SameDefinitionExists { .. })
            )
        })
        .count();
    assert_eq!((made, found), (1, 1), "{outcomes:?}");
}
