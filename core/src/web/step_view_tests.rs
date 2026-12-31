//! The facts of a step in the detail of a workflow run: the name of its run,
//! the turn that recorded it, the members of a wait, and its child run.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{json, Value};

use super::db_tests::{get, handler_on};
use super::view::{quarantined_step, StepTurnView};
use super::StatusCode;
use perennial_core_durable::durable::waits::{WaitMember, WaitUntil};
use perennial_core_durable::durable::{
    DurableBodyResult, DurableChildRequest, DurableContext, DurableSleepRequest, DurableTaskRequest,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_durable::durable_test_support::run_end::durable_spec;
use perennial_core_model::catalog::WakeUpEndCode;
use perennial_core_store::broker::ops::workflow_view::StepFacts;
use perennial_core_store::broker::workflow_history::WakeUpRow;
use perennial_core_store::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::quarantine::detail::{NextCall, QuarantineDetail};

/// Starts a task and a child run, and waits for both.
fn starts_two_and_waits(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let task = ctx
            .start_task(DurableTaskRequest::new("t.a", b"{}".to_vec()))
            .await?;
        let child = ctx
            .start_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
            .await?;
        let an_hour = GraphTimerTarget::after_duration(Duration::from_secs(3_600));
        let members = [WaitMember::Step(task), WaitMember::Step(child)];
        let _ended = ctx.wait_first(&members, WaitUntil::Bound(an_hour)).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

fn publishes_and_sleeps(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("stage", b"1").await?;
        ctx.sleep(DurableSleepRequest::after(Duration::from_secs(3_600)))
            .await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

#[tokio::test]
async fn a_step_shows_its_name_its_turn_its_wait_members_and_its_child_run() {
    let config = HarnessConfig::default()
        .with_workflow(durable_spec("dur.parent"))
        .with_workflow(durable_spec("dur.child").with_published_value("stage"));
    let h = GraphTestHarness::new(config).await;
    let run = h.start_graph("dur.parent", 1, b"{}").await;
    let _parent = h.durable_turn_of("dur.parent", starts_two_and_waits).await;
    let _child = h.durable_turn_of("dur.child", publishes_and_sleeps).await;

    let (status, detail) = get(&handler_on(h.db.url()), &format!("/api/workflows/{run}")).await;

    assert_eq!(status, StatusCode::OK, "{detail}");
    let steps = detail["steps"].as_array().expect("the steps");
    let names: Vec<&Value> = steps.iter().map(|step| &step["name"]).collect();
    assert_eq!(names, [&json!("t.a"), &json!("dur.child"), &Value::Null]);
    let generation = &detail["wake_ups"][0]["generation"];
    for step in steps {
        assert_eq!(step["segment"], 1, "{step}");
        assert_eq!(
            step["turn"],
            json!({"kind": "ENDED", "generation": generation})
        );
    }
    assert_eq!(steps[2]["wait_members"], json!([1, 2]));
    assert_eq!(steps[0]["wait_members"], json!([]));
    assert_eq!(steps[0]["child"], Value::Null);
    assert_eq!(
        steps[1]["child"],
        json!({"state": "ACTIVE", "open_steps": 1, "ended_steps": 1, "failed_steps": 0})
    );
    h.teardown().await;
}

/// Publishes one name twice, and another name between.
fn publishes_three_times(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("stage", b"1").await?;
        ctx.publish("total", b"2").await?;
        ctx.publish("stage", b"3").await?;
        ctx.sleep(DurableSleepRequest::after(Duration::from_secs(3_600)))
            .await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// The run keeps only the newest step of a published name, so the name of each
/// step comes from the step itself.
#[tokio::test]
async fn each_publish_step_shows_the_name_that_it_published() {
    let spec = durable_spec("dur.publishes")
        .with_published_value("stage")
        .with_published_value("total");
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let run = h.start_graph("dur.publishes", 1, b"{}").await;
    let _turn = h
        .durable_turn_of("dur.publishes", publishes_three_times)
        .await;
    let handler = handler_on(h.db.url());
    let path = format!("/api/workflows/{run}");

    let (status, detail) = get(&handler, &path).await;

    assert_eq!(status, StatusCode::OK, "{detail}");
    let steps = detail["steps"].as_array().expect("the steps");
    let names: Vec<&Value> = steps.iter().map(|step| &step["published_name"]).collect();
    assert_eq!(
        names,
        [
            &json!("stage"),
            &json!("total"),
            &json!("stage"),
            &Value::Null
        ]
    );

    let changed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_run_steps SET static_input = $2 \
             WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&run, &b"no metadata".to_vec()],
            )
            .await
            .expect("plant the unreadable metadata");
    assert_eq!(changed, 1);
    let (broken, answer) = get(&handler, &path).await;
    assert_eq!(broken, StatusCode::INTERNAL_SERVER_ERROR, "{answer}");
    h.teardown().await;
}

fn at(second: i64) -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::seconds(second)
}

/// A step that the wake-up with the span `span` recorded at `second`.
fn step(span: i64, second: i64) -> StepFacts {
    StepFacts {
        step_seq: 1,
        kind: WorkflowStepKind::PublishedValue,
        state: WorkflowStepState::Succeeded,
        name: None,
        published_name: Some("stage".to_owned()),
        segment: Some(1),
        wake_up_span_id: span,
        wait_members: Vec::new(),
        child: None,
        task_run_id: None,
        child_workflow_run_id: None,
        due_at: None,
        started_at: None,
        ended_at: None,
        recorded_at: at(second),
        remaining_dependencies: None,
        error_code: None,
    }
}

/// Turn `generation`, with the span of ten times its number: it began at that
/// second of its number times ten and took five seconds.
fn turn(generation: i64) -> WakeUpRow {
    WakeUpRow {
        generation,
        span_id: generation * 10,
        began_at: at(generation * 10),
        ended_at: at(generation * 10 + 5),
        worker_id: 1,
        steps_recorded: 1,
        ended_how: WakeUpEndCode::Suspended,
        exit_kind: None,
        exit_value: None,
    }
}

#[test]
fn the_turn_of_a_step_is_listed_running_or_older_than_the_list() {
    let listed = [turn(3), turn(4)];

    let of = |span, second| StepTurnView::of(&step(span, second), &listed);

    assert_eq!(of(30, 31), StepTurnView::Ended { generation: 3 });
    assert_eq!(of(50, 51), StepTurnView::Running);
    assert_eq!(of(20, 21), StepTurnView::OlderThanListed);
    assert_eq!(StepTurnView::of(&step(10, 11), &[]), StepTurnView::Running);
}

#[test]
fn a_quarantine_names_its_step_when_its_reason_is_about_one() {
    let full = QuarantineDetail::SegmentFull {
        step_seq: 41,
        segment: 2,
        step_limit: 40,
    };
    let swallowed = QuarantineDetail::DurableSuspendSwallowed {
        suspended_step: 7,
        next_call: NextCall::BodyReturned,
    };
    let crashed = QuarantineDetail::WakeUpCrashLimitReached {
        crash_count: 5,
        crash_limit: 5,
    };

    assert_eq!(quarantined_step(&full), Some(41));
    assert_eq!(quarantined_step(&swallowed), Some(7));
    assert_eq!(quarantined_step(&crashed), None);
}
