//! The waits of a workflow run, and the bound of every wait, through
//! `run_wire`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use super::support::{
    completes, id_text, invalid_call_of, publishes_one, WorkflowWorld, LONG_WAIT_MICROS,
    SHORT_WAIT_MICROS,
};
use crate::broker::repeat::ChangeTokenText;
use crate::broker::workflow_waits::ChangeToken;
use crate::operations::wire::test_support::{answered, refused, slot_bytes, WireFixture};

#[tokio::test]
async fn a_workflow_wait_ends_at_its_bound_in_the_state_of_the_open_run() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let reply = world
        .call(
            "wait_workflow_run",
            json!({"run": id_text(id), "expected": "dur.w", "max_wait": SHORT_WAIT_MICROS}),
        )
        .await;
    let (answer, _values) = answered(reply);
    assert_eq!(answer, json!({"kind": "timed_out", "state": "ACTIVE"}));
    world.teardown().await;
}

#[tokio::test]
async fn a_workflow_wait_of_an_ended_run_crosses_its_detail_and_its_result_in_a_value_slot() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let _report = world.h.durable_turn_of("dur.w", completes).await;
    let reply = world
        .call(
            "wait_workflow_run",
            json!({"run": id_text(id), "expected": null, "max_wait": LONG_WAIT_MICROS}),
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(answer["kind"], "ended");
    let detail = &answer["detail"];
    assert_eq!(detail["run"]["state"], "COMPLETED");
    assert_eq!(detail["run"]["end_kind"], "COMPLETED");
    assert_eq!(detail["end"]["kind"], "completed");
    assert_eq!(detail["end"]["value"]["kind"], "decoded");
    assert_eq!(
        slot_bytes(&detail["end"]["value"]["value"], &values),
        b"\"done\""
    );
    world.teardown().await;
}

#[tokio::test]
async fn a_state_wait_crosses_the_detail_and_a_token_that_the_next_wait_passes() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let (answer, _values) = answered(
        world
            .call(
                "wait_change",
                json!({"run": id_text(id), "expected": null, "max_wait": LONG_WAIT_MICROS}),
            )
            .await,
    );
    assert_eq!(answer["kind"], "changed");
    assert_eq!(answer["value"]["run"]["state_code"], "ACTIVE");
    assert_eq!(answer["skipped"], 0);
    let token = answer["token"].as_str().expect("a token text").to_owned();
    assert!(token.starts_with("ct_"), "{token}");
    let reply = world
        .call(
            "wait_change_after",
            json!({"run": id_text(id), "expected": null, "after": token, "max_wait": SHORT_WAIT_MICROS}),
        )
        .await;
    let (answer, _values) = answered(reply);
    assert_eq!(answer, json!({"kind": "timed_out", "state": "ACTIVE"}));
    world.teardown().await;
}

#[tokio::test]
async fn a_workflow_published_wait_crosses_the_value_and_a_token_that_the_next_wait_passes() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let _report = world.h.durable_turn_of("dur.w", publishes_one).await;
    let wait = |after: Value, max_wait: i64| {
        let mut args = json!({
            "run": id_text(id),
            "expected": null,
            "value": "status",
            "max_wait": max_wait,
        });
        if !after.is_null() {
            args["after"] = after;
        }
        args
    };
    let (answer, values) = answered(
        world
            .call(
                "wait_workflow_published",
                wait(json!(null), LONG_WAIT_MICROS),
            )
            .await,
    );
    assert_eq!(answer["kind"], "published");
    assert_eq!(slot_bytes(&answer["value"], &values), b"\"one\"");
    let token = answer["token"].clone();
    assert!(token.is_string(), "{answer}");
    let (answer, _values) = answered(
        world
            .call(
                "wait_workflow_published_after",
                wait(token, SHORT_WAIT_MICROS),
            )
            .await,
    );
    assert_eq!(answer, json!({"kind": "timed_out", "state": "ACTIVE"}));
    world.teardown().await;
}

#[tokio::test]
async fn a_reply_wait_crosses_the_state_of_the_receiver_when_its_bound_passes() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let sent = world.send_ask(id).await;
    let reply = world
        .call(
            "wait_reply",
            json!({"sent": sent, "max_wait": SHORT_WAIT_MICROS}),
        )
        .await;
    let (answer, _values) = answered(reply);
    assert_eq!(
        answer,
        json!({"kind": "timed_out", "receiver_state": "ACTIVE"})
    );
    world.teardown().await;
}

/// The arguments of each wait, with the bound `max_wait`. The waits are refused
/// before any read, so the ids name no run.
fn every_wait(max_wait: &Value) -> Vec<(&'static str, Value)> {
    let run = id_text(uuid::Uuid::nil());
    let token = ChangeTokenText(
        ChangeToken::of_state_change_seq(uuid::Uuid::nil(), 1)
            .to_bytes()
            .to_vec(),
    )
    .to_text()
    .expect("a token text");
    let sent = json!({
        "receiver": {"workflow_run_id": run, "retention_class_id": 1},
        "dedup_digest": run,
    });
    vec![
        (
            "wait_task_run",
            json!({"run": run, "expected": null, "max_wait": max_wait}),
        ),
        (
            "wait_workflow_run",
            json!({"run": run, "expected": null, "max_wait": max_wait}),
        ),
        (
            "wait_change",
            json!({"run": run, "expected": null, "max_wait": max_wait}),
        ),
        (
            "wait_change_after",
            json!({"run": run, "expected": null, "after": token, "max_wait": max_wait}),
        ),
        (
            "wait_task_published",
            json!({"run": run, "expected": null, "value": "v", "max_wait": max_wait}),
        ),
        (
            "wait_workflow_published",
            json!({"run": run, "expected": null, "value": "v", "max_wait": max_wait}),
        ),
        ("wait_reply", json!({"sent": sent, "max_wait": max_wait})),
        (
            "wait_output",
            json!({"run": run, "expected": null, "after": null, "max_wait": max_wait}),
        ),
    ]
}

#[tokio::test]
async fn every_wait_refuses_a_negative_bound_as_a_duration_out_of_range_of_max_wait() {
    let fixture = WireFixture::new().await;
    for (op, args) in every_wait(&json!(-1)) {
        let (code, field) = invalid_call_of(&refused(fixture.call(op, args, &[]).await));
        assert_eq!(
            (code.as_str(), field.as_str()),
            ("DURATION_OUT_OF_RANGE", "max_wait"),
            "{op}"
        );
    }
}

#[tokio::test]
async fn every_wait_takes_a_bound_of_zero_and_reads_the_run_once() {
    let fixture = WireFixture::new().await;
    for (op, args) in every_wait(&json!(0)) {
        let reply = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(fixture.call(
            op,
            args,
            &[],
        )))
        .await;
        match reply {
            Ok(reply) => {
                let record = refused(reply);
                assert_ne!(
                    record["field"], "max_wait",
                    "{op} refused a wait of zero: {record}"
                );
            }
            Err(payload) => {
                let defect = crate::refusal::defect_of_panic(
                    payload,
                    crate::refusal::DefectSubject::Component(
                        crate::refusal::CoreComponent::Dispatch,
                    ),
                );
                assert!(
                    !matches!(
                        defect.cause,
                        crate::refusal::DefectCause::CallShapeRefused { .. }
                    ),
                    "{op} refused the shape of a wait of zero: {}",
                    defect.cause.text()
                );
            }
        }
    }
}
