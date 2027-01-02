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

use crate::client::operation_tests::wire_reads_support::{
    completes, id_text, invalid_call_of, publishes_one, publishes_one_and_completes, WorkflowWorld,
    LONG_WAIT_MICROS, SHORT_WAIT_MICROS,
};
use crate::client::operation_tests::wire_support::{answered, refused, slot_bytes, WireFixture};
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::id_texts::ChangeTokenText;
use perennial_core_operations::operations::wire::WireReply;

#[tokio::test]
async fn a_workflow_wait_ends_at_its_bound_in_the_state_of_the_open_run() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let reply = world
        .call(
            "wait_workflow_run",
            json!({"run": id_text(id), "expected": "dur.w", "form": "DURABLE_FUNCTION", "max_wait": SHORT_WAIT_MICROS}),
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
            json!({"run": id_text(id), "expected": null, "form": "ANY", "max_wait": LONG_WAIT_MICROS}),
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
                json!({"run": id_text(id), "expected": null, "form": "ANY", "max_wait": LONG_WAIT_MICROS}),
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
            json!({"run": id_text(id), "expected": null, "form": "ANY", "after": token, "max_wait": SHORT_WAIT_MICROS}),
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
            "form": "ANY",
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
                wait(token.clone(), SHORT_WAIT_MICROS),
            )
            .await,
    );
    assert_eq!(answer, json!({"kind": "timed_out", "state": "ACTIVE"}));
    let _report = world
        .h
        .durable_turn_of("dur.w", publishes_one_and_completes)
        .await;
    let (answer, _values) = answered(
        world
            .call(
                "wait_workflow_published_after",
                wait(token, LONG_WAIT_MICROS),
            )
            .await,
    );
    assert_eq!(
        answer,
        json!({"kind": "no_more_values", "end": "COMPLETED"})
    );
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

/// The arguments of each wait, with the bound `max_wait`. The ids name no run.
/// `period_class`: the class of the receiver of a reply wait. It has a period, so an
/// absent receiver that no id range covers is a defect of the read contract.
fn every_wait(max_wait: &Value, period_class: i16) -> Vec<(&'static str, Value)> {
    let run = id_text(uuid::Uuid::nil());
    let token = ChangeTokenText(
        ChangeToken::of_state_change_seq(uuid::Uuid::nil(), 1)
            .to_bytes()
            .to_vec(),
    )
    .to_text()
    .expect("a token text");
    let sent = json!({
        "receiver": {"workflow_run_id": run, "retention_class_id": period_class},
        "dedup_digest": run,
    });
    vec![
        (
            "wait_task_run",
            json!({"run": run, "expected": null, "max_wait": max_wait}),
        ),
        (
            "wait_workflow_run",
            json!({"run": run, "expected": null, "form": "ANY", "max_wait": max_wait}),
        ),
        (
            "wait_change",
            json!({"run": run, "expected": null, "form": "ANY", "max_wait": max_wait}),
        ),
        (
            "wait_change_after",
            json!({"run": run, "expected": null, "form": "ANY", "after": token, "max_wait": max_wait}),
        ),
        (
            "wait_task_published",
            json!({"run": run, "expected": null, "value": "v", "max_wait": max_wait}),
        ),
        (
            "wait_workflow_published",
            json!({"run": run, "expected": null, "form": "ANY", "value": "v", "max_wait": max_wait}),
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
    for (op, args) in every_wait(&json!(-1), fixture.fx.period_14d_class) {
        let (code, field) = invalid_call_of(&refused(fixture.call(op, args, &[]).await));
        assert_eq!(
            (code.as_str(), field.as_str()),
            ("DURATION_OUT_OF_RANGE", "max_wait"),
            "{op}"
        );
    }
}

/// What a wait of zero ended with.
#[derive(Debug)]
enum ZeroWait {
    /// The call read the run once and answered.
    Answered,
    /// The call read the run once and refused it for a cause of the run.
    RefusedByTheRun,
    /// The read raised a defect of the read contract (a reply wait on a
    /// receiver that is absent).
    ReadContractDefect,
}

/// A wait of zero is read: the call answers, refuses for a cause of its run,
/// or raises the defect of the read contract. A refusal of its bound `max_wait`
/// and a refusal of its shape fail the test: the bound of zero is part of the
/// wire, so the wait reaches its read.
#[tokio::test]
async fn every_wait_takes_a_bound_of_zero_and_reads_the_run_once() {
    let fixture = WireFixture::new().await;
    let mut ends = Vec::new();
    for (op, args) in every_wait(&json!(0), fixture.fx.period_14d_class) {
        let reply = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(fixture.call(
            op,
            args,
            &[],
        )))
        .await;
        let end = match reply {
            Ok(WireReply::Answered { .. }) => ZeroWait::Answered,
            Ok(WireReply::Refused { meta }) => {
                let record: Value = serde_json::from_slice(&meta).expect("the record is JSON");
                assert!(
                    record["field"] != "max_wait",
                    "{op} refused a wait of zero on its bound: {record}"
                );
                ZeroWait::RefusedByTheRun
            }
            Err(payload) => {
                let defect = perennial_core_model::refusal::defect_of_panic(
                    payload,
                    perennial_core_model::refusal::DefectSubject::Component(
                        perennial_core_model::refusal::CoreComponent::Dispatch,
                    ),
                );
                assert!(
                    !matches!(
                        defect.cause,
                        perennial_core_model::refusal::DefectCause::CallShapeRefused { .. }
                    ),
                    "{op} refused the shape of a wait of zero: {}",
                    defect.cause.text()
                );
                ZeroWait::ReadContractDefect
            }
        };
        ends.push((op, end));
    }
    let defects: Vec<&str> = ends
        .iter()
        .filter(|(_, end)| matches!(end, ZeroWait::ReadContractDefect))
        .map(|(op, _)| *op)
        .collect();
    assert_eq!(defects, vec!["wait_reply"], "{ends:?}");
    assert!(
        ends.iter()
            .filter(|(_, end)| matches!(end, ZeroWait::Answered | ZeroWait::RefusedByTheRun))
            .count()
            == ends.len() - 1,
        "{ends:?}"
    );
}

#[tokio::test]
async fn a_token_with_a_valid_envelope_and_a_body_that_is_no_token_is_an_invalid_call() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let body_of_eight_bytes = perennial_core_model::core::id_texts::encode_text_form(
        perennial_core_model::core::id_texts::TextFormKind::ChangeToken,
        &[1, 2, 3, 4, 5, 6, 7, 8],
    )
    .expect("a short body encodes");
    for (op, extra) in [
        ("wait_change_after", json!({})),
        ("wait_workflow_published_after", json!({"value": "status"})),
    ] {
        let mut args = json!({
            "run": id_text(id),
            "expected": null,
            "form": "ANY",
            "after": body_of_eight_bytes,
            "max_wait": SHORT_WAIT_MICROS,
        });
        for (name, value) in extra.as_object().expect("an object") {
            args[name] = value.clone();
        }
        let (code, field) = invalid_call_of(&refused(world.call(op, args).await));
        assert_eq!(
            (code.as_str(), field.as_str()),
            ("TEXT_FORM_MALFORMED", "after"),
            "{op}"
        );
    }
    world.teardown().await;
}
