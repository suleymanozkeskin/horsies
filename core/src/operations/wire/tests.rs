//! The wire against a database: the shared paths of every operation.

mod request_round_trip;
mod creating_run;
mod time_bounds;

use serde_json::json;

use super::test_support::{answered, refused, slot_bytes, WireFixture};
use crate::client::CallForm;
use crate::operations::wire::WireCall;

#[tokio::test]
async fn a_wire_read_answers_the_stored_input_in_a_value_slot() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{\"n\":7}").await;
    let reply = fixture
        .call(
            "read_task_input",
            json!({"run": run.uuid().to_string(), "expected": null}),
            &[],
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(slot_bytes(&answer, &values), b"{\"n\":7}");
}

#[tokio::test]
async fn a_wire_refusal_is_a_record_with_class_code_retry_and_subject() {
    let fixture = WireFixture::new().await;
    let reply = fixture
        .call(
            "read_task_input",
            json!({"run": "0192f6b0-0000-7000-8000-000000000000", "expected": null}),
            &[],
        )
        .await;
    let record = refused(reply);
    assert_eq!(record["class"], "RunNotFound");
    assert_eq!(record["code"], "RUN_NOT_FOUND");
    assert_eq!(record["subject"]["call"], "INPUT");
    assert!(record["retry"].is_string());
}

fn call_of(meta: &serde_json::Value) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(meta).expect("writes"),
        values: Vec::new(),
    }
}

#[tokio::test]
async fn a_member_that_the_shape_lacks_raises_call_shape_refused_with_its_path() {
    let fixture = WireFixture::new().await;
    let call = call_of(&json!({"op": "read_task_input", "args": {"expected": null}}));
    let raised = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        fixture.client.run_wire(call, CallForm::Async),
    ))
    .await;
    let payload = raised.expect_err("a shape error is a defect");
    let defect = crate::refusal::defect_of_panic(
        payload,
        crate::refusal::DefectSubject::Component(crate::refusal::CoreComponent::Dispatch),
    );
    let crate::refusal::DefectCause::CallShapeRefused { path } = &defect.cause else {
        panic!("expected CallShapeRefused, got {:?}", defect.cause);
    };
    assert!(path.as_str().starts_with("args.run"), "{}", path.as_str());
}
