//! The content that version 18 adds: the member `workflow` of the run frames
//! `run` and `shared_run` (the workflow node of the task run). Pinned bytes,
//! the round trip of each form, and the refusal of a member that does not
//! follow its rule. The member `workflow` of `worker_ended_span` is pinned in
//! the tests of version 12.

use serde_json::{json, Value};
use uuid::Uuid;

use super::*;
use crate::events::StepNumber;
use crate::worker::executor::protocol::RunWorkflow;

fn in_workflow() -> RunWorkflow {
    RunWorkflow::InWorkflow {
        workflow_id: Uuid::from_u128(0x61),
        step_seq: StepNumber::try_from(3).unwrap(),
        root_workflow_id: Uuid::from_u128(0x62),
    }
}

const IN_WORKFLOW_TEXT: &str = concat!(
    r#""workflow":{"kind":"in_workflow","workflow_id":"00000000-0000-0000-0000-000000000061","#,
    r#""step_seq":3,"root_workflow_id":"00000000-0000-0000-0000-000000000062"},"#,
);

const NOT_IN_WORKFLOW_TEXT: &str = r#""workflow":{"kind":"not_in_workflow"},"#;

fn run_frame(workflow: RunWorkflow) -> ParentFrame {
    ParentFrame::Run {
        run: RunFrame {
            task_id: task_id(T1),
            task_name: "app.tasks.add".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: crate::events::MaxRetries::SMALLEST,
            worker_id: 1,
            claim_generation: 7,
            begun_at: whole_second_claim_time(),
            retention_class_id: 1,
            tree_root: Uuid::from_u128(0x62),
            operation_chain_root: Uuid::from_u128(0x7007),
            origin: 4,
            workflow,
            lineage: crate::core::task::AttemptLineage::of_plain_send(),
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    crate::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            trace: crate::events::RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        run_lease: RunLease::NotEnforced,
    }
}

fn shared_run_frame(workflow: RunWorkflow) -> ParentFrame {
    ParentFrame::SharedRun {
        run: SharedRunFrame {
            dispatch: DispatchNumber::new(4).unwrap(),
            task_id: task_id(T1),
            task_name: "app.tasks.fetch".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: crate::events::MaxRetries::SMALLEST,
            worker_id: 1,
            claim_generation: 7,
            begun_at: whole_second_claim_time(),
            retention_class_id: 1,
            tree_root: Uuid::from_u128(0x62),
            operation_chain_root: Uuid::from_u128(0x7007),
            origin: 4,
            workflow,
            lineage: crate::core::task::AttemptLineage::of_plain_send(),
            work: SharedWork::ThreadTask {
                timeout_micros: TaskTimeoutMicros::new(5_000_000).unwrap(),
            },
            trace: crate::events::RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        run_lease: RunLease::NotEnforced,
    }
}

fn meta_text(frame: &ParentFrame) -> String {
    let bytes = encode_parent_frame(frame).unwrap().to_bytes();
    String::from_utf8(split(&bytes).0).unwrap()
}

fn meta_value(frame: &ParentFrame) -> Value {
    serde_json::from_str(&meta_text(frame)).unwrap()
}

/// Both run frames, each as a function of the workflow node.
fn run_frames_of(workflow: RunWorkflow) -> [(&'static str, ParentFrame); 2] {
    [
        ("run", run_frame(workflow)),
        ("shared_run", shared_run_frame(workflow)),
    ]
}

#[test]
fn the_run_frames_carry_the_workflow_node_after_the_origin_with_pinned_bytes() {
    for (kind, frame) in run_frames_of(in_workflow()) {
        let text = meta_text(&frame);
        assert!(
            text.contains(&format!(r#""origin":4,{IN_WORKFLOW_TEXT}"lineage":"#)),
            "{kind}: {text}"
        );
        let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
        assert_eq!(decode_parent_bytes(&bytes), Ok(frame), "{kind}");
    }
}

#[test]
fn the_run_frames_of_a_task_outside_a_workflow_say_so() {
    for (kind, frame) in run_frames_of(RunWorkflow::NotInWorkflow) {
        let text = meta_text(&frame);
        assert!(
            text.contains(&format!(r#""origin":4,{NOT_IN_WORKFLOW_TEXT}"lineage":"#)),
            "{kind}: {text}"
        );
        let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
        assert_eq!(decode_parent_bytes(&bytes), Ok(frame), "{kind}");
    }
}

#[test]
fn a_run_frame_without_the_workflow_member_is_malformed() {
    for (kind, frame) in run_frames_of(in_workflow()) {
        let mut meta = meta_value(&frame);
        meta.as_object_mut().unwrap().remove("workflow");
        assert!(
            matches!(
                decode_parent_bytes(&framed(&meta.to_string(), b"{}")),
                Err(ParentFrameRefusal::Malformed(_))
            ),
            "{kind}"
        );
    }
}

#[test]
fn a_run_frame_with_a_workflow_member_that_breaks_its_rule_is_refused() {
    let cases: [(&str, Value); 7] = [
        ("an unknown kind", json!({"kind": "in_a_tree"})),
        (
            "a negative step number",
            json!({"kind": "in_workflow", "workflow_id": Uuid::from_u128(1),
                   "step_seq": -1, "root_workflow_id": Uuid::from_u128(2)}),
        ),
        (
            "a step number below 1",
            json!({"kind": "in_workflow", "workflow_id": Uuid::from_u128(1),
                   "step_seq": 0, "root_workflow_id": Uuid::from_u128(2)}),
        ),
        (
            "no step number",
            json!({"kind": "in_workflow", "workflow_id": Uuid::from_u128(1),
                   "root_workflow_id": Uuid::from_u128(2)}),
        ),
        (
            "no tree root",
            json!({"kind": "in_workflow", "workflow_id": Uuid::from_u128(1), "step_seq": 1}),
        ),
        (
            "a workflow member on a task outside a workflow",
            json!({"kind": "not_in_workflow", "workflow_id": Uuid::from_u128(1)}),
        ),
        ("a text for a member", json!("in_workflow")),
    ];
    for (kind, frame) in run_frames_of(in_workflow()) {
        for (what, workflow) in &cases {
            let mut meta = meta_value(&frame);
            meta["workflow"] = workflow.clone();
            assert!(
                matches!(
                    decode_parent_bytes(&framed(&meta.to_string(), b"{}")),
                    Err(ParentFrameRefusal::Malformed(_))
                ),
                "{kind}: {what}"
            );
        }
    }
}

#[test]
fn a_peer_of_version_seventeen_is_a_protocol_mismatch() {
    let init = framed(r#"{"kind":"init","protocol":17}"#, b"");
    assert_eq!(
        decode_parent_bytes(&init),
        Err(ParentFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(17),
        })),
    );
    let ready = framed(r#"{"kind":"ready","protocol":17,"pid":5}"#, b"");
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(17),
        })),
    );
}
