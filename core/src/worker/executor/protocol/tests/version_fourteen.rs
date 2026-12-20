//! The content that version 14 adds: the member `lineage` of the run frames
//! (the rerun epoch, the origin and the root origin of the task run). Pinned
//! forms, the round trip of each origin, and the refusal of a member that does
//! not follow its rule.

use std::num::NonZeroU32;

use serde_json::{json, Value};

use super::*;
use crate::core::task::{AttemptLineage, AttemptOrigin, RerunEpoch, RootOrigin};
use crate::refusal::{RunId, TaskRunId, WorkflowRunId};

fn run_frame(lineage: AttemptLineage) -> ParentFrame {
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
            tree_root: uuid::Uuid::from_u128(0x7007),
            operation_chain_root: uuid::Uuid::from_u128(0x7007),
            origin: 3,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            lineage,
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    crate::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            trace: crate::events::RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
    }
}

fn epoch(value: u32) -> RerunEpoch {
    RerunEpoch::Rerun(NonZeroU32::new(value).expect("a non-zero epoch"))
}

fn workflow(id: u128) -> RunId {
    RunId::Workflow(WorkflowRunId::new(uuid::Uuid::from_u128(id)))
}

fn task(id: u128) -> RunId {
    RunId::Task(TaskRunId::new(uuid::Uuid::from_u128(id)))
}

fn fire_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 16, 9, 0, 0).unwrap()
}

/// The origins of every kind, each with the wire form that it must have.
fn origins_with_wire_forms() -> Vec<(AttemptOrigin, Value)> {
    vec![
        (
            AttemptOrigin::SentByCaller,
            json!({"kind": "sent_by_caller"}),
        ),
        (
            AttemptOrigin::ScheduledFire {
                schedule: "nightly".to_owned(),
                fire_time: fire_time(),
            },
            json!({"kind": "scheduled_fire", "schedule": "nightly",
                   "fire_time": "2026-11-16T09:00:00Z"}),
        ),
        (
            AttemptOrigin::SentByRun {
                run: workflow(0x51),
                step: Some(4),
            },
            json!({"kind": "sent_by_run", "run": "00000000-0000-0000-0000-000000000051",
                   "run_kind": "workflow", "step": 4}),
        ),
        (
            AttemptOrigin::SentByRun {
                run: task(0x52),
                step: None,
            },
            json!({"kind": "sent_by_run", "run": "00000000-0000-0000-0000-000000000052",
                   "run_kind": "task", "step": null}),
        ),
        (
            AttemptOrigin::RerunOf { source: task(0x53) },
            json!({"kind": "rerun_of", "source": "00000000-0000-0000-0000-000000000053",
                   "source_kind": "task"}),
        ),
        (
            AttemptOrigin::EndHookOf {
                run: workflow(0x54),
                step: None,
            },
            json!({"kind": "end_hook_of", "run": "00000000-0000-0000-0000-000000000054",
                   "run_kind": "workflow", "step": null}),
        ),
    ]
}

fn meta_of(frame: &ParentFrame) -> Value {
    let bytes = encode_parent_frame(frame).unwrap().to_bytes();
    let (meta, _body) = split(&bytes);
    serde_json::from_slice(&meta).unwrap()
}

fn reframed(meta: &Value) -> Vec<u8> {
    framed(&meta.to_string(), b"{}")
}

#[test]
fn the_lineage_of_a_run_frame_has_the_pinned_form_for_each_origin() {
    for (origin, wire) in origins_with_wire_forms() {
        let frame = run_frame(AttemptLineage::new(
            epoch(3),
            origin.clone(),
            RootOrigin::Known(AttemptOrigin::SentByCaller),
        ));
        assert_eq!(
            meta_of(&frame)["lineage"],
            json!({"rerun_epoch": 3, "origin": wire,
                   "root_origin": {"kind": "sent_by_caller"}}),
            "{origin:?}"
        );
    }
}

#[test]
fn a_root_that_is_no_longer_stored_and_a_run_that_is_no_rerun_write_null() {
    let frame = run_frame(AttemptLineage::new(
        RerunEpoch::NotARerun,
        AttemptOrigin::SentByCaller,
        RootOrigin::NoLongerStored,
    ));
    assert_eq!(
        meta_of(&frame)["lineage"],
        json!({"rerun_epoch": null, "origin": {"kind": "sent_by_caller"}, "root_origin": null})
    );
}

#[test]
fn the_lineage_of_each_origin_round_trips_through_the_run_frame_and_the_shared_run_frame() {
    for (origin, _wire) in origins_with_wire_forms() {
        for root_origin in [
            RootOrigin::Known(origin.clone()),
            RootOrigin::NoLongerStored,
        ] {
            let frame = run_frame(AttemptLineage::new(
                epoch(i32::MAX.unsigned_abs()),
                origin.clone(),
                root_origin,
            ));
            let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
            assert_eq!(decode_parent_bytes(&bytes), Ok(frame));
        }
    }
    let ParentFrame::Run { run, run_lease } = run_frame(AttemptLineage::of_plain_send()) else {
        panic!("a run frame");
    };
    let shared = ParentFrame::SharedRun {
        run: SharedRunFrame {
            dispatch: DispatchNumber::new(2).unwrap(),
            task_id: run.task_id,
            task_name: run.task_name,
            queue_name: run.queue_name,
            attempt: run.attempt,
            max_retries: run.max_retries,
            worker_id: run.worker_id,
            claim_generation: run.claim_generation,
            begun_at: run.begun_at,
            retention_class_id: run.retention_class_id,
            tree_root: run.tree_root,
            operation_chain_root: run.operation_chain_root,
            origin: run.origin,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            lineage: AttemptLineage::new(
                epoch(9),
                AttemptOrigin::RerunOf { source: task(7) },
                RootOrigin::Known(AttemptOrigin::SentByCaller),
            ),
            work: SharedWork::ThreadTask {
                timeout_micros: TaskTimeoutMicros::new(5_000_000).unwrap(),
            },
            trace: run.trace,
            input: run.input,
        },
        run_lease,
    };
    let bytes = encode_parent_frame(&shared).unwrap().to_bytes();
    assert_eq!(decode_parent_bytes(&bytes), Ok(shared));
}

#[test]
fn a_run_frame_without_its_lineage_is_malformed() {
    let mut meta = meta_of(&run_frame(AttemptLineage::of_plain_send()));
    meta.as_object_mut().unwrap().remove("lineage");
    assert!(matches!(
        malformed_parent(&reframed(&meta)),
        MalformedFrame::MissingField { field } if field == "lineage"
    ));
}

#[test]
fn a_lineage_that_breaks_its_rule_is_malformed_and_names_the_member() {
    let base = meta_of(&run_frame(AttemptLineage::of_plain_send()));
    let with = |change: &dyn Fn(&mut Value)| {
        let mut meta = base.clone();
        change(&mut meta["lineage"]);
        malformed_parent(&reframed(&meta))
    };
    assert!(matches!(
        with(&|lineage| lineage["rerun_epoch"] = json!(0)),
        MalformedFrame::OutOfBounds { field } if field == "lineage.rerun_epoch"
    ));
    assert!(matches!(
        with(&|lineage| lineage["extra"] = json!(1)),
        MalformedFrame::UnknownField { field } if field == "lineage.extra"
    ));
    assert!(matches!(
        with(&|lineage| lineage["origin"]["kind"] = json!("by_magic")),
        MalformedFrame::UnknownKind { field, .. } if field == "lineage.origin.kind"
    ));
    assert!(matches!(
        with(&|lineage| lineage["origin"] = json!({"kind": "sent_by_run",
            "run": "00000000-0000-0000-0000-000000000051", "run_kind": "pipeline", "step": null})),
        MalformedFrame::BrokenRule { field, .. } if field == "lineage.origin.run_kind"
    ));
    assert!(matches!(
        with(&|lineage| lineage["origin"] = json!({"kind": "sent_by_run",
            "run": "00000000-0000-0000-0000-000000000051", "run_kind": "workflow", "step": -1})),
        MalformedFrame::OutOfBounds { field } if field == "lineage.origin.step"
    ));
    assert!(matches!(
        with(&|lineage| lineage["origin"] = json!(null)),
        MalformedFrame::WrongType { field, .. } if field == "lineage.origin"
    ));
}
