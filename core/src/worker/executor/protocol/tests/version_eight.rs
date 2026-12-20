//! The content that version 8 renames: the lease of the child is `run_lease`
//! (version 7: `claim_lease`) in the run frames and as the renewal frame.
//! Pinned bytes under the new names, the refusal of the old names, and the
//! named mismatch of a version-7 peer. The version of this build is pinned
//! in `version_nine`.

use serde_json::json;

use super::*;

/// A version-7 child: its ready frame is named as a mismatch.
#[test]
fn a_version_seven_ready_frame_is_a_protocol_mismatch() {
    let ready = framed(
        r#"{"kind":"ready","protocol":7,"pid":4242,"rss_mb":27.25}"#,
        b"",
    );
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(7),
        })),
    );
}

/// The renewal frame has the tag `run_lease`, the lease in `lease`, and no
/// body.
#[test]
fn the_renewal_frame_has_the_tag_run_lease() {
    assert_parent_bytes(
        &ParentFrame::RunLease(RunLease::Until {
            remaining_micros: RunLeaseMicros::new(1_500_000).unwrap(),
        }),
        &framed(
            r#"{"kind":"run_lease","lease":{"kind":"until","remaining_micros":1500000}}"#,
            b"",
        ),
    );
}

/// The run frame carries its lease in the field `run_lease`.
#[test]
fn the_run_frame_has_the_field_run_lease() {
    let meta = json!({
        "kind": "run",
        "task_id": T1,
        "task_name": "t",
        "queue_name": "default",
        "attempt": 1,
        "max_retries": 0,
        "worker_id": 1,
        "claim_generation": 7,
        "begun_at": "2026-11-16T09:30:00Z",
        "retention_class_id": 1,
        "tree_root": "00000000-0000-0000-0000-000000007007",
        "operation_chain_root": "00000000-0000-0000-0000-000000007007",
        "origin": 1,
        "workflow": {"kind": "not_in_workflow"},
        "lineage": {"rerun_epoch": null, "origin": {"kind": "sent_by_caller"}, "root_origin": {"kind": "sent_by_caller"}},
        "work": {"kind": "run", "cancel_grace_micros": 1000000},
        "trace": {"kind": "no_carrier"},
        "run_lease": {"kind": "not_enforced"},
    });
    let decoded = decode_parent_bytes(&framed(&meta.to_string(), b"{}"));
    assert!(
        matches!(
            decoded,
            Ok(ParentFrame::Run {
                run_lease: RunLease::NotEnforced,
                ..
            })
        ),
        "{decoded:?}"
    );
}

/// The tag of version 7 is no frame kind of version 8.
#[test]
fn the_version_seven_renewal_tag_is_refused() {
    let meta = json!({"kind": "claim_lease", "lease": {"kind": "not_enforced"}});
    assert_eq!(
        malformed_parent(&framed(&meta.to_string(), b"")),
        MalformedFrame::UnknownKind {
            field: "kind".to_owned(),
            kind: BoundedText::cut("claim_lease"),
        },
    );
}

/// The field of version 7 is no field of a run frame of version 8: a frame
/// that carries it is malformed, whether or not it also carries `run_lease`.
#[test]
fn the_version_seven_run_field_is_refused() {
    let meta = json!({
        "kind": "run",
        "task_id": T1,
        "task_name": "t",
        "queue_name": "default",
        "attempt": 1,
        "max_retries": 0,
        "worker_id": 1,
        "claim_generation": 7,
        "begun_at": "2026-11-16T09:30:00Z",
        "retention_class_id": 1,
        "tree_root": "00000000-0000-0000-0000-000000007007",
        "operation_chain_root": "00000000-0000-0000-0000-000000007007",
        "origin": 1,
        "workflow": {"kind": "not_in_workflow"},
        "lineage": {"rerun_epoch": null, "origin": {"kind": "sent_by_caller"}, "root_origin": {"kind": "sent_by_caller"}},
        "work": {"kind": "run", "cancel_grace_micros": 1000000},
        "trace": {"kind": "no_carrier"},
        "claim_lease": {"kind": "not_enforced"},
    });
    assert_eq!(
        malformed_parent(&framed(&meta.to_string(), b"{}")),
        MalformedFrame::UnknownField {
            field: "claim_lease".to_owned(),
        },
    );
}
