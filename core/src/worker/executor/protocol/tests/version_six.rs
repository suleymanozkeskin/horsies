//! The content that version 6 adds: the claim lease of the child. The run
//! frames carry `claim_lease`; the `claim_lease` frame renews it. Pinned
//! bytes, the bounds of `remaining_ms`, the refusals, and the named
//! mismatch of a version-5 peer.

use serde_json::{json, Value};

use super::*;

fn malformed_parent_value(meta: &Value, body: &[u8]) -> MalformedFrame {
    malformed_parent(&framed(&meta.to_string(), body))
}

fn lease_ms(milliseconds: u64) -> ClaimLease {
    ClaimLease::Until {
        remaining_ms: ClaimLeaseMs::new(milliseconds).unwrap(),
    }
}

/// A run frame of `T5` with the lease `claim_lease`.
fn run_with(claim_lease: ClaimLease) -> ParentFrame {
    ParentFrame::Run {
        run: RunFrame {
            task_id: task_id(T5),
            task_name: "app.tasks.add".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: crate::events::MaxRetries::SMALLEST,
            worker_id: "worker-1".to_owned(),
            claimed_at: whole_second_claim_time(),
            orphan_self_heal: OrphanSelfHeal::Off,
            work: IsolatedWork::Run,
            trace: crate::events::RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        claim_lease,
    }
}

/// A shared run frame of `T5` with the lease `claim_lease`.
fn shared_run_with(claim_lease: ClaimLease) -> ParentFrame {
    ParentFrame::SharedRun {
        run: SharedRunFrame {
            dispatch: DispatchNumber::new(4).unwrap(),
            task_id: task_id(T5),
            task_name: "app.tasks.fetch".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: crate::events::MaxRetries::SMALLEST,
            worker_id: "worker-1".to_owned(),
            claimed_at: whole_second_claim_time(),
            orphan_self_heal: OrphanSelfHeal::Off,
            work: SharedWork::ThreadTask {
                timeout_ms: TaskTimeoutMs::new(5_000).unwrap(),
            },
            trace: crate::events::RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        claim_lease,
    }
}

/// The metadata of an isolated run frame with every field but its lease.
fn run_meta_without_lease() -> Value {
    json!({
        "kind": "run",
        "task_id": T1,
        "task_name": "t",
        "queue_name": "default",
        "attempt": 1,
        "max_retries": 0,
        "worker_id": "w",
        "claimed_at": "2026-11-16T09:30:00Z",
        "orphan_self_heal": false,
        "work": {"kind": "run"},
        "trace": {"kind": "no_carrier"},
    })
}

/// The metadata of a shared run frame with every field but its lease.
fn shared_run_meta_without_lease() -> Value {
    json!({
        "kind": "shared_run",
        "dispatch": 1,
        "task_id": T1,
        "task_name": "t",
        "queue_name": "default",
        "attempt": 1,
        "max_retries": 0,
        "worker_id": "w",
        "claimed_at": "2026-11-16T09:30:00Z",
        "orphan_self_heal": false,
        "work": {"kind": "thread_task", "timeout_ms": 5000},
        "trace": {"kind": "no_carrier"},
    })
}

fn with_lease(meta: &Value, key: &str, lease: Value) -> Value {
    let mut meta = meta.clone();
    let _replaced = meta.as_object_mut().unwrap().insert(key.to_owned(), lease);
    meta
}

#[test]
fn this_build_speaks_version_six() {
    assert_eq!(PROTOCOL_VERSION, 6);
}

/// A version-5 child: its ready frame is named as a mismatch.
#[test]
fn a_version_five_ready_frame_is_a_protocol_mismatch() {
    let ready = framed(
        r#"{"kind":"ready","protocol":5,"pid":4242,"rss_mb":27.25}"#,
        b"",
    );
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(5),
        })),
    );
}

/// The run frames carry the lease after the trace: `until` with the time it
/// leaves, or `not_enforced`.
#[test]
fn the_run_frames_carry_their_claim_lease() {
    assert_parent_bytes(
        &run_with(lease_ms(25_000)),
        &framed(
            concat!(
                r#"{"kind":"run","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""task_name":"app.tasks.add","queue_name":"default","attempt":1,"max_retries":0,"#,
                r#""worker_id":"worker-1","#,
                r#""claimed_at":"2026-11-16T09:30:00Z","orphan_self_heal":false,"#,
                r#""work":{"kind":"run"},"trace":{"kind":"no_carrier"},"#,
                r#""claim_lease":{"kind":"until","remaining_ms":25000}}"#,
            ),
            b"{}",
        ),
    );
    assert_parent_bytes(
        &shared_run_with(ClaimLease::NotEnforced),
        &framed(
            concat!(
                r#"{"kind":"shared_run","dispatch":4,"#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""task_name":"app.tasks.fetch","queue_name":"default","attempt":1,"max_retries":0,"#,
                r#""worker_id":"worker-1","#,
                r#""claimed_at":"2026-11-16T09:30:00Z","orphan_self_heal":false,"#,
                r#""work":{"kind":"thread_task","timeout_ms":5000},"#,
                r#""trace":{"kind":"no_carrier"},"claim_lease":{"kind":"not_enforced"}}"#,
            ),
            b"{}",
        ),
    );
}

/// The renewal frame carries the lease and no body.
#[test]
fn the_claim_lease_frame_has_its_bytes() {
    assert_parent_bytes(
        &ParentFrame::ClaimLease(lease_ms(149_250)),
        &framed(
            r#"{"kind":"claim_lease","lease":{"kind":"until","remaining_ms":149250}}"#,
            b"",
        ),
    );
    assert_parent_bytes(
        &ParentFrame::ClaimLease(ClaimLease::NotEnforced),
        &framed(
            r#"{"kind":"claim_lease","lease":{"kind":"not_enforced"}}"#,
            b"",
        ),
    );
}

/// 0 (the lease ended at the send) and the largest lease round trip in each
/// frame that carries a lease.
#[test]
fn the_bounds_of_the_lease_round_trip_in_each_frame() {
    for lease in [
        lease_ms(0),
        lease_ms(MAX_CLAIM_LEASE_MS),
        ClaimLease::NotEnforced,
    ] {
        for frame in [
            run_with(lease),
            shared_run_with(lease),
            ParentFrame::ClaimLease(lease),
        ] {
            let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
            assert_eq!(decode_parent_bytes(&bytes).unwrap(), frame);
        }
    }
}

/// The largest lease is the fail-closed window of the largest stale
/// threshold: no worker config gives a longer window.
#[test]
fn the_largest_lease_is_the_window_of_the_largest_threshold() {
    assert_eq!(
        MAX_CLAIM_LEASE_MS,
        crate::core::config::recovery::RUNNING_STALE_THRESHOLD_MAX_MS
            / crate::core::config::recovery::FAIL_CLOSED_WINDOW_DIVISOR,
    );
    assert_eq!(MAX_CLAIM_LEASE_MS, 3_600_000);
}

#[test]
fn a_lease_gives_the_time_it_leaves() {
    assert_eq!(
        lease_ms(1_500).remaining(),
        Some(std::time::Duration::from_millis(1_500))
    );
    assert_eq!(ClaimLease::NotEnforced.remaining(), None);
}

/// A run frame of either kind with no lease is refused with the field.
#[test]
fn a_run_frame_without_its_claim_lease_is_refused() {
    for meta in [run_meta_without_lease(), shared_run_meta_without_lease()] {
        assert_eq!(
            malformed_parent_value(&meta, b"{}"),
            MalformedFrame::MissingField {
                field: "claim_lease".to_owned(),
            },
            "{}",
            meta["kind"],
        );
    }
}

/// Each malformed lease is refused with its field, in both run frames (key
/// `claim_lease`) and in the renewal frame (key `lease`).
#[test]
fn each_malformed_claim_lease_is_refused_with_its_field() {
    let over = MAX_CLAIM_LEASE_MS + 1;
    let cases = |key: &str| -> Vec<(Value, MalformedFrame)> {
        vec![
            (
                json!(5),
                MalformedFrame::WrongType {
                    field: key.to_owned(),
                    expected: ExpectedType::Object,
                },
            ),
            (
                json!({"kind": "forever"}),
                MalformedFrame::UnknownKind {
                    field: format!("{key}.kind"),
                    kind: BoundedText::cut("forever"),
                },
            ),
            (
                json!({"kind": "until"}),
                MalformedFrame::MissingField {
                    field: format!("{key}.remaining_ms"),
                },
            ),
            (
                json!({"kind": "until", "remaining_ms": over}),
                MalformedFrame::OutOfBounds {
                    field: format!("{key}.remaining_ms"),
                },
            ),
            (
                json!({"kind": "until", "remaining_ms": -1}),
                MalformedFrame::OutOfBounds {
                    field: format!("{key}.remaining_ms"),
                },
            ),
            (
                json!({"kind": "not_enforced", "remaining_ms": 5}),
                MalformedFrame::UnknownField {
                    field: format!("{key}.remaining_ms"),
                },
            ),
        ]
    };
    for meta in [run_meta_without_lease(), shared_run_meta_without_lease()] {
        for (lease, expected) in cases("claim_lease") {
            let changed = with_lease(&meta, "claim_lease", lease.clone());
            assert_eq!(
                malformed_parent_value(&changed, b"{}"),
                expected,
                "{lease} in {}",
                meta["kind"],
            );
        }
    }
    for (lease, expected) in cases("lease") {
        let meta = json!({"kind": "claim_lease", "lease": lease});
        assert_eq!(malformed_parent_value(&meta, b""), expected, "{lease}");
    }
}

/// A renewal frame with a body, with no lease, or with another field is
/// refused.
#[test]
fn a_claim_lease_frame_with_a_body_or_another_field_is_refused() {
    let lease = json!({"kind": "until", "remaining_ms": 1000});
    assert_eq!(
        malformed_parent_value(&json!({"kind": "claim_lease", "lease": lease}), b"{}"),
        MalformedFrame::UnexpectedBody {
            kind: "claim_lease",
            body_bytes: 2,
        },
    );
    assert_eq!(
        malformed_parent_value(&json!({"kind": "claim_lease"}), b""),
        MalformedFrame::MissingField {
            field: "lease".to_owned(),
        },
    );
    assert_eq!(
        malformed_parent_value(
            &json!({"kind": "claim_lease", "lease": lease, "task_id": T1}),
            b"",
        ),
        MalformedFrame::UnknownField {
            field: "task_id".to_owned(),
        },
    );
}
