//! The content that version 22 adds: `sends_and_starts` in the init frame, the
//! setting of the client that serves the worker, and the cause `timeout` of
//! `cancel_run`. Pinned bytes, the refusal of a missing or unknown setting and
//! of a cause that does not fit its run, and the named mismatch of a peer of
//! version 21.

use serde_json::json;

use super::version_three::handler_init;
use super::*;
use crate::client::SendsAndStarts;

/// The bytes of an init frame with `setting`, and the frame.
fn init_with(setting: SendsAndStarts) -> (Vec<u8>, ParentFrame) {
    let frame = ParentFrame::Init(InitFrame {
        sends_and_starts: setting,
        ..handler_init()
    });
    let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
    (bytes, frame)
}

/// The metadata of an init frame, for a test that changes a member.
fn init_meta() -> serde_json::Value {
    let (bytes, _frame) = init_with(SendsAndStarts::Allowed);
    serde_json::from_slice(&split(&bytes).0).unwrap()
}

#[test]
fn an_init_frame_carries_each_sends_and_starts_setting_and_reads_it_back() {
    for (setting, text) in [
        (SendsAndStarts::Allowed, "allowed"),
        (SendsAndStarts::TurnedOff, "turned_off"),
    ] {
        let (bytes, frame) = init_with(setting);
        let meta = String::from_utf8(split(&bytes).0).unwrap();
        let expected = format!(
            r#""stored_value_limit_bytes":1048576,"sends_and_starts":"{text}","notice_forwarding":"#
        );
        assert!(meta.contains(&expected), "{meta}");
        assert_eq!(decode_parent_bytes(&bytes), Ok(frame));
    }
}

#[test]
fn an_init_frame_without_the_sends_and_starts_setting_is_malformed() {
    let mut meta = init_meta();
    meta.as_object_mut().unwrap().remove("sends_and_starts");
    assert_eq!(
        malformed_parent(&framed(&meta.to_string(), b"")),
        MalformedFrame::MissingField {
            field: "sends_and_starts".to_owned(),
        },
    );
}

#[test]
fn an_unknown_sends_and_starts_setting_is_refused_with_its_field() {
    let field = || "sends_and_starts".to_owned();
    let cases = [
        (
            json!("off"),
            MalformedFrame::BrokenRule {
                field: field(),
                rule: "is not one of allowed, turned_off",
            },
        ),
        (
            json!(true),
            MalformedFrame::WrongType {
                field: field(),
                expected: ExpectedType::Text,
            },
        ),
    ];
    for (setting, expected) in cases {
        let mut meta = init_meta();
        meta["sends_and_starts"] = setting.clone();
        assert_eq!(
            malformed_parent(&framed(&meta.to_string(), b"")),
            expected,
            "{setting}"
        );
    }
}

#[test]
fn the_stop_of_a_timeout_names_its_cause() {
    assert_parent_bytes(
        &ParentFrame::CancelRun {
            target: CancelTarget::Isolated {
                task_id: task_id(T1),
            },
            cause: CancelRunCause::Timeout,
        },
        &framed(
            concat!(
                r#"{"kind":"cancel_run","target":{"kind":"isolated","#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000001"},"cause":"timeout"}"#,
            ),
            b"",
        ),
    );
}

/// A shared child holds the deadlines of its runs itself, so no parent tells it
/// of one.
#[test]
fn the_stop_of_a_timeout_for_the_run_of_a_shared_child_is_malformed() {
    let shared = json!({"kind": "shared", "dispatch": 7, "task_id": T2});
    let stop = json!({"kind": "cancel_run", "target": shared, "cause": "timeout"});
    assert_eq!(
        malformed_parent(&framed(&stop.to_string(), b"")),
        MalformedFrame::BrokenRule {
            field: "cause".to_owned(),
            rule: "is timeout for the run of a shared child, which holds the deadline itself",
        },
    );
}

#[test]
fn a_peer_of_version_twenty_one_is_a_protocol_mismatch() {
    let init = framed(r#"{"kind":"init","protocol":21}"#, b"");
    assert_eq!(
        decode_parent_bytes(&init),
        Err(ParentFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(21),
        })),
    );
    let ready = framed(r#"{"kind":"ready","protocol":21,"pid":5}"#, b"");
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(21),
        })),
    );
}
