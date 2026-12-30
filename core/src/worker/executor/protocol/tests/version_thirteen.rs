//! The content that version 13 adds: the attempt relay frames `attempt_call`
//! and `attempt_reply`, and the `tree_root` of the run frames; and the member
//! `claim_generation` that version 22 adds to `attempt_call`. Pinned bytes, the
//! round trip of each form, the bounds, and the refusal of a frame that does not
//! follow its rule.

use serde_json::json;

use super::*;
use crate::worker::executor::protocol::{
    AttemptCallFrame, AttemptCallId, AttemptOccupant, AttemptReply, AttemptReplyFrame,
    CallMetaRefused, CallNotFramed,
};
use perennial_core_operations::operations::wire::frame_bounds::ATTEMPT_CALL_META_MAXIMUM;
use perennial_core_operations::operations::wire::{WireCall, WireReply};

const CALL_META: &[u8] = br#"{"op":"write_output","args":{"seq":1}}"#;

fn call(values: &[u8]) -> WireCall {
    WireCall {
        meta: CALL_META.to_vec(),
        values: values.to_vec(),
    }
}

fn call_id(number: u64) -> AttemptCallId {
    AttemptCallId::new(number).unwrap()
}

fn shared_occupant() -> AttemptOccupant {
    AttemptOccupant::Shared {
        dispatch: DispatchNumber::new(3).unwrap(),
        task_id: task_id(T1),
    }
}

fn isolated_occupant() -> AttemptOccupant {
    AttemptOccupant::Isolated {
        task_id: task_id(T1),
        claim_generation: 5,
    }
}

#[test]
fn an_attempt_call_of_a_shared_run_carries_the_call_in_its_body_and_names_the_dispatch() {
    let frame = ChildFrame::AttemptCall(
        AttemptCallFrame::new(call_id(7), shared_occupant(), &call(b"chunk bytes")).unwrap(),
    );
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    let (meta, body) = split(&bytes);
    assert_eq!(
        String::from_utf8(meta).unwrap(),
        format!(
            r#"{{"kind":"attempt_call","call_id":7,"dispatch":3,"task_id":"{T1}","claim_generation":null,"call_meta_bytes":{}}}"#,
            CALL_META.len()
        )
    );
    assert_eq!(body, [CALL_META, b"chunk bytes".as_slice()].concat());
    assert_eq!(decode_child_bytes(&bytes), Ok(frame));
}

#[test]
fn an_attempt_call_of_an_isolated_run_names_its_claim_generation_and_no_dispatch() {
    let frame = ChildFrame::AttemptCall(
        AttemptCallFrame::new(call_id(1), isolated_occupant(), &call(b"")).unwrap(),
    );
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    let (meta, _body) = split(&bytes);
    assert_eq!(
        String::from_utf8(meta).unwrap(),
        format!(
            r#"{{"kind":"attempt_call","call_id":1,"dispatch":null,"task_id":"{T1}","claim_generation":5,"call_meta_bytes":{}}}"#,
            CALL_META.len()
        )
    );
    assert_eq!(decode_child_bytes(&bytes), Ok(frame));
}

/// The metadata of a call frame whose members `dispatch` and
/// `claim_generation` have the values `dispatch` and `claim_generation`.
fn call_frame_naming(dispatch: &str, claim_generation: &str) -> Vec<u8> {
    framed(
        &format!(
            r#"{{"kind":"attempt_call","call_id":1,"dispatch":{dispatch},"task_id":"{T1}","claim_generation":{claim_generation},"call_meta_bytes":2}}"#
        ),
        b"{}",
    )
}

#[test]
fn an_attempt_call_names_one_of_its_dispatch_and_its_claim_generation() {
    assert!(decode_child_bytes(&call_frame_naming("null", "5")).is_ok());
    assert!(decode_child_bytes(&call_frame_naming("3", "null")).is_ok());
    for (dispatch, claim_generation) in [("3", "5"), ("null", "null")] {
        assert_eq!(
            malformed_child(&call_frame_naming(dispatch, claim_generation)),
            MalformedFrame::BrokenRule {
                field: "claim_generation".to_owned(),
                rule: "an isolated run names its claim generation, and a shared run names none",
            },
            "dispatch {dispatch}, claim generation {claim_generation}"
        );
    }
}

#[test]
fn an_attempt_call_refuses_a_claim_generation_that_no_claim_has() {
    let field = || "claim_generation".to_owned();
    for (value, expected) in [
        ("0", MalformedFrame::OutOfBounds { field: field() }),
        ("-1", MalformedFrame::OutOfBounds { field: field() }),
        (
            r#""5""#,
            MalformedFrame::WrongType {
                field: field(),
                expected: ExpectedType::WholeNumber,
            },
        ),
    ] {
        assert_eq!(
            malformed_child(&call_frame_naming("null", value)),
            expected,
            "{value}"
        );
    }
    let missing = format!(
        r#"{{"kind":"attempt_call","call_id":1,"dispatch":null,"task_id":"{T1}","call_meta_bytes":2}}"#
    );
    assert_eq!(
        malformed_child(&framed(&missing, b"{}")),
        MalformedFrame::MissingField { field: field() }
    );
}

#[test]
fn the_call_of_a_frame_comes_back_as_the_wire_call_that_went_in() {
    let wire = call(&[0xff, 0x00, 0x7b]);
    let frame = AttemptCallFrame::new(call_id(9), isolated_occupant(), &wire).unwrap();
    assert_eq!(frame.call_meta(), CALL_META);
    assert_eq!(frame.call_values(), &[0xff, 0x00, 0x7b]);
    assert_eq!(frame.into_call(), wire);
}

#[test]
fn an_attempt_call_with_metadata_over_the_bound_or_not_json_is_refused_before_it_is_sent() {
    let too_wide = WireCall {
        meta: vec![b' '; ATTEMPT_CALL_META_MAXIMUM + 1],
        values: Vec::new(),
    };
    assert_eq!(
        AttemptCallFrame::new(call_id(1), isolated_occupant(), &too_wide),
        Err(CallNotFramed::Metadata(CallMetaRefused::OverBound {
            bytes: ATTEMPT_CALL_META_MAXIMUM + 1
        }))
    );
    let not_json = WireCall {
        meta: b"{not json".to_vec(),
        values: Vec::new(),
    };
    assert_eq!(
        AttemptCallFrame::new(call_id(1), isolated_occupant(), &not_json),
        Err(CallNotFramed::Metadata(CallMetaRefused::NotJson))
    );
}

/// The bound of the body counts the metadata and the values together. A small
/// bound stands for the one of the protocol, so the test makes no call of a
/// gigabyte.
#[test]
fn an_attempt_call_whose_metadata_and_values_are_over_the_bound_of_a_body_gets_no_frame() {
    let bound = CALL_META.len() + 4;
    let frame_of = |values: &[u8]| {
        AttemptCallFrame::within(call_id(1), isolated_occupant(), &call(values), bound)
    };
    assert_eq!(
        frame_of(b"1234").map(AttemptCallFrame::into_call),
        Ok(call(b"1234"))
    );
    assert_eq!(
        frame_of(b"12345"),
        Err(CallNotFramed::BodyOverBound {
            bytes: bound + 1,
            bound
        })
    );
}

#[test]
fn an_attempt_call_of_the_widest_legal_metadata_travels_in_one_frame() {
    use perennial_core_operations::operations::wire::WIRE_META_MAXIMUM;
    assert_eq!(ATTEMPT_CALL_META_MAXIMUM, WIRE_META_MAXIMUM);
    let prefix = br#"{"op":"send_task_batch","args":""#;
    let suffix = br#""}"#;
    let mut meta = prefix.to_vec();
    meta.resize(WIRE_META_MAXIMUM - suffix.len(), b'a');
    meta.extend_from_slice(suffix);
    assert_eq!(meta.len(), WIRE_META_MAXIMUM);
    let wire = WireCall {
        meta,
        values: Vec::new(),
    };
    let frame = ChildFrame::AttemptCall(
        AttemptCallFrame::new(call_id(1), isolated_occupant(), &wire).unwrap(),
    );
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    assert_eq!(decode_child_bytes(&bytes), Ok(frame));
}

const _: () = assert!(
    ATTEMPT_CALL_META_MAXIMUM == MAX_META_BYTES as usize
        && perennial_core_operations::operations::wire::families::attempts::ATTEMPT_META_MAXIMUM
            <= ATTEMPT_CALL_META_MAXIMUM,
    "the bound of the call metadata is the bound of the frame metadata, and every attempt call fits it"
);

#[test]
fn a_call_number_starts_at_one_and_counts_up() {
    assert_eq!(AttemptCallId::new(0), None);
    assert_eq!(AttemptCallId::FIRST.get(), 1);
    assert_eq!(AttemptCallId::FIRST.next().get(), 2);
}

#[test]
fn an_attempt_call_refuses_a_missing_number_a_zero_number_and_an_unknown_field() {
    let good = format!(
        r#"{{"kind":"attempt_call","call_id":1,"dispatch":null,"task_id":"{T1}","claim_generation":5,"call_meta_bytes":2}}"#
    );
    assert!(decode_child_bytes(&framed(&good, b"{}")).is_ok());
    let zero = good.replace(r#""call_id":1"#, r#""call_id":0"#);
    assert!(matches!(
        malformed_child(&framed(&zero, b"{}")),
        MalformedFrame::OutOfBounds { .. }
    ));
    let missing = good.replace(r#""call_id":1,"#, "");
    assert!(matches!(
        malformed_child(&framed(&missing, b"{}")),
        MalformedFrame::MissingField { .. }
    ));
    let extra = good.replace(r#""call_meta_bytes":2"#, r#""call_meta_bytes":2,"fence":1"#);
    assert!(matches!(
        malformed_child(&framed(&extra, b"{}")),
        MalformedFrame::UnknownField { .. }
    ));
}

#[test]
fn an_attempt_call_whose_metadata_is_longer_than_its_body_or_not_json_is_malformed() {
    let longer = format!(
        r#"{{"kind":"attempt_call","call_id":1,"dispatch":null,"task_id":"{T1}","claim_generation":5,"call_meta_bytes":9}}"#
    );
    assert!(matches!(
        malformed_child(&framed(&longer, b"{}")),
        MalformedFrame::OutOfBounds { .. }
    ));
    let not_json = format!(
        r#"{{"kind":"attempt_call","call_id":1,"dispatch":null,"task_id":"{T1}","claim_generation":5,"call_meta_bytes":2}}"#
    );
    assert!(matches!(
        malformed_child(&framed(&not_json, b"{x")),
        MalformedFrame::BrokenRule { .. }
    ));
}

/// The claim generation names the run. The rest of the fence of a call is the
/// parent's: a child that writes it breaks the protocol.
#[test]
fn an_attempt_call_names_no_worker_id_and_no_tree_root() {
    for extra in [
        r#""worker_id":1"#.to_owned(),
        format!(r#""tree_root":"{T1}""#),
    ] {
        let with_fence = format!(
            r#"{{"kind":"attempt_call","call_id":1,"dispatch":null,"task_id":"{T1}","claim_generation":5,"call_meta_bytes":2,{extra}}}"#
        );
        assert!(
            matches!(
                malformed_child(&framed(&with_fence, b"{}")),
                MalformedFrame::UnknownField { .. }
            ),
            "{extra}"
        );
    }
}

fn answered() -> AttemptReply {
    AttemptReply::Reply(WireReply::Answered {
        meta: br#"{"answer":{}}"#.to_vec(),
        values: b"value bytes".to_vec(),
    })
}

fn refusal() -> AttemptReply {
    AttemptReply::Reply(WireReply::Refused {
        meta: br#"{"class":"InvalidCall"}"#.to_vec(),
    })
}

#[test]
fn an_attempt_reply_round_trips_for_an_answer_a_refusal_and_a_parent_defect() {
    for reply in [answered(), refusal(), AttemptReply::ParentDefect] {
        let frame = ParentFrame::AttemptReply(AttemptReplyFrame::new(call_id(4), &reply));
        let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
        let decoded = decode_parent_bytes(&bytes).unwrap();
        let ParentFrame::AttemptReply(decoded) = decoded else {
            panic!("an attempt reply decodes as one");
        };
        assert_eq!(decoded.call_id, call_id(4));
        assert_eq!(decoded.into_reply(), reply);
    }
}

#[test]
fn the_bytes_of_an_attempt_reply_are_pinned() {
    let frame = ParentFrame::AttemptReply(AttemptReplyFrame::new(call_id(4), &answered()));
    let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
    let (meta, body) = split(&bytes);
    assert_eq!(
        String::from_utf8(meta).unwrap(),
        r#"{"kind":"attempt_reply","call_id":4,"reply":{"kind":"answered","meta_bytes":13}}"#
    );
    assert_eq!(body, br#"{"answer":{}}value bytes"#.to_vec());
    let defect = ParentFrame::AttemptReply(AttemptReplyFrame::new(
        call_id(5),
        &AttemptReply::ParentDefect,
    ));
    let (meta, body) = split(&encode_parent_frame(&defect).unwrap().to_bytes());
    assert_eq!(
        String::from_utf8(meta).unwrap(),
        r#"{"kind":"attempt_reply","call_id":5,"reply":{"kind":"parent_defect"}}"#
    );
    assert!(body.is_empty());
}

#[test]
fn an_attempt_reply_refuses_a_refusal_with_value_bytes_a_defect_with_a_body_and_an_unknown_kind() {
    let refused_with_values = framed(
        r#"{"kind":"attempt_reply","call_id":1,"reply":{"kind":"refused","meta_bytes":2}}"#,
        b"{}values",
    );
    assert!(matches!(
        malformed_parent(&refused_with_values),
        MalformedFrame::BrokenRule { .. }
    ));
    let defect_with_body = framed(
        r#"{"kind":"attempt_reply","call_id":1,"reply":{"kind":"parent_defect"}}"#,
        b"x",
    );
    assert!(matches!(
        malformed_parent(&defect_with_body),
        MalformedFrame::UnexpectedBody { .. }
    ));
    let unknown = framed(
        r#"{"kind":"attempt_reply","call_id":1,"reply":{"kind":"later"}}"#,
        b"",
    );
    assert!(matches!(
        malformed_parent(&unknown),
        MalformedFrame::UnknownKind { .. }
    ));
}

#[test]
fn a_run_frame_carries_the_tree_root_of_its_run_and_refuses_a_missing_one() {
    let text = json!({
        "kind": "run",
        "task_id": T1,
        "task_name": "t",
        "queue_name": "default",
        "attempt": 1,
        "max_retries": 0,
        "worker_id": 1,
        "claim_generation": 1,
        "begun_at": "2026-11-16T09:30:00.123456Z",
        "retention_class_id": 1,
        "origin": 1,
        "workflow": {"kind": "not_in_workflow"},
        "lineage": {"rerun_epoch": null, "origin": {"kind": "sent_by_caller"}, "root_origin": {"kind": "sent_by_caller"}},
        "work": {"kind": "run", "cancel_grace_micros": 1000000},
        "trace": {"kind": "no_carrier"},
        "run_lease": {"kind": "not_enforced"},
    });
    assert!(matches!(
        malformed_parent(&framed(&text.to_string(), b"{}")),
        MalformedFrame::MissingField { field } if field == "tree_root"
    ));
}
