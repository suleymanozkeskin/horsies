//! The refusals of the pure preparation of a task rerun that no other test
//! covers: a command id that is no client UUIDv7, a source with no decoded
//! input and no override, and a priority outside its range.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::core::history::identity::keys::{
    creating_run_limit_key_digest, no_creating_run_limit_key_digest,
};
use crate::core::history::rerun::tests::{sample_end, sample_run};
use crate::core::task::TaskRunOrigin;

fn ended_source(decoded_input: Option<DecodedValue>) -> RerunSourceSnapshot {
    let run = sample_run(TaskRunOrigin::Send, None);
    let end = sample_end(&run, RunEndKind::Failed);
    RerunSourceSnapshot::Ended {
        run: Box::new(run),
        end: Box::new(end),
        decoded_input,
    }
}

fn request_for(source: &RerunSourceSnapshot) -> TaskRerunRequest {
    match source {
        RerunSourceSnapshot::Ended { run, .. } => {
            TaskRerunRequest::new(run.task_run_id, 1, "rerun under test")
        }
        RerunSourceSnapshot::Live { .. } | RerunSourceSnapshot::Absent { .. } => {
            panic!("the tests build ended sources only")
        }
    }
}

/// A command id that is no client UUIDv7 is refused before the source is
/// read for eligibility.
#[test]
fn a_command_id_that_is_no_client_uuid7_is_refused() {
    let source = ended_source(Some(DecodedValue::Decoded(b"{}".to_vec())));
    let mut request = request_for(&source);
    request.command_id = Some(Uuid::nil());

    let refused = prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default());

    match refused {
        Err(TaskRerunError::InvalidCommandId { command_id }) => {
            assert_eq!(command_id, Uuid::nil());
        }
        other => panic!("expected InvalidCommandId, got {other:?}"),
    }
}

/// A source that was read with no input override must carry its decoded
/// input: a snapshot without it is a corrupt command record, not a rerun of
/// an empty input.
#[test]
fn a_source_with_no_decoded_input_and_no_override_is_a_corrupt_command_record() {
    let source = ended_source(None);
    let request = request_for(&source);

    let refused = prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default());

    match refused {
        Err(TaskRerunError::CorruptCommandRecord { reason }) => {
            assert!(reason.contains("input_override"), "{reason}");
        }
        other => panic!("expected CorruptCommandRecord, got {other:?}"),
    }
}

/// A priority outside `1..=100` is refused with the value it carried.
#[test]
fn a_priority_outside_its_range_is_refused() {
    for priority in [0_i16, 101] {
        let source = ended_source(Some(DecodedValue::Decoded(b"{}".to_vec())));
        let mut request = request_for(&source);
        request.priority = Some(priority);

        let refused =
            prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default());

        match refused {
            Err(TaskRerunError::Validation(SendValidationError::PriorityOutOfRange {
                priority: refused_priority,
            })) => assert_eq!(refused_priority, priority),
            other => panic!("{priority}: expected PriorityOutOfRange, got {other:?}"),
        }
    }
}

fn ready_limit(
    request: &TaskRerunRequest,
    source_key: Option<Uuid>,
) -> Result<Option<DeclaredRunLimitBinding>, TaskRerunError> {
    let mut run = sample_run(TaskRunOrigin::Send, None);
    run.limit_key_digest = source_key;
    let end = sample_end(&run, RunEndKind::Failed);
    let source = RerunSourceSnapshot::Ended {
        run: Box::new(run),
        end: Box::new(end),
        decoded_input: Some(DecodedValue::Decoded(b"{}".to_vec())),
    };
    match prepare_task_rerun_from_source(request, source, &PrepareSendConfig::default())? {
        PrepareTaskRerunOutcome::Ready(prepared) => Ok(prepared.send.declared_run_limit),
        PrepareTaskRerunOutcome::Refused(refusal) => panic!("the rerun was refused: {refusal:?}"),
    }
}

fn request_with(limit: DeclaredRunLimitBinding) -> TaskRerunRequest {
    let mut request = TaskRerunRequest::new(Uuid::nil(), 1, "rerun under test");
    request.declared_run_limit = Some(limit);
    request
}

#[test]
fn an_input_field_limit_of_a_rerun_keeps_the_key_of_the_source_run() {
    let source_key = Uuid::from_u128(0x1234);
    let request = request_with(DeclaredRunLimitBinding::input_field(
        "l",
        "tenant",
        b"\"acme\"",
    ));
    let limit = ready_limit(&request, Some(source_key))
        .expect("a ready rerun")
        .expect("a limit");
    assert_eq!(limit.limit_key_digest, source_key);
    assert_eq!(
        limit.keying,
        RunLimitKeying::InputField {
            key_field: "tenant".to_owned()
        }
    );
    assert_eq!(limit.limit_name, "l");
}

#[test]
fn an_input_field_limit_of_a_rerun_with_a_new_input_keeps_the_key_that_the_request_carries() {
    let carried = DeclaredRunLimitBinding::input_field("l", "tenant", b"\"other\"");
    let mut request = request_with(carried.clone());
    request.input_override = Some(b"{\"tenant\":\"other\"}".to_vec());
    let limit = ready_limit(&request, Some(Uuid::from_u128(0x1234)))
        .expect("a ready rerun")
        .expect("a limit");
    assert_eq!(limit, carried);
}

#[test]
fn an_input_field_limit_of_a_rerun_whose_source_holds_no_key_is_a_corrupt_command_record() {
    let request = request_with(DeclaredRunLimitBinding::input_field(
        "l",
        "tenant",
        b"\"acme\"",
    ));
    match ready_limit(&request, None) {
        Err(TaskRerunError::CorruptCommandRecord { reason }) => {
            assert!(reason.contains("`l`"), "{reason}");
        }
        other => panic!("expected CorruptCommandRecord, got {other:?}"),
    }
}

#[test]
fn a_per_creating_run_limit_of_a_rerun_counts_the_issuer_of_the_rerun_which_is_no_run() {
    let creator = Uuid::from_u128(0x77);
    let request = request_with(DeclaredRunLimitBinding::creating_run("l", Some(creator)));
    let limit = ready_limit(&request, Some(creating_run_limit_key_digest(creator)))
        .expect("a ready rerun")
        .expect("a limit");
    assert_eq!(limit.limit_key_digest, no_creating_run_limit_key_digest());
    assert_eq!(limit.keying, RunLimitKeying::CreatingRun);
}

#[test]
fn a_whole_limit_of_a_rerun_keeps_its_one_key() {
    let request = request_with(DeclaredRunLimitBinding::whole("l"));
    let limit = ready_limit(&request, Some(Uuid::from_u128(0x5)))
        .expect("a ready rerun")
        .expect("a limit");
    assert_eq!(limit, DeclaredRunLimitBinding::whole("l"));
}

#[test]
fn a_rerun_with_no_declared_limit_has_none() {
    let request = TaskRerunRequest::new(Uuid::nil(), 1, "rerun under test");
    assert_eq!(ready_limit(&request, None).expect("a ready rerun"), None);
}

fn prepared_with(
    decoded_input: &[u8],
    once: Option<SendOnce>,
) -> Result<PreparedTaskRerun, TaskRerunError> {
    let source = ended_source(Some(DecodedValue::Decoded(decoded_input.to_vec())));
    let mut request = request_for(&source);
    request.once = once;
    match prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default())? {
        PrepareTaskRerunOutcome::Ready(prepared) => Ok(*prepared),
        PrepareTaskRerunOutcome::Refused(refusal) => panic!("the rerun was refused: {refusal:?}"),
    }
}

/// A key of no bytes, or of more bytes than the key bound, is refused with
/// its length before any write; a key of exactly the bound is accepted.
#[test]
fn an_idempotency_key_of_no_bytes_or_over_its_bound_is_refused_with_its_length() {
    use crate::core::defaults::KEY_TEXT_PLAIN_MAXIMUM;

    for length in [0, KEY_TEXT_PLAIN_MAXIMUM + 1] {
        let once = SendOnce {
            key: "k".repeat(length),
            keep_micros: None,
        };
        match prepared_with(b"{}", Some(once)) {
            Err(TaskRerunError::Validation(SendValidationError::InvalidKey { actual_bytes })) => {
                assert_eq!(actual_bytes, length);
            }
            other => panic!("{length} bytes: expected InvalidKey, got {other:?}"),
        }
    }

    let at_the_bound = SendOnce {
        key: "k".repeat(KEY_TEXT_PLAIN_MAXIMUM),
        keep_micros: None,
    };
    let prepared = prepared_with(b"{}", Some(at_the_bound)).expect("a key at the bound");
    assert!(prepared.send.once.is_some());
}

/// The bytes of a stored input are carried as they are: a float written with
/// an exponent re-frames to the same bytes, and its spelling is part of the
/// request digest (`1e-06` and `0.000001` are two requests).
#[test]
fn the_input_bytes_of_a_rerun_keep_their_exponent_spelling_and_drive_the_digest() {
    use crate::core::value_codec::{decode_stored_bytes, CodecContext, CodecRole, CodecRoot};

    let spelled = br#"{"v":1e-06,"nested":[1e+20,0.0001,-0.0]}"#;
    let plain = br#"{"v":0.000001,"nested":[100000000000000000000,0.0001,-0.0]}"#;
    let from_spelled = prepared_with(spelled, None).expect("a rerun of the spelled input");
    let from_plain = prepared_with(plain, None).expect("a rerun of the plain input");

    let root = CodecRoot::task_run(from_spelled.lineage.rerun_root_task_run_id);
    let context = CodecContext::new(CodecRole::Input, root);
    let stored = decode_stored_bytes(None, &from_spelled.send.encoded_input, &context)
        .expect("the input decodes under the root of the rerun tree");
    assert_eq!(stored, spelled.to_vec());
    assert_ne!(
        from_spelled.send.request_digest, from_plain.send.request_digest,
        "the digest is over the exact bytes"
    );
}
