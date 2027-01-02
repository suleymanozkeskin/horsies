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
use crate::broker::enqueue_task::SendTaskError;
use crate::history::enqueue::{DeclaredRunLimitBinding, RunLimitKeying};
use crate::history::identity::keys::{
    creating_run_limit_key_digest, no_creating_run_limit_key_digest,
};
use crate::history::rerun::tests::{sample_definition, sample_end, sample_run};
use crate::workflow_engine::limit_keying::RegisteredRunLimit;
use perennial_core_model::core::task::TaskRunOrigin;

fn ended_source(decoded_input: Option<DecodedValue>) -> RerunSourceSnapshot {
    let run = sample_run(TaskRunOrigin::Send, None);
    let end = sample_end(&run, RunEndKind::Failed);
    RerunSourceSnapshot::Ended {
        run: Box::new(run),
        end: Box::new(end),
        decoded_input,
        definition: sample_definition(None),
    }
}

fn request_for(source: &RerunSourceSnapshot) -> TaskRerunRequest {
    match source {
        RerunSourceSnapshot::Ended { run, .. } => {
            TaskRerunRequest::new(run.task_run_id, 1, "rerun under test")
        }
        RerunSourceSnapshot::Live { .. }
        | RerunSourceSnapshot::Absent { .. }
        | RerunSourceSnapshot::Completed { .. } => {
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

const LIMIT_ID: i32 = 7;

/// The run limit `l` that the task registers now, as `keying` says.
fn registered(keying: RunLimitKeying) -> RegisteredRunLimit {
    RegisteredRunLimit {
        run_limit_id: LIMIT_ID,
        limit_name: "l".to_owned(),
        keying,
    }
}

fn keyed_by_tenant() -> RegisteredRunLimit {
    registered(RunLimitKeying::InputField {
        key_field: "tenant".to_owned(),
    })
}

/// The run limit that a source holds: its id and its key.
#[derive(Clone, Copy)]
struct HeldLimit {
    id: i32,
    key: Option<Uuid>,
}

const TENANT_ACME: &[u8] = br#"{"tenant":"acme"}"#;

/// The run limit of the rerun of a source with the input [`TENANT_ACME`] that
/// holds `held`, when its task registers `registered` now.
fn ready_limit(
    registered: Option<RegisteredRunLimit>,
    held: Option<HeldLimit>,
    input_override: Option<&[u8]>,
) -> Result<Option<DeclaredRunLimitBinding>, TaskRerunError> {
    let mut run = sample_run(TaskRunOrigin::Send, None);
    run.run_limit_id = held.map(|held| held.id);
    run.limit_key_digest = held.and_then(|held| held.key);
    let end = sample_end(&run, RunEndKind::Failed);
    let mut request = TaskRerunRequest::new(run.task_run_id, 1, "rerun under test");
    request.input_override = input_override.map(<[u8]>::to_vec);
    let source = RerunSourceSnapshot::Ended {
        run: Box::new(run),
        end: Box::new(end),
        decoded_input: Some(DecodedValue::Decoded(TENANT_ACME.to_vec())),
        definition: sample_definition(registered),
    };
    match prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default())? {
        PrepareTaskRerunOutcome::Ready(prepared) => Ok(prepared.send.declared_run_limit),
        PrepareTaskRerunOutcome::Refused(refusal) => panic!("the rerun was refused: {refusal:?}"),
    }
}

#[test]
fn a_rerun_under_the_input_field_limit_of_its_source_keeps_the_key_of_the_source() {
    let key = Uuid::from_u128(0x1234);
    let held = HeldLimit {
        id: LIMIT_ID,
        key: Some(key),
    };
    let limit = ready_limit(Some(keyed_by_tenant()), Some(held), None)
        .expect("a ready rerun")
        .expect("a limit");
    assert_eq!(limit.limit_key_digest, key);
    assert_eq!(limit.keying, keyed_by_tenant().keying);
    assert_eq!(limit.limit_name, "l");
}

#[test]
fn a_rerun_under_a_limit_that_its_source_did_not_hold_takes_the_key_from_the_input() {
    let another = HeldLimit {
        id: LIMIT_ID + 1,
        key: Some(Uuid::from_u128(0x1234)),
    };
    for held in [None, Some(another)] {
        assert_eq!(
            ready_limit(Some(keyed_by_tenant()), held, None).expect("a ready rerun"),
            Some(DeclaredRunLimitBinding::input_field(
                "l",
                "tenant",
                br#""acme""#
            ))
        );
    }
}

#[test]
fn a_rerun_with_a_new_input_takes_the_key_from_the_new_input() {
    let held = HeldLimit {
        id: LIMIT_ID,
        key: Some(Uuid::from_u128(0x1234)),
    };
    let input: &[u8] = br#"{"tenant":"other"}"#;
    assert_eq!(
        ready_limit(Some(keyed_by_tenant()), Some(held), Some(input)).expect("a ready rerun"),
        Some(DeclaredRunLimitBinding::input_field(
            "l",
            "tenant",
            br#""other""#
        ))
    );
}

#[test]
fn a_rerun_whose_input_has_no_key_for_the_limit_of_now_is_refused_with_its_task() {
    let inputs: [&[u8]; 3] = [br#"{}"#, br#"{"tenant":null}"#, b"3"];
    for input in inputs {
        match ready_limit(Some(keyed_by_tenant()), None, Some(input)) {
            Err(TaskRerunError::Send(SendTaskError::RunLimitOfDefinitionDiffers {
                task_name,
                ..
            })) => assert_eq!(task_name, "plain_task"),
            other => panic!("expected RunLimitOfDefinitionDiffers, got {other:?}"),
        }
    }
}

#[test]
fn a_source_that_holds_an_input_field_limit_and_no_key_is_a_corrupt_command_record() {
    let held = HeldLimit {
        id: LIMIT_ID,
        key: None,
    };
    match ready_limit(Some(keyed_by_tenant()), Some(held), None) {
        Err(TaskRerunError::CorruptCommandRecord { reason }) => {
            assert!(reason.contains("`l`"), "{reason}");
        }
        other => panic!("expected CorruptCommandRecord, got {other:?}"),
    }
}

#[test]
fn a_per_creating_run_limit_of_a_rerun_counts_the_issuer_of_the_rerun_which_is_no_run() {
    let held = HeldLimit {
        id: LIMIT_ID,
        key: Some(creating_run_limit_key_digest(Uuid::from_u128(0x77))),
    };
    let limit = ready_limit(
        Some(registered(RunLimitKeying::CreatingRun)),
        Some(held),
        None,
    )
    .expect("a ready rerun")
    .expect("a limit");
    assert_eq!(limit.limit_key_digest, no_creating_run_limit_key_digest());
    assert_eq!(limit.keying, RunLimitKeying::CreatingRun);
}

#[test]
fn a_whole_limit_of_a_rerun_has_its_one_key() {
    let limit = ready_limit(Some(registered(RunLimitKeying::WholeLimit)), None, None);
    assert_eq!(
        limit.expect("a ready rerun"),
        Some(DeclaredRunLimitBinding::whole("l"))
    );
}

#[test]
fn a_rerun_of_a_task_that_registers_no_limit_now_has_none() {
    let held = HeldLimit {
        id: LIMIT_ID,
        key: Some(Uuid::from_u128(0x5)),
    };
    assert_eq!(
        ready_limit(None, Some(held), None).expect("a ready rerun"),
        None
    );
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
    use perennial_core_model::core::defaults::KEY_TEXT_PLAIN_MAXIMUM;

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
    use perennial_core_model::core::value_codec::{
        decode_stored_bytes, CodecContext, CodecRole, CodecRoot,
    };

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
