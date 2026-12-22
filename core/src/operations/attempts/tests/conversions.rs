//! Tests of the conversion of the errors and the outcomes of the attempt
//! writes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::Utc;
use uuid::Uuid;

use crate::broker::error::BrokerError;
use crate::broker::output_chunks::{AppendOutputOutcome, OutputChunkError, OutputChunkKind};
use crate::broker::published_values::{PublishTaskValueOutcome, PublishedValueError};
use crate::catalog::{DeployCode, InvalidCallCode};
use crate::core::value_codec::{
    CodecCrash, CodecOperation, CodecRole, CodecRoot, ValueCodecError, ValueErased,
    STORED_VALUE_MAXIMUM,
};
use crate::operations::attempts::convert::{output_answer, publish_answer};
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::refusal::{
    CallField, ContractDefect, DefectCause, DefectSubject, Failure, HorsiesDefect, RefusalKind,
    RefusalOf,
};

const SITE: CallSite = CallSite {
    call: CallName::WriteOutput,
    access: StatementAccess::Writes,
    lost_reply: LostReplyRepair::CallAgain,
};

fn refused_kind(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("expected a refusal, got {defect:?}"),
    }
}

fn defect_cause(failure: Failure) -> DefectCause {
    match failure {
        Failure::Defect(HorsiesDefect { cause, subject }) => {
            assert_eq!(subject, DefectSubject::Call(CallName::WriteOutput));
            cause
        }
        Failure::Refused { kind, .. } => panic!("expected a defect, got {kind:?}"),
    }
}

fn contract(what: ContractDefect) -> DefectCause {
    DefectCause::ContractBroken { what }
}

fn written(kind: OutputChunkKind) -> (i32, chrono::DateTime<Utc>, i64, OutputChunkKind) {
    (1, Utc::now(), 1, kind)
}

#[test]
fn an_appended_chunk_and_a_chunk_found_at_its_number_are_both_success() {
    let (seq, written_at, bytes_through, kind) = written(OutputChunkKind::Chunk);
    let appended = AppendOutputOutcome::Appended {
        seq,
        written_at,
        bytes_through,
        kind,
    };
    let already = AppendOutputOutcome::AlreadyWritten {
        seq,
        written_at,
        bytes_through,
        kind,
    };
    assert!(output_answer(appended, CallName::WriteOutput).is_ok());
    assert!(output_answer(already, CallName::WriteOutput).is_ok());
}

#[test]
fn an_end_marker_in_the_slot_of_the_chunk_is_output_after_limit() {
    let (seq, written_at, bytes_through, kind) = written(OutputChunkKind::EndMarker);
    let already = AppendOutputOutcome::AlreadyWritten {
        seq,
        written_at,
        bytes_through,
        kind,
    };
    let failure = output_answer(already, CallName::WriteOutput).expect_err("the output ended");
    assert_eq!(refused_kind(failure), RefusalKind::OutputAfterLimit);
}

#[test]
fn an_append_after_the_end_marker_is_output_after_limit() {
    let failure = output_answer(AppendOutputOutcome::OutputEnded, CallName::WriteOutput)
        .expect_err("the output ended");
    assert_eq!(refused_kind(failure), RefusalKind::OutputAfterLimit);
}

#[test]
fn an_append_of_a_chunk_that_answers_an_end_marker_row_is_a_defect() {
    let (seq, written_at, bytes_through, kind) = written(OutputChunkKind::EndMarker);
    let appended = AppendOutputOutcome::Appended {
        seq,
        written_at,
        bytes_through,
        kind,
    };
    let failure = output_answer(appended, CallName::WriteOutput).expect_err("a broken contract");
    assert_eq!(
        defect_cause(failure),
        contract(ContractDefect::OutputAppendContract)
    );
}

#[test]
fn a_fence_that_holds_no_attempt_is_a_lost_claim() {
    let failure = output_answer(
        AppendOutputOutcome::AttemptNotRunning,
        CallName::WriteOutput,
    )
    .expect_err("no attempt runs");
    assert_eq!(refused_kind(failure), RefusalKind::AttemptLostClaim);
    let failure =
        publish_answer(PublishTaskValueOutcome::AttemptNotRunning).expect_err("no attempt runs");
    assert_eq!(refused_kind(failure), RefusalKind::AttemptLostClaim);
}

#[test]
fn a_gap_in_the_chunk_numbers_is_the_defect_of_the_gap() {
    let failure =
        output_answer(AppendOutputOutcome::SequenceGap, CallName::WriteOutput).expect_err("a gap");
    assert_eq!(
        defect_cause(failure),
        contract(ContractDefect::OutputSequenceGap)
    );
}

#[test]
fn a_missing_leaf_table_is_a_deploy_refusal_for_a_chunk_and_for_a_value() {
    let leaf = || "horsies_task_run_output_c3_20200101".to_owned();
    let expected = RefusalKind::Deploy(DeployCode::DatabaseSchemaObjectMissing);
    let failure = output_answer(
        AppendOutputOutcome::MissingLeaf { leaf_name: leaf() },
        CallName::WriteOutput,
    )
    .expect_err("no leaf");
    assert_eq!(refused_kind(failure), expected);
    let failure = publish_answer(PublishTaskValueOutcome::MissingLeaf { leaf_name: leaf() })
        .expect_err("no leaf");
    assert_eq!(refused_kind(failure), expected);
}

#[test]
fn a_chunk_too_large_for_its_stored_bound_is_a_byte_size_out_of_range() {
    let error = OutputChunkError::ChunkTooLarge {
        actual: 70_000,
        limit: 65_536,
    };
    assert_eq!(
        refused_kind(error.failure(&SITE)),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::ByteSizeOutOfRange,
            field: CallField::Chunk,
        }
    );
}

#[test]
fn a_failed_codec_of_a_chunk_is_a_deploy_refusal_of_the_codec() {
    let error = OutputChunkError::Codec(ValueCodecError::CodecPanicked {
        role: CodecRole::OutputChunk,
        root: CodecRoot::task_run(Uuid::nil()),
        operation: CodecOperation::Encode,
        crash: CodecCrash::Panicked,
    });
    assert_eq!(
        refused_kind(error.failure(&SITE)),
        RefusalKind::Deploy(DeployCode::ValueCodecRefused)
    );
}

#[test]
fn an_argument_that_the_types_of_a_chunk_make_impossible_is_a_defect() {
    for error in [
        OutputChunkError::EmptyChunk,
        OutputChunkError::InvalidSequence { seq: 0 },
        OutputChunkError::InvalidAttempt { attempt: 0 },
    ] {
        assert_eq!(
            defect_cause(error.failure(&SITE)),
            contract(ContractDefect::OutputAppendContract)
        );
    }
}

#[test]
fn a_database_failure_of_a_chunk_follows_the_database_rule_of_the_call() {
    let error = OutputChunkError::Broker(BrokerError::ConnectionFailed("refused".to_owned()));
    assert_eq!(
        refused_kind(error.failure(&SITE)),
        RefusalKind::Transient(crate::catalog::TransientCode::DatabaseUnreachable)
    );
}

#[test]
fn a_value_over_the_registered_limit_is_a_deploy_refusal_and_over_the_schema_ceiling_an_invalid_call(
) {
    let registered = PublishedValueError::Codec(ValueCodecError::StoredSizeExceeded {
        role: CodecRole::PublishedValue,
        actual: 2_000,
        limit: 1_024,
    });
    assert_eq!(
        refused_kind(registered.failure(&SITE)),
        RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit)
    );
    let ceiling = PublishedValueError::Codec(ValueCodecError::StoredSizeExceeded {
        role: CodecRole::PublishedValue,
        actual: STORED_VALUE_MAXIMUM + 1,
        limit: STORED_VALUE_MAXIMUM,
    });
    assert_eq!(
        refused_kind(ceiling.failure(&SITE)),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::ValueTooLarge,
            field: CallField::Value,
        }
    );
}

#[test]
fn a_codec_failure_that_a_published_value_cannot_make_is_a_defect() {
    let erased = PublishedValueError::Codec(ValueCodecError::Erased(ValueErased {
        role: CodecRole::PublishedValue,
        root: CodecRoot::task_run(Uuid::nil()),
    }));
    assert_eq!(
        defect_cause(erased.failure(&SITE)),
        contract(ContractDefect::PublishedValueContract)
    );
    let name = PublishedValueError::InvalidValueNameId { value_name_id: 0 };
    assert_eq!(
        defect_cause(name.failure(&SITE)),
        contract(ContractDefect::PublishedValueContract)
    );
}
