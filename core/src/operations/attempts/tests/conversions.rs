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

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::attempts::convert::{output_answer, publish_answer};
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::value_codec::{
    CodecCrash, CodecOperation, CodecRole, CodecRoot, ValueCodecError, ValueErased,
};
use perennial_core_model::refusal::{
    CallField, ContractDefect, DefectCause, DefectSubject, Failure, PerennialDefect, RefusalKind,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::output_chunks::{AppendOutputOutcome, OutputChunkError};
use perennial_core_store::broker::published_values::{
    PublishTaskValueOutcome, PublishedValueError,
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
        Failure::Defect(PerennialDefect { cause, subject }) => {
            assert_eq!(subject, DefectSubject::Call(CallName::WriteOutput));
            cause
        }
        Failure::Refused { kind, .. } => panic!("expected a defect, got {kind:?}"),
    }
}

fn contract(what: ContractDefect) -> DefectCause {
    DefectCause::ContractBroken { what }
}

#[test]
fn an_appended_chunk_is_success() {
    let appended = AppendOutputOutcome::Appended {
        seq: 1,
        written_at: Utc::now(),
        bytes_through: 1,
    };
    assert!(output_answer(appended).is_ok());
}

/// The chunk that would pass the limit, and each chunk after the end marker.
#[test]
fn a_chunk_that_the_output_limit_does_not_take_is_output_after_limit() {
    for outcome in [
        AppendOutputOutcome::CutHere { seq: 2 },
        AppendOutputOutcome::OutputEnded,
    ] {
        let failure = output_answer(outcome).expect_err("the output is cut");
        assert_eq!(refused_kind(failure), RefusalKind::OutputAfterLimit);
    }
}

#[test]
fn a_fence_that_holds_no_attempt_is_a_lost_claim() {
    let failure =
        output_answer(AppendOutputOutcome::AttemptNotRunning).expect_err("no attempt runs");
    assert_eq!(refused_kind(failure), RefusalKind::AttemptLostClaim);
    let failure =
        publish_answer(PublishTaskValueOutcome::AttemptNotRunning).expect_err("no attempt runs");
    assert_eq!(refused_kind(failure), RefusalKind::AttemptLostClaim);
}

#[test]
fn a_missing_leaf_table_is_a_deploy_refusal_for_a_chunk_and_for_a_value() {
    let leaf = || "perennial_task_run_output_c3_20200101".to_owned();
    let expected = RefusalKind::Deploy(DeployCode::DatabaseSchemaObjectMissing);
    let failure =
        output_answer(AppendOutputOutcome::MissingLeaf { leaf_name: leaf() }).expect_err("no leaf");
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
        RefusalKind::Transient(perennial_core_model::catalog::TransientCode::DatabaseUnreachable)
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
