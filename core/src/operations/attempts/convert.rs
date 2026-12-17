//! The conversion of the errors and the outcomes of the attempt writes into
//! answers and refusals.
//!
//! [`OutputChunkError`] and [`PublishedValueError`] are converted here, next to
//! the operations that make them. A variant that only a caller defect or a
//! broken core invariant can make is a defect with its own closed cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::output_chunks::{AppendOutputOutcome, OutputChunkError, OutputChunkKind};
use crate::broker::published_values::{PublishTaskValueOutcome, PublishedValueError};
use crate::catalog::{DeployCode, InvalidCallCode};
use crate::core::value_codec::{ValueCodecError, STORED_VALUE_MAXIMUM};
use crate::operations::attempts::facts::PublishedValueName;
use crate::operations::{CallName, CallSite};
use crate::refusal::{
    CallField, ContractDefect, DefectCause, DefectSubject, Failure, HorsiesDefect, RefusalKind,
    RefusalOf,
};

/// The answer of a progress write that failed or lost its reply: nothing.
pub(super) fn acknowledged() {}

/// The defect of a broken invariant of `call`.
pub(super) fn contract_defect(call: CallName, what: ContractDefect) -> Failure {
    Failure::Defect(HorsiesDefect {
        subject: DefectSubject::Call(call),
        cause: DefectCause::ContractBroken { what },
    })
}

/// The refusal `kind` with the text `detail`.
fn refused(kind: RefusalKind, detail: &str) -> Failure {
    Failure::refused(kind, detail)
}

/// The refusal `AttemptLostClaim`: no attempt of the fence runs any more.
pub(super) fn lost_claim(detail: &str) -> Failure {
    refused(RefusalKind::AttemptLostClaim, detail)
}

/// The refusal of a value name that the task of the run does not declare.
pub(super) fn not_declared(name: &PublishedValueName) -> Failure {
    refused(
        RefusalKind::InvalidCall {
            code: InvalidCallCode::PublishedValueNotDeclared,
            field: CallField::Published,
        },
        &format!(
            "the task of the run declares no published value named {}",
            name.as_str()
        ),
    )
}

/// The refusal of a leaf table that the database does not have.
pub(super) fn leaf_missing(leaf_name: &str) -> Failure {
    refused(
        RefusalKind::Deploy(DeployCode::DatabaseSchemaObjectMissing),
        &format!("the table {leaf_name} of the run does not exist"),
    )
}

/// The failure of a codec error of an output chunk.
fn output_codec_failure(error: &ValueCodecError, call: CallName) -> Failure {
    let detail = error.to_string();
    match error {
        ValueCodecError::StoredSizeExceeded { .. } => refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::ByteSizeOutOfRange,
                field: CallField::Chunk,
            },
            &detail,
        ),
        ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. } => {
            refused(RefusalKind::Deploy(DeployCode::ValueCodecRefused), &detail)
        }
        ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::Erased(_) => contract_defect(call, ContractDefect::OutputAppendContract),
    }
}

impl RefusalOf for OutputChunkError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            OutputChunkError::ChunkTooLarge { .. } => refused(
                RefusalKind::InvalidCall {
                    code: InvalidCallCode::ByteSizeOutOfRange,
                    field: CallField::Chunk,
                },
                &detail,
            ),
            OutputChunkError::Codec(error) => output_codec_failure(&error, site.call),
            OutputChunkError::Broker(error) => error.failure(site),
            OutputChunkError::EmptyChunk
            | OutputChunkError::InvalidSequence { .. }
            | OutputChunkError::InvalidAttempt { .. }
            | OutputChunkError::InvalidAfterSeq { .. }
            | OutputChunkError::InvalidReadBounds { .. } => {
                contract_defect(site.call, ContractDefect::OutputAppendContract)
            }
        }
    }
}

/// The failure of a codec error of a published value.
fn published_codec_failure(error: &ValueCodecError, call: CallName) -> Failure {
    let detail = error.to_string();
    match error {
        ValueCodecError::StoredSizeExceeded { limit, .. } if *limit < STORED_VALUE_MAXIMUM => {
            refused(
                RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit),
                &detail,
            )
        }
        ValueCodecError::StoredSizeExceeded { .. } => refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::ValueTooLarge,
                field: CallField::Value,
            },
            &detail,
        ),
        ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. } => {
            refused(RefusalKind::Deploy(DeployCode::ValueCodecRefused), &detail)
        }
        ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::Erased(_) => {
            contract_defect(call, ContractDefect::PublishedValueContract)
        }
    }
}

impl RefusalOf for PublishedValueError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            PublishedValueError::InvalidValueNameId { .. } => {
                contract_defect(site.call, ContractDefect::PublishedValueContract)
            }
            PublishedValueError::Codec(error) => published_codec_failure(&error, site.call),
            PublishedValueError::Broker(error) => error.failure(site),
        }
    }
}

/// The answer of a chunk append: the chunk is kept, or the refusal why not.
///
/// A chunk number that holds the end marker is the same refusal as an
/// append after the end marker: the output of the attempt is over.
pub(super) fn output_answer(outcome: AppendOutputOutcome, call: CallName) -> Result<(), Failure> {
    match outcome {
        AppendOutputOutcome::Appended {
            kind: OutputChunkKind::Chunk,
            ..
        }
        | AppendOutputOutcome::AlreadyWritten {
            kind: OutputChunkKind::Chunk,
            ..
        } => Ok(()),
        AppendOutputOutcome::AlreadyWritten {
            kind: OutputChunkKind::EndMarker,
            ..
        }
        | AppendOutputOutcome::OutputEnded => Err(refused(
            RefusalKind::OutputAfterLimit,
            "the output of the attempt ended; nothing more is kept",
        )),
        AppendOutputOutcome::Appended {
            kind: OutputChunkKind::EndMarker,
            ..
        } => Err(contract_defect(call, ContractDefect::OutputAppendContract)),
        AppendOutputOutcome::AttemptNotRunning => Err(lost_claim(
            "no attempt of this claim runs: a newer attempt holds the task run, or it ended",
        )),
        AppendOutputOutcome::SequenceGap => {
            Err(contract_defect(call, ContractDefect::OutputSequenceGap))
        }
        AppendOutputOutcome::MissingLeaf { leaf_name } => Err(leaf_missing(&leaf_name)),
    }
}

/// The answer of a publish: the value is kept, or the refusal why not.
pub(super) fn publish_answer(outcome: PublishTaskValueOutcome) -> Result<(), Failure> {
    match outcome {
        PublishTaskValueOutcome::Published { .. } => Ok(()),
        PublishTaskValueOutcome::AttemptNotRunning => Err(lost_claim(
            "no attempt of this claim runs: a newer attempt holds the task run, or it ended",
        )),
        PublishTaskValueOutcome::MissingLeaf { leaf_name } => Err(leaf_missing(&leaf_name)),
    }
}
