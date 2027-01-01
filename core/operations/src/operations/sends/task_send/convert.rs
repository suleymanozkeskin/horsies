//! The conversions of the errors of the task sends and the task reruns:
//! [`SendValidationError`], [`SendTaskError`] and [`TaskRerunError`], and the
//! refusal of a rerun ([`TaskRerunRefusal`]).
//!
//! A refusal of an item of a batch names the item: the item index of the
//! error becomes `BatchItemRefused` or `BatchItemRunLimitFull` when the call
//! is `SEND_BATCH`, and the plain class when the call is one send.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::{database_failure, defect};
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::{CallCopy, CallName, CallSite, LostReplyRepair};
use perennial_core_db::db::StatementFailure;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::core::value_codec::ValueCodecError;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    BatchIndex, BatchItemCause, CallField, ContractDefect, CoreComponent, DefectCause, Failure,
    NonEmptyRunIds, RefusalCode, RefusalKind, RegisteredName, RunId, RunsToReconcile, StoredWhat,
    TaskRunId,
};
use perennial_core_store::broker::enqueue_task::SendTaskError;
use perennial_core_store::broker::history_reads::TaskReadError;
use perennial_core_store::broker::repeat::{
    NotCommittedCause, RepeatOutcome, RepeatSendError, UnsettledFirstCopy,
    NOT_COMMITTED_AND_OPTIONS_DIFFER,
};
use perennial_core_store::broker::waiting_sends::SendOfOneItemError;
use perennial_core_store::history::enqueue::SendValidationError;
use perennial_core_store::history::reads::TaskAbsenceReason;
use perennial_core_store::history::rerun::{TaskRerunError, TaskRerunRefusal};

/// An `InvalidCall` refusal of `code` at `field`.
fn invalid_call(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

/// A `DeployError` refusal of `code`.
fn deploy(code: DeployCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Deploy(code), detail)
}

/// The defect of a stored value or an index that does not fit its type.
fn row_shape_defect() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RowShape,
        },
        CoreComponent::Conversion,
    )
}

/// The item index of a batch error as the index of a refusal.
fn batch_index(item_index: usize) -> Result<BatchIndex, Failure> {
    BatchIndex::new(item_index).map_err(|_| row_shape_defect())
}

/// The refusal of the item `item_index` for an argument that failed its check:
/// the plain class for one send, the item class for a batch.
fn item_invalid_call(
    site: &CallSite,
    item_index: usize,
    code: InvalidCallCode,
    field: CallField,
    detail: &str,
) -> Failure {
    match site.call == CallName::SendBatch {
        true => match batch_index(item_index) {
            Ok(item) => Failure::refused(
                RefusalKind::BatchItemRefused {
                    item,
                    cause: BatchItemCause::InvalidCall { code, field },
                },
                detail,
            ),
            Err(failure) => failure,
        },
        false => invalid_call(code, field, detail),
    }
}

/// The failure of a batch whose item `item_index` fails with `failure`: an
/// argument of the item names the item; any other failure is the one of the
/// batch.
fn batch_item_failure(
    site: &CallSite,
    item_index: usize,
    failure: Failure,
    detail: &str,
) -> Failure {
    match failure {
        Failure::Refused {
            kind: RefusalKind::InvalidCall { code, field },
            ..
        } => item_invalid_call(site, item_index, code, field, detail),
        of_batch @ (Failure::Refused { .. } | Failure::Defect(_)) => of_batch,
    }
}

impl RefusalOf for SendValidationError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let invalid = |code, field| invalid_call(code, field, &detail);
        let deployed = |code| deploy(code, &detail);
        match self {
            SendValidationError::SendsAndStartsTurnedOff => {
                deployed(DeployCode::SendsAndStartsTurnedOff)
            }
            SendValidationError::PriorityOutOfRange { .. } => {
                invalid(InvalidCallCode::CountOutOfRange, CallField::Priority)
            }
            SendValidationError::MaxAttemptsOutOfRange { .. } => {
                invalid(InvalidCallCode::CountOutOfRange, CallField::Task)
            }
            SendValidationError::InvalidTaskName { .. } => {
                invalid(InvalidCallCode::NameInvalid, CallField::Task)
            }
            SendValidationError::InvalidQueueName { .. } => {
                invalid(InvalidCallCode::QueueNameInvalid, CallField::Queue)
            }
            SendValidationError::InvalidRetentionClassId { .. } => {
                invalid(InvalidCallCode::CountOutOfRange, CallField::Retention)
            }
            SendValidationError::InvalidTaskRunId { .. } => {
                invalid(InvalidCallCode::TextFormMalformed, CallField::Id)
            }
            SendValidationError::BatchEmpty => {
                invalid(InvalidCallCode::BatchEmpty, CallField::Items)
            }
            SendValidationError::BatchOverMaximum { .. } => {
                invalid(InvalidCallCode::CountOutOfRange, CallField::Items)
            }
            SendValidationError::KeyRepeatedInBatch { .. } => {
                invalid(InvalidCallCode::KeyRepeatedInBatch, CallField::Items)
            }
            SendValidationError::InvalidKey { .. } => {
                invalid(InvalidCallCode::TextSizeOutOfRange, CallField::Key)
            }
            SendValidationError::KeyWindowOutOfRange { .. } => {
                invalid(InvalidCallCode::DurationOutOfRange, CallField::KeyKeep)
            }
            SendValidationError::DueTimeOverMaximum { .. } => {
                invalid(InvalidCallCode::DueTimeOverMaximum, CallField::Delay)
            }
            SendValidationError::DeadlineNotAfterDueTime => {
                invalid(InvalidCallCode::DeadlineNotAfterDueTime, CallField::StartBy)
            }
            SendValidationError::TraceCarrierTooLarge { .. } => {
                invalid(InvalidCallCode::TextSizeOutOfRange, CallField::Input)
            }
            SendValidationError::ValueOverRegisteredLimit { .. } => {
                deployed(DeployCode::ValueOverRegisteredLimit)
            }
            SendValidationError::BatchTooLarge { .. } => deployed(DeployCode::BatchTooLarge),
            SendValidationError::ValueCodecRefused { .. } => {
                deployed(DeployCode::ValueCodecRefused)
            }
            SendValidationError::IdGenerationFailed(_) => {
                invalid(InvalidCallCode::IdGenerationFailed, CallField::Id)
            }
            SendValidationError::BatchItemRefused { item_index, source } => {
                batch_item_failure(site, item_index, source.failure(site), &detail)
            }
        }
    }
}

/// The refusal of a run limit of the item `item_index` that has no place.
fn run_limit_full(
    site: &CallSite,
    item_index: usize,
    limit_name: String,
    max_open: u32,
    detail: &str,
) -> Failure {
    let Ok(limit) = RegisteredName::new(limit_name) else {
        return row_shape_defect();
    };
    match site.call == CallName::SendBatch {
        true => match batch_index(item_index) {
            Ok(item) => {
                Failure::refused(RefusalKind::BatchItemRunLimitFull { item, limit }, detail)
            }
            Err(failure) => failure,
        },
        false => Failure::refused(RefusalKind::RunLimitFull { limit, max_open }, detail),
    }
}

/// The refusal of a key that names a run of another request.
fn key_conflict(site: &CallSite, item_index: usize, existing: uuid::Uuid, detail: &str) -> Failure {
    let existing = RunId::Task(TaskRunId::new(existing));
    match site.call == CallName::SendBatch {
        true => match batch_index(item_index) {
            Ok(item) => {
                Failure::refused(RefusalKind::BatchItemKeyConflict { item, existing }, detail)
            }
            Err(failure) => failure,
        },
        false => Failure::refused(RefusalKind::KeyConflict { existing }, detail),
    }
}

/// The failure of a statement that failed at the commit or before it.
fn statement_failure(failure: &StatementFailure, site: &CallSite) -> Failure {
    database_failure(failure, site)
}

impl RefusalOf for SendTaskError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let time_refused = |item, code, field| item_invalid_call(site, item, code, field, &detail);
        let start_by_refused = |item, code| time_refused(item, code, CallField::StartBy);
        match self {
            SendTaskError::Validation(error) => error.failure(site),
            SendTaskError::ClusterSettingsNotRegistered => {
                deploy(DeployCode::ClusterSettingsNotRegistered, &detail)
            }
            SendTaskError::ValueOverRegisteredLimit { .. } => {
                deploy(DeployCode::ValueOverRegisteredLimit, &detail)
            }
            SendTaskError::BatchTooLarge { .. } => deploy(DeployCode::BatchTooLarge, &detail),
            SendTaskError::ClientClockSkewTooLarge { .. } => {
                deploy(DeployCode::ClientClockSkewTooLarge, &detail)
            }
            SendTaskError::DueTimeOverMaximum { item_index, .. } => time_refused(
                item_index,
                InvalidCallCode::DueTimeOverMaximum,
                CallField::Delay,
            ),
            SendTaskError::DeadlineOverMaximum { item_index, .. } => {
                start_by_refused(item_index, InvalidCallCode::DueTimeOverMaximum)
            }
            SendTaskError::DeadlineNotAfterDueTime { item_index, .. } => {
                start_by_refused(item_index, InvalidCallCode::DeadlineNotAfterDueTime)
            }
            SendTaskError::RetentionClassNotRegistered { .. } => {
                deploy(DeployCode::RetentionClassNotRegistered, &detail)
            }
            SendTaskError::IdRangeNotOpen { .. } => Failure::refused(
                RefusalKind::Transient(TransientCode::IdRangeNotOpen),
                &detail,
            ),
            SendTaskError::TaskNotRegistered { .. } => {
                deploy(DeployCode::TaskNotRegistered, &detail)
            }
            SendTaskError::TaskNotQueued { .. } => deploy(DeployCode::TaskNotQueued, &detail),
            SendTaskError::QueueNotRegistered { .. } => {
                deploy(DeployCode::QueueNotRegistered, &detail)
            }
            SendTaskError::QueueNotServedForTaskMode { .. } => {
                deploy(DeployCode::QueueNotServedForTaskMode, &detail)
            }
            SendTaskError::RunLimitOfDefinitionDiffers { .. } => {
                deploy(DeployCode::RunLimitOfDefinitionDiffers, &detail)
            }
            SendTaskError::OptionsOfDefinitionDiffer { .. } => {
                deploy(DeployCode::OptionsOfDefinitionDiffer, &detail)
            }
            SendTaskError::KeyConflict {
                item_index,
                existing_task_run_id,
                ..
            } => key_conflict(site, item_index, existing_task_run_id, &detail),
            SendTaskError::RunLimitFull {
                item_index,
                limit_name,
                max_open,
                ..
            } => run_limit_full(site, item_index, limit_name, max_open, &detail),
            SendTaskError::TaskRunIdConflict { .. } => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::RunIdAlreadyExists,
                },
                CoreComponent::Conversion,
            ),
            SendTaskError::OutcomeUnknown { source, .. } => statement_failure(&source, site),
            SendTaskError::Broker(error) => error.failure(site),
        }
    }
}

impl RefusalOf for SendOfOneItemError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            Self::Send(error) => error.failure(site),
            Self::GroupReplyLost(failure) => statement_failure(&failure, site),
        }
    }
}

impl RefusalOf for RepeatSendError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let (refusal, first) = match self {
            Self::Send(error) => return error.failure(site),
            Self::RefusedWhileFirstCanCommit { refusal, first } => (refusal, first),
        };
        match (refusal.failure(site), &site.lost_reply) {
            (Failure::Refused { kind, .. }, LostReplyRepair::Repeat(record)) => Failure::refused(
                RefusalKind::OutcomeUnknown {
                    lost_call: record.clone(),
                    why: why_unknown(kind.code(), first),
                },
                &detail,
            ),
            (failure, _) => failure,
        }
    }
}

/// Why the outcome of a call is unknown whose repeat was refused for `refusal`. Pure.
pub(crate) fn why_unknown(refusal: RefusalCode, first: UnsettledFirstCopy) -> WhyUnknown {
    match first {
        UnsettledFirstCopy::MayArrive { final_from } => WhyUnknown::RepeatRefusedFirstMayArrive {
            refusal,
            final_from,
        },
        UnsettledFirstCopy::StillRuns => WhyUnknown::RepeatRefusedFirstStillRuns { refusal },
    }
}

/// The failure of a codec error of a stored value read for a rerun.
fn codec_failure(error: &ValueCodecError) -> Failure {
    let detail = error.to_string();
    match error {
        ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. } => deploy(DeployCode::ValueCodecRefused, &detail),
        ValueCodecError::StoredSizeExceeded { .. } => {
            deploy(DeployCode::ValueOverRegisteredLimit, &detail)
        }
        ValueCodecError::KeyTextTooLong { .. } => {
            invalid_call(InvalidCallCode::TextSizeOutOfRange, CallField::Key, &detail)
        }
        ValueCodecError::RecordedValueTooLarge { .. } => {
            invalid_call(InvalidCallCode::ValueTooLarge, CallField::Input, &detail)
        }
        ValueCodecError::Erased(_) => deploy(DeployCode::RunValueUnreadable, &detail),
    }
}

/// The failure of a read of the source run of a rerun. A rerun reads one run
/// by its id, so the variants of a list read, an output read and a published
/// value read are defects of the call path.
fn source_read_failure(error: TaskReadError, site: &CallSite) -> Failure {
    let detail = error.to_string();
    match error {
        TaskReadError::InvalidTaskName { .. } => {
            invalid_call(InvalidCallCode::NameInvalid, CallField::Source, &detail)
        }
        TaskReadError::InvalidKey { .. } => {
            invalid_call(InvalidCallCode::TextSizeOutOfRange, CallField::Key, &detail)
        }
        TaskReadError::Codec(error) => codec_failure(&error),
        TaskReadError::Broker(error) => error.failure(site),
        TaskReadError::Page(_)
        | TaskReadError::OutputChunk(_)
        | TaskReadError::PublishedValue(_) => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::HistoryReadContract,
            },
            CoreComponent::Conversion,
        ),
    }
}

impl RefusalOf for TaskRerunError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            TaskRerunError::InvalidOperatorReason { .. } => invalid_call(
                InvalidCallCode::TextSizeOutOfRange,
                CallField::Reason,
                &detail,
            ),
            TaskRerunError::InvalidCommandId { .. } => {
                invalid_call(InvalidCallCode::InputRefused, CallField::Id, &detail)
            }
            TaskRerunError::Validation(error) => error.failure(site),
            TaskRerunError::Read(error) => source_read_failure(error, site),
            TaskRerunError::Send(error) => error.failure(site),
            TaskRerunError::Outbox(error) => error.failure(site),
            TaskRerunError::Broker(error) => error.failure(site),
            TaskRerunError::OutcomeUnknown { source, .. } => statement_failure(&source, site),
            TaskRerunError::CorruptCommandRecord { .. } => row_shape_defect(),
        }
    }
}

/// The failure of a source run that no read found.
pub(crate) fn absent_source_failure(reason: TaskAbsenceReason) -> Failure {
    match reason {
        TaskAbsenceReason::RunNotFound => {
            Failure::refused(RefusalKind::RunNotFound, "no task run has the source id")
        }
        TaskAbsenceReason::RunDroppedByRetention => Failure::refused(
            RefusalKind::RunDroppedByRetention,
            "retention dropped the source task run",
        ),
        TaskAbsenceReason::RunDroppedOutsideRetention => Failure::refused(
            RefusalKind::RunDroppedOutsideRetention,
            "something other than retention dropped the partition of the source task run",
        ),
        TaskAbsenceReason::RunNotFoundMayStillCommit => Failure::refused(
            RefusalKind::RunNotFoundMayStillCommit,
            "no task run has the source id yet, and its id window is open",
        ),
    }
}

/// The failure that a domain refusal of a task rerun is.
///
/// A rerun refusal is a refusal of the call, not an error of a statement, so
/// the conversion is a plain function of the refusal.
pub(crate) fn rerun_refusal_failure(
    refusal: TaskRerunRefusal,
    new_run: TaskRunId,
    copy: CallCopy,
) -> Failure {
    match refusal {
        TaskRerunRefusal::SourceNotEnded { state_code, .. } => Failure::refused(
            RefusalKind::RerunRefusedSourceNotEnded,
            &format!("the source task run is in the state {state_code:?}"),
        ),
        TaskRerunRefusal::SourceCompleted { .. } => Failure::refused(
            RefusalKind::RerunRefusedSourceCompleted,
            "the source task run completed",
        ),
        TaskRerunRefusal::SourceAbsent { reason, .. } => absent_source_failure(reason),
        TaskRerunRefusal::SourceInputErased { .. } => deploy(
            DeployCode::RunValueUnreadable,
            "the stored input of the source task run was erased",
        ),
        TaskRerunRefusal::KeyConflict {
            existing_task_run_id,
            ..
        } => Failure::refused(
            RefusalKind::KeyConflict {
                existing: RunId::Task(TaskRunId::new(existing_task_run_id)),
            },
            "the key names a run of another request",
        ),
        TaskRerunRefusal::RunLimitFull {
            limit_name,
            max_open,
            ..
        } => match RegisteredName::new(limit_name) {
            Ok(limit) => Failure::refused(
                RefusalKind::RunLimitFull { limit, max_open },
                "the run limit has no free place",
            ),
            Err(_) => row_shape_defect(),
        },
        TaskRerunRefusal::IdRangeClosed { .. } => match copy {
            CallCopy::First => Failure::refused(
                RefusalKind::Transient(TransientCode::IdRangeNotOpen),
                "the id range of the new run is not open",
            ),
            CallCopy::Repeat => Failure::refused(
                RefusalKind::RepeatRefusedFirstCallNotCommitted,
                "the first call did not commit and the id window of its run is closed",
            ),
        },
        TaskRerunRefusal::TaskRunIdConflict { .. } => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::RunIdAlreadyExists,
            },
            CoreComponent::Conversion,
        ),
        TaskRerunRefusal::RequestRecordLostToRetention { .. } => {
            match NonEmptyRunIds::new(vec![RunId::Task(new_run)]) {
                Ok(run_ids) => Failure::refused(
                    RefusalKind::OutcomeUnknowable {
                        run_ids: RunsToReconcile::Runs(run_ids),
                    },
                    "the record of the first call is gone",
                ),
                Err(_) => row_shape_defect(),
            }
        }
    }
}

/// The answer of a repeat and whether the first call had committed, or the
/// failure that the repeat answers when it found no first copy: the first
/// call did not commit and its id window is closed or the options of its
/// definition differ now, or the record is gone.
pub(crate) fn repeated_answer<T>(
    outcome: RepeatOutcome<T>,
    run_ids: &[RunId],
) -> Result<(T, bool), Failure> {
    match outcome {
        RepeatOutcome::Repaired {
            answer,
            first_call_committed,
        } => Ok((answer, first_call_committed)),
        RepeatOutcome::RefusedFirstCallNotCommitted { cause } => Err(Failure::refused(
            RefusalKind::RepeatRefusedFirstCallNotCommitted,
            match cause {
                NotCommittedCause::RangeClosed { .. } => {
                    "the first call did not commit and the id window of its runs is closed"
                }
                NotCommittedCause::OptionsOfDefinitionDiffer => NOT_COMMITTED_AND_OPTIONS_DIFFER,
            },
        )),
        RepeatOutcome::OutcomeUnknowable { .. } => match NonEmptyRunIds::new(run_ids.to_vec()) {
            Ok(run_ids) => Err(Failure::refused(
                RefusalKind::OutcomeUnknowable {
                    run_ids: RunsToReconcile::Runs(run_ids),
                },
                "retention removed the record of the first call",
            )),
            Err(_) => Err(row_shape_defect()),
        },
    }
}
