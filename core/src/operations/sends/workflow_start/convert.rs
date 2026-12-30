//! The conversions of the errors of the workflow start and the workflow
//! rerun into a [`Failure`].
//!
//! One exhaustive [`RefusalOf`] implementation for each error type. A call of
//! one start answers the class (`KeyConflict`, `RunLimitFull`); a call of a
//! batch (`CallName::StartBatch`) answers the item class that names the item
//! (`BatchItemRefused`, `BatchItemRunLimitFull`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::client_calls::refusal_of::database::{database_failure, defect};
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::sends::task_send::convert::why_unknown;
use crate::operations::{CallName, CallSite, LostReplyRepair};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::refusal::{
    BatchIndex, BatchItemCause, CallField, ContractDefect, CoreComponent, DefectCause, Failure,
    NonEmptyRunIds, RefusalKind, RegisteredName, RunId, RunsToReconcile, WorkflowRunId,
};
use perennial_core_store::broker::outbox::OutboxError;
use perennial_core_store::broker::repeat::RepeatStartError;
use perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason;
use perennial_core_store::history::rerun::{WorkflowRerunError, WorkflowRerunRefusal};
use perennial_core_store::workflow_engine::start::WorkflowStartValidationError;
use perennial_core_store::workflow_engine::start_statement::StartWorkflowError;

/// The refusal `code` of the argument `field`.
fn invalid(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

/// The refusal of a deployment fact.
fn deploy(code: DeployCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Deploy(code), detail)
}

/// Whether the call is a batch: its item refusals name the item.
fn is_batch(site: &CallSite) -> bool {
    site.call == CallName::StartBatch
}

/// The index of item `item_index`.
fn batch_index(item_index: usize) -> Result<BatchIndex, Failure> {
    BatchIndex::new(item_index).map_err(|_| {
        defect(
            DefectCause::ContractBroken {
                what: ContractDefect::BatchItemIndexOutOfRange,
            },
            CoreComponent::Conversion,
        )
    })
}

/// The refusal of item `item_index` for an invalid argument: the item class
/// of a batch, the plain class of one start.
fn item_invalid(
    site: &CallSite,
    item_index: usize,
    code: InvalidCallCode,
    field: CallField,
    detail: &str,
) -> Failure {
    match is_batch(site) {
        false => invalid(code, field, detail),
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
    }
}

/// The name of a run limit, as a registered name.
fn limit_name(name: String) -> Result<RegisteredName, Failure> {
    RegisteredName::new(name).map_err(|_| {
        defect(
            DefectCause::StoredValueCorrupt {
                what: perennial_core_model::refusal::StoredWhat::RowShape,
            },
            CoreComponent::Conversion,
        )
    })
}

/// The full run limit `limit_name` of item `item_index`.
fn run_limit_full(
    site: &CallSite,
    item_index: usize,
    name: String,
    max_open: u32,
    detail: &str,
) -> Failure {
    let limit = match limit_name(name) {
        Ok(limit) => limit,
        Err(failure) => return failure,
    };
    match is_batch(site) {
        false => Failure::refused(RefusalKind::RunLimitFull { limit, max_open }, detail),
        true => match batch_index(item_index) {
            Ok(item) => {
                Failure::refused(RefusalKind::BatchItemRunLimitFull { item, limit }, detail)
            }
            Err(failure) => failure,
        },
    }
}

/// The refusal of an idempotency key that names the workflow run `existing`.
fn key_conflict(site: &CallSite, item_index: usize, existing: Uuid, detail: &str) -> Failure {
    let existing = RunId::Workflow(WorkflowRunId::new(existing));
    match is_batch(site) {
        false => Failure::refused(RefusalKind::KeyConflict { existing }, detail),
        true => match batch_index(item_index) {
            Ok(item) => {
                Failure::refused(RefusalKind::BatchItemKeyConflict { item, existing }, detail)
            }
            Err(failure) => failure,
        },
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
        } => item_invalid(site, item_index, code, field, detail),
        of_batch @ (Failure::Refused { .. } | Failure::Defect(_)) => of_batch,
    }
}

impl RefusalOf for WorkflowStartValidationError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let detail = detail.as_str();
        match self {
            Self::SendsAndStartsTurnedOff => deploy(DeployCode::SendsAndStartsTurnedOff, detail),
            Self::InvalidWorkflowName { .. } => {
                invalid(InvalidCallCode::NameInvalid, CallField::Workflow, detail)
            }
            Self::VersionOutOfRange { .. } => invalid(
                InvalidCallCode::CountOutOfRange,
                CallField::Workflow,
                detail,
            ),
            Self::IdGenerationFailed(_) => {
                invalid(InvalidCallCode::IdGenerationFailed, CallField::Id, detail)
            }
            Self::PriorityOutOfRange { .. } => invalid(
                InvalidCallCode::CountOutOfRange,
                CallField::Priority,
                detail,
            ),
            Self::InvalidRetentionClassId { .. } => invalid(
                InvalidCallCode::CountOutOfRange,
                CallField::Retention,
                detail,
            ),
            Self::InvalidWorkflowRunId { .. } => {
                invalid(InvalidCallCode::TextFormMalformed, CallField::Run, detail)
            }
            Self::BatchEmpty => invalid(InvalidCallCode::BatchEmpty, CallField::Items, detail),
            Self::BatchOverMaximum { .. } => {
                invalid(InvalidCallCode::CountOutOfRange, CallField::Items, detail)
            }
            Self::KeyRepeatedInBatch { .. } => invalid(
                InvalidCallCode::KeyRepeatedInBatch,
                CallField::Items,
                detail,
            ),
            Self::InvalidKey { .. } => {
                invalid(InvalidCallCode::TextSizeOutOfRange, CallField::Key, detail)
            }
            Self::KeyWindowOutOfRange { .. } => invalid(
                InvalidCallCode::DurationOutOfRange,
                CallField::KeyKeep,
                detail,
            ),
            Self::DueTimeOverMaximum { .. } => invalid(
                InvalidCallCode::DueTimeOverMaximum,
                CallField::Delay,
                detail,
            ),
            Self::DeadlineNotAfterDueTime => invalid(
                InvalidCallCode::DeadlineNotAfterDueTime,
                CallField::Deadline,
                detail,
            ),
            Self::TraceCarrierTooLarge { .. } => invalid(
                InvalidCallCode::TextSizeOutOfRange,
                CallField::Workflow,
                detail,
            ),
            Self::ValueOverRegisteredLimit { .. } => {
                deploy(DeployCode::ValueOverRegisteredLimit, detail)
            }
            Self::BatchTooLarge { .. } => deploy(DeployCode::BatchTooLarge, detail),
            Self::ValueCodecRefused { .. } => deploy(DeployCode::ValueCodecRefused, detail),
            Self::BatchItemRefused { item_index, source } => {
                batch_item_failure(site, item_index, source.failure(site), detail)
            }
        }
    }
}

impl RefusalOf for StartWorkflowError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let detail = detail.as_str();
        let time_refused = |item, code, field| item_invalid(site, item, code, field, detail);
        match self {
            Self::Validation(validation) => validation.failure(site),
            Self::ClusterSettingsNotRegistered => {
                deploy(DeployCode::ClusterSettingsNotRegistered, detail)
            }
            Self::ValueOverRegisteredLimit { .. } => {
                deploy(DeployCode::ValueOverRegisteredLimit, detail)
            }
            Self::BatchTooLarge { .. } => deploy(DeployCode::BatchTooLarge, detail),
            Self::ClientClockSkewTooLarge { .. } => {
                deploy(DeployCode::ClientClockSkewTooLarge, detail)
            }
            Self::DueTimeOverMaximum { item_index, .. } => time_refused(
                item_index,
                InvalidCallCode::DueTimeOverMaximum,
                CallField::Delay,
            ),
            Self::DeadlineOverMaximum { item_index, .. } => time_refused(
                item_index,
                InvalidCallCode::DueTimeOverMaximum,
                CallField::Deadline,
            ),
            Self::DeadlineNotAfterDueTime { item_index, .. } => time_refused(
                item_index,
                InvalidCallCode::DeadlineNotAfterDueTime,
                CallField::Deadline,
            ),
            Self::RetentionClassNotRegistered { .. } => {
                deploy(DeployCode::RetentionClassNotRegistered, detail)
            }
            Self::IdRangeNotOpen { .. } => Failure::refused(
                RefusalKind::Transient(TransientCode::IdRangeNotOpen),
                detail,
            ),
            Self::WorkflowVersionNotRegistered { .. } => {
                deploy(DeployCode::WorkflowVersionNotRegistered, detail)
            }
            Self::WakeUpRouteNotRegistered { .. } => {
                deploy(DeployCode::WakeUpRouteNotRegistered, detail)
            }
            Self::RunLimitOfDefinitionDiffers { .. } => {
                deploy(DeployCode::RunLimitOfDefinitionDiffers, detail)
            }
            Self::OptionsOfDefinitionDiffer { .. } => {
                deploy(DeployCode::OptionsOfDefinitionDiffer, detail)
            }
            Self::KeyConflict {
                item_index,
                existing_workflow_run_id,
                ..
            } => key_conflict(site, item_index, existing_workflow_run_id, detail),
            Self::RunLimitFull {
                item_index,
                limit_name,
                max_open,
                ..
            } => run_limit_full(site, item_index, limit_name, max_open, detail),
            Self::WorkflowRunIdConflict { .. } => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::RunIdAlreadyExists,
                },
                CoreComponent::Conversion,
            ),
            Self::OutcomeUnknown { source, .. } => database_failure(&source, site),
            Self::Broker(broker) => broker.failure(site),
        }
    }
}

/// A repeat that was refused while the first copy of its start can still commit answers
/// that the outcome is unknown, with the refusal of the repeat as the reason
/// ([`why_unknown`]): the repeat wrote nothing, and the first copy can still write.
impl RefusalOf for RepeatStartError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let (refusal, first) = match self {
            Self::Start(error) => return error.failure(site),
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

/// The run ids of a lost call, for an answer that names them.
fn lost_run_ids(site: &CallSite) -> Result<NonEmptyRunIds, Failure> {
    let ids = match &site.lost_reply {
        LostReplyRepair::Repeat(record) => record.new_runs().ids().to_vec(),
        LostReplyRepair::ReadOnly | LostReplyRepair::CallAgain | LostReplyRepair::ReadsTheState => {
            Vec::new()
        }
    };
    NonEmptyRunIds::new(ids).map_err(|_| {
        defect(
            DefectCause::ContractBroken {
                what: ContractDefect::RepeatRecordHasNoRun,
            },
            CoreComponent::Conversion,
        )
    })
}

/// The refusal of a rerun for a source that the rerun cannot use.
fn rerun_refusal(refusal: WorkflowRerunRefusal, site: &CallSite, detail: &str) -> Failure {
    match refusal {
        WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunNotFound) => {
            Failure::refused(RefusalKind::RunNotFound, detail)
        }
        WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunDroppedByRetention) => {
            Failure::refused(RefusalKind::RunDroppedByRetention, detail)
        }
        WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunDroppedOutsideRetention) => {
            Failure::refused(RefusalKind::RunDroppedOutsideRetention, detail)
        }
        WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunNotFoundMayStillCommit) => {
            Failure::refused(RefusalKind::RunNotFoundMayStillCommit, detail)
        }
        WorkflowRerunRefusal::SourceIsChild {
            root_workflow_run_id,
        } => Failure::refused(
            RefusalKind::RerunSourceIsChild {
                root: WorkflowRunId::new(root_workflow_run_id),
            },
            detail,
        ),
        WorkflowRerunRefusal::SourceNotEnded { .. } => {
            Failure::refused(RefusalKind::RerunRefusedSourceNotEnded, detail)
        }
        WorkflowRerunRefusal::SourceCompleted => {
            Failure::refused(RefusalKind::RerunRefusedSourceCompleted, detail)
        }
        WorkflowRerunRefusal::SourceInputErased(_) => {
            deploy(DeployCode::RunValueUnreadable, detail)
        }
        WorkflowRerunRefusal::KeyConflict {
            existing_workflow_run_id,
            ..
        } => key_conflict(site, 0, existing_workflow_run_id, detail),
        WorkflowRerunRefusal::RunLimitFull {
            limit_name,
            max_open,
            ..
        } => run_limit_full(site, 0, limit_name, max_open, detail),
        WorkflowRerunRefusal::IdRangeClosed { .. } => Failure::refused(
            RefusalKind::Transient(TransientCode::IdRangeNotOpen),
            detail,
        ),
        WorkflowRerunRefusal::RequestRecordLostToRetention { .. } => match lost_run_ids(site) {
            Ok(run_ids) => Failure::refused(
                RefusalKind::OutcomeUnknowable {
                    run_ids: RunsToReconcile::Runs(run_ids),
                },
                detail,
            ),
            Err(failure) => failure,
        },
    }
}

impl RefusalOf for WorkflowRerunError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        let detail = detail.as_str();
        match self {
            Self::Refused(refusal) => rerun_refusal(refusal, site, detail),
            Self::ReasonLength { .. } => invalid(
                InvalidCallCode::TextSizeOutOfRange,
                CallField::Reason,
                detail,
            ),
            Self::CommandIdNotUuid7 { .. } => {
                invalid(InvalidCallCode::TextFormMalformed, CallField::Run, detail)
            }
            Self::SourceInputNotDecoded { .. } => deploy(DeployCode::RunValueUnreadable, detail),
            Self::Start(start) => start.failure(site),
            Self::Prepare(validation) => validation.failure(site),
            Self::OutcomeUnknown { source, .. } => database_failure(&source, site),
            Self::Held(outbox) => OutboxError::failure(outbox, site),
            Self::Broker(broker) => broker.failure(site),
        }
    }
}
