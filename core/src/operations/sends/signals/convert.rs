//! The conversions of the signal family: the errors of a live signal, of a
//! held signal, of its validation, and the stored answer of a held signal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::StatementLog;
use crate::broker::outbox::{HeldSignalCallError, SignalRefusedAtApply};
use crate::broker::pools::PoolSettingsError;
use crate::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use crate::catalog::{DeployCode, InvalidCallCode, TransientCode};
use crate::core::value_codec::{ValueCodec, ValueCodecError};
use crate::db::CorePool;
use crate::operations::sends::signals::refused_run::{read_refused_run_facts, RefusedRunReadError};
use crate::operations::{CallSite, LostReplyRepair};
use crate::refusal::convert::database::{database_failure, defect};
use crate::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, NameKind, NamedTarget,
    RefusalKind, RefusalOf, RegisteredName, RunKey, StoredWhat, WorkflowRunId,
};
use crate::workflow_engine::signals::{SignalRefusal, SignalSendError, SignalValidationError};

/// Why a live signal did not answer, with the facts that its refusals name.
#[derive(Debug, thiserror::Error)]
pub enum SignalWorkflowError {
    /// The send failed or was refused. It is never `Refused(RunEnded)` or
    /// `Refused(RunOfAnotherDefinition)`: the operation reads their facts and
    /// answers [`SignalWorkflowError::RunEnded`] and
    /// [`SignalWorkflowError::RunOfAnotherDefinition`].
    #[error(transparent)]
    Send(SignalSendError),
    /// The run has ended; `run_key` is its idempotency key.
    #[error("the workflow run has ended")]
    RunEnded { run_key: RunKey },
    /// The run belongs to the workflow `found`, not to the one of the ref.
    #[error("the workflow run belongs to another workflow: {found:?}")]
    RunOfAnotherDefinition { found: RegisteredName },
    /// The facts of a refused run were not read.
    #[error(transparent)]
    RefusedRunUnread(RefusedRunReadError),
    /// The stored name of the workflow of the run is not a registered name.
    #[error("the stored workflow name of the run is not a registered name")]
    RunOfAnotherDefinitionNameInvalid,
    /// The pools of the client cannot open.
    #[error(transparent)]
    Pools(PoolSettingsError),
}

pub(super) fn invalid(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

pub(super) fn deploy(code: DeployCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Deploy(code), detail)
}

/// The failure of a refusal that the signal's own text decides.
pub(super) fn refusal_failure(refusal: SignalRefusal, detail: &str) -> Failure {
    match refusal {
        SignalRefusal::RunEnding => {
            Failure::refused(RefusalKind::SignalRefusedWorkflowRunEnding, detail)
        }
        SignalRefusal::NotDeclared => invalid(
            InvalidCallCode::SignalNotDeclared,
            CallField::Payload,
            detail,
        ),
        SignalRefusal::BufferFull { buffer_limit } => {
            Failure::refused(RefusalKind::SignalBufferFull { buffer_limit }, detail)
        }
        SignalRefusal::DedupKeyConflict { first_sent_at } => Failure::refused(
            RefusalKind::SignalDedupKeyConflict { first_sent_at },
            detail,
        ),
        SignalRefusal::PayloadOverLimit { .. } => {
            deploy(DeployCode::ValueOverRegisteredLimit, detail)
        }
        SignalRefusal::RunEnded | SignalRefusal::RunOfAnotherDefinition => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::RefusalFactsNotRead,
            },
            CoreComponent::Conversion,
        ),
    }
}

/// The failure of a payload or a key that the value codec did not encode.
fn codec_failure(cause: &ValueCodecError, detail: &str) -> Failure {
    match cause {
        ValueCodecError::StoredSizeExceeded { .. } => {
            deploy(DeployCode::ValueOverRegisteredLimit, detail)
        }
        ValueCodecError::Erased(_) => deploy(DeployCode::RunValueUnreadable, detail),
        ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. } => deploy(DeployCode::ValueCodecRefused, detail),
    }
}

fn absence_failure(reason: WorkflowAbsenceReason, detail: &str) -> Failure {
    let kind = match reason {
        WorkflowAbsenceReason::RunNotFound => RefusalKind::RunNotFound,
        WorkflowAbsenceReason::RunDroppedByRetention => RefusalKind::RunDroppedByRetention,
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => RefusalKind::RunNotFoundMayStillCommit,
    };
    Failure::refused(kind, detail)
}

pub(super) fn send_failure(error: SignalSendError, site: &CallSite) -> Failure {
    let detail = error.to_string();
    match error {
        SignalSendError::Refused(refusal) => refusal_failure(refusal, &detail),
        SignalSendError::Absent(reason) => absence_failure(reason, &detail),
        SignalSendError::NotEncodable(cause) => codec_failure(&cause, &detail),
        SignalSendError::ClusterSettingsNotRegistered => {
            deploy(DeployCode::ClusterSettingsNotRegistered, &detail)
        }
        SignalSendError::OutcomeUnknown { source, .. } => database_failure(&source, site),
        SignalSendError::Broker(error) => error.failure(site),
    }
}

impl RefusalOf for RefusedRunReadError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            RefusedRunReadError::Broker(error) => error.failure(site),
            RefusedRunReadError::RunGone { .. } => {
                Failure::refused(RefusalKind::RunDroppedByRetention, &detail)
            }
            RefusedRunReadError::KeyTextUndecodable { cause, .. } => codec_failure(&cause, &detail),
            RefusedRunReadError::KeyTextInvalid { .. } => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            ),
        }
    }
}

impl RefusalOf for SignalWorkflowError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            SignalWorkflowError::Send(error) => send_failure(error, site),
            SignalWorkflowError::RunEnded { run_key } => Failure::refused(
                RefusalKind::SignalRefusedWorkflowRunEnded { run_key },
                &detail,
            ),
            SignalWorkflowError::RunOfAnotherDefinition { found } => Failure::refused(
                RefusalKind::RunOfAnotherDefinition {
                    found: NamedTarget {
                        kind: NameKind::Workflow,
                        name: found,
                    },
                },
                &detail,
            ),
            SignalWorkflowError::RefusedRunUnread(error) => error.failure(site),
            SignalWorkflowError::Pools(error) => error.failure(site),
            SignalWorkflowError::RunOfAnotherDefinitionNameInvalid => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            ),
        }
    }
}

impl RefusalOf for SignalValidationError {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            SignalValidationError::SignalNameLength { .. }
            | SignalValidationError::SignalNameReserved => {
                invalid(InvalidCallCode::NameInvalid, CallField::Payload, &detail)
            }
            SignalValidationError::MatchKeyLength { .. } => invalid(
                InvalidCallCode::TextSizeOutOfRange,
                CallField::MatchKey,
                &detail,
            ),
            SignalValidationError::DedupKeyLength { .. } => invalid(
                InvalidCallCode::TextSizeOutOfRange,
                CallField::DedupKey,
                &detail,
            ),
            SignalValidationError::RequestIdNotUuid7 { .. } => {
                invalid(InvalidCallCode::TextFormMalformed, CallField::Run, &detail)
            }
        }
    }
}

impl RefusalOf for HeldSignalCallError {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            HeldSignalCallError::ValueNotEncodable { .. } => {
                deploy(DeployCode::ValueCodecRefused, &detail)
            }
            HeldSignalCallError::PayloadOverRegisteredLimit { .. } => {
                deploy(DeployCode::ValueOverRegisteredLimit, &detail)
            }
            HeldSignalCallError::PayloadOverStoredMaximum { .. } => {
                invalid(InvalidCallCode::ValueTooLarge, CallField::Payload, &detail)
            }
            HeldSignalCallError::ClientClockSkewTooLarge { .. } => {
                deploy(DeployCode::ClientClockSkewTooLarge, &detail)
            }
            HeldSignalCallError::ClusterSettingsNotRegistered => {
                deploy(DeployCode::ClusterSettingsNotRegistered, &detail)
            }
            HeldSignalCallError::CallIdNotUuid7 { .. } => {
                invalid(InvalidCallCode::TextFormMalformed, CallField::Run, &detail)
            }
            HeldSignalCallError::RetentionClassNotRegistered { .. } => {
                deploy(DeployCode::RetentionClassNotRegistered, &detail)
            }
            HeldSignalCallError::IdRangeNotOpen { .. } => Failure::refused(
                RefusalKind::Transient(TransientCode::IdRangeNotOpen),
                &detail,
            ),
        }
    }
}

/// The class that a held signal's stored refusal answers.
///
/// A stored refusal names the run by id only. `receiving_class` is the
/// retention class of the receiving run (the class of the call's run entry);
/// it is read for `RunEnded`, whose class names the ended run's key. Reads
/// only: nothing is written.
///
/// Errors: the [`Failure`] of a read that failed, or the defect of a stored
/// window that has no end (a key kept forever has no instant to name).
pub(crate) async fn signal_refusal_kind_of_stored(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    refusal: &SignalRefusedAtApply,
    receiving_class: i16,
    site: &CallSite,
) -> Result<RefusalKind, Failure> {
    match refusal {
        SignalRefusedAtApply::RunEnding { .. } => Ok(RefusalKind::SignalRefusedWorkflowRunEnding),
        SignalRefusedAtApply::RunEnded { workflow_run_id } => {
            let location = WorkflowRunLocation {
                workflow_run_id: *workflow_run_id,
                retention_class_id: receiving_class,
            };
            let facts = read_refused_run_facts(pool, log, codec, location)
                .await
                .map_err(|error| error.failure(site))?;
            Ok(RefusalKind::SignalRefusedWorkflowRunEnded {
                run_key: facts.run_key,
            })
        }
        SignalRefusedAtApply::BufferFull { buffer_limit, .. } => {
            Ok(RefusalKind::SignalBufferFull {
                buffer_limit: *buffer_limit,
            })
        }
        SignalRefusedAtApply::DedupKeyConflict { first_sent_at, .. } => {
            Ok(RefusalKind::SignalDedupKeyConflict {
                first_sent_at: *first_sent_at,
            })
        }
        SignalRefusedAtApply::KeyRunEnding { workflow_run_id } => Ok(RefusalKind::KeyRunEnding {
            run: WorkflowRunId::new(*workflow_run_id),
        }),
        SignalRefusedAtApply::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at,
        } => match window_ends_at {
            Some(window_ends_at) => Ok(RefusalKind::KeyRunEndedInsideWindow {
                ended_run: WorkflowRunId::new(*workflow_run_id),
                window_ends_at: *window_ends_at,
            }),
            None => Err(defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            )),
        },
    }
}

/// The site of a read that answers a stored refusal: it writes nothing.
pub fn stored_answer_site() -> CallSite {
    CallSite {
        call: crate::operations::CallName::CallAnswer,
        access: crate::operations::StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}
