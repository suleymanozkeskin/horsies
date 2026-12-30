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

use crate::client_calls::refusal_of::database::{database_failure, defect};
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::sends::signals::refused_run::{
    location_of_refused_run, read_refused_run_facts, RefusedRunReadError,
};
use crate::operations::{CallSite, LostReplyRepair};
use chrono::{DateTime, Utc};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{
    DeployCode, InvalidCallCode, RunEndKind, TransientCode, WorkflowRunState,
};
use perennial_core_model::core::value_codec::{ValueCodec, ValueCodecError};
use perennial_core_model::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, NameKind, NamedTarget,
    RefusalKind, RegisteredName, StoredWhat, WorkflowRunId,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::{
    DeferredRunEntry, HeldSignalCallError, SignalRefusedAtApply,
};
use perennial_core_store::broker::pools::PoolSettingsError;
use perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason;
use perennial_core_store::workflow_engine::signals::{
    SignalRefusal, SignalSendError, SignalValidationError,
};

/// Why a live signal did not answer, with the facts that its refusals name.
#[derive(Debug, thiserror::Error)]
pub enum SignalWorkflowError {
    /// The send failed or was refused. It is never `Refused(RunEnded)` or
    /// `Refused(RunOfAnotherDefinition)`: the operation reads their facts and
    /// answers [`SignalWorkflowError::RunEnded`] and
    /// [`SignalWorkflowError::RunOfAnotherDefinition`].
    #[error(transparent)]
    Send(SignalSendError),
    /// The run ended with `end` at `ended_at`.
    #[error("the workflow run ended as {end:?} at {ended_at}")]
    RunEnded {
        end: RunEndKind,
        ended_at: DateTime<Utc>,
    },
    /// The send was refused because the run ended, and the read that names how
    /// it ended found the run not ended: a stored state that cannot be.
    #[error("the workflow run was refused as ended but is stored as {state:?}")]
    RunEndedButStoredNotEnded { state: WorkflowRunState },
    /// The run is a run of the workflow `found`. The ref names another workflow, or
    /// this one in the other form.
    #[error(
        "the run is a run of the workflow {}, and the ref names another workflow or the other form",
        found.as_str()
    )]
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
pub(super) fn refusal_failure(refusal: &SignalRefusal, detail: &str) -> Failure {
    match refusal {
        SignalRefusal::RunEnding => {
            Failure::refused(RefusalKind::SignalRefusedWorkflowRunEnding, detail)
        }
        SignalRefusal::NotDeclared => invalid(
            InvalidCallCode::SignalNotDeclared,
            CallField::Payload,
            detail,
        ),
        SignalRefusal::BufferFull { buffer_limit } => Failure::refused(
            RefusalKind::SignalBufferFull {
                buffer_limit: *buffer_limit,
            },
            detail,
        ),
        SignalRefusal::DedupKeyConflict { first_sent_at } => Failure::refused(
            RefusalKind::SignalDedupKeyConflict {
                first_sent_at: *first_sent_at,
            },
            detail,
        ),
        SignalRefusal::PayloadOverLimit { .. } => {
            deploy(DeployCode::ValueOverRegisteredLimit, detail)
        }
        SignalRefusal::RunEnded { .. } | SignalRefusal::RunOfAnotherDefinition { .. } => defect(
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
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. } => deploy(DeployCode::ValueCodecRefused, detail),
    }
}

fn absence_failure(reason: WorkflowAbsenceReason, detail: &str) -> Failure {
    let kind = match reason {
        WorkflowAbsenceReason::RunNotFound => RefusalKind::RunNotFound,
        WorkflowAbsenceReason::RunDroppedByRetention => RefusalKind::RunDroppedByRetention,
        WorkflowAbsenceReason::RunDroppedOutsideRetention => {
            RefusalKind::RunDroppedOutsideRetention
        }
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => RefusalKind::RunNotFoundMayStillCommit,
    };
    Failure::refused(kind, detail)
}

/// The failure of a signal that the send path did not answer, at `site`.
pub(crate) fn send_failure(error: SignalSendError, site: &CallSite) -> Failure {
    let detail = error.to_string();
    match error {
        SignalSendError::Refused(refusal) => refusal_failure(&refusal, &detail),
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
            RefusedRunReadError::RunGone { reason, .. } => absence_failure(reason, &detail),
            RefusedRunReadError::StateUnknown { .. } => defect(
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
            SignalWorkflowError::RunEnded { end, ended_at } => {
                Failure::refused(RefusalKind::RunAlreadyEnded { end, ended_at }, &detail)
            }
            SignalWorkflowError::RunEndedButStoredNotEnded { .. } => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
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
        let (code, field) = self.invalid_call();
        invalid(code, field, &self.to_string())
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
/// A stored refusal names the run by id only. `receiving` is the run entry
/// of the call that the signal targeted; it is read for `RunEnded`, whose
/// class names the ended run's key: an entry in a class gives the class of the
/// run, and a target not yet found is located by the id of the run. Reads
/// only: nothing is written.
///
/// Errors: the [`Failure`] of a read that failed, or the defect of a stored
/// window that has no end (a key kept forever has no instant to name).
pub(crate) async fn signal_refusal_kind_of_stored(
    pool: &CorePool,
    log: StatementLog,
    refusal: &SignalRefusedAtApply,
    receiving: &DeferredRunEntry,
    site: &CallSite,
) -> Result<RefusalKind, Failure> {
    match refusal {
        SignalRefusedAtApply::RunEnding { .. } => Ok(RefusalKind::SignalRefusedWorkflowRunEnding),
        SignalRefusedAtApply::RunEnded { workflow_run_id } => {
            let location = location_of_refused_run(pool, log, receiving, *workflow_run_id)
                .await
                .map_err(|error| error.failure(site))?;
            let facts = read_refused_run_facts(pool, log, location)
                .await
                .map_err(|error| error.failure(site))?;
            match facts.run_end() {
                Some((end, ended_at)) => Ok(RefusalKind::RunAlreadyEnded { end, ended_at }),
                None => Err(defect(
                    DefectCause::StoredValueCorrupt {
                        what: StoredWhat::RowShape,
                    },
                    CoreComponent::Conversion,
                )),
            }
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
            None => Ok(RefusalKind::KeyRunEndedKeyKeptForever {
                ended_run: WorkflowRunId::new(*workflow_run_id),
            }),
        },
    }
}

/// The site of a read that answers a stored refusal: it writes nothing.
pub fn stored_answer_site() -> CallSite {
    CallSite {
        call: crate::operations::CallName::HeldAnswer,
        access: crate::operations::StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}
