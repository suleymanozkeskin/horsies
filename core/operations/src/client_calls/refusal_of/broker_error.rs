//! The conversions of the shared broker errors: [`BrokerError`],
//! [`RowDecodeError`], [`InstallLockFailure`], [`PoolSettingsError`] and
//! [`ProcessRuntimeRefusal`].
//!
//! Each variant maps once. A variant that no v9 call makes, or that a check
//! made impossible, is a defect with its own closed cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::{database_failure, defect};
use crate::client_calls::refusal_of::{Failure, RefusalOf};
use crate::operations::CallSite;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::process_runtime::ProcessRuntimeRefusal;
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, RefusalKind, StoredWhat,
};
use perennial_core_store::broker::error::InstallLockFailure;
use perennial_core_store::broker::pools::PoolSettingsError;
use perennial_core_store::broker::BrokerError;

/// The defect of a stored value or a row that broke `what`.
fn stored_corrupt(what: StoredWhat) -> Failure {
    defect(
        DefectCause::StoredValueCorrupt { what },
        CoreComponent::Conversion,
    )
}

/// The defect of a broken core invariant.
fn contract_broken(what: ContractDefect) -> Failure {
    defect(
        DefectCause::ContractBroken { what },
        CoreComponent::Conversion,
    )
}

impl RefusalOf for RowDecodeError {
    fn failure(self, _site: &CallSite) -> Failure {
        match self {
            RowDecodeError::NoRow { .. }
            | RowDecodeError::Column { .. }
            | RowDecodeError::Shape { .. } => stored_corrupt(StoredWhat::RowShape),
        }
    }
}

impl RefusalOf for InstallLockFailure {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            InstallLockFailure::WaitBoundReached { .. } => Failure::refused(
                RefusalKind::Transient(TransientCode::DatabaseLockWaitTimedOut),
                &detail,
            ),
            InstallLockFailure::OwnershipLost => Failure::refused(
                RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
                &detail,
            ),
        }
    }
}

impl RefusalOf for PoolSettingsError {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            PoolSettingsError::Environment(_) | PoolSettingsError::Plan { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::DatabaseConnectionSettingsUnreadable),
                &detail,
            ),
            PoolSettingsError::LibpqVariable { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::DatabaseConnectionVariableRefused),
                &detail,
            ),
            PoolSettingsError::Url { .. } | PoolSettingsError::Sizing { .. } => {
                contract_broken(ContractDefect::SettingsRefusedAfterCheck)
            }
        }
    }
}

impl RefusalOf for ProcessRuntimeRefusal {
    fn failure(self, _site: &CallSite) -> Failure {
        match self {
            ProcessRuntimeRefusal::ForkedAfterStart { .. } => defect(
                DefectCause::ProcessForkedAfterRuntimeStart,
                CoreComponent::ProcessRuntime,
            ),
            ProcessRuntimeRefusal::StartFailed { .. } => defect(
                DefectCause::ProcessRuntimeStartRefused,
                CoreComponent::ProcessRuntime,
            ),
        }
    }
}

impl RefusalOf for BrokerError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            BrokerError::Statement(failure) => database_failure(&failure, site),
            BrokerError::ConnectionFailed(_) => Failure::refused(
                RefusalKind::Transient(TransientCode::DatabaseUnreachable),
                &detail,
            ),
            BrokerError::RowDecode(error) => error.failure(site),
            BrokerError::Serialization(_) => stored_corrupt(StoredWhat::SerializedJson),
            BrokerError::InvalidStatus(_) => stored_corrupt(StoredWhat::TaskStatusText),
            BrokerError::InvalidExecutionClass(_) => stored_corrupt(StoredWhat::ExecutionClassText),
            BrokerError::InvalidWorkflowNodeStatus => {
                stored_corrupt(StoredWhat::WorkflowNodeStatus)
            }
            BrokerError::TerminalizationContract(_) => {
                contract_broken(ContractDefect::TerminalizationContract)
            }
            BrokerError::ReadContract(_) => contract_broken(ContractDefect::HistoryReadContract),
            BrokerError::ClaimContract(_) => contract_broken(ContractDefect::ClaimContract),
            BrokerError::EndingCauseMissing { .. } => {
                contract_broken(ContractDefect::EndingCauseMissing)
            }
            BrokerError::EndNotEncoded(_) => {
                Failure::refused(RefusalKind::Deploy(DeployCode::ValueCodecRefused), &detail)
            }
            BrokerError::ProcessRuntime(refusal) => refusal.failure(site),
            BrokerError::ListenerClosed => defect(
                DefectCause::ClientUsedAfterClose,
                CoreComponent::ClientHandle,
            ),
            BrokerError::ClientFamilyMismatch { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::DatabaseOfOtherClientFamily),
                &detail,
            ),
            BrokerError::SchemaRefused(refusal) => match refusal.schema_versions() {
                Some(versions) => Failure::refused_with_target(
                    RefusalKind::Deploy(refusal.deploy_code()),
                    &detail,
                    perennial_core_model::refusal::SubjectTarget::SchemaVersions(versions),
                ),
                None => Failure::refused(RefusalKind::Deploy(refusal.deploy_code()), &detail),
            },
            BrokerError::InstallLock(failure) => failure.failure(site),
            BrokerError::InvalidConnectionSettings(_) => {
                contract_broken(ContractDefect::SettingsRefusedAfterCheck)
            }
            BrokerError::PoolSettings(error) => error.failure(site),
        }
    }
}
