//! Tests of the answers of `serve` for a refused worker start: one case for
//! each class of the v9 answer, and one for each kind of defect.

use std::num::NonZeroU64;
use std::time::Duration;

use crate::broker::connect::ProcessConnectError;
use crate::broker::registries::RegistrationError;
use crate::catalog::{DeployCode, TransientCode};
use crate::core::config::worker_profile::ProfileSelectionRefused;
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{
    ContractDefect, DefectCause, OutsideContract, RefusalKind, UncodedServeRefusal,
};
use crate::worker::backoff::DatabaseStartFailed;
use crate::worker::config::ServedQueuesRefused;
use crate::worker::from_manifest::{RegistrationRefused, WorkerStartRefused};
use crate::worker::scheduler::service::SchedulerConfigError;

fn serve_site() -> CallSite {
    CallSite {
        call: CallName::Serve,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn kind_of(refused: WorkerStartRefused) -> RefusalKind {
    match refused.failure(&serve_site()) {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
    }
}

fn defect_cause_of(refused: WorkerStartRefused) -> DefectCause {
    match refused.failure(&serve_site()) {
        Failure::Defect(defect) => defect.cause,
        Failure::Refused { kind, .. } => panic!("a defect was expected, not {kind:?}"),
    }
}

fn uncoded(cause: UncodedServeRefusal) -> DefectCause {
    DefectCause::RefusalOutsideCallContract {
        refusal: OutsideContract::Uncoded(cause),
    }
}

#[test]
fn a_registration_that_makes_too_many_end_hook_targets_is_a_deploy_error_with_its_own_code() {
    let refused = WorkerStartRefused::Registration(RegistrationRefused::Refused(
        RegistrationError::EndHookTargetMaximumReached { rows: 99_999 },
    ));
    assert_eq!(
        kind_of(refused),
        RefusalKind::Deploy(DeployCode::EndHookTargetMaximumReached)
    );
}

#[test]
fn a_database_start_that_met_an_empty_database_is_a_deploy_error_by_the_cause_of_the_connect() {
    let refused = WorkerStartRefused::DatabaseStart(DatabaseStartFailed::NotRetryable {
        attempt: NonZeroU64::MIN,
        cause: ProcessConnectError::SchemaMissing,
    });
    assert_eq!(
        kind_of(refused),
        RefusalKind::Deploy(DeployCode::DatabaseSchemaObjectMissing)
    );
}

#[test]
fn a_registration_that_ran_past_its_bound_is_a_transient_error() {
    let refused = WorkerStartRefused::Registration(RegistrationRefused::TimeLimitPassed {
        bound: Duration::from_secs(30),
    });
    assert_eq!(
        kind_of(refused),
        RefusalKind::Transient(TransientCode::DatabaseStatementTimedOut)
    );
}

#[test]
fn a_setting_that_the_check_passes_and_the_start_refuses_is_a_defect() {
    let refused = WorkerStartRefused::Profile(ProfileSelectionRefused::NotGiven {
        defined: Vec::new(),
    });
    assert_eq!(
        defect_cause_of(refused),
        DefectCause::ContractBroken {
            what: ContractDefect::WorkerSettingsRefusedAfterCheck
        }
    );
}

#[test]
fn a_refusal_that_has_no_v9_code_is_the_defect_outside_the_contract_with_its_cause() {
    let conflict = WorkerStartRefused::Registration(RegistrationRefused::Refused(
        RegistrationError::VersionDefinitionConflict {
            workflow_name: "w".to_owned(),
            version: 1,
            field: "kind",
            detail: "differs".to_owned(),
        },
    ));
    assert_eq!(
        defect_cause_of(conflict),
        uncoded(UncodedServeRefusal::VersionDefinitionConflict)
    );
    let queues = WorkerStartRefused::ServedQueues(ServedQueuesRefused::NoQueue);
    assert_eq!(
        defect_cause_of(queues),
        uncoded(UncodedServeRefusal::ServedQueues)
    );
    let scheduler =
        WorkerStartRefused::Scheduler(SchedulerConfigError::CheckIntervalOutOfRange { seconds: 0 });
    assert_eq!(
        defect_cause_of(scheduler),
        uncoded(UncodedServeRefusal::SchedulerSettings)
    );
}
