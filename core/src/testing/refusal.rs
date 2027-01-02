//! The v9 answer of each failure of a test runtime operation.
//!
//! Every answer has the subject `TEST_RUNTIME` and no target. A failure that
//! only a defect explains (a step of the in-process worker that no database
//! condition clears) is raised as a defect, never returned.
//!
//! The refusal sets are the v9 unions:
//! - `create`: `InvalidConfig | InvalidCall | DeployError | TransientError`
//!   (`InvalidConfig` is no refusal: [`CreateRefusal::InvalidConfig`]);
//! - `clock.advance`: `InvalidCall | DeployError | TransientError`;
//! - `clock.now`, `step`, `lose_worker`: `DeployError | TransientError`;
//! - `run_until_idle`: `ItemLimitReached | DeployError | TransientError`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::check::InvalidConfig;
use crate::test_runtime::{
    ClockError, GuardRefusal, RunUntilIdleError, StepError, StepFailure, TestRuntimeError,
};
use perennial_core_db::db::SessionLockFailure;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::refusal::{
    BoundedText, CallField, CoreComponent, DefectCause, DefectSubject, Failure, PerennialDefect,
    Refusal, RefusalCode, RefusalKind, RefusalSubject, SubjectTarget,
};
use perennial_core_operations::client_calls::refusal_of::database::{
    connect_error_failure, database_failure, driver_error_failure,
};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::commands::refusal_sets::{
    command_refusals, INFRASTRUCTURE_CODES, SERVICE_CODES,
};
use perennial_core_operations::operations::dispatch::refusal_of_failure;
use perennial_core_operations::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};

/// The codes that `create` may answer.
pub const CREATE_REFUSALS: &[RefusalCode] = INFRASTRUCTURE_CODES;

/// The codes that `clock.advance` may answer.
pub const ADVANCE_REFUSALS: &[RefusalCode] = INFRASTRUCTURE_CODES;

/// The codes that `clock.now`, `step` and `lose_worker` may answer.
pub const SERVICE_REFUSALS: &[RefusalCode] = SERVICE_CODES;

/// The codes that `run_until_idle` may answer.
pub const RUN_UNTIL_IDLE_REFUSALS: &[RefusalCode] =
    command_refusals!(SERVICE_CODES; ItemLimitReached);

/// The site of every test runtime statement: the clock and the schema work
/// repeat safely, so a lost reply reads as a lost read.
fn site() -> CallSite {
    CallSite {
        call: CallName::TestRuntime,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The subject of every answer of a test runtime operation.
fn subject() -> RefusalSubject {
    RefusalSubject {
        call: CallName::TestRuntime,
        target: SubjectTarget::NoTarget,
    }
}

/// The defect of a failure that no v9 call lists.
fn runtime_defect(cause: DefectCause) -> Failure {
    Failure::Defect(PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::TestRuntime),
        cause,
    })
}

/// The defect of a test runtime that cannot go on: `detail` names the cause.
fn step_defect(detail: &str) -> Failure {
    runtime_defect(DefectCause::TestRuntimeStepFailed {
        message: BoundedText::new(detail),
    })
}

/// The refusal of `failure` for the call of a test runtime operation. A
/// defect is raised.
fn refusal_of(failure: Failure, allowed: &[RefusalCode]) -> Refusal {
    refusal_of_failure(failure, subject(), allowed)
}

/// What `create` answers instead of a runtime.
#[derive(Debug)]
pub enum CreateRefusal {
    /// The check found problems. Nothing was changed.
    InvalidConfig(InvalidConfig),
    /// A refusal of the call.
    Refused(Refusal),
}

impl TestRuntimeError {
    /// The v9 answer of this error. A defect is raised.
    pub fn into_refusal(self) -> CreateRefusal {
        match self {
            TestRuntimeError::InvalidConfig(invalid) => CreateRefusal::InvalidConfig(invalid),
            failed @ (TestRuntimeError::DatabaseIsProduction(_)
            | TestRuntimeError::DatabaseInUse(_)
            | TestRuntimeError::Connection(_)
            | TestRuntimeError::Guard(_)
            | TestRuntimeError::SchemaInstall(_)
            | TestRuntimeError::Server { .. }
            | TestRuntimeError::Pools(_)
            | TestRuntimeError::Boot(_)
            | TestRuntimeError::WorkflowBodyMissing { .. }
            | TestRuntimeError::WakeUpCrashLimitOutOfRange { .. }) => {
                CreateRefusal::Refused(refusal_of(failed.failure(&site()), CREATE_REFUSALS))
            }
        }
    }
}

/// The failure of the guard of the test database. A runtime that holds the
/// database goes, so its answer is transient; a database failure answers its own
/// cause. Pure.
fn guard_failure(refusal: &GuardRefusal, site: &CallSite) -> Failure {
    let detail = refusal.to_string();
    let transient = |code| Failure::refused(RefusalKind::Transient(code), &detail);
    match refusal {
        GuardRefusal::IsProduction => {
            invalid_url(InvalidCallCode::TestDatabaseIsProduction, &detail)
        }
        GuardRefusal::InUse => transient(TransientCode::TestDatabaseInUse),
        GuardRefusal::LockNotTaken(SessionLockFailure::Connect(error)) => {
            connect_error_failure(error, site)
        }
        GuardRefusal::LockNotTaken(SessionLockFailure::Statement { error, .. })
        | GuardRefusal::StateNotRead(error) => driver_error_failure(error, site, &detail),
        GuardRefusal::LockNotTaken(SessionLockFailure::TimedOut { .. }) => {
            transient(TransientCode::DatabaseStatementTimedOut)
        }
        GuardRefusal::LockNotTaken(SessionLockFailure::Answer(_))
        | GuardRefusal::StateMalformed { .. } => step_defect(&detail),
    }
}

impl RefusalOf for TestRuntimeError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            TestRuntimeError::InvalidConfig(_) => step_defect(&detail),
            TestRuntimeError::DatabaseIsProduction(refusal)
            | TestRuntimeError::DatabaseInUse(refusal)
            | TestRuntimeError::Guard(refusal) => guard_failure(&refusal, site),
            TestRuntimeError::Connection(refused) => connection_failure(&refused, &detail),
            TestRuntimeError::SchemaInstall(error) => error.failure(site),
            TestRuntimeError::Server { error, .. } => driver_error_failure(&error, site, &detail),
            TestRuntimeError::Pools(error) => error.failure(site),
            TestRuntimeError::Boot(refused) => boot_failure(refused, site),
            TestRuntimeError::WorkflowBodyMissing { .. } => step_defect(&detail),
            TestRuntimeError::WakeUpCrashLimitOutOfRange { .. } => Failure::refused(
                RefusalKind::InvalidCall {
                    code: InvalidCallCode::CountOutOfRange,
                    field: CallField::WakeUpCrashLimit,
                },
                &detail,
            ),
        }
    }
}

fn invalid_url(code: InvalidCallCode, detail: &str) -> Failure {
    Failure::refused(
        RefusalKind::InvalidCall {
            code,
            field: CallField::Url,
        },
        detail,
    )
}

fn connection_failure(refused: &crate::test_runtime::ConnectionRefused, detail: &str) -> Failure {
    use crate::test_runtime::ConnectionRefused;
    match refused {
        ConnectionRefused::SettingsUnreadable { .. } => Failure::refused(
            RefusalKind::Deploy(DeployCode::DatabaseConnectionSettingsUnreadable),
            detail,
        ),
        ConnectionRefused::VariableRefused { .. } => Failure::refused(
            RefusalKind::Deploy(DeployCode::DatabaseConnectionVariableRefused),
            detail,
        ),
        ConnectionRefused::ConnectFailed { .. } => Failure::refused(
            RefusalKind::Transient(TransientCode::DatabaseUnreachable),
            detail,
        ),
    }
}

fn boot_failure(refused: crate::test_runtime::WorkerBootRefused, site: &CallSite) -> Failure {
    use crate::test_runtime::WorkerBootRefused;
    let detail = refused.to_string();
    match refused {
        WorkerBootRefused::Pools(error) => error.failure(site),
        WorkerBootRefused::Connection(error) => connection_failure(&error, &detail),
        WorkerBootRefused::Registration(error) => error.failure(site),
        WorkerBootRefused::Coverage(error) => error.failure(site),
        WorkerBootRefused::WakeUpPolicy(_) => step_defect(&detail),
    }
}

/// The refusal of a failed clock call (`advance` or `now`). A defect is
/// raised.
pub fn clock_refusal(error: ClockError) -> Refusal {
    let detail = error.to_string();
    let failure = match error {
        ClockError::NoAdvance => Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::DurationOutOfRange,
                field: CallField::By,
            },
            &detail,
        ),
        ClockError::AdvanceHasPartBelowMicrosecond { .. } => Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::DurationOutOfRange,
                field: CallField::By,
            },
            &detail,
        ),
        ClockError::AdvanceOverMaximum { .. } => Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::DurationOverMaximum,
                field: CallField::By,
            },
            &detail,
        ),
        ClockError::Statement { cause, .. } => database_failure(&cause, &site()),
        ClockError::Coverage { cause, .. } => cause.failure(&site()),
        ClockError::Answer(error) => error.failure(&site()),
    };
    refusal_of(failure, ADVANCE_REFUSALS)
}

impl RefusalOf for StepError {
    fn failure(self, _site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            StepError::Engine {
                retryable: true, ..
            } => Failure::refused(
                RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
                &detail,
            ),
            StepError::Engine {
                retryable: false, ..
            }
            | StepError::NoWorkflowCode { .. }
            | StepError::WakeUpOverranTimeLimit { .. }
            | StepError::CodeOutlivesItsRun { .. } => step_defect(&detail),
        }
    }
}

impl RefusalOf for StepFailure {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            StepFailure::Engine(error) => error.failure(site),
            StepFailure::RecoveryFailed { .. } => {
                runtime_defect(DefectCause::TestRuntimeRecoveryFailed)
            }
        }
    }
}

/// The refusal of a failed `step` or `lose_worker`. A defect is raised.
pub fn step_refusal(failure: StepFailure) -> Refusal {
    refusal_of(failure.failure(&site()), SERVICE_REFUSALS)
}

/// The refusal of a failed `lose_worker`. A defect is raised.
pub fn lose_worker_refusal(error: StepError) -> Refusal {
    refusal_of(error.failure(&site()), SERVICE_REFUSALS)
}

/// The refusal of a failed `run_until_idle`. A defect is raised.
///
/// `MaxItemsOutOfRange` is no refusal of v9: the bound is the type of the
/// client, so the wire checks it before the call and this function never
/// sees it.
pub fn run_until_idle_refusal(error: RunUntilIdleError) -> Refusal {
    let detail = error.to_string();
    let failure = match error {
        RunUntilIdleError::ItemLimitReached { max_items } => {
            Failure::refused(RefusalKind::ItemLimitReached { items: max_items }, &detail)
        }
        RunUntilIdleError::Step { cause, .. } => cause.failure(&site()),
        RunUntilIdleError::MaxItemsOutOfRange { .. } => step_defect(&detail),
    };
    refusal_of(failure, RUN_UNTIL_IDLE_REFUSALS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use uuid::Uuid;

    fn text_of_the_defect(error: StepError) -> String {
        match error.failure(&site()) {
            Failure::Defect(defect) => defect.to_string(),
            Failure::Refused { kind, .. } => panic!("expected a defect, met {kind:?}"),
        }
    }

    #[test]
    fn a_step_that_cannot_go_on_is_a_defect_that_names_its_cause() {
        let run = Uuid::from_u128(1);
        let head = "perennial defect at test runtime: the test runtime cannot go on: ";
        for (error, cause) in [
            (
                StepError::Engine {
                    stage: "claim",
                    cause: "a row does not read".to_owned(),
                    retryable: false,
                },
                "the claim of the in-process worker failed: a row does not read",
            ),
            (
                StepError::NoWorkflowCode {
                    name: "order".to_owned(),
                    version: 2,
                },
                "the durable function `order` version 2 has no body",
            ),
            (
                StepError::WakeUpOverranTimeLimit {
                    workflow_run_id: run,
                    limit: Duration::from_secs(60),
                },
                "reached the time limit of 60s",
            ),
        ] {
            let text = text_of_the_defect(error);
            assert!(text.starts_with(head), "{text}");
            assert!(text.contains(cause), "{text}");
        }
    }

    #[test]
    fn a_step_whose_condition_may_clear_is_a_transient_refusal() {
        let error = StepError::Engine {
            stage: "claim",
            cause: "the connection closed".to_owned(),
            retryable: true,
        };
        assert!(matches!(
            error.failure(&site()),
            Failure::Refused {
                kind: RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
                ..
            }
        ));
    }
}
