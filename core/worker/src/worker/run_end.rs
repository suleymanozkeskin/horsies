//! Closed worker exit codes and run-end classification.
//!
//! Public worker CLI exit codes:
//! - `0` (`STOPPED`): clean shutdown after operator drain or signal.
//! - `1` (`CONFIG_INVALID`): invalid configuration or liveness timing.
//! - `2` (`WORKER_CONFIG_MISSING`): worker started without a configured profile/role.
//! - `3` (`DEPLOYMENT_PROBLEM`): schema, client family, registration, child pool,
//!   or service-loop failure.
//! - `4` (`TRANSIENT_ERROR`): a cause that may clear, or the start timeout exhausted.
//! - `9` (`DEPLOYMENT_PROBLEM_MAY_CLEAR`): a deployment problem whose cause can pass with no
//!   change of the deployment. The commands give it by `DeployCode::cause_passes`.
//! - `5` (`SELF_STOPPED_BY_LIVENESS`): monotonic liveness watchdog self-stop or
//!   reaper death declaration.

use crate::worker::error::WorkerError;
use crate::worker::liveness::SELF_STOPPED_BY_LIVENESS_EXIT_CODE;
use perennial_core_store::broker::registries::RegistrationError;
use perennial_core_store::broker::{BrokerError, SessionCheckFailure};

/// Closed process exit codes for the worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum WorkerExitCode {
    /// Clean operator stop or drain completion (`0`).
    Stopped = 0,
    /// Invalid configuration (`1`).
    ConfigInvalid = 1,
    /// Worker configuration or profile missing (`2`).
    WorkerConfigMissing = 2,
    /// Non-retryable deployment, schema, registration, or child-pool problem (`3`).
    DeploymentProblem = 3,
    /// A cause that may clear, or the start retry budget exhausted (`4`).
    TransientError = 4,
    /// Fail-closed self-stop triggered by worker liveness watchdog (`5`).
    SelfStoppedByLiveness = SELF_STOPPED_BY_LIVENESS_EXIT_CODE,
}

impl WorkerExitCode {
    /// Numeric OS process exit code. Pure.
    pub const fn code(self) -> i32 {
        self as i32
    }

    /// Wire / diagnostic label for this exit code. Pure.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "STOPPED",
            Self::ConfigInvalid => "CONFIG_INVALID",
            Self::WorkerConfigMissing => "WORKER_CONFIG_MISSING",
            Self::DeploymentProblem => "DEPLOYMENT_PROBLEM",
            Self::TransientError => "TRANSIENT_ERROR",
            Self::SelfStoppedByLiveness => "SELF_STOPPED_BY_LIVENESS",
        }
    }

    /// Decodes a numeric OS exit code back to [`WorkerExitCode`]. Pure.
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Stopped),
            1 => Some(Self::ConfigInvalid),
            2 => Some(Self::WorkerConfigMissing),
            3 => Some(Self::DeploymentProblem),
            4 => Some(Self::TransientError),
            SELF_STOPPED_BY_LIVENESS_EXIT_CODE => Some(Self::SelfStoppedByLiveness),
            _ => None,
        }
    }
}

/// Where the run was when it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunPhase {
    /// Before the claim loop: children, registration, listener, and service loops.
    Starting,
    /// The worker was registered and serving claims.
    Serving,
}

/// Why the start of a worker failed. The worker claimed nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerBootCause {
    /// Worker configuration or selected profile was not supplied.
    WorkerConfigMissing,
    /// The core refused a configuration or liveness timing setting.
    ConfigRefused,
    /// The schema step refused the database's schema.
    SchemaRefused,
    /// The database belongs to another client family or records an unknown family.
    ClientFamilyRefused,
    /// The session URL does not keep a transaction (statement pooling).
    StatementPooledUrl,
    /// The session URL does not keep session state (`LISTEN`/`NOTIFY`).
    SessionNotCapable,
    /// A non-DDL start check timed out with no retry left.
    StartTimedOut,
    /// A transient database or coverage-gate failure exhausted boot retries.
    DatabaseUnavailable,
    /// A non-retryable database failure refused boot.
    DatabaseRefused,
    /// Registry declaration conflict or cycle refused worker registration.
    RegistrationRefused,
    /// No child of the profile could start.
    BootAttemptsExhausted,
    /// A `child_process_start` hook failed in a child.
    ChildHookFailed,
    /// A child's memory baseline is at or above its memory limit.
    BaselineOverLimit,
    /// CPU placement could not be planned or applied.
    PlacementRefused,
    /// The child spawner or liveness OS thread failed to start.
    SpawnerStartFailed,
    /// The notification listener refused a subscription.
    ListenerRefused,
}

impl WorkerBootCause {
    /// Wire label at the client boundary.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkerConfigMissing => "WORKER_CONFIG_MISSING",
            Self::ConfigRefused => "CONFIG_REFUSED",
            Self::SchemaRefused => "SCHEMA_REFUSED",
            Self::ClientFamilyRefused => "CLIENT_FAMILY_REFUSED",
            Self::StatementPooledUrl => "STATEMENT_POOLED_URL",
            Self::SessionNotCapable => "SESSION_NOT_CAPABLE",
            Self::StartTimedOut => "START_TIMED_OUT",
            Self::DatabaseUnavailable => "DATABASE_UNAVAILABLE",
            Self::DatabaseRefused => "DATABASE_REFUSED",
            Self::RegistrationRefused => "REGISTRATION_REFUSED",
            Self::BootAttemptsExhausted => "BOOT_ATTEMPTS_EXHAUSTED",
            Self::ChildHookFailed => "CHILD_HOOK_FAILED",
            Self::BaselineOverLimit => "BASELINE_OVER_LIMIT",
            Self::PlacementRefused => "PLACEMENT_REFUSED",
            Self::SpawnerStartFailed => "SPAWNER_START_FAILED",
            Self::ListenerRefused => "LISTENER_REFUSED",
        }
    }

    /// Process exit code for a boot failure with this cause. Pure.
    pub const fn exit(self) -> WorkerExitCode {
        match self {
            Self::ConfigRefused => WorkerExitCode::ConfigInvalid,
            Self::WorkerConfigMissing => WorkerExitCode::WorkerConfigMissing,
            Self::StartTimedOut | Self::DatabaseUnavailable => WorkerExitCode::TransientError,
            Self::SchemaRefused
            | Self::ClientFamilyRefused
            | Self::StatementPooledUrl
            | Self::SessionNotCapable
            | Self::DatabaseRefused
            | Self::RegistrationRefused
            | Self::BootAttemptsExhausted
            | Self::ChildHookFailed
            | Self::BaselineOverLimit
            | Self::PlacementRefused
            | Self::SpawnerStartFailed
            | Self::ListenerRefused => WorkerExitCode::DeploymentProblem,
        }
    }
}

/// How a worker run that returned `Ok` completed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRunCompleted {
    /// Clean stop (signal or operator `drain_requested_at`).
    Stopped,
}

/// Why a worker that had already started serving stopped with an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerFailCause {
    /// A service loop ended without a shutdown request.
    ServiceLoopDied,
    /// Monotonic liveness watchdog stopped the worker (beat silence, host suspend,
    /// or reaper death declaration).
    SelfStoppedByLiveness,
    /// No replacement child can start.
    PoolFailed,
    /// A replacement child's memory baseline exceeded its limit.
    BaselineOverLimit,
    /// The claim loop encountered a fatal error.
    ClaimFailed,
}

impl WorkerFailCause {
    /// Wire label at the client boundary.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ServiceLoopDied => "SERVICE_LOOP_DIED",
            Self::SelfStoppedByLiveness => "SELF_STOPPED_BY_LIVENESS",
            Self::PoolFailed => "POOL_FAILED",
            Self::BaselineOverLimit => "BASELINE_OVER_LIMIT",
            Self::ClaimFailed => "CLAIM_FAILED",
        }
    }

    /// Process exit code for a serving-phase failure. Pure.
    pub const fn exit(self) -> WorkerExitCode {
        match self {
            Self::SelfStoppedByLiveness => WorkerExitCode::SelfStoppedByLiveness,
            Self::ServiceLoopDied
            | Self::PoolFailed
            | Self::BaselineOverLimit
            | Self::ClaimFailed => WorkerExitCode::DeploymentProblem,
        }
    }
}

/// Closed summary of how a worker run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerRunEnd {
    /// Clean shutdown (`0`).
    Stopped,
    /// Boot failed before serving claims.
    BootFailed {
        cause: WorkerBootCause,
        message: String,
    },
    /// Worker failed after entering the serving phase.
    Failed {
        cause: WorkerFailCause,
        message: String,
    },
}

impl WorkerRunEnd {
    /// Process exit code for this run end. Pure.
    pub const fn exit(&self) -> WorkerExitCode {
        match self {
            Self::Stopped => WorkerExitCode::Stopped,
            Self::BootFailed { cause, .. } => cause.exit(),
            Self::Failed { cause, .. } => cause.exit(),
        }
    }
}

/// Classifies the outcome of a worker run in `phase`. Pure.
pub fn run_end_of(
    result: Result<WorkerRunCompleted, WorkerError>,
    phase: RunPhase,
) -> WorkerRunEnd {
    let error = match result {
        Ok(WorkerRunCompleted::Stopped) => return WorkerRunEnd::Stopped,
        Err(error) => error,
    };
    let message = error.to_string();
    let fail_cause = match (&error, phase) {
        (WorkerError::ServiceLoopDied { .. }, _) => Some(WorkerFailCause::ServiceLoopDied),
        (WorkerError::SelfStopped { .. }, _) => Some(WorkerFailCause::SelfStoppedByLiveness),
        (WorkerError::PoolFailed(_), _) => Some(WorkerFailCause::PoolFailed),
        (WorkerError::BaselineOverLimit(_), _) => Some(WorkerFailCause::BaselineOverLimit),
        (_, RunPhase::Serving) => Some(WorkerFailCause::ClaimFailed),
        (_, RunPhase::Starting) => None,
    };
    match fail_cause {
        Some(cause) => WorkerRunEnd::Failed { cause, message },
        None => WorkerRunEnd::BootFailed {
            cause: boot_cause(&error),
            message,
        },
    }
}

fn boot_cause(error: &WorkerError) -> WorkerBootCause {
    match error {
        WorkerError::Broker(BrokerError::SchemaRefused(_)) => WorkerBootCause::SchemaRefused,
        WorkerError::Broker(BrokerError::ClientFamilyMismatch { .. }) => {
            WorkerBootCause::ClientFamilyRefused
        }
        // A statement of the registration that failed is a fault of the database, as a
        // statement of the other groups is: it is unavailable when it may clear, else refused.
        WorkerError::Broker(_)
        | WorkerError::History(_)
        | WorkerError::Beat(_)
        | WorkerError::WorkerState(_)
        | WorkerError::Registration(RegistrationError::Statement(_)) => {
            match error.is_retryable() {
                true => WorkerBootCause::DatabaseUnavailable,
                false => WorkerBootCause::DatabaseRefused,
            }
        }
        WorkerError::Registration(_) => WorkerBootCause::RegistrationRefused,
        WorkerError::Config(_) | WorkerError::LivenessTiming(_) => WorkerBootCause::ConfigRefused,
        WorkerError::StartTimedOut { .. } => WorkerBootCause::StartTimedOut,
        WorkerError::CoverageGateBusy { .. } => WorkerBootCause::DatabaseUnavailable,
        WorkerError::PlacementRefused(_) => WorkerBootCause::PlacementRefused,
        WorkerError::SpawnerStart(_) | WorkerError::LivenessThreadStart(_) => {
            WorkerBootCause::SpawnerStartFailed
        }
        WorkerError::ChildHookFailed => WorkerBootCause::ChildHookFailed,
        WorkerError::ChildrenStartFailed(_) => WorkerBootCause::BootAttemptsExhausted,
        WorkerError::BaselineOverLimit(_) => WorkerBootCause::BaselineOverLimit,
        WorkerError::SessionCheck(SessionCheckFailure::NotCapable { .. }) => {
            WorkerBootCause::SessionNotCapable
        }
        WorkerError::SessionCheck(failure) => match failure.is_retryable() {
            true => WorkerBootCause::DatabaseUnavailable,
            false => WorkerBootCause::StatementPooledUrl,
        },
        WorkerError::Listener(_) => WorkerBootCause::ListenerRefused,
        WorkerError::ServiceLoopDied { .. }
        | WorkerError::SelfStopped { .. }
        | WorkerError::PoolFailed(_) => {
            unreachable!("serving-phase failure is mapped before boot_cause: {error}")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::worker_liveness::LivenessTimingError;

    #[test]
    fn worker_exit_codes_match_public_contract() {
        let pairs = [
            (WorkerExitCode::Stopped, 0, "STOPPED"),
            (WorkerExitCode::ConfigInvalid, 1, "CONFIG_INVALID"),
            (
                WorkerExitCode::WorkerConfigMissing,
                2,
                "WORKER_CONFIG_MISSING",
            ),
            (WorkerExitCode::DeploymentProblem, 3, "DEPLOYMENT_PROBLEM"),
            (WorkerExitCode::TransientError, 4, "TRANSIENT_ERROR"),
            (
                WorkerExitCode::SelfStoppedByLiveness,
                5,
                "SELF_STOPPED_BY_LIVENESS",
            ),
        ];
        for (variant, expected_code, expected_label) in pairs {
            assert_eq!(variant.code(), expected_code);
            assert_eq!(variant.as_str(), expected_label);
            assert_eq!(WorkerExitCode::from_code(expected_code), Some(variant));
        }
        assert_eq!(WorkerExitCode::from_code(7), None);
        assert_eq!(WorkerExitCode::from_code(99), None);
    }

    #[test]
    fn a_clean_stop_maps_to_exit_code_0() {
        assert_eq!(
            run_end_of(Ok(WorkerRunCompleted::Stopped), RunPhase::Serving).exit(),
            WorkerExitCode::Stopped
        );
    }

    #[test]
    fn a_self_stopped_worker_maps_to_exit_code_5() {
        let liveness_stop = run_end_of(
            Err(WorkerError::SelfStopped {
                reason: "beat silence elapsed".to_owned(),
                exit_code: SELF_STOPPED_BY_LIVENESS_EXIT_CODE,
            }),
            RunPhase::Serving,
        );
        assert_eq!(liveness_stop.exit(), WorkerExitCode::SelfStoppedByLiveness);
        assert_eq!(liveness_stop.exit().code(), 5);
    }

    #[test]
    fn boot_causes_map_to_closed_exit_codes() {
        let cases = [
            (
                WorkerError::Config("bad profile".to_owned()),
                WorkerBootCause::ConfigRefused,
                WorkerExitCode::ConfigInvalid,
            ),
            (
                WorkerError::LivenessTiming(LivenessTimingError::ZeroBeatInterval),
                WorkerBootCause::ConfigRefused,
                WorkerExitCode::ConfigInvalid,
            ),
            (
                WorkerError::StartTimedOut {
                    bound: std::time::Duration::from_secs(30),
                },
                WorkerBootCause::StartTimedOut,
                WorkerExitCode::TransientError,
            ),
            (
                WorkerError::CoverageGateBusy {
                    waited: std::time::Duration::from_secs(2),
                    attempts: 3,
                },
                WorkerBootCause::DatabaseUnavailable,
                WorkerExitCode::TransientError,
            ),
            (
                WorkerError::Registration(RegistrationError::ClusterCapWithPrefetch),
                WorkerBootCause::RegistrationRefused,
                WorkerExitCode::DeploymentProblem,
            ),
            (
                WorkerError::Registration(RegistrationError::Statement(
                    perennial_core_db::db::StatementFailure::NotSent {
                        statement: "registry transaction",
                        cause: perennial_core_db::db::NotSentCause::ConnectionClosed,
                    },
                )),
                WorkerBootCause::DatabaseUnavailable,
                WorkerExitCode::TransientError,
            ),
            // A statement of the registration whose failure does not clear: before, every
            // statement failure of the registration was retryable, and this ended with exit 4.
            (
                WorkerError::Registration(RegistrationError::Statement(
                    perennial_core_db::db::StatementFailure::NotSent {
                        statement: "registry transaction",
                        cause: perennial_core_db::db::NotSentCause::Checkout(
                            perennial_core_db::db::CheckoutFailure::PoolClosed {
                                role: perennial_core_db::db::PoolRole::Main,
                            },
                        ),
                    },
                )),
                WorkerBootCause::DatabaseRefused,
                WorkerExitCode::DeploymentProblem,
            ),
            (
                WorkerError::ChildHookFailed,
                WorkerBootCause::ChildHookFailed,
                WorkerExitCode::DeploymentProblem,
            ),
        ];
        for (error, expected_cause, expected_exit) in cases {
            let end = run_end_of(Err(error), RunPhase::Starting);
            match &end {
                WorkerRunEnd::BootFailed { cause, .. } => assert_eq!(*cause, expected_cause),
                other => panic!("expected BootFailed, got {other:?}"),
            }
            assert_eq!(end.exit(), expected_exit);
        }
    }

    #[test]
    fn an_error_of_the_claim_loop_after_the_start_is_a_claim_failure() {
        let error = WorkerError::Config("a claim setting".to_owned());
        let message = error.to_string();
        assert_eq!(
            run_end_of(Err(error), RunPhase::Serving),
            WorkerRunEnd::Failed {
                cause: WorkerFailCause::ClaimFailed,
                message,
            }
        );
    }

    #[test]
    fn every_boot_and_fail_wire_value_is_distinct_screaming_snake_case() {
        let boot = [
            WorkerBootCause::WorkerConfigMissing,
            WorkerBootCause::ConfigRefused,
            WorkerBootCause::SchemaRefused,
            WorkerBootCause::ClientFamilyRefused,
            WorkerBootCause::StatementPooledUrl,
            WorkerBootCause::SessionNotCapable,
            WorkerBootCause::StartTimedOut,
            WorkerBootCause::DatabaseUnavailable,
            WorkerBootCause::DatabaseRefused,
            WorkerBootCause::RegistrationRefused,
            WorkerBootCause::BootAttemptsExhausted,
            WorkerBootCause::ChildHookFailed,
            WorkerBootCause::BaselineOverLimit,
            WorkerBootCause::PlacementRefused,
            WorkerBootCause::SpawnerStartFailed,
            WorkerBootCause::ListenerRefused,
        ]
        .map(WorkerBootCause::as_str);
        let unique_boot: std::collections::BTreeSet<&str> = boot.iter().copied().collect();
        assert_eq!(unique_boot.len(), boot.len());
        for value in boot {
            assert!(!value.is_empty());
            assert!(
                value.chars().all(|c| c.is_ascii_uppercase() || c == '_'),
                "{value}"
            );
        }

        let fail = [
            WorkerFailCause::ServiceLoopDied,
            WorkerFailCause::SelfStoppedByLiveness,
            WorkerFailCause::PoolFailed,
            WorkerFailCause::BaselineOverLimit,
            WorkerFailCause::ClaimFailed,
        ]
        .map(WorkerFailCause::as_str);
        let unique_fail: std::collections::BTreeSet<&str> = fail.iter().copied().collect();
        assert_eq!(unique_fail.len(), fail.len());
        for value in fail {
            assert!(!value.is_empty());
            assert!(
                value.chars().all(|c| c.is_ascii_uppercase() || c == '_'),
                "{value}"
            );
        }
    }
}
#[cfg(test)]
mod check_number_tests;
