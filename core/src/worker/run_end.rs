//! Closed worker exit codes and run-end classification.
//!
//! Public worker CLI exit codes:
//! - `0` (`STOPPED`): clean shutdown after operator drain or signal.
//! - `1` (`CONFIG_INVALID`): invalid configuration or liveness timing.
//! - `2` (`WORKER_CONFIG_MISSING`): worker started without a configured profile/role.
//! - `3` (`DEPLOYMENT_PROBLEM`): schema, client family, registration, child pool,
//!   or service-loop failure.
//! - `4` (`DATABASE_UNREACHABLE`): database connectivity or start timeout exhausted.
//! - `5` (`SELF_STOPPED_BY_LIVENESS`): monotonic liveness watchdog self-stop or
//!   reaper death declaration.
//! - `82` (`RELEASE_LINE_SUPERSEDED`): database release line advanced past this build.

use crate::broker::release_line::{ReleaseLine, ReleaseLineRefusal};
use crate::broker::{BrokerError, SessionCheckFailure};
use crate::worker::error::WorkerError;
use crate::worker::liveness::{
    RELEASE_LINE_SUPERSEDED_EXIT_CODE, SELF_STOPPED_BY_LIVENESS_EXIT_CODE,
};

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
    /// Database unreachable or start retry budget exhausted (`4`).
    DatabaseUnreachable = 4,
    /// Fail-closed self-stop triggered by worker liveness watchdog (`5`).
    SelfStoppedByLiveness = SELF_STOPPED_BY_LIVENESS_EXIT_CODE,
    /// Release line advanced past this worker build (`82`).
    Superseded = RELEASE_LINE_SUPERSEDED_EXIT_CODE,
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
            Self::DatabaseUnreachable => "DATABASE_UNREACHABLE",
            Self::SelfStoppedByLiveness => "SELF_STOPPED_BY_LIVENESS",
            Self::Superseded => "RELEASE_LINE_SUPERSEDED",
        }
    }

    /// Decodes a numeric OS exit code back to [`WorkerExitCode`]. Pure.
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Stopped),
            1 => Some(Self::ConfigInvalid),
            2 => Some(Self::WorkerConfigMissing),
            3 => Some(Self::DeploymentProblem),
            4 => Some(Self::DatabaseUnreachable),
            SELF_STOPPED_BY_LIVENESS_EXIT_CODE => Some(Self::SelfStoppedByLiveness),
            RELEASE_LINE_SUPERSEDED_EXIT_CODE => Some(Self::Superseded),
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
    /// An `on_child_start` hook failed in a child.
    ChildHookFailed,
    /// The preload parent refused or failed to start.
    PreloadRefused,
    /// A child's memory baseline is at or above its memory limit.
    BaselineOverLimit,
    /// CPU placement could not be planned or applied.
    PlacementRefused,
    /// The child spawner or liveness OS thread failed to start.
    SpawnerStartFailed,
    /// The notification listener refused a subscription.
    ListenerRefused,
    /// The database is at a release line newer than this build (`82`).
    ReleaseLineNewer,
    /// An advance away from this build's release line is running (`82`).
    ReleaseLineSuperseded,
    /// The database has not yet advanced to admit this build's release line.
    ReleaseLineNotYetAdvanced,
    /// A recorded release-line migration failure blocks boot until repaired.
    ReleaseLineMigrationFailed,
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
            Self::PreloadRefused => "PRELOAD_REFUSED",
            Self::BaselineOverLimit => "BASELINE_OVER_LIMIT",
            Self::PlacementRefused => "PLACEMENT_REFUSED",
            Self::SpawnerStartFailed => "SPAWNER_START_FAILED",
            Self::ListenerRefused => "LISTENER_REFUSED",
            Self::ReleaseLineNewer => "RELEASE_LINE_NEWER",
            Self::ReleaseLineSuperseded => "RELEASE_LINE_SUPERSEDED",
            Self::ReleaseLineNotYetAdvanced => "RELEASE_LINE_NOT_YET_ADVANCED",
            Self::ReleaseLineMigrationFailed => "RELEASE_LINE_MIGRATION_FAILED",
        }
    }

    /// Process exit code for a boot failure with this cause. Pure.
    pub const fn exit(self) -> WorkerExitCode {
        match self {
            Self::ConfigRefused => WorkerExitCode::ConfigInvalid,
            Self::WorkerConfigMissing => WorkerExitCode::WorkerConfigMissing,
            Self::StartTimedOut | Self::DatabaseUnavailable => WorkerExitCode::DatabaseUnreachable,
            Self::ReleaseLineNewer | Self::ReleaseLineSuperseded => WorkerExitCode::Superseded,
            Self::SchemaRefused
            | Self::ClientFamilyRefused
            | Self::StatementPooledUrl
            | Self::SessionNotCapable
            | Self::DatabaseRefused
            | Self::RegistrationRefused
            | Self::BootAttemptsExhausted
            | Self::ChildHookFailed
            | Self::PreloadRefused
            | Self::BaselineOverLimit
            | Self::PlacementRefused
            | Self::SpawnerStartFailed
            | Self::ListenerRefused
            | Self::ReleaseLineNotYetAdvanced
            | Self::ReleaseLineMigrationFailed => WorkerExitCode::DeploymentProblem,
        }
    }
}

/// Why a running worker was superseded by a release-line advance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupersededReason {
    /// An advance away from the worker's line was requested and the worker drained cleanly.
    AdvanceRequested,
    /// The database moved past the worker's line while it was running.
    AdvancedWhileRunning,
}

impl SupersededReason {
    /// Wire label at the client boundary.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AdvanceRequested => "ADVANCE_REQUESTED",
            Self::AdvancedWhileRunning => "ADVANCED_WHILE_RUNNING",
        }
    }
}

/// How a worker run that returned `Ok` completed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRunCompleted {
    /// Clean stop (signal or operator `drain_requested_at`).
    Stopped,
    /// Release line advanced past this worker build.
    Superseded {
        to_line: ReleaseLine,
        reason: SupersededReason,
    },
}

/// Why a worker that had already started serving stopped with an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerFailCause {
    /// A service loop ended without a shutdown request.
    ServiceLoopDied,
    /// Monotonic liveness watchdog stopped the worker (beat silence, host suspend,
    /// or reaper death declaration).
    SelfStoppedByLiveness,
    /// Release line advanced past this worker while serving.
    ReleaseLineSuperseded,
    /// No replacement child can start.
    PoolFailed,
    /// A replacement child's memory baseline exceeded its limit.
    BaselineOverLimit,
    /// The claim loop encountered a fatal error.
    ClaimFailed,
    /// The release line moved back to a stage that no longer admits this build.
    ReleaseLineNotYetAdvanced,
    /// The stored release line recorded a migration failure.
    ReleaseLineMigrationFailed,
}

impl WorkerFailCause {
    /// Wire label at the client boundary.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ServiceLoopDied => "SERVICE_LOOP_DIED",
            Self::SelfStoppedByLiveness => "SELF_STOPPED_BY_LIVENESS",
            Self::ReleaseLineSuperseded => "RELEASE_LINE_SUPERSEDED",
            Self::PoolFailed => "POOL_FAILED",
            Self::BaselineOverLimit => "BASELINE_OVER_LIMIT",
            Self::ClaimFailed => "CLAIM_FAILED",
            Self::ReleaseLineNotYetAdvanced => "RELEASE_LINE_NOT_YET_ADVANCED",
            Self::ReleaseLineMigrationFailed => "RELEASE_LINE_MIGRATION_FAILED",
        }
    }

    /// Process exit code for a serving-phase failure. Pure.
    pub const fn exit(self) -> WorkerExitCode {
        match self {
            Self::SelfStoppedByLiveness => WorkerExitCode::SelfStoppedByLiveness,
            Self::ReleaseLineSuperseded => WorkerExitCode::Superseded,
            Self::ServiceLoopDied
            | Self::PoolFailed
            | Self::BaselineOverLimit
            | Self::ClaimFailed
            | Self::ReleaseLineNotYetAdvanced
            | Self::ReleaseLineMigrationFailed => WorkerExitCode::DeploymentProblem,
        }
    }
}

/// Closed summary of how a worker run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerRunEnd {
    /// Clean shutdown (`0`).
    Stopped,
    /// Release line superseded this build (`82`).
    Superseded {
        to_line: ReleaseLine,
        reason: SupersededReason,
    },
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
            Self::Superseded { .. } => WorkerExitCode::Superseded,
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
        Ok(WorkerRunCompleted::Superseded { to_line, reason }) => {
            return WorkerRunEnd::Superseded { to_line, reason };
        }
        Err(error) => error,
    };
    let message = error.to_string();
    let fail_cause = match (&error, phase) {
        (WorkerError::ServiceLoopDied { .. }, _) => Some(WorkerFailCause::ServiceLoopDied),
        (WorkerError::SelfStopped { exit_code, .. }, _) => {
            if *exit_code == RELEASE_LINE_SUPERSEDED_EXIT_CODE {
                Some(WorkerFailCause::ReleaseLineSuperseded)
            } else {
                Some(WorkerFailCause::SelfStoppedByLiveness)
            }
        }
        (WorkerError::PoolFailed(_), _) => Some(WorkerFailCause::PoolFailed),
        (WorkerError::BaselineOverLimit(_), _) => Some(WorkerFailCause::BaselineOverLimit),
        (
            WorkerError::Broker(BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                ..
            })),
            RunPhase::Serving,
        ) => Some(WorkerFailCause::ReleaseLineNotYetAdvanced),
        (WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(_)), RunPhase::Serving) => {
            Some(WorkerFailCause::ReleaseLineMigrationFailed)
        }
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
        WorkerError::Broker(BrokerError::ReleaseLine(refusal)) => line_check_cause(refusal),
        WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(_)) => {
            WorkerBootCause::ReleaseLineMigrationFailed
        }
        WorkerError::Broker(
            BrokerError::ClientFamilyMismatch { .. } | BrokerError::UnknownStoredFamily(_),
        ) => WorkerBootCause::ClientFamilyRefused,
        WorkerError::Broker(_)
        | WorkerError::History(_)
        | WorkerError::Beat(_)
        | WorkerError::WorkerState(_) => match error.is_retryable() {
            true => WorkerBootCause::DatabaseUnavailable,
            false => WorkerBootCause::DatabaseRefused,
        },
        WorkerError::Registration(_) => match error.is_retryable() {
            true => WorkerBootCause::DatabaseUnavailable,
            false => WorkerBootCause::RegistrationRefused,
        },
        WorkerError::Config(_)
        | WorkerError::LivenessTiming(_)
        | WorkerError::OutageTolerance(_) => WorkerBootCause::ConfigRefused,
        WorkerError::StartTimedOut { .. } => WorkerBootCause::StartTimedOut,
        WorkerError::CoverageGateBusy { .. } => WorkerBootCause::DatabaseUnavailable,
        WorkerError::PlacementRefused(_) => WorkerBootCause::PlacementRefused,
        WorkerError::SpawnerStart(_) | WorkerError::LivenessThreadStart(_) => {
            WorkerBootCause::SpawnerStartFailed
        }
        WorkerError::PreloadRefused { .. } => WorkerBootCause::PreloadRefused,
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

fn line_check_cause(refusal: &ReleaseLineRefusal) -> WorkerBootCause {
    match refusal {
        ReleaseLineRefusal::Newer { .. } => WorkerBootCause::ReleaseLineNewer,
        ReleaseLineRefusal::Superseded { .. } => WorkerBootCause::ReleaseLineSuperseded,
        ReleaseLineRefusal::NotYetAdvanced { .. } => WorkerBootCause::ReleaseLineNotYetAdvanced,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::registries::RegistrationError;
    use crate::broker::release_line::{
        LineStage, ReleaseLineMigrationFailed, StoredLine, RELEASE_LINE,
    };
    use crate::worker::liveness::LivenessTimingError;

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
            (
                WorkerExitCode::DatabaseUnreachable,
                4,
                "DATABASE_UNREACHABLE",
            ),
            (
                WorkerExitCode::SelfStoppedByLiveness,
                5,
                "SELF_STOPPED_BY_LIVENESS",
            ),
            (WorkerExitCode::Superseded, 82, "RELEASE_LINE_SUPERSEDED"),
        ];
        for (variant, expected_code, expected_label) in pairs {
            assert_eq!(variant.code(), expected_code);
            assert_eq!(variant.as_str(), expected_label);
            assert_eq!(WorkerExitCode::from_code(expected_code), Some(variant));
        }
        assert_eq!(WorkerExitCode::from_code(99), None);
    }

    #[test]
    fn clean_stop_and_superseded_runs_map_to_expected_exit_codes() {
        assert_eq!(
            run_end_of(Ok(WorkerRunCompleted::Stopped), RunPhase::Serving).exit(),
            WorkerExitCode::Stopped
        );
        let superseded = run_end_of(
            Ok(WorkerRunCompleted::Superseded {
                to_line: RELEASE_LINE,
                reason: SupersededReason::AdvanceRequested,
            }),
            RunPhase::Serving,
        );
        assert_eq!(superseded.exit(), WorkerExitCode::Superseded);
        assert_eq!(superseded.exit().code(), 82);
    }

    #[test]
    fn self_stopped_worker_maps_to_exit_code_5_or_82() {
        let liveness_stop = run_end_of(
            Err(WorkerError::SelfStopped {
                reason: "beat silence elapsed".to_owned(),
                exit_code: SELF_STOPPED_BY_LIVENESS_EXIT_CODE,
            }),
            RunPhase::Serving,
        );
        assert_eq!(liveness_stop.exit(), WorkerExitCode::SelfStoppedByLiveness);
        assert_eq!(liveness_stop.exit().code(), 5);

        let line_stop = run_end_of(
            Err(WorkerError::SelfStopped {
                reason: "release line advanced".to_owned(),
                exit_code: RELEASE_LINE_SUPERSEDED_EXIT_CODE,
            }),
            RunPhase::Serving,
        );
        assert_eq!(line_stop.exit(), WorkerExitCode::Superseded);
        assert_eq!(line_stop.exit().code(), 82);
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
                WorkerExitCode::DatabaseUnreachable,
            ),
            (
                WorkerError::CoverageGateBusy {
                    waited: std::time::Duration::from_secs(2),
                    attempts: 3,
                },
                WorkerBootCause::DatabaseUnavailable,
                WorkerExitCode::DatabaseUnreachable,
            ),
            (
                WorkerError::Registration(RegistrationError::ClusterCapWithPrefetch),
                WorkerBootCause::RegistrationRefused,
                WorkerExitCode::DeploymentProblem,
            ),
            (
                WorkerError::Registration(RegistrationError::Database(
                    "connection lost".to_owned(),
                )),
                WorkerBootCause::DatabaseUnavailable,
                WorkerExitCode::DatabaseUnreachable,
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
    fn release_line_refusals_and_migration_failures_map_accurately() {
        let newer = ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1)
            .expect("the line after this build's line is valid");
        let older = ReleaseLine::from_stored(RELEASE_LINE.as_sql() - 1)
            .expect("the line before this build's line is valid");

        let newer_end = run_end_of(
            Err(WorkerError::Broker(BrokerError::ReleaseLine(
                ReleaseLineRefusal::Newer {
                    stored: LineStage::Settled { line: newer },
                    own_line: RELEASE_LINE,
                },
            ))),
            RunPhase::Starting,
        );
        assert_eq!(newer_end.exit(), WorkerExitCode::Superseded);

        let not_advanced_end = run_end_of(
            Err(WorkerError::Broker(BrokerError::ReleaseLine(
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::SchemaBeforeLine,
                    own_line: RELEASE_LINE,
                },
            ))),
            RunPhase::Starting,
        );
        assert_eq!(not_advanced_end.exit(), WorkerExitCode::DeploymentProblem);

        let migration_failed = WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(
            Box::new(ReleaseLineMigrationFailed {
                from: older,
                to: RELEASE_LINE,
                own_line: RELEASE_LINE,
                version: 1031,
                sqlstate: crate::SqlStateCode::parse("23505").expect("valid SQLSTATE"),
                failure: "duplicate key value".to_owned(),
                failed_at: chrono::DateTime::UNIX_EPOCH,
            }),
        ));
        let failed_end = run_end_of(Err(migration_failed), RunPhase::Serving);
        assert_eq!(failed_end.exit(), WorkerExitCode::DeploymentProblem);
    }
}
