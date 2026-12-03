//! How a worker run ended, as a closed set for a client: the stop, the end
//! of a worker whose release line an advance superseded, a failed start, or
//! a failure after the start. The exit contract of `horsies worker` in each
//! client: 0 on an operator stop; [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`]
//! ("superseded; restart with backoff") for [`WorkerRunEnd::Superseded`] and for
//! the boot causes [`WorkerBootCause::ReleaseLineNewer`] and
//! [`WorkerBootCause::ReleaseLineSuperseded`] ([`WorkerBootCause::exit`]);
//! 1 for every other end.
//!
//! [`WorkerError`] carries database errors and free text; a client needs
//! only the closed cause and the message to choose its exit code and its
//! log line. [`run_end_of`] maps every error to one cause. The message is
//! the error's text, with its subject and cause.

use std::cmp::Ordering;

use crate::broker::release_line::{LineStage, ReleaseLine, ReleaseLineRefusal};
use crate::broker::{BrokerError, SessionCheckFailure};
use crate::worker::error::WorkerError;
use crate::worker::executor::slots::ChildrenStartFailed;
use crate::worker::liveness::{
    LivenessLineRefusal, LivenessStartError, RELEASE_LINE_SUPERSEDED_EXIT_CODE,
};

/// The exit code of a run end that is neither an operator stop nor a
/// superseded line: Python's 1.
const RUN_FAILED_EXIT_CODE: i32 = 1;

/// The exit code of an operator stop.
const STOPPED_EXIT_CODE: i32 = 0;

/// Where the run was when it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunPhase {
    /// Before the claim loop: the children, the database start, the
    /// listener and the service loops.
    Starting,
    /// The worker was ready and claimed.
    Serving,
}

/// Why the start of a worker failed. The worker claimed nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerBootCause {
    /// The schema step refused the database's schema.
    SchemaRefused,
    /// The database belongs to the other client family, records none, or its
    /// family row holds a value that is not a client family (corrupt stored
    /// data).
    ClientFamilyRefused,
    /// The session URL does not keep a transaction (PgBouncer statement
    /// pooling).
    StatementPooledUrl,
    /// The session URL does not keep session state (LISTEN gets no NOTIFY).
    SessionNotCapable,
    /// A check of the database start that runs no DDL did not end within
    /// its bound, and no retry was left.
    StartTimedOut,
    /// A database error that can clear, the partition coverage gate held by
    /// another process, or a heartbeat leaf locked by another session, after
    /// the last retry of the start.
    DatabaseUnavailable,
    /// A database error that does not clear on a retry.
    DatabaseRefused,
    /// No child of the profile could start: the boot attempts of a slot ran
    /// out, or a slot repeated its defects.
    BootAttemptsExhausted,
    /// An `on_child_start` hook failed in a child.
    ChildHookFailed,
    /// The preload process of an `app` preload profile refused or did not
    /// start.
    PreloadRefused,
    /// A first child's memory baseline is at or above its limit.
    BaselineOverLimit,
    /// The CPU placement of the profile cannot be planned or applied.
    PlacementRefused,
    /// The spawner thread of the children did not start.
    SpawnerStartFailed,
    /// The core refused a setting of the worker (for example the partition
    /// coverage of the retention section, or the runner heartbeat pool).
    ConfigRefused,
    /// The listener refused a claim wake or ping subscription.
    ListenerRefused,
    /// The database is at a release line above this build's line: a build
    /// of the database's line replaces this one. Exit
    /// [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
    ReleaseLineNewer,
    /// An advance away from this build's release line runs (its workers
    /// drain, or its migrations run): a build of the target line replaces
    /// this one. Exit [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
    ReleaseLineSuperseded,
    /// The database does not admit this build's release line yet (no line,
    /// an older line, or an advance to it that has not settled): run
    /// `horsies upgrade` with this build. Exit 1: the same build starts after
    /// the advance settles.
    ReleaseLineNotYetAdvanced,
    /// The stored release line migrates and records a migration of the
    /// advance that failed for good: no worker tries the advance again. Fix
    /// the cause that the message names, then run `horsies upgrade` with a
    /// build of the target line. Exit 1: a restart is refused the same way
    /// until that run settles the advance.
    ReleaseLineMigrationFailed,
}

/// What a supervisor does after a run end: the exit code of `horsies
/// worker`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerExit {
    /// An operator stop: exit 0.
    Stopped,
    /// The release line moved past this build: exit
    /// [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`], "superseded; restart with
    /// backoff". A restart of the same build is refused while the advance
    /// runs, and starts again once the request is withdrawn.
    Superseded,
    /// Any other end: exit 1.
    Failed,
}

impl WorkerExit {
    /// The process exit code. Pure.
    pub const fn code(self) -> i32 {
        match self {
            Self::Stopped => STOPPED_EXIT_CODE,
            Self::Superseded => RELEASE_LINE_SUPERSEDED_EXIT_CODE,
            Self::Failed => RUN_FAILED_EXIT_CODE,
        }
    }
}

impl WorkerBootCause {
    /// The wire value at the client boundary.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SchemaRefused => "SCHEMA_REFUSED",
            Self::ClientFamilyRefused => "CLIENT_FAMILY_REFUSED",
            Self::StatementPooledUrl => "STATEMENT_POOLED_URL",
            Self::SessionNotCapable => "SESSION_NOT_CAPABLE",
            Self::StartTimedOut => "START_TIMED_OUT",
            Self::DatabaseUnavailable => "DATABASE_UNAVAILABLE",
            Self::DatabaseRefused => "DATABASE_REFUSED",
            Self::BootAttemptsExhausted => "BOOT_ATTEMPTS_EXHAUSTED",
            Self::ChildHookFailed => "CHILD_HOOK_FAILED",
            Self::PreloadRefused => "PRELOAD_REFUSED",
            Self::BaselineOverLimit => "BASELINE_OVER_LIMIT",
            Self::PlacementRefused => "PLACEMENT_REFUSED",
            Self::SpawnerStartFailed => "SPAWNER_START_FAILED",
            Self::ConfigRefused => "CONFIG_REFUSED",
            Self::ListenerRefused => "LISTENER_REFUSED",
            Self::ReleaseLineNewer => "RELEASE_LINE_NEWER",
            Self::ReleaseLineSuperseded => "RELEASE_LINE_SUPERSEDED",
            Self::ReleaseLineNotYetAdvanced => "RELEASE_LINE_NOT_YET_ADVANCED",
            Self::ReleaseLineMigrationFailed => "RELEASE_LINE_MIGRATION_FAILED",
        }
    }

    /// The exit of a start that failed with this cause: a release line that
    /// moved past this build supersedes it; every other cause fails. Pure.
    pub const fn exit(self) -> WorkerExit {
        match self {
            Self::ReleaseLineNewer | Self::ReleaseLineSuperseded => WorkerExit::Superseded,
            Self::SchemaRefused
            | Self::ClientFamilyRefused
            | Self::StatementPooledUrl
            | Self::SessionNotCapable
            | Self::StartTimedOut
            | Self::DatabaseUnavailable
            | Self::DatabaseRefused
            | Self::BootAttemptsExhausted
            | Self::ChildHookFailed
            | Self::PreloadRefused
            | Self::BaselineOverLimit
            | Self::PlacementRefused
            | Self::SpawnerStartFailed
            | Self::ConfigRefused
            | Self::ListenerRefused
            | Self::ReleaseLineNotYetAdvanced
            | Self::ReleaseLineMigrationFailed => WorkerExit::Failed,
        }
    }
}

/// Why a running worker was superseded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupersededReason {
    /// An advance from the worker's line was requested: the worker stopped
    /// claiming, drained, and ended its liveness row after a clean stop.
    AdvanceRequested,
    /// The database moved past the worker's line while it ran: it missed the
    /// advance request. The watchdog of the liveness lock ends such a worker
    /// at once with [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`] and no drain; a run
    /// returns this reason when its stop ended before the watchdog acted.
    AdvancedWhileRunning,
}

impl SupersededReason {
    /// The wire value at the client boundary.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AdvanceRequested => "ADVANCE_REQUESTED",
            Self::AdvancedWhileRunning => "ADVANCED_WHILE_RUNNING",
        }
    }
}

/// How a worker run that returned no error ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRunCompleted {
    /// The run ended at a stop request (or a failed start hook in a
    /// replacement child).
    Stopped,
    /// An advance to the release line `to_line` superseded the worker's
    /// line: the worker stopped for it. A build of `to_line` replaces it.
    Superseded {
        to_line: ReleaseLine,
        reason: SupersededReason,
    },
}

/// Why a worker that was ready stopped. Its running tasks drained first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerFailCause {
    /// A service loop ended with no stop request.
    ServiceLoopDied,
    /// The runner heartbeats failed closed.
    RunnerHeartbeatLost,
    /// No replacement child can start.
    PoolFailed,
    /// The first child of a kind that was down at the start has a memory
    /// baseline at or above its limit.
    BaselineOverLimit,
    /// The claim loop met an error that ends the worker.
    ClaimFailed,
    /// The line watch read a stored line that does not admit the worker's
    /// line (a line that moved back: a restore of an older backup, or a hand
    /// edit of the line row). The worker stopped claiming and drained. A
    /// restart is refused the same way until the line admits it again.
    ReleaseLineNotYetAdvanced,
    /// The line watch read a stored line that does not admit the worker's
    /// line while the advance to it migrates, and the line records a
    /// migration of that advance that failed for good. The worker stopped
    /// claiming and drained. A restart is refused the same way until an
    /// operator fixes the cause and runs `horsies upgrade` again.
    ReleaseLineMigrationFailed,
}

impl WorkerFailCause {
    /// The wire value at the client boundary.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ServiceLoopDied => "SERVICE_LOOP_DIED",
            Self::RunnerHeartbeatLost => "RUNNER_HEARTBEAT_LOST",
            Self::PoolFailed => "POOL_FAILED",
            Self::BaselineOverLimit => "BASELINE_OVER_LIMIT",
            Self::ClaimFailed => "CLAIM_FAILED",
            Self::ReleaseLineNotYetAdvanced => "RELEASE_LINE_NOT_YET_ADVANCED",
            Self::ReleaseLineMigrationFailed => "RELEASE_LINE_MIGRATION_FAILED",
        }
    }
}

/// How a worker run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerRunEnd {
    /// The run ended at a stop request (or a failed start hook in a
    /// replacement child, which stops the worker gracefully).
    Stopped,
    /// An advance to the release line `to_line` superseded the worker's
    /// line: the worker stopped. "Superseded; restart with backoff": a build
    /// of `to_line` replaces it, and a restart of this build starts again
    /// only when the request is withdrawn.
    Superseded {
        to_line: ReleaseLine,
        reason: SupersededReason,
    },
    /// The start failed; `message` is the error with its subject and cause.
    BootFailed {
        cause: WorkerBootCause,
        message: String,
    },
    /// The worker was ready, then failed; `message` as above.
    Failed {
        cause: WorkerFailCause,
        message: String,
    },
}

impl WorkerRunEnd {
    /// The exit of `horsies worker` for this end. Pure.
    pub const fn exit(&self) -> WorkerExit {
        match self {
            Self::Stopped => WorkerExit::Stopped,
            Self::Superseded { .. } => WorkerExit::Superseded,
            Self::BootFailed { cause, .. } => cause.exit(),
            Self::Failed { .. } => WorkerExit::Failed,
        }
    }
}

/// The end of a run that returned `result` in `phase`. Pure.
pub fn run_end_of(
    result: Result<WorkerRunCompleted, WorkerError>,
    phase: RunPhase,
) -> WorkerRunEnd {
    let error = match result {
        Ok(WorkerRunCompleted::Stopped) => return WorkerRunEnd::Stopped,
        Ok(WorkerRunCompleted::Superseded { to_line, reason }) => {
            return WorkerRunEnd::Superseded { to_line, reason }
        }
        Err(error) => error,
    };
    let message = error.to_string();
    let fail_cause = match (&error, phase) {
        (WorkerError::ServiceLoopDied { .. }, _) => Some(WorkerFailCause::ServiceLoopDied),
        (WorkerError::RunnerHeartbeatLost { .. }, _) => Some(WorkerFailCause::RunnerHeartbeatLost),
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

/// The cause of an error of the start. Pure.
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
        WorkerError::Broker(_) | WorkerError::History(_) => match error.is_retryable() {
            true => WorkerBootCause::DatabaseUnavailable,
            false => WorkerBootCause::DatabaseRefused,
        },
        WorkerError::Config(_) | WorkerError::OutageTolerance(_) => WorkerBootCause::ConfigRefused,
        WorkerError::StartTimedOut { .. } => WorkerBootCause::StartTimedOut,
        WorkerError::CoverageGateBusy { .. } | WorkerError::HeartbeatLeafBusy { .. } => {
            WorkerBootCause::DatabaseUnavailable
        }
        WorkerError::PlacementRefused(_) => WorkerBootCause::PlacementRefused,
        WorkerError::SpawnerStart(_) => WorkerBootCause::SpawnerStartFailed,
        WorkerError::PreloadRefused { .. } => WorkerBootCause::PreloadRefused,
        WorkerError::ChildHookFailed => WorkerBootCause::ChildHookFailed,
        WorkerError::ChildrenStartFailed(ChildrenStartFailed::Pool(_)) => {
            WorkerBootCause::BootAttemptsExhausted
        }
        WorkerError::ChildrenStartFailed(ChildrenStartFailed::WorkerNotPlaced(_)) => {
            WorkerBootCause::PlacementRefused
        }
        WorkerError::ChildrenStartFailed(ChildrenStartFailed::BaselineOverLimit(_))
        | WorkerError::BaselineOverLimit(_) => WorkerBootCause::BaselineOverLimit,
        WorkerError::SessionCheck(SessionCheckFailure::NotCapable { .. }) => {
            WorkerBootCause::SessionNotCapable
        }
        WorkerError::SessionCheck(failure) => match failure.is_retryable() {
            true => WorkerBootCause::DatabaseUnavailable,
            false => WorkerBootCause::StatementPooledUrl,
        },
        WorkerError::Listener(_) => WorkerBootCause::ListenerRefused,
        WorkerError::LivenessLock(LivenessStartError::Lock(_)) => match error.is_retryable() {
            true => WorkerBootCause::DatabaseUnavailable,
            false => WorkerBootCause::DatabaseRefused,
        },
        WorkerError::LivenessLock(
            LivenessStartError::Plan(_) | LivenessStartError::WatchThread(_),
        ) => WorkerBootCause::ConfigRefused,
        // The line changed between the check of the first operation and the
        // take of the liveness lock.
        WorkerError::LivenessLock(LivenessStartError::ReleaseLine(refusal)) => {
            liveness_take_cause(refusal)
        }
        // `run_end_of` maps these before it asks for a boot cause.
        WorkerError::ServiceLoopDied { .. }
        | WorkerError::RunnerHeartbeatLost { .. }
        | WorkerError::PoolFailed(_) => {
            unreachable!("a failure after the start is not a boot cause: {error}")
        }
    }
}

/// The boot cause of a refusal of the check at the first operation. Pure.
fn line_check_cause(refusal: &ReleaseLineRefusal) -> WorkerBootCause {
    match refusal {
        ReleaseLineRefusal::Newer { .. } => WorkerBootCause::ReleaseLineNewer,
        ReleaseLineRefusal::Superseded { .. } => WorkerBootCause::ReleaseLineSuperseded,
        ReleaseLineRefusal::NotYetAdvanced { .. } => WorkerBootCause::ReleaseLineNotYetAdvanced,
    }
}

/// The boot cause of a take of the liveness lock that the line refused, by
/// the stage it read, as the check at the first operation names the same
/// stage: an advance from the worker's own line supersedes it; a line above
/// it is newer; the take's own "not yet advanced" stays so. Pure.
fn liveness_take_cause(refusal: &LivenessLineRefusal) -> WorkerBootCause {
    match refusal {
        LivenessLineRefusal::NotYetAdvanced { .. } => WorkerBootCause::ReleaseLineNotYetAdvanced,
        LivenessLineRefusal::Superseded {
            own_line: own,
            stored,
        } => match stored {
            LineStage::AdvanceRequested { from, .. } | LineStage::Migrating { from, .. } => {
                match from.cmp(own) {
                    Ordering::Equal => WorkerBootCause::ReleaseLineSuperseded,
                    Ordering::Greater => WorkerBootCause::ReleaseLineNewer,
                    Ordering::Less => WorkerBootCause::ReleaseLineNotYetAdvanced,
                }
            }
            LineStage::Settled { line } => match line.cmp(own) {
                Ordering::Greater => WorkerBootCause::ReleaseLineNewer,
                Ordering::Equal | Ordering::Less => WorkerBootCause::ReleaseLineNotYetAdvanced,
            },
            LineStage::NotSettled => WorkerBootCause::ReleaseLineNotYetAdvanced,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ended_run_with_no_error_is_a_stop() {
        assert_eq!(
            run_end_of(Ok(WorkerRunCompleted::Stopped), RunPhase::Serving),
            WorkerRunEnd::Stopped
        );
        assert_eq!(
            run_end_of(Ok(WorkerRunCompleted::Stopped), RunPhase::Starting),
            WorkerRunEnd::Stopped
        );
    }

    #[test]
    fn an_error_before_the_claim_loop_is_a_boot_failure_with_its_cause() {
        let cases = [
            (
                WorkerError::StartTimedOut {
                    bound: std::time::Duration::from_secs(30),
                },
                WorkerBootCause::StartTimedOut,
            ),
            (
                WorkerError::CoverageGateBusy {
                    waited: std::time::Duration::from_millis(1_500),
                    attempts: 4,
                },
                WorkerBootCause::DatabaseUnavailable,
            ),
            (
                WorkerError::HeartbeatLeafBusy {
                    leaf_name: "horsies_heartbeats_2026_11_21_04".to_owned(),
                    waited: std::time::Duration::from_millis(1_500),
                    attempts: 4,
                },
                WorkerBootCause::DatabaseUnavailable,
            ),
            (
                WorkerError::ChildHookFailed,
                WorkerBootCause::ChildHookFailed,
            ),
            (
                WorkerError::PreloadRefused {
                    reason: "import failed".to_owned(),
                },
                WorkerBootCause::PreloadRefused,
            ),
            (
                WorkerError::Config("coverage refused".to_owned()),
                WorkerBootCause::ConfigRefused,
            ),
            (
                WorkerError::Broker(BrokerError::UnknownStoredFamily(
                    crate::broker::client_family::UnknownStoredFamily {
                        stored: "GO".to_owned(),
                    },
                )),
                WorkerBootCause::ClientFamilyRefused,
            ),
        ];
        for (error, cause) in cases {
            let message = error.to_string();
            assert_eq!(
                run_end_of(Err(error), RunPhase::Starting),
                WorkerRunEnd::BootFailed { cause, message }
            );
        }
    }

    /// A take that the release line refused at the start is a release
    /// line boot cause, by the stage the take read: an advance from the
    /// worker's line supersedes it (exit 82); a settled line above it is
    /// newer (exit 82); a line below it is not yet advanced (exit 1). Not
    /// retryable: the same build is refused again until the line changes.
    #[test]
    fn a_line_refusal_of_the_liveness_take_is_a_release_line_boot_cause() {
        use crate::broker::release_line::RELEASE_LINE;

        let newer = ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1)
            .expect("the line after this build's line is a line");
        let refusals = [
            (
                LivenessLineRefusal::Superseded {
                    own_line: RELEASE_LINE,
                    stored: LineStage::Settled { line: newer },
                },
                WorkerBootCause::ReleaseLineNewer,
            ),
            (
                LivenessLineRefusal::Superseded {
                    own_line: RELEASE_LINE,
                    stored: LineStage::AdvanceRequested {
                        from: RELEASE_LINE,
                        to: newer,
                    },
                },
                WorkerBootCause::ReleaseLineSuperseded,
            ),
            (
                LivenessLineRefusal::Superseded {
                    own_line: RELEASE_LINE,
                    stored: LineStage::Migrating {
                        from: RELEASE_LINE,
                        to: newer,
                    },
                },
                WorkerBootCause::ReleaseLineSuperseded,
            ),
            (
                LivenessLineRefusal::NotYetAdvanced {
                    own_line: newer,
                    stored: LineStage::Settled { line: RELEASE_LINE },
                },
                WorkerBootCause::ReleaseLineNotYetAdvanced,
            ),
        ];
        for (refusal, cause) in refusals {
            let error = WorkerError::LivenessLock(LivenessStartError::ReleaseLine(refusal));
            assert!(!error.is_retryable(), "{error}");
            let message = error.to_string();
            assert_eq!(
                run_end_of(Err(error), RunPhase::Starting),
                WorkerRunEnd::BootFailed { cause, message }
            );
        }
    }

    /// Each refusal of the release line check at the first operation is
    /// its own boot cause.
    #[test]
    fn each_refusal_of_the_line_check_is_its_own_boot_cause() {
        use crate::broker::release_line::{StoredLine, RELEASE_LINE};

        let newer = ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1)
            .expect("the line after this build's line is a line");
        let cases = [
            (
                ReleaseLineRefusal::Newer {
                    stored: LineStage::Settled { line: newer },
                    own_line: RELEASE_LINE,
                },
                WorkerBootCause::ReleaseLineNewer,
            ),
            (
                ReleaseLineRefusal::Superseded {
                    own_line: RELEASE_LINE,
                    to: newer,
                },
                WorkerBootCause::ReleaseLineSuperseded,
            ),
            (
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::SchemaBeforeLine,
                    own_line: RELEASE_LINE,
                },
                WorkerBootCause::ReleaseLineNotYetAdvanced,
            ),
        ];
        for (refusal, cause) in cases {
            let error = WorkerError::Broker(BrokerError::ReleaseLine(refusal));
            let message = error.to_string();
            assert_eq!(
                run_end_of(Err(error), RunPhase::Starting),
                WorkerRunEnd::BootFailed { cause, message }
            );
        }
    }

    /// A start that met a recorded migration failure of the advance is the
    /// boot cause `RELEASE_LINE_MIGRATION_FAILED`, not a database refusal:
    /// exit 1, not retryable, and the message names the migration, its
    /// SQLSTATE and its text.
    #[test]
    fn a_recorded_migration_failure_at_the_start_is_its_own_boot_cause() {
        use crate::broker::release_line::{ReleaseLineMigrationFailed, RELEASE_LINE};

        let from = ReleaseLine::from_stored(RELEASE_LINE.as_sql() - 1)
            .expect("the line before this build's line is a line");
        let error = WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(Box::new(
            ReleaseLineMigrationFailed {
                from,
                to: RELEASE_LINE,
                own_line: RELEASE_LINE,
                version: 1031,
                sqlstate: crate::SqlStateCode::parse("23505").expect("a SQLSTATE"),
                failure: "duplicate key value".to_owned(),
                failed_at: chrono::DateTime::UNIX_EPOCH,
            },
        )));
        assert!(!error.is_retryable(), "{error}");
        let message = error.to_string();
        assert!(
            message.contains("schema migration 1031")
                && message.contains("SQLSTATE 23505: duplicate key value"),
            "{message}"
        );
        let end = run_end_of(Err(error), RunPhase::Starting);
        assert_eq!(
            end,
            WorkerRunEnd::BootFailed {
                cause: WorkerBootCause::ReleaseLineMigrationFailed,
                message,
            }
        );
        assert_eq!(end.exit().code(), 1);
        assert_eq!(
            WorkerBootCause::ReleaseLineMigrationFailed.as_str(),
            "RELEASE_LINE_MIGRATION_FAILED"
        );
    }

    /// A run that completed as superseded ends `Superseded` with its line
    /// and reason, in either phase.
    #[test]
    fn a_superseded_run_ends_superseded() {
        use crate::broker::release_line::RELEASE_LINE;

        for reason in [
            SupersededReason::AdvanceRequested,
            SupersededReason::AdvancedWhileRunning,
        ] {
            for phase in [RunPhase::Starting, RunPhase::Serving] {
                assert_eq!(
                    run_end_of(
                        Ok(WorkerRunCompleted::Superseded {
                            to_line: RELEASE_LINE,
                            reason,
                        }),
                        phase,
                    ),
                    WorkerRunEnd::Superseded {
                        to_line: RELEASE_LINE,
                        reason,
                    }
                );
            }
        }
    }

    /// The exit contract: 0 for a stop; 82 for a superseded run and for the
    /// boot causes of a line that moved past the build; 1 for every other
    /// end, `RELEASE_LINE_NOT_YET_ADVANCED` and
    /// `RELEASE_LINE_MIGRATION_FAILED` included.
    #[test]
    fn the_exit_of_each_run_end() {
        use crate::broker::release_line::RELEASE_LINE;

        assert_eq!(RELEASE_LINE_SUPERSEDED_EXIT_CODE, 82);
        assert_eq!(WorkerRunEnd::Stopped.exit().code(), 0);
        assert_eq!(
            WorkerRunEnd::Superseded {
                to_line: RELEASE_LINE,
                reason: SupersededReason::AdvanceRequested,
            }
            .exit()
            .code(),
            82
        );
        assert_eq!(
            WorkerRunEnd::Failed {
                cause: WorkerFailCause::ClaimFailed,
                message: String::new(),
            }
            .exit()
            .code(),
            1
        );
        for cause in ALL_BOOT_CAUSES {
            let expected = match cause {
                WorkerBootCause::ReleaseLineNewer | WorkerBootCause::ReleaseLineSuperseded => 82,
                _ => 1,
            };
            let end = WorkerRunEnd::BootFailed {
                cause,
                message: String::new(),
            };
            assert_eq!(end.exit().code(), expected, "{}", cause.as_str());
        }
    }

    const ALL_BOOT_CAUSES: [WorkerBootCause; 19] = [
        WorkerBootCause::SchemaRefused,
        WorkerBootCause::ClientFamilyRefused,
        WorkerBootCause::StatementPooledUrl,
        WorkerBootCause::SessionNotCapable,
        WorkerBootCause::StartTimedOut,
        WorkerBootCause::DatabaseUnavailable,
        WorkerBootCause::DatabaseRefused,
        WorkerBootCause::BootAttemptsExhausted,
        WorkerBootCause::ChildHookFailed,
        WorkerBootCause::PreloadRefused,
        WorkerBootCause::BaselineOverLimit,
        WorkerBootCause::PlacementRefused,
        WorkerBootCause::SpawnerStartFailed,
        WorkerBootCause::ConfigRefused,
        WorkerBootCause::ListenerRefused,
        WorkerBootCause::ReleaseLineNewer,
        WorkerBootCause::ReleaseLineSuperseded,
        WorkerBootCause::ReleaseLineNotYetAdvanced,
        WorkerBootCause::ReleaseLineMigrationFailed,
    ];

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
    fn a_failure_of_a_ready_worker_keeps_its_cause() {
        let cases = [
            (
                WorkerError::ServiceLoopDied {
                    service: "reaper",
                    reason: "returned".to_owned(),
                },
                WorkerFailCause::ServiceLoopDied,
            ),
            (
                WorkerError::RunnerHeartbeatLost {
                    cause: "no beat".to_owned(),
                },
                WorkerFailCause::RunnerHeartbeatLost,
            ),
        ];
        for (error, cause) in cases {
            let message = error.to_string();
            assert_eq!(
                run_end_of(Err(error), RunPhase::Serving),
                WorkerRunEnd::Failed { cause, message }
            );
        }
    }

    /// A worker whose line watch read a line that moved back ends with the
    /// refusal of that line after its start: `Failed` with the cause
    /// `RELEASE_LINE_NOT_YET_ADVANCED`, not `CLAIM_FAILED`; exit 1.
    #[test]
    fn a_line_that_moved_back_while_serving_is_its_own_fail_cause() {
        use crate::broker::release_line::{StoredLine, RELEASE_LINE};

        let error = WorkerError::Broker(BrokerError::ReleaseLine(
            ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::Stage(LineStage::NotSettled),
                own_line: RELEASE_LINE,
            },
        ));
        let message = error.to_string();
        let end = run_end_of(Err(error), RunPhase::Serving);
        assert_eq!(
            end,
            WorkerRunEnd::Failed {
                cause: WorkerFailCause::ReleaseLineNotYetAdvanced,
                message,
            }
        );
        assert_eq!(end.exit().code(), 1);
        assert_eq!(
            WorkerFailCause::ReleaseLineNotYetAdvanced.as_str(),
            "RELEASE_LINE_NOT_YET_ADVANCED"
        );
    }

    /// A worker whose line watch met a recorded failure of the advance to
    /// its line ends `Failed` with the cause `RELEASE_LINE_MIGRATION_FAILED`,
    /// not `CLAIM_FAILED`; exit 1.
    #[test]
    fn a_recorded_migration_failure_while_serving_is_its_own_fail_cause() {
        use crate::broker::release_line::{ReleaseLineMigrationFailed, RELEASE_LINE};

        let from = ReleaseLine::from_stored(RELEASE_LINE.as_sql() - 1)
            .expect("the line before this build's line is a line");
        let error = WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(Box::new(
            ReleaseLineMigrationFailed {
                from,
                to: RELEASE_LINE,
                own_line: RELEASE_LINE,
                version: 1031,
                sqlstate: crate::SqlStateCode::parse("23505").expect("a SQLSTATE"),
                failure: "duplicate key value".to_owned(),
                failed_at: chrono::DateTime::UNIX_EPOCH,
            },
        )));
        let message = error.to_string();
        let end = run_end_of(Err(error), RunPhase::Serving);
        assert_eq!(
            end,
            WorkerRunEnd::Failed {
                cause: WorkerFailCause::ReleaseLineMigrationFailed,
                message,
            }
        );
        assert_eq!(end.exit().code(), 1);
        assert_eq!(
            WorkerFailCause::ReleaseLineMigrationFailed.as_str(),
            "RELEASE_LINE_MIGRATION_FAILED"
        );
    }

    #[test]
    fn every_wire_value_is_distinct_screaming_snake_case() {
        let boot = ALL_BOOT_CAUSES.map(WorkerBootCause::as_str);
        let unique: std::collections::BTreeSet<&str> = boot.iter().copied().collect();
        assert_eq!(unique.len(), boot.len());
        let reasons = [
            SupersededReason::AdvanceRequested,
            SupersededReason::AdvancedWhileRunning,
        ]
        .map(SupersededReason::as_str);
        for value in boot.into_iter().chain(reasons) {
            assert!(value.chars().all(|c| c.is_ascii_uppercase() || c == '_'));
        }
        assert_ne!(reasons[0], reasons[1]);
    }
}
