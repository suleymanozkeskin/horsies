//! 0.9.0 attempt lifecycle model: queue states, claim fences, end outcomes,
//! child-process exit facts, and solo-at-once probation decisions.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::catalog::{ChildProcessExitKind, SeatEndCode, TaskRunStateCode};
use crate::db::Row;

/// Maximum attempts permitted for a single task run (`attempt BETWEEN 1 AND 32767`,
/// PostgreSQL `smallint` ceiling).
pub const MAX_TASK_ATTEMPTS: i16 = 32_767;

/// Maximum suspect count tracked on `perennial_attempt_queue.suspect_count`.
pub const MAX_SUSPECT_COUNT: u8 = 2;

/// In-flight state of a row in `perennial_attempt_queue` (`state IN (1..=7)`).
///
/// Terminal states never exist in `perennial_attempt_queue`: every terminal write
/// deletes the queue row and writes `perennial_task_run_ends`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptQueueState {
    /// State 1: claimable from `due_at`.
    Waiting,
    /// State 2: claimed by a worker under a bounded lease, not yet begun.
    Claimed,
    /// State 3: attempt body has begun running.
    Begun,
    /// State 4: parked step entry while its owning workflow run is paused or quarantined.
    Parked,
    /// State 5: stop requested while begun; terminal write forces cancelled.
    StopRequested,
    /// State 6: waiting in the run-limit wait line (`perennial_run_limit_waiters`).
    WaitsForLimitPlace,
    /// State 7: delayed or caller-transaction limited run awaiting arrival at `arrives_at`.
    ArrivesWhenDue,
}

impl AttemptQueueState {
    pub const ALL: [Self; 7] = [
        Self::Waiting,
        Self::Claimed,
        Self::Begun,
        Self::Parked,
        Self::StopRequested,
        Self::WaitsForLimitPlace,
        Self::ArrivesWhenDue,
    ];

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Waiting => 1,
            Self::Claimed => 2,
            Self::Begun => 3,
            Self::Parked => 4,
            Self::StopRequested => 5,
            Self::WaitsForLimitPlace => 6,
            Self::ArrivesWhenDue => 7,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Waiting),
            2 => Some(Self::Claimed),
            3 => Some(Self::Begun),
            4 => Some(Self::Parked),
            5 => Some(Self::StopRequested),
            6 => Some(Self::WaitsForLimitPlace),
            7 => Some(Self::ArrivesWhenDue),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "WAITING",
            Self::Claimed => "CLAIMED",
            Self::Begun => "BEGUN",
            Self::Parked => "PARKED",
            Self::StopRequested => "STOP_REQUESTED",
            Self::WaitsForLimitPlace => "WAITS_FOR_LIMIT_PLACE",
            Self::ArrivesWhenDue => "ARRIVES_WHEN_DUE",
        }
    }

    /// States where `worker_id`, `claim_generation`, `claimed_at`, and `lease_until`
    /// are populated (states 2, 3, and 5).
    pub const fn is_claimed_or_begun(self) -> bool {
        matches!(self, Self::Claimed | Self::Begun | Self::StopRequested)
    }

    /// States where `begun_at` is populated (states 3 and 5).
    pub const fn is_begun(self) -> bool {
        matches!(self, Self::Begun | Self::StopRequested)
    }

    /// States where `parked_at` is populated, excluding the row from claim scans
    /// (states 4, 6, and 7).
    pub const fn is_parked_out_of_claim_scan(self) -> bool {
        matches!(
            self,
            Self::Parked | Self::WaitsForLimitPlace | Self::ArrivesWhenDue
        )
    }

    /// Whether a limited task run in this state holds a place in
    /// `perennial_run_limit_places` (states 1..=5 hold a place; state 6 waits in
    /// the wait line; state 7 has not arrived yet).
    pub const fn holds_limit_place(self) -> bool {
        matches!(
            self,
            Self::Waiting | Self::Claimed | Self::Begun | Self::Parked | Self::StopRequested
        )
    }

    /// Public [`TaskRunStateCode`] reported for a live entry in this queue state.
    pub const fn public_state_code(self) -> TaskRunStateCode {
        match self {
            Self::Waiting | Self::WaitsForLimitPlace | Self::ArrivesWhenDue => {
                TaskRunStateCode::Waiting
            }
            Self::Parked => TaskRunStateCode::WaitsForWorkflowRun,
            Self::Claimed => TaskRunStateCode::Claimed,
            Self::Begun => TaskRunStateCode::Running,
            Self::StopRequested => TaskRunStateCode::Cancelling,
        }
    }
}

/// Ownership fence carried by a worker or reaper ending or releasing an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AttemptFence {
    pub task_run_id: Uuid,
    pub claim_generation: i64,
    pub worker_id: i32,
    pub attempt: i16,
}

/// Validation failure constructing an [`AttemptFence`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AttemptFenceError {
    #[error("claim_generation must be positive, got {0}")]
    NonPositiveGeneration(i64),
    #[error("worker_id must be positive, got {0}")]
    NonPositiveWorkerId(i32),
    #[error("attempt must be between 1 and {MAX_TASK_ATTEMPTS}, got {0}")]
    AttemptOutOfRange(i16),
}

impl AttemptFence {
    /// Validate and construct an [`AttemptFence`].
    pub fn new(
        task_run_id: Uuid,
        claim_generation: i64,
        worker_id: i32,
        attempt: i16,
    ) -> Result<Self, AttemptFenceError> {
        if claim_generation <= 0 {
            return Err(AttemptFenceError::NonPositiveGeneration(claim_generation));
        }
        if worker_id <= 0 {
            return Err(AttemptFenceError::NonPositiveWorkerId(worker_id));
        }
        if !(1..=MAX_TASK_ATTEMPTS).contains(&attempt) {
            return Err(AttemptFenceError::AttemptOutOfRange(attempt));
        }
        Ok(Self {
            task_run_id,
            claim_generation,
            worker_id,
            attempt,
        })
    }
}

/// Decoded result row of `perennial_end_task_run(...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptEndOutcome {
    /// The write committed (terminal end when `next_attempt` is `None`, or
    /// superseded attempt + retry entry when `next_attempt` is `Some`).
    Applied {
        ended_at: DateTime<Utc>,
        next_attempt: Option<i16>,
        retry_due_at: Option<DateTime<Utc>>,
    },
    /// This caller's own fenced end or retry had already committed.
    AlreadyApplied {
        ended_at: DateTime<Utc>,
        next_attempt: Option<i16>,
        retry_due_at: Option<DateTime<Utc>>,
    },
    /// The caller no longer owns the claim/generation for this attempt.
    LostClaim { ended_at: Option<DateTime<Utc>> },
    /// The target exists in a state that refuses this transition.
    SourceStateConflict { ended_at: Option<DateTime<Utc>> },
    /// No attempt entry, superseded attempt, end row, or task run row exists.
    TaskAbsent,
}

/// Wire contract decode error for `perennial_end_task_run`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("attempt end row decode failed: {0}")]
pub struct AttemptEndDecodeError(pub String);

impl AttemptEndOutcome {
    /// Whether this applied or already-applied write scheduled a retry rather
    /// than ending the task run terminally.
    pub const fn is_retry(&self) -> bool {
        matches!(
            self,
            Self::Applied {
                next_attempt: Some(_),
                ..
            } | Self::AlreadyApplied {
                next_attempt: Some(_),
                ..
            }
        )
    }

    /// Decode from extracted columns returned by `perennial_end_task_run`.
    pub fn from_raw(
        write_status: &str,
        ended_at: Option<DateTime<Utc>>,
        next_attempt: Option<i16>,
        retry_due_at: Option<DateTime<Utc>>,
    ) -> Result<Self, AttemptEndDecodeError> {
        if next_attempt.is_some() != retry_due_at.is_some() {
            return Err(AttemptEndDecodeError(
                "next_attempt and retry_due_at must be populated together".to_owned(),
            ));
        }
        match write_status {
            "APPLIED" => {
                let ended_at = ended_at.ok_or_else(|| {
                    AttemptEndDecodeError("APPLIED row missing ended_at".to_owned())
                })?;
                Ok(Self::Applied {
                    ended_at,
                    next_attempt,
                    retry_due_at,
                })
            }
            "ALREADY_APPLIED" => {
                let ended_at = ended_at.ok_or_else(|| {
                    AttemptEndDecodeError("ALREADY_APPLIED row missing ended_at".to_owned())
                })?;
                Ok(Self::AlreadyApplied {
                    ended_at,
                    next_attempt,
                    retry_due_at,
                })
            }
            "LOST_CLAIM" => Ok(Self::LostClaim { ended_at }),
            "SOURCE_STATE_CONFLICT" => Ok(Self::SourceStateConflict { ended_at }),
            "TASK_ABSENT" => Ok(Self::TaskAbsent),
            other => Err(AttemptEndDecodeError(format!(
                "unknown write_status {other:?}"
            ))),
        }
    }

    /// Decode a row returned directly by `SELECT * FROM perennial_end_task_run(...)`.
    pub fn decode_row(row: &Row) -> Result<Self, AttemptEndDecodeError> {
        let write_status: String = row
            .try_get("write_status")
            .map_err(|e| AttemptEndDecodeError(format!("column write_status: {e}")))?;
        let ended_at: Option<DateTime<Utc>> = row
            .try_get("ended_at")
            .map_err(|e| AttemptEndDecodeError(format!("column ended_at: {e}")))?;
        let next_attempt: Option<i16> = row
            .try_get("next_attempt")
            .map_err(|e| AttemptEndDecodeError(format!("column next_attempt: {e}")))?;
        let retry_due_at: Option<DateTime<Utc>> = row
            .try_get("retry_due_at")
            .map_err(|e| AttemptEndDecodeError(format!("column retry_due_at: {e}")))?;
        Self::from_raw(&write_status, ended_at, next_attempt, retry_due_at)
    }
}

/// Child-process exit facts matching `perennial_task_run_ends` and
/// `perennial_task_run_superseded_attempts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExitFacts {
    pub kind: ChildProcessExitKind,
    pub value: Option<i32>,
}

/// Validation failure for [`ExitFacts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ExitFactsError {
    #[error("exit_kind {0} requires a non-null exit_value")]
    MissingExitValue(ChildProcessExitKind),
    #[error("exit_kind {0} forbids an exit_value")]
    UnexpectedExitValue(ChildProcessExitKind),
    #[error("seat end code {0} requires child process exit facts")]
    MissingExitFactsForSeatEnd(SeatEndCode),
    #[error("seat end code {0} forbids child process exit facts")]
    UnexpectedExitFactsForSeatEnd(SeatEndCode),
}

impl ExitFacts {
    /// Validate and construct [`ExitFacts`] obeying
    /// `(exit_kind IN (1, 2, 3)) = (exit_value IS NOT NULL)`.
    pub fn new(kind: ChildProcessExitKind, value: Option<i32>) -> Result<Self, ExitFactsError> {
        let facts = Self { kind, value };
        facts.validate()?;
        Ok(facts)
    }

    /// Check internal consistency of `(kind, value)`.
    pub const fn validate(self) -> Result<(), ExitFactsError> {
        match (self.kind.requires_exit_value(), self.value.is_some()) {
            (true, false) => Err(ExitFactsError::MissingExitValue(self.kind)),
            (false, true) => Err(ExitFactsError::UnexpectedExitValue(self.kind)),
            (true, true) | (false, false) => Ok(()),
        }
    }

    /// Validate optional `facts` against `seat_end`, enforcing the exact schema
    /// CHECK rule on `perennial_task_run_ends` and `perennial_task_run_superseded_attempts`.
    pub const fn validate_for_seat_end(
        facts: Option<Self>,
        seat_end: SeatEndCode,
    ) -> Result<(), ExitFactsError> {
        match facts {
            Some(f) => {
                if let Err(err) = f.validate() {
                    return Err(err);
                }
                if !seat_end.allows_exit_facts() {
                    return Err(ExitFactsError::UnexpectedExitFactsForSeatEnd(seat_end));
                }
                Ok(())
            }
            None => {
                if seat_end.requires_exit_facts() {
                    return Err(ExitFactsError::MissingExitFactsForSeatEnd(seat_end));
                }
                Ok(())
            }
        }
    }
}

/// Solo-at-once probation routing decision for the next retry of a task run.
///
/// - At `suspect_count == 1` (first unexplained shared child process death):
///   the next attempt runs once alone on the `ISOLATED` route ([`Self::IsolatedOnce`]).
/// - At `suspect_count == 2` (second unexplained shared death) or any blamed
///   attempt code (8, 13, 14): the run stays on `ISOLATED` for the rest of its
///   life ([`Self::IsolatedForLife`]).
/// - On seat end code 16 (`LostInReusedChildProcess`): runs once alone in a
///   fresh child process for confirmation without incrementing `suspect_count`
///   ([`Self::IsolatedFreshConfirmation`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SoloProbationDecision {
    /// Keep the task's declared execution route.
    DeclaredRoute { next_suspect_count: u8 },
    /// Route the next retry to `ISOLATED` once (first unexplained shared death).
    IsolatedOnce { next_suspect_count: u8 },
    /// Route every remaining attempt of this task run to `ISOLATED` for life.
    IsolatedForLife { next_suspect_count: u8 },
    /// Run the next attempt alone in a fresh child process to confirm whether
    /// the attempt itself caused a reused-process death (seat end code 16).
    IsolatedFreshConfirmation { next_suspect_count: u8 },
}

impl SoloProbationDecision {
    /// Suspect count (`0..=2`) to store on the retry entry in `perennial_attempt_queue`.
    pub const fn next_suspect_count(self) -> u8 {
        match self {
            Self::DeclaredRoute { next_suspect_count }
            | Self::IsolatedOnce { next_suspect_count }
            | Self::IsolatedForLife { next_suspect_count }
            | Self::IsolatedFreshConfirmation { next_suspect_count } => next_suspect_count,
        }
    }

    /// Whether the next attempt must be routed to the queue's `ISOLATED` route.
    pub const fn uses_isolated_route(self) -> bool {
        !matches!(self, Self::DeclaredRoute { .. })
    }
}

/// Compute the solo-at-once probation routing decision for a retrying attempt.
pub const fn decide_solo_probation(
    current_suspect_count: u8,
    seat_end: SeatEndCode,
) -> SoloProbationDecision {
    let clamped = if current_suspect_count > MAX_SUSPECT_COUNT {
        MAX_SUSPECT_COUNT
    } else {
        current_suspect_count
    };

    if seat_end.is_blamed_attempt() {
        return SoloProbationDecision::IsolatedForLife {
            next_suspect_count: clamped,
        };
    }

    // A seat end that no arm below routes keeps the declared route until the
    // suspect count reaches its bound. A new seat end names its routing here.
    match seat_end {
        SeatEndCode::LostInReusedChildProcess => SoloProbationDecision::IsolatedFreshConfirmation {
            next_suspect_count: clamped,
        },
        SeatEndCode::LostWithSharedChildProcess => {
            let next = if clamped >= MAX_SUSPECT_COUNT {
                MAX_SUSPECT_COUNT
            } else {
                clamped + 1
            };
            match next {
                1 => SoloProbationDecision::IsolatedOnce {
                    next_suspect_count: 1,
                },
                _ => SoloProbationDecision::IsolatedForLife {
                    next_suspect_count: MAX_SUSPECT_COUNT,
                },
            }
        }
        SeatEndCode::Suspended
        | SeatEndCode::ReArmed
        | SeatEndCode::Yielded
        | SeatEndCode::WorkflowRunEnded
        | SeatEndCode::QuarantinedWorkflowRun
        | SeatEndCode::NewSegment
        | SeatEndCode::WorkerShutdownDrainBound
        | SeatEndCode::CrashedAloneInFreshChildProcess
        | SeatEndCode::TimeLimitAloneInOwnCode
        | SeatEndCode::WorkerLost
        | SeatEndCode::NotHeldByWorker
        | SeatEndCode::KilledAsNeighbourOfBlockedLoop
        | SeatEndCode::BlockedSharedEventLoop
        | SeatEndCode::StuckChildKilled
        | SeatEndCode::EndNotRecorded
        | SeatEndCode::TimeLimitOnSharedSeat
        | SeatEndCode::TimeLimitInDatabaseCall
        | SeatEndCode::BodyEnded
        | SeatEndCode::StoppedAtStopRequest
        | SeatEndCode::KilledAsNeighbourOfStuckOccupant
        | SeatEndCode::InlineStepStoppedByWakeUpTimeLimit
        | SeatEndCode::StoredInputUnreadable
        | SeatEndCode::SeatOccupantLeaseExpired
        | SeatEndCode::SeatDefect
        | SeatEndCode::DatabaseCallFailed
        | SeatEndCode::DatabaseStatementRefused
        | SeatEndCode::RecordUnreadable
        | SeatEndCode::ResultRefusedByValueCodec
        | SeatEndCode::InlineStepStoppedByDatabaseFailure => {
            if clamped >= MAX_SUSPECT_COUNT {
                SoloProbationDecision::IsolatedForLife {
                    next_suspect_count: MAX_SUSPECT_COUNT,
                }
            } else {
                SoloProbationDecision::DeclaredRoute {
                    next_suspect_count: clamped,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attempt_queue_state_db_round_trip_and_predicates() {
        assert_eq!(AttemptQueueState::ALL.len(), 7);
        for code in 1..=7_i16 {
            let state = AttemptQueueState::from_db_code(code).expect("valid state 1..=7");
            assert_eq!(state.to_db_code(), code);
        }
        assert_eq!(AttemptQueueState::from_db_code(0), None);
        assert_eq!(AttemptQueueState::from_db_code(8), None);

        assert!(AttemptQueueState::Waiting.holds_limit_place());
        assert!(AttemptQueueState::Claimed.is_claimed_or_begun());
        assert!(!AttemptQueueState::Claimed.is_begun());
        assert!(AttemptQueueState::Begun.is_begun());
        assert!(AttemptQueueState::StopRequested.is_begun());
        assert!(AttemptQueueState::Parked.is_parked_out_of_claim_scan());
        assert!(!AttemptQueueState::WaitsForLimitPlace.holds_limit_place());
        assert!(!AttemptQueueState::ArrivesWhenDue.holds_limit_place());

        assert_eq!(
            AttemptQueueState::Parked.public_state_code(),
            TaskRunStateCode::WaitsForWorkflowRun
        );
        assert_eq!(
            AttemptQueueState::StopRequested.public_state_code(),
            TaskRunStateCode::Cancelling
        );
    }

    #[test]
    fn attempt_fence_validates_bounds() {
        let id = Uuid::new_v4();
        assert!(AttemptFence::new(id, 1, 1, 1).is_ok());
        assert!(AttemptFence::new(id, 1, 1, 21).is_ok());
        assert!(AttemptFence::new(id, 1, 1, MAX_TASK_ATTEMPTS).is_ok());
        assert_eq!(
            AttemptFence::new(id, 0, 1, 1),
            Err(AttemptFenceError::NonPositiveGeneration(0))
        );
        assert_eq!(
            AttemptFence::new(id, 1, 0, 1),
            Err(AttemptFenceError::NonPositiveWorkerId(0))
        );
        assert_eq!(
            AttemptFence::new(id, 1, 1, 0),
            Err(AttemptFenceError::AttemptOutOfRange(0))
        );
        assert_eq!(
            AttemptFence::new(id, 1, 1, -1),
            Err(AttemptFenceError::AttemptOutOfRange(-1))
        );
    }

    #[test]
    fn exit_facts_enforce_schema_check_matrix() {
        assert!(ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).is_ok());
        assert!(ExitFacts::new(ChildProcessExitKind::CoreStopped, Some(80)).is_ok());
        assert!(ExitFacts::new(ChildProcessExitKind::ExitCode, Some(1)).is_ok());
        assert!(ExitFacts::new(ChildProcessExitKind::ProtocolViolation, None).is_ok());
        assert!(ExitFacts::new(ChildProcessExitKind::NotSeen, None).is_ok());

        assert_eq!(
            ExitFacts::new(ChildProcessExitKind::OsSignal, None),
            Err(ExitFactsError::MissingExitValue(
                ChildProcessExitKind::OsSignal
            ))
        );
        assert_eq!(
            ExitFacts::new(ChildProcessExitKind::NotSeen, Some(0)),
            Err(ExitFactsError::UnexpectedExitValue(
                ChildProcessExitKind::NotSeen
            ))
        );

        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        assert!(ExitFacts::validate_for_seat_end(
            Some(sigkill),
            SeatEndCode::CrashedAloneInFreshChildProcess
        )
        .is_ok());
        assert_eq!(
            ExitFacts::validate_for_seat_end(None, SeatEndCode::CrashedAloneInFreshChildProcess),
            Err(ExitFactsError::MissingExitFactsForSeatEnd(
                SeatEndCode::CrashedAloneInFreshChildProcess
            ))
        );
        // Code 20 allows exit facts optionally.
        assert!(ExitFacts::validate_for_seat_end(None, SeatEndCode::StoppedAtStopRequest).is_ok());
        assert!(
            ExitFacts::validate_for_seat_end(Some(sigkill), SeatEndCode::StoppedAtStopRequest)
                .is_ok()
        );
        // Codes 9 and 17 allow the exit facts of a kill that came after the
        // occupant's own time limit or timeout.
        for past_its_own_limit in [
            SeatEndCode::TimeLimitAloneInOwnCode,
            SeatEndCode::TimeLimitOnSharedSeat,
        ] {
            assert!(ExitFacts::validate_for_seat_end(None, past_its_own_limit).is_ok());
            assert!(ExitFacts::validate_for_seat_end(Some(sigkill), past_its_own_limit).is_ok());
        }
        // Code 19 forbids exit facts.
        assert!(ExitFacts::validate_for_seat_end(None, SeatEndCode::BodyEnded).is_ok());
        assert_eq!(
            ExitFacts::validate_for_seat_end(Some(sigkill), SeatEndCode::BodyEnded),
            Err(ExitFactsError::UnexpectedExitFactsForSeatEnd(
                SeatEndCode::BodyEnded
            ))
        );
    }

    #[test]
    fn solo_probation_decision_covers_suspect_counts_blame_and_reused_process() {
        // First unexplained shared death -> IsolatedOnce (suspect_count 0 -> 1).
        assert_eq!(
            decide_solo_probation(0, SeatEndCode::LostWithSharedChildProcess),
            SoloProbationDecision::IsolatedOnce {
                next_suspect_count: 1
            }
        );
        // Second unexplained shared death -> IsolatedForLife (suspect_count 1 -> 2).
        assert_eq!(
            decide_solo_probation(1, SeatEndCode::LostWithSharedChildProcess),
            SoloProbationDecision::IsolatedForLife {
                next_suspect_count: 2
            }
        );
        // Blamed attempt -> IsolatedForLife without incrementing suspect_count.
        assert_eq!(
            decide_solo_probation(0, SeatEndCode::BlockedSharedEventLoop),
            SoloProbationDecision::IsolatedForLife {
                next_suspect_count: 0
            }
        );
        // Reused child process death (code 16) -> fresh confirmation, suspect_count unchanged.
        let fresh = decide_solo_probation(1, SeatEndCode::LostInReusedChildProcess);
        assert_eq!(
            fresh,
            SoloProbationDecision::IsolatedFreshConfirmation {
                next_suspect_count: 1
            }
        );
        assert!(fresh.uses_isolated_route());

        // Neighbour kill never blames or increments suspect_count.
        let neighbour = decide_solo_probation(0, SeatEndCode::KilledAsNeighbourOfBlockedLoop);
        assert_eq!(
            neighbour,
            SoloProbationDecision::DeclaredRoute {
                next_suspect_count: 0
            }
        );
        assert!(!neighbour.uses_isolated_route());

        // Once suspect_count == 2, even a non-blamed retry stays isolated for life.
        assert_eq!(
            decide_solo_probation(2, SeatEndCode::WorkerLost),
            SoloProbationDecision::IsolatedForLife {
                next_suspect_count: 2
            }
        );
    }

    #[test]
    fn attempt_end_outcome_decodes_all_statuses() {
        let now = Utc::now();
        let applied = AttemptEndOutcome::from_raw("APPLIED", Some(now), None, None).unwrap();
        assert!(!applied.is_retry());
        let retried =
            AttemptEndOutcome::from_raw("APPLIED", Some(now), Some(2), Some(now)).unwrap();
        assert!(retried.is_retry());
        let already =
            AttemptEndOutcome::from_raw("ALREADY_APPLIED", Some(now), Some(2), Some(now)).unwrap();
        assert!(already.is_retry());
        assert_eq!(
            AttemptEndOutcome::from_raw("LOST_CLAIM", None, None, None).unwrap(),
            AttemptEndOutcome::LostClaim { ended_at: None }
        );
        assert_eq!(
            AttemptEndOutcome::from_raw("SOURCE_STATE_CONFLICT", None, None, None).unwrap(),
            AttemptEndOutcome::SourceStateConflict { ended_at: None }
        );
        assert_eq!(
            AttemptEndOutcome::from_raw("TASK_ABSENT", None, None, None).unwrap(),
            AttemptEndOutcome::TaskAbsent
        );
        assert!(AttemptEndOutcome::from_raw("APPLIED", None, None, None).is_err());
        assert!(AttemptEndOutcome::from_raw("APPLIED", Some(now), Some(2), None).is_err());
        assert!(AttemptEndOutcome::from_raw("BOGUS", None, None, None).is_err());
    }

    /// A row that the end function returns is decoded by column name: a row
    /// of the right shape decodes; a row that misses a column, holds a
    /// status outside the five, or holds a retry that is half stated is
    /// refused with its cause.
    #[tokio::test]
    async fn a_row_of_the_wrong_shape_is_refused_by_the_end_decoder() {
        let database = crate::test_support::TestDatabase::create_empty().await;
        let row = |select: &'static str| {
            let client = database.client();
            async move { client.query_one(select, &[]).await.expect("the row") }
        };
        let complete = "SELECT 'APPLIED'::text AS write_status, now() AS ended_at, \
                        NULL::smallint AS next_attempt, NULL::timestamptz AS retry_due_at";

        assert!(matches!(
            AttemptEndOutcome::decode_row(&row(complete).await),
            Ok(AttemptEndOutcome::Applied {
                next_attempt: None,
                ..
            })
        ));
        for (case, select, cause) in [
            (
                "a missing column",
                "SELECT 'APPLIED'::text AS write_status, now() AS ended_at, \
                 NULL::smallint AS next_attempt",
                "column retry_due_at",
            ),
            (
                "a status outside the five",
                "SELECT 'KEPT'::text AS write_status, now() AS ended_at, \
                 NULL::smallint AS next_attempt, NULL::timestamptz AS retry_due_at",
                "unknown write_status",
            ),
            (
                "a retry half stated",
                "SELECT 'APPLIED'::text AS write_status, now() AS ended_at, \
                 2::smallint AS next_attempt, NULL::timestamptz AS retry_due_at",
                "populated together",
            ),
        ] {
            let refused = AttemptEndOutcome::decode_row(&row(select).await)
                .expect_err("the decoder refuses the row");
            assert!(refused.0.contains(cause), "{case}: {}", refused.0);
        }
        database.drop().await;
    }
}
