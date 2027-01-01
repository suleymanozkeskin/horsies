//! Solo-at-once probation, fresh-process confirmation, and child process
//! incident recording (`perennial_child_process_incidents`).
//!
//! When a shared child process dies without a certain culprit:
//! - Zero local split child processes are spawned and zero probation claims
//!   are held for splits.
//! - Every non-stuck occupant gets `SeatEndCode::LostWithSharedChildProcess`
//!   (`ended_how = 11`), increments `suspect_count` (`min(count + 1, 2)`), and
//!   retries straight onto the queue's `ISOLATED` route (`state = 1`) if its
//!   retry policy admits the code.
//! - One incident row is written atomically to `perennial_child_process_incidents`
//!   paired with a packed feed event (`kind = 9`) in `perennial_feed_pending`.
//! - Running every suspect solo on `ISOLATED` guarantees zero second kills of
//!   innocent co-tenants.
//!
//! Fresh-process confirmation:
//! - A death holding a single occupant in a fresh child (`occupants_done == 0`)
//!   proves a certain culprit (`SeatEndCode::CrashedAloneInFreshChildProcess`,
//!   `ended_how = 8`) and isolates the run for life.
//! - A death holding a single occupant in a reused child (`occupants_done >= 1`)
//!   does not blame immediately (`SeatEndCode::LostInReusedChildProcess`,
//!   `ended_how = 16`); its next retry runs alone in a fresh isolated child
//!   (`occupants_done == 0`) to confirm guilt or clear probation.
//! - An occupant that died beside stuck occupants was not alone: in a fresh
//!   child it is a suspect (`ended_how = 11`), in a reused child it is
//!   confirmed as above (`ended_how = 16`). It is never blamed.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, StatementFailure, TypedStatement};
use perennial_core_durable::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_model::catalog::{BuiltInCode, ChildProcessExitKind, SeatEndCode};
use perennial_core_model::core::defaults::INCIDENT_SUSPECTS_MAXIMUM;
use perennial_core_model::core::lifecycle::{
    decide_solo_probation, ExitFacts, SoloProbationDecision, MAX_SUSPECT_COUNT,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::{
    MAX_IDS_PER_INCIDENT_GROUP, MAX_INCIDENT_SUSPECTS,
};
use perennial_core_store::broker::claims::{ClaimedPlacement, SentAlone};
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, one_row, query_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::incident_suspects::{
    IncidentSuspectGroup, IncidentSuspectsPayload, WakeUpIncidentSuspectGroup,
};

/// Minimum number of suspects required to record a shared child process incident.
pub const MIN_INCIDENT_SUSPECTS: usize = 2;

static RECORD_CHILD_PROCESS_INCIDENT: TypedStatement = TypedStatement::new(
    "probation_record_child_process_incident",
    "WITH inc AS ( \
         INSERT INTO perennial.perennial_child_process_incidents ( \
             incident_id, at, worker_id, exit_value, execution_mode, \
             exit_kind, suspect_count, suspects \
         ) \
         VALUES ( \
             pg_catalog.nextval('perennial.perennial_child_process_incident_id'::regclass), \
             perennial.perennial_now(), \
             $1, \
             $2, \
             $3, \
             $4, \
             $5, \
             $6 \
         ) \
         RETURNING incident_id, at, execution_mode, exit_kind, worker_id, exit_value, suspect_count \
     ), \
     fed AS ( \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT \
             pg_current_xact_id()::text::bigint, \
             pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
             1::smallint, \
             perennial.perennial_feed_event( \
                 9::smallint, \
                 NULL::uuid, \
                 NULL::uuid, \
                 i.execution_mode, \
                 i.exit_kind, \
                 i.incident_id, \
                 i.at, \
                 int4send(i.worker_id) || int4send(coalesce(i.exit_value, 0)) \
                     || int2send(i.suspect_count), \
                 NULL::text \
             ) \
         FROM inc i \
     ) \
     SELECT incident_id, at, perennial.perennial_suspect_tasks($7) AS suspected FROM inc",
    &[
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Int4Array,
    ],
);

/// Whether an attempt held its child process when the process was killed, and
/// with which code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptStuck {
    NotStuck,
    /// Its body did not stop: after its cancel rounds, or past its timeout on
    /// a thread seat; or its child reported nothing.
    InBody,
    /// Its body had returned, and the work of Perennial after the return made
    /// no progress for its window.
    AfterReturn,
}

impl AttemptStuck {
    /// Whether the attempt was stuck, in its body or after the return. Pure.
    pub const fn is_stuck(self) -> bool {
        match self {
            Self::NotStuck => false,
            Self::InBody | Self::AfterReturn => true,
        }
    }

    /// The built-in code of the end `seat_end` of an attempt; `None` for a seat
    /// end that writes no attempt error. Pure.
    fn code_of(self, seat_end: SeatEndCode) -> Option<BuiltInCode> {
        match (self, seat_end) {
            (Self::AfterReturn, SeatEndCode::StuckChildKilled) => {
                Some(BuiltInCode::TaskStuckAfterReturn)
            }
            (Self::NotStuck | Self::InBody | Self::AfterReturn, other) => {
                other.attempt_built_in_code()
            }
        }
    }
}

/// Facts of one seat occupant present inside a child process when it exits or is killed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildOccupantFacts {
    pub task_run_id: Uuid,
    pub task_name_id: i32,
    pub task_name: String,
    pub attempt: i16,
    pub max_attempts: i16,
    pub current_suspect_count: u8,
    /// Whether this occupant was stuck when the child exited or was killed.
    pub stuck: AttemptStuck,
    /// Whether a stop request (`state = 5`) already reached this attempt.
    pub is_stop_requested: bool,
    /// Whether this occupant's own task timeout had already elapsed at the kill.
    pub own_timeout_passed: bool,
}

/// What held the event loop of a child that was killed because its loop did
/// not turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockedLoopCulprit {
    /// This task run, or the wake-up of this workflow run. It is not always an
    /// occupant of the exit: a run whose body had returned, or whose claim was
    /// lost, has an end of its own. Every occupant of the exit but the culprit
    /// is its neighbour.
    Named(Uuid),
    /// The child named no run in flight: the kill is an unexplained death.
    Unknown,
}

/// Cause of a child process exit or kill fed into [`classify_child_exit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildExitTrigger {
    /// Unexpected death: an OS signal, an exit code that names no cause outside
    /// the occupants, or an exit that was not seen.
    UnexpectedDeath { exit_facts: ExitFacts },
    /// The child went above its memory limit and ended itself (exit 81). The
    /// rule of an unexpected death decides who is a suspect; an occupant alone
    /// in a fresh child ends with
    /// [`SeatEndCode::MemoryLimitAloneInFreshChildProcess`].
    MemoryLimitPassed { exit_facts: ExitFacts },
    /// Blocked event loop kill on a shared async child.
    BlockedEventLoop {
        culprit: BlockedLoopCulprit,
        exit_facts: ExitFacts,
    },
    /// Draining child kill (only stuck occupants remained, or `max_drain_time` elapsed).
    DrainingKill { exit_facts: ExitFacts },
    /// Seat occupant lease expired (child exit 83).
    SeatLeaseExpired { exit_facts: ExitFacts },
    /// Worker shutdown drain bound or drain request kill.
    WorkerShutdown { exit_facts: ExitFacts },
    /// A defect of Perennial: of the slot of the worker (a frame encode error, a
    /// slot task panic), or of the child (exit 80, 84 or 72, or a frame that
    /// breaks the protocol). No occupant is blamed.
    SeatDefect { exit_facts: ExitFacts },
}

/// How a child with no named culprit ended: it died, or it passed its memory
/// limit. Only the end of an occupant alone in a fresh child differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnexplainedEnd {
    Died,
    PassedMemoryLimit,
}

/// Per-occupant verdict produced by [`classify_child_exit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbationVerdict {
    pub task_run_id: Uuid,
    pub seat_end: SeatEndCode,
    pub built_in_code: BuiltInCode,
    pub exit_facts: ExitFacts,
    pub blamed: bool,
    pub routing: SoloProbationDecision,
    /// False for stop-requested (`state = 5`) attempts, which end cancelled.
    pub retry_eligible_by_state: bool,
}

/// Draft row ready to persist into `perennial_child_process_incidents` when an
/// unexplained shared child death involved 2..=1,000 non-stuck occupants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildProcessIncidentDraft {
    pub execution_mode: ExecutionMode,
    pub exit_facts: ExitFacts,
    pub suspect_count: i16,
    pub payload: IncidentSuspectsPayload,
}

/// Complete output of classifying a child process exit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildExitClassification {
    pub verdicts: Vec<ProbationVerdict>,
    pub incident: Option<ChildProcessIncidentDraft>,
}

/// Persisted incident receipt returned by [`record_child_process_incident`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedIncident {
    pub incident_id: i64,
    pub at: DateTime<Utc>,
}

/// Errors validating or recording a child process incident.
#[derive(Debug, thiserror::Error)]
pub enum ProbationError {
    #[error("child process incident requires shared execution mode (2 or 3), got {mode:?}")]
    NotSharedMode { mode: ExecutionMode },
    #[error("child process incident forbids exit_kind NotSeen (5)")]
    ExitKindNotSeenForbidden,
    #[error("child process incident suspect_count {count} must be in {MIN_INCIDENT_SUSPECTS}..={MAX_INCIDENT_SUSPECTS}")]
    SuspectCountOutOfRange { count: usize },
    #[error("child process incident suspect_count {count} is below zero")]
    SuspectCountNegative { count: i16 },
    #[error("encoded incident suspects payload ({actual} bytes) exceeds limit of {INCIDENT_SUSPECTS_MAXIMUM} bytes")]
    SuspectsPayloadTooLarge { actual: usize },
    #[error("incident payload serialization failed: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<StatementFailure> for ProbationError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::Statement(failure))
    }
}

impl From<RowDecodeError> for ProbationError {
    fn from(error: RowDecodeError) -> Self {
        Self::Broker(BrokerError::RowDecode(error))
    }
}

/// Returns whether an attempt MUST run alone in a fresh isolated child
/// process (`occupants_done == 0`):
/// - True when the attempt is a fresh-process confirmation following code 16
///   (on any route: the end that wrote it put it on the `ISOLATED` route), OR
/// - True when a claim sent the attempt alone because of its task (`sent_alone`):
///   a crash names its author only in a process that ran nothing before, OR
/// - True when the attempt is on the `ISOLATED` route of its queue and a crash of its task
///   needs a proof (`placement`): the retry of an attempt that was lost with its shared
///   child process proves the culprit at once then, OR
/// - True when the attempt is on its last try (`attempt == max_attempts`) of a
///   task with retries and its route is the `ISOLATED` route of its queue
///   (`route_mode`). The last try of an attempt on a shared route runs on
///   any child of its route. Pure.
pub const fn needs_fresh_isolated_process(
    is_fresh_confirmation: bool,
    sent_alone: SentAlone,
    placement: ClaimedPlacement,
    attempt: i16,
    max_attempts: i16,
    route_mode: ExecutionMode,
) -> bool {
    let last_try_of_retries = max_attempts > 1 && attempt >= max_attempts;
    match (
        is_fresh_confirmation || sent_alone.needs_fresh_process(),
        route_mode,
    ) {
        (true, _) => true,
        (false, ExecutionMode::Isolated) => {
            last_try_of_retries || placement.needs_proof_of_a_crash()
        }
        (false, ExecutionMode::SharedAsync | ExecutionMode::SharedThread) => false,
    }
}

/// Classifies every occupant of a dead or killed child process according to
/// the solo-at-once probation and certain-culprit blame rules.
///
/// Pure and deterministic: produces one [`ProbationVerdict`] per occupant in
/// input order and an optional [`ChildProcessIncidentDraft`] whenever >= 2
/// non-stuck occupants died in an unexplained shared child process exit.
pub fn classify_child_exit(
    execution_mode: ExecutionMode,
    occupants_done: u64,
    trigger: ChildExitTrigger,
    occupants: &[ChildOccupantFacts],
) -> ChildExitClassification {
    let scope = ExitScope::of(occupants, &[]);
    classify_attempts_in(scope, execution_mode, occupants_done, trigger, occupants)
}

/// What the classification of one kind of occupant of a child exit reads
/// of the whole exit: a child of a shared mode holds task attempts and
/// wake-ups at once, and the rules count the occupants of both kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitScope {
    /// The occupants of the exit, of both kinds.
    pub occupants: usize,
    /// The occupants of the exit that were not stuck, of both kinds.
    pub non_stuck: usize,
}

impl ExitScope {
    /// The scope of an exit whose occupants are `attempts` and `wake_ups`.
    /// Pure.
    pub fn of(attempts: &[ChildOccupantFacts], wake_ups: &[WakeUpOccupantFacts]) -> Self {
        let non_stuck = attempts
            .iter()
            .filter(|occupant| !occupant.stuck.is_stuck())
            .count()
            .saturating_add(
                wake_ups
                    .iter()
                    .filter(|occupant| !occupant.stuck.is_stuck())
                    .count(),
            );
        Self {
            occupants: attempts.len().saturating_add(wake_ups.len()),
            non_stuck,
        }
    }

    /// The seat end of the one occupant that was not stuck when a child ended
    /// as `end` with no named culprit, after `occupants_done` earlier
    /// occupants. Only the occupant that was alone in a fresh child is a
    /// certain culprit, blamed: [`SeatEndCode::CrashedAloneInFreshChildProcess`]
    /// for a death, [`SeatEndCode::MemoryLimitAloneInFreshChildProcess`] for
    /// the memory limit. Pure.
    const fn end_of_lone_non_stuck(self, occupants_done: u64, end: UnexplainedEnd) -> SeatEndCode {
        match (occupants_done, self.occupants, end) {
            (0, 0 | 1, UnexplainedEnd::Died) => SeatEndCode::CrashedAloneInFreshChildProcess,
            (0, 0 | 1, UnexplainedEnd::PassedMemoryLimit) => {
                SeatEndCode::MemoryLimitAloneInFreshChildProcess
            }
            (0, 2.., _) => SeatEndCode::LostWithSharedChildProcess,
            (1.., _, _) => SeatEndCode::LostInReusedChildProcess,
        }
    }
}

/// The classification of an exit whose occupants are task attempts and
/// wake-ups: one verdict per occupant of each kind, and one incident whose
/// suspects are of both kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MixedExitClassification {
    pub attempts: Vec<ProbationVerdict>,
    pub wake_ups: Vec<WakeUpProbationVerdict>,
    pub incident: Option<ChildProcessIncidentDraft>,
}

/// Classifies every occupant of a dead or killed child process that held
/// task attempts and wake-ups, by the rules of [`classify_child_exit`] and
/// the wake-up rules over the occupants of both kinds: an
/// unexplained death of 2 or more non-stuck occupants makes every one of
/// them a suspect with one incident; a blocked loop names its culprit of
/// either kind, and every other occupant is its neighbour. Pure.
pub fn classify_child_exit_with_wake_ups(
    execution_mode: ExecutionMode,
    occupants_done: u64,
    trigger: ChildExitTrigger,
    attempts: &[ChildOccupantFacts],
    wake_ups: &[WakeUpOccupantFacts],
) -> MixedExitClassification {
    let scope = ExitScope::of(attempts, wake_ups);
    let of_attempts =
        classify_attempts_in(scope, execution_mode, occupants_done, trigger, attempts);
    let of_wake_ups =
        classify_wake_ups_in(scope, execution_mode, occupants_done, trigger, wake_ups);
    MixedExitClassification {
        attempts: of_attempts.verdicts,
        wake_ups: of_wake_ups.verdicts,
        incident: merged_incident(of_attempts.incident, of_wake_ups.incident),
    }
}

/// One incident of the suspects of both kinds of an exit, from the part of
/// each kind. Pure.
fn merged_incident(
    attempts: Option<ChildProcessIncidentDraft>,
    wake_ups: Option<ChildProcessIncidentDraft>,
) -> Option<ChildProcessIncidentDraft> {
    match (attempts, wake_ups) {
        (None, None) => None,
        (Some(part), None) | (None, Some(part)) => Some(part),
        (Some(attempts), Some(wake_ups)) => Some(ChildProcessIncidentDraft {
            execution_mode: attempts.execution_mode,
            exit_facts: attempts.exit_facts,
            suspect_count: attempts
                .suspect_count
                .saturating_add(wake_ups.suspect_count),
            payload: IncidentSuspectsPayload {
                groups: attempts.payload.groups,
                workflow_groups: wake_ups.payload.workflow_groups,
            },
        }),
    }
}

/// [`classify_child_exit`] of the attempts of an exit of `scope`.
fn classify_attempts_in(
    scope: ExitScope,
    execution_mode: ExecutionMode,
    occupants_done: u64,
    trigger: ChildExitTrigger,
    occupants: &[ChildOccupantFacts],
) -> ChildExitClassification {
    if occupants.is_empty() {
        return ChildExitClassification {
            verdicts: Vec::new(),
            incident: None,
        };
    }

    match trigger {
        ChildExitTrigger::SeatLeaseExpired { exit_facts } => {
            uniform_unblamed(occupants, SeatEndCode::SeatOccupantLeaseExpired, exit_facts)
        }
        ChildExitTrigger::WorkerShutdown { exit_facts } => {
            uniform_unblamed(occupants, SeatEndCode::WorkerShutdownDrainBound, exit_facts)
        }
        ChildExitTrigger::SeatDefect { exit_facts } => {
            uniform_unblamed(occupants, SeatEndCode::SeatDefect, exit_facts)
        }
        ChildExitTrigger::DrainingKill { exit_facts } => {
            let verdicts = occupants
                .iter()
                .map(|occ| {
                    if occ.stuck.is_stuck() {
                        make_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
                    } else if occ.own_timeout_passed {
                        make_verdict(occ, SeatEndCode::TimeLimitAloneInOwnCode, exit_facts, false)
                    } else {
                        make_verdict(
                            occ,
                            SeatEndCode::KilledAsNeighbourOfStuckOccupant,
                            exit_facts,
                            false,
                        )
                    }
                })
                .collect();
            ChildExitClassification {
                verdicts,
                incident: None,
            }
        }
        ChildExitTrigger::BlockedEventLoop {
            culprit: BlockedLoopCulprit::Named(culprit_id),
            exit_facts,
        } => {
            let verdicts = occupants
                .iter()
                .map(|occ| {
                    if occ.task_run_id == culprit_id {
                        make_verdict(occ, SeatEndCode::BlockedSharedEventLoop, exit_facts, true)
                    } else if occ.stuck.is_stuck() {
                        make_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
                    } else if occ.own_timeout_passed {
                        make_verdict(occ, SeatEndCode::TimeLimitAloneInOwnCode, exit_facts, false)
                    } else {
                        make_verdict(
                            occ,
                            SeatEndCode::KilledAsNeighbourOfBlockedLoop,
                            exit_facts,
                            false,
                        )
                    }
                })
                .collect();
            ChildExitClassification {
                verdicts,
                incident: None,
            }
        }
        ChildExitTrigger::BlockedEventLoop {
            culprit: BlockedLoopCulprit::Unknown,
            exit_facts,
        }
        | ChildExitTrigger::UnexpectedDeath { exit_facts } => classify_unexplained_death(
            scope,
            (execution_mode, occupants_done),
            (exit_facts, UnexplainedEnd::Died),
            occupants,
        ),
        ChildExitTrigger::MemoryLimitPassed { exit_facts } => classify_unexplained_death(
            scope,
            (execution_mode, occupants_done),
            (exit_facts, UnexplainedEnd::PassedMemoryLimit),
            occupants,
        ),
    }
}

fn uniform_unblamed(
    occupants: &[ChildOccupantFacts],
    seat_end: SeatEndCode,
    exit_facts: ExitFacts,
) -> ChildExitClassification {
    let verdicts = occupants
        .iter()
        .map(|occ| make_verdict(occ, seat_end, exit_facts, false))
        .collect();
    ChildExitClassification {
        verdicts,
        incident: None,
    }
}

/// The verdicts of the attempts of a child that ended as `end` with no named
/// culprit, in a child of `execution_mode` after `occupants_done` earlier
/// occupants. Pure.
fn classify_unexplained_death(
    scope: ExitScope,
    (execution_mode, occupants_done): (ExecutionMode, u64),
    (exit_facts, end): (ExitFacts, UnexplainedEnd),
    occupants: &[ChildOccupantFacts],
) -> ChildExitClassification {
    let non_stuck: Vec<&ChildOccupantFacts> =
        occupants.iter().filter(|o| !o.stuck.is_stuck()).collect();
    let is_shared_mode = execution_mode.is_shared();

    if scope.non_stuck >= MIN_INCIDENT_SUSPECTS && is_shared_mode {
        let verdicts = occupants
            .iter()
            .map(|occ| {
                if occ.stuck.is_stuck() {
                    make_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
                } else {
                    make_verdict(
                        occ,
                        SeatEndCode::LostWithSharedChildProcess,
                        exit_facts,
                        false,
                    )
                }
            })
            .collect();

        let incident = if exit_facts.kind != ChildProcessExitKind::NotSeen {
            build_incident_draft(scope, execution_mode, exit_facts, &non_stuck)
        } else {
            None
        };

        return ChildExitClassification { verdicts, incident };
    }

    // 0 or 1 non-stuck occupant: an isolated child, or a shared child whose
    // other occupants, if any, were stuck.
    let lone_end = scope.end_of_lone_non_stuck(occupants_done, end);
    let verdicts = occupants
        .iter()
        .map(|occ| {
            if occ.stuck.is_stuck() {
                make_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
            } else {
                make_verdict(occ, lone_end, exit_facts, lone_end.is_blamed())
            }
        })
        .collect();

    ChildExitClassification {
        verdicts,
        incident: None,
    }
}

fn make_verdict(
    occ: &ChildOccupantFacts,
    seat_end: SeatEndCode,
    exit_facts: ExitFacts,
    blamed: bool,
) -> ProbationVerdict {
    let routing = decide_solo_probation(occ.current_suspect_count, seat_end);
    // Every caller passes a seat end that ends its attempt with an error code.
    let built_in_code = occ.stuck.code_of(seat_end).unwrap_or_else(|| {
        panic!(
            "the probation verdict of task run {} names the seat end {}, which writes no \
             attempt error",
            occ.task_run_id,
            seat_end.as_str()
        )
    });
    ProbationVerdict {
        task_run_id: occ.task_run_id,
        seat_end,
        built_in_code,
        exit_facts,
        blamed,
        routing,
        retry_eligible_by_state: !occ.is_stop_requested,
    }
}

/// The attempt part of the incident of an exit of `scope`: the bound of
/// the suspects applies to the suspects of both kinds; none when this part
/// has no suspect.
fn build_incident_draft(
    scope: ExitScope,
    execution_mode: ExecutionMode,
    exit_facts: ExitFacts,
    suspects: &[&ChildOccupantFacts],
) -> Option<ChildProcessIncidentDraft> {
    if suspects.is_empty()
        || scope.non_stuck < MIN_INCIDENT_SUSPECTS
        || scope.non_stuck > MAX_INCIDENT_SUSPECTS
    {
        return None;
    }

    let mut grouped: BTreeMap<i32, IncidentSuspectGroup> = BTreeMap::new();
    for occ in suspects {
        let entry = grouped
            .entry(occ.task_name_id)
            .or_insert_with(|| IncidentSuspectGroup {
                task_name_id: occ.task_name_id,
                task_name: occ.task_name.clone(),
                count: 0,
                already_suspects: 0,
                task_run_ids: Vec::new(),
                omitted_ids: 0,
            });
        entry.count = entry.count.saturating_add(1);
        if occ.current_suspect_count >= 1 {
            entry.already_suspects = entry.already_suspects.saturating_add(1);
        }
        if entry.task_run_ids.len() < MAX_IDS_PER_INCIDENT_GROUP {
            entry.task_run_ids.push(occ.task_run_id);
        } else {
            entry.omitted_ids = entry.omitted_ids.saturating_add(1);
        }
    }

    let suspect_count = i16::try_from(suspects.len()).ok()?;
    Some(ChildProcessIncidentDraft {
        execution_mode,
        exit_facts,
        suspect_count,
        payload: IncidentSuspectsPayload {
            groups: grouped.into_values().collect(),
            workflow_groups: Vec::new(),
        },
    })
}

/// Encodes an [`IncidentSuspectsPayload`] to bounded UTF-8 JSON bytes
/// (`1..=INCIDENT_SUSPECTS_MAXIMUM`), trimming per-group ID lists if needed so
/// an incident write never fails its schema CHECK.
pub fn encode_incident_suspects(
    payload: &IncidentSuspectsPayload,
) -> Result<Vec<u8>, ProbationError> {
    let bytes = serde_json::to_vec(payload)?;
    if bytes.len() <= INCIDENT_SUSPECTS_MAXIMUM {
        return Ok(bytes);
    }

    // Deterministically drop sample task_run_ids while preserving exact counts.
    let mut trimmed = payload.clone();
    for group in &mut trimmed.groups {
        let dropped = u32::try_from(group.task_run_ids.len()).unwrap_or(u32::MAX);
        group.task_run_ids.clear();
        group.omitted_ids = group.omitted_ids.saturating_add(dropped);
    }
    for group in &mut trimmed.workflow_groups {
        let dropped = u32::try_from(group.workflow_run_ids.len()).unwrap_or(u32::MAX);
        group.workflow_run_ids.clear();
        group.omitted_ids = group.omitted_ids.saturating_add(dropped);
    }
    let bytes = serde_json::to_vec(&trimmed)?;
    if bytes.len() > INCIDENT_SUSPECTS_MAXIMUM {
        return Err(ProbationError::SuspectsPayloadTooLarge {
            actual: bytes.len(),
        });
    }
    Ok(bytes)
}

/// Persists a shared child process incident into `perennial_child_process_incidents`
/// paired atomically with a kind-9 packed feed event in `perennial_feed_pending`, and
/// with the tests that the suspected tasks owe (`perennial_suspect_tasks`).
///
/// A refusal that took everything back, and after which the same statement can work (a
/// deadlock), is answered with one more try: the other transaction goes on, and the second
/// try waits for its rows. A record that is lost here is a crash whose cause nobody looks for.
pub async fn record_child_process_incident(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    draft: &ChildProcessIncidentDraft,
) -> Result<RecordedIncident, ProbationError> {
    match write_child_process_incident(pool, log, worker_id, draft).await {
        Err(ProbationError::Broker(BrokerError::Statement(refused)))
            if refused.database_answered_and_same_send_can_work() =>
        {
            write_child_process_incident(pool, log, worker_id, draft).await
        }
        written => written,
    }
}

/// One try of [`record_child_process_incident`]: one statement, so an error that the
/// database answered wrote nothing.
async fn write_child_process_incident(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    draft: &ChildProcessIncidentDraft,
) -> Result<RecordedIncident, ProbationError> {
    if !draft.execution_mode.is_shared() {
        return Err(ProbationError::NotSharedMode {
            mode: draft.execution_mode,
        });
    }
    if draft.exit_facts.kind == ChildProcessExitKind::NotSeen {
        return Err(ProbationError::ExitKindNotSeenForbidden);
    }
    let suspect_count_usize = usize::try_from(draft.suspect_count).map_err(|_negative| {
        ProbationError::SuspectCountNegative {
            count: draft.suspect_count,
        }
    })?;
    if !(MIN_INCIDENT_SUSPECTS..=MAX_INCIDENT_SUSPECTS).contains(&suspect_count_usize) {
        return Err(ProbationError::SuspectCountOutOfRange {
            count: suspect_count_usize,
        });
    }

    let encoded = encode_incident_suspects(&draft.payload)?;
    let mode_code = draft.execution_mode.to_db_code();
    let exit_kind_code = draft.exit_facts.kind.to_db_code();

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &RECORD_CHILD_PROCESS_INCIDENT, deadline).await?;
    let encoded_slice = encoded.as_slice();
    let task_name_ids: Vec<i32> = draft
        .payload
        .groups
        .iter()
        .map(|group| group.task_name_id)
        .collect();
    let stmt = RECORD_CHILD_PROCESS_INCIDENT
        .bind()
        .value(&worker_id)
        .value(&draft.exit_facts.value)
        .value(&mode_code)
        .value(&exit_kind_code)
        .value(&draft.suspect_count)
        .value(&encoded_slice)
        .value(&task_name_ids)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &RECORD_CHILD_PROCESS_INCIDENT)?;
    let incident_id: i64 = column(&row, &RECORD_CHILD_PROCESS_INCIDENT, "incident_id")?;
    let at: DateTime<Utc> = column(&row, &RECORD_CHILD_PROCESS_INCIDENT, "at")?;
    Ok(RecordedIncident { incident_id, at })
}

// ---------------------------------------------------------------------------
// Solo-at-once wake-up probation
// ---------------------------------------------------------------------------

/// Whether a wake-up held its child process after its time limit and its
/// cancel grace, and what held it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpStuck {
    NotStuck,
    /// The code of the run did not stop, or the child reported nothing within
    /// the worker's bound.
    InCodeOfTheRun,
    /// A database call of Perennial did not end, as with a server that gives no
    /// answer. The code of the run did not hold the child.
    InDatabaseCall,
}

impl WakeUpStuck {
    /// The state of a wake-up that its child reported as stuck in `phase`. Pure.
    pub const fn reported_in(phase: WakeUpPhase) -> Self {
        match phase.is_database_call_phase() {
            true => Self::InDatabaseCall,
            false => Self::InCodeOfTheRun,
        }
    }

    /// Whether the wake-up held its child. Pure.
    pub const fn is_stuck(self) -> bool {
        match self {
            Self::NotStuck => false,
            Self::InCodeOfTheRun | Self::InDatabaseCall => true,
        }
    }

    /// The end of a stuck wake-up when its child is gone; `None` for a wake-up
    /// that was not stuck. A database call that did not end is no fault of the
    /// run: its end is not blamed. Pure.
    const fn seat_end(self) -> Option<SeatEndCode> {
        match self {
            Self::NotStuck => None,
            Self::InCodeOfTheRun => Some(SeatEndCode::StuckChildKilled),
            Self::InDatabaseCall => Some(SeatEndCode::TimeLimitInDatabaseCall),
        }
    }
}

/// Facts of one workflow wake-up occupant present inside a child process when
/// it exits or is killed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpOccupantFacts {
    pub workflow_run_id: Uuid,
    pub workflow_version_id: i32,
    pub workflow_name: String,
    /// Current `perennial_workflow_runs.wake_up_suspect_count` (`0`, `1`, or `2`).
    pub current_suspect_count: u8,
    /// Current `perennial_workflow_runs.wake_up_placement` (`1` declared, `2` isolated for life).
    pub current_placement: i16,
    /// Whether this occupant was already marked stuck (draining child), and what
    /// held it.
    pub stuck: WakeUpStuck,
    /// Whether this occupant's own `WAKE_UP_TIME_LIMIT` had already elapsed.
    pub own_time_limit_passed: bool,
}

/// Solo-at-once probation routing decision for a workflow wake-up.
///
/// Unlike task attempts, a clean solo wake-up preserves `wake_up_suspect_count`
/// (it is never zeroed on a clean solo run; reaching `2` latches
/// `wake_up_placement = 2` for the remainder of the workflow run).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpProbationRouting {
    /// Return to declared route (only valid when `next_placement == 1`).
    DeclaredRoute {
        next_suspect_count: u8,
        next_placement: i16,
    },
    /// Run the next wake-up once solo on the version's `ISOLATED` route
    /// (code `11` at suspect count `1`, or code `17` shared time limit).
    IsolatedOnce {
        next_suspect_count: u8,
        next_placement: i16,
    },
    /// Keep entry claimed with permits held and a new `claim_generation` to run
    /// alone in a fresh isolated child (`code 16`, `LostInReusedChildProcess`).
    KeepForFreshConfirmation {
        next_suspect_count: u8,
        next_placement: i16,
    },
    /// Permanent isolation (`wake_up_placement = 2`) for the rest of the run
    /// (blamed codes `8`, `9`, `13`, `14`, or suspect count reaching `2`).
    IsolatedForLife { next_suspect_count: u8 },
}

/// Computes the deterministic solo-at-once probation transition for a workflow
/// wake-up ending with `seat_end`. Pure.
pub const fn decide_wake_up_probation(
    current_suspect_count: u8,
    current_placement: i16,
    seat_end: SeatEndCode,
) -> WakeUpProbationRouting {
    let clamped = if current_suspect_count > MAX_SUSPECT_COUNT {
        MAX_SUSPECT_COUNT
    } else {
        current_suspect_count
    };
    let already_isolated = current_placement == 2 || clamped >= MAX_SUSPECT_COUNT;

    if seat_end.is_blamed() {
        return WakeUpProbationRouting::IsolatedForLife {
            next_suspect_count: clamped,
        };
    }

    match seat_end {
        SeatEndCode::LostWithSharedChildProcess => {
            let next = if clamped < MAX_SUSPECT_COUNT {
                clamped + 1
            } else {
                MAX_SUSPECT_COUNT
            };
            if next >= MAX_SUSPECT_COUNT || already_isolated {
                WakeUpProbationRouting::IsolatedForLife {
                    next_suspect_count: next,
                }
            } else {
                WakeUpProbationRouting::IsolatedOnce {
                    next_suspect_count: next,
                    next_placement: 1,
                }
            }
        }
        SeatEndCode::LostInReusedChildProcess => WakeUpProbationRouting::KeepForFreshConfirmation {
            next_suspect_count: clamped,
            next_placement: if already_isolated { 2 } else { 1 },
        },
        SeatEndCode::TimeLimitOnSharedSeat => {
            if already_isolated {
                WakeUpProbationRouting::IsolatedForLife {
                    next_suspect_count: clamped,
                }
            } else {
                WakeUpProbationRouting::IsolatedOnce {
                    next_suspect_count: clamped,
                    next_placement: 1,
                }
            }
        }
        // Clean ends (`1, 2, 3, 6`) preserve `wake_up_suspect_count` unchanged;
        // other unblamed ends keep current placement and suspect count (a
        // blamed end returned above). A new seat end names its routing here.
        SeatEndCode::Suspended
        | SeatEndCode::ReArmed
        | SeatEndCode::Yielded
        | SeatEndCode::WorkflowRunEnded
        | SeatEndCode::QuarantinedWorkflowRun
        | SeatEndCode::NewSegment
        | SeatEndCode::WorkerShutdownDrainBound
        | SeatEndCode::CrashedAloneInFreshChildProcess
        | SeatEndCode::MemoryLimitAloneInFreshChildProcess
        | SeatEndCode::TimeLimitAloneInOwnCode
        | SeatEndCode::WorkerLost
        | SeatEndCode::NotHeldByWorker
        | SeatEndCode::KilledAsNeighbourOfBlockedLoop
        | SeatEndCode::BlockedSharedEventLoop
        | SeatEndCode::StuckChildKilled
        | SeatEndCode::EndNotRecorded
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
            if already_isolated {
                WakeUpProbationRouting::IsolatedForLife {
                    next_suspect_count: clamped,
                }
            } else {
                WakeUpProbationRouting::DeclaredRoute {
                    next_suspect_count: clamped,
                    next_placement: 1,
                }
            }
        }
    }
}

/// Per-occupant verdict that [`classify_child_exit_with_wake_ups`] gives a
/// wake-up occupant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpProbationVerdict {
    pub workflow_run_id: Uuid,
    pub seat_end: SeatEndCode,
    pub exit_facts: ExitFacts,
    pub blamed: bool,
    pub routing: WakeUpProbationRouting,
    /// True when the next turn MUST execute alone in a fresh child process
    /// (`occupants_done == 0`), e.g. code `16` fresh-process confirmation.
    pub requires_fresh_process: bool,
}

/// Complete output of classifying a child process exit holding workflow wake-ups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpExitClassification {
    pub verdicts: Vec<WakeUpProbationVerdict>,
    pub incident: Option<ChildProcessIncidentDraft>,
}

/// The wake-up half of [`classify_child_exit_with_wake_ups`]: the verdicts of
/// the wake-up occupants of an exit of `scope`.
fn classify_wake_ups_in(
    scope: ExitScope,
    execution_mode: ExecutionMode,
    occupants_done: u64,
    trigger: ChildExitTrigger,
    occupants: &[WakeUpOccupantFacts],
) -> WakeUpExitClassification {
    if occupants.is_empty() {
        return WakeUpExitClassification {
            verdicts: Vec::new(),
            incident: None,
        };
    }

    match trigger {
        ChildExitTrigger::SeatLeaseExpired { exit_facts } => {
            uniform_wake_up_unblamed(occupants, SeatEndCode::SeatOccupantLeaseExpired, exit_facts)
        }
        ChildExitTrigger::WorkerShutdown { exit_facts } => {
            uniform_wake_up_unblamed(occupants, SeatEndCode::WorkerShutdownDrainBound, exit_facts)
        }
        ChildExitTrigger::SeatDefect { exit_facts } => {
            uniform_wake_up_unblamed(occupants, SeatEndCode::SeatDefect, exit_facts)
        }
        ChildExitTrigger::DrainingKill { exit_facts } => {
            let verdicts = occupants
                .iter()
                .map(|occ| {
                    if let Some(stuck_end) = occ.stuck.seat_end() {
                        make_wake_up_verdict(occ, stuck_end, exit_facts, stuck_end.is_blamed())
                    } else if occ.own_time_limit_passed {
                        let code = if execution_mode == ExecutionMode::Isolated {
                            SeatEndCode::TimeLimitAloneInOwnCode
                        } else {
                            SeatEndCode::TimeLimitOnSharedSeat
                        };
                        make_wake_up_verdict(occ, code, exit_facts, code.is_blamed())
                    } else {
                        make_wake_up_verdict(
                            occ,
                            SeatEndCode::KilledAsNeighbourOfStuckOccupant,
                            exit_facts,
                            false,
                        )
                    }
                })
                .collect();
            WakeUpExitClassification {
                verdicts,
                incident: None,
            }
        }
        ChildExitTrigger::BlockedEventLoop {
            culprit: BlockedLoopCulprit::Named(culprit_id),
            exit_facts,
        } => {
            let verdicts = occupants
                .iter()
                .map(|occ| {
                    if occ.workflow_run_id == culprit_id {
                        make_wake_up_verdict(
                            occ,
                            SeatEndCode::BlockedSharedEventLoop,
                            exit_facts,
                            true,
                        )
                    } else if let Some(stuck_end) = occ.stuck.seat_end() {
                        make_wake_up_verdict(occ, stuck_end, exit_facts, stuck_end.is_blamed())
                    } else if occ.own_time_limit_passed {
                        make_wake_up_verdict(
                            occ,
                            SeatEndCode::TimeLimitOnSharedSeat,
                            exit_facts,
                            false,
                        )
                    } else {
                        make_wake_up_verdict(
                            occ,
                            SeatEndCode::KilledAsNeighbourOfBlockedLoop,
                            exit_facts,
                            false,
                        )
                    }
                })
                .collect();
            WakeUpExitClassification {
                verdicts,
                incident: None,
            }
        }
        ChildExitTrigger::BlockedEventLoop {
            culprit: BlockedLoopCulprit::Unknown,
            exit_facts,
        }
        | ChildExitTrigger::UnexpectedDeath { exit_facts } => classify_unexplained_wake_up_death(
            scope,
            (execution_mode, occupants_done),
            (exit_facts, UnexplainedEnd::Died),
            occupants,
        ),
        ChildExitTrigger::MemoryLimitPassed { exit_facts } => classify_unexplained_wake_up_death(
            scope,
            (execution_mode, occupants_done),
            (exit_facts, UnexplainedEnd::PassedMemoryLimit),
            occupants,
        ),
    }
}

fn uniform_wake_up_unblamed(
    occupants: &[WakeUpOccupantFacts],
    seat_end: SeatEndCode,
    exit_facts: ExitFacts,
) -> WakeUpExitClassification {
    let verdicts = occupants
        .iter()
        .map(|occ| make_wake_up_verdict(occ, seat_end, exit_facts, false))
        .collect();
    WakeUpExitClassification {
        verdicts,
        incident: None,
    }
}

/// The verdicts of the wake-ups of a child that ended as `end` with no named
/// culprit, by the rule of [`classify_unexplained_death`]. Pure.
fn classify_unexplained_wake_up_death(
    scope: ExitScope,
    (execution_mode, occupants_done): (ExecutionMode, u64),
    (exit_facts, end): (ExitFacts, UnexplainedEnd),
    occupants: &[WakeUpOccupantFacts],
) -> WakeUpExitClassification {
    let non_stuck: Vec<&WakeUpOccupantFacts> =
        occupants.iter().filter(|o| !o.stuck.is_stuck()).collect();
    let is_shared_mode = execution_mode.is_shared();

    if scope.non_stuck >= MIN_INCIDENT_SUSPECTS && is_shared_mode {
        let verdicts = occupants
            .iter()
            .map(|occ| {
                if let Some(stuck_end) = occ.stuck.seat_end() {
                    make_wake_up_verdict(occ, stuck_end, exit_facts, stuck_end.is_blamed())
                } else {
                    make_wake_up_verdict(
                        occ,
                        SeatEndCode::LostWithSharedChildProcess,
                        exit_facts,
                        false,
                    )
                }
            })
            .collect();

        let incident = if exit_facts.kind != ChildProcessExitKind::NotSeen {
            build_wake_up_incident_draft(scope, execution_mode, exit_facts, &non_stuck)
        } else {
            None
        };

        return WakeUpExitClassification { verdicts, incident };
    }

    let lone_end = scope.end_of_lone_non_stuck(occupants_done, end);
    let verdicts = occupants
        .iter()
        .map(|occ| {
            if let Some(stuck_end) = occ.stuck.seat_end() {
                make_wake_up_verdict(occ, stuck_end, exit_facts, stuck_end.is_blamed())
            } else {
                make_wake_up_verdict(occ, lone_end, exit_facts, lone_end.is_blamed())
            }
        })
        .collect();

    WakeUpExitClassification {
        verdicts,
        incident: None,
    }
}

fn make_wake_up_verdict(
    occ: &WakeUpOccupantFacts,
    seat_end: SeatEndCode,
    exit_facts: ExitFacts,
    blamed: bool,
) -> WakeUpProbationVerdict {
    let routing =
        decide_wake_up_probation(occ.current_suspect_count, occ.current_placement, seat_end);
    let requires_fresh_process = matches!(
        routing,
        WakeUpProbationRouting::KeepForFreshConfirmation { .. }
    );
    WakeUpProbationVerdict {
        workflow_run_id: occ.workflow_run_id,
        seat_end,
        exit_facts,
        blamed,
        routing,
        requires_fresh_process,
    }
}

/// The wake-up part of the incident of an exit of `scope`: the bound of
/// the suspects applies to the suspects of both kinds; none when this part
/// has no suspect.
fn build_wake_up_incident_draft(
    scope: ExitScope,
    execution_mode: ExecutionMode,
    exit_facts: ExitFacts,
    suspects: &[&WakeUpOccupantFacts],
) -> Option<ChildProcessIncidentDraft> {
    if suspects.is_empty()
        || scope.non_stuck < MIN_INCIDENT_SUSPECTS
        || scope.non_stuck > MAX_INCIDENT_SUSPECTS
    {
        return None;
    }

    let mut grouped: BTreeMap<i32, WakeUpIncidentSuspectGroup> = BTreeMap::new();
    for occ in suspects {
        let entry =
            grouped
                .entry(occ.workflow_version_id)
                .or_insert_with(|| WakeUpIncidentSuspectGroup {
                    workflow_version_id: occ.workflow_version_id,
                    workflow_name: occ.workflow_name.clone(),
                    count: 0,
                    already_suspects: 0,
                    workflow_run_ids: Vec::new(),
                    omitted_ids: 0,
                });
        entry.count = entry.count.saturating_add(1);
        if occ.current_suspect_count >= 1 {
            entry.already_suspects = entry.already_suspects.saturating_add(1);
        }
        if entry.workflow_run_ids.len() < MAX_IDS_PER_INCIDENT_GROUP {
            entry.workflow_run_ids.push(occ.workflow_run_id);
        } else {
            entry.omitted_ids = entry.omitted_ids.saturating_add(1);
        }
    }

    let suspect_count = i16::try_from(suspects.len()).ok()?;
    Some(ChildProcessIncidentDraft {
        execution_mode,
        exit_facts,
        suspect_count,
        payload: IncidentSuspectsPayload {
            groups: Vec::new(),
            workflow_groups: grouped.into_values().collect(),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_store::test_support::isolation::until_a_session_waits_for_a_lock;
    use perennial_core_store::test_support::sql;
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

    fn sample_occ(
        id: u128,
        task_name_id: i32,
        name: &str,
        suspect_count: u8,
    ) -> ChildOccupantFacts {
        ChildOccupantFacts {
            task_run_id: Uuid::from_u128(id),
            task_name_id,
            task_name: name.to_owned(),
            attempt: 1,
            max_attempts: 4,
            current_suspect_count: suspect_count,
            stuck: AttemptStuck::NotStuck,
            is_stop_requested: false,
            own_timeout_passed: false,
        }
    }

    /// A seat end that writes no attempt error ends no attempt in a verdict;
    /// the probation once wrote `ATTEMPT_LOST_SEAT_DEFECT` for it.
    #[test]
    #[should_panic(expected = "writes no attempt error")]
    fn a_verdict_for_a_seat_end_without_an_attempt_error_is_a_defect() {
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let _verdict = make_verdict(
            &sample_occ(1, 10, "app.tasks.a", 0),
            SeatEndCode::Suspended,
            sigkill,
            false,
        );
    }

    fn sample_wake_up(id: u128) -> WakeUpOccupantFacts {
        WakeUpOccupantFacts {
            workflow_run_id: Uuid::from_u128(id),
            workflow_version_id: 30,
            workflow_name: "app.flows.order".to_owned(),
            current_suspect_count: 0,
            current_placement: 1,
            stuck: WakeUpStuck::NotStuck,
            own_time_limit_passed: false,
        }
    }

    /// A shared child that held one attempt and one wake-up and died with
    /// no culprit is an unexplained death of two occupants: both are
    /// suspects, with one incident of both kinds; a blocked loop whose
    /// culprit is the attempt makes the wake-up its neighbour; the same
    /// occupants classified by kind alone would each be a lone crash.
    #[test]
    fn an_exit_of_an_attempt_and_a_wake_up_counts_both_kinds() {
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let attempts = [sample_occ(1, 10, "task", 0)];
        let wake_ups = [sample_wake_up(2)];
        let death = ChildExitTrigger::UnexpectedDeath {
            exit_facts: sigkill,
        };
        let mixed = classify_child_exit_with_wake_ups(
            ExecutionMode::SharedAsync,
            3,
            death,
            &attempts,
            &wake_ups,
        );
        assert_eq!(
            mixed.attempts[0].seat_end,
            SeatEndCode::LostWithSharedChildProcess
        );
        assert_eq!(
            mixed.wake_ups[0].seat_end,
            SeatEndCode::LostWithSharedChildProcess
        );
        let incident = mixed.incident.expect("two suspects owe an incident");
        assert_eq!(incident.suspect_count, 2);
        assert_eq!(incident.payload.groups.len(), 1);
        assert_eq!(incident.payload.workflow_groups.len(), 1);
        let alone = classify_child_exit(ExecutionMode::SharedAsync, 3, death, &attempts);
        assert_eq!(
            alone.verdicts[0].seat_end,
            SeatEndCode::LostInReusedChildProcess
        );
        assert_eq!(alone.incident, None);

        let blocked = ChildExitTrigger::BlockedEventLoop {
            culprit: BlockedLoopCulprit::Named(Uuid::from_u128(1)),
            exit_facts: sigkill,
        };
        let mixed = classify_child_exit_with_wake_ups(
            ExecutionMode::SharedAsync,
            3,
            blocked,
            &attempts,
            &wake_ups,
        );
        assert_eq!(
            mixed.attempts[0].seat_end,
            SeatEndCode::BlockedSharedEventLoop
        );
        assert_eq!(
            mixed.wake_ups[0].seat_end,
            SeatEndCode::KilledAsNeighbourOfBlockedLoop
        );
        assert_eq!(mixed.incident, None);
    }

    /// The run that held the blocked loop has an end of its own, so it is no
    /// occupant of the exit. The child named it, so the culprit is known: the
    /// attempts and the wake-ups beside it are its neighbours, with no blame,
    /// no suspect count and no incident. Only an unknown culprit makes them
    /// suspects.
    #[test]
    fn the_neighbours_of_a_named_culprit_with_an_end_of_its_own_are_no_suspects() {
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let attempts = [sample_occ(2, 10, "task", 0)];
        let wake_ups = [sample_wake_up(3)];
        let exit_by = |culprit| {
            classify_child_exit_with_wake_ups(
                ExecutionMode::SharedAsync,
                1,
                ChildExitTrigger::BlockedEventLoop {
                    culprit,
                    exit_facts: sigkill,
                },
                &attempts,
                &wake_ups,
            )
        };

        let named = exit_by(BlockedLoopCulprit::Named(Uuid::from_u128(1)));
        assert_eq!(
            named.attempts[0].seat_end,
            SeatEndCode::KilledAsNeighbourOfBlockedLoop,
            "the attempt beside the named culprit"
        );
        assert_eq!(
            named.wake_ups[0].seat_end,
            SeatEndCode::KilledAsNeighbourOfBlockedLoop,
            "the wake-up beside the named culprit"
        );
        assert!(!named.attempts[0].blamed && !named.wake_ups[0].blamed);
        assert_eq!(named.incident, None);

        let unknown = exit_by(BlockedLoopCulprit::Unknown);
        assert_eq!(
            (unknown.attempts[0].seat_end, unknown.wake_ups[0].seat_end),
            (
                SeatEndCode::LostWithSharedChildProcess,
                SeatEndCode::LostWithSharedChildProcess
            )
        );
        assert!(unknown.incident.is_some());
    }

    /// The kill of a stuck occupant names the code of what held it: its body,
    /// or the work after the return of its body. The seat end is the same.
    #[test]
    fn a_stuck_occupant_has_the_code_of_what_held_its_child() {
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        for (mode, stuck, code) in [
            (
                ExecutionMode::SharedAsync,
                AttemptStuck::InBody,
                BuiltInCode::TaskStuck,
            ),
            (
                ExecutionMode::SharedAsync,
                AttemptStuck::AfterReturn,
                BuiltInCode::TaskStuckAfterReturn,
            ),
            (
                ExecutionMode::Isolated,
                AttemptStuck::AfterReturn,
                BuiltInCode::TaskStuckAfterReturn,
            ),
        ] {
            let occupant = ChildOccupantFacts {
                stuck,
                ..sample_occ(1, 10, "stuck", 0)
            };
            let kill = ChildExitTrigger::DrainingKill {
                exit_facts: sigkill,
            };
            let verdict = classify_child_exit(mode, 0, kill, &[occupant])
                .verdicts
                .remove(0);
            assert_eq!(verdict.seat_end, SeatEndCode::StuckChildKilled);
            assert_eq!(verdict.built_in_code, code, "{mode:?} {stuck:?}");
        }
    }

    /// A wake-up whose database call did not end is not blamed, whatever ended its
    /// child: it ends by its time limit in a database call. One whose own code did
    /// not stop is blamed.
    #[test]
    fn a_wake_up_stuck_in_a_database_call_is_not_blamed_and_one_stuck_in_its_code_is() {
        let exit_facts = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        for trigger in [
            ChildExitTrigger::DrainingKill { exit_facts },
            ChildExitTrigger::BlockedEventLoop {
                culprit: BlockedLoopCulprit::Named(Uuid::from_u128(99)),
                exit_facts,
            },
            ChildExitTrigger::UnexpectedDeath { exit_facts },
        ] {
            for (stuck, seat_end, blamed) in [
                (
                    WakeUpStuck::InDatabaseCall,
                    SeatEndCode::TimeLimitInDatabaseCall,
                    false,
                ),
                (
                    WakeUpStuck::InCodeOfTheRun,
                    SeatEndCode::StuckChildKilled,
                    true,
                ),
            ] {
                let occupant = WakeUpOccupantFacts {
                    stuck,
                    ..sample_wake_up(1)
                };
                let scope = ExitScope::of(&[], std::slice::from_ref(&occupant));
                let mode = ExecutionMode::SharedAsync;
                let verdict = classify_wake_ups_in(scope, mode, 0, trigger, &[occupant])
                    .verdicts
                    .remove(0);
                assert_eq!(
                    (verdict.seat_end, verdict.blamed),
                    (seat_end, blamed),
                    "{trigger:?} {stuck:?}"
                );
            }
        }
    }

    /// The phase that the child reports says what held it.
    #[test]
    fn the_reported_phase_says_what_held_a_stuck_wake_up() {
        for (phase, stuck) in [
            (WakeUpPhase::ReplayOrUserCode, WakeUpStuck::InCodeOfTheRun),
            (WakeUpPhase::InlineStep, WakeUpStuck::InCodeOfTheRun),
            (
                WakeUpPhase::DatabaseStepUserSql,
                WakeUpStuck::InCodeOfTheRun,
            ),
            (WakeUpPhase::PerennialDbCall, WakeUpStuck::InDatabaseCall),
            (WakeUpPhase::FinalCommit, WakeUpStuck::InDatabaseCall),
        ] {
            assert_eq!(WakeUpStuck::reported_in(phase), stuck, "{phase:?}");
        }
    }

    /// An occupant that ran beside a stuck occupant was not alone when their
    /// fresh shared child died: it is a suspect, never blamed for the death,
    /// whatever the kind of the two occupants. The stuck one keeps its own
    /// verdict. One suspect owes no incident.
    #[test]
    fn a_neighbour_of_a_stuck_occupant_is_not_blamed_for_the_death_of_a_fresh_child() {
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let death = ChildExitTrigger::UnexpectedDeath {
            exit_facts: sigkill,
        };
        let mode = ExecutionMode::SharedThread;
        let stuck = ChildOccupantFacts {
            stuck: AttemptStuck::InBody,
            ..sample_occ(1, 10, "stuck", 0)
        };
        let stuck_wake_up = WakeUpOccupantFacts {
            stuck: WakeUpStuck::InCodeOfTheRun,
            ..sample_wake_up(1)
        };

        let attempts = classify_child_exit(
            mode,
            0,
            death,
            &[stuck.clone(), sample_occ(2, 20, "next", 0)],
        );
        assert_eq!(attempts.verdicts[0].seat_end, SeatEndCode::StuckChildKilled);
        assert_eq!(
            attempts.verdicts[1].seat_end,
            SeatEndCode::LostWithSharedChildProcess,
            "the attempt beside the stuck attempt was not alone"
        );
        assert!(!attempts.verdicts[1].blamed);
        assert_eq!(attempts.incident, None);

        let beside_a_wake_up = classify_child_exit_with_wake_ups(
            mode,
            0,
            death,
            &[sample_occ(2, 20, "next", 0)],
            &[stuck_wake_up],
        );
        assert_eq!(
            beside_a_wake_up.attempts[0].seat_end,
            SeatEndCode::LostWithSharedChildProcess,
            "the attempt beside the stuck wake-up was not alone"
        );
        let beside_an_attempt =
            classify_child_exit_with_wake_ups(mode, 0, death, &[stuck], &[sample_wake_up(2)]);
        assert_eq!(
            beside_an_attempt.wake_ups[0].seat_end,
            SeatEndCode::LostWithSharedChildProcess,
            "the wake-up beside the stuck attempt was not alone"
        );
        assert!(!beside_an_attempt.wake_ups[0].blamed);
        assert_eq!(beside_an_attempt.incident, None);
    }

    #[test]
    fn solo_at_once_isolates_all_suspects_with_zero_second_innocent_kills_and_code_16_confirm() {
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();

        // 1 guilty task + 9 innocent co-tenants in one shared async child process.
        let mut occupants = vec![sample_occ(1, 10, "guilty_task", 0)];
        for i in 2..=10_u128 {
            occupants.push(sample_occ(i, 20, "innocent_task", 0));
        }

        let death = classify_child_exit(
            ExecutionMode::SharedAsync,
            5,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigkill,
            },
            &occupants,
        );

        // Incident draft produced with all 10 suspects grouped cleanly.
        let incident = death
            .incident
            .expect("shared death with 10 suspects emits incident");
        assert_eq!(incident.suspect_count, 10);
        assert_eq!(incident.payload.groups.len(), 2);
        assert_eq!(incident.payload.groups[0].task_name, "guilty_task");
        assert_eq!(incident.payload.groups[0].count, 1);
        assert_eq!(incident.payload.groups[1].task_name, "innocent_task");
        assert_eq!(incident.payload.groups[1].count, 9);

        // Every single occupant goes straight solo onto ISOLATED (suspect_count 0 -> 1), NOT blamed!
        assert_eq!(death.verdicts.len(), 10);
        for v in &death.verdicts {
            assert_eq!(v.seat_end, SeatEndCode::LostWithSharedChildProcess);
            assert_eq!(
                v.built_in_code,
                BuiltInCode::AttemptLostWithSharedChildProcess
            );
            assert!(!v.blamed);
            assert_eq!(
                v.routing,
                SoloProbationDecision::IsolatedOnce {
                    next_suspect_count: 1
                }
            );
            assert!(v.routing.uses_isolated_route());
        }

        // Phase 3a: guilty task runs solo on a REUSED isolated child (occupants_done = 3) and crashes ->
        // code 16 (NOT blamed yet!), scheduled for fresh-process confirmation!
        let guilty_id = Uuid::from_u128(1);
        let mut guilty_retry2 = sample_occ(1, 10, "guilty_task", 1);
        guilty_retry2.attempt = 2;
        let reused_crash = classify_child_exit(
            ExecutionMode::Isolated,
            3,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigkill,
            },
            &[guilty_retry2],
        );
        assert!(reused_crash.incident.is_none());
        assert_eq!(reused_crash.verdicts.len(), 1);
        let v16 = &reused_crash.verdicts[0];
        assert_eq!(v16.task_run_id, guilty_id);
        assert_eq!(v16.seat_end, SeatEndCode::LostInReusedChildProcess);
        assert_eq!(
            v16.built_in_code,
            BuiltInCode::AttemptLostWhenReusedChildProcessDied
        );
        assert!(!v16.blamed);
        assert_eq!(
            v16.routing,
            SoloProbationDecision::IsolatedFreshConfirmation {
                next_suspect_count: 1
            }
        );

        // Phase 3b: guilty task runs solo on a FRESH isolated child (occupants_done = 0) and crashes ->
        // CONFIRMED GUILTY (code 8, blamed = true, isolated for life)!
        let mut guilty_retry3 = sample_occ(1, 10, "guilty_task", 1);
        guilty_retry3.attempt = 3;
        let fresh_crash = classify_child_exit(
            ExecutionMode::Isolated,
            0,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigkill,
            },
            &[guilty_retry3],
        );
        assert!(fresh_crash.incident.is_none());
        let v8 = &fresh_crash.verdicts[0];
        assert_eq!(v8.seat_end, SeatEndCode::CrashedAloneInFreshChildProcess);
        assert_eq!(v8.built_in_code, BuiltInCode::AttemptCrashedItsChildProcess);
        assert!(v8.blamed);
        assert_eq!(
            v8.routing,
            SoloProbationDecision::IsolatedForLife {
                next_suspect_count: 1
            }
        );
    }

    /// A child that passed its memory limit with one occupant in a fresh child
    /// blames that occupant with its own end (code 32), for an attempt and for
    /// a wake-up. With two occupants of a shared child both are suspects, and
    /// a reused child is no proof, as for a death. Before, the lone occupant
    /// ended `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`.
    #[test]
    fn a_memory_limit_alone_in_a_fresh_child_blames_its_occupant_with_its_own_end() {
        let memory = ExitFacts::new(ChildProcessExitKind::ExitCode, Some(81)).unwrap();
        let passed = ChildExitTrigger::MemoryLimitPassed { exit_facts: memory };
        let lone = classify_child_exit(
            ExecutionMode::SharedThread,
            0,
            passed,
            &[sample_occ(1, 10, "grows", 0)],
        );
        let verdict = &lone.verdicts[0];
        assert_eq!(
            verdict.seat_end,
            SeatEndCode::MemoryLimitAloneInFreshChildProcess
        );
        assert_eq!(
            verdict.built_in_code,
            BuiltInCode::AttemptPassedChildMemoryLimit
        );
        assert!(verdict.blamed);
        assert!(matches!(
            verdict.routing,
            SoloProbationDecision::IsolatedForLife { .. }
        ));

        let shared = classify_child_exit(
            ExecutionMode::SharedThread,
            0,
            passed,
            &[
                sample_occ(1, 10, "grows", 0),
                sample_occ(2, 11, "beside", 0),
            ],
        );
        for verdict in &shared.verdicts {
            assert_eq!(verdict.seat_end, SeatEndCode::LostWithSharedChildProcess);
            assert!(!verdict.blamed);
        }
        assert!(shared.incident.is_some());

        let reused = classify_child_exit(
            ExecutionMode::SharedThread,
            3,
            passed,
            &[sample_occ(1, 10, "grows", 0)],
        );
        assert_eq!(
            reused.verdicts[0].seat_end,
            SeatEndCode::LostInReusedChildProcess
        );

        let wake_up = classify_child_exit_with_wake_ups(
            ExecutionMode::SharedThread,
            0,
            passed,
            &[],
            &[sample_wake_up(5)],
        );
        assert_eq!(
            wake_up.wake_ups[0].seat_end,
            SeatEndCode::MemoryLimitAloneInFreshChildProcess
        );
    }

    /// A seat defect, the trigger of a child that ended at a defect of
    /// Perennial (exit 80, 84 or 72, or a protocol violation), blames nobody:
    /// a lone occupant of a fresh child ends `ATTEMPT_LOST_SEAT_DEFECT`, which
    /// is a process loss.
    #[test]
    fn a_seat_defect_alone_in_a_fresh_child_blames_nobody() {
        let core_stopped = ExitFacts::new(ChildProcessExitKind::CoreStopped, Some(80)).unwrap();
        let classified = classify_child_exit(
            ExecutionMode::Isolated,
            0,
            ChildExitTrigger::SeatDefect {
                exit_facts: core_stopped,
            },
            &[sample_occ(1, 10, "innocent", 0)],
        );
        let verdict = &classified.verdicts[0];
        assert_eq!(verdict.seat_end, SeatEndCode::SeatDefect);
        assert_eq!(verdict.built_in_code, BuiltInCode::AttemptLostSeatDefect);
        assert!(!verdict.blamed);
        assert!(verdict.built_in_code.is_process_loss());
        assert!(classified.incident.is_none());
    }

    #[test]
    fn blocked_loop_and_draining_kill_blame_culprit_and_preserve_neighbour_timeout() {
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let culprit = sample_occ(100, 1, "blocker", 0);
        let innocent = sample_occ(101, 2, "innocent", 0);
        let mut timed_out_neighbour = sample_occ(102, 2, "slow_neighbour", 0);
        timed_out_neighbour.own_timeout_passed = true;

        let res = classify_child_exit(
            ExecutionMode::SharedAsync,
            2,
            ChildExitTrigger::BlockedEventLoop {
                culprit: BlockedLoopCulprit::Named(culprit.task_run_id),
                exit_facts: sigkill,
            },
            &[culprit, innocent, timed_out_neighbour],
        );
        assert!(res.incident.is_none());
        assert_eq!(
            res.verdicts[0].seat_end,
            SeatEndCode::BlockedSharedEventLoop
        );
        assert!(res.verdicts[0].blamed);
        assert!(res.verdicts[0].routing.uses_isolated_route());

        assert_eq!(
            res.verdicts[1].seat_end,
            SeatEndCode::KilledAsNeighbourOfBlockedLoop
        );
        assert!(!res.verdicts[1].blamed);
        assert!(!res.verdicts[1].routing.uses_isolated_route());

        assert_eq!(
            res.verdicts[2].seat_end,
            SeatEndCode::TimeLimitAloneInOwnCode
        );
        assert_eq!(res.verdicts[2].built_in_code, BuiltInCode::TaskTimeout);
        assert!(!res.verdicts[2].blamed);
    }

    /// The incident waits for a row of the task names, and the holder of that row waits for a
    /// row that the incident holds. PostgreSQL ends the incident statement, which waited first,
    /// and the second try writes it.
    #[tokio::test]
    async fn an_incident_that_a_deadlock_ended_is_written_by_the_second_try() {
        let fx = TaskSendFixture::new().await;
        sql::query("UPDATE perennial.perennial_task_names SET execution_mode = 2 WHERE kind = 1")
            .execute(&fx.pool)
            .await
            .unwrap();
        let mut names: Vec<(i32, &str)> = ["plain_task", "retrying_task"]
            .into_iter()
            .map(|name| (fx.ids.task_names[name], name))
            .collect();
        names.sort_unstable();
        let [(low, low_name), (high, high_name)] = names[..] else {
            panic!("two task names");
        };
        let died = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let exit = ChildExitTrigger::UnexpectedDeath { exit_facts: died };
        let occupants = [
            sample_occ(1, low, low_name, 0),
            sample_occ(2, high, high_name, 0),
        ];
        let draft = classify_child_exit(ExecutionMode::SharedAsync, 4, exit, &occupants)
            .incident
            .expect("two suspects");
        let lock = "SELECT 1 FROM perennial.perennial_task_names WHERE task_name_id = $1 \
                    FOR NO KEY UPDATE";
        let mut holder = perennial_core_store::test_support::connect(fx.pool.url()).await;
        let holder = holder.transaction().await.unwrap();
        holder.execute(lock, &[&high]).await.unwrap();
        let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;

        let worker_id = fx.ids.worker_id;
        let (recorded, ()) = tokio::join!(
            record_child_process_incident(&fx.core, StatementLog::Off, worker_id, &draft),
            async {
                until_a_session_waits_for_a_lock(&observer).await;
                holder.execute(lock, &[&low]).await.unwrap();
                holder.commit().await.unwrap();
            }
        );
        recorded.expect("the second try writes the incident");
        let on_test: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_task_names WHERE placement = 2",
        )
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(on_test, 2);
        let ended: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_child_process_incidents")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(ended, 1);
    }

    #[tokio::test]
    async fn record_child_process_incident_writes_incident_and_kind_9_feed_event() {
        let fx = TaskSendFixture::new().await;
        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();

        let plain_task_id = fx.ids.task_names["plain_task"];
        let occ_a = sample_occ(1, plain_task_id, "plain_task", 0);
        let occ_b = sample_occ(2, plain_task_id, "plain_task", 1);
        let cls = classify_child_exit(
            ExecutionMode::SharedAsync,
            4,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigsegv,
            },
            &[occ_a, occ_b],
        );
        let draft = cls.incident.expect("2 suspects produce incident draft");
        assert_eq!(draft.payload.groups[0].already_suspects, 1);

        let recorded =
            record_child_process_incident(&fx.core, StatementLog::Off, fx.ids.worker_id, &draft)
                .await
                .unwrap();
        assert!(recorded.incident_id >= 1);

        let inc_row = sql::query(
            "SELECT worker_id, execution_mode, exit_kind, exit_value, suspect_count, suspects \
             FROM perennial.perennial_child_process_incidents WHERE incident_id = $1",
        )
        .bind(recorded.incident_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(inc_row.get::<_, i32>("worker_id"), fx.ids.worker_id);
        assert_eq!(inc_row.get::<_, i16>("execution_mode"), 2);
        assert_eq!(inc_row.get::<_, i16>("exit_kind"), 1);
        assert_eq!(inc_row.get::<_, Option<i32>>("exit_value"), Some(11));
        assert_eq!(inc_row.get::<_, i16>("suspect_count"), 2);
        let decoded: IncidentSuspectsPayload =
            serde_json::from_slice(&inc_row.get::<_, Vec<u8>>("suspects")).unwrap();
        assert_eq!(decoded.groups.len(), 1);
        assert_eq!(decoded.groups[0].count, 2);
        assert_eq!(decoded.groups[0].already_suspects, 1);

        // Kind-9 feed event written atomically in perennial_feed_pending.
        let pending_count: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_feed_pending")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(pending_count, 1);
        let events =
            perennial_core_store::feed::support::assert_pending_events_known(fx.pool.url()).await;
        assert!(
            matches!(
                events.as_slice(),
                [perennial_core_store::feed::event::FeedEvent::ChildProcessIncident(incident)]
                    if incident.worker_id == fx.ids.worker_id
                        && incident.exit_value == Some(11)
                        && incident.suspect_count == 2
                        && matches!(
                            &incident.suspects,
                            perennial_core_store::feed::event::IncidentSuspects::Groups(groups)
                                if groups.iter().map(|group| group.count()).sum::<u32>() == 2
                        )
            ),
            "the incident packs its worker, its exit value and its suspect count, and its row gives its suspects: {events:?}"
        );

        // The retention sweep removes the incident row: the suspects are the
        // only field that goes; every scalar fact stays packed.
        let _swept = sql::query("DELETE FROM perennial.perennial_child_process_incidents")
            .execute(&fx.pool)
            .await
            .unwrap();
        let after_sweep =
            perennial_core_store::feed::support::assert_pending_events_known(fx.pool.url()).await;
        assert!(
            matches!(
                after_sweep.as_slice(),
                [perennial_core_store::feed::event::FeedEvent::ChildProcessIncident(incident)]
                    if incident.worker_id == fx.ids.worker_id
                        && incident.exit_value == Some(11)
                        && incident.suspect_count == 2
                        && incident.suspects
                            == perennial_core_store::feed::event::IncidentSuspects::DroppedByRetention
            ),
            "a swept row answers DroppedByRetention for its suspects only: {after_sweep:?}"
        );
    }

    #[test]
    fn solo_at_once_wake_up_probation_zero_second_innocent_kills_and_code16_confirm() {
        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
        let make_wf =
            |id: u128, vid: i32, name: &str, suspect: u8, placement: i16| WakeUpOccupantFacts {
                workflow_run_id: Uuid::from_u128(id),
                workflow_version_id: vid,
                workflow_name: name.to_owned(),
                current_suspect_count: suspect,
                current_placement: placement,
                stuck: WakeUpStuck::NotStuck,
                own_time_limit_passed: false,
            };

        let mut occupants = vec![make_wf(1, 100, "guilty.wf", 0, 1)];
        for i in 2..=6_u128 {
            occupants.push(make_wf(i, 200, "innocent.wf", 0, 1));
        }

        let death = classify_child_exit_with_wake_ups(
            ExecutionMode::SharedAsync,
            4,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigsegv,
            },
            &[],
            &occupants,
        );
        let incident = death
            .incident
            .expect("6 shared wake-up suspects emit incident");
        assert_eq!(incident.suspect_count, 6);
        assert!(incident.payload.groups.is_empty());
        assert_eq!(incident.payload.workflow_groups.len(), 2);
        assert_eq!(
            incident.payload.workflow_groups[0].workflow_name,
            "guilty.wf"
        );
        assert_eq!(incident.payload.workflow_groups[1].count, 5);

        for v in &death.wake_ups {
            assert_eq!(v.seat_end, SeatEndCode::LostWithSharedChildProcess);
            assert!(!v.blamed);
            assert_eq!(
                v.routing,
                WakeUpProbationRouting::IsolatedOnce {
                    next_suspect_count: 1,
                    next_placement: 1
                }
            );
        }

        // All 5 innocents run solo on ISOLATED and succeed -> 0 second kills, suspect_count stays 1 in DB!
        for _innocent in 2..=6_u128 {
            let clean = decide_wake_up_probation(1, 1, SeatEndCode::Suspended);
            assert_eq!(
                clean,
                WakeUpProbationRouting::DeclaredRoute {
                    next_suspect_count: 1,
                    next_placement: 1,
                }
            );
        }

        // Guilty runs solo in a REUSED isolated child (occupants_done = 2) and crashes -> code 16!
        let reused = classify_child_exit_with_wake_ups(
            ExecutionMode::Isolated,
            2,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigsegv,
            },
            &[],
            &[make_wf(1, 100, "guilty.wf", 1, 1)],
        );
        assert!(reused.incident.is_none());
        let v16 = &reused.wake_ups[0];
        assert_eq!(v16.seat_end, SeatEndCode::LostInReusedChildProcess);
        assert!(!v16.blamed);
        assert!(v16.requires_fresh_process);

        // Guilty runs solo in a FRESH isolated child (occupants_done = 0) and crashes -> code 8 blamed!
        let fresh = classify_child_exit_with_wake_ups(
            ExecutionMode::Isolated,
            0,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigsegv,
            },
            &[],
            &[make_wf(1, 100, "guilty.wf", 1, 1)],
        );
        let v8 = &fresh.wake_ups[0];
        assert_eq!(v8.seat_end, SeatEndCode::CrashedAloneInFreshChildProcess);
        assert!(v8.blamed);
        assert_eq!(
            v8.routing,
            WakeUpProbationRouting::IsolatedForLife {
                next_suspect_count: 1
            }
        );

        // Second shared death (suspect_count 1 -> 2) latches wake_up_placement = 2 for life.
        let second_shared = decide_wake_up_probation(1, 1, SeatEndCode::LostWithSharedChildProcess);
        assert_eq!(
            second_shared,
            WakeUpProbationRouting::IsolatedForLife {
                next_suspect_count: 2
            }
        );
    }
}
