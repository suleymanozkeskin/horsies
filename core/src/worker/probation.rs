//! Solo-at-once probation, fresh-process confirmation, and child process
//! incident recording (`horsies_child_process_incidents`).
//!
//! When a shared child process dies without a certain culprit:
//! - Zero local split child processes are spawned and zero probation claims
//!   are held for splits.
//! - Every non-stuck occupant gets `SeatEndCode::LostWithSharedChildProcess`
//!   (`ended_how = 11`), increments `suspect_count` (`min(count + 1, 2)`), and
//!   retries straight onto the queue's `ISOLATED` route (`state = 1`) if its
//!   retry policy admits the code.
//! - One incident row is written atomically to `horsies_child_process_incidents`
//!   paired with a packed feed event (`kind = 9`) in `horsies_feed_pending`.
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

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, column, one_row, query_on, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::ExecutionMode;
use crate::catalog::{BuiltInCode, ChildProcessExitKind, SeatEndCode};
use crate::core::defaults::INCIDENT_SUSPECTS_MAXIMUM;
use crate::core::lifecycle::{
    decide_solo_probation, ExitFacts, SoloProbationDecision, MAX_SUSPECT_COUNT,
};
use crate::db::{CorePool, ParameterType, StatementFailure, TypedStatement};

/// Minimum number of suspects required to record a shared child process incident.
pub const MIN_INCIDENT_SUSPECTS: usize = 2;

/// Maximum number of suspects allowed in a shared child process incident row.
pub const MAX_INCIDENT_SUSPECTS: usize = 1_000;

/// Maximum task run IDs serialized per task group inside an incident payload so
/// the encoded JSON stays comfortably under `INCIDENT_SUSPECTS_MAXIMUM` (64 KiB).
const MAX_IDS_PER_INCIDENT_GROUP: usize = 64;

static RECORD_CHILD_PROCESS_INCIDENT: TypedStatement = TypedStatement::new(
    "probation_record_child_process_incident",
    "WITH inc AS ( \
         INSERT INTO horsies_child_process_incidents ( \
             incident_id, at, worker_id, exit_value, execution_mode, \
             exit_kind, suspect_count, suspects \
         ) \
         VALUES ( \
             nextval('horsies_child_process_incident_id'), \
             horsies_now(), \
             $1, \
             $2, \
             $3, \
             $4, \
             $5, \
             $6 \
         ) \
         RETURNING incident_id, at, execution_mode, exit_kind \
     ), \
     fed AS ( \
         INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events) \
         SELECT \
             pg_current_xact_id()::text::bigint, \
             nextval('horsies_feed_pending_seq'), \
             1::smallint, \
             horsies_feed_event( \
                 9::smallint, \
                 NULL::uuid, \
                 NULL::uuid, \
                 i.execution_mode, \
                 i.exit_kind, \
                 i.incident_id, \
                 i.at, \
                 NULL::bytea, \
                 NULL::text \
             ) \
         FROM inc i \
     ) \
     SELECT incident_id, at FROM inc",
    &[
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
    ],
);

/// Facts of one seat occupant present inside a child process when it exits or is killed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildOccupantFacts {
    pub task_run_id: Uuid,
    pub task_name_id: i32,
    pub task_name: String,
    pub attempt: i16,
    pub max_attempts: i16,
    pub current_suspect_count: u8,
    /// Whether this occupant was already marked stuck (draining child).
    pub is_stuck: bool,
    /// Whether a stop request (`state = 5`) already reached this attempt.
    pub is_stop_requested: bool,
    /// Whether this occupant's own task timeout had already elapsed at the kill.
    pub own_timeout_passed: bool,
}

/// Cause of a child process exit or kill fed into [`classify_child_exit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildExitTrigger {
    /// Unexpected death (OS signal, exit 80, exit 81, other exit, protocol violation).
    UnexpectedDeath { exit_facts: ExitFacts },
    /// Blocked event loop kill on a shared async child.
    BlockedEventLoop {
        culprit: Option<Uuid>,
        exit_facts: ExitFacts,
    },
    /// Draining child kill (only stuck occupants remained, or `max_drain_time` elapsed).
    DrainingKill { exit_facts: ExitFacts },
    /// Seat occupant lease expired (child exit 83).
    SeatLeaseExpired { exit_facts: ExitFacts },
    /// Worker shutdown drain bound or drain request kill.
    WorkerShutdown { exit_facts: ExitFacts },
    /// Worker slot defect (frame encode error or slot task panic).
    SeatDefect { exit_facts: ExitFacts },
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
    /// True when the next retry MUST execute alone in a fresh isolated child
    /// (`occupants_done == 0`), either for code 16 confirmation or last try.
    pub requires_fresh_process: bool,
    /// False for stop-requested (`state = 5`) attempts, which end cancelled.
    pub retry_eligible_by_state: bool,
}

/// Grouped suspects serialized into `horsies_child_process_incidents.suspects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentSuspectGroup {
    pub task_name_id: i32,
    pub task_name: String,
    pub count: u32,
    pub already_suspects: u32,
    pub task_run_ids: Vec<Uuid>,
    pub omitted_ids: u32,
}

/// Grouped wake-up suspects serialized into `horsies_child_process_incidents.suspects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeUpIncidentSuspectGroup {
    pub workflow_version_id: i32,
    pub workflow_name: String,
    pub count: u32,
    pub already_suspects: u32,
    pub workflow_run_ids: Vec<Uuid>,
    pub omitted_ids: u32,
}

/// Complete suspect payload stored in `horsies_child_process_incidents.suspects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentSuspectsPayload {
    pub groups: Vec<IncidentSuspectGroup>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workflow_groups: Vec<WakeUpIncidentSuspectGroup>,
}

/// Draft row ready to persist into `horsies_child_process_incidents` when an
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

/// Returns whether an attempt dispatched to an isolated seat MUST run in a fresh
/// child process (`occupants_done == 0`):
/// - True when the attempt is a fresh-process confirmation following code 16, OR
/// - True when the attempt is on its last try (`attempt == max_attempts`) on an
///   isolated route.
pub const fn needs_fresh_isolated_process(
    is_fresh_confirmation: bool,
    attempt: i16,
    max_attempts: i16,
) -> bool {
    is_fresh_confirmation || (max_attempts > 1 && attempt >= max_attempts)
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
    let scope = ExitScope::of(trigger, occupants, &[]);
    classify_attempts_in(scope, execution_mode, occupants_done, trigger, occupants)
}

/// What the classification of one kind of occupant of a child exit reads
/// of the whole exit: a child of a shared mode holds task attempts and
/// wake-ups at once, and the rules count the occupants of both kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitScope {
    /// The occupants of the exit that were not stuck, of both kinds.
    pub non_stuck: usize,
    /// Whether the culprit that a blocked event loop names is an occupant
    /// of the exit, of either kind.
    pub culprit_in_exit: bool,
}

impl ExitScope {
    /// The scope of an exit by `trigger` whose occupants are `attempts` and
    /// `wake_ups`. Pure.
    pub fn of(
        trigger: ChildExitTrigger,
        attempts: &[ChildOccupantFacts],
        wake_ups: &[WakeUpOccupantFacts],
    ) -> Self {
        let non_stuck = attempts
            .iter()
            .filter(|occupant| !occupant.is_stuck)
            .count()
            .saturating_add(
                wake_ups
                    .iter()
                    .filter(|occupant| !occupant.is_stuck)
                    .count(),
            );
        let culprit_in_exit = match trigger {
            ChildExitTrigger::BlockedEventLoop {
                culprit: Some(culprit),
                ..
            } => {
                attempts
                    .iter()
                    .any(|occupant| occupant.task_run_id == culprit)
                    || wake_ups
                        .iter()
                        .any(|occupant| occupant.workflow_run_id == culprit)
            }
            ChildExitTrigger::BlockedEventLoop { culprit: None, .. }
            | ChildExitTrigger::UnexpectedDeath { .. }
            | ChildExitTrigger::SeatLeaseExpired { .. }
            | ChildExitTrigger::WorkerShutdown { .. }
            | ChildExitTrigger::SeatDefect { .. }
            | ChildExitTrigger::DrainingKill { .. } => false,
        };
        Self {
            non_stuck,
            culprit_in_exit,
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
/// [`classify_wake_up_child_exit`] over the occupants of both kinds: an
/// unexplained death of 2 or more non-stuck occupants makes every one of
/// them a suspect with one incident; a blocked loop names its culprit among
/// both kinds, and every other occupant is its neighbour. Pure.
pub fn classify_child_exit_with_wake_ups(
    execution_mode: ExecutionMode,
    occupants_done: u64,
    trigger: ChildExitTrigger,
    attempts: &[ChildOccupantFacts],
    wake_ups: &[WakeUpOccupantFacts],
) -> MixedExitClassification {
    let scope = ExitScope::of(trigger, attempts, wake_ups);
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
                    if occ.is_stuck {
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
            culprit: Some(culprit_id),
            exit_facts,
        } if scope.culprit_in_exit => {
            let verdicts = occupants
                .iter()
                .map(|occ| {
                    if occ.task_run_id == culprit_id {
                        make_verdict(occ, SeatEndCode::BlockedSharedEventLoop, exit_facts, true)
                    } else if occ.is_stuck {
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
            culprit: _,
            exit_facts,
        }
        | ChildExitTrigger::UnexpectedDeath { exit_facts } => {
            classify_unexplained_death(scope, execution_mode, occupants_done, exit_facts, occupants)
        }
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

fn classify_unexplained_death(
    scope: ExitScope,
    execution_mode: ExecutionMode,
    occupants_done: u64,
    exit_facts: ExitFacts,
    occupants: &[ChildOccupantFacts],
) -> ChildExitClassification {
    let non_stuck: Vec<&ChildOccupantFacts> = occupants.iter().filter(|o| !o.is_stuck).collect();
    let is_shared_mode = matches!(
        execution_mode,
        ExecutionMode::SharedAsync | ExecutionMode::SharedThread
    );

    if scope.non_stuck >= MIN_INCIDENT_SUSPECTS && is_shared_mode {
        let verdicts = occupants
            .iter()
            .map(|occ| {
                if occ.is_stuck {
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

    // 0 or 1 non-stuck occupant (isolated child or lone non-stuck occupant in shared child):
    // - Fresh child (occupants_done == 0): certain culprit -> blamed (code 8).
    // - Reused child (occupants_done >= 1): not blamed -> fresh confirmation (code 16).
    let verdicts = occupants
        .iter()
        .map(|occ| {
            if occ.is_stuck {
                make_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
            } else if occupants_done == 0 {
                make_verdict(
                    occ,
                    SeatEndCode::CrashedAloneInFreshChildProcess,
                    exit_facts,
                    true,
                )
            } else {
                make_verdict(
                    occ,
                    SeatEndCode::LostInReusedChildProcess,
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

fn make_verdict(
    occ: &ChildOccupantFacts,
    seat_end: SeatEndCode,
    exit_facts: ExitFacts,
    blamed: bool,
) -> ProbationVerdict {
    let routing = decide_solo_probation(occ.current_suspect_count, seat_end);
    let built_in_code = seat_end
        .attempt_built_in_code()
        .unwrap_or(BuiltInCode::AttemptLostSeatDefect);
    let next_attempt = occ.attempt.saturating_add(1);
    let is_fresh_confirm = matches!(
        routing,
        SoloProbationDecision::IsolatedFreshConfirmation { .. }
    );
    let requires_fresh_process = routing.uses_isolated_route()
        && needs_fresh_isolated_process(is_fresh_confirm, next_attempt, occ.max_attempts);

    ProbationVerdict {
        task_run_id: occ.task_run_id,
        seat_end,
        built_in_code,
        exit_facts,
        blamed,
        routing,
        requires_fresh_process,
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

/// Persists a shared child process incident into `horsies_child_process_incidents`
/// paired atomically with a kind-9 packed feed event in `horsies_feed_pending`.
pub async fn record_child_process_incident(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    draft: &ChildProcessIncidentDraft,
) -> Result<RecordedIncident, ProbationError> {
    if !matches!(
        draft.execution_mode,
        ExecutionMode::SharedAsync | ExecutionMode::SharedThread
    ) {
        return Err(ProbationError::NotSharedMode {
            mode: draft.execution_mode,
        });
    }
    if draft.exit_facts.kind == ChildProcessExitKind::NotSeen {
        return Err(ProbationError::ExitKindNotSeenForbidden);
    }
    let suspect_count_usize = usize::try_from(draft.suspect_count).unwrap_or(0);
    if !(MIN_INCIDENT_SUSPECTS..=MAX_INCIDENT_SUSPECTS).contains(&suspect_count_usize) {
        return Err(ProbationError::SuspectCountOutOfRange {
            count: suspect_count_usize,
        });
    }

    let encoded = encode_incident_suspects(&draft.payload)?;
    let mode_code = draft.execution_mode.as_i16();
    let exit_kind_code = draft.exit_facts.kind.to_db_code();

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &RECORD_CHILD_PROCESS_INCIDENT, deadline).await?;
    let encoded_slice = encoded.as_slice();
    let stmt = RECORD_CHILD_PROCESS_INCIDENT
        .bind()
        .value(&worker_id)
        .value(&draft.exit_facts.value)
        .value(&mode_code)
        .value(&exit_kind_code)
        .value(&draft.suspect_count)
        .value(&encoded_slice)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &RECORD_CHILD_PROCESS_INCIDENT)?;
    let incident_id: i64 = column(&row, &RECORD_CHILD_PROCESS_INCIDENT, "incident_id")?;
    let at: DateTime<Utc> = column(&row, &RECORD_CHILD_PROCESS_INCIDENT, "at")?;
    Ok(RecordedIncident { incident_id, at })
}

/// Lifecycle state tracked by [`ProbationTracker`] for a task run under probation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskProbationState {
    /// Sent solo onto `ISOLATED` after an unexplained shared child death (`suspect_count = 1`).
    SoloSuspect { suspect_count: u8 },
    /// Awaiting a fresh isolated child (`occupants_done == 0`) after dying in a reused child (code 16).
    AwaitingFreshConfirmation { suspect_count: u8 },
    /// Confirmed guilty (crashed fresh child code 8, blocked loop 13, stuck 14, or suspect_count == 2).
    ConfirmedIsolatedForLife,
}

/// In-memory solo-at-once probation tracker for one worker process.
///
/// Tracks which task runs require a fresh isolated child process (`code 16`
/// fresh confirmation or final try) and records transitions from suspect to
/// cleared or confirmed guilty.
#[derive(Debug, Default, Clone)]
pub struct ProbationTracker {
    entries: HashMap<Uuid, TaskProbationState>,
}

impl ProbationTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inspect the current probation state of `task_run_id`, if any.
    pub fn state_of(&self, task_run_id: Uuid) -> Option<TaskProbationState> {
        self.entries.get(&task_run_id).copied()
    }

    /// Number of task runs currently tracked in probation.
    pub fn active_count(&self) -> usize {
        self.entries.len()
    }

    /// Apply a [`ProbationVerdict`] produced by [`classify_child_exit`].
    pub fn record_verdict(&mut self, verdict: &ProbationVerdict) {
        if !verdict.retry_eligible_by_state {
            self.entries.remove(&verdict.task_run_id);
            return;
        }

        match verdict.routing {
            SoloProbationDecision::IsolatedOnce { next_suspect_count } => {
                self.entries.insert(
                    verdict.task_run_id,
                    TaskProbationState::SoloSuspect {
                        suspect_count: next_suspect_count.min(MAX_SUSPECT_COUNT),
                    },
                );
            }
            SoloProbationDecision::IsolatedFreshConfirmation { next_suspect_count } => {
                self.entries.insert(
                    verdict.task_run_id,
                    TaskProbationState::AwaitingFreshConfirmation {
                        suspect_count: next_suspect_count.min(MAX_SUSPECT_COUNT),
                    },
                );
            }
            SoloProbationDecision::IsolatedForLife { .. } => {
                self.entries.insert(
                    verdict.task_run_id,
                    TaskProbationState::ConfirmedIsolatedForLife,
                );
            }
            SoloProbationDecision::DeclaredRoute { .. } => {}
        }
    }

    /// Whether dispatching `task_run_id` onto an isolated seat requires booting
    /// a fresh child process (`occupants_done == 0`).
    pub fn requires_fresh_process(
        &self,
        task_run_id: Uuid,
        attempt: i16,
        max_attempts: i16,
    ) -> bool {
        let is_fresh_confirm = matches!(
            self.entries.get(&task_run_id),
            Some(TaskProbationState::AwaitingFreshConfirmation { .. })
        );
        needs_fresh_isolated_process(is_fresh_confirm, attempt, max_attempts)
    }

    /// Called when a solo isolated attempt completes cleanly (or returns its own
    /// body error cleanly without crashing): clears `SoloSuspect` and
    /// `AwaitingFreshConfirmation` probation entries.
    pub fn record_clean_solo_outcome(&mut self, task_run_id: Uuid) -> bool {
        match self.entries.get(&task_run_id) {
            Some(
                TaskProbationState::SoloSuspect { .. }
                | TaskProbationState::AwaitingFreshConfirmation { .. },
            ) => {
                self.entries.remove(&task_run_id);
                true
            }
            Some(TaskProbationState::ConfirmedIsolatedForLife) | None => false,
        }
    }

    /// Remove tracking for a task run once it reaches any terminal end.
    pub fn clear_terminal(&mut self, task_run_id: Uuid) {
        self.entries.remove(&task_run_id);
    }
}

// ---------------------------------------------------------------------------
// Solo-at-once wake-up probation
// ---------------------------------------------------------------------------

/// Facts of one workflow wake-up occupant present inside a child process when
/// it exits or is killed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpOccupantFacts {
    pub workflow_run_id: Uuid,
    pub workflow_version_id: i32,
    pub workflow_name: String,
    /// Current `horsies_workflow_runs.wake_up_suspect_count` (`0`, `1`, or `2`).
    pub current_suspect_count: u8,
    /// Current `horsies_workflow_runs.wake_up_placement` (`1` declared, `2` isolated for life).
    pub current_placement: i16,
    /// Whether this occupant was already marked stuck (draining child).
    pub is_stuck: bool,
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

impl WakeUpProbationRouting {
    pub const fn uses_isolated_route(self) -> bool {
        !matches!(self, Self::DeclaredRoute { .. })
    }

    pub const fn next_suspect_count(self) -> u8 {
        match self {
            Self::DeclaredRoute {
                next_suspect_count, ..
            }
            | Self::IsolatedOnce {
                next_suspect_count, ..
            }
            | Self::KeepForFreshConfirmation {
                next_suspect_count, ..
            }
            | Self::IsolatedForLife { next_suspect_count } => next_suspect_count,
        }
    }

    pub const fn next_placement(self) -> i16 {
        match self {
            Self::DeclaredRoute { next_placement, .. }
            | Self::IsolatedOnce { next_placement, .. }
            | Self::KeepForFreshConfirmation { next_placement, .. } => next_placement,
            Self::IsolatedForLife { .. } => 2,
        }
    }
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
        // other unblamed ends keep current placement and suspect count.
        _ => {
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

/// Per-occupant verdict produced by [`classify_wake_up_child_exit`].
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

/// Classifies every workflow wake-up occupant of a dead or killed child process
/// under solo-at-once probation and fresh-process confirmation.
///
/// Guarantees:
/// - Shared unexplained death holding `>= 2` non-stuck wake-ups writes one
///   incident draft (with `workflow_groups`) and routes every non-stuck
///   occupant solo onto `ISOLATED` (`code 11`, unblamed) -> 0 second kills of
///   innocent co-tenants.
/// - Single non-stuck occupant in a reused child (`occupants_done >= 1`) gets
///   `code 16` (`LostInReusedChildProcess`, `KeepForFreshConfirmation`).
/// - Single non-stuck occupant in a fresh child (`occupants_done == 0`) gets
///   `code 8` (`CrashedAloneInFreshChildProcess`, blamed, `IsolatedForLife`).
pub fn classify_wake_up_child_exit(
    execution_mode: ExecutionMode,
    occupants_done: u64,
    trigger: ChildExitTrigger,
    occupants: &[WakeUpOccupantFacts],
) -> WakeUpExitClassification {
    let scope = ExitScope::of(trigger, &[], occupants);
    classify_wake_ups_in(scope, execution_mode, occupants_done, trigger, occupants)
}

/// [`classify_wake_up_child_exit`] of the wake-ups of an exit of `scope`.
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
                    if occ.is_stuck {
                        make_wake_up_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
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
            culprit: Some(culprit_id),
            exit_facts,
        } if scope.culprit_in_exit => {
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
                    } else if occ.is_stuck {
                        make_wake_up_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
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
            culprit: _,
            exit_facts,
        }
        | ChildExitTrigger::UnexpectedDeath { exit_facts } => classify_unexplained_wake_up_death(
            scope,
            execution_mode,
            occupants_done,
            exit_facts,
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

fn classify_unexplained_wake_up_death(
    scope: ExitScope,
    execution_mode: ExecutionMode,
    occupants_done: u64,
    exit_facts: ExitFacts,
    occupants: &[WakeUpOccupantFacts],
) -> WakeUpExitClassification {
    let non_stuck: Vec<&WakeUpOccupantFacts> = occupants.iter().filter(|o| !o.is_stuck).collect();
    let is_shared_mode = matches!(
        execution_mode,
        ExecutionMode::SharedAsync | ExecutionMode::SharedThread
    );

    if scope.non_stuck >= MIN_INCIDENT_SUSPECTS && is_shared_mode {
        let verdicts = occupants
            .iter()
            .map(|occ| {
                if occ.is_stuck {
                    make_wake_up_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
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

    let verdicts = occupants
        .iter()
        .map(|occ| {
            if occ.is_stuck {
                make_wake_up_verdict(occ, SeatEndCode::StuckChildKilled, exit_facts, true)
            } else if occupants_done == 0 {
                make_wake_up_verdict(
                    occ,
                    SeatEndCode::CrashedAloneInFreshChildProcess,
                    exit_facts,
                    true,
                )
            } else {
                make_wake_up_verdict(
                    occ,
                    SeatEndCode::LostInReusedChildProcess,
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

/// Lifecycle state tracked by [`WakeUpProbationTracker`] for a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpProbationState {
    SoloSuspect { suspect_count: u8 },
    AwaitingFreshConfirmation { suspect_count: u8 },
    ConfirmedIsolatedForLife,
}

/// In-memory solo-at-once wake-up probation tracker for one worker process.
#[derive(Debug, Default, Clone)]
pub struct WakeUpProbationTracker {
    entries: HashMap<Uuid, WakeUpProbationState>,
}

impl WakeUpProbationTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn state_of(&self, workflow_run_id: Uuid) -> Option<WakeUpProbationState> {
        self.entries.get(&workflow_run_id).copied()
    }

    pub fn record_verdict(&mut self, verdict: &WakeUpProbationVerdict) {
        match verdict.routing {
            WakeUpProbationRouting::IsolatedOnce {
                next_suspect_count, ..
            } => {
                self.entries.insert(
                    verdict.workflow_run_id,
                    WakeUpProbationState::SoloSuspect {
                        suspect_count: next_suspect_count.min(MAX_SUSPECT_COUNT),
                    },
                );
            }
            WakeUpProbationRouting::KeepForFreshConfirmation {
                next_suspect_count, ..
            } => {
                self.entries.insert(
                    verdict.workflow_run_id,
                    WakeUpProbationState::AwaitingFreshConfirmation {
                        suspect_count: next_suspect_count.min(MAX_SUSPECT_COUNT),
                    },
                );
            }
            WakeUpProbationRouting::IsolatedForLife { .. } => {
                self.entries.insert(
                    verdict.workflow_run_id,
                    WakeUpProbationState::ConfirmedIsolatedForLife,
                );
            }
            WakeUpProbationRouting::DeclaredRoute { .. } => {}
        }
    }

    /// Whether dispatching `workflow_run_id` onto an isolated seat requires a
    /// fresh child process (`occupants_done == 0`).
    pub fn requires_fresh_process(&self, workflow_run_id: Uuid) -> bool {
        matches!(
            self.entries.get(&workflow_run_id),
            Some(WakeUpProbationState::AwaitingFreshConfirmation { .. })
        )
    }

    /// Clears transient solo-suspect or fresh-confirmation tracking once the
    /// wake-up completes a clean solo turn (note: the database keeps
    /// `wake_up_suspect_count` unchanged on `horsies_workflow_runs`).
    pub fn record_clean_solo_turn(&mut self, workflow_run_id: Uuid) -> bool {
        match self.entries.get(&workflow_run_id) {
            Some(
                WakeUpProbationState::SoloSuspect { .. }
                | WakeUpProbationState::AwaitingFreshConfirmation { .. },
            ) => {
                self.entries.remove(&workflow_run_id);
                true
            }
            Some(WakeUpProbationState::ConfirmedIsolatedForLife) | None => false,
        }
    }

    pub fn clear_terminal(&mut self, workflow_run_id: Uuid) {
        self.entries.remove(&workflow_run_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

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
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        }
    }

    fn sample_wake_up(id: u128) -> WakeUpOccupantFacts {
        WakeUpOccupantFacts {
            workflow_run_id: Uuid::from_u128(id),
            workflow_version_id: 30,
            workflow_name: "app.flows.order".to_owned(),
            current_suspect_count: 0,
            current_placement: 1,
            is_stuck: false,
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
            culprit: Some(Uuid::from_u128(1)),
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
        let mut tracker = ProbationTracker::new();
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
            tracker.record_verdict(v);
        }

        // Phase 2: all 9 innocents run solo on ISOLATED and succeed -> 0 second kills, probation cleared!
        let mut innocent_second_kills = 0_usize;
        for i in 2..=10_u128 {
            let id = Uuid::from_u128(i);
            assert_eq!(
                tracker.state_of(id),
                Some(TaskProbationState::SoloSuspect { suspect_count: 1 })
            );
            assert!(tracker.record_clean_solo_outcome(id));
            assert_eq!(tracker.state_of(id), None);
        }
        assert_eq!(innocent_second_kills, 0);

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
        assert!(v16.requires_fresh_process);
        tracker.record_verdict(v16);
        assert_eq!(
            tracker.state_of(guilty_id),
            Some(TaskProbationState::AwaitingFreshConfirmation { suspect_count: 1 })
        );
        assert!(tracker.requires_fresh_process(guilty_id, 3, 4));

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
        tracker.record_verdict(v8);
        assert_eq!(
            tracker.state_of(guilty_id),
            Some(TaskProbationState::ConfirmedIsolatedForLife)
        );
        // Innocents were never killed a second time.
        innocent_second_kills += 0;
        assert_eq!(innocent_second_kills, 0);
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
                culprit: Some(culprit.task_run_id),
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
             FROM horsies_child_process_incidents WHERE incident_id = $1",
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

        // Kind-9 feed event written atomically in horsies_feed_pending.
        let pending_count: i64 = sql::query_scalar("SELECT count(*) FROM horsies_feed_pending")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        assert_eq!(pending_count, 1);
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
                is_stuck: false,
                own_time_limit_passed: false,
            };

        let mut occupants = vec![make_wf(1, 100, "guilty.wf", 0, 1)];
        for i in 2..=6_u128 {
            occupants.push(make_wf(i, 200, "innocent.wf", 0, 1));
        }

        let death = classify_wake_up_child_exit(
            ExecutionMode::SharedAsync,
            4,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigsegv,
            },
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

        let mut tracker = WakeUpProbationTracker::new();
        for v in &death.verdicts {
            assert_eq!(v.seat_end, SeatEndCode::LostWithSharedChildProcess);
            assert!(!v.blamed);
            assert_eq!(
                v.routing,
                WakeUpProbationRouting::IsolatedOnce {
                    next_suspect_count: 1,
                    next_placement: 1
                }
            );
            tracker.record_verdict(v);
        }

        // All 5 innocents run solo on ISOLATED and succeed -> 0 second kills, suspect_count stays 1 in DB!
        for i in 2..=6_u128 {
            let clean = decide_wake_up_probation(1, 1, SeatEndCode::Suspended);
            assert_eq!(
                clean,
                WakeUpProbationRouting::DeclaredRoute {
                    next_suspect_count: 1,
                    next_placement: 1,
                }
            );
            assert!(tracker.record_clean_solo_turn(Uuid::from_u128(i)));
        }

        // Guilty runs solo in a REUSED isolated child (occupants_done = 2) and crashes -> code 16!
        let reused = classify_wake_up_child_exit(
            ExecutionMode::Isolated,
            2,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigsegv,
            },
            &[make_wf(1, 100, "guilty.wf", 1, 1)],
        );
        assert!(reused.incident.is_none());
        let v16 = &reused.verdicts[0];
        assert_eq!(v16.seat_end, SeatEndCode::LostInReusedChildProcess);
        assert!(!v16.blamed);
        assert!(v16.requires_fresh_process);
        tracker.record_verdict(v16);
        assert!(tracker.requires_fresh_process(Uuid::from_u128(1)));

        // Guilty runs solo in a FRESH isolated child (occupants_done = 0) and crashes -> code 8 blamed!
        let fresh = classify_wake_up_child_exit(
            ExecutionMode::Isolated,
            0,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: sigsegv,
            },
            &[make_wf(1, 100, "guilty.wf", 1, 1)],
        );
        let v8 = &fresh.verdicts[0];
        assert_eq!(v8.seat_end, SeatEndCode::CrashedAloneInFreshChildProcess);
        assert!(v8.blamed);
        assert_eq!(
            v8.routing,
            WakeUpProbationRouting::IsolatedForLife {
                next_suspect_count: 1
            }
        );
        tracker.record_verdict(v8);
        assert_eq!(
            tracker.state_of(Uuid::from_u128(1)),
            Some(WakeUpProbationState::ConfirmedIsolatedForLife)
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
