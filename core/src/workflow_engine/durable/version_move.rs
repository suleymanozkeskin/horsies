//! The version move of a durable function run (‹move_to_version›).
//!
//! The command is one transaction of `workflow_engine::lifecycle`: after the
//! run row lock, lock X(R), the command id probe and the state decision, it
//! checks the static facts of the named version and records the move:
//! `pending_version_id`, the command's event (no state change), its operator
//! command row (kind 6), the inbox item of command 6 and the wake on the route
//! of the pending version. A move to the run's current version clears a
//! pending move. The checks refuse a version that is not registered for the
//! run's workflow, a version whose run limit facts differ (a run's limit
//! place cannot change) and, for a move to another version, a version that
//! does not accept a signal that the run buffers (the move would drop it);
//! the state decision refuses a graph run.
//!
//! The next wake-up that runs the body runs the code of the pending version
//! and replays the current segment with it (`replay`): every call matches, and
//! one transaction moves the run; or the first difference refuses the move,
//! and nothing of the replay is written. The transaction that moves the run
//! checks the buffered signals again under lock X(R): a signal that arrived
//! after the move was recorded and whose name the version does not accept
//! refuses the move (a move is final only when its replay commits). A move
//! never quarantines its run. A new segment that names another version obeys the
//! same two rules ([`version_of_new_segment_in`]), and quarantines its run when
//! it breaks one: its body has ended. The move to ending clears a pending move and
//! writes the refused event with the difference "entered ending".

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod replay;

use chrono::{DateTime, Utc};

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, first_row, one_row, query_in, query_unnamed_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::WorkflowEventKind;
use crate::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::engine_clock::read_run_locked_clock_in;
use crate::workflow_engine::lifecycle::{
    insert_command_event_in, insert_command_row_in, insert_inbox_follow_up_in, CommandAnswer,
    CommandError, CommandOutcome, CommandRefusal, CommandTarget, InboxCommand, NoWriteAnswer,
    Swapped, TransitionEvent, WorkflowRunCommand, WrittenAnswer,
};
use crate::workflow_engine::quarantine::{DetailText, QuarantineDetail};
use crate::workflow_engine::signals::target_run::{
    arm_run_wake_in_tx, reroute_waiting_entry_in_tx, RunWake, TargetRunFacts,
};

pub(super) use replay::{end_wake_up_of_unsettled_move, UnsettledMove};
pub(crate) use replay::{settle_move_replay, MoveReplay, VersionPair};

static READ_TARGET_VERSION: TypedStatement = TypedStatement::new(
    "version_move_read_target_version",
    "SELECT workflow_version_id, run_limit_id, run_limit_scope \
     FROM perennial.perennial_workflow_versions WHERE workflow_id = $1 AND version = $2",
    &[ParameterType::Int4, ParameterType::Int2],
);

static READ_RUN_LIMIT_OF_VERSION: TypedStatement = TypedStatement::new(
    "version_move_read_run_limit_of_version",
    "SELECT run_limit_id, run_limit_scope \
     FROM perennial.perennial_workflow_versions WHERE workflow_version_id = $1",
    &[ParameterType::Int4],
);

/// A run's pending version move, as its row holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingMove {
    NoMove,
    ToVersion { workflow_version_id: i32 },
}

/// The run limit facts of a workflow version. A run's limit place cannot
/// change, so a move keeps them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VersionRunLimit {
    Unlimited,
    Limited { run_limit_id: i32, scope: i16 },
}

/// The version facts of a run that a command reads under its row lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunVersions {
    pub current_version_id: i32,
    pub current_run_limit: VersionRunLimit,
    pub pending: PendingMove,
}

/// The registry row of the version that a move names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TargetVersion {
    NotRegistered,
    Registered {
        workflow_version_id: i32,
        run_limit: VersionRunLimit,
    },
}

/// What a version move writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MoveTransition {
    /// The move is recorded as pending.
    Record { to_version_id: i32 },
    /// A move to the run's current version clears the pending move.
    ClearPending,
}

/// The decision of a version move from its static facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MoveDecision {
    Apply(MoveTransition),
    /// A move to that version is pending, or the run is on it with no move
    /// pending; nothing is written.
    AlreadyInTargetState,
    Refuse(CommandRefusal),
}

/// Decides a version move whose run state allows it. Pure.
pub(crate) fn decide_version_move(
    version: i16,
    versions: &RunVersions,
    target: TargetVersion,
) -> MoveDecision {
    let (to_version_id, run_limit) = match target {
        TargetVersion::NotRegistered => {
            return MoveDecision::Refuse(CommandRefusal::VersionNotRegistered { version });
        }
        TargetVersion::Registered {
            workflow_version_id,
            run_limit,
        } => (workflow_version_id, run_limit),
    };
    if run_limit != versions.current_run_limit {
        return MoveDecision::Refuse(CommandRefusal::VersionMoveChangesRunLimit { version });
    }
    match versions.pending {
        PendingMove::ToVersion {
            workflow_version_id,
        } if workflow_version_id == to_version_id => MoveDecision::AlreadyInTargetState,
        PendingMove::ToVersion { .. } if to_version_id == versions.current_version_id => {
            MoveDecision::Apply(MoveTransition::ClearPending)
        }
        PendingMove::NoMove if to_version_id == versions.current_version_id => {
            MoveDecision::AlreadyInTargetState
        }
        PendingMove::NoMove | PendingMove::ToVersion { .. } => {
            MoveDecision::Apply(MoveTransition::Record { to_version_id })
        }
    }
}

/// The version move of one command, inside the command's transaction: the
/// run row lock, lock X(R) and the command id probe are taken; the state
/// allows a move. Reads the named version, decides, and writes the move.
pub(crate) async fn move_to_version_locked_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    version: i16,
    deadline: WorkDeadline,
) -> Result<CommandOutcome, CommandError> {
    let named = read_target_version_in(tx, log, target.wake.workflow_id, version, deadline).await?;
    let nothing = |answer| Ok(CommandOutcome::NothingWritten(answer));
    let decision = match decide_version_move(version, &target.versions, named) {
        MoveDecision::Apply(MoveTransition::Record { to_version_id }) => {
            let buffered = read_signal_not_accepted_in(
                tx,
                log,
                &target.leaves.signals,
                command.target,
                to_version_id,
                deadline,
            )
            .await?;
            refuse_dropped_signal(version, to_version_id, buffered)
        }
        other @ (MoveDecision::Apply(MoveTransition::ClearPending)
        | MoveDecision::AlreadyInTargetState
        | MoveDecision::Refuse(_)) => other,
    };
    match decision {
        MoveDecision::Apply(transition) => {
            let written =
                apply_version_move_in(tx, log, command, target, transition, version, deadline)
                    .await?;
            Ok(CommandOutcome::Written(written))
        }
        MoveDecision::AlreadyInTargetState => {
            nothing(NoWriteAnswer::Answer(CommandAnswer::AlreadyInTargetState {
                state: target.standing.state(),
            }))
        }
        MoveDecision::Refuse(refusal) => nothing(NoWriteAnswer::Refused(refusal)),
    }
}

/// Whether a run buffers a signal that a version does not accept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BufferedSignals {
    /// The version accepts the name of every signal that the run buffers,
    /// or the run buffers none.
    AllAccepted,
    /// The oldest buffered signal whose name the version does not accept.
    NotAccepted { signal_name_id: i32, signal: String },
}

/// The decision of a move to another version: recorded, or refused when the
/// run buffers a signal that the version does not accept (the move would
/// drop it). Pure.
pub(crate) fn refuse_dropped_signal(
    version: i16,
    to_version_id: i32,
    buffered: BufferedSignals,
) -> MoveDecision {
    match buffered {
        BufferedSignals::AllAccepted => {
            MoveDecision::Apply(MoveTransition::Record { to_version_id })
        }
        BufferedSignals::NotAccepted { signal, .. } => {
            MoveDecision::Refuse(CommandRefusal::VersionMoveDropsBufferedSignal { version, signal })
        }
    }
}

/// Reads the oldest signal that `run` buffers in `signals_leaf` (not
/// consumed by a wait) whose name the version `to_version_id` does not
/// accept (`signal_name_ids` of its registry row). The caller holds the
/// run's lock X, so no signal arrives during the read.
async fn read_signal_not_accepted_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    run: WorkflowRunLocation,
    to_version_id: i32,
    deadline: WorkDeadline,
) -> Result<BufferedSignals, BrokerError> {
    let sql = format!(
        "SELECT s.signal_name_id, sn.name \
         FROM perennial.{signals_leaf} s \
         JOIN perennial.perennial_signal_names sn ON sn.signal_name_id = s.signal_name_id \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = $3 \
         WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 \
           AND s.consumed_by_step_seq IS NULL \
           AND NOT (s.signal_name_id = ANY (coalesce(wv.signal_name_ids, '{{}}'::integer[]))) \
         ORDER BY s.signal_seq \
         LIMIT 1",
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "version_move_read_signal_not_accepted",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &to_version_id,
        ],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(BufferedSignals::AllAccepted);
    };
    Ok(BufferedSignals::NotAccepted {
        signal_name_id: signal_column(&row, "signal_name_id")?,
        signal: signal_column(&row, "name")?,
    })
}

fn signal_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::from(RowDecodeError::Column {
            statement: "version_move_read_signal_not_accepted",
            column: name,
            cause,
        })
    })
}

/// Reads the registry row of `version` of the run's workflow.
///
/// Errors: a failed statement; a row with only one of its run limit and its
/// scope ([`BrokerError::ReadContract`]).
async fn read_target_version_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_id: i32,
    version: i16,
    deadline: WorkDeadline,
) -> Result<TargetVersion, BrokerError> {
    let statement = READ_TARGET_VERSION
        .bind()
        .value(&workflow_id)
        .value(&version)
        .finish();
    let Some(row) = first_row(query_in(tx, log, &statement, deadline).await?) else {
        return Ok(TargetVersion::NotRegistered);
    };
    let subject = || format!("version {version} of workflow {workflow_id}");
    Ok(TargetVersion::Registered {
        workflow_version_id: column(&row, &READ_TARGET_VERSION, "workflow_version_id")?,
        run_limit: run_limit_of_row(&row, &READ_TARGET_VERSION, subject)?,
    })
}

/// The run limit facts in `row` of `statement`, a registry row that `subject`
/// names. Pure.
///
/// Errors: as [`read_target_version_in`] for the row.
fn run_limit_of_row(
    row: &Row,
    statement: &TypedStatement,
    subject: impl Fn() -> String,
) -> Result<VersionRunLimit, BrokerError> {
    let limit_id: Option<i32> = column(row, statement, "run_limit_id")?;
    let scope: Option<i16> = column(row, statement, "run_limit_scope")?;
    match (limit_id, scope) {
        (None, None) => Ok(VersionRunLimit::Unlimited),
        (Some(run_limit_id), Some(scope)) => Ok(VersionRunLimit::Limited {
            run_limit_id,
            scope,
        }),
        (Some(_), None) | (None, Some(_)) => Err(ContractBreach::impossible(
            subject(),
            format!("it has the run limit {limit_id:?} with the scope {scope:?}"),
        )
        .into()),
    }
}

/// The run whose body started a new segment on a named version.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RunAtNewSegment<'a> {
    pub(crate) run: WorkflowRunLocation,
    pub(crate) workflow_id: i32,
    pub(crate) current_version_id: i32,
    pub(crate) signals_leaf: &'a str,
}

/// Whether a new segment can run on the version that it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum VersionOfNewSegment {
    RunsOn {
        workflow_version_id: i32,
    },
    /// The run stops with this quarantine.
    Refused(QuarantineDetail),
}

/// Reads whether the new segment of `at` can run on `version`, by the rules of
/// a move command: the version is registered; for another version than the one
/// of the run, its run limit facts are the same, and it accepts each signal that
/// the run buffers. The caller holds the run's lock X. Reads only.
///
/// Errors: a failed statement; a registry row that breaks its contract.
pub(crate) async fn version_of_new_segment_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    at: RunAtNewSegment<'_>,
    version: i16,
    deadline: WorkDeadline,
) -> Result<VersionOfNewSegment, BrokerError> {
    let named = read_target_version_in(tx, log, at.workflow_id, version, deadline).await?;
    let TargetVersion::Registered {
        workflow_version_id,
        run_limit,
    } = named
    else {
        return Ok(VersionOfNewSegment::Refused(
            QuarantineDetail::NewSegmentVersionNotRegistered {
                requested_version: version,
            },
        ));
    };
    if workflow_version_id == at.current_version_id {
        return Ok(VersionOfNewSegment::RunsOn {
            workflow_version_id,
        });
    }
    if run_limit != read_run_limit_of_version_in(tx, log, at.current_version_id, deadline).await? {
        return Ok(VersionOfNewSegment::Refused(
            QuarantineDetail::NewSegmentChangesRunLimit {
                requested_version: version,
            },
        ));
    }
    let buffered = read_signal_not_accepted_in(
        tx,
        log,
        at.signals_leaf,
        at.run,
        workflow_version_id,
        deadline,
    )
    .await?;
    Ok(match buffered {
        BufferedSignals::AllAccepted => VersionOfNewSegment::RunsOn {
            workflow_version_id,
        },
        BufferedSignals::NotAccepted { signal, .. } => {
            VersionOfNewSegment::Refused(QuarantineDetail::NewSegmentDropsBufferedSignal {
                requested_version: version,
                signal: DetailText::cut(&signal),
            })
        }
    })
}

/// Reads the run limit facts of the registered version `workflow_version_id`.
///
/// Errors: as [`version_of_new_segment_in`]; no such version, which the foreign
/// key of the run row rules out.
async fn read_run_limit_of_version_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    deadline: WorkDeadline,
) -> Result<VersionRunLimit, BrokerError> {
    let statement = READ_RUN_LIMIT_OF_VERSION
        .bind()
        .value(&workflow_version_id)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let row = one_row(rows, &READ_RUN_LIMIT_OF_VERSION)?;
    run_limit_of_row(&row, &READ_RUN_LIMIT_OF_VERSION, || {
        format!("workflow version {workflow_version_id}")
    })
}

/// Writes a version move: the compare-and-swap of `pending_version_id`, the
/// command's event (no state change), the operator command row, the inbox
/// item and the wake on the route of the run's next version.
async fn apply_version_move_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    transition: MoveTransition,
    version: i16,
    deadline: WorkDeadline,
) -> Result<WrittenAnswer, BrokerError> {
    let next_pending = match transition {
        MoveTransition::Record { to_version_id } => Some(to_version_id),
        MoveTransition::ClearPending => None,
    };
    let swapped = swap_pending_version_in(tx, log, command, target, next_pending, deadline).await?;
    let event = TransitionEvent::NoStateChange;
    insert_command_event_in(tx, log, command, target, event, swapped, deadline).await?;
    insert_command_row_in(tx, log, command, swapped.applied_at, deadline).await?;
    let run_id = command.target.workflow_run_id;
    insert_inbox_follow_up_in(tx, log, run_id, InboxCommand::VersionMove, deadline).await?;
    let facts = TargetRunFacts {
        wake_version_id: next_pending.unwrap_or(target.versions.current_version_id),
        ..target.wake.clone()
    };
    match arm_run_wake_in_tx(tx, log, command.target, &facts, deadline).await? {
        RunWake::Armed | RunWake::WaitsForItsStart => {}
        RunWake::NoWakeInState => {
            reroute_waiting_entry_in_tx(tx, log, command.target, &facts, deadline).await?;
        }
    }
    Ok(match transition {
        MoveTransition::Record { .. } => WrittenAnswer::VersionMoveRecorded {
            version,
            applied_at: swapped.applied_at,
        },
        MoveTransition::ClearPending => WrittenAnswer::Applied {
            applied_at: swapped.applied_at,
        },
    })
}

/// The compare-and-swap of a run's pending version on its locked row: the
/// state and the pending move that the decision read.
///
/// Errors: a failed statement; the swap changed no row, although the decision
/// read the row under its row lock ([`BrokerError::ReadContract`]). The caller
/// rolls back.
async fn swap_pending_version_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    next_pending: Option<i32>,
    deadline: WorkDeadline,
) -> Result<Swapped, BrokerError> {
    let applied_at = read_run_locked_clock_in(tx, log, deadline).await?;
    let sql = format!(
        "UPDATE perennial.{} SET pending_version_id = $4 \
         WHERE id = $1 AND retention_class_id = $2 AND state = $3 \
           AND pending_version_id IS NOT DISTINCT FROM $5 \
         RETURNING nextval('perennial.perennial_workflow_run_event_seq') AS event_seq",
        target.leaves.run
    );
    let state = target.standing.state().to_db_code();
    let read_pending = match target.versions.pending {
        PendingMove::NoMove => None,
        PendingMove::ToVersion {
            workflow_version_id,
        } => Some(workflow_version_id),
    };
    let rows = query_unnamed_in(
        tx,
        log,
        "version_move_swap_pending_version",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &command.target.workflow_run_id,
            &command.target.retention_class_id,
            &state,
            &next_pending,
            &read_pending,
        ],
        deadline,
    )
    .await?;
    let row = first_row(rows).ok_or_else(|| {
        ContractBreach::impossible(
            format!("workflow run {}", command.target.workflow_run_id),
            "the swap of its pending version changed no row under its row lock",
        )
    })?;
    Ok(Swapped {
        applied_at,
        event_seq: swap_value(&row, "event_seq")?,
        state_after: target.standing.state(),
    })
}

fn swap_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::from(crate::broker::core_rows::RowDecodeError::Column {
            statement: "version_move_swap_pending_version",
            column: name,
            cause,
        })
    })
}

/// Where the replay of a pending version first differs from the recorded
/// steps of the run's current segment, or why a pending move ended unreplayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveDifference {
    /// The code's call at this step is not the recorded call, or the code
    /// ended (returned, failed or raised) before the recorded steps ended.
    JournalMismatch { step_seq: i32 },
    /// The call at this step is the recorded call with another input.
    StepInputChanged { step_seq: i32 },
    /// The run entered ending before a wake-up replayed the move.
    EnteredEnding,
    /// The replay matched, and the run buffers a signal whose name the
    /// pending version does not accept (it arrived after the move was
    /// recorded): the move would drop it.
    BufferedSignalNotAccepted { signal_name_id: i32 },
}

impl MoveDifference {
    /// The event's `code`: the difference kind. Pure.
    pub const fn code(self) -> i16 {
        match self {
            Self::JournalMismatch { .. } => 1,
            Self::StepInputChanged { .. } => 2,
            Self::EnteredEnding => 3,
            Self::BufferedSignalNotAccepted { .. } => 4,
        }
    }

    /// The step of the first difference. Pure.
    pub const fn step_seq(self) -> Option<i32> {
        match self {
            Self::JournalMismatch { step_seq } | Self::StepInputChanged { step_seq } => {
                Some(step_seq)
            }
            Self::EnteredEnding | Self::BufferedSignalNotAccepted { .. } => None,
        }
    }

    /// The difference that a stored event holds: its `code` and the fact that
    /// its data adds after the two version ids (see [`Self::data_fact`]).
    /// `None` when the code is none of the four, or the fact is present where
    /// the difference has none or missing where it has one. Pure.
    pub(crate) const fn from_stored(code: i16, fact: Option<i32>) -> Option<Self> {
        match (code, fact) {
            (1, Some(step_seq)) => Some(Self::JournalMismatch { step_seq }),
            (2, Some(step_seq)) => Some(Self::StepInputChanged { step_seq }),
            (3, None) => Some(Self::EnteredEnding),
            (4, Some(signal_name_id)) => Some(Self::BufferedSignalNotAccepted { signal_name_id }),
            _ => None,
        }
    }

    /// The fact of the difference that the event data adds after the two
    /// version ids: the step of a step difference, the signal name id of a
    /// buffered signal. Pure.
    const fn data_fact(self) -> Option<i32> {
        match self {
            Self::JournalMismatch { step_seq } | Self::StepInputChanged { step_seq } => {
                Some(step_seq)
            }
            Self::BufferedSignalNotAccepted { signal_name_id } => Some(signal_name_id),
            Self::EnteredEnding => None,
        }
    }
}

/// The event of a version move's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VersionMoveEvent {
    /// Event kind 9: the replay matched and the run moved.
    Moved {
        from_version_id: i32,
        to_version_id: i32,
    },
    /// Event kind 8: the move was cleared with its difference.
    Refused {
        from_version_id: i32,
        to_version_id: i32,
        difference: MoveDifference,
    },
}

impl VersionMoveEvent {
    const fn kind(&self) -> WorkflowEventKind {
        match self {
            Self::Moved { .. } => WorkflowEventKind::VersionMoved,
            Self::Refused { .. } => WorkflowEventKind::VersionMoveRefused,
        }
    }

    const fn code(&self) -> Option<i16> {
        match self {
            Self::Moved { .. } => None,
            Self::Refused { difference, .. } => Some(difference.code()),
        }
    }
}

/// The event data of a version move: the run's version id, then the moved-to
/// (or refused) version id, 4 bytes each, big-endian; a refusal at a step adds
/// the step number (4 bytes), a refusal for a buffered signal the signal's
/// name id (4 bytes). The difference kind is the event's `code`. Pure.
pub(crate) fn encode_version_move_event_data(event: &VersionMoveEvent) -> Vec<u8> {
    let (from, to, fact) = match *event {
        VersionMoveEvent::Moved {
            from_version_id,
            to_version_id,
        } => (from_version_id, to_version_id, None),
        VersionMoveEvent::Refused {
            from_version_id,
            to_version_id,
            difference,
        } => (from_version_id, to_version_id, difference.data_fact()),
    };
    let mut bytes = Vec::with_capacity(12);
    bytes.extend_from_slice(&from.to_be_bytes());
    bytes.extend_from_slice(&to.to_be_bytes());
    if let Some(fact) = fact {
        bytes.extend_from_slice(&fact.to_be_bytes());
    }
    bytes
}

/// Inserts the event of a version move's end and its feed row, at the time
/// `at` that the caller read under the run lock.
pub(crate) async fn insert_version_move_event_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    events_leaf: &str,
    run: WorkflowRunLocation,
    event: &VersionMoveEvent,
    at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "WITH ev AS ( \
             INSERT INTO perennial.{events_leaf} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data \
             ) VALUES ($1, nextval('perennial.perennial_workflow_run_event_seq'), $6, NULL, \
                       $2, $3, $4, $5) \
             RETURNING workflow_run_id, seq, at, step_seq, kind, code, data \
         ) \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, nextval('perennial.perennial_feed_pending_seq'), \
                1::smallint, \
                perennial.perennial_feed_event(8::smallint, ev.workflow_run_id, NULL::uuid, ev.kind, ev.code, \
                                   ev.seq, ev.at, \
                                   perennial.perennial_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint), \
                                   NULL::text) \
         FROM ev"
    );
    let kind = event.kind().to_db_code();
    let code = event.code();
    let data = encode_version_move_event_data(event);
    let _event_rows = query_unnamed_in(
        tx,
        log,
        "version_move_insert_event",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Timestamptz,
        ],
        &[
            &run.workflow_run_id,
            &kind,
            &code,
            &run.retention_class_id,
            &data,
            &at,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod pure_tests;
#[cfg(test)]
mod tests;
