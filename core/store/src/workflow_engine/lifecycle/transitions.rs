//! The writes of a command on a workflow run: the locked read of its target,
//! and the transaction body of each transition that `decide` chose.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::decide::{
    IntendedEnd, QuarantineChange, QuarantineFacts, RunStanding, Transition, TransitionEvent,
};
use super::record::{
    encode_command_event_data, insert_command_row_in, CommandEventData, OperatorCommandKind,
};
use super::{CommandIssuer, WorkflowRunCommand};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, first_row, query_in, query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::workflow_engine::args_merge::encode_step_error_envelope;
use crate::workflow_engine::engine_clock::read_run_locked_clock_in;
use crate::workflow_engine::signals::target_run::{
    arm_run_wake_in_tx, decode_target_run_facts, RunLimitHold, RunWake, TargetRunFacts,
};
use crate::workflow_engine::signals::{
    lock_run_exclusive_in, workflow_run_leaves_in, WorkflowRunLeaves,
};
use crate::workflow_engine::version_move::{
    insert_version_move_event_in, MoveDifference, PendingMove, RunVersions, VersionMoveEvent,
    VersionRunLimit,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::{
    EndingTaskPolicy, PauseReason, QuarantineReason, WakeUpQueueState, WorkflowEventKind,
    WorkflowFailureCause, WorkflowRunState,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::defaults::LOCK_NS_LIMIT_KEY;
use perennial_core_model::core::id_texts::QuarantineId;

static DELETE_CURRENT_QUARANTINE: TypedStatement = TypedStatement::new(
    "workflow_command_delete_current_quarantine",
    "DELETE FROM perennial.perennial_workflow_run_quarantines \
     WHERE quarantine_reason = $1 AND workflow_version_id = $2 AND quarantined_at = $3 \
       AND workflow_run_id = $4 \
     RETURNING workflow_run_id",
    &[
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Uuid,
    ],
);

static NOTICE_STATE_CHANGE: TypedStatement = TypedStatement::new(
    "workflow_command_notice_state_change",
    "INSERT INTO perennial.perennial_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT DISTINCT w.target_id, $2, 0, 2::smallint, 2::smallint \
     FROM perennial.perennial_run_change_waiters w \
     WHERE w.target_id = $1 AND w.target_kind = 2 AND w.fact_kind = 2 \
     ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING",
    &[ParameterType::Uuid, ParameterType::Timestamptz],
);

static OWE_RUN_CHANGE: TypedStatement = TypedStatement::new(
    "workflow_command_owe_run_change",
    "SELECT perennial.perennial_owe_run_change($1)",
    &[ParameterType::Uuid],
);

static INSERT_INBOX_COMMAND: TypedStatement = TypedStatement::new(
    "workflow_command_insert_inbox_command",
    "INSERT INTO perennial.perennial_workflow_run_inbox ( \
         workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
         kind, outcome_kind, command, fact_kind, ending_task_policy \
     ) VALUES ( \
         $1, pg_catalog.nextval('perennial.perennial_workflow_run_inbox_seq'::regclass), NULL, NULL, NULL, \
         4::smallint, NULL, $2, NULL, $3 \
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

static READ_WAKE_UP_ENTRY_STATE: TypedStatement = TypedStatement::new(
    "workflow_command_read_wake_up_entry_state",
    "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
    &[ParameterType::Uuid],
);

static LOCK_LIMIT_KEY: TypedStatement = TypedStatement::new(
    "workflow_command_lock_limit_key",
    "SELECT pg_advisory_xact_lock($1, perennial.perennial_run_limit_lock_key($2, $3))",
    &[
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Uuid,
    ],
);

static LOCK_WAKE_UP_ENTRY: TypedStatement = TypedStatement::new(
    "workflow_command_lock_wake_up_entry",
    "SELECT state, route_id FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE",
    &[ParameterType::Uuid],
);

static REMOVE_LIMIT_WAITER: TypedStatement = TypedStatement::new(
    "workflow_command_remove_limit_waiter",
    "SELECT perennial.perennial_run_limit_remove_waiter_locked($1, $2, $3)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
    ],
);

static ENTRY_LEAVES_ITS_LIMIT: TypedStatement = TypedStatement::new(
    "workflow_command_entry_leaves_its_limit",
    "UPDATE perennial.perennial_wake_up_queue \
     SET state = 1::smallint, due_at = perennial.perennial_now(), parked_at = NULL, limit_wait_seq = NULL, \
         arrives_at = NULL, deadline = NULL \
     WHERE workflow_run_id = $1 AND state IN (6, 7) \
     RETURNING route_id",
    &[ParameterType::Uuid],
);

static OWE_ROUTE_NOTICE: TypedStatement = TypedStatement::new(
    "workflow_command_owe_route_notice",
    "SELECT perennial.perennial_owe_notice('perennial_route_' || $1::int4::text, $2::text)",
    &[ParameterType::Int4, ParameterType::Text],
);

/// The first statement of a command's transaction.
pub(crate) fn first_statement() -> &'static TypedStatement {
    &READ_WAKE_UP_ENTRY_STATE
}

/// The `perennial_workflow_run_inbox.command` code of a command's follow-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxCommand {
    Pause,
    Resume,
    Cancel(EndingTaskPolicy),
    Unblock,
    Fail(EndingTaskPolicy),
    /// A version move recorded or cleared: it wakes the run, which replays
    /// on the pending version (or runs its own version again).
    VersionMove,
}

impl InboxCommand {
    const fn code(self) -> i16 {
        match self {
            Self::Pause => 1,
            Self::Resume => 2,
            Self::Cancel(_) => 3,
            Self::Unblock => 4,
            Self::Fail(_) => 5,
            Self::VersionMove => 6,
        }
    }

    const fn policy_code(self) -> Option<i16> {
        match self {
            Self::Cancel(policy) | Self::Fail(policy) => Some(policy.to_db_code()),
            Self::Pause | Self::Resume | Self::Unblock | Self::VersionMove => None,
        }
    }
}

/// Inserts the inbox item of a command's follow-up.
pub async fn insert_inbox_follow_up_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    follow_up: InboxCommand,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (code, policy) = (follow_up.code(), follow_up.policy_code());
    let inbox = INSERT_INBOX_COMMAND
        .bind()
        .value(&workflow_run_id)
        .value(&code)
        .value(&policy)
        .finish();
    let _inbox_rows = query_in(tx, log, &inbox, deadline).await?;
    Ok(())
}

/// The follow-up of a transition, which the next wake-up runs.
const fn inbox_command(transition: &Transition, stored_policy: EndingTaskPolicy) -> InboxCommand {
    match transition {
        Transition::Pause => InboxCommand::Pause,
        Transition::Resume(_) => InboxCommand::Resume,
        Transition::Unblock { .. } => InboxCommand::Unblock,
        Transition::EnterEnding {
            end: IntendedEnd::Failed,
            policy,
            ..
        } => InboxCommand::Fail(*policy),
        Transition::EnterEnding {
            end: IntendedEnd::Cancelled,
            policy,
            ..
        }
        | Transition::CancelQuarantineWhileEnding { policy, .. } => InboxCommand::Cancel(*policy),
        Transition::WidenEndingPolicy => InboxCommand::Cancel(stored_policy),
    }
}

/// The run that a command names, read under its row lock and lock X(R).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandTarget {
    pub leaves: WorkflowRunLeaves,
    pub standing: RunStanding,
    pub wake: TargetRunFacts,
    /// The run's version, its run limit facts and its pending version move.
    pub versions: RunVersions,
    /// Whether the run's wake-up entry waits at its run limit: read with no
    /// lock before the limit key lock; a cancel and a fail take that lock.
    pub limit_wait: LimitWait,
}

/// Whether a run waits at its run limit: in the wait line of its limit key,
/// or for its arrival there when it is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitWait {
    NotWaiting,
    /// The run's entry waited for a place or for its arrival when it was read.
    /// Its limit key lock is held, so no other transaction gives it a place.
    WaitsAtItsLimit {
        run_limit_id: i32,
        limit_key_digest: Uuid,
    },
}

/// Reads and locks the command's target: the run row lock, lock X(R), and for
/// a cancel or a fail of a run that waits at its run limit, its limit key lock.
pub(crate) async fn read_and_lock_target(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    deadline: WorkDeadline,
) -> Result<Result<CommandTarget, WorkflowAbsenceReason>, BrokerError> {
    let location = command.target;
    let absent_id = (location.workflow_run_id, location.retention_class_id);
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        let reason =
            classify_absent_run_in(tx, log, absent_id, LeafPresence::Missing, deadline).await?;
        return Ok(Err(reason));
    };
    let Some(row) = read_run_row_for_update(tx, log, &leaves, location, deadline).await? else {
        let reason =
            classify_absent_run_in(tx, log, absent_id, LeafPresence::Present, deadline).await?;
        return Ok(Err(reason));
    };
    let wake = decode_target_run_facts(&row)?;
    let standing = decode_standing(&row, location.workflow_run_id)?;
    let versions = decode_run_versions(&row, location.workflow_run_id)?;
    lock_run_exclusive_in(tx, log, location.workflow_run_id, deadline).await?;
    let limit_wait = match command.action {
        super::WorkflowRunCommandAction::Cancel { .. }
        | super::WorkflowRunCommandAction::Fail { .. } => {
            lock_limit_key_of_waiting_run(tx, log, location, &wake, deadline).await?
        }
        super::WorkflowRunCommandAction::Pause
        | super::WorkflowRunCommandAction::Resume
        | super::WorkflowRunCommandAction::Unblock { .. }
        | super::WorkflowRunCommandAction::MoveToVersion { .. } => LimitWait::NotWaiting,
    };
    Ok(Ok(CommandTarget {
        leaves,
        standing,
        wake,
        versions,
        limit_wait,
    }))
}

async fn read_run_row_for_update(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<Row>, BrokerError> {
    let sql = format!(
        "SELECT w.state, w.form, wv.workflow_id, wf.name AS workflow_name, \
                coalesce(w.pending_version_id, w.workflow_version_id) AS wake_version_id, \
                w.root_workflow_run_id, w.wake_up_placement, w.start_priority, w.run_limit_id, \
                w.limit_key_digest, w.end_window_ends_at, w.ended_at, w.workflow_version_id, \
                w.quarantine_reason, w.quarantine_event_seq, w.quarantined_at, \
                w.ending_task_policy, w.pending_version_id, \
                w.wake_up_generation IS NOT NULL AS began, \
                wv.run_limit_id AS version_run_limit_id, \
                wv.run_limit_scope AS version_run_limit_scope \
         FROM perennial.{} w \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE w.id = $1 AND w.retention_class_id = $2 FOR UPDATE OF w",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "workflow_command_lock_run",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await?;
    Ok(first_row(rows))
}

fn row_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::from(perennial_core_db::db::row_decode::RowDecodeError::Column {
            statement: "workflow_command_lock_run",
            column: name,
            cause,
        })
    })
}

/// Decodes the standing of a run from its row. The row's CHECKs fix which
/// facts each state carries.
///
/// Errors: a column that does not decode; a code outside its CHECK, or a state
/// without the facts that its CHECK requires ([`BrokerError::ReadContract`]).
fn decode_standing(row: &Row, run_id: Uuid) -> Result<RunStanding, BrokerError> {
    let outside = |column: &'static str, found: i16| {
        ContractBreach::outside_its_set(format!("workflow run {run_id}"), column, found)
    };
    let code: i16 = row_value(row, "state")?;
    let state = WorkflowRunState::from_db_code(code).ok_or_else(|| outside("state", code))?;
    let lacks = |fact: &'static str| {
        ContractBreach::fact_missing(format!("workflow run {run_id} in state {state:?}"), fact)
    };
    let quarantine = || -> Result<QuarantineFacts, BrokerError> {
        let reason: Option<i16> = row_value(row, "quarantine_reason")?;
        let seq: Option<i64> = row_value(row, "quarantine_event_seq")?;
        let at: Option<DateTime<Utc>> = row_value(row, "quarantined_at")?;
        let (Some(reason), Some(seq), Some(quarantined_at)) = (reason, seq, at) else {
            return Err(lacks("current quarantine").into());
        };
        Ok(QuarantineFacts {
            id: QuarantineId::from_event_seq(seq),
            reason: QuarantineReason::from_db_code(reason)
                .ok_or_else(|| outside("quarantine reason", reason))?,
            quarantined_at,
            workflow_version_id: row_value(row, "workflow_version_id")?,
        })
    };
    let policy = || -> Result<EndingTaskPolicy, BrokerError> {
        let code: Option<i16> = row_value(row, "ending_task_policy")?;
        let code = code.ok_or_else(|| lacks("ending policy"))?;
        let policy = EndingTaskPolicy::from_db_code(code);
        Ok(policy.ok_or_else(|| outside("ending policy", code))?)
    };
    Ok(match state {
        WorkflowRunState::Active => RunStanding::Active,
        WorkflowRunState::Paused => RunStanding::Paused,
        WorkflowRunState::Quarantined => RunStanding::Quarantined(quarantine()?),
        WorkflowRunState::QuarantinedWhilePaused => {
            RunStanding::QuarantinedWhilePaused(quarantine()?)
        }
        WorkflowRunState::Ending => RunStanding::Ending { policy: policy()? },
        WorkflowRunState::QuarantinedWhileEnding => RunStanding::QuarantinedWhileEnding {
            quarantine: quarantine()?,
            policy: policy()?,
        },
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => {
            let ended_at: Option<DateTime<Utc>> = row_value(row, "ended_at")?;
            RunStanding::Ended {
                state,
                ended_at: ended_at.ok_or_else(|| lacks("end time"))?,
            }
        }
    })
}

/// Decodes the run's version facts from its row.
///
/// Errors: a column that does not decode; a run limit with no scope, or a
/// scope with no run limit ([`BrokerError::ReadContract`]).
fn decode_run_versions(row: &Row, run_id: Uuid) -> Result<RunVersions, BrokerError> {
    let pending: Option<i32> = row_value(row, "pending_version_id")?;
    let limit_id: Option<i32> = row_value(row, "version_run_limit_id")?;
    let scope: Option<i16> = row_value(row, "version_run_limit_scope")?;
    let current_run_limit = match (limit_id, scope) {
        (None, None) => VersionRunLimit::Unlimited,
        (Some(run_limit_id), Some(scope)) => VersionRunLimit::Limited {
            run_limit_id,
            scope,
        },
        (Some(_), None) | (None, Some(_)) => {
            return Err(ContractBreach::impossible(
                format!("the version of workflow run {run_id}"),
                format!("it has the run limit {limit_id:?} with the scope {scope:?}"),
            )
            .into())
        }
    };
    Ok(RunVersions {
        current_version_id: row_value(row, "workflow_version_id")?,
        current_run_limit,
        pending: match pending {
            None => PendingMove::NoMove,
            Some(workflow_version_id) => PendingMove::ToVersion {
                workflow_version_id,
            },
        },
    })
}

/// A command that ends a run whose wake-up entry waits at its run limit takes
/// the run's limit key lock after lock X(R), before its first in-flight row.
/// The entry is read with no lock: an entry that took its place meanwhile is
/// waiting or claimed, and the command then wakes the run as usual.
async fn lock_limit_key_of_waiting_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    wake: &TargetRunFacts,
    deadline: WorkDeadline,
) -> Result<LimitWait, BrokerError> {
    let RunLimitHold::Limited {
        run_limit_id,
        limit_key_digest,
    } = wake.run_limit
    else {
        return Ok(LimitWait::NotWaiting);
    };
    let read = READ_WAKE_UP_ENTRY_STATE
        .bind()
        .value(&location.workflow_run_id)
        .finish();
    let rows = query_in(tx, log, &read, deadline).await?;
    match entry_at_limit(first_row(rows).as_ref(), &READ_WAKE_UP_ENTRY_STATE)? {
        EntryAtLimit::InTheWaitLine | EntryAtLimit::ArrivesWhenDue => {}
        EntryAtLimit::PastItsLimit => return Ok(LimitWait::NotWaiting),
    }
    let lock = LOCK_LIMIT_KEY
        .bind()
        .value(&LOCK_NS_LIMIT_KEY)
        .value(&run_limit_id)
        .value(&limit_key_digest)
        .finish();
    let _locked_rows = query_in(tx, log, &lock, deadline).await?;
    Ok(LimitWait::WaitsAtItsLimit {
        run_limit_id,
        limit_key_digest,
    })
}

/// How the wake-up entry of a limited run stands at the run's limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryAtLimit {
    /// A waiter row of the limit key names the run.
    InTheWaitLine,
    /// The entry arrives at the limit when it is due; no row of the limit key
    /// names the run.
    ArrivesWhenDue,
    /// The entry is claimable or claimed, or the run has no entry.
    PastItsLimit,
}

/// Decodes the column `state` of the entry row that `statement` read. Pure.
///
/// Errors: a state outside the closed set.
fn entry_at_limit(
    entry: Option<&Row>,
    statement: &'static TypedStatement,
) -> Result<EntryAtLimit, RowDecodeError> {
    let Some(entry) = entry else {
        return Ok(EntryAtLimit::PastItsLimit);
    };
    let code: i16 = column(entry, statement, "state")?;
    match WakeUpQueueState::from_db_code(code) {
        Some(WakeUpQueueState::WaitsForLimitPlace) => Ok(EntryAtLimit::InTheWaitLine),
        Some(WakeUpQueueState::ArrivesWhenDue) => Ok(EntryAtLimit::ArrivesWhenDue),
        Some(WakeUpQueueState::Waiting | WakeUpQueueState::Claimed) => {
            Ok(EntryAtLimit::PastItsLimit)
        }
        None => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("a wake-up entry has the state {code}, outside its CHECK"),
        }),
    }
}

/// Applies a transition: the compare-and-swap, the quarantine row, the event,
/// the state change notice, the command row, the inbox item and the wake.
/// Returns the command's time.
#[compiled_once]
pub(crate) async fn apply_transition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    transition: &Transition,
    deadline: WorkDeadline,
) -> Result<DateTime<Utc>, BrokerError> {
    let swapped = compare_and_swap_in(tx, log, command, target, transition, deadline).await?;
    refuse_pending_move_at_ending_in(tx, log, command, target, transition, swapped, deadline)
        .await?;
    if let QuarantineChange::Lifted(quarantine) = transition.quarantine_change() {
        delete_current_quarantine_in(
            tx,
            log,
            command.target.workflow_run_id,
            &quarantine,
            deadline,
        )
        .await?;
    }
    let event = transition.event(command.issuer);
    insert_command_event_in(tx, log, command, target, event, swapped, deadline).await?;
    match event {
        TransitionEvent::StateChange(_) => {
            Box::pin(notice_state_change_in(
                tx,
                log,
                command.target.workflow_run_id,
                swapped.applied_at,
                deadline,
            ))
            .await?;
        }
        TransitionEvent::NoStateChange => {}
    }
    insert_command_row_in(tx, log, command, swapped.applied_at, deadline).await?;
    let stored_policy = match target.standing {
        RunStanding::Ending { policy } => policy,
        RunStanding::Active
        | RunStanding::Paused
        | RunStanding::Quarantined(_)
        | RunStanding::QuarantinedWhilePaused(_)
        | RunStanding::QuarantinedWhileEnding { .. }
        | RunStanding::Ended { .. } => EndingTaskPolicy::IncludeRunning,
    };
    let follow_up = inbox_command(transition, widen_to(transition, stored_policy));
    insert_inbox_follow_up_in(tx, log, command.target.workflow_run_id, follow_up, deadline).await?;
    wake_after_transition_in(tx, log, command, target, transition, deadline).await?;
    Ok(swapped.applied_at)
}

/// The two notices that a state change owes: the change notice row for the durable runs that wait
/// for the state, when a waiter exists, and `run_change` for the callers that wait for it (always).
pub async fn notice_state_change_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    applied_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let notice = NOTICE_STATE_CHANGE
        .bind()
        .value(&workflow_run_id)
        .value(&applied_at)
        .finish();
    let _noticed_rows = query_in(tx, log, &notice, deadline).await?;
    let owe = OWE_RUN_CHANGE.bind().value(&workflow_run_id).finish();
    let _owed_rows = query_in(tx, log, &owe, deadline).await?;
    Ok(())
}

/// The move to ending clears a pending version move (the swap's SET list)
/// and writes the event "version move refused" with the difference "entered
/// ending". Every other transition keeps a pending move.
async fn refuse_pending_move_at_ending_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    transition: &Transition,
    swapped: Swapped,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    match (transition, target.versions.pending) {
        (
            Transition::EnterEnding { .. },
            PendingMove::ToVersion {
                workflow_version_id,
            },
        ) => {
            let event = VersionMoveEvent::Refused {
                from_version_id: target.versions.current_version_id,
                to_version_id: workflow_version_id,
                difference: MoveDifference::EnteredEnding,
            };
            insert_version_move_event_in(
                tx,
                log,
                &target.leaves.events,
                command.target,
                &event,
                swapped.applied_at,
                deadline,
            )
            .await
        }
        (
            Transition::Pause
            | Transition::Resume(_)
            | Transition::Unblock { .. }
            | Transition::EnterEnding { .. }
            | Transition::WidenEndingPolicy
            | Transition::CancelQuarantineWhileEnding { .. },
            PendingMove::NoMove | PendingMove::ToVersion { .. },
        ) => Ok(()),
    }
}

/// The policy that a widening writes: include running.
const fn widen_to(transition: &Transition, stored: EndingTaskPolicy) -> EndingTaskPolicy {
    match transition {
        Transition::WidenEndingPolicy => EndingTaskPolicy::IncludeRunning,
        Transition::Pause
        | Transition::Resume(_)
        | Transition::Unblock { .. }
        | Transition::EnterEnding { .. }
        | Transition::CancelQuarantineWhileEnding { .. } => stored,
    }
}

/// What the compare-and-swap returned: the command's time and the seq of its event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Swapped {
    pub applied_at: DateTime<Utc>,
    pub event_seq: i64,
    /// The stored state of the run after the swap.
    pub state_after: WorkflowRunState,
}

/// One value of a compare-and-swap's SET list.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SetValue {
    /// A smallint code: a state, an intended end, a policy, a pause reason.
    Code(i16),
    /// The time of the command.
    CommandTime(DateTime<Utc>),
    /// The stored error of a run that a fail command fails.
    StoredError(Vec<u8>),
}

/// The SET list of a transition's compare-and-swap and its values ($4 on;
/// $1 is the run id, $2 its class, $3 the state that the swap expects).
///
/// A transition into ending sets the crash count to 0, as resume and unblock
/// do: an ending runs no code of the run (a durable ending drains its steps
/// without the body, a graph ending runs in the engine), so the crashes that
/// the run's code caused never stop the ending. The crash limit still bounds
/// the wake-ups of the ending itself. A fail stores the run's error: the fail
/// command's cause and its reason.
fn set_list(
    transition: &Transition,
    command: &WorkflowRunCommand,
    applied_at: DateTime<Utc>,
) -> (String, Vec<SetValue>) {
    let lift_quarantine = "quarantine_reason = NULL, quarantine_detail = NULL, \
                           quarantine_event_seq = NULL, quarantined_at = NULL";
    let to = SetValue::Code(transition.state_after().to_db_code());
    match transition {
        Transition::Pause => (
            "state = $4, pause_reason = $5, \
             pause_event_seq = pg_catalog.nextval('perennial.perennial_workflow_run_event_seq'::regclass)"
                .to_owned(),
            vec![
                to,
                SetValue::Code(pause_reason_of(command.issuer).to_db_code()),
            ],
        ),
        Transition::Resume(_) => (
            "state = $4, pause_reason = NULL, pause_event_seq = NULL, wake_up_crash_count = 0"
                .to_owned(),
            vec![to],
        ),
        Transition::Unblock { .. } => (
            format!("state = $4, {lift_quarantine}, wake_up_crash_count = 0"),
            vec![to],
        ),
        Transition::EnterEnding { end, policy, .. } => {
            let enter = format!(
                "state = $4, intended_end = $5, ending_started_at = $8, \
                 ending_task_policy = $6, ending_cause = $7, pause_reason = NULL, \
                 pause_event_seq = NULL, {lift_quarantine}, pending_version_id = NULL, \
                 wake_up_crash_count = 0"
            );
            let mut values = vec![
                to,
                SetValue::Code(end.run_state().to_db_code()),
                SetValue::Code(policy.to_db_code()),
                SetValue::Code(entering_cause_code(transition, command)),
                SetValue::CommandTime(applied_at),
            ];
            match end {
                IntendedEnd::Failed => {
                    values.push(SetValue::StoredError(fail_command_error(command)));
                    (format!("{enter}, result_or_error = $9"), values)
                }
                IntendedEnd::Cancelled => (enter, values),
            }
        }
        Transition::WidenEndingPolicy => (
            "state = $4, ending_task_policy = $5".to_owned(),
            vec![
                to,
                SetValue::Code(EndingTaskPolicy::IncludeRunning.to_db_code()),
            ],
        ),
        Transition::CancelQuarantineWhileEnding { policy, .. } => (
            format!(
                "state = $4, ending_task_policy = $5, {lift_quarantine}, wake_up_crash_count = 0"
            ),
            vec![to, SetValue::Code(policy.to_db_code())],
        ),
    }
}

/// The cause code that the transition into ending writes to the run row: the
/// cause of the state change event of the same command. Pure.
///
/// Panics (a defect): a transition into ending whose event is no state change.
fn entering_cause_code(transition: &Transition, command: &WorkflowRunCommand) -> i16 {
    match transition.event(command.issuer) {
        TransitionEvent::StateChange(cause) => cause.to_db_code(),
        TransitionEvent::NoStateChange => panic!(
            "workflow run {}: the transition {transition:?} enters ending and has no state change event",
            command.target.workflow_run_id
        ),
    }
}

/// The stored error of a run that a fail command fails: the cause of the fail
/// (`FAILED_BY_OPERATOR` or `FAILED_BY_RUN`) with the command's reason as its
/// message, so the run's outcome states the same cause as its ending event.
/// Pure.
pub(crate) fn fail_command_error(command: &WorkflowRunCommand) -> Vec<u8> {
    let cause = match command.issuer {
        CommandIssuer::Operator => WorkflowFailureCause::FailedByOperator,
        CommandIssuer::DurableRun { .. } | CommandIssuer::TaskRun { .. } => {
            WorkflowFailureCause::FailedByRun
        }
    };
    encode_step_error_envelope(cause.as_str(), Some(&command.operator_reason), None)
}

/// The pause reason of a pause by this issuer. Pure.
const fn pause_reason_of(issuer: CommandIssuer) -> PauseReason {
    match issuer {
        CommandIssuer::Operator => PauseReason::Operator,
        CommandIssuer::DurableRun { .. } | CommandIssuer::TaskRun { .. } => PauseReason::Run,
    }
}

/// The compare-and-swap of a transition on the locked run row. An unblock
/// also names the quarantine id that it lifts.
///
/// Errors: a failed statement; the swap changed no row, although the decision
/// read the row under its row lock ([`BrokerError::ReadContract`]). The caller
/// rolls back.
async fn compare_and_swap_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    transition: &Transition,
    deadline: WorkDeadline,
) -> Result<Swapped, BrokerError> {
    let applied_at = read_run_locked_clock_in(tx, log, deadline).await?;
    let swap = swap_statement(transition, command, &target.leaves.run, applied_at);
    let from = transition.state_before().to_db_code();
    let mut types = vec![
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
    ];
    let mut values: Vec<&dyn perennial_core_db::db::SizedValue> = vec![
        &command.target.workflow_run_id,
        &command.target.retention_class_id,
        &from,
    ];
    for value in &swap.set_values {
        match value {
            SetValue::Code(code) => {
                types.push(ParameterType::Int2);
                values.push(code);
            }
            SetValue::CommandTime(at) => {
                types.push(ParameterType::Timestamptz);
                values.push(at);
            }
            SetValue::StoredError(bytes) => {
                types.push(ParameterType::Bytea);
                values.push(bytes);
            }
        }
    }
    match &swap.guard {
        SwapGuard::State => {}
        SwapGuard::StateAndQuarantine(seq) => {
            types.push(ParameterType::Int8);
            values.push(seq);
        }
    }
    let rows = query_unnamed_in(
        tx,
        log,
        "workflow_command_swap_state",
        &swap.sql,
        &types,
        &values,
        deadline,
    )
    .await?;
    let row = first_row(rows).ok_or_else(|| {
        ContractBreach::impossible(
            format!("workflow run {}", command.target.workflow_run_id),
            format!("the swap of {transition:?} changed no row under its row lock"),
        )
    })?;
    Ok(Swapped {
        applied_at,
        event_seq: swap_value(&row, "event_seq")?,
        state_after: transition.state_after(),
    })
}

/// What the compare-and-swap names besides the run's key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SwapGuard {
    /// The state that the decision read.
    State,
    /// The state and the quarantine id that an unblock lifts.
    StateAndQuarantine(i64),
}

/// The compare-and-swap statement of a transition.
struct SwapStatement {
    sql: String,
    set_values: Vec<SetValue>,
    guard: SwapGuard,
}

/// Builds the compare-and-swap of a transition on the run leaf. Pure.
fn swap_statement(
    transition: &Transition,
    command: &WorkflowRunCommand,
    run_leaf: &str,
    applied_at: DateTime<Utc>,
) -> SwapStatement {
    let (set, set_values) = set_list(transition, command, applied_at);
    let set = match transition.event(command.issuer) {
        TransitionEvent::StateChange(_) => {
            format!("state_change_seq = state_change_seq + 1, {set}")
        }
        TransitionEvent::NoStateChange => set,
    };
    let guard = match transition {
        Transition::Unblock { quarantine, .. } => {
            SwapGuard::StateAndQuarantine(quarantine.id.event_seq())
        }
        Transition::Pause
        | Transition::Resume(_)
        | Transition::EnterEnding { .. }
        | Transition::WidenEndingPolicy
        | Transition::CancelQuarantineWhileEnding { .. } => SwapGuard::State,
    };
    let quarantine_guard = match guard {
        SwapGuard::State => String::new(),
        SwapGuard::StateAndQuarantine(_) => {
            format!(" AND quarantine_event_seq = ${}", 4 + set_values.len())
        }
    };
    let event_seq = match transition {
        Transition::Pause => "pause_event_seq",
        Transition::Resume(_)
        | Transition::Unblock { .. }
        | Transition::EnterEnding { .. }
        | Transition::WidenEndingPolicy
        | Transition::CancelQuarantineWhileEnding { .. } => {
            "pg_catalog.nextval('perennial.perennial_workflow_run_event_seq'::regclass)"
        }
    };
    let sql = format!(
        "UPDATE perennial.{run_leaf} SET {set} WHERE id = $1 AND retention_class_id = $2 AND state = $3\
         {quarantine_guard} RETURNING {event_seq} AS event_seq"
    );
    SwapStatement {
        sql,
        set_values,
        guard,
    }
}

fn swap_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::from(perennial_core_db::db::row_decode::RowDecodeError::Column {
            statement: "workflow_command_swap_state",
            column: name,
            cause,
        })
    })
}

/// Deletes the current quarantine row of a quarantine that the command lifts.
///
/// Errors: a failed statement; no current quarantine row, although the run row
/// names it ([`BrokerError::ReadContract`]). The caller rolls back.
async fn delete_current_quarantine_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    quarantine: &QuarantineFacts,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let reason = quarantine.reason.to_db_code();
    let statement = DELETE_CURRENT_QUARANTINE
        .bind()
        .value(&reason)
        .value(&quarantine.workflow_version_id)
        .value(&quarantine.quarantined_at)
        .value(&workflow_run_id)
        .finish();
    let deleted = query_in(tx, log, &statement, deadline).await?;
    match deleted.len() {
        1 => Ok(()),
        found => Err(ContractBreach::impossible(
            format!("workflow run {workflow_run_id}"),
            format!(
                "its quarantine {:?} has {found} current quarantine rows, not 1",
                quarantine.id
            ),
        )
        .into()),
    }
}

/// Inserts the command's event and its feed row: a state change with its cause,
/// or a command that changed no state; the data holds the command id and the
/// issuer, and the operator reason is kept.
pub async fn insert_command_event_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    event: TransitionEvent,
    swapped: Swapped,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (kind, code) = match event {
        TransitionEvent::StateChange(cause) => (WorkflowEventKind::StateChange, cause.to_db_code()),
        TransitionEvent::NoStateChange => (
            WorkflowEventKind::NoStateChangeCommand,
            OperatorCommandKind::of(command.action).to_db_code(),
        ),
    };
    let data = encode_command_event_data(&CommandEventData {
        command_id: command.command_id,
        issuer: command.issuer,
    });
    let sql = format!(
        "WITH ev AS ( \
             INSERT INTO perennial.{} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason \
             ) VALUES ($1, $2, $3, NULL, $4, $5, $6, $7, $8) \
             RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason \
         ) \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), 1::smallint, \
                perennial.perennial_feed_event(8::smallint, ev.workflow_run_id, NULL::uuid, ev.kind, ev.code, \
                                   ev.seq, ev.at, \
                                   perennial.perennial_feed_workflow_event_data(ev.data, ev.step_seq, $9::smallint), \
                                   ev.operator_reason) \
         FROM ev",
        target.leaves.events
    );
    let kind_code = kind.to_db_code();
    let state_after_code: Option<i16> = match event {
        TransitionEvent::StateChange(_) => Some(swapped.state_after.to_db_code()),
        TransitionEvent::NoStateChange => None,
    };
    let _event_rows = query_unnamed_in(
        tx,
        log,
        "workflow_command_insert_event",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8,
            ParameterType::Timestamptz,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Text,
            ParameterType::Int2,
        ],
        &[
            &command.target.workflow_run_id,
            &swapped.event_seq,
            &swapped.applied_at,
            &kind_code,
            &code,
            &command.target.retention_class_id,
            &data,
            &command.operator_reason,
            &state_after_code,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

/// The wake after a transition: a run whose new state runs wake-ups gets its
/// wake-up entry on its wake-up route. A run that this command ends while it
/// waits at its run limit leaves the limit first (its waiter row deleted, its
/// entry waiting and due now), so its next wake-up runs the end.
async fn wake_after_transition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &WorkflowRunCommand,
    target: &CommandTarget,
    transition: &Transition,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    match target.limit_wait {
        LimitWait::NotWaiting => {}
        LimitWait::WaitsAtItsLimit {
            run_limit_id,
            limit_key_digest,
        } => {
            let run = command.target.workflow_run_id;
            leave_run_limit_in(tx, log, run, run_limit_id, limit_key_digest, deadline).await?;
        }
    }
    let facts = TargetRunFacts {
        state: transition.state_after(),
        wake_version_id: wake_version_after(transition, target),
        ..target.wake.clone()
    };
    match arm_run_wake_in_tx(tx, log, command.target, &facts, deadline).await? {
        RunWake::Armed | RunWake::WaitsForItsStart | RunWake::NoWakeInState => Ok(()),
    }
}

/// The version whose workers run the next wake-up. The move to ending clears a
/// pending version move, so the run's own version ends it: workers of the
/// pending version may not exist. Pure.
const fn wake_version_after(transition: &Transition, target: &CommandTarget) -> i32 {
    match transition {
        Transition::EnterEnding { .. } => target.versions.current_version_id,
        Transition::Pause
        | Transition::Resume(_)
        | Transition::Unblock { .. }
        | Transition::WidenEndingPolicy
        | Transition::CancelQuarantineWhileEnding { .. } => target.wake.wake_version_id,
    }
}

/// Takes the wake-up entry of a run out of its run limit: the waiter row
/// deleted, the entry waiting and due now. The caller holds the limit key
/// lock. An entry that took its place before that lock stays as it is.
///
/// Writes: the waiter row and the key row of a run in the wait line, the
/// entry, and the notice of its route.
///
/// Errors: a failed statement; the locked entry did not leave its limit
/// ([`BrokerError::ReadContract`]). The caller rolls back.
async fn leave_run_limit_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    run_limit_id: i32,
    limit_key_digest: Uuid,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let lock = LOCK_WAKE_UP_ENTRY.bind().value(&workflow_run_id).finish();
    let rows = query_in(tx, log, &lock, deadline).await?;
    match entry_at_limit(first_row(rows).as_ref(), &LOCK_WAKE_UP_ENTRY)? {
        EntryAtLimit::InTheWaitLine => {
            let remove = REMOVE_LIMIT_WAITER
                .bind()
                .value(&run_limit_id)
                .value(&limit_key_digest)
                .value(&workflow_run_id)
                .finish();
            let _removed_rows = query_in(tx, log, &remove, deadline).await?;
        }
        EntryAtLimit::ArrivesWhenDue => {}
        EntryAtLimit::PastItsLimit => return Ok(()),
    }
    let moved = ENTRY_LEAVES_ITS_LIMIT
        .bind()
        .value(&workflow_run_id)
        .finish();
    let rows = query_in(tx, log, &moved, deadline).await?;
    let row = first_row(rows).ok_or_else(|| {
        ContractBreach::impossible(
            format!("the wake-up entry of workflow run {workflow_run_id}"),
            "it is locked and did not leave its run limit",
        )
    })?;
    let route_id: i32 = column(&row, &ENTRY_LEAVES_ITS_LIMIT, "route_id")?;
    let subject = workflow_run_id.to_string();
    let owe = OWE_ROUTE_NOTICE
        .bind()
        .value(&route_id)
        .value(&subject)
        .finish();
    let _owed_rows = query_in(tx, log, &owe, deadline).await?;
    Ok(())
}
