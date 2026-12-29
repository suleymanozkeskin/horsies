//! The commands that a parent run sends to its open child runs, and the state
//! change that a child writes when it applies its parent's pause or resume.
//!
//! A pause, a resume or a cancel of a parent, and a `stop_steps` call, reach
//! each open child as an item in the child's inbox. The parent's wake-up
//! decides the commands in the transaction that applies their cause, and
//! delivers them after its commit:
//!
//! - That transaction holds the parent's run row, lock X(parent) and limit key
//!   locks. A database step of a child holds lock X(child) for its whole body,
//!   and the cancel of a child that cannot apply it itself needs the run row of
//!   the child, which comes before every advisory lock. So it writes no command.
//! - A delivery transaction takes no run row. Its lock order: lock S of each
//!   child in ascending key; the limit key locks of the cancelled children that
//!   wait at their run limit, in ascending key; then the in-flight rows.
//!
//! A delivery that does not commit loses no command, because the cause of the
//! command stays until its delivery committed:
//!
//! - The inbox item of a pause or a resume stays in the parent's inbox as the
//!   follow-up of a command that the run applied ([`keep_carried_items_in`]).
//!   The last delivery transaction deletes it. A wake-up that finds it sends
//!   the commands again.
//! - An ending and an open `stop_steps` send their cancels again at each
//!   wake-up of the parent.
//!
//! A command that the state of the child covers writes nothing for that child,
//! so the repeated cancels of an ending add no item and no wake-up.
//!
//! A parent's resume ends only a pause that came from the parent
//! ([`is_pause_of_the_parent`]): a pause of the child itself stays until its
//! own resume. An ending lets a child go on only when no pause of the parent
//! holds it ([`children_held_by_the_parent_in`]): it sends the resume first, and
//! a later wake-up releases the child.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, execute_in, execute_unnamed_in, one_row, query_in, query_unnamed_in, roll_back,
    RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{
    EndingTaskPolicy, PauseReason, WorkflowEventKind, WorkflowRunState, WorkflowStateChangeCause,
};
use crate::core::defaults::{FRONTIER_TARGETS_MAXIMUM, LOCK_NS_WORKFLOW_RUN};
use crate::db::{
    CorePool, FromSql, IsolationLevel, ParameterType, PooledConnection, Row, Transaction,
    TypedStatement, WorkDeadline,
};
use crate::workflow_engine::durable::{insert_durable_workflow_event_in, DurableWorkflowEvent};
use crate::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use crate::workflow_engine::hooks::steps::lock_limit_key_pairs_in;
use crate::workflow_engine::lifecycle::notice_state_change_in;
use crate::workflow_engine::run_ending::{lock_run_state_in, EnterEndingAnswer, LockedRunState};
use crate::workflow_engine::signals::target_run::workflow_run_leaves_in;
use crate::workflow_engine::step_events::events_leaf_of;

/// The children of one delivery transaction. A child can need two locks: its
/// run lock and the lock of its limit key. One frontier transaction locks at
/// most `FRONTIER_TARGETS_MAXIMUM` targets.
const CHILDREN_PER_DELIVERY: usize = FRONTIER_TARGETS_MAXIMUM / 2;

static LOCK_CHILDREN_SHARED: TypedStatement = TypedStatement::new(
    "child_cascade_lock_children_shared",
    "SELECT pg_advisory_xact_lock_shared($1, k) \
     FROM ( \
         SELECT DISTINCT perennial.perennial_workflow_run_lock_key(id) AS k \
         FROM unnest($2::uuid[]) AS u(id) \
         ORDER BY 1 \
     ) s",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

/// Turns the parent's pause (8) and resume (7) that a run applied into the
/// follow-up of an applied pause (1) and resume (2).
static KEEP_CARRIED_ITEMS: TypedStatement = TypedStatement::new(
    "child_cascade_keep_carried_items",
    "UPDATE perennial.perennial_workflow_run_inbox \
     SET command = CASE command WHEN 8 THEN 1::smallint ELSE 2::smallint END \
     WHERE workflow_run_id = $1 \
       AND seq = ANY($2::int8[]) \
       AND command IN (7, 8)",
    &[ParameterType::Uuid, ParameterType::Int8Array],
);

static HOLD_CARRIED_ITEMS: TypedStatement = TypedStatement::new(
    "child_cascade_hold_carried_items",
    "SELECT seq FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND seq = ANY($2::int8[]) \
     ORDER BY seq \
     FOR UPDATE",
    &[ParameterType::Uuid, ParameterType::Int8Array],
);

static DELETE_CARRIED_ITEMS: TypedStatement = TypedStatement::new(
    "child_cascade_delete_carried_items",
    "DELETE FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND seq = ANY($2::int8[]) \
     RETURNING seq",
    &[ParameterType::Uuid, ParameterType::Int8Array],
);

static INSERT_COMMANDS: TypedStatement = TypedStatement::new(
    "child_cascade_insert_commands",
    "INSERT INTO perennial.perennial_workflow_run_inbox ( \
         workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
         kind, outcome_kind, command, fact_kind, ending_task_policy \
     ) \
     SELECT u.child_run_id, nextval('perennial.perennial_workflow_run_inbox_seq'), \
            NULL::uuid, NULL::bigint, NULL::integer, \
            4::smallint, NULL::smallint, u.command, NULL::smallint, u.ending_task_policy \
     FROM unnest($1::uuid[], $2::int2[], $3::int2[]) \
          AS u(child_run_id, command, ending_task_policy)",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
    ],
);

/// Deletes the waiter rows of the entries in the wait line (state 6). An entry
/// that arrives at its limit when due (state 7) has none.
static REMOVE_LIMIT_WAITERS: TypedStatement = TypedStatement::new(
    "child_cascade_remove_limit_waiters",
    "SELECT perennial.perennial_run_limit_remove_waiter_locked( \
                s.run_limit_id, s.limit_key_digest, s.workflow_run_id) \
     FROM ( \
         SELECT q.run_limit_id, q.limit_key_digest, q.workflow_run_id \
         FROM perennial.perennial_wake_up_queue q \
         WHERE q.workflow_run_id = ANY($1::uuid[]) \
           AND q.state = 6 \
         ORDER BY q.run_limit_id, q.limit_key_digest, q.workflow_run_id \
     ) s",
    &[ParameterType::UuidArray],
);

static ENTRIES_LEAVE_THEIR_LIMIT: TypedStatement = TypedStatement::new(
    "child_cascade_entries_leave_their_limit",
    "WITH moved AS ( \
         UPDATE perennial.perennial_wake_up_queue q \
         SET state = 1::smallint, due_at = $2, parked_at = NULL, limit_wait_seq = NULL, \
             arrives_at = NULL, deadline = NULL \
         WHERE q.workflow_run_id = ANY($1::uuid[]) \
           AND q.state IN (6, 7) \
         RETURNING q.workflow_run_id, q.route_id \
     ) \
     SELECT perennial.perennial_owe_notice('perennial_route_' || m.route_id, m.workflow_run_id::text) \
     FROM moved m",
    &[ParameterType::UuidArray, ParameterType::Timestamptz],
);

/// The widest policy of the cancels (command 3) that wait in the inbox of a
/// run; NULL when none waits.
static READ_WAITING_CANCEL: TypedStatement = TypedStatement::new(
    "child_cascade_read_waiting_cancel",
    "SELECT max(ending_task_policy) AS waiting_cancel_policy \
     FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND kind = 4 \
       AND command = 3",
    &[ParameterType::Uuid],
);

static ENTER_ENDING: TypedStatement = TypedStatement::new(
    "child_cascade_enter_ending",
    "SELECT perennial.perennial_enter_workflow_ending($1, $2, $3, $4, $5, \
         p_run_locked_at => $6) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Timestamptz,
    ],
);

/// The names of the statements whose text names the run leaf.
const READ_CHILDREN: &str = "child_cascade_read_children";
const READ_HELD_CHILDREN: &str = "child_cascade_read_held_children";
const WAKE_RUNS: &str = "child_cascade_wake_runs";
const WRITE_CHANGE_BY_PARENT: &str = "child_cascade_write_change_by_parent";

// ---------------------------------------------------------------------------
// The commands of one wake-up
// ---------------------------------------------------------------------------

/// A command that a parent sends to one open child run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildCommand {
    Pause,
    Resume,
    /// The child ends cancelled, with this policy for its running steps.
    Cancel(EndingTaskPolicy),
}

impl ChildCommand {
    /// The columns `command` and `ending_task_policy` of its inbox item. Pure.
    const fn columns(self) -> (i16, Option<i16>) {
        match self {
            Self::Pause => (8, None),
            Self::Resume => (7, None),
            Self::Cancel(policy) => (3, Some(policy.to_db_code())),
        }
    }
}

/// The commands that one wake-up of a parent sends to its children.
#[derive(Debug, Default)]
pub(crate) struct ChildCascades {
    /// The last command of the wake-up for each child: the one that fits the
    /// state that the parent has after its inbox.
    commands: BTreeMap<Uuid, ChildCommand>,
    /// The items of the parent's inbox whose pause or resume the commands pass
    /// on.
    carried_items: Vec<i64>,
}

impl ChildCascades {
    /// Sends `command` to `child`, in place of an earlier command.
    pub(crate) fn send(&mut self, child: Uuid, command: ChildCommand) {
        let _replaced = self.commands.insert(child, command);
    }

    /// Passes the parent's inbox item `item_seq`, a pause or a resume, on to
    /// `children` as `command`. An item with no child is not carried.
    pub(crate) fn carry(&mut self, item_seq: i64, children: &[Uuid], command: ChildCommand) {
        if children.is_empty() {
            return;
        }
        self.carried_items.push(item_seq);
        for child in children {
            self.send(*child, command);
        }
    }

    /// Takes back a pause of `child` that this wake-up did not deliver yet: the
    /// child goes on after the end of its parent.
    pub(crate) fn withhold_pause(&mut self, child: Uuid) {
        if self.commands.get(&child) == Some(&ChildCommand::Pause) {
            let _pause = self.commands.remove(&child);
        }
    }

    /// Whether the delivery deletes the inbox item `item_seq`. Pure.
    pub(crate) fn carries(&self, item_seq: i64) -> bool {
        self.carried_items.contains(&item_seq)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }
}

/// Keeps the inbox items that `cascades` carries in the inbox of the parent
/// `workflow_run_id`, as the follow-up of a pause or a resume that the run
/// applied. The caller applied the items in this transaction, and deletes the
/// items that `cascades` does not carry.
pub(crate) async fn keep_carried_items_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    cascades: &ChildCascades,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if cascades.carried_items.is_empty() {
        return Ok(());
    }
    let keep = KEEP_CARRIED_ITEMS
        .bind()
        .value(&workflow_run_id)
        .value(&cascades.carried_items)
        .finish();
    let _changed_rows = execute_in(tx, log, &keep, deadline).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// The delivery
// ---------------------------------------------------------------------------

/// The parent of a cascade. A tree keeps its runs in one leaf and one
/// retention class, so its leaf is the leaf of its children.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ParentRun<'a> {
    pub(crate) run: WorkflowRunLocation,
    pub(crate) run_leaf: &'a str,
}

/// Delivers `cascades` to the children of `parent`, after the commit that
/// decided them and with no lock of it held.
///
/// Each transaction serves at most [`CHILDREN_PER_DELIVERY`] children, within
/// a deadline of its own: it writes the inbox items, takes the children that a
/// cancel wakes out of their run limit, and makes the wake-ups due. The last
/// transaction deletes the parent's items that the cascades carry. Each
/// cancelled child whose own wake-up cannot apply the cancel (it is quarantined,
/// or it waits for a worker of a pending version) then enters its ending in a
/// transaction of its own ([`enter_ending_by_waiting_cancel_in`]).
///
/// The commits owe route notices: the caller pokes the notice pump.
///
/// Errors: a statement that failed, or a child whose version has no wake-up
/// route. The transactions before the failed one stay committed; the next
/// wake-up of the parent sends the commands again.
pub(crate) async fn deliver_child_cascades(
    pool: &CorePool,
    connection: &mut PooledConnection,
    log: StatementLog,
    parent: ParentRun<'_>,
    cascades: &ChildCascades,
) -> Result<(), BrokerError> {
    let commands: Vec<(Uuid, ChildCommand)> = cascades
        .commands
        .iter()
        .map(|(child, command)| (*child, *command))
        .collect();
    let mut chunks = commands.chunks(CHILDREN_PER_DELIVERY).peekable();
    while let Some(chunk) = chunks.next() {
        let carried = CarriedItems {
            item_seqs: &cascades.carried_items,
            at_commit: match chunks.peek() {
                Some(_more_children) => ItemsAtCommit::Stay,
                None => ItemsAtCommit::Leave,
            },
        };
        let deadline = pool.worker_parent_work_deadline();
        let to_ending = deliver_chunk(connection, log, parent, carried, chunk, deadline).await?;
        for workflow_run_id in to_ending {
            let child = WorkflowRunLocation {
                workflow_run_id,
                retention_class_id: parent.run.retention_class_id,
            };
            let deadline = pool.worker_parent_work_deadline();
            enter_ending_of_child(connection, log, child, deadline).await?;
        }
    }
    Ok(())
}

/// The parent's inbox items that a delivery passes on, and what one of its
/// transactions does with them.
#[derive(Debug, Clone, Copy)]
struct CarriedItems<'a> {
    item_seqs: &'a [i64],
    at_commit: ItemsAtCommit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ItemsAtCommit {
    /// More children follow: the items stay in the inbox.
    Stay,
    /// The transaction serves the last children: the items leave the inbox.
    Leave,
}

/// Runs one delivery transaction for the children of `chunk`. Gives the
/// children that the caller moves to their ending after it.
async fn deliver_chunk(
    connection: &mut PooledConnection,
    log: StatementLog,
    parent: ParentRun<'_>,
    carried: CarriedItems<'_>,
    chunk: &[(Uuid, ChildCommand)],
    deadline: WorkDeadline,
) -> Result<Vec<Uuid>, BrokerError> {
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    match deliver_chunk_in(&mut tx, log, parent, carried, chunk, deadline).await {
        Ok(to_ending) => {
            tx.commit(deadline).await?;
            Ok(to_ending)
        }
        Err(error) => {
            let _ = roll_back(tx, deadline).await;
            Err(error)
        }
    }
}

async fn deliver_chunk_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    parent: ParentRun<'_>,
    carried: CarriedItems<'_>,
    chunk: &[(Uuid, ChildCommand)],
    deadline: WorkDeadline,
) -> Result<Vec<Uuid>, BrokerError> {
    let ids: Vec<Uuid> = chunk.iter().map(|(child, _)| *child).collect();
    let lock = LOCK_CHILDREN_SHARED
        .bind()
        .value(&LOCK_NS_WORKFLOW_RUN)
        .value(&ids)
        .finish();
    let _locked_rows = query_in(tx, log, &lock, deadline).await?;
    let children = read_children_in(tx, log, parent, &ids, deadline).await?;
    let mut writes = DeliveryWrites::of(chunk, &children);
    lock_limit_key_pairs_in(tx, log, &writes.limit_keys, deadline).await?;
    match take_carried_items_in(tx, log, parent, carried, deadline).await? {
        CarriedItemsRead::StillOwed => {}
        CarriedItemsRead::PassedOnByAnotherWakeUp => {
            let cancels: Vec<(Uuid, ChildCommand)> = chunk
                .iter()
                .filter(|(_, command)| matches!(command, ChildCommand::Cancel(_)))
                .copied()
                .collect();
            writes = DeliveryWrites::of(&cancels, &children);
        }
    }
    insert_items_in(tx, log, &writes.items, deadline).await?;
    if !writes.wakes.is_empty() {
        let (now, _limit) = read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
        leave_run_limits_in(tx, log, &writes.at_their_limit, now, deadline).await?;
        let leaf = (parent.run_leaf, parent.run.retention_class_id);
        wake_runs_in(tx, log, leaf, &writes.wakes, now, deadline).await?;
    }
    Ok(writes.to_ending)
}

/// What a delivery finds of the parent's items that it passes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CarriedItemsRead {
    /// The items are in the inbox, or the cascades carry none.
    StillOwed,
    /// Another wake-up of the parent passed them on. This wake-up lost its
    /// claim, and the parent can have applied a newer command since: a pause or
    /// a resume of this delivery is late. A cancel is never late, because an
    /// ending and a `stop_steps` are final.
    PassedOnByAnotherWakeUp,
}

/// Locks the carried items in the parent's inbox, and deletes them in the last
/// transaction of the delivery.
async fn take_carried_items_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    parent: ParentRun<'_>,
    carried: CarriedItems<'_>,
    deadline: WorkDeadline,
) -> Result<CarriedItemsRead, BrokerError> {
    if carried.item_seqs.is_empty() {
        return Ok(CarriedItemsRead::StillOwed);
    }
    let statement = match carried.at_commit {
        ItemsAtCommit::Stay => &HOLD_CARRIED_ITEMS,
        ItemsAtCommit::Leave => &DELETE_CARRIED_ITEMS,
    };
    let item_seqs = carried.item_seqs.to_vec();
    let bound = statement
        .bind()
        .value(&parent.run.workflow_run_id)
        .value(&item_seqs)
        .finish();
    let found = query_in(tx, log, &bound, deadline).await?;
    Ok(match found.len() == item_seqs.len() {
        true => CarriedItemsRead::StillOwed,
        false => CarriedItemsRead::PassedOnByAnotherWakeUp,
    })
}

// ---------------------------------------------------------------------------
// What a command writes for a child
// ---------------------------------------------------------------------------

/// How a child run takes a command, from its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildStanding {
    /// Active or paused: its next wake-up applies the command.
    Open,
    /// Active or paused with a pending version move: only a worker of the
    /// pending version begins its next wake-up, and none has to exist.
    Moving,
    /// Quarantined, or quarantined while paused: it begins no wake-up.
    Quarantined,
    /// Ending, with this task policy.
    Ending(EndingTaskPolicy),
    /// Quarantined while ending, with this task policy: it begins no wake-up.
    QuarantinedWhileEnding(EndingTaskPolicy),
    Ended,
}

impl ChildStanding {
    /// The standing in the columns `state`, `pending_version_id` and
    /// `ending_task_policy` of the run `child`. Pure.
    ///
    /// Errors: a state outside its CHECK, or an ending with no task policy.
    fn of_columns(
        child: Uuid,
        state: i16,
        pending_version_id: Option<i32>,
        ending_task_policy: Option<i16>,
    ) -> Result<Self, RowDecodeError> {
        let policy = || {
            ending_task_policy
                .and_then(EndingTaskPolicy::from_db_code)
                .ok_or_else(|| RowDecodeError::Shape {
                    statement: READ_CHILDREN,
                    reason: format!(
                        "child run {child} in state {state} has the ending_task_policy \
                         {ending_task_policy:?}, outside 1 and 2"
                    ),
                })
        };
        match WorkflowRunState::from_db_code(state) {
            Some(WorkflowRunState::Active | WorkflowRunState::Paused) => {
                Ok(match pending_version_id {
                    Some(_pending) => Self::Moving,
                    None => Self::Open,
                })
            }
            Some(WorkflowRunState::Quarantined | WorkflowRunState::QuarantinedWhilePaused) => {
                Ok(Self::Quarantined)
            }
            Some(WorkflowRunState::Ending) => Ok(Self::Ending(policy()?)),
            Some(WorkflowRunState::QuarantinedWhileEnding) => {
                Ok(Self::QuarantinedWhileEnding(policy()?))
            }
            Some(
                WorkflowRunState::Completed
                | WorkflowRunState::Failed
                | WorkflowRunState::Cancelled
                | WorkflowRunState::Expired,
            ) => Ok(Self::Ended),
            None => Err(RowDecodeError::Shape {
                statement: READ_CHILDREN,
                reason: format!("child run {child} has the state {state}, outside its CHECK"),
            }),
        }
    }
}

/// Whether a wake-up of a child began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildBegin {
    /// None began: the entry of the child holds the time of its start.
    NotBegun,
    Begun,
}

/// The cancel of its parent that waits in the inbox of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitingCancel {
    NoCancel,
    /// The widest task policy of the cancels that wait.
    Cancel(EndingTaskPolicy),
}

impl WaitingCancel {
    /// The cancel in the column `waiting_cancel_policy` that `statement` read
    /// for `run`. Pure.
    ///
    /// Errors: a policy outside its CHECK.
    fn of_column(
        statement: &'static str,
        run: Uuid,
        policy: Option<i16>,
    ) -> Result<Self, RowDecodeError> {
        let Some(code) = policy else {
            return Ok(Self::NoCancel);
        };
        match EndingTaskPolicy::from_db_code(code) {
            Some(policy) => Ok(Self::Cancel(policy)),
            None => Err(RowDecodeError::Shape {
                statement,
                reason: format!(
                    "a cancel in the inbox of run {run} has the ending_task_policy {code}, \
                     outside 1 and 2"
                ),
            }),
        }
    }

    /// Whether a cancel with `policy` adds nothing to this one. Pure.
    const fn covers(self, policy: EndingTaskPolicy) -> bool {
        match self {
            Self::NoCancel => false,
            Self::Cancel(waiting) => policy_covers(waiting, policy),
        }
    }
}

/// Whether an ending with the task policy `stored` stops every step that an
/// ending with `asked` stops. Pure.
const fn policy_covers(stored: EndingTaskPolicy, asked: EndingTaskPolicy) -> bool {
    match (stored, asked) {
        (EndingTaskPolicy::IncludeRunning, _)
        | (EndingTaskPolicy::WaitingOrClaimedOnly, EndingTaskPolicy::WaitingOrClaimedOnly) => true,
        (EndingTaskPolicy::WaitingOrClaimedOnly, EndingTaskPolicy::IncludeRunning) => false,
    }
}

/// Whether the wake-up entry of a child waits at the child's run limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitStanding {
    NotAtItsLimit,
    /// The entry waits for a place (state 6), or for its arrival at the limit
    /// (state 7).
    AtItsLimit {
        run_limit_id: i32,
        limit_key_digest: Uuid,
    },
}

/// What a delivery reads of one child, under lock S of the child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChildFacts {
    standing: ChildStanding,
    begin: ChildBegin,
    waiting_cancel: WaitingCancel,
    limit: LimitStanding,
}

/// What a command writes for one child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildDelivery {
    /// The child ended, or its ending or a cancel in its inbox covers the
    /// command.
    Nothing,
    /// The inbox item: a later wake-up of the child finds it.
    Item,
    /// The inbox item and a wake-up due now.
    ItemAndWake,
    /// The inbox item; then the delivery moves the child to its ending.
    ItemAndEnding,
    /// The inbox item and a wake-up due now, which takes the child out of its
    /// run limit; then the delivery moves the child to its ending.
    ItemWakeAndEnding,
    /// The delivery moves the child to its ending: a cancel in its inbox covers
    /// the command.
    Ending,
}

/// What `command` writes for a child with the facts `child`. A child that never
/// began waits for its start with a pause or a resume in its inbox; a cancel
/// ends it at once. Pure.
const fn delivery_of(command: ChildCommand, child: &ChildFacts) -> ChildDelivery {
    match (command, child.standing) {
        (
            ChildCommand::Pause | ChildCommand::Resume,
            ChildStanding::Ending(_)
            | ChildStanding::QuarantinedWhileEnding(_)
            | ChildStanding::Ended,
        )
        | (ChildCommand::Cancel(_), ChildStanding::Ended) => ChildDelivery::Nothing,
        (ChildCommand::Pause | ChildCommand::Resume, ChildStanding::Quarantined) => {
            ChildDelivery::Item
        }
        (
            ChildCommand::Pause | ChildCommand::Resume,
            ChildStanding::Open | ChildStanding::Moving,
        ) => match child.begin {
            ChildBegin::Begun => ChildDelivery::ItemAndWake,
            ChildBegin::NotBegun => ChildDelivery::Item,
        },
        (ChildCommand::Cancel(policy), ChildStanding::Open) => {
            match child.waiting_cancel.covers(policy) {
                true => ChildDelivery::Nothing,
                false => ChildDelivery::ItemAndWake,
            }
        }
        (ChildCommand::Cancel(policy), ChildStanding::Moving) => {
            match child.waiting_cancel.covers(policy) {
                true => ChildDelivery::Ending,
                false => ChildDelivery::ItemWakeAndEnding,
            }
        }
        (ChildCommand::Cancel(policy), ChildStanding::Quarantined) => {
            match child.waiting_cancel.covers(policy) {
                true => ChildDelivery::Ending,
                false => ChildDelivery::ItemAndEnding,
            }
        }
        (ChildCommand::Cancel(policy), ChildStanding::Ending(stored)) => {
            match policy_covers(stored, policy) || child.waiting_cancel.covers(policy) {
                true => ChildDelivery::Nothing,
                false => ChildDelivery::ItemAndWake,
            }
        }
        (ChildCommand::Cancel(policy), ChildStanding::QuarantinedWhileEnding(stored)) => {
            match policy_covers(stored, policy) || child.waiting_cancel.covers(policy) {
                true => ChildDelivery::Nothing,
                false => ChildDelivery::Item,
            }
        }
    }
}

/// The writes of one delivery transaction, in child order.
#[derive(Debug, Default, PartialEq, Eq)]
struct DeliveryWrites {
    items: Vec<(Uuid, ChildCommand)>,
    wakes: Vec<Uuid>,
    /// The woken children that wait at their run limit, and their limit keys.
    at_their_limit: Vec<Uuid>,
    limit_keys: Vec<(i32, Uuid)>,
    /// The children that the delivery moves to their ending after its commit.
    to_ending: Vec<Uuid>,
}

impl DeliveryWrites {
    /// The writes of `commands` for the children whose facts `children` holds. A
    /// child with no row gets nothing. Pure.
    fn of(commands: &[(Uuid, ChildCommand)], children: &BTreeMap<Uuid, ChildFacts>) -> Self {
        let mut writes = Self::default();
        for (child, command) in commands {
            let Some(facts) = children.get(child) else {
                continue;
            };
            match delivery_of(*command, facts) {
                ChildDelivery::Nothing => {}
                ChildDelivery::Item => writes.items.push((*child, *command)),
                ChildDelivery::ItemAndWake => {
                    writes.items.push((*child, *command));
                    writes.wake(*child, facts.limit);
                }
                ChildDelivery::ItemAndEnding => {
                    writes.items.push((*child, *command));
                    writes.to_ending.push(*child);
                }
                ChildDelivery::ItemWakeAndEnding => {
                    writes.items.push((*child, *command));
                    writes.wake(*child, facts.limit);
                    writes.to_ending.push(*child);
                }
                ChildDelivery::Ending => writes.to_ending.push(*child),
            }
        }
        writes
    }

    fn wake(&mut self, child: Uuid, limit: LimitStanding) {
        self.wakes.push(child);
        match limit {
            LimitStanding::NotAtItsLimit => {}
            LimitStanding::AtItsLimit {
                run_limit_id,
                limit_key_digest,
            } => {
                self.at_their_limit.push(child);
                self.limit_keys.push((run_limit_id, limit_key_digest));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The statements of a delivery
// ---------------------------------------------------------------------------

/// Reads the facts of `children`; a child with no row is not in the answer.
/// Reads only.
async fn read_children_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    parent: ParentRun<'_>,
    children: &[Uuid],
    deadline: WorkDeadline,
) -> Result<BTreeMap<Uuid, ChildFacts>, BrokerError> {
    let sql = format!(
        "SELECT c.id, c.state, c.pending_version_id, c.ending_task_policy, \
                c.wake_up_generation IS NOT NULL AS began, \
                q.run_limit_id AS waits_at_limit_id, q.limit_key_digest AS waits_at_key, \
                (SELECT max(i.ending_task_policy) \
                 FROM perennial.perennial_workflow_run_inbox i \
                 WHERE i.workflow_run_id = c.id AND i.kind = 4 AND i.command = 3) \
                    AS waiting_cancel_policy \
         FROM perennial.{} c \
         LEFT JOIN perennial.perennial_wake_up_queue q \
           ON q.workflow_run_id = c.id AND q.state IN (6, 7) \
         WHERE c.id = ANY($1::uuid[]) AND c.retention_class_id = $2",
        parent.run_leaf
    );
    let ids = children.to_vec();
    let rows = query_unnamed_in(
        tx,
        log,
        READ_CHILDREN,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&ids, &parent.run.retention_class_id],
        deadline,
    )
    .await?;
    let mut facts = BTreeMap::new();
    for row in &rows {
        let child: Uuid = leaf_column(row, READ_CHILDREN, "id")?;
        let _previous = facts.insert(child, decode_child_facts(child, row)?);
    }
    Ok(facts)
}

/// The facts of `child` in a row of [`READ_CHILDREN`]. Pure.
fn decode_child_facts(child: Uuid, row: &Row) -> Result<ChildFacts, RowDecodeError> {
    let state: i16 = leaf_column(row, READ_CHILDREN, "state")?;
    let pending_version_id = leaf_column(row, READ_CHILDREN, "pending_version_id")?;
    let ending_task_policy = leaf_column(row, READ_CHILDREN, "ending_task_policy")?;
    let waiting_cancel = leaf_column(row, READ_CHILDREN, "waiting_cancel_policy")?;
    let limit_id: Option<i32> = leaf_column(row, READ_CHILDREN, "waits_at_limit_id")?;
    let limit_key: Option<Uuid> = leaf_column(row, READ_CHILDREN, "waits_at_key")?;
    Ok(ChildFacts {
        standing: ChildStanding::of_columns(child, state, pending_version_id, ending_task_policy)?,
        begin: match leaf_column::<bool>(row, READ_CHILDREN, "began")? {
            true => ChildBegin::Begun,
            false => ChildBegin::NotBegun,
        },
        waiting_cancel: WaitingCancel::of_column(READ_CHILDREN, child, waiting_cancel)?,
        limit: match (limit_id, limit_key) {
            (Some(run_limit_id), Some(limit_key_digest)) => LimitStanding::AtItsLimit {
                run_limit_id,
                limit_key_digest,
            },
            (None, None) => LimitStanding::NotAtItsLimit,
            (Some(_), None) | (None, Some(_)) => {
                return Err(RowDecodeError::Shape {
                    statement: READ_CHILDREN,
                    reason: format!(
                        "the wake-up entry of child run {child} waits at the limit {limit_id:?} \
                         with the key {limit_key:?} (CHECK perennial_wake_up_queue_limit_pair)"
                    ),
                })
            }
        },
    })
}

/// Inserts one inbox item for each command of `items`.
async fn insert_items_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[(Uuid, ChildCommand)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if items.is_empty() {
        return Ok(());
    }
    let children: Vec<Uuid> = items.iter().map(|(child, _)| *child).collect();
    let (commands, policies): (Vec<i16>, Vec<Option<i16>>) =
        items.iter().map(|(_, command)| command.columns()).unzip();
    let insert = INSERT_COMMANDS
        .bind()
        .value(&children)
        .value(&commands)
        .value(&policies)
        .finish();
    let _inserted_rows = execute_in(tx, log, &insert, deadline).await?;
    Ok(())
}

/// Takes the wake-up entries of `runs` out of their run limits: the waiter rows
/// deleted, the entries waiting and due at `now`, and one notice on the route
/// of each. The caller holds the limit key locks. An entry that took its place
/// before those locks stays as it is.
async fn leave_run_limits_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    runs: &[Uuid],
    now: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if runs.is_empty() {
        return Ok(());
    }
    let ids = runs.to_vec();
    let remove = REMOVE_LIMIT_WAITERS.bind().value(&ids).finish();
    let _removed_rows = query_in(tx, log, &remove, deadline).await?;
    let leave = ENTRIES_LEAVE_THEIR_LIMIT
        .bind()
        .value(&ids)
        .value(&now)
        .finish();
    let _owed_rows = query_in(tx, log, &leave, deadline).await?;
    Ok(())
}

/// Makes a wake-up of each run of `runs` due at `now`, on the route of its
/// version and placement: the pending version of a run with a version move,
/// else its own version. The entries are armed in ascending run id.
///
/// Errors: a run whose version has no wake-up route.
async fn wake_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (run_leaf, retention_class_id): (&str, i16),
    runs: &[Uuid],
    now: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "SELECT s.id, \
                perennial.perennial_arm_wake_up(s.id, s.retention_class_id, s.route_id, \
                    s.wake_up_priority, $3, s.run_limit_id, s.limit_key_digest) AS status \
         FROM ( \
             SELECT w.id, w.retention_class_id, r.route_id, \
                    coalesce(w.start_priority, v.wake_up_priority) AS wake_up_priority, \
                    w.run_limit_id, w.limit_key_digest \
             FROM perennial.{run_leaf} w \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = coalesce(w.pending_version_id, w.workflow_version_id) \
             JOIN perennial.perennial_claim_routes r \
               ON r.kind = 2 \
              AND r.workflow_version_id = v.workflow_version_id \
              AND r.queue_id = v.wake_up_queue_id \
              AND r.execution_mode = CASE WHEN w.wake_up_placement = 2 THEN 1::smallint \
                                          ELSE v.execution_mode END \
             WHERE w.id = ANY($1::uuid[]) AND w.retention_class_id = $2 \
             ORDER BY w.id \
         ) s"
    );
    let ids = runs.to_vec();
    let rows = query_unnamed_in(
        tx,
        log,
        WAKE_RUNS,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Timestamptz,
        ],
        &[&ids, &retention_class_id, &now],
        deadline,
    )
    .await?;
    let mut woken = BTreeSet::new();
    for row in &rows {
        let run: Uuid = leaf_column(row, WAKE_RUNS, "id")?;
        let _is_new = woken.insert(run);
    }
    match ids.iter().find(|run| !woken.contains(*run)) {
        None => Ok(()),
        Some(run) => Err(ContractBreach::fact_missing(
            format!("the workflow version of run {run}"),
            "wake-up route",
        )
        .into()),
    }
}

// ---------------------------------------------------------------------------
// The cancel of a run that cannot apply it itself
// ---------------------------------------------------------------------------

/// Runs [`enter_ending_by_waiting_cancel_in`] for `child` in a transaction of
/// its own.
async fn enter_ending_of_child(
    connection: &mut PooledConnection,
    log: StatementLog,
    child: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    match enter_ending_by_waiting_cancel_in(&mut tx, log, child, deadline).await {
        Ok(()) => {
            tx.commit(deadline).await?;
            Ok(())
        }
        Err(error) => {
            let _ = roll_back(tx, deadline).await;
            Err(error)
        }
    }
}

/// Moves `run` to its ending when a cancel of its parent waits in its inbox: the
/// run ends cancelled, with the widest task policy of those cancels, and its
/// wake-up is due now on the route of its own version.
///
/// The wake-up of an open run does the same when it applies its inbox. This is
/// for a run with no such wake-up: a quarantined run begins none, and a run with
/// a pending version move waits for a worker of that version. Without it, the
/// cancel waits for an operator or for a deployment, and the parent for the end
/// of its child.
///
/// An operator's cancel changes the state of the run itself, so a cancel that
/// waits in the inbox of a run that is active (state 1), paused (2),
/// quarantined (3) or quarantined while paused (6) is its parent's. In every
/// other state this writes nothing: the run ends already, and a run that is
/// quarantined while ending (5) waits for an operator.
///
/// Locks: the run row, then lock X of the run, then its in-flight rows. A
/// caller with other locks holds the first two already.
///
/// Errors: a statement that failed, or a run whose version has no wake-up
/// route.
pub(crate) async fn enter_ending_by_waiting_cancel_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let run_id = run.workflow_run_id;
    let read = READ_WAITING_CANCEL.bind().value(&run_id).finish();
    let rows = query_in(tx, log, &read, deadline).await?;
    let row = one_row(rows, &READ_WAITING_CANCEL)?;
    let policy = column(&row, &READ_WAITING_CANCEL, "waiting_cancel_policy")?;
    let policy = match WaitingCancel::of_column(READ_WAITING_CANCEL.name(), run_id, policy)? {
        WaitingCancel::NoCancel => return Ok(()),
        WaitingCancel::Cancel(policy) => policy,
    };
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return Ok(());
    };
    match lock_run_state_in(tx, log, &leaves.run, run, deadline).await? {
        LockedRunState::InState(
            WorkflowRunState::Active
            | WorkflowRunState::Paused
            | WorkflowRunState::Quarantined
            | WorkflowRunState::QuarantinedWhilePaused,
        ) => {}
        LockedRunState::NoRow
        | LockedRunState::InState(
            WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired,
        ) => return Ok(()),
    }
    let (now, _limit) = read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let intended_end = WorkflowRunState::Cancelled.to_db_code();
    let task_policy = policy.to_db_code();
    let cause = WorkflowStateChangeCause::EndingByParentCancel.to_db_code();
    let enter = ENTER_ENDING
        .bind()
        .value(&run_id)
        .value(&run.retention_class_id)
        .value(&intended_end)
        .value(&task_policy)
        .value(&cause)
        .value(&now)
        .finish();
    let rows = query_in(tx, log, &enter, deadline).await?;
    EnterEndingAnswer::of_rows(rows, &ENTER_ENDING, run_id)?.require(
        EnterEndingAnswer::Entered,
        ENTER_ENDING.name(),
        run_id,
    )?;
    let leaf = (leaves.run.as_str(), run.retention_class_id);
    wake_runs_in(tx, log, leaf, &[run_id], now, deadline).await
}

// ---------------------------------------------------------------------------
// The children that a pause of their parent holds
// ---------------------------------------------------------------------------

/// Whether a run that is paused for `pause_reason`, the column of its row, was
/// paused by its parent: only then its parent's resume applies. Pure.
pub(crate) fn is_pause_of_the_parent(pause_reason: Option<i16>) -> bool {
    pause_reason == Some(PauseReason::Parent.to_db_code())
}

/// The runs of `children` that a pause of `parent` holds, with no resume of it
/// on its way: the last of the pauses and the resumes of the parent in the inbox
/// of the child is a pause, or the inbox has none and the child is paused by its
/// parent. A run that ends or ended is held by none. Reads only.
///
/// The answer holds for a parent in its ending: it sends no pause any more.
pub(crate) async fn children_held_by_the_parent_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    parent: ParentRun<'_>,
    children: &[Uuid],
    deadline: WorkDeadline,
) -> Result<Vec<Uuid>, BrokerError> {
    if children.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT c.id \
         FROM perennial.{} c \
         LEFT JOIN LATERAL ( \
             SELECT i.command FROM perennial.perennial_workflow_run_inbox i \
             WHERE i.workflow_run_id = c.id AND i.kind = 4 AND i.command IN (7, 8) \
             ORDER BY i.seq DESC LIMIT 1 \
         ) last ON true \
         WHERE c.id = ANY($1::uuid[]) AND c.retention_class_id = $2 \
           AND c.state IN (1, 2, 3, 6) \
           AND coalesce(last.command = 8, c.pause_reason = $3, false) \
         ORDER BY c.id",
        parent.run_leaf
    );
    let ids = children.to_vec();
    let paused_by_parent = PauseReason::Parent.to_db_code();
    let rows = query_unnamed_in(
        tx,
        log,
        READ_HELD_CHILDREN,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int2,
        ],
        &[&ids, &parent.run.retention_class_id, &paused_by_parent],
        deadline,
    )
    .await?;
    rows.iter()
        .map(|row| leaf_column(row, READ_HELD_CHILDREN, "id").map_err(BrokerError::from))
        .collect()
}

// ---------------------------------------------------------------------------
// The pause and the resume that a child applies
// ---------------------------------------------------------------------------

/// A command of its parent that changes the state of an open run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChangeByParent {
    Pause,
    Resume,
}

/// Writes the state change of `run` at the time `at` for its parent's pause or
/// resume: the state change event with its feed event, the state, and the
/// notices of a state change (the change notice row for the durable runs that
/// wait for the state, and `run_change`).
///
/// The caller holds the run row and lock X of the run, and read the run active
/// for a pause, and paused by its parent for a resume. It pokes the notice pump after its
/// commit.
pub(crate) async fn write_change_by_parent_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (run_leaf, run): (&str, WorkflowRunLocation),
    change: ChangeByParent,
    at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (cause, state_after) = match change {
        ChangeByParent::Pause => (
            WorkflowStateChangeCause::PausedByParent,
            WorkflowRunState::Paused,
        ),
        ChangeByParent::Resume => (
            WorkflowStateChangeCause::ResumedByParent,
            WorkflowRunState::Active,
        ),
    };
    let event_seq = insert_durable_workflow_event_in(
        tx,
        log,
        &events_leaf_of(run_leaf),
        (run.workflow_run_id, run.retention_class_id),
        &DurableWorkflowEvent {
            at,
            kind: WorkflowEventKind::StateChange,
            code: Some(cause.to_db_code()),
            step_seq: None,
            data: None,
            state_after: Some(state_after),
        },
        deadline,
    )
    .await?;
    let (pause_reason, pause_event_seq): (Option<i16>, Option<i64>) = match change {
        ChangeByParent::Pause => (Some(PauseReason::Parent.to_db_code()), Some(event_seq)),
        ChangeByParent::Resume => (None, None),
    };
    let sql = format!(
        "UPDATE perennial.{run_leaf} \
         SET state = $3, state_change_seq = state_change_seq + 1, \
             pause_reason = $4, pause_event_seq = $5 \
         WHERE id = $1 AND retention_class_id = $2"
    );
    execute_unnamed_in(
        tx,
        log,
        WRITE_CHANGE_BY_PARENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int8,
        ],
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &state_after.to_db_code(),
            &pause_reason,
            &pause_event_seq,
        ],
        deadline,
    )
    .await?;
    notice_state_change_in(tx, log, run.workflow_run_id, at, deadline).await
}

// ---------------------------------------------------------------------------
// Row reads
// ---------------------------------------------------------------------------

/// Reads one column of a row of the leaf statement `statement`.
fn leaf_column<'row, T: FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement,
        column,
        cause,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAITING_ONLY: EndingTaskPolicy = EndingTaskPolicy::WaitingOrClaimedOnly;
    const ALL_STEPS: EndingTaskPolicy = EndingTaskPolicy::IncludeRunning;

    fn child(standing: ChildStanding) -> ChildFacts {
        ChildFacts {
            standing,
            begin: ChildBegin::Begun,
            waiting_cancel: WaitingCancel::NoCancel,
            limit: LimitStanding::NotAtItsLimit,
        }
    }

    #[test]
    fn a_pause_and_a_resume_reach_the_runs_that_can_apply_them_and_wake_the_ones_that_began() {
        for command in [ChildCommand::Pause, ChildCommand::Resume] {
            for standing in [ChildStanding::Open, ChildStanding::Moving] {
                let open = child(standing);
                assert_eq!(delivery_of(command, &open), ChildDelivery::ItemAndWake);
                let waits_for_its_start = ChildFacts {
                    begin: ChildBegin::NotBegun,
                    ..open
                };
                assert_eq!(
                    delivery_of(command, &waits_for_its_start),
                    ChildDelivery::Item
                );
            }
            assert_eq!(
                delivery_of(command, &child(ChildStanding::Quarantined)),
                ChildDelivery::Item
            );
            for standing in [
                ChildStanding::Ending(WAITING_ONLY),
                ChildStanding::QuarantinedWhileEnding(WAITING_ONLY),
                ChildStanding::Ended,
            ] {
                assert_eq!(
                    delivery_of(command, &child(standing)),
                    ChildDelivery::Nothing,
                    "{standing:?}"
                );
            }
        }
    }

    #[test]
    fn a_cancel_wakes_an_open_child_once_also_before_its_start() {
        let cancel = ChildCommand::Cancel(WAITING_ONLY);
        for begin in [ChildBegin::NotBegun, ChildBegin::Begun] {
            let open = ChildFacts {
                begin,
                ..child(ChildStanding::Open)
            };
            assert_eq!(delivery_of(cancel, &open), ChildDelivery::ItemAndWake);
            let cancelled = ChildFacts {
                waiting_cancel: WaitingCancel::Cancel(WAITING_ONLY),
                ..open
            };
            assert_eq!(delivery_of(cancel, &cancelled), ChildDelivery::Nothing);
            assert_eq!(
                delivery_of(ChildCommand::Cancel(ALL_STEPS), &cancelled),
                ChildDelivery::ItemAndWake,
                "a wider policy is a new cancel"
            );
        }
        assert_eq!(
            delivery_of(cancel, &child(ChildStanding::Ended)),
            ChildDelivery::Nothing
        );
    }

    #[test]
    fn a_cancel_moves_a_child_that_cannot_apply_it_to_its_ending_and_writes_its_item_once() {
        let cancel = ChildCommand::Cancel(ALL_STEPS);
        for (standing, first) in [
            (ChildStanding::Quarantined, ChildDelivery::ItemAndEnding),
            (ChildStanding::Moving, ChildDelivery::ItemWakeAndEnding),
        ] {
            let stuck = child(standing);
            assert_eq!(delivery_of(cancel, &stuck), first, "{standing:?}");
            let cancelled = ChildFacts {
                waiting_cancel: WaitingCancel::Cancel(ALL_STEPS),
                ..stuck
            };
            assert_eq!(
                delivery_of(cancel, &cancelled),
                ChildDelivery::Ending,
                "{standing:?}"
            );
        }
    }

    #[test]
    fn only_an_open_child_can_have_a_version_move_in_its_way() {
        let child = Uuid::from_u128(1);
        let standing = |state: WorkflowRunState, pending| {
            ChildStanding::of_columns(child, state.to_db_code(), pending, None).ok()
        };
        for state in [WorkflowRunState::Active, WorkflowRunState::Paused] {
            assert_eq!(standing(state, None), Some(ChildStanding::Open));
            assert_eq!(standing(state, Some(2)), Some(ChildStanding::Moving));
        }
        assert_eq!(
            standing(WorkflowRunState::Quarantined, Some(2)),
            Some(ChildStanding::Quarantined)
        );
        assert_eq!(standing(WorkflowRunState::Ending, None), None);
    }

    #[test]
    fn a_cancel_of_an_ending_child_only_widens_its_policy() {
        for (stored, asked, wider) in [
            (WAITING_ONLY, WAITING_ONLY, false),
            (WAITING_ONLY, ALL_STEPS, true),
            (ALL_STEPS, WAITING_ONLY, false),
            (ALL_STEPS, ALL_STEPS, false),
        ] {
            let ending = delivery_of(
                ChildCommand::Cancel(asked),
                &child(ChildStanding::Ending(stored)),
            );
            let quarantined = delivery_of(
                ChildCommand::Cancel(asked),
                &child(ChildStanding::QuarantinedWhileEnding(stored)),
            );
            let expected = match wider {
                true => (ChildDelivery::ItemAndWake, ChildDelivery::Item),
                false => (ChildDelivery::Nothing, ChildDelivery::Nothing),
            };
            assert_eq!((ending, quarantined), expected, "{stored:?} {asked:?}");
        }
    }

    #[test]
    fn the_cascades_of_a_wake_up_hold_the_last_command_of_each_child_and_the_items_they_carry() {
        let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut cascades = ChildCascades::default();
        cascades.carry(4, &[], ChildCommand::Pause);
        assert!(cascades.is_empty() && !cascades.carries(4));
        cascades.carry(5, &[first, second], ChildCommand::Pause);
        cascades.send(second, ChildCommand::Cancel(ALL_STEPS));
        assert!(cascades.carries(5) && !cascades.carries(6));
        assert_eq!(
            cascades.commands,
            BTreeMap::from([
                (first, ChildCommand::Pause),
                (second, ChildCommand::Cancel(ALL_STEPS)),
            ])
        );
    }

    #[test]
    fn only_a_woken_child_leaves_its_run_limit() {
        let at_limit = LimitStanding::AtItsLimit {
            run_limit_id: 7,
            limit_key_digest: Uuid::from_u128(70),
        };
        let (cancelled, paused, gone) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::nil());
        let moving = Uuid::from_u128(3);
        let waits = ChildFacts {
            begin: ChildBegin::NotBegun,
            limit: at_limit,
            ..child(ChildStanding::Open)
        };
        let cancel = ChildCommand::Cancel(ALL_STEPS);
        let writes = DeliveryWrites::of(
            &[
                (gone, cancel),
                (cancelled, cancel),
                (paused, ChildCommand::Pause),
                (moving, cancel),
            ],
            &BTreeMap::from([
                (cancelled, waits),
                (paused, waits),
                (
                    moving,
                    ChildFacts {
                        standing: ChildStanding::Moving,
                        ..waits
                    },
                ),
            ]),
        );
        assert_eq!(
            writes,
            DeliveryWrites {
                items: vec![
                    (cancelled, cancel),
                    (paused, ChildCommand::Pause),
                    (moving, cancel),
                ],
                wakes: vec![cancelled, moving],
                at_their_limit: vec![cancelled, moving],
                limit_keys: vec![(7, Uuid::from_u128(70)); 2],
                to_ending: vec![moving],
            }
        );
    }
}
