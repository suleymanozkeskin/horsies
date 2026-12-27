//! The cancel of a task run, from an operator (an app call), a durable
//! function run (a recorded command, which runs the body below inside its
//! frontier transaction) or a task body's no-wait app. One synchronous
//! transaction:
//!
//! 1. the entry, read with no lock (its origin and its limit facts never
//!    change): a step task run of a workflow run (origin 4) is refused with
//!    nothing locked, as its workflow run commands it; with no entry, the
//!    command id probe answers a repeat, and the task run end answers the rest;
//! 2. a limited task run: its limit key lock, before the entry lock;
//! 3. the entry lock. A lock that waited for an attempt's end finds no row:
//!    the end deleted the entry. Steps 1 to 3 run again: they lock the entry of
//!    the next attempt after a retry, and find no entry after the task run's
//!    end;
//! 4. the command id probe with the operator command sweep mark: a repeat
//!    answers with its stored answer; a lost row answers that the record is
//!    gone; a task run's cancel of itself is refused;
//! 5. by the entry's state: a task run that has not begun ends cancelled with
//!    no attempt, with the command row (kind 9, answer 1); a running one, with
//!    the scope `StopIfRunning`, gets the stop request, the cancel notice and
//!    the command row (kind 9, answer 2), and with `OnlyIfNotRunning` is
//!    refused; a stopping one answers its stop facts with `StopIfRunning` and
//!    is refused with `OnlyIfNotRunning` (its body still runs).
//!
//! A cancel that writes nothing rolls back, and its answer waits for
//! replication. A hook task run (origins 5 and 6) and a task run that a
//! durable function sent (origin 7) cancel as plain task runs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use crate::broker::claims::{load_retention_classes_in, retention_leaf_name, RetentionClassMeta};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, one_row, query_in, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::run_limits::acquire_limit_key_locks;
use crate::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
    TerminalizationError,
};
use crate::catalog::{AttemptEndedBy, RunEndKind};
use crate::core::defaults::OPERATOR_REASON_MAXIMUM;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::identity::uuid7::{is_client_uuid7, uuid_time_birth_at};
use crate::core::history::outcomes::RangeState;
use crate::core::history::periods::{aligned_range_for_date, boundary_uuid};
use crate::core::lifecycle::{AttemptQueueState, MAX_TASK_ATTEMPTS};
use crate::core::task::info::TaskRunOrigin;
use crate::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::lifecycle::{
    insert_command_record_in, probe_command_id_in, CommandIssuer, CommandProbe, CommandRecord,
    CommandRecordKey, OperatorCommandKind, OtherCommand, StoredAnswer,
};
use crate::workflow_engine::signals::wait_for_replication;
use crate::workflow_engine::stop_notices::{request_stops_in, StopRequestTime};

static PEEK_CANCEL_LOCKS: TypedStatement = TypedStatement::new(
    "lifecycle_peek_cancel_locks",
    "SELECT origin, workflow_run_id, \
         CASE WHEN run_limit_id IS NOT NULL AND limit_key_digest IS NOT NULL \
              THEN horsies.horsies_run_limit_lock_key(run_limit_id, limit_key_digest) \
              ELSE NULL \
         END AS limit_lock_key \
     FROM horsies.horsies_attempt_queue \
     WHERE task_run_id = $1",
    &[ParameterType::Uuid],
);

/// The entry lock of a cancel. `FOR NO KEY UPDATE`: a stop request changes
/// no key column of the entry, so it does not wait for a live output write of
/// the attempt (`FOR KEY SHARE`), and every other writer of the entry still
/// waits for it. A cancel that deletes the entry takes the stronger lock at
/// its delete.
static LOCK_ATTEMPT_FOR_CANCEL: TypedStatement = TypedStatement::new(
    "lifecycle_lock_attempt_for_cancel",
    "SELECT state, retention_class_id, worker_id, claim_generation, \
            stop_cause, stop_requested_at \
     FROM horsies.horsies_attempt_queue \
     WHERE task_run_id = $1 \
     FOR NO KEY UPDATE",
    &[ParameterType::Uuid],
);

static CHECK_LEAF_EXISTS: TypedStatement = TypedStatement::new(
    "lifecycle_check_leaf_exists",
    "SELECT to_regclass('horsies.' || $1) IS NOT NULL AS exists, \
            to_char((horsies.horsies_now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD') AS today, \
            r.range_id, r.state, r.closed_at, r.purged_at, r.dropped_at \
     FROM (VALUES (1)) AS probe(_) \
     LEFT JOIN horsies.horsies_partition_ranges r \
       ON $3 IS NOT NULL \
      AND r.retention_class_id = $2 \
      AND r.lower_id = $3",
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Uuid,
    ],
);

static PROBE_ENDED_WITH_CLASS: TypedStatement = TypedStatement::new(
    "lifecycle_probe_ended_with_class",
    "SELECT outcome, ended_at \
     FROM horsies.horsies_task_run_ends \
     WHERE task_run_id = $1 \
       AND retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static PROBE_ENDED_ANY_CLASS: TypedStatement = TypedStatement::new(
    "lifecycle_probe_ended_any_class",
    "SELECT outcome, ended_at \
     FROM horsies.horsies_task_run_ends \
     WHERE task_run_id = $1 \
     LIMIT 1",
    &[ParameterType::Uuid],
);

/// What a cancel does to a task run whose body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CancelScope {
    /// The body is asked to stop; the task run ends cancelled when it stopped.
    StopIfRunning,
    /// A running task run refuses the cancel; nothing is written.
    OnlyIfNotRunning,
}

impl CancelScope {
    /// The code of the scope in a recorded command's digest. Pure.
    pub const fn digest_code(self) -> u8 {
        match self {
            Self::StopIfRunning => 1,
            Self::OnlyIfNotRunning => 2,
        }
    }
}

/// Who requested cancellation of a task run: the end's `ended_by` and error
/// code follow it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelTaskRunCause {
    /// An operator's cancel (`ended_by = 3`, `TASK_CANCELLED`).
    Operator,
    /// A run's cancel (`ended_by = 7`, `CANCELLED_BY_RUN`).
    ByRun,
}

impl CancelTaskRunCause {
    /// The cause of a cancel from its issuer. Pure.
    pub const fn of(issuer: CommandIssuer) -> Self {
        match issuer {
            CommandIssuer::Operator => Self::Operator,
            CommandIssuer::DurableRun { .. } | CommandIssuer::TaskRun { .. } => Self::ByRun,
        }
    }

    pub const fn ended_by(self) -> AttemptEndedBy {
        match self {
            Self::Operator => AttemptEndedBy::TaskRunCancel,
            Self::ByRun => AttemptEndedBy::TaskRunCancelByRun,
        }
    }

    pub const fn error_code(self) -> &'static str {
        match self {
            Self::Operator => "TASK_CANCELLED",
            Self::ByRun => "CANCELLED_BY_RUN",
        }
    }
}

/// One cancel of one task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunCancel {
    pub task_run_id: Uuid,
    /// The task run's retention class when the caller knows it; the read of
    /// an end without it reads every class.
    pub retention_class_id: Option<i16>,
    pub scope: CancelScope,
    /// A client-made UUIDv7, or the engine-made id of a recorded command.
    pub command_id: Uuid,
    /// 1 to `OPERATOR_REASON_MAXIMUM` bytes.
    pub operator_reason: String,
    pub issuer: CommandIssuer,
}

impl TaskRunCancel {
    /// The stored identity of this cancel. Pure.
    const fn record_key(&self) -> CommandRecordKey {
        CommandRecordKey {
            command_id: self.command_id,
            issuer: self.issuer,
            kind: OperatorCommandKind::TaskRunCancel,
            subject_id: self.task_run_id,
        }
    }
}

/// Outcome of [`cancel_task_run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelTaskRunOutcome {
    /// A task run that had not begun (`state IN (1, 2, 4, 6, 7)`) ended
    /// cancelled; the command row committed with it (answer 1).
    Cancelled {
        ended_at: DateTime<Utc>,
        prior_state: AttemptQueueState,
    },
    /// A running task run (`state = 3`) moved to stop requested (`state = 5`)
    /// and owes a cancel notice to its worker; the command row committed with
    /// it (answer 2).
    CancelRequested {
        worker_id: i32,
        claim_generation: i64,
        stop_requested_at: DateTime<Utc>,
    },
    /// A repeat of this command id found its own row; nothing was written.
    AlreadyApplied {
        applied_at: DateTime<Utc>,
        answer: StoredAnswer,
    },
    /// The task run's stop was requested already (`state = 5`).
    AlreadyCancelling {
        stop_requested_at: DateTime<Utc>,
        stop_cause: AttemptEndedBy,
    },
    /// The body runs (begun or stopping) and the scope is `OnlyIfNotRunning`;
    /// nothing was written.
    RefusedTaskRunning,
    /// The task run has ended.
    AlreadyEnded {
        outcome: RunEndKind,
        ended_at: DateTime<Utc>,
    },
    /// No entry and no end of this task run.
    TaskAbsent,
    /// The task run is a step of a workflow run (origin 4): its commands go
    /// through its workflow run. Nothing was locked or written.
    TaskRunIsStepOfWorkflowRun { workflow_run_id: Uuid },
    /// A task run's cancel named the task run itself.
    CommandOnOwnRun,
    /// The command id names another command; nothing was written.
    CommandIdReused { stored: OtherCommand },
    /// No row of this command id, and the sweep may have deleted it.
    RequestRecordLostToRetention { deleted_below: DateTime<Utc> },
    /// The end leaf of the task run does not exist yet, and partition
    /// maintenance covers its window.
    MissingLeaf { leaf_name: String },
    /// The end leaf of the task run does not exist, and partition maintenance
    /// does not cover its window (an earlier period window, or a range that is
    /// closed-purged, detaching or dropped).
    EndLeafNotCovered { leaf_name: String },
}

/// A cancel that the client boundary refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TaskRunCancelValidationError {
    #[error("operator reason of {bytes} bytes is outside 1..={OPERATOR_REASON_MAXIMUM}")]
    ReasonLength { bytes: usize },
    #[error("command id {command_id} is not a client UUIDv7")]
    CommandIdNotUuid7 { command_id: Uuid },
}

/// Errors executing [`cancel_task_run`].
#[derive(Debug, thiserror::Error)]
pub enum CancelTaskRunError {
    #[error(transparent)]
    Invalid(#[from] TaskRunCancelValidationError),
    #[error(transparent)]
    Terminalization(#[from] TerminalizationError),
    #[error("commit reply for `{statement}` was lost; repeat with the same command id: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<StatementFailure> for CancelTaskRunError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::Statement(failure))
    }
}

impl From<RowDecodeError> for CancelTaskRunError {
    fn from(error: RowDecodeError) -> Self {
        Self::Broker(BrokerError::RowDecode(error))
    }
}

impl From<ContractBreach> for CancelTaskRunError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(BrokerError::ReadContract(breach))
    }
}

/// What the cancel's transaction holds for its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CancelWrites {
    /// Nothing written: the caller rolls back (or, inside a frontier, keeps
    /// only its own writes).
    Nothing,
    /// The cancel wrote its change and its command row.
    Written,
    /// As `Written`, with an owed notice to wake after the commit.
    WrittenWithNotice,
}

/// Checks the reason of a cancel of a task run, whoever gives it. Pure.
pub(crate) fn check_cancel_reason(reason: &str) -> Result<(), TaskRunCancelValidationError> {
    let bytes = reason.len();
    match (1..=OPERATOR_REASON_MAXIMUM).contains(&bytes) {
        true => Ok(()),
        false => Err(TaskRunCancelValidationError::ReasonLength { bytes }),
    }
}

/// Validates a cancel at the client boundary. Pure.
///
/// Errors: a reason outside 1 to `OPERATOR_REASON_MAXIMUM` bytes; an
/// operator's or a task run's command id that is not a client UUIDv7.
pub fn validate_task_run_cancel(
    cancel: &TaskRunCancel,
) -> Result<(), TaskRunCancelValidationError> {
    check_cancel_reason(&cancel.operator_reason)?;
    let needs_client_id = match cancel.issuer {
        CommandIssuer::Operator | CommandIssuer::TaskRun { .. } => true,
        CommandIssuer::DurableRun { .. } => false,
    };
    if needs_client_id && !is_client_uuid7(cancel.command_id) {
        return Err(TaskRunCancelValidationError::CommandIdNotUuid7 {
            command_id: cancel.command_id,
        });
    }
    Ok(())
}

/// Cancels a task run in one synchronous transaction.
///
/// Errors: an invalid cancel; a lost commit reply
/// ([`CancelTaskRunError::OutcomeUnknown`]: repeat with the same command id);
/// a failed statement or end (nothing committed).
pub async fn cancel_task_run(
    pool: &CorePool,
    log: StatementLog,
    cancel: &TaskRunCancel,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<CancelTaskRunOutcome, CancelTaskRunError> {
    validate_task_run_cancel(cancel)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_ATTEMPT_FOR_CANCEL, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::Statement)?;
    let (outcome, writes) = match cancel_task_run_in_tx(&mut tx, log, cancel, deadline).await {
        Ok(done) => done,
        Err(err) => {
            roll_back(tx, deadline).await?;
            return Err(err);
        }
    };
    match writes {
        CancelWrites::Nothing => {
            roll_back(tx, deadline).await?;
            wait_for_replication(&mut conn, log, deadline).await?;
        }
        CancelWrites::Written | CancelWrites::WrittenWithNotice => {
            commit_cancel(tx, deadline).await?;
            if let (CancelWrites::WrittenWithNotice, Some(open_pools)) = (writes, notice_pump) {
                NoticePump::poke(open_pools);
            }
        }
    }
    Ok(outcome)
}

async fn commit_cancel(
    tx: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), CancelTaskRunError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(CancelTaskRunError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(CancelTaskRunError::from(failure)),
        },
    }
}

/// The entry of a task run, read with no lock.
enum EntryPeek {
    /// No entry: the task run ended, or never existed.
    NoEntry,
    /// A step task run of a workflow run.
    StepOfWorkflowRun { workflow_run_id: Uuid },
    /// An entry that a task run cancel may act on, with its limit key lock.
    Cancellable { limit_lock_key: Option<i32> },
}

/// The cancel body inside the caller's transaction: the locks, the probe,
/// the decision and the writes. The caller commits or rolls back by the
/// returned writes.
///
/// Errors: a failed statement or end.
pub(crate) async fn cancel_task_run_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    deadline: WorkDeadline,
) -> Result<(CancelTaskRunOutcome, CancelWrites), CancelTaskRunError> {
    let nothing = |outcome| Ok((outcome, CancelWrites::Nothing));
    let locked = match lock_entry(tx, log, cancel.task_run_id, deadline).await? {
        EntryLock::NoEntry => return no_entry_answer(tx, log, cancel, deadline).await,
        EntryLock::StepOfWorkflowRun { workflow_run_id } => {
            return nothing(CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { workflow_run_id })
        }
        EntryLock::Held(locked) => locked,
    };
    if let Some(answer) = probe_answer(tx, log, cancel, deadline).await? {
        return nothing(answer);
    }
    if issued_by_target(cancel) {
        return nothing(CancelTaskRunOutcome::CommandOnOwnRun);
    }
    act_on_locked_entry(tx, log, cancel, &locked, deadline).await
}

/// The entry of a task run after the locks of its cancel.
enum EntryLock {
    /// No entry: the task run ended, or never existed.
    NoEntry,
    /// A step task run of a workflow run: nothing is locked.
    StepOfWorkflowRun { workflow_run_id: Uuid },
    /// The locked entry; its limit key lock is held too.
    Held(crate::db::Row),
}

/// Locks the entry of `task_run_id`, after its limit key lock.
///
/// The end of an attempt deletes its entry, and a retry inserts the entry of
/// the next attempt in the same transaction. A lock that waited for that
/// transaction finds no row and does not see the new entry; the next round
/// does. A round that finds no row saw one attempt end, so a task run has at
/// most [`MAX_TASK_ATTEMPTS`] of them.
///
/// Errors: a failed statement; more rounds than a task run has attempts.
async fn lock_entry(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<EntryLock, CancelTaskRunError> {
    for _round in 0..MAX_TASK_ATTEMPTS {
        match peek_entry(tx, log, task_run_id, deadline).await? {
            EntryPeek::NoEntry => return Ok(EntryLock::NoEntry),
            EntryPeek::StepOfWorkflowRun { workflow_run_id } => {
                return Ok(EntryLock::StepOfWorkflowRun { workflow_run_id })
            }
            EntryPeek::Cancellable { limit_lock_key } => {
                if let Some(key) = limit_lock_key {
                    acquire_limit_key_locks(tx, log, &[key], deadline).await?;
                }
            }
        }
        let lock = LOCK_ATTEMPT_FOR_CANCEL.bind().value(&task_run_id).finish();
        let locked_rows = query_in(tx, log, &lock, deadline).await?;
        if let Some(locked) = locked_rows.into_iter().next() {
            return Ok(EntryLock::Held(locked));
        }
    }
    Err(ContractBreach::impossible(
        format!("the entry of task run {task_run_id}"),
        format!("it was replaced {MAX_TASK_ATTEMPTS} times before its cancel locked it"),
    )
    .into())
}

/// Whether a task run's cancel names the task run itself. Pure.
const fn issued_by_target(cancel: &TaskRunCancel) -> bool {
    match cancel.issuer {
        CommandIssuer::TaskRun { task_run_id } => {
            task_run_id.as_u128() == cancel.task_run_id.as_u128()
        }
        CommandIssuer::Operator | CommandIssuer::DurableRun { .. } => false,
    }
}

/// The queue entry of `task_run_id` as the subject of a breach. Pure.
fn entry_of(task_run_id: Uuid) -> String {
    format!("the queue entry of task run {task_run_id}")
}

/// Reads the entry with no lock and decodes its origin.
///
/// Errors: a failed statement; an unknown origin, or a step entry with no
/// workflow run ([`BrokerError::ReadContract`]).
async fn peek_entry(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<EntryPeek, CancelTaskRunError> {
    let peek = PEEK_CANCEL_LOCKS.bind().value(&task_run_id).finish();
    let rows = query_in(tx, log, &peek, deadline).await?;
    let Some(row) = rows.first() else {
        return Ok(EntryPeek::NoEntry);
    };
    let origin_code: i16 = column(row, &PEEK_CANCEL_LOCKS, "origin")?;
    let workflow_run_id: Option<Uuid> = column(row, &PEEK_CANCEL_LOCKS, "workflow_run_id")?;
    let origin = TaskRunOrigin::from_db_code(origin_code).ok_or_else(|| {
        ContractBreach::outside_its_set(entry_of(task_run_id), "origin", origin_code)
    })?;
    match origin {
        TaskRunOrigin::WorkflowStep => {
            let workflow_run_id = workflow_run_id.ok_or_else(|| {
                let fact = "workflow run, and its origin is a workflow step";
                ContractBreach::fact_missing(entry_of(task_run_id), fact)
            })?;
            Ok(EntryPeek::StepOfWorkflowRun { workflow_run_id })
        }
        TaskRunOrigin::Send
        | TaskRunOrigin::ScheduleFire
        | TaskRunOrigin::Rerun
        | TaskRunOrigin::StepHook
        | TaskRunOrigin::RunHook
        | TaskRunOrigin::SentByDurableFunction
        | TaskRunOrigin::SentByTaskRun => Ok(EntryPeek::Cancellable {
            limit_lock_key: column(row, &PEEK_CANCEL_LOCKS, "limit_lock_key")?,
        }),
    }
}

/// The answer of the command id probe that ends the cancel: a repeat, an id
/// of another command, or a lost record; `None` for a first call.
async fn probe_answer(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    deadline: WorkDeadline,
) -> Result<Option<CancelTaskRunOutcome>, CancelTaskRunError> {
    Ok(
        match probe_command_id_in(tx, log, &cancel.record_key(), deadline).await? {
            CommandProbe::NotRecorded => None,
            CommandProbe::AlreadyApplied { applied_at, answer } => {
                Some(CancelTaskRunOutcome::AlreadyApplied { applied_at, answer })
            }
            CommandProbe::IdOfAnotherCommand(stored) => {
                Some(CancelTaskRunOutcome::CommandIdReused { stored })
            }
            CommandProbe::LostToRetention { deleted_below } => {
                Some(CancelTaskRunOutcome::RequestRecordLostToRetention { deleted_below })
            }
        },
    )
}

/// The answer of a cancel that found no entry: its repeat's stored answer,
/// a lost record, or the task run end.
async fn no_entry_answer(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    deadline: WorkDeadline,
) -> Result<(CancelTaskRunOutcome, CancelWrites), CancelTaskRunError> {
    if let Some(answer) = probe_answer(tx, log, cancel, deadline).await? {
        return Ok((answer, CancelWrites::Nothing));
    }
    // An inline step has a task run and no queue entry: its body that names
    // its own run is refused for that, not answered as absent.
    if issued_by_target(cancel) {
        return Ok((CancelTaskRunOutcome::CommandOnOwnRun, CancelWrites::Nothing));
    }
    let ended = probe_ended_outcome(
        tx,
        log,
        cancel.task_run_id,
        cancel.retention_class_id,
        deadline,
    )
    .await?;
    Ok((ended, CancelWrites::Nothing))
}

/// Acts on the locked entry by its state.
///
/// Errors: a failed statement; a state code outside the entry's CHECK, or a
/// stopping entry with no stop facts ([`BrokerError::ReadContract`]).
async fn act_on_locked_entry(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    locked: &crate::db::Row,
    deadline: WorkDeadline,
) -> Result<(CancelTaskRunOutcome, CancelWrites), CancelTaskRunError> {
    let state_code: i16 = column(locked, &LOCK_ATTEMPT_FOR_CANCEL, "state")?;
    let state = AttemptQueueState::from_db_code(state_code).ok_or_else(|| {
        ContractBreach::outside_its_set(entry_of(cancel.task_run_id), "state", state_code)
    })?;
    match (state, cancel.scope) {
        (AttemptQueueState::Begun, CancelScope::StopIfRunning) => {
            request_stop_in(tx, log, cancel, deadline).await
        }
        (
            AttemptQueueState::Begun | AttemptQueueState::StopRequested,
            CancelScope::OnlyIfNotRunning,
        ) => Ok((
            CancelTaskRunOutcome::RefusedTaskRunning,
            CancelWrites::Nothing,
        )),
        (AttemptQueueState::StopRequested, CancelScope::StopIfRunning) => Ok((
            already_cancelling(cancel.task_run_id, locked)?,
            CancelWrites::Nothing,
        )),
        (
            AttemptQueueState::Waiting
            | AttemptQueueState::Claimed
            | AttemptQueueState::Parked
            | AttemptQueueState::WaitsForLimitPlace
            | AttemptQueueState::ArrivesWhenDue,
            CancelScope::StopIfRunning | CancelScope::OnlyIfNotRunning,
        ) => {
            let retention_class_id: i16 =
                column(locked, &LOCK_ATTEMPT_FOR_CANCEL, "retention_class_id")?;
            end_cancelled_in(tx, log, cancel, (state, retention_class_id), deadline).await
        }
    }
}

/// The stop facts of a stopping entry. Pure.
///
/// Errors: a column that does not decode; a stopping entry without its stop
/// cause and time, or with an unknown cause ([`BrokerError::ReadContract`]).
fn already_cancelling(
    task_run_id: Uuid,
    locked: &crate::db::Row,
) -> Result<CancelTaskRunOutcome, BrokerError> {
    let code: Option<i16> = column(locked, &LOCK_ATTEMPT_FOR_CANCEL, "stop_cause")?;
    let at: Option<DateTime<Utc>> = column(locked, &LOCK_ATTEMPT_FOR_CANCEL, "stop_requested_at")?;
    let (Some(code), Some(stop_requested_at)) = (code, at) else {
        let fact = "stop cause or stop time, and its stop is requested";
        return Err(ContractBreach::fact_missing(entry_of(task_run_id), fact).into());
    };
    let stop_cause = AttemptEndedBy::from_db_code(code).ok_or_else(|| {
        ContractBreach::outside_its_set(entry_of(task_run_id), "stop cause", code)
    })?;
    Ok(CancelTaskRunOutcome::AlreadyCancelling {
        stop_requested_at,
        stop_cause,
    })
}

/// The stop request of a running task run, its notice and its command row.
async fn request_stop_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    deadline: WorkDeadline,
) -> Result<(CancelTaskRunOutcome, CancelWrites), CancelTaskRunError> {
    let stops = request_stops_in(
        tx,
        log,
        &[cancel.task_run_id],
        CancelTaskRunCause::of(cancel.issuer).ended_by(),
        StopRequestTime::OfTheStatement,
        deadline,
    )
    .await?;
    let [stopped] = stops.as_slice() else {
        // This transaction holds the lock of the entry, and read it begun.
        let breach = ContractBreach::impossible(
            format!("the stop request of task run {}", cancel.task_run_id),
            format!(
                "its locked entry is begun, and the request reached {} attempts",
                stops.len()
            ),
        );
        return Err(BrokerError::TerminalizationContract(breach).into());
    };
    record_cancel_in(
        tx,
        log,
        cancel,
        StoredAnswer::StopRequested,
        stopped.stop_requested_at,
        deadline,
    )
    .await?;
    Ok((
        CancelTaskRunOutcome::CancelRequested {
            worker_id: stopped.worker_id,
            claim_generation: stopped.claim_generation,
            stop_requested_at: stopped.stop_requested_at,
        },
        CancelWrites::WrittenWithNotice,
    ))
}

/// The end cancelled (no attempt) of a task run that has not begun, and its
/// command row.
async fn end_cancelled_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    (prior_state, retention_class_id): (AttemptQueueState, i16),
    deadline: WorkDeadline,
) -> Result<(CancelTaskRunOutcome, CancelWrites), CancelTaskRunError> {
    if let Some(missing) =
        missing_end_leaf(tx, log, cancel.task_run_id, retention_class_id, deadline).await?
    {
        return Ok((missing.into_outcome(), CancelWrites::Nothing));
    }
    let cause = CancelTaskRunCause::of(cancel.issuer);
    let item = EndTaskRunItem::cancelled(
        cancel.task_run_id,
        retention_class_id,
        cause.ended_by(),
        cause.error_code(),
    );
    let mut batch = end_task_run_batch_in_tx(
        tx,
        log,
        None,
        std::slice::from_ref(&item),
        EndBatchOptions::default(),
        deadline,
    )
    .await?;
    let (_, item_out) = batch.results.pop().ok_or_else(|| {
        ContractBreach::impossible(
            format!("the end of the cancelled task run {}", cancel.task_run_id),
            "its batch answered no item",
        )
    })?;
    finish_cancelled_end_in(
        tx,
        log,
        cancel,
        (prior_state, retention_class_id),
        (item_out, batch.emitted_notices),
        deadline,
    )
    .await
}

/// Completes a non-running cancel after `end_task_run_batch_in_tx` answered.
async fn finish_cancelled_end_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    (prior_state, retention_class_id): (AttemptQueueState, i16),
    (item_out, emitted_notices): (EndTaskRunItemOutcome, bool),
    deadline: WorkDeadline,
) -> Result<(CancelTaskRunOutcome, CancelWrites), CancelTaskRunError> {
    match item_out {
        EndTaskRunItemOutcome::Applied { ended_at, .. } => {
            record_cancel_in(tx, log, cancel, StoredAnswer::Applied, ended_at, deadline).await?;
            let writes = match emitted_notices {
                true => CancelWrites::WrittenWithNotice,
                false => CancelWrites::Written,
            };
            Ok((
                CancelTaskRunOutcome::Cancelled {
                    ended_at,
                    prior_state,
                },
                writes,
            ))
        }
        EndTaskRunItemOutcome::AlreadyApplied { .. }
        | EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. } => {
            let ended = probe_ended_outcome(
                tx,
                log,
                cancel.task_run_id,
                Some(retention_class_id),
                deadline,
            )
            .await?;
            Ok((ended, CancelWrites::Nothing))
        }
        EndTaskRunItemOutcome::MissingLeaf { leaf_name } => {
            let outcome =
                match missing_end_leaf(tx, log, cancel.task_run_id, retention_class_id, deadline)
                    .await?
                {
                    Some(missing) => missing.into_outcome(),
                    None => CancelTaskRunOutcome::MissingLeaf { leaf_name },
                };
            Ok((outcome, CancelWrites::Nothing))
        }
        EndTaskRunItemOutcome::TaskAbsent => {
            Ok((CancelTaskRunOutcome::TaskAbsent, CancelWrites::Nothing))
        }
    }
}

/// Whether a missing end leaf belongs to a window that maintenance covers.
enum MissingEndLeaf {
    /// Maintenance covers this window on its next pass.
    CoveredByMaintenance { leaf_name: String },
    /// Maintenance does not cover this window.
    NotCoveredByMaintenance { leaf_name: String },
}

impl MissingEndLeaf {
    fn into_outcome(self) -> CancelTaskRunOutcome {
        match self {
            Self::CoveredByMaintenance { leaf_name } => {
                CancelTaskRunOutcome::MissingLeaf { leaf_name }
            }
            Self::NotCoveredByMaintenance { leaf_name } => {
                CancelTaskRunOutcome::EndLeafNotCovered { leaf_name }
            }
        }
    }
}

/// The leaf name and optional aligned period window `(lower_id, upper_date)` of
/// `task_run_id` in `retention_class_id`. Pure.
fn end_leaf_target(
    task_run_id: Uuid,
    retention_class_id: i16,
    meta: RetentionClassMeta,
) -> Result<(String, Option<(Uuid, NaiveDate)>), BrokerError> {
    match meta {
        RetentionClassMeta::Forever => {
            let leaf_name = retention_leaf_name(
                "horsies_task_run_ends",
                task_run_id,
                retention_class_id,
                meta,
            )?;
            Ok((leaf_name, None))
        }
        RetentionClassMeta::Period { leaf_days } => {
            let birth = uuid_time_birth_at(task_run_id).ok_or_else(|| {
                ContractBreach::does_not_decode(
                    format!("the id {task_run_id} of a row of horsies_task_run_ends"),
                    "it is neither a UUIDv7 nor an engine UUIDv8, so it has no birth time",
                )
            })?;
            let (lower_date, upper_date) = aligned_range_for_date(birth.date_naive(), leaf_days);
            let leaf_name =
                period_leaf_name("horsies_task_run_ends", retention_class_id, lower_date)?;
            Ok((
                leaf_name.as_str().to_owned(),
                Some((boundary_uuid(lower_date), upper_date)),
            ))
        }
    }
}

/// Whether partition maintenance creates missing leaves for a period window
/// ending at `upper_date`, given database UTC date `today` and the recorded
/// range state (if any). Pure.
pub(crate) fn is_window_covered_by_maintenance(
    upper_date: NaiveDate,
    today: NaiveDate,
    range_state: Option<RangeState>,
) -> bool {
    if upper_date <= today {
        return false;
    }
    match range_state {
        None
        | Some(RangeState::Open)
        | Some(RangeState::Pinned { .. })
        | Some(RangeState::Closed {
            purged_at: None, ..
        }) => true,
        Some(
            RangeState::Closed {
                purged_at: Some(_), ..
            }
            | RangeState::Detaching { .. }
            | RangeState::Dropped { .. },
        ) => false,
    }
}

/// Decodes the optional `horsies_partition_ranges` row joined by
/// [`CHECK_LEAF_EXISTS`].
fn decode_joined_range_state(row: &crate::db::Row) -> Result<Option<RangeState>, BrokerError> {
    let range_id: Option<i32> = column(row, &CHECK_LEAF_EXISTS, "range_id")?;
    let Some(range_id) = range_id else {
        return Ok(None);
    };
    let state_code: i16 = column(row, &CHECK_LEAF_EXISTS, "state")?;
    let closed_at: Option<DateTime<Utc>> = column(row, &CHECK_LEAF_EXISTS, "closed_at")?;
    let purged_at: Option<DateTime<Utc>> = column(row, &CHECK_LEAF_EXISTS, "purged_at")?;
    let dropped_at: Option<DateTime<Utc>> = column(row, &CHECK_LEAF_EXISTS, "dropped_at")?;
    Ok(Some(RangeState::from_stored(
        range_id, state_code, closed_at, purged_at, dropped_at,
    )?))
}

/// The task run's missing end leaf and whether partition maintenance covers
/// its window, in one statement.
async fn missing_end_leaf(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<Option<MissingEndLeaf>, CancelTaskRunError> {
    let classes = load_retention_classes_in(tx, log, &[retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&retention_class_id) else {
        return Ok(None);
    };
    let (leaf_name, period_window) = end_leaf_target(task_run_id, retention_class_id, meta)?;
    let lower_id = period_window.map(|(lower, _)| lower);
    let exists_rows = query_in(
        tx,
        log,
        &CHECK_LEAF_EXISTS
            .bind()
            .value(&leaf_name)
            .value(&retention_class_id)
            .value(&lower_id)
            .finish(),
        deadline,
    )
    .await?;
    let row = one_row(exists_rows, &CHECK_LEAF_EXISTS)?;
    let exists: bool = column(&row, &CHECK_LEAF_EXISTS, "exists")?;
    if exists {
        return Ok(None);
    }
    let Some((_, upper_date)) = period_window else {
        return Ok(Some(MissingEndLeaf::CoveredByMaintenance { leaf_name }));
    };
    let today_text: String = column(&row, &CHECK_LEAF_EXISTS, "today")?;
    let today = NaiveDate::parse_from_str(&today_text, "%Y-%m-%d").map_err(|cause| {
        ContractBreach::does_not_decode(format!("the date {today_text:?} of the database"), cause)
    })?;
    let range_state = decode_joined_range_state(&row)?;
    match is_window_covered_by_maintenance(upper_date, today, range_state) {
        true => Ok(Some(MissingEndLeaf::CoveredByMaintenance { leaf_name })),
        false => Ok(Some(MissingEndLeaf::NotCoveredByMaintenance { leaf_name })),
    }
}

/// Inserts the cancel's operator command row (kind 9).
async fn record_cancel_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    cancel: &TaskRunCancel,
    answer: StoredAnswer,
    applied_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), CancelTaskRunError> {
    let record = CommandRecord {
        key: cancel.record_key(),
        answer,
        operator_reason: &cancel.operator_reason,
        applied_at,
    };
    insert_command_record_in(tx, log, &record, deadline).await?;
    Ok(())
}

/// The end of a task run with no entry: its end state, or its absence.
///
/// Errors: a failed statement; an outcome code outside the CHECK of the end
/// ([`BrokerError::ReadContract`]).
async fn probe_ended_outcome(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_hint: Option<i16>,
    deadline: WorkDeadline,
) -> Result<CancelTaskRunOutcome, CancelTaskRunError> {
    let (statement, rows) = match retention_class_hint {
        Some(class) => {
            let bound = PROBE_ENDED_WITH_CLASS
                .bind()
                .value(&task_run_id)
                .value(&class)
                .finish();
            (
                &PROBE_ENDED_WITH_CLASS,
                query_in(tx, log, &bound, deadline).await?,
            )
        }
        None => {
            let bound = PROBE_ENDED_ANY_CLASS.bind().value(&task_run_id).finish();
            (
                &PROBE_ENDED_ANY_CLASS,
                query_in(tx, log, &bound, deadline).await?,
            )
        }
    };
    let Some(row) = rows.first() else {
        return Ok(CancelTaskRunOutcome::TaskAbsent);
    };
    let outcome_code: i16 = column(row, statement, "outcome")?;
    let outcome = RunEndKind::from_db_code(outcome_code).ok_or_else(|| {
        let end = format!("the end of task run {task_run_id}");
        ContractBreach::outside_its_set(end, "outcome", outcome_code)
    })?;
    Ok(CancelTaskRunOutcome::AlreadyEnded {
        outcome,
        ended_at: column(row, statement, "ended_at")?,
    })
}

#[cfg(test)]
pub(crate) mod test_cancels {
    use super::*;
    use crate::core::history::identity::uuid7::mint_task_id;

    /// A cancel of `task_run_id` with a fresh client command id: an
    /// operator's, or a task run's for `CancelTaskRunCause::ByRun`.
    pub(crate) fn cancel_of(
        task_run_id: Uuid,
        retention_class_id: Option<i16>,
        cause: CancelTaskRunCause,
        scope: CancelScope,
    ) -> TaskRunCancel {
        TaskRunCancel {
            task_run_id,
            retention_class_id,
            scope,
            command_id: mint_task_id().expect("a command id"),
            operator_reason: "cancel test".to_owned(),
            issuer: match cause {
                CancelTaskRunCause::Operator => CommandIssuer::Operator,
                CancelTaskRunCause::ByRun => CommandIssuer::TaskRun {
                    task_run_id: mint_task_id().expect("an issuing task run id"),
                },
            },
        }
    }
}

#[cfg(test)]
mod tests;
