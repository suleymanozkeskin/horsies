//! Where the attempts of a task run: the read of a task's placement, and the two
//! operator commands that change it (`perennial_task_names.placement`).
//!
//! The database finds a task that crashes shared child processes by itself
//! (`perennial_suspect_tasks`, `perennial_settle_sent_alone`). Here is what an operator reads
//! and does: [`read_task_placement`], and [`place_task`], one statement that calls
//! `perennial_place_task`. That function locks the row of the task name, looks for the same
//! command id, and writes the placement, the command record and the feed event together.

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

use crate::broker::core_rows::{
    checkout_batch, checkout_reserved, column, first_row, one_row, query_on, read_on,
    required_column, StatementLog,
};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, FromSql, ParameterType, Row, StatementFailure,
    TypedStatement,
};
use perennial_core_model::core::defaults::MAX_CLIENT_CLOCK_SKEW_SECS;

static READ_TASK_PLACEMENT: TypedStatement = TypedStatement::new(
    "task_placement_read",
    "SELECT placement, tests_owed, tests_open, runs_without_crash, found_by, \
            found_in_task_run_id, placed_at, placed_reason \
     FROM perennial.perennial_task_names \
     WHERE name = $1 AND kind = 1",
    &[ParameterType::Text],
);

static PLACE_TASK: TypedStatement = TypedStatement::new(
    "task_placement_place",
    "SELECT outcome, at, stored_kind, stored_subject, deleted_below \
     FROM perennial.perennial_place_task($1, $2, $3, $4, $5::bigint::float8 * interval '1 second')",
    &[
        ParameterType::Uuid,
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Text,
        ParameterType::Int8,
    ],
);

static READ_TASKS_NOT_SHARED: TypedStatement = TypedStatement::new(
    "task_placement_read_not_shared",
    "SELECT name, placement FROM perennial.perennial_task_names \
     WHERE placement IN (2, 3, 4) AND execution_mode IN (2, 3) ORDER BY name",
    &[],
);

/// Where the attempts of a shared task run that do not all share a process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotSharedPlacement {
    /// Some of its next attempts run alone, as tests.
    OnTest,
    /// Each of its attempts runs alone.
    RunsAlone,
}

/// A shared task whose attempts do not all share a process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskNotShared {
    pub task_name: String,
    pub placement: NotSharedPlacement,
}

/// How the engine found that a task ends or holds its child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoundBy {
    /// Its attempt was alone in a fresh child process, and the process died.
    CrashedAlone,
    /// Its attempt held the event loop of its child process.
    BlockedEventLoop,
    /// The body of its attempt did not stop.
    Stuck,
    /// Its attempt was alone in a fresh child process, and the process passed
    /// its memory limit.
    PassedMemoryLimitAlone,
}

impl FoundBy {
    /// The value of the stored code; `None` for a code that the schema does not
    /// hold. Pure.
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::CrashedAlone),
            2 => Some(Self::BlockedEventLoop),
            3 => Some(Self::Stuck),
            4 => Some(Self::PassedMemoryLimitAlone),
            _ => None,
        }
    }
}

/// Why each attempt of a task runs alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AloneCause {
    /// The engine found it. The task shares a process again after
    /// as many runs in sequence without a crash as `perennial_settle_sent_alone` asks for.
    Found {
        by: FoundBy,
        /// The run that proved it.
        task_run_id: Uuid,
        /// The runs alone in sequence without a crash so far.
        runs_without_crash: u16,
    },
    /// An operator decided it, and only an operator ends it.
    SetByOperator { reason: String },
}

/// Where the attempts of a queued task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPlacement {
    /// On the seats of its declared mode.
    SharesProcess,
    /// It stood in a child process incident: `runs_left` of its attempts still have
    /// to end alone without a crash. The others share a process.
    OnTest {
        runs_left: u32,
        since: DateTime<Utc>,
    },
    /// Each attempt runs alone in a child process.
    RunsAlone {
        cause: AloneCause,
        since: DateTime<Utc>,
    },
}

/// The placement that an operator gives a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorPlacement {
    /// Each attempt runs alone (operator command kind 21).
    RunAlone,
    /// The attempts share a process again (operator command kind 22).
    ShareAgain,
}

impl OperatorPlacement {
    const fn command_kind(self) -> i16 {
        match self {
            Self::RunAlone => 21,
            Self::ShareAgain => 22,
        }
    }
}

/// One operator command on the placement of a task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaceTaskRequest {
    pub task_name: String,
    pub placement: OperatorPlacement,
    pub command_id: Uuid,
    pub operator_reason: String,
}

/// What [`place_task`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaceTaskOutcome {
    /// The placement changed now.
    Applied { applied_at: DateTime<Utc> },
    /// This command id had applied the same command before.
    AlreadyApplied { applied_at: DateTime<Utc> },
    /// The task had the placement already. Nothing was written.
    AlreadyInTargetState { at: DateTime<Utc> },
}

/// Why the placement of a task was not read or not changed.
#[derive(Debug, thiserror::Error)]
pub enum TaskPlacementError {
    #[error("task {task_name:?} is not registered as a queued task")]
    TaskNotRegistered { task_name: String },
    #[error(
        "operator command_id {command_id} already recorded for kind {stored_kind} subject {stored_subject:?}"
    )]
    CommandIdReused {
        command_id: Uuid,
        stored_kind: i16,
        stored_subject: Option<i32>,
    },
    #[error(
        "operator command record for {command_id} was swept before {deleted_below} (request record lost to retention)"
    )]
    RequestRecordLostToRetention {
        command_id: Uuid,
        deleted_below: DateTime<Utc>,
    },
    /// The reply was lost: the command may have committed. The same command id sent
    /// again gives its answer.
    #[error("commit outcome unknown after `{statement}`: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        #[source]
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// A stored value of `statement` that the schema does not allow.
fn unexpected(statement: &'static TypedStatement, reason: String) -> TaskPlacementError {
    BrokerError::from(RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    })
    .into()
}

/// Reads where the attempts of the queued task `task_name` run. One read.
///
/// Errors: [`TaskPlacementError::TaskNotRegistered`] when no queued task has the name;
/// [`TaskPlacementError::Broker`] when the read failed.
pub async fn read_task_placement(
    pool: &CorePool,
    log: StatementLog,
    task_name: &str,
) -> Result<TaskPlacement, TaskPlacementError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_TASK_PLACEMENT, deadline).await?;
    let bound = READ_TASK_PLACEMENT.bind().value(&task_name).finish();
    let rows = read_on(&mut conn, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    match first_row(rows) {
        Some(row) => decode_placement(&row),
        None => Err(TaskPlacementError::TaskNotRegistered {
            task_name: task_name.to_owned(),
        }),
    }
}

/// The shared tasks whose attempts do not all share a process, by name. One read;
/// the count is bounded by the registered task names.
///
/// A read of the recovery pass, so on the reserved connections of the worker: it works while
/// claims and ends hold all others.
///
/// Errors: [`BrokerError`] when the read failed.
pub async fn read_tasks_not_shared(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<TaskNotShared>, BrokerError> {
    let statement = &READ_TASKS_NOT_SHARED;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, statement, deadline).await?;
    let rows = read_on(&mut conn, log, &statement.bind().finish(), deadline).await?;
    let mut tasks = Vec::with_capacity(rows.len());
    for row in &rows {
        let code: i16 = column(row, statement, "placement")?;
        tasks.push(TaskNotShared {
            task_name: column(row, statement, "name")?,
            placement: match code {
                2 => NotSharedPlacement::OnTest,
                3 | 4 => NotSharedPlacement::RunsAlone,
                other => {
                    return Err(RowDecodeError::Shape {
                        statement: statement.name(),
                        reason: format!("placement code {other} is not read here"),
                    }
                    .into())
                }
            },
        });
    }
    Ok(tasks)
}

/// The value of the column `name` of a placement row.
fn stored<'row, T>(row: &'row Row, name: &'static str) -> Result<T, TaskPlacementError>
where
    T: FromSql<'row>,
{
    Ok(column(row, &READ_TASK_PLACEMENT, name).map_err(BrokerError::from)?)
}

/// The value of the column `name`, which the row rules set for this placement.
fn stored_fact<'row, T>(row: &'row Row, name: &'static str) -> Result<T, TaskPlacementError>
where
    T: FromSql<'row>,
{
    let value: Option<T> = stored(row, name)?;
    Ok(required_column(READ_TASK_PLACEMENT.name(), name, value).map_err(BrokerError::RowDecode)?)
}

fn decode_placement(row: &Row) -> Result<TaskPlacement, TaskPlacementError> {
    let code: i16 = stored(row, "placement")?;
    match code {
        1 => Ok(TaskPlacement::SharesProcess),
        2 => {
            let owed: i16 = stored(row, "tests_owed")?;
            let open: i32 = stored(row, "tests_open")?;
            let runs_left =
                u32::try_from(i32::from(owed).saturating_add(open)).map_err(|_negative| {
                    unexpected(
                        &READ_TASK_PLACEMENT,
                        format!("{owed} tests owed, {open} open"),
                    )
                })?;
            Ok(TaskPlacement::OnTest {
                runs_left,
                since: stored_fact(row, "placed_at")?,
            })
        }
        3 => Ok(TaskPlacement::RunsAlone {
            cause: decode_found(row)?,
            since: stored_fact(row, "placed_at")?,
        }),
        4 => Ok(TaskPlacement::RunsAlone {
            cause: AloneCause::SetByOperator {
                reason: stored_fact(row, "placed_reason")?,
            },
            since: stored_fact(row, "placed_at")?,
        }),
        other => Err(unexpected(
            &READ_TASK_PLACEMENT,
            format!("placement code {other} is not a placement"),
        )),
    }
}

fn decode_found(row: &Row) -> Result<AloneCause, TaskPlacementError> {
    let by_code: i16 = stored_fact(row, "found_by")?;
    let runs: i16 = stored(row, "runs_without_crash")?;
    Ok(AloneCause::Found {
        by: FoundBy::from_db_code(by_code).ok_or_else(|| {
            unexpected(
                &READ_TASK_PLACEMENT,
                format!("found_by code {by_code} is not a cause"),
            )
        })?,
        task_run_id: stored_fact(row, "found_in_task_run_id")?,
        runs_without_crash: u16::try_from(runs).map_err(|_negative| {
            unexpected(&READ_TASK_PLACEMENT, format!("{runs} runs without a crash"))
        })?,
    })
}

/// Changes the placement of the queued task of `request`. One statement in
/// autocommit: the placement, the command record and the feed event commit
/// together. The same command id sent again writes nothing.
///
/// Errors: [`TaskPlacementError`]. After [`TaskPlacementError::OutcomeUnknown`] the
/// command may have committed; after every other error nothing changed.
pub async fn place_task(
    pool: &CorePool,
    log: StatementLog,
    request: &PlaceTaskRequest,
) -> Result<PlaceTaskOutcome, TaskPlacementError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PLACE_TASK, deadline).await?;
    let kind = request.placement.command_kind();
    let bound = PLACE_TASK
        .bind()
        .value(&request.command_id)
        .value(&request.task_name)
        .value(&kind)
        .value(&request.operator_reason)
        .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline)
        .await
        .map_err(|failure| match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => TaskPlacementError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            },
            FailedTransactionOutcome::NotCommitted => BrokerError::from(failure).into(),
        })?;
    let row = one_row(rows, &PLACE_TASK).map_err(BrokerError::from)?;
    decode_place_outcome(&row, request)
}

fn decode_place_outcome(
    row: &Row,
    request: &PlaceTaskRequest,
) -> Result<PlaceTaskOutcome, TaskPlacementError> {
    let statement = &PLACE_TASK;
    let outcome: String = column(row, statement, "outcome").map_err(BrokerError::from)?;
    let at: DateTime<Utc> = column(row, statement, "at").map_err(BrokerError::from)?;
    match outcome.as_str() {
        "APPLIED" => Ok(PlaceTaskOutcome::Applied { applied_at: at }),
        "ALREADY_APPLIED" => Ok(PlaceTaskOutcome::AlreadyApplied { applied_at: at }),
        "ALREADY_IN_TARGET_STATE" => Ok(PlaceTaskOutcome::AlreadyInTargetState { at }),
        "TASK_NOT_REGISTERED" => Err(TaskPlacementError::TaskNotRegistered {
            task_name: request.task_name.clone(),
        }),
        "COMMAND_ID_REUSED" => {
            let kind: Option<i16> =
                column(row, statement, "stored_kind").map_err(BrokerError::from)?;
            Err(TaskPlacementError::CommandIdReused {
                command_id: request.command_id,
                stored_kind: required_column(statement.name(), "stored_kind", kind)
                    .map_err(BrokerError::RowDecode)?,
                stored_subject: column(row, statement, "stored_subject")
                    .map_err(BrokerError::from)?,
            })
        }
        "RECORD_LOST" => {
            let below: Option<DateTime<Utc>> =
                column(row, statement, "deleted_below").map_err(BrokerError::from)?;
            Err(TaskPlacementError::RequestRecordLostToRetention {
                command_id: request.command_id,
                deleted_below: required_column(statement.name(), "deleted_below", below)
                    .map_err(BrokerError::RowDecode)?,
            })
        }
        other => Err(unexpected(
            statement,
            format!("unexpected perennial_place_task outcome {other:?}"),
        )),
    }
}

#[cfg(test)]
mod tests;
