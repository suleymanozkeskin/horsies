//! How the child processes of each worker ended, from the child process
//! incident rows.
//!
//! An incident row exists for each unexplained death of a shared child
//! process. The read groups the stored incidents of every unreaped worker by
//! the exit kind, so an operator sees which worker loses children and how
//! (an OS signal, a stop by the core, another exit code, a protocol
//! violation). The incident rows are swept after the declared record window,
//! so the counts cover that window only.
//!
//! Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::worker_facts::WORKER_FACTS_MAXIMUM;
use crate::broker::core_rows::{checkout_batch, column, count_column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::lifecycle::attempt::{ExitFacts, ExitFactsError};

/// The exit kinds that an incident row can hold (the schema allows 1 to 4).
const INCIDENT_EXIT_KINDS_MAXIMUM: usize = 4;

/// The most groups one read lists: every unreaped worker with every exit
/// kind of an incident. A worker list is bounded by [`WORKER_FACTS_MAXIMUM`],
/// so this bound is never reached by stored rows; a read that meets more
/// fails closed.
pub const CHILD_EXIT_GROUPS_MAXIMUM: usize = WORKER_FACTS_MAXIMUM * INCIDENT_EXIT_KINDS_MAXIMUM;

/// The incidents of one worker with one exit kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerChildExits {
    pub worker_id: i32,
    /// The kind and the value (the signal number or the exit code) of the
    /// latest incident of the group.
    pub latest_exit: ExitFacts,
    /// How many stored incidents of the worker have this exit kind.
    pub incidents: u64,
    pub latest_at: DateTime<Utc>,
}

/// Why the child exits cannot be read.
#[derive(Debug, thiserror::Error)]
pub enum ChildExitsError {
    /// More than [`CHILD_EXIT_GROUPS_MAXIMUM`] groups exist. Nothing is
    /// returned.
    #[error("more than {limit} (worker, exit kind) groups of incidents exist; none is listed")]
    TooManyGroups { limit: usize },
    /// A stored exit kind or value is outside what the schema allows.
    #[error("worker {worker_id}: the stored incident exit is not valid: {cause}")]
    StoredExit {
        worker_id: i32,
        cause: StoredExitCause,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// Which part of a stored exit is not valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StoredExitCause {
    #[error("exit kind code {code} is not an exit kind")]
    UnknownKind { code: i16 },
    #[error(transparent)]
    KindAndValue(#[from] ExitFactsError),
}

static READ_CHILD_EXITS: TypedStatement = TypedStatement::new(
    "ops_read_child_exits",
    "SELECT i.worker_id, i.exit_kind, count(*) AS incidents, max(i.at) AS latest_at, \
            (pg_catalog.array_agg(i.exit_value ORDER BY i.at DESC, i.incident_id DESC))[1] AS latest_value \
     FROM perennial.perennial_child_process_incidents i \
     JOIN perennial.perennial_workers w ON w.worker_id = i.worker_id AND w.reaped_at IS NULL \
     GROUP BY i.worker_id, i.exit_kind \
     ORDER BY i.worker_id, i.exit_kind \
     LIMIT $1",
    &[ParameterType::Int8],
);

/// Reads the exit groups of the stored incidents of every unreaped worker,
/// by worker and exit kind.
///
/// Errors: [`ChildExitsError`]. Writes nothing.
pub async fn read_child_exits(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<WorkerChildExits>, ChildExitsError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_CHILD_EXITS, deadline).await?;
    let limit = i64::try_from(CHILD_EXIT_GROUPS_MAXIMUM + 1)
        .unwrap_or_else(|_| panic!("the group bound {CHILD_EXIT_GROUPS_MAXIMUM} passes i64"));
    let bound = READ_CHILD_EXITS.bind().value(&limit).finish();
    let rows = read_on(&mut conn, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    if rows.len() > CHILD_EXIT_GROUPS_MAXIMUM {
        return Err(ChildExitsError::TooManyGroups {
            limit: CHILD_EXIT_GROUPS_MAXIMUM,
        });
    }
    let mut groups = Vec::with_capacity(rows.len());
    for row in &rows {
        groups.push(decode_group(row)?);
    }
    Ok(groups)
}

fn decode_group(row: &perennial_core_db::db::Row) -> Result<WorkerChildExits, ChildExitsError> {
    let statement = &READ_CHILD_EXITS;
    let shape = |cause: RowDecodeError| ChildExitsError::Broker(BrokerError::from(cause));
    let worker_id: i32 = column(row, statement, "worker_id").map_err(shape)?;
    let kind_code: i16 = column(row, statement, "exit_kind").map_err(shape)?;
    let value: Option<i32> = column(row, statement, "latest_value").map_err(shape)?;
    let incidents: i64 = column(row, statement, "incidents").map_err(shape)?;
    let latest_at: DateTime<Utc> = column(row, statement, "latest_at").map_err(shape)?;
    let stored = |cause: StoredExitCause| ChildExitsError::StoredExit { worker_id, cause };
    let kind = ChildProcessExitKind::from_db_code(kind_code)
        .ok_or(stored(StoredExitCause::UnknownKind { code: kind_code }))?;
    let latest_exit = ExitFacts::new(kind, value).map_err(|cause| stored(cause.into()))?;
    Ok(WorkerChildExits {
        worker_id,
        latest_exit,
        incidents: count_column(statement.name(), "incidents", incidents).map_err(shape)?,
        latest_at,
    })
}
