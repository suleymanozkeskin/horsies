//! The answer of a statement that names one leaf of a workflow run
//! ([`LeafAnswer`]). The durable engine and the graph engine give the same one.
//!
//! Retention drops a leaf as a whole. A statement on a leaf that is gone fails
//! with SQLSTATE 42P01, and PostgreSQL aborts its transaction: the pool refuses
//! every later statement of that transaction and its commit. So a leaf that is
//! gone is not the same as a leaf with no row: the caller of the first must
//! leave the transaction, and the caller of the second can go on in it. A read
//! in autocommit has no transaction to leave: a leaf that is gone says there
//! only that the run is absent.
//!
//! Many statements give no [`LeafAnswer`]: they name another table too, which can be the
//! missing one, or a function of the baseline finds the leaf gone. Their error leaves the
//! engine, and the entry of each engine reads then, one time, whether a leaf of the run is
//! gone ([`end_of_failed_unit`]). So a statement needs no answer of its own for the run to
//! be absent, and a wake-up that succeeds sends no read.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::error::SqlState;

use crate::broker::core_rows::{checkout_batch, column, one_row, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::names::WORKFLOW_FACT_TABLES;
use crate::workflow_engine::unbegun_wake_up::BegunWakeUp;
use perennial_core_db::db::{
    CorePool, ParameterType, PooledConnection, RefusalCause, StatementFailure, TypedStatement,
    WorkDeadline,
};

/// What work on the leaves of a run gave. It is `Copy` when its answer is.
#[derive(Debug, Clone, Copy)]
#[must_use]
pub(crate) enum LeafAnswer<T> {
    /// Every statement ran. The transaction, if there is one, can go on.
    Answered(T),
    /// A leaf that a statement names is gone, so the run is absent. A
    /// transaction of that statement is aborted: its owner sends nothing more
    /// on it and rolls it back, and nothing of it is written.
    LeafGone,
}

/// How a unit of work ended whose statement failed and whose transaction is over.
#[derive(Debug)]
#[must_use]
pub(crate) enum FailedUnit {
    /// A leaf of the run is gone, so the run is absent.
    RunAbsent,
    /// The failure of the statement stands.
    Failed(BrokerError),
}

/// Whether the leaves of a run are there now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeavesNow {
    AllThere,
    OneIsGone,
}

/// The read of [`end_of_failed_unit_on`]. The function that names a leaf gives NULL for a
/// retention class that is gone: no run of that class exists, so it counts as a leaf that
/// is gone.
pub(crate) static READ_LEAVES_NOW: TypedStatement = TypedStatement::new(
    "leaf_answer_read_leaves_now",
    "SELECT EXISTS ( \
         SELECT 1 FROM unnest($3::text[]) AS t(fact_table) \
         WHERE to_regclass('perennial.' || \
                   perennial.perennial_workflow_fact_leaf_name(t.fact_table, $1, $2)) IS NULL \
     ) AS one_is_gone",
    &[
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::TextArray,
    ],
);

/// How the unit of work of the wake-up `begun` ended whose statement failed with `error`:
/// the run is absent when one of its leaves is gone, and else `error` stands.
///
/// The transaction of the unit is over: `connection` runs one statement more, in
/// autocommit, and only for an error that a missing leaf can give
/// ([`can_come_from_a_missing_leaf`]).
///
/// A failure of that read is not given on: the caller gets `error`, the first failure.
///
/// A caller boxes this future. The read runs only after a failure, so its state is not a
/// part of the future of each wake-up.
pub(crate) async fn end_of_failed_unit_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    error: BrokerError,
    begun: &BegunWakeUp,
    deadline: WorkDeadline,
) -> FailedUnit {
    if !can_come_from_a_missing_leaf(&error) {
        return FailedUnit::Failed(error);
    }
    let run = WorkflowRunLocation {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
    };
    match leaves_now_on(connection, log, run, deadline).await {
        Ok(LeavesNow::OneIsGone) => {
            // The failure is not given on, so this line is its only trace. A run that
            // gives it again and again has a leaf that was never made.
            tracing::warn!(
                workflow_run_id = %run.workflow_run_id,
                wake_up_generation = begun.claim_generation,
                retention_class_id = run.retention_class_id,
                %error,
                "a partition leaf of workflow run {} is gone, so the run is answered as absent \
                 and nothing is written; the statement that met it failed with: {error}",
                run.workflow_run_id
            );
            FailedUnit::RunAbsent
        }
        Ok(LeavesNow::AllThere) => FailedUnit::Failed(error),
        Err(_the_read_failed) => FailedUnit::Failed(error),
    }
}

/// As [`end_of_failed_unit_on`], for the entry of an engine, which holds no connection any
/// more: it checks one out of `pool` for the read. A checkout that fails gives `error`, as
/// a failed read does. The work deadline of `pool` bounds the checkout and the read.
///
/// A caller boxes this future, as it does for [`end_of_failed_unit_on`].
pub(crate) async fn end_of_failed_unit(
    pool: &CorePool,
    log: StatementLog,
    error: BrokerError,
    begun: &BegunWakeUp,
) -> FailedUnit {
    if !can_come_from_a_missing_leaf(&error) {
        return FailedUnit::Failed(error);
    }
    let deadline = pool.worker_parent_work_deadline();
    let Ok(mut connection) = checkout_batch(pool, &READ_LEAVES_NOW, deadline).await else {
        return FailedUnit::Failed(error);
    };
    end_of_failed_unit_on(&mut connection, log, error, begun, deadline).await
}

/// Whether a leaf that is gone can give `error`. The server refused a statement with one
/// of these SQLSTATEs:
/// - 42P01: the statement names the leaf;
/// - 23514: the statement inserts through the partitioned table, which has no partition
///   for the row;
/// - P0001: a function of the baseline looked for the leaf, and raised.
///
/// A statement that was not sent, because an earlier one aborted its transaction, is not
/// in the set: the earlier one gives the answer. Pure.
fn can_come_from_a_missing_leaf(error: &BrokerError) -> bool {
    let BrokerError::Statement(StatementFailure::StatementRefused {
        cause: RefusalCause::Server(refused),
        ..
    }) = error
    else {
        return false;
    };
    [
        SqlState::UNDEFINED_TABLE,
        SqlState::CHECK_VIOLATION,
        SqlState::RAISE_EXCEPTION,
    ]
    .contains(refused.code())
}

/// Reads whether each leaf of `run` is there: one for each of [`WORKFLOW_FACT_TABLES`].
///
/// Errors: the statement failed, or its row does not decode.
async fn leaves_now_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<LeavesNow, BrokerError> {
    let tables: Vec<&str> = WORKFLOW_FACT_TABLES
        .iter()
        .map(|table| table.table_name)
        .collect();
    let read = READ_LEAVES_NOW
        .bind()
        .value(&run.retention_class_id)
        .value(&run.workflow_run_id)
        .value(&tables)
        .finish();
    let rows = read_on(connection, log, &read, deadline).await?;
    let one_is_gone: bool = column(
        &one_row(rows, &READ_LEAVES_NOW)?,
        &READ_LEAVES_NOW,
        "one_is_gone",
    )?;
    Ok(match one_is_gone {
        true => LeavesNow::OneIsGone,
        false => LeavesNow::AllThere,
    })
}
