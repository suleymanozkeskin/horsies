//! The inline path of a root workflow start in a caller's transaction.
//!
//! [`apply_start_inline_in_caller`] writes one unkeyed run in the caller's open
//! transaction on the horsies database: the rerun of a workflow run. It takes
//! no root start id lock (its id is fresh and has no resend), no limit key
//! lock (a limited run arrives when due, in state 7), writes no route priority
//! (the client wrote the pair before the caller's statements) and no key row
//! (a keyed call is held, never inline). It never commits and never rolls
//! back. The rules are the steps of [`resolve`](super::resolve) and the
//! statements of [`insert`](super::insert) that the engine path uses.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Utc};

use super::engine::form_of;
use super::insert::{insert_statements, owe_arrival_statement, owe_notices_statement, started_of};
use super::resolve::{
    closed_range_refusal, period_entries, range_assignments, refuse_unopened_classes,
    registered_limit_of, resolve_items, resolve_timings, stored_limit_of, ClassKinds,
    PreparedInsertRow, RegisteredVersionMeta, ResolvedWorkflowItem, VersionRow,
};
use super::{
    AppliedStartBatch, StartLineage, StartMode, StartWorkflowBatchAnswer, StartWorkflowError,
    ADMIT_ID_RANGES, LOAD_RETENTION_CLASSES, LOAD_WORKFLOW_VERSION, READ_CLOCK_AND_SETTINGS,
    RESOLVE_PERIOD_RANGES,
};
use crate::broker::registries::WorkflowRunDeadline;
use crate::core::history::identity::call_clock::CallClock;
use crate::core::history::rerun::caller::{CallerTransactionId, OwedAtCommit, RunsToArrive};
use crate::core::history::rerun::{
    CallerColumn, CallerCommit, CallerStatement, CallerTransaction, CallerType, RowBound, RowShape,
    StatementValue,
};
use crate::operations::caller::runner::{CallerRun, CallerTxError};
use crate::operations::caller::values::{param, read, read_opt};
use crate::workflow_engine::limit_keying::RegisteredLimitColumns;
use crate::workflow_engine::start::PreparedWorkflowStart;

/// Why the inline start did not write its run.
#[derive(Debug, thiserror::Error)]
pub enum InlineStartError {
    /// The start was refused: a bound, the registered version, the retention
    /// class or the id range.
    #[error(transparent)]
    Start(#[from] StartWorkflowError),
    /// A statement failed on the caller's transaction.
    #[error(transparent)]
    Statement(#[from] CallerTxError),
}

const fn column(name: &'static str, value_type: CallerType) -> CallerColumn {
    CallerColumn { name, value_type }
}

const CLOCK_COLUMNS: &[CallerColumn] = &[
    column("db_now", CallerType::Timestamptz),
    column("called_at", CallerType::Timestamptz),
    column("stored_value_limit", CallerType::Int8),
];
const CLASS_COLUMNS: &[CallerColumn] = &[
    column("retention_class_id", CallerType::Int2),
    column("family", CallerType::Int2),
    column("kind", CallerType::Int2),
    column("missing_partitions", CallerType::Int4),
];
const RANGE_COLUMNS: &[CallerColumn] = &[
    column("item_index", CallerType::Int4),
    column("range_id", CallerType::Int4),
];
/// Every column of [`LOAD_WORKFLOW_VERSION`] (the select list of
/// `workflow_version_select!`), in the order of its row: a caller's driver
/// reads a row by position.
const VERSION_COLUMNS: &[CallerColumn] = &[
    column("workflow_name", CallerType::Text),
    column("workflow_id", CallerType::Int4),
    column("form", CallerType::Int2),
    column("workflow_version_id", CallerType::Int4),
    column("version", CallerType::Int2),
    column("execution_mode", CallerType::Int2),
    column("wake_up_queue_id", CallerType::Int2),
    column("wake_up_priority", CallerType::Int2),
    column("run_limit_id", CallerType::Int4),
    column("run_limit_scope", CallerType::Int2),
    column("run_limit_name", CallerType::Text),
    column("run_limit_key_field", CallerType::Text),
    column("route_id", CallerType::Int4),
    column("run_deadline_kind", CallerType::Int2),
    column("run_deadline_micros", CallerType::Int8),
];
const ADMIT_COLUMNS: &[CallerColumn] = &[column("not_open", CallerType::Int4Array)];

/// The bound of a statement that gives at most one row.
fn one_row_bound() -> RowShape {
    match RowBound::new(1) {
        Ok(bound) => RowShape::AtMost(bound),
        Err(refused) => panic!("one row is a row bound: {refused}"),
    }
}

/// Writes the unkeyed run `item` in the caller's transaction, started by
/// `lineage`, and gives its answer and the routes that owe a notice at the
/// caller's commit, with what the caller's transaction owes then.
///
/// `item` must be unkeyed and must name its version: a keyed call is held, and
/// a start with no version reads every version of its workflow, which the
/// caller contract does not bound. A call with such an item panics.
///
/// Errors: [`InlineStartError::Start`] for a refusal of the start (nothing is
/// written); [`InlineStartError::Statement`] for a failed statement of the
/// caller's transaction (the caller rolls back).
pub(crate) async fn apply_start_inline_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
) -> Result<CallerCommit<AppliedStartBatch>, InlineStartError> {
    assert!(
        item.once.is_none() && item.version.is_some(),
        "the start of workflow run {} reached the inline form of a caller's transaction with a \
         key or with no version",
        item.workflow_run_id
    );
    let items = std::slice::from_ref(item);
    let (db_now, registered_limit) = read_clock(run).await?;
    let limit = stored_limit_of(registered_limit)?;
    let timings = resolve_timings(items, db_now, limit, StartMode::Fresh)?;
    let (classes, unopened) = read_classes(run, item).await?;
    let entries = period_entries(items, &classes)?;
    refuse_unopened_classes(items, &unopened)?;
    let ranges = match entries.indexes.is_empty() {
        true => range_assignments(items, &[])?,
        false => read_ranges(run, items, &entries).await?,
    };
    let versions = read_version(run, item).await?;
    let resolved = resolve_items(items, versions, timings)?;
    admit_ranges(run, items, &ranges).await?;
    let rows = inline_rows(&resolved, db_now.transaction_start);
    let routes: Vec<i32> = rows
        .iter()
        .filter(|row| row.state == 1)
        .map(|row| resolved[row.item_index].route_id)
        .collect();
    let arrival = RunsToArrive::by(
        db_now.transaction_start,
        rows.iter().filter_map(|row| row.arrives_at),
    );
    let owed = write_rows(run, items, &resolved, &rows, lineage, (&routes, arrival)).await?;
    let mut started = started_of(&resolved, &rows, items);
    Ok(CallerCommit::new(
        AppliedStartBatch {
            answer: StartWorkflowBatchAnswer {
                items: (0..items.len())
                    .filter_map(|index| started.remove(&index))
                    .collect(),
            },
            notice_routes: routes,
            state7_drained: 0,
        },
        owed,
    ))
}

async fn read_clock<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
) -> Result<(CallClock, Option<i64>), InlineStartError> {
    let statement = CallerStatement::with_shape(
        &READ_CLOCK_AND_SETTINGS,
        Vec::new(),
        CLOCK_COLUMNS,
        RowShape::One,
    )
    .map_err(CallerTxError::from)?;
    let row = run.one(&statement).await?;
    let clock = CallClock {
        transaction_start: read(&row, &statement, "db_now")?,
        called_at: read(&row, &statement, "called_at")?,
    };
    Ok((clock, read_opt(&row, &statement, "stored_value_limit")?))
}

/// The class of `item`, and the forever classes whose partitions do not exist
/// yet (that class, or none).
async fn read_classes<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    item: &PreparedWorkflowStart,
) -> Result<(ClassKinds, BTreeSet<i16>), InlineStartError> {
    let tables = crate::core::history::partitions::forever::fact_table_names(
        crate::broker::registries::RetentionFamily::Workflow,
    );
    let statement = CallerStatement::with_shape(
        &LOAD_RETENTION_CLASSES,
        vec![param(vec![item.retention_class_id]), param(tables)],
        CLASS_COLUMNS,
        one_row_bound(),
    )
    .map_err(CallerTxError::from)?;
    let rows = run.rows(&statement).await?;
    let mut kinds: ClassKinds = HashMap::new();
    let mut unopened = BTreeSet::new();
    for row in rows.rows() {
        let id: i16 = read(row, &statement, "retention_class_id")?;
        let family: i16 = read(row, &statement, "family")?;
        let kind: i16 = read(row, &statement, "kind")?;
        kinds.insert(id, (family, kind));
        let missing_partitions: i32 = read(row, &statement, "missing_partitions")?;
        if missing_partitions > 0 {
            unopened.insert(id);
        }
    }
    Ok((kinds, unopened))
}

async fn read_ranges<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedWorkflowStart],
    entries: &super::resolve::PeriodEntries,
) -> Result<super::resolve::RangeAssignments, InlineStartError> {
    let statement = CallerStatement::with_shape(
        &RESOLVE_PERIOD_RANGES,
        vec![
            StatementValue::Int4Array(entries.indexes.clone()),
            StatementValue::Int2Array(entries.classes.clone()),
            StatementValue::UuidArray(entries.ids.clone()),
        ],
        RANGE_COLUMNS,
        one_row_bound(),
    )
    .map_err(CallerTxError::from)?;
    let rows = run.rows(&statement).await?;
    let mut pairs = Vec::with_capacity(rows.rows().len());
    for row in rows.rows() {
        let index: i32 = read(row, &statement, "item_index")?;
        let range: Option<i32> = read_opt(row, &statement, "range_id")?;
        let index: usize =
            crate::broker::core_rows::count_column(statement.name(), "item_index", index)
                .map_err(crate::broker::error::BrokerError::from)
                .map_err(StartWorkflowError::Broker)?;
        pairs.push((index, range));
    }
    Ok(range_assignments(items, &pairs)?)
}

async fn read_version<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    item: &PreparedWorkflowStart,
) -> Result<Vec<VersionRow>, InlineStartError> {
    let Some(version) = item.version else {
        return Ok(Vec::new());
    };
    let statement = CallerStatement::with_shape(
        &LOAD_WORKFLOW_VERSION,
        vec![param(item.workflow_name.clone()), param(version)],
        VERSION_COLUMNS,
        one_row_bound(),
    )
    .map_err(CallerTxError::from)?;
    let rows = run.rows(&statement).await?;
    let mut versions = Vec::with_capacity(1);
    for row in rows.rows() {
        versions.push(version_row(row, &statement)?);
    }
    Ok(versions)
}

fn version_row(
    row: &crate::core::history::rerun::CallerRow,
    statement: &CallerStatement,
) -> Result<VersionRow, InlineStartError> {
    let workflow_version_id: i32 = read(row, statement, "workflow_version_id")?;
    let kind: i16 = read(row, statement, "run_deadline_kind")?;
    let micros: Option<i64> = read_opt(row, statement, "run_deadline_micros")?;
    let run_limit_name: Option<String> = read_opt(row, statement, "run_limit_name")?;
    let run_limit_key_field: Option<String> = read_opt(row, statement, "run_limit_key_field")?;
    let run_deadline = WorkflowRunDeadline::from_stored(kind, micros).unwrap_or_else(|cause| {
        panic!("workflow version {workflow_version_id}: {cause}, outside its CHECK")
    });
    Ok(VersionRow {
        workflow_name: read(row, statement, "workflow_name")?,
        meta: RegisteredVersionMeta {
            workflow_version_id,
            version: read(row, statement, "version")?,
            form: form_of(read(row, statement, "form")?)?,
            wake_up_priority: read(row, statement, "wake_up_priority")?,
            run_limit: registered_limit_of(
                workflow_version_id,
                RegisteredLimitColumns {
                    run_limit_id: read_opt(row, statement, "run_limit_id")?,
                    scope: read_opt(row, statement, "run_limit_scope")?,
                    name: run_limit_name.as_deref(),
                    key_field: run_limit_key_field.as_deref(),
                },
            )?,
            route_id: read_opt(row, statement, "route_id")?,
            run_deadline,
        },
    })
}

/// Takes the shared lock of each id range through the range admission.
async fn admit_ranges<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedWorkflowStart],
    ranges: &super::resolve::RangeAssignments,
) -> Result<(), InlineStartError> {
    if ranges.sorted.is_empty() {
        return Ok(());
    }
    let statement = CallerStatement::with_shape(
        &ADMIT_ID_RANGES,
        vec![StatementValue::Int4Array(ranges.sorted.clone())],
        ADMIT_COLUMNS,
        RowShape::One,
    )
    .map_err(CallerTxError::from)?;
    let row = run.one(&statement).await?;
    let not_open: Vec<i32> = read(&row, &statement, "not_open")?;
    closed_range_refusal(items, ranges, &not_open).map_err(InlineStartError::from)
}

#[cfg(test)]
/// The caller statements of the inline workflow start, for the
/// declared-column check of the test adapter.
pub(crate) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let build = |statement: &crate::db::TypedStatement,
                 columns: &'static [CallerColumn],
                 shape: RowShape| {
        crate::core::history::rerun::caller::with_ignored_parameters(statement, columns, shape)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()))
    };
    let one_row = RowShape::AtMost(RowBound::new(1).expect("the one row bound"));
    vec![
        build(&READ_CLOCK_AND_SETTINGS, CLOCK_COLUMNS, RowShape::One),
        build(&LOAD_RETENTION_CLASSES, CLASS_COLUMNS, one_row),
        build(&RESOLVE_PERIOD_RANGES, RANGE_COLUMNS, one_row),
        build(&LOAD_WORKFLOW_VERSION, VERSION_COLUMNS, one_row),
        build(&ADMIT_ID_RANGES, ADMIT_COLUMNS, RowShape::One),
    ]
}

/// The row of the run: free when it has no run limit, state 7 (arrives when
/// due) when it has one.
fn inline_rows(resolved: &[ResolvedWorkflowItem], db_now: DateTime<Utc>) -> Vec<PreparedInsertRow> {
    resolved
        .iter()
        .map(|meta| match meta.run_limit_id {
            None => PreparedInsertRow::unlimited(meta),
            Some(limit_id) => PreparedInsertRow::arrives_when_due(meta, limit_id, db_now),
        })
        .collect()
}

/// Writes the run, its feed event and its wake-up entry, then owes the notice
/// of the run: the doorbell of its route, or the arrival of a limited run
/// that is due at once. Gives what the caller's transaction owes at its
/// commit: nothing for a limited run that is due later, else the notice under
/// the id of the transaction.
async fn write_rows<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedWorkflowStart],
    resolved: &[ResolvedWorkflowItem],
    rows: &[PreparedInsertRow],
    lineage: StartLineage,
    (routes, arrival): (&[i32], RunsToArrive),
) -> Result<OwedAtCommit, InlineStartError> {
    let statements =
        insert_statements(items, resolved, rows, lineage).map_err(CallerTxError::from)?;
    run.execute(&statements.runs).await?;
    run.execute(&statements.wake_ups).await?;
    let owe = match (routes.is_empty(), arrival) {
        (false, _) => owe_notices_statement(routes),
        (true, RunsToArrive::DueAtOnce) => owe_arrival_statement(),
        (true, RunsToArrive::NoneDue) => return Ok(OwedAtCommit::Nothing),
    }
    .map_err(CallerTxError::from)?;
    let row = run.one(&owe).await?;
    let transaction: i64 = read(&row, &owe, "caller_transaction")?;
    Ok(OwedAtCommit::Notices(CallerTransactionId::from_i64(
        transaction,
    )))
}
