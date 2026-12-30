//! The inline path of a root workflow start in a caller's transaction.
//!
//! [`apply_start_inline_in_caller`] writes one unkeyed run in the caller's open
//! transaction on the Perennial database: a start, or the rerun of a workflow
//! run. [`apply_start_batch_inline_in_caller`] writes a batch of them with the
//! same statements, all or none. Nothing of the workflow runs here: a worker
//! builds the graph and runs the first wake-up after the commit. The path takes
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

use super::engine::{broken_run_deadline, form_of};
use super::insert::{insert_statement, owe_notices_statement, started_of, StartNotices};
use super::resolve::{
    closed_range_refusal, period_entries, range_assignments, refuse_unopened_classes,
    registered_limit_of, resolve_items, resolve_timings, stored_limit_of, ClassKinds,
    PreparedInsertRow, RegisteredVersionMeta, ResolvedWorkflowItem, VersionRow,
};
use super::route_pairs::one_version_of;
use super::{
    AppliedStartBatch, StartLineage, StartMode, StartWorkflowBatchAnswer, StartWorkflowError,
    ADMIT_ID_RANGES, LOAD_RETENTION_CLASSES, LOAD_WORKFLOW_VERSION, RESOLVE_PERIOD_RANGES,
};
use crate::broker::caller_transaction::runner::{CallerRun, CallerTxError};
use crate::broker::caller_transaction::values::{param, read, read_opt};
use crate::broker::error::BrokerError;
use crate::history::rerun::caller::{CallerTransactionId, OwedAtCommit, RunsToArrive};
use crate::history::rerun::{
    CallerColumn, CallerCommit, CallerStatement, CallerTransaction, CallerType, RowBound, RowShape,
    StatementValue,
};
use crate::workflow_engine::limit_keying::RegisteredLimitColumns;
use crate::workflow_engine::start::PreparedWorkflowStart;
use perennial_core_model::core::declarations::WorkflowRunDeadline;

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

/// The bound of a statement that gives at most one row for each of `count`
/// entries. Pure.
///
/// Panics (a defect) for 0 entries or more than a batch holds: the check of the
/// batch refuses them before.
fn at_most(count: usize) -> RowShape {
    match RowBound::new(count) {
        Ok(bound) => RowShape::AtMost(bound),
        Err(refused) => panic!("the entries of a start batch are a row bound: {refused}"),
    }
}

/// Writes the unkeyed run `item` in the caller's transaction, as
/// [`apply_start_batch_inline_in_caller`] writes a batch of one.
pub(crate) async fn apply_start_inline_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
) -> Result<CallerCommit<AppliedStartBatch>, InlineStartError> {
    apply_start_batch_inline_in_caller(run, std::slice::from_ref(item), lineage).await
}

/// Writes the unkeyed runs `items` in the caller's transaction, started by
/// `lineage`, all or none, with one statement for all of them. Gives their
/// answers in item order and the routes that owe a notice at the caller's
/// commit, with what the caller's transaction owes then.
///
/// `items` are 1 to `BATCH_ITEM_MAXIMUM` unkeyed runs of one version: a keyed
/// call is held, and a start with no version reads every version of its
/// workflow, which the caller contract does not bound. A call with other items
/// panics.
///
/// Errors: [`InlineStartError::Start`] for a refusal of a start (nothing is
/// written, and no statement failed); [`InlineStartError::Statement`] for a
/// failed statement of the caller's transaction (the caller rolls back).
pub(crate) async fn apply_start_batch_inline_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedWorkflowStart],
    lineage: StartLineage,
) -> Result<CallerCommit<AppliedStartBatch>, InlineStartError> {
    let (workflow_name, version) = one_version_of(items);
    assert!(
        items.iter().all(|item| item.once.is_none()),
        "a keyed start of the workflow {workflow_name} reached the inline form of a caller's \
         transaction"
    );
    let clock = run.read_clock().await?;
    let db_now = clock.now;
    let limit = stored_limit_of(clock.stored_value_limit)?;
    let timings = resolve_timings(items, db_now, limit, StartMode::Fresh)?;
    let (classes, unopened) = read_classes(run, items).await?;
    let entries = period_entries(items, &classes)?;
    refuse_unopened_classes(items, &unopened)?;
    let ranges = match entries.indexes.is_empty() {
        true => range_assignments(items, &[])?,
        false => read_ranges(run, items, &entries).await?,
    };
    let versions = read_version(run, workflow_name, version).await?;
    let resolved = resolve_items(items, &versions, timings)?;
    admit_ranges(run, items, &ranges).await?;
    let rows = inline_rows(&resolved, db_now.transaction_start);
    let routes: Vec<i32> = rows
        .iter()
        .filter(|row| row.state == 1)
        .map(|row| resolved[row.item_index].route_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let to_arrive = RunsToArrive::among(rows.iter().filter(|row| row.state == 7));
    let notices = StartNotices::of(&routes, to_arrive);
    let owed = write_rows(run, items, &resolved, &rows, lineage, notices).await?;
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
            to_arrive,
        },
        owed,
    ))
}

/// The classes of `items`, and the forever classes among them whose partitions
/// do not exist yet.
async fn read_classes<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedWorkflowStart],
) -> Result<(ClassKinds, BTreeSet<i16>), InlineStartError> {
    let classes: Vec<i16> = items
        .iter()
        .map(|item| item.retention_class_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let shape = at_most(classes.len());
    let tables = crate::history::partitions::forever::fact_table_names(
        perennial_core_model::core::declarations::RetentionFamily::Workflow,
    );
    let statement = CallerStatement::with_shape(
        &LOAD_RETENTION_CLASSES,
        vec![param(classes), param(tables)],
        CLASS_COLUMNS,
        shape,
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
        at_most(entries.indexes.len()),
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
    workflow_name: &str,
    version: i16,
) -> Result<Vec<VersionRow>, InlineStartError> {
    let statement = CallerStatement::with_shape(
        &LOAD_WORKFLOW_VERSION,
        vec![param(workflow_name.to_owned()), param(version)],
        VERSION_COLUMNS,
        at_most(1),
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
    row: &crate::history::rerun::CallerRow,
    statement: &CallerStatement,
) -> Result<VersionRow, InlineStartError> {
    let workflow_version_id: i32 = read(row, statement, "workflow_version_id")?;
    let kind: i16 = read(row, statement, "run_deadline_kind")?;
    let micros: Option<i64> = read_opt(row, statement, "run_deadline_micros")?;
    let run_limit_name: Option<String> = read_opt(row, statement, "run_limit_name")?;
    let run_limit_key_field: Option<String> = read_opt(row, statement, "run_limit_key_field")?;
    let run_deadline = WorkflowRunDeadline::from_stored(kind, micros).map_err(|cause| {
        let broken = broken_run_deadline(workflow_version_id, cause);
        StartWorkflowError::Broker(BrokerError::from(broken))
    })?;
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

#[cfg(any(test, feature = "test-support"))]
/// The caller statements of the inline workflow start, for the
/// declared-column check of the test adapter.
pub(crate) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let build = |statement: &perennial_core_db::db::TypedStatement,
                 columns: &'static [CallerColumn],
                 shape: RowShape| {
        crate::history::rerun::caller::with_ignored_parameters(statement, columns, shape)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()))
    };
    let one_row = RowShape::AtMost(RowBound::new(1).expect("the one row bound"));
    vec![
        build(&LOAD_RETENTION_CLASSES, CLASS_COLUMNS, one_row),
        build(&RESOLVE_PERIOD_RANGES, RANGE_COLUMNS, one_row),
        build(&LOAD_WORKFLOW_VERSION, VERSION_COLUMNS, one_row),
        build(&ADMIT_ID_RANGES, ADMIT_COLUMNS, RowShape::One),
    ]
}

/// The row of each run: free when it has no run limit, state 7 (arrives when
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

/// Writes the runs, their feed events and their wake-up entries in one
/// statement, then owes `notices`: the doorbell of the route of the runs, or the
/// notice of the arrivals at their run limit. Gives what the caller's
/// transaction owes at its commit.
async fn write_rows<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedWorkflowStart],
    resolved: &[ResolvedWorkflowItem],
    rows: &[PreparedInsertRow],
    lineage: StartLineage,
    notices: StartNotices,
) -> Result<OwedAtCommit, InlineStartError> {
    let insert = insert_statement(items, resolved, rows, lineage).map_err(CallerTxError::from)?;
    let _feed_rows = run.execute(&insert).await?;
    if notices.is_empty() {
        return Ok(OwedAtCommit::Nothing);
    }
    let owe = owe_notices_statement(notices).map_err(CallerTxError::from)?;
    let row = run.one(&owe).await?;
    let transaction: i64 = read(&row, &owe, "caller_transaction")?;
    Ok(OwedAtCommit::Notices(CallerTransactionId::from_i64(
        transaction,
    )))
}
