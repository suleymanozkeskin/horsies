//! Partition catalog reads, range admission (`horsies_id_range_admit`), range
//! absence attribution, and `pg_inherits` leaf inspection.

use chrono::{DateTime, NaiveDate, Utc};
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::broker::core_rows::{
    column, first_row, one_row, query_in, query_on, RowDecodeError, StatementLog,
};
use crate::broker::registries::RetentionFamily;
use crate::core::history::errors::HistoryError;
use crate::core::history::outcomes::{PartitionRangeRow, RangeAbsenceReason, RangeState};
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, PooledConnection, Row,
    StatementFailure, Transaction, TypedStatement, WorkDeadline, HORSIES_SCHEMA,
};

/// Maximum retry attempts when two concurrent coverage passes race on
/// `max(range_id) + 1` in `horsies_partition_ranges`.
const RANGE_ID_ALLOC_MAX_ATTEMPTS: usize = 8;

/// Retention duration mode decoded from `horsies_retention_classes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionClassKind {
    Period { period_days: i16, leaf_days: u16 },
    Forever,
}

/// One decoded row of `horsies_retention_classes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionClassRow {
    pub retention_class_id: i16,
    pub family: RetentionFamily,
    pub kind: RetentionClassKind,
}

/// Physical attachment state of a relation in `pg_class` / `pg_inherits`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeafAttachState {
    /// No relation with this name exists in [`HORSIES_SCHEMA`].
    Absent,
    /// Relation exists as a standalone plain table (not attached to any parent).
    Detached,
    /// Relation is attached to `parent_name` in `pg_inherits`.
    Attached {
        parent_name: String,
        detach_pending: bool,
    },
}

static CURRENT_UTC_DATE: TypedStatement = TypedStatement::new(
    "partition_current_utc_date",
    "SELECT to_char((horsies.horsies_now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD') AS today",
    &[],
);

static LIST_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "partition_list_retention_classes",
    "SELECT retention_class_id, family, kind, period_days, leaf_days \
     FROM horsies.horsies_retention_classes \
     ORDER BY retention_class_id",
    &[],
);

static ADMIT_ID_RANGES: TypedStatement = TypedStatement::new(
    "partition_admit_id_ranges",
    "SELECT horsies.horsies_id_range_admit($1::integer[]) AS not_open",
    &[ParameterType::Int4Array],
);

static LOOKUP_RANGE_FOR_ID: TypedStatement = TypedStatement::new(
    "partition_lookup_range_for_id",
    "SELECT range_id, retention_class_id, lower_id, upper_id, \
            state, closed_at, purged_at, dropped_at \
     FROM horsies.horsies_partition_ranges \
     WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
    &[ParameterType::Int2, ParameterType::Uuid],
);

static LOOKUP_RANGE_BY_LOWER: TypedStatement = TypedStatement::new(
    "partition_lookup_range_by_lower",
    "SELECT range_id, retention_class_id, lower_id, upper_id, \
            state, closed_at, purged_at, dropped_at \
     FROM horsies.horsies_partition_ranges \
     WHERE retention_class_id = $1 AND lower_id = $2",
    &[ParameterType::Int2, ParameterType::Uuid],
);

static INSERT_PARTITION_RANGE: TypedStatement = TypedStatement::new(
    "partition_insert_range",
    "INSERT INTO horsies.horsies_partition_ranges \
         (lower_id, upper_id, closed_at, purged_at, dropped_at, range_id, retention_class_id, state) \
     SELECT $1, $2, NULL, NULL, NULL, \
            coalesce((SELECT max(range_id) FROM horsies.horsies_partition_ranges), 0) + 1, \
            $3, 1 \
     ON CONFLICT (retention_class_id, lower_id) DO NOTHING \
     RETURNING range_id",
    &[ParameterType::Uuid, ParameterType::Uuid, ParameterType::Int2],
);

static INSPECT_LEAF_ATTACHMENT: TypedStatement = TypedStatement::new(
    "partition_inspect_leaf_attachment",
    "SELECT c.oid IS NOT NULL AS rel_exists, \
            p.relname::text AS parent_name, \
            coalesce(i.inhdetachpending, false) AS detach_pending \
     FROM (SELECT $1::text AS name) q \
     LEFT JOIN pg_namespace n ON n.nspname = $2 \
     LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = q.name \
     LEFT JOIN pg_inherits i ON i.inhrelid = c.oid \
     LEFT JOIN pg_class p ON p.oid = i.inhparent",
    &[ParameterType::Text, ParameterType::Text],
);

static PENDING_DETACH_LEAVES_OF_PARENT: TypedStatement = TypedStatement::new(
    "partition_pending_detach_leaves_of_parent",
    "SELECT c.relname::text AS leaf_name \
     FROM pg_class p \
     JOIN pg_namespace n ON n.oid = p.relnamespace \
     JOIN pg_inherits i ON i.inhparent = p.oid \
     JOIN pg_class c ON c.oid = i.inhrelid \
     WHERE n.nspname = $2 AND p.relname = $1 AND i.inhdetachpending \
     ORDER BY c.relname",
    &[ParameterType::Text, ParameterType::Text],
);

static HAS_CONSTRAINT: TypedStatement = TypedStatement::new(
    "partition_has_constraint",
    "SELECT EXISTS ( \
         SELECT 1 \
         FROM pg_constraint con \
         JOIN pg_class c ON c.oid = con.conrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $3 \
           AND c.relname = $1 \
           AND con.conname = $2 \
     ) AS has_constraint",
    &[
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

static RELATION_EXISTS: TypedStatement = TypedStatement::new(
    "partition_relation_exists",
    "SELECT to_regclass('horsies.' || $1) IS NOT NULL AS rel_exists",
    &[ParameterType::Text],
);

static FEED_COUNTER_EXISTS: TypedStatement = TypedStatement::new(
    "partition_feed_counter_exists",
    "SELECT EXISTS (SELECT 1 FROM horsies.horsies_feed_counter) AS has_row",
    &[],
);

/// Checks out a reserved connection for partition maintenance work.
pub(crate) async fn checkout_maintenance(
    pool: &CorePool,
    statement: &'static str,
    deadline: WorkDeadline,
) -> Result<PooledConnection, HistoryError> {
    pool.checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            HistoryError::Statement(StatementFailure::NotSent {
                statement,
                cause: NotSentCause::Checkout(cause),
            })
        })
}

/// Reads the current UTC calendar date from the database clock (`horsies_now()`).
pub async fn current_utc_date(
    pool: &CorePool,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<NaiveDate, HistoryError> {
    let mut conn = checkout_maintenance(pool, CURRENT_UTC_DATE.name(), deadline).await?;
    let rows = query_on(&mut conn, log, &CURRENT_UTC_DATE.bind().finish(), deadline).await?;
    let row = one_row(rows, &CURRENT_UTC_DATE)?;
    let today: String = column(&row, &CURRENT_UTC_DATE, "today")?;
    NaiveDate::parse_from_str(&today, "%Y-%m-%d").map_err(|error| {
        HistoryError::contract(format!(
            "database returned unparseable UTC date {today:?}: {error}"
        ))
    })
}

/// Lists all registered retention classes ordered by `retention_class_id`.
pub async fn list_retention_classes(
    pool: &CorePool,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Vec<RetentionClassRow>, HistoryError> {
    let mut conn = checkout_maintenance(pool, LIST_RETENTION_CLASSES.name(), deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &LIST_RETENTION_CLASSES.bind().finish(),
        deadline,
    )
    .await?;
    rows.iter().map(decode_retention_class_row).collect()
}

pub(crate) fn decode_retention_class_row(row: &Row) -> Result<RetentionClassRow, HistoryError> {
    let retention_class_id: i16 = column(row, &LIST_RETENTION_CLASSES, "retention_class_id")?;
    let family_code: i16 = column(row, &LIST_RETENTION_CLASSES, "family")?;
    let kind_code: i16 = column(row, &LIST_RETENTION_CLASSES, "kind")?;
    let period_days: Option<i16> = column(row, &LIST_RETENTION_CLASSES, "period_days")?;
    let leaf_days: Option<i16> = column(row, &LIST_RETENTION_CLASSES, "leaf_days")?;

    let family = decode_family(family_code)?;
    let kind = match kind_code {
        1 => match (period_days, leaf_days) {
            (Some(period), Some(leaf)) if period >= 1 && leaf >= 1 => {
                let leaf_u16 = u16::try_from(leaf).map_err(|_| {
                    HistoryError::contract(format!(
                        "retention class {retention_class_id} has invalid leaf_days {leaf}"
                    ))
                })?;
                RetentionClassKind::Period {
                    period_days: period,
                    leaf_days: leaf_u16,
                }
            }
            _ => {
                return Err(HistoryError::contract(format!(
                    "period retention class {retention_class_id} has invalid period_days={period_days:?} leaf_days={leaf_days:?}"
                )));
            }
        },
        2 => match (period_days, leaf_days) {
            (None, None) => RetentionClassKind::Forever,
            _ => {
                return Err(HistoryError::contract(format!(
                    "forever retention class {retention_class_id} has unexpected period_days/leaf_days"
                )));
            }
        },
        other => {
            return Err(HistoryError::contract(format!(
                "retention class {retention_class_id} has unknown kind code {other}"
            )));
        }
    };

    Ok(RetentionClassRow {
        retention_class_id,
        family,
        kind,
    })
}

pub(crate) fn decode_family(code: i16) -> Result<RetentionFamily, HistoryError> {
    match code {
        1 => Ok(RetentionFamily::Task),
        2 => Ok(RetentionFamily::Workflow),
        other => Err(HistoryError::contract(format!(
            "unknown horsies_retention_classes.family code {other}"
        ))),
    }
}

/// Calls `horsies_id_range_admit($1::integer[])` inside `tx`.
///
/// Takes shared transaction-scoped advisory locks `(1213354825, range_id)` in
/// ascending `range_id` order and checks each range's state in a post-lock
/// snapshot. Returns the sorted range IDs that are NOT open (`state <> 1`).
/// An empty vector means every named range is admitted for this transaction.
pub async fn admit_id_ranges(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    range_ids: &[i32],
    deadline: WorkDeadline,
) -> Result<Vec<i32>, HistoryError> {
    if range_ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids = range_ids.to_vec();
    let bound = ADMIT_ID_RANGES.bind().value(&ids).finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let row = one_row(rows, &ADMIT_ID_RANGES)?;
    let not_open: Vec<i32> = column(&row, &ADMIT_ID_RANGES, "not_open")?;
    Ok(not_open)
}

/// Calls `horsies_id_range_admit($1::integer[])` directly on a
/// [`tokio_postgres::Transaction`].
pub async fn admit_id_ranges_in_pg_tx(
    tx: &tokio_postgres::Transaction<'_>,
    range_ids: &[i32],
) -> Result<Vec<i32>, HistoryError> {
    if range_ids.is_empty() {
        return Ok(Vec::new());
    }
    let row = tx
        .query_one(ADMIT_ID_RANGES.sql(), &[&range_ids])
        .await
        .map_err(|error| {
            HistoryError::contract(format!("horsies_id_range_admit failed: {error}"))
        })?;
    let not_open: Vec<i32> = column(&row, &ADMIT_ID_RANGES, "not_open")?;
    Ok(not_open)
}

/// Calls `horsies_id_range_admit($1::integer[])` directly on a
/// [`tokio_postgres::Client`] (useful when the caller manages its own
/// transaction with `BEGIN` / `COMMIT`).
pub async fn admit_id_ranges_on_client(
    client: &tokio_postgres::Client,
    range_ids: &[i32],
) -> Result<Vec<i32>, HistoryError> {
    if range_ids.is_empty() {
        return Ok(Vec::new());
    }
    let row = client
        .query_one(ADMIT_ID_RANGES.sql(), &[&range_ids])
        .await
        .map_err(|error| {
            HistoryError::contract(format!("horsies_id_range_admit failed: {error}"))
        })?;
    let not_open: Vec<i32> = column(&row, &ADMIT_ID_RANGES, "not_open")?;
    Ok(not_open)
}

/// Looks up the `horsies_partition_ranges` row covering `(retention_class_id, id)`.
pub async fn lookup_range_for_id(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<PartitionRangeRow>, HistoryError> {
    let mut conn = checkout_maintenance(pool, LOOKUP_RANGE_FOR_ID.name(), deadline).await?;
    let bound = LOOKUP_RANGE_FOR_ID
        .bind()
        .value(&retention_class_id)
        .value(&id)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    first_row(rows)
        .map(|row| decode_partition_range_row(&row, &LOOKUP_RANGE_FOR_ID))
        .transpose()
}

/// Looks up the `horsies_partition_ranges` row covering `(retention_class_id, id)`
/// inside an open transaction.
pub async fn lookup_range_for_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    retention_class_id: i16,
    id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<PartitionRangeRow>, HistoryError> {
    let bound = LOOKUP_RANGE_FOR_ID
        .bind()
        .value(&retention_class_id)
        .value(&id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    first_row(rows)
        .map(|row| decode_partition_range_row(&row, &LOOKUP_RANGE_FOR_ID))
        .transpose()
}

/// Looks up the `horsies_partition_ranges` row covering `(retention_class_id, id)`
/// on a raw [`tokio_postgres::Client`].
pub async fn lookup_range_for_id_on_client(
    client: &tokio_postgres::Client,
    retention_class_id: i16,
    id: Uuid,
) -> Result<Option<PartitionRangeRow>, HistoryError> {
    let row = client
        .query_opt(LOOKUP_RANGE_FOR_ID.sql(), &[&retention_class_id, &id])
        .await
        .map_err(|error| {
            HistoryError::contract(format!("partition range lookup failed: {error}"))
        })?;
    row.map(|row| decode_partition_range_row(&row, &LOOKUP_RANGE_FOR_ID))
        .transpose()
}

/// Looks up the `horsies_partition_ranges` row for `(retention_class_id, id)`
/// and translates its state into a typed [`RangeAbsenceReason`].
pub async fn range_absence_reason(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    id: Uuid,
    deadline: WorkDeadline,
) -> Result<RangeAbsenceReason, HistoryError> {
    let range = lookup_range_for_id(pool, log, retention_class_id, id, deadline).await?;
    Ok(RangeAbsenceReason::of_state(range.map(|entry| entry.state)))
}

/// Looks up a range row by exact `(retention_class_id, lower_id)`.
pub(crate) async fn lookup_range_by_lower(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    lower_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<PartitionRangeRow>, HistoryError> {
    let mut conn = checkout_maintenance(pool, LOOKUP_RANGE_BY_LOWER.name(), deadline).await?;
    let bound = LOOKUP_RANGE_BY_LOWER
        .bind()
        .value(&retention_class_id)
        .value(&lower_id)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    first_row(rows)
        .map(|row| decode_partition_range_row(&row, &LOOKUP_RANGE_BY_LOWER))
        .transpose()
}

pub(crate) fn decode_partition_range_row(
    row: &Row,
    statement: &TypedStatement,
) -> Result<PartitionRangeRow, HistoryError> {
    let range_id: i32 = column(row, statement, "range_id")?;
    let retention_class_id: i16 = column(row, statement, "retention_class_id")?;
    let lower_id: Uuid = column(row, statement, "lower_id")?;
    let upper_id: Uuid = column(row, statement, "upper_id")?;
    let state_code: i16 = column(row, statement, "state")?;
    let closed_at: Option<DateTime<Utc>> = column(row, statement, "closed_at")?;
    let purged_at: Option<DateTime<Utc>> = column(row, statement, "purged_at")?;
    let dropped_at: Option<DateTime<Utc>> = column(row, statement, "dropped_at")?;
    let state = RangeState::from_stored(state_code, closed_at, purged_at, dropped_at)?;
    Ok(PartitionRangeRow {
        range_id,
        retention_class_id,
        lower_id,
        upper_id,
        state,
    })
}

/// Inspects a relation's physical presence and `pg_inherits` attachment state
/// on a checked-out connection.
pub(crate) async fn inspect_leaf_attachment_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf_name: &str,
    deadline: WorkDeadline,
) -> Result<LeafAttachState, HistoryError> {
    let name = leaf_name.to_owned();
    let schema = HORSIES_SCHEMA;
    let bound = INSPECT_LEAF_ATTACHMENT
        .bind()
        .value(&name)
        .value(&schema)
        .finish();
    let rows = query_on(conn, log, &bound, deadline).await?;
    decode_leaf_attach_state(rows)
}

/// Inspects a relation's physical presence and `pg_inherits` attachment state
/// inside an open transaction.
pub(crate) async fn inspect_leaf_attachment_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaf_name: &str,
    deadline: WorkDeadline,
) -> Result<LeafAttachState, HistoryError> {
    let name = leaf_name.to_owned();
    let schema = HORSIES_SCHEMA;
    let bound = INSPECT_LEAF_ATTACHMENT
        .bind()
        .value(&name)
        .value(&schema)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    decode_leaf_attach_state(rows)
}

/// Reads the leaves of `parent` whose concurrent detach is pending, in name
/// order. The server allows one pending detach for each parent: while one
/// leaf is pending, `DETACH ... CONCURRENTLY` of any other leaf of the same
/// parent fails with SQLSTATE `55000`.
pub(crate) async fn pending_detach_leaves_of_parent_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    parent_name: &str,
    deadline: WorkDeadline,
) -> Result<Vec<String>, HistoryError> {
    let name = parent_name.to_owned();
    let schema = HORSIES_SCHEMA;
    let bound = PENDING_DETACH_LEAVES_OF_PARENT
        .bind()
        .value(&name)
        .value(&schema)
        .finish();
    let rows = query_on(conn, log, &bound, deadline).await?;
    rows.iter()
        .map(|row| {
            Ok(column::<String>(
                row,
                &PENDING_DETACH_LEAVES_OF_PARENT,
                "leaf_name",
            )?)
        })
        .collect()
}

fn decode_leaf_attach_state(rows: Vec<Row>) -> Result<LeafAttachState, HistoryError> {
    let row = one_row(rows, &INSPECT_LEAF_ATTACHMENT)?;
    let rel_exists: bool = column(&row, &INSPECT_LEAF_ATTACHMENT, "rel_exists")?;
    if !rel_exists {
        return Ok(LeafAttachState::Absent);
    }
    let parent_name: Option<String> = column(&row, &INSPECT_LEAF_ATTACHMENT, "parent_name")?;
    let detach_pending: bool = column(&row, &INSPECT_LEAF_ATTACHMENT, "detach_pending")?;
    match parent_name {
        Some(parent_name) => Ok(LeafAttachState::Attached {
            parent_name,
            detach_pending,
        }),
        None => Ok(LeafAttachState::Detached),
    }
}

/// Checks whether constraint `constraint_name` already exists on `table_name`
/// in [`HORSIES_SCHEMA`].
pub(crate) async fn has_constraint_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    table_name: &str,
    constraint_name: &str,
    deadline: WorkDeadline,
) -> Result<bool, HistoryError> {
    let table = table_name.to_owned();
    let constraint = constraint_name.to_owned();
    let schema = HORSIES_SCHEMA;
    let bound = HAS_CONSTRAINT
        .bind()
        .value(&table)
        .value(&constraint)
        .value(&schema)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let row = one_row(rows, &HAS_CONSTRAINT)?;
    Ok(column(&row, &HAS_CONSTRAINT, "has_constraint")?)
}

/// Checks whether a relation exists in [`HORSIES_SCHEMA`] inside `tx`.
pub(crate) async fn relation_exists_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    relation_name: &str,
    deadline: WorkDeadline,
) -> Result<bool, HistoryError> {
    let name = relation_name.to_owned();
    let bound = RELATION_EXISTS.bind().value(&name).finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let row = one_row(rows, &RELATION_EXISTS)?;
    Ok(column(&row, &RELATION_EXISTS, "rel_exists")?)
}

/// Checks whether `horsies_feed_counter` has been initialized with its single row.
pub(crate) async fn feed_counter_exists(
    pool: &CorePool,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<bool, HistoryError> {
    let mut conn = checkout_maintenance(pool, FEED_COUNTER_EXISTS.name(), deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &FEED_COUNTER_EXISTS.bind().finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows, &FEED_COUNTER_EXISTS)?;
    Ok(column(&row, &FEED_COUNTER_EXISTS, "has_row")?)
}

/// Ensures a `horsies_partition_ranges` row exists for
/// `(retention_class_id, lower_id, upper_id)` in `state = 1`.
///
/// Allocates `range_id = coalesce(max(range_id), 0) + 1`, retrying on primary
/// key collisions from concurrent coverage passes. Returns `(range_id, inserted)`.
pub(crate) async fn ensure_partition_range_row(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    lower_id: Uuid,
    upper_id: Uuid,
) -> Result<(i32, bool), HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    if let Some(existing) =
        lookup_range_by_lower(pool, log, retention_class_id, lower_id, deadline).await?
    {
        return Ok((existing.range_id, false));
    }

    for attempt in 0..RANGE_ID_ALLOC_MAX_ATTEMPTS {
        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_maintenance(pool, INSERT_PARTITION_RANGE.name(), deadline).await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let bound = INSERT_PARTITION_RANGE
            .bind()
            .value(&lower_id)
            .value(&upper_id)
            .value(&retention_class_id)
            .finish();
        match query_in(&mut tx, log, &bound, deadline).await {
            Ok(rows) => {
                tx.commit(deadline).await?;
                if let Some(row) = first_row(rows) {
                    let range_id: i32 = column(&row, &INSERT_PARTITION_RANGE, "range_id")?;
                    return Ok((range_id, true));
                }
                // `ON CONFLICT (retention_class_id, lower_id) DO NOTHING`: another
                // pass recorded this exact range concurrently.
                if let Some(existing) =
                    lookup_range_by_lower(pool, log, retention_class_id, lower_id, deadline).await?
                {
                    return Ok((existing.range_id, false));
                }
            }
            Err(StatementFailure::StatementRefused { cause, .. })
                if *cause.server_error().code() == SqlState::UNIQUE_VIOLATION
                    && attempt + 1 < RANGE_ID_ALLOC_MAX_ATTEMPTS =>
            {
                let _rolled = tx.rollback(deadline).await;
                continue;
            }
            Err(failure) => {
                let _rolled = tx.rollback(deadline).await;
                return Err(HistoryError::Statement(failure));
            }
        }
    }

    Err(HistoryError::contract(format!(
        "exhausted {RANGE_ID_ALLOC_MAX_ATTEMPTS} attempts allocating range_id for \
         retention_class_id={retention_class_id} lower_id={lower_id}"
    )))
}

/// Decodes a named column from an unnamed query result row.
pub(crate) fn unnamed_column<'row, T: crate::db::FromSql<'row>>(
    row: &'row Row,
    statement_name: &'static str,
    column_name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column_name)
        .map_err(|cause| RowDecodeError::Column {
            statement: statement_name,
            column: column_name,
            cause,
        })
}
