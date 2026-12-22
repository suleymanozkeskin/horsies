//! The task send on the caller's transaction.
//!
//! [`apply_send_in_caller`] writes unkeyed task runs inline into the horsies
//! database on a transaction that the caller owns: the same rows as the send
//! of the engine transaction with `SendTxPolicy::EngineTransaction`, except
//! that it takes no run-limit key lock, writes no route priority (the
//! autocommit prelude of the call did) and places every limited run in the
//! waiting state `7` with `arrives_at = due_at`. It reads and writes through
//! [`CallerStatement`]s, so one implementation serves every driver and the
//! core's own transaction. It never commits and never rolls back.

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
use uuid::Uuid;

use super::{
    AppliedSendBatch, RerunLineage, SendItemOutcome, SendLimitDisposition, SendMode,
    SendTaskBatchAnswer, SendTaskError, ADMIT_ID_RANGES, LOAD_ATTEMPT_ROUTES, LOAD_QUEUES_BY_NAME,
    LOAD_RETENTION_CLASSES, LOAD_TASK_REGISTRATIONS, READ_CLOCK_AND_SETTINGS,
    RESOLVE_PERIOD_RANGES,
};
use crate::broker::outbox::HeldCallOrigin;
use crate::broker::outbox::OutboxError;
use crate::broker::registries::RetentionFamily;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, RUN_TO_ARRIVE_NOTICE_PAYLOAD, WAITING_RUNS_NOTICE_CHANNEL,
};
use crate::core::history::enqueue::resolve::{
    bind_registrations, bind_routes, period_requests, range_not_open, refuse_unopened_classes,
    resolve_item_timings, stored_limit_of, PeriodRequests, RegisteredTaskMeta, ResolvedItem,
};
use crate::core::history::enqueue::{PreparedTaskSend, SendValidationError};
use crate::core::history::identity::call_clock::CallClock;
use crate::core::history::partitions::forever::fact_table_names;
use crate::core::history::rerun::caller::{CallerTransactionId, OwedAtCommit, RunsToArrive};
use crate::core::history::rerun::{
    CallerColumn, CallerCommit, CallerStatement, CallerTransaction, CallerType, RowShape,
    StatementValue,
};
use crate::db::{ParameterType, TypedStatement};
use crate::operations::caller::call_error::CallerCallError;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::values::{at_most_batch, column, param, param_opt, read, read_opt};
use crate::worker::doorbells::route_doorbell_channel;
use crate::workflow_engine::limit_keying::{RegisteredLimitColumns, RegisteredRunLimit};

/// The origin of a task run that a rerun creates.
const ORIGIN_RERUN: i16 = 3;
/// The origin of a task run that an app sends.
const ORIGIN_SEND: i16 = 1;
/// The origin of a task run that a durable run's recorded send makes.
const ORIGIN_SENT_BY_RUN: i16 = 7;

static CLOCK_COLUMNS: &[CallerColumn] = &[
    column("db_now", CallerType::Timestamptz),
    column("called_at", CallerType::Timestamptz),
    column("stored_value_limit", CallerType::Int8),
];
static CLASS_COLUMNS: &[CallerColumn] = &[
    column("retention_class_id", CallerType::Int2),
    column("family", CallerType::Int2),
    column("kind", CallerType::Int2),
    column("missing_partitions", CallerType::Int4),
];
static RANGE_COLUMNS: &[CallerColumn] = &[
    column("item_index", CallerType::Int4),
    column("range_id", CallerType::Int4),
];
static ADMIT_COLUMNS: &[CallerColumn] = &[column("not_open", CallerType::Int4Array)];
static TASK_COLUMNS: &[CallerColumn] = &[
    column("name", CallerType::Text),
    column("task_name_id", CallerType::Int4),
    column("kind", CallerType::Int2),
    column("queue_id", CallerType::Int2),
    column("execution_mode", CallerType::Int2),
    column("options_id", CallerType::Int4),
    column("run_limit_id", CallerType::Int4),
    column("run_limit_scope", CallerType::Int2),
    column("run_limit_name", CallerType::Text),
    column("run_limit_key_field", CallerType::Text),
];
static QUEUE_COLUMNS: &[CallerColumn] = &[
    column("name", CallerType::Text),
    column("queue_id", CallerType::Int2),
];
static ROUTE_COLUMNS: &[CallerColumn] = &[
    column("queue_id", CallerType::Int2),
    column("execution_mode", CallerType::Int2),
    column("route_id", CallerType::Int4),
];
static OWED_COLUMNS: &[CallerColumn] = &[
    column("owed", CallerType::Int8),
    column("caller_transaction", CallerType::Int8),
];

/// Inserts the task runs and their feed event of an inline send. The columns
/// that an array cannot hold as `NULL` come as a value array and a presence
/// array (`1` present, `0` absent): the caller contract has no `NULL`
/// elements in an array.
static CALLER_INSERT_TASK_RUNS_AND_FEED: TypedStatement = TypedStatement::new(
    "enqueue_caller_insert_task_runs_and_feed",
    "WITH inserted AS ( \
         INSERT INTO horsies.horsies_task_runs ( \
             id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
             key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, \
             options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, \
             skipped_before, priority, max_attempts, retention_class_id, origin, \
             hook_index, fired_by, deadline_scope, answer_due_at, answer_limit_kind, \
             answer_limit_wait_seq, answer_limit_arrives_at, invocation, input, \
             trace_carrier, key_text, rerun_epoch \
         ) \
         SELECT \
             u.id, NULL, $24::uuid, CASE WHEN u.limited = 1 THEN u.limit_key_digest END, CASE WHEN $21::smallint = 7 THEN NULL ELSE u.request_digest END, \
             NULL, $22::uuid, $23::uuid, NULL, CASE WHEN u.traced = 1 THEN u.trace_id END, \
             u.sent_at, u.due_at, CASE WHEN u.has_deadline = 1 THEN u.deadline END, u.task_name_id, u.route_id, \
             u.options_id, NULL, $25::integer, CASE WHEN u.limited = 1 THEN u.run_limit_id END, NULL, \
             NULL, u.priority, u.max_attempts, u.retention_class_id, $21::smallint, \
             NULL, NULL, CASE WHEN u.has_deadline = 1 THEN u.deadline_scope END, \
             u.due_at, CASE WHEN u.limited = 1 THEN 4::smallint ELSE 1::smallint END, NULL, \
             CASE WHEN u.limited = 1 THEN u.due_at END, 1::smallint, u.input, \
             CASE WHEN u.traced = 1 THEN u.trace_carrier END, NULL, \
             CASE WHEN $21::smallint = 3 THEN nextval('horsies.horsies_rerun_epoch')::integer END \
         FROM unnest( \
             $1::uuid[], $2::smallint[], $3::uuid[], $4::uuid[], $5::smallint[], \
             $6::uuid[], $7::timestamptz[], $8::timestamptz[], $9::smallint[], $10::timestamptz[], \
             $11::integer[], $12::integer[], $13::integer[], $14::integer[], $15::smallint[], \
             $16::smallint[], $17::smallint[], $18::smallint[], $19::bytea[], $20::text[] \
         ) AS u( \
             id, limited, limit_key_digest, request_digest, traced, \
             trace_id, sent_at, due_at, has_deadline, deadline, \
             task_name_id, route_id, options_id, run_limit_id, priority, \
             max_attempts, retention_class_id, deadline_scope, input, trace_carrier \
         ) \
         ORDER BY u.id \
         RETURNING id, origin, invocation, task_name_id, sent_at, \
                   rerun_of_task_run_id, sent_by_workflow_run_id, sent_by_step_seq \
     ) \
     INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies.horsies_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             horsies.horsies_feed_event( \
                 1::smallint, i.id, i.sent_by_workflow_run_id, i.origin, i.invocation, \
                 i.task_name_id::bigint, i.sent_at, \
                 CASE i.origin \
                     WHEN 3 THEN uuid_send(i.rerun_of_task_run_id) \
                     WHEN 7 THEN int4send(i.sent_by_step_seq) \
                 END, \
                 NULL::text \
             ), \
             ''::bytea ORDER BY i.id \
         ) \
     FROM inserted i \
     HAVING count(*) > 0",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int2Array,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::ByteaArray,
        ParameterType::TextArray,
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int4,
    ],
);

/// Inserts the attempt queue entries of an inline send: an entry of an
/// unlimited run is claimable (state `1`); an entry of a limited run waits in
/// state `7` until its due time.
static CALLER_INSERT_ATTEMPT_QUEUE: TypedStatement = TypedStatement::new(
    "enqueue_caller_insert_attempt_queue",
    "INSERT INTO horsies.horsies_attempt_queue ( \
         task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
         lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
         begun_at, stop_requested_at, deadline, route_id, worker_id, \
         task_name_id, run_limit_id, priority, state, attempt, claims, \
         origin, suspect_count, stop_cause, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) \
     SELECT \
         u.task_run_id, NULL, CASE WHEN u.limited = 1 THEN u.limit_key_digest END, u.due_at, \
         CASE WHEN u.limited = 1 THEN u.due_at END, \
         NULL, NULL, CASE WHEN u.limited = 1 THEN $12::timestamptz END, NULL, NULL, \
         NULL, NULL, CASE WHEN u.has_deadline = 1 THEN u.deadline END, u.route_id, NULL, \
         u.task_name_id, CASE WHEN u.limited = 1 THEN u.run_limit_id END, u.priority, \
         CASE WHEN u.limited = 1 THEN 7::smallint ELSE 1::smallint END, 1::smallint, 0::smallint, \
         $13::smallint, 0::smallint, NULL, u.retention_class_id, \
         NULL, NULL \
     FROM unnest( \
         $1::uuid[], $2::smallint[], $3::uuid[], $4::timestamptz[], $5::smallint[], \
         $6::timestamptz[], $7::integer[], $8::integer[], $9::integer[], $10::smallint[], \
         $11::smallint[] \
     ) AS u( \
         task_run_id, limited, limit_key_digest, due_at, has_deadline, \
         deadline, route_id, task_name_id, run_limit_id, priority, \
         retention_class_id \
     ) \
     ORDER BY u.task_run_id",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int2Array,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Timestamptz,
        ParameterType::Int2,
    ],
);

/// Owes the notice with the channel `$1[i]` and the payload `$2[i]` for each
/// `i`, and counts them.
static CALLER_OWE_NOTICES: TypedStatement = TypedStatement::new(
    "enqueue_caller_owe_notices",
    "SELECT count(horsies.horsies_owe_notice(n.channel, n.payload))::bigint AS owed, \
            pg_current_xact_id()::text::bigint AS caller_transaction \
     FROM unnest($1::text[], $2::text[]) AS n(channel, payload)",
    &[ParameterType::TextArray, ParameterType::TextArray],
);

/// The payload of the doorbell that a send owes on each route.
const SEND_DOORBELL_PAYLOAD: &str = "send";

fn flag(set: bool) -> i16 {
    i16::from(set)
}

/// Reads the database clock and the stored value limit of the cluster.
pub(crate) async fn read_clock<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
) -> Result<(CallClock, Option<i64>), CallerCallError> {
    let statement = CallerStatement::with_shape(
        &READ_CLOCK_AND_SETTINGS,
        Vec::new(),
        CLOCK_COLUMNS,
        RowShape::One,
    )?;
    let row = run.one(&statement).await?;
    let clock = CallClock {
        transaction_start: read(&row, &statement, "db_now")?,
        called_at: read(&row, &statement, "called_at")?,
    };
    Ok((clock, read_opt(&row, &statement, "stored_value_limit")?))
}

/// The retention classes that the items name, as one read gave them.
struct ReadClasses {
    /// The kind of each class: `(family, kind)`.
    kinds: HashMap<i16, (i16, i16)>,
    /// The forever classes whose partitions do not exist yet.
    unopened: BTreeSet<i16>,
}

/// The kind of each retention class that `items` name: `(family, kind)`.
pub(crate) async fn load_class_kinds<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedTaskSend],
) -> Result<HashMap<i16, (i16, i16)>, CallerCallError> {
    let classes = load_classes(run, items).await?;
    Ok(classes.kinds)
}

/// Reads the retention classes that `items` name.
async fn load_classes<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedTaskSend],
) -> Result<ReadClasses, CallerCallError> {
    let classes: Vec<i16> = items
        .iter()
        .map(|item| item.retention_class_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let tables = fact_table_names(RetentionFamily::Task);
    let statement = CallerStatement::with_shape(
        &LOAD_RETENTION_CLASSES,
        vec![param(classes), param(tables)],
        CLASS_COLUMNS,
        at_most_batch()?,
    )?;
    let rows = run.rows(&statement).await?;
    let mut kinds = HashMap::with_capacity(rows.rows().len());
    let mut unopened = BTreeSet::new();
    for row in rows.rows() {
        let class: i16 = read(row, &statement, "retention_class_id")?;
        kinds.insert(
            class,
            (
                read(row, &statement, "family")?,
                read(row, &statement, "kind")?,
            ),
        );
        let missing_partitions: i32 = read(row, &statement, "missing_partitions")?;
        if missing_partitions > 0 {
            unopened.insert(class);
        }
    }
    Ok(ReadClasses { kinds, unopened })
}

/// The open period range of each period item, and the distinct ranges.
///
/// Errors: [`SendTaskError::IdRangeNotOpen`] for an item with no range.
pub(crate) async fn resolve_period_ranges<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedTaskSend],
    requests: PeriodRequests,
) -> Result<(HashMap<usize, i32>, BTreeSet<i32>), CallerCallError> {
    let mut item_range_ids: HashMap<usize, i32> = HashMap::new();
    let mut unique_ranges: BTreeSet<i32> = BTreeSet::new();
    if requests.indexes.is_empty() {
        return Ok((item_range_ids, unique_ranges));
    }
    let statement = CallerStatement::with_shape(
        &RESOLVE_PERIOD_RANGES,
        vec![
            param(requests.indexes),
            param(requests.classes),
            param(requests.ids),
        ],
        RANGE_COLUMNS,
        at_most_batch()?,
    )?;
    let rows = run.rows(&statement).await?;
    for row in rows.rows() {
        let index: i32 = read(row, &statement, "item_index")?;
        let item_index: usize =
            crate::broker::core_rows::count_column(statement.name(), "item_index", index)
                .map_err(|error| SendTaskError::Broker(error.into()))?;
        let Some(range_id) = read_opt::<i32>(row, &statement, "range_id")? else {
            return Err(SendTaskError::IdRangeNotOpen {
                item_index,
                retention_class_id: items[item_index].retention_class_id,
                range_id: None,
            }
            .into());
        };
        item_range_ids.insert(item_index, range_id);
        unique_ranges.insert(range_id);
    }
    Ok((item_range_ids, unique_ranges))
}

/// Resolves the period range of each period item and admits the ranges: the
/// admit takes the shared range locks in the caller's transaction.
///
/// Errors: [`SendTaskError::IdRangeNotOpen`] for an item with no range or a
/// range that is not open.
async fn admit_period_ranges<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedTaskSend],
    requests: PeriodRequests,
) -> Result<(), CallerCallError> {
    let (item_range_ids, unique_ranges) = resolve_period_ranges(run, items, requests).await?;
    if unique_ranges.is_empty() {
        return Ok(());
    }
    let admit = CallerStatement::with_shape(
        &ADMIT_ID_RANGES,
        vec![param(unique_ranges.into_iter().collect::<Vec<i32>>())],
        ADMIT_COLUMNS,
        RowShape::One,
    )?;
    let row = run.one(&admit).await?;
    let not_open: Vec<i32> = read(&row, &admit, "not_open")?;
    if not_open.is_empty() {
        return Ok(());
    }
    let not_open_set: BTreeSet<i32> = not_open.into_iter().collect();
    Err(range_not_open(items, &item_range_ids, &not_open_set).into())
}

/// The registrations of the tasks that `items` name.
async fn load_task_map<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedTaskSend],
) -> Result<HashMap<String, RegisteredTaskMeta>, CallerCallError> {
    let names: Vec<String> = items
        .iter()
        .map(|item| item.task_name.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let statement = CallerStatement::with_shape(
        &LOAD_TASK_REGISTRATIONS,
        vec![param(names)],
        TASK_COLUMNS,
        at_most_batch()?,
    )?;
    let rows = run.rows(&statement).await?;
    let mut map = HashMap::with_capacity(rows.rows().len());
    for row in rows.rows() {
        let name: String = read(row, &statement, "name")?;
        let run_limit_name: Option<String> = read_opt(row, &statement, "run_limit_name")?;
        let run_limit_key_field: Option<String> = read_opt(row, &statement, "run_limit_key_field")?;
        let run_limit = RegisteredRunLimit::of_columns(
            &format!("task {name:?}"),
            RegisteredLimitColumns {
                run_limit_id: read_opt(row, &statement, "run_limit_id")?,
                scope: read_opt(row, &statement, "run_limit_scope")?,
                name: run_limit_name.as_deref(),
                key_field: run_limit_key_field.as_deref(),
            },
        )
        .map_err(SendTaskError::from)?;
        map.insert(
            name,
            RegisteredTaskMeta {
                task_name_id: read(row, &statement, "task_name_id")?,
                kind: read(row, &statement, "kind")?,
                queue_id: read_opt(row, &statement, "queue_id")?,
                execution_mode: read_opt(row, &statement, "execution_mode")?,
                options_id: read(row, &statement, "options_id")?,
                run_limit,
            },
        );
    }
    Ok(map)
}

/// The queues that the items override.
async fn load_queue_map<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedTaskSend],
) -> Result<HashMap<String, i16>, CallerCallError> {
    let names: Vec<String> = items
        .iter()
        .filter_map(|item| item.queue_override.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if names.is_empty() {
        return Ok(HashMap::new());
    }
    let statement = CallerStatement::with_shape(
        &LOAD_QUEUES_BY_NAME,
        vec![param(names)],
        QUEUE_COLUMNS,
        at_most_batch()?,
    )?;
    let rows = run.rows(&statement).await?;
    let mut map = HashMap::with_capacity(rows.rows().len());
    for row in rows.rows() {
        map.insert(
            read::<String>(row, &statement, "name")?,
            read::<i16>(row, &statement, "queue_id")?,
        );
    }
    Ok(map)
}

/// The claim route of each `(queue, execution mode)` pair.
async fn load_route_map<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    pairs: &BTreeSet<(i16, i16)>,
) -> Result<HashMap<(i16, i16), i32>, CallerCallError> {
    let queues: Vec<i16> = pairs.iter().map(|(queue, _)| *queue).collect();
    let modes: Vec<i16> = pairs.iter().map(|(_, mode)| *mode).collect();
    let statement = CallerStatement::with_shape(
        &LOAD_ATTEMPT_ROUTES,
        vec![param(queues), param(modes)],
        ROUTE_COLUMNS,
        at_most_batch()?,
    )?;
    let rows = run.rows(&statement).await?;
    let mut map = HashMap::with_capacity(rows.rows().len());
    for row in rows.rows() {
        map.insert(
            (
                read::<i16>(row, &statement, "queue_id")?,
                read::<i16>(row, &statement, "execution_mode")?,
            ),
            read::<i32>(row, &statement, "route_id")?,
        );
    }
    Ok(map)
}

/// The values that the two inserts of an inline send bind, one entry for each
/// item, in item order.
struct InsertColumns {
    ids: Vec<Uuid>,
    limited: Vec<i16>,
    limit_keys: Vec<Uuid>,
    request_digests: Vec<Uuid>,
    traced: Vec<i16>,
    trace_ids: Vec<Uuid>,
    sent_ats: Vec<DateTime<Utc>>,
    due_ats: Vec<DateTime<Utc>>,
    has_deadline: Vec<i16>,
    deadlines: Vec<DateTime<Utc>>,
    task_name_ids: Vec<i32>,
    route_ids: Vec<i32>,
    options_ids: Vec<i32>,
    run_limit_ids: Vec<i32>,
    priorities: Vec<i16>,
    max_attempts: Vec<i16>,
    classes: Vec<i16>,
    deadline_scopes: Vec<i16>,
    inputs: Vec<Vec<u8>>,
    trace_carriers: Vec<String>,
}

impl InsertColumns {
    fn of(items: &[PreparedTaskSend], resolved: &[ResolvedItem]) -> Self {
        let n = items.len();
        let mut columns = Self {
            ids: Vec::with_capacity(n),
            limited: Vec::with_capacity(n),
            limit_keys: Vec::with_capacity(n),
            request_digests: Vec::with_capacity(n),
            traced: Vec::with_capacity(n),
            trace_ids: Vec::with_capacity(n),
            sent_ats: Vec::with_capacity(n),
            due_ats: Vec::with_capacity(n),
            has_deadline: Vec::with_capacity(n),
            deadlines: Vec::with_capacity(n),
            task_name_ids: Vec::with_capacity(n),
            route_ids: Vec::with_capacity(n),
            options_ids: Vec::with_capacity(n),
            run_limit_ids: Vec::with_capacity(n),
            priorities: Vec::with_capacity(n),
            max_attempts: Vec::with_capacity(n),
            classes: Vec::with_capacity(n),
            deadline_scopes: Vec::with_capacity(n),
            inputs: Vec::with_capacity(n),
            trace_carriers: Vec::with_capacity(n),
        };
        for (item, meta) in items.iter().zip(resolved) {
            columns.push(item, meta);
        }
        columns
    }

    /// Adds the item `item` with its facts `meta`. An absent value gets the
    /// filler of its type and a presence flag of `0`.
    fn push(&mut self, item: &PreparedTaskSend, meta: &ResolvedItem) {
        let limited = meta.limit_key_digest.is_some() && meta.run_limit_id.is_some();
        self.ids.push(item.task_run_id);
        self.limited.push(flag(limited));
        self.limit_keys
            .push(meta.limit_key_digest.unwrap_or(Uuid::nil()));
        self.request_digests.push(item.request_digest);
        self.traced.push(flag(item.trace.is_some()));
        self.trace_ids
            .push(item.trace.as_ref().map_or(Uuid::nil(), |t| t.trace_id));
        self.sent_ats.push(item.sent_at);
        self.due_ats.push(meta.due_at);
        self.has_deadline.push(flag(meta.deadline.is_some()));
        self.deadlines
            .push(meta.deadline.unwrap_or(DateTime::<Utc>::UNIX_EPOCH));
        self.task_name_ids.push(meta.task_name_id);
        self.route_ids.push(meta.route_id);
        self.options_ids.push(meta.options_id);
        self.run_limit_ids.push(meta.run_limit_id.unwrap_or(0));
        self.priorities.push(item.priority);
        self.max_attempts.push(item.max_attempts);
        self.classes.push(item.retention_class_id);
        self.deadline_scopes.push(meta.deadline_scope.unwrap_or(0));
        self.inputs.push(item.encoded_input.clone());
        self.trace_carriers.push(
            item.trace
                .as_ref()
                .map_or_else(String::new, |t| t.trace_carrier.clone()),
        );
    }
}

/// Inserts the task runs with their feed event, then the queue entries.
async fn insert_rows<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    columns: InsertColumns,
    origin: i16,
    lineage: Option<RerunLineage>,
    durable_sender: Option<crate::broker::enqueue_task::DurableSendLineage>,
    db_now: DateTime<Utc>,
) -> Result<(), CallerCallError> {
    let queue_values = vec![
        param(columns.ids.clone()),
        param(columns.limited.clone()),
        param(columns.limit_keys.clone()),
        param(columns.due_ats.clone()),
        param(columns.has_deadline.clone()),
        param(columns.deadlines.clone()),
        param(columns.route_ids.clone()),
        param(columns.task_name_ids.clone()),
        param(columns.run_limit_ids.clone()),
        param(columns.priorities.clone()),
        param(columns.classes.clone()),
        param(db_now),
        param(origin),
    ];
    let run_values = vec![
        param(columns.ids),
        param(columns.limited),
        param(columns.limit_keys),
        param(columns.request_digests),
        param(columns.traced),
        param(columns.trace_ids),
        param(columns.sent_ats),
        param(columns.due_ats),
        param(columns.has_deadline),
        param(columns.deadlines),
        param(columns.task_name_ids),
        param(columns.route_ids),
        param(columns.options_ids),
        param(columns.run_limit_ids),
        param(columns.priorities),
        param(columns.max_attempts),
        param(columns.classes),
        param(columns.deadline_scopes),
        param(columns.inputs),
        param(columns.trace_carriers),
        param(origin),
        param_opt(lineage.map(|l| l.rerun_of_task_run_id)),
        param_opt(lineage.map(|l| l.rerun_root_task_run_id)),
        param_opt(durable_sender.map(|d| d.sent_by_workflow_run_id)),
        param_opt(durable_sender.map(|d| d.sent_by_step_seq)),
    ];
    let runs = CallerStatement::with_shape(
        &CALLER_INSERT_TASK_RUNS_AND_FEED,
        run_values,
        &[],
        RowShape::NoRows,
    )?;
    let _rows = run.execute(&runs).await?;
    let queue = CallerStatement::with_shape(
        &CALLER_INSERT_ATTEMPT_QUEUE,
        queue_values,
        &[],
        RowShape::NoRows,
    )?;
    let _rows = run.execute(&queue).await?;
    Ok(())
}

/// Owes, in the caller's transaction, the doorbell of each route in `routes`
/// (a claimable entry was written to it), and the notice that wakes the
/// arrival of a run that is due at once. Gives what that transaction owes at
/// its commit: nothing for no notice, else its notices under its id (the
/// transaction wrote the entries, so it has one).
async fn owe_notices<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    routes: &[i32],
    arrivals: RunsToArrive,
) -> Result<OwedAtCommit, CallerCallError> {
    let mut channels: Vec<String> = routes
        .iter()
        .map(|route_id| route_doorbell_channel(*route_id).as_str().to_owned())
        .collect();
    let mut payloads = vec![SEND_DOORBELL_PAYLOAD.to_owned(); channels.len()];
    match arrivals {
        RunsToArrive::NoneDue => {}
        RunsToArrive::DueAtOnce => {
            channels.push(WAITING_RUNS_NOTICE_CHANNEL.to_owned());
            payloads.push(RUN_TO_ARRIVE_NOTICE_PAYLOAD.to_owned());
        }
    }
    if channels.is_empty() {
        return Ok(OwedAtCommit::Nothing);
    }
    let statement = CallerStatement::with_shape(
        &CALLER_OWE_NOTICES,
        vec![param(channels), param(payloads)],
        OWED_COLUMNS,
        RowShape::One,
    )?;
    let row = run.one(&statement).await?;
    let transaction: i64 = read(&row, &statement, "caller_transaction")?;
    Ok(OwedAtCommit::Notices(CallerTransactionId::from_i64(
        transaction,
    )))
}

#[cfg(test)]
/// Every caller statement of the inline task send, for the declared-column
/// check of the test adapter.
pub(crate) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let at_most = at_most_batch().expect("the batch bound of the statements");
    let build = |statement: &TypedStatement, columns: &'static [CallerColumn], shape: RowShape| {
        crate::core::history::rerun::caller::with_ignored_parameters(statement, columns, shape)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()))
    };
    vec![
        build(&READ_CLOCK_AND_SETTINGS, CLOCK_COLUMNS, RowShape::One),
        build(&LOAD_RETENTION_CLASSES, CLASS_COLUMNS, at_most),
        build(&RESOLVE_PERIOD_RANGES, RANGE_COLUMNS, at_most),
        build(&ADMIT_ID_RANGES, ADMIT_COLUMNS, RowShape::One),
        build(&LOAD_TASK_REGISTRATIONS, TASK_COLUMNS, at_most),
        build(&LOAD_QUEUES_BY_NAME, QUEUE_COLUMNS, at_most),
        build(&LOAD_ATTEMPT_ROUTES, ROUTE_COLUMNS, at_most),
        build(&CALLER_INSERT_TASK_RUNS_AND_FEED, &[], RowShape::NoRows),
        build(&CALLER_INSERT_ATTEMPT_QUEUE, &[], RowShape::NoRows),
        build(&CALLER_OWE_NOTICES, OWED_COLUMNS, RowShape::One),
    ]
}

/// The outcome of each item and the routes that need a notice.
fn outcomes_of(
    items: &[PreparedTaskSend],
    resolved: &[ResolvedItem],
) -> (Vec<SendItemOutcome>, Vec<i32>) {
    let mut routes: BTreeSet<i32> = BTreeSet::new();
    let mut outcomes = Vec::with_capacity(items.len());
    for (item, meta) in items.iter().zip(resolved) {
        let limit = match meta.run_limit_id {
            None => {
                routes.insert(meta.route_id);
                SendLimitDisposition::Unlimited
            }
            Some(run_limit_id) => SendLimitDisposition::ArrivesWhenDue {
                run_limit_id,
                arrives_at: meta.due_at,
            },
        };
        outcomes.push(SendItemOutcome::Sent {
            task_run_id: item.task_run_id,
            due_at: meta.due_at,
            deadline: meta.deadline,
            route_id: meta.route_id,
            limit,
        });
    }
    (outcomes, routes.into_iter().collect())
}

/// Checks the facts of a call that the inline path relies on.
fn check_inline_items(items: &[PreparedTaskSend]) -> Result<(), SendTaskError> {
    if items.is_empty() {
        return Err(SendValidationError::BatchEmpty.into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }
    Ok(())
}

/// Writes `items` inline on the caller's transaction.
///
/// Every item is unkeyed: a keyed item is held, not written inline, and
/// arrives here as a contract breach ([`OutboxError::MalformedPayload`]).
/// `lineage` is the rerun that the single item is, or `None` for plain sends.
/// Nothing is committed: the caller owns the commit and the rollback. After a
/// failure the caller's transaction may hold part of the writes; the
/// caller rolls it back.
///
/// The written batch comes with what the caller's transaction owes at its
/// commit: the doorbells of the routes that it wrote claimable entries to, and
/// the notice of its limited runs that are due at once.
///
/// Errors: [`OutboxError::Send`] for a domain or boundary refusal of an item,
/// [`OutboxError::CallerStatement`] for a statement that the caller's driver
/// failed.
pub(crate) async fn apply_send_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedTaskSend],
    lineage: Option<RerunLineage>,
    mode: SendMode,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<AppliedSendBatch>, CallerCallError> {
    check_inline_items(items)?;
    if items.iter().any(|item| item.once.is_some()) {
        return Err(OutboxError::MalformedPayload {
            reason: "a keyed send is held, never written inline",
        }
        .into());
    }
    let (db_now, limit) = read_clock(run).await?;
    let timings = resolve_item_timings(items, mode, db_now, stored_limit_of(limit)?)?;
    let classes = load_classes(run, items).await?;
    let requests = period_requests(items, &classes.kinds)?;
    refuse_unopened_classes(items, &classes.unopened)?;
    admit_period_ranges(run, items, requests).await?;
    let task_map = load_task_map(run, items).await?;
    let queue_map = load_queue_map(run, items).await?;
    let (prelim, pairs) = bind_registrations(items, &task_map, &queue_map)?;
    let route_map = load_route_map(run, &pairs).await?;
    let resolved = bind_routes(items, timings, prelim, &route_map)?;
    let durable_sender = origin.durable_send_lineage();
    let origin_code = match (lineage, durable_sender) {
        (Some(_), _) => ORIGIN_RERUN,
        (None, Some(_)) => ORIGIN_SENT_BY_RUN,
        (None, None) => ORIGIN_SEND,
    };
    insert_rows(
        run,
        InsertColumns::of(items, &resolved),
        origin_code,
        lineage,
        durable_sender,
        db_now.transaction_start,
    )
    .await?;
    let (outcomes, notice_routes) = outcomes_of(items, &resolved);
    let limited = resolved.iter().filter(|meta| meta.run_limit_id.is_some());
    let arrivals = RunsToArrive::by(db_now.transaction_start, limited.map(|meta| meta.due_at));
    let owed = owe_notices(run, &notice_routes, arrivals).await?;
    Ok(CallerCommit::new(
        AppliedSendBatch {
            answer: SendTaskBatchAnswer { items: outcomes },
            all_replayed: false,
            notice_routes,
            state7_drained: 0,
        },
        owed,
    ))
}
