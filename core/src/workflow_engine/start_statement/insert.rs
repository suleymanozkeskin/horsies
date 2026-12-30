//! The statement that writes the new runs of a root workflow start.
//!
//! [`insert_statement`] builds the one statement that writes the runs, their
//! feed event and their wake-up entries, as a caller statement: the engine
//! path runs it on its own transaction (through `OwnTransaction`), the inline
//! path of a caller's transaction runs it on the caller's. One build, so the
//! rows are the same on both.
//!
//! A caller statement binds arrays with no `NULL` element. A column that can
//! be `NULL` for one item and not for another travels as an array of
//! placeholders and a mask: bit `n` of the mask of an item is set when the
//! column `n` of the item is `NULL`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::resolve::{PreparedInsertRow, ResolvedWorkflowItem};
use super::{StartLineage, StartWorkflowItemOutcome};
use crate::broker::core_rows::{execute_in, StatementLog};
use crate::broker::doorbells::route_doorbell_channel;
use crate::history::rerun::caller::RunsToArrive;
use crate::history::rerun::{
    CallerColumn, CallerStatement, CallerStatementRefused, CallerType, RowShape, StatementValue,
};
use crate::workflow_engine::start::PreparedWorkflowStart;
use perennial_core_db::db::{
    ParameterType, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::{
    RUN_TO_ARRIVE_NOTICE_PAYLOAD, WAITING_RUNS_NOTICE_CHANNEL,
};

/// Inserts the runs, their wake-up entries and their feed event, in one
/// statement: a caller that drops the call (a timeout) and then commits its
/// transaction stores all of them or none of them, never a run that no worker
/// wakes up. The parameters `$32` to `$44` are the ones of the wake-up entries,
/// and `$45` is the last one of the runs.
static INSERT_RUNS_WAKE_UPS_AND_FEED: TypedStatement = TypedStatement::new(
    "wf_start_insert_runs_wake_ups_and_feed",
    "WITH inserted AS ( \
         INSERT INTO perennial.perennial_workflow_runs ( \
             id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, \
             limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
             started_by_workflow_run_id, fire_command_id, hook_of_workflow_run_id, trace_id, \
             run_trace_id, run_span_id, \
             started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, \
             pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, \
             wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, \
             parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, \
             segment_first_seq, wake_up_worker_id, pending_version_id, run_limit_id, \
             started_by_step_seq, hook_of_step_seq, schedule_name_id, skipped_before, \
             answer_due_at, answer_route_id, answer_limit_kind, answer_limit_wait_seq, \
             answer_limit_arrives_at, state, \
             pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, \
             wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, \
             origin, hook_index, fired_by, ending_task_policy, ending_cause, retention_class_id, input, \
             result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, \
             start_priority \
         ) \
         SELECT \
             u.id, u.id, NULL, u.request_digest, u.key_digest, \
             u.limit_key_digest, u.rerun_of_workflow_run_id, u.rerun_root_workflow_run_id, \
             u.started_by_workflow_run_id, u.fire_command_id, NULL, u.trace_id, \
             COALESCE(NULLIF(u.trace_id, '00000000-0000-0000-0000-000000000000'::uuid), perennial.perennial_mint_trace_id()), perennial.perennial_mint_span_id(), \
             u.started_at, u.due_at, NULL, NULL, u.deadline, NULL, \
             NULL, NULL, NULL, NULL, \
             NULL, NULL, u.workflow_version_id, NULL, \
             NULL, 0, 0, 1, \
             CASE WHEN u.form = 2 THEN 1 ELSE NULL END, \
             CASE WHEN u.form = 2 THEN 0 ELSE NULL END, \
             NULL, NULL, u.run_limit_id, \
             u.started_by_step_seq, NULL, u.schedule_name_id, u.skipped_before, \
             u.answer_due_at, u.answer_route_id, u.answer_limit_kind, \
             CASE WHEN u.answer_limit_kind = 3 THEN u.answer_limit_wait_seq END, \
             CASE WHEN u.answer_limit_kind = 4 THEN u.answer_limit_arrives_at END, \
             1::smallint, \
             NULL, NULL, NULL, u.form, 0::smallint, 1::smallint, \
             0::smallint, 0::smallint, 1::smallint, \
             CASE WHEN u.form = 1 THEN 2::smallint ELSE NULL END, \
             u.origin, NULL, u.fired_by, NULL, NULL, u.retention_class_id, u.input, \
             NULL, u.key_text, NULL, u.trace_carrier, 1, u.start_priority \
         FROM ( \
             SELECT \
             r.id, \
             r.request_digest, \
             CASE WHEN r.nulls & 1 = 0 THEN r.key_digest END AS key_digest, \
             CASE WHEN r.nulls & 2 = 0 THEN r.limit_key_digest END AS limit_key_digest, \
             CASE WHEN r.nulls & 4 = 0 THEN r.trace_id END AS trace_id, \
             r.started_at, \
             r.due_at, \
             CASE WHEN r.nulls & 8 = 0 THEN r.deadline END AS deadline, \
             r.workflow_version_id, \
             CASE WHEN r.nulls & 16 = 0 THEN r.run_limit_id END AS run_limit_id, \
             r.form, \
             r.retention_class_id, \
             r.input, \
             CASE WHEN r.nulls & 32 = 0 THEN r.key_text END AS key_text, \
             CASE WHEN r.nulls & 64 = 0 THEN r.trace_carrier END AS trace_carrier, \
             r.origin, \
             CASE WHEN r.nulls & 128 = 0 THEN r.started_by_workflow_run_id END AS started_by_workflow_run_id, \
             CASE WHEN r.nulls & 256 = 0 THEN r.started_by_step_seq END AS started_by_step_seq, \
             CASE WHEN r.nulls & 512 = 0 THEN r.rerun_of_workflow_run_id END AS rerun_of_workflow_run_id, \
             CASE WHEN r.nulls & 1024 = 0 THEN r.rerun_root_workflow_run_id END AS rerun_root_workflow_run_id, \
             CASE WHEN r.nulls & 2048 = 0 THEN r.schedule_name_id END AS schedule_name_id, \
             CASE WHEN r.nulls & 4096 = 0 THEN r.fired_by END AS fired_by, \
             CASE WHEN r.nulls & 8192 = 0 THEN r.fire_command_id END AS fire_command_id, \
             CASE WHEN r.nulls & 16384 = 0 THEN r.skipped_before END AS skipped_before, \
             r.answer_due_at, r.answer_route_id, r.answer_limit_kind, \
             r.answer_limit_wait_seq, r.answer_limit_arrives_at, \
             CASE WHEN r.nulls & 32768 = 0 THEN r.start_priority END AS start_priority \
             FROM unnest( \
                 $1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::uuid[], \
                 $6::timestamptz[], $7::timestamptz[], $8::timestamptz[], \
                 $9::integer[], $10::integer[], $11::smallint[], $12::smallint[], \
                 $13::bytea[], $14::bytea[], $15::text[], \
                 $16::smallint[], $17::uuid[], $18::integer[], $19::uuid[], $20::uuid[], \
                 $21::integer[], $22::smallint[], $23::uuid[], $24::integer[], $26::integer[], \
                 $27::timestamptz[], $28::integer[], $29::smallint[], $30::bigint[], $31::timestamptz[], \
                 $45::smallint[] \
             ) AS r( \
                 id, request_digest, key_digest, limit_key_digest, trace_id, \
                 started_at, due_at, deadline, \
                 workflow_version_id, run_limit_id, form, retention_class_id, \
                 input, key_text, trace_carrier, \
                 origin, started_by_workflow_run_id, started_by_step_seq, \
                 rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
                 schedule_name_id, fired_by, fire_command_id, skipped_before, nulls, \
                 answer_due_at, answer_route_id, answer_limit_kind, \
                 answer_limit_wait_seq, answer_limit_arrives_at, start_priority \
             ) \
         ) AS u \
         ORDER BY u.id \
         RETURNING id, origin, form, workflow_version_id, started_at, rerun_of_workflow_run_id, \
                   started_by_workflow_run_id, started_by_step_seq, schedule_name_id \
     ), queued AS ( \
         INSERT INTO perennial.perennial_wake_up_queue ( \
             workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
             parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
             worker_id, run_limit_id, priority, state, retention_class_id, \
             queue_stripe, cluster_stripe \
         ) \
         SELECT \
             u.workflow_run_id, u.limit_key_digest, u.due_at, u.arrives_at, NULL, \
             u.parked_at, NULL, u.limit_wait_seq, u.deadline, u.route_id, \
             NULL, u.run_limit_id, u.priority, u.state, u.retention_class_id, \
             NULL, NULL \
         FROM ( \
             SELECT \
                 r.workflow_run_id, \
                 CASE WHEN r.nulls & 1 = 0 THEN r.limit_key_digest END AS limit_key_digest, \
                 r.due_at, \
                 CASE WHEN r.nulls & 2 = 0 THEN r.arrives_at END AS arrives_at, \
                 CASE WHEN r.nulls & 4 = 0 THEN r.parked_at END AS parked_at, \
                 CASE WHEN r.nulls & 8 = 0 THEN r.limit_wait_seq END AS limit_wait_seq, \
                 CASE WHEN r.nulls & 16 = 0 THEN r.deadline END AS deadline, \
                 r.route_id, \
                 CASE WHEN r.nulls & 32 = 0 THEN r.run_limit_id END AS run_limit_id, \
                 r.priority, r.state, r.retention_class_id \
             FROM unnest( \
                 $32::uuid[], $33::uuid[], $34::timestamptz[], $35::timestamptz[], \
                 $36::timestamptz[], $37::bigint[], $38::timestamptz[], $39::integer[], \
                 $40::integer[], $41::smallint[], $42::smallint[], $43::smallint[], \
                 $44::integer[] \
             ) AS r( \
                 workflow_run_id, limit_key_digest, due_at, arrives_at, \
                 parked_at, limit_wait_seq, deadline, route_id, \
                 run_limit_id, priority, state, retention_class_id, nulls \
             ) \
         ) AS u \
         ORDER BY u.workflow_run_id \
     ) \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('perennial.perennial_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             perennial.perennial_feed_event( \
                 4::smallint, \
                 i.id, \
                 coalesce(i.rerun_of_workflow_run_id, i.started_by_workflow_run_id), \
                 i.origin, \
                 i.form, \
                 i.workflow_version_id::bigint, \
                 i.started_at, \
                 CASE i.origin \
                     WHEN 2 THEN int4send(i.schedule_name_id) || timestamptz_send($25::timestamptz) \
                     WHEN 5 THEN int4send(i.started_by_step_seq) \
                 END, \
                 NULL::text \
             ), \
             ''::bytea ORDER BY i.id \
         ) \
     FROM inserted i \
     HAVING count(*) > 0",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::ByteaArray,
        ParameterType::ByteaArray,
        ParameterType::TextArray,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Timestamptz,
        ParameterType::Int4Array,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int8Array,
        ParameterType::TimestamptzArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int8Array,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
    ],
);

/// Owes the notice with the channel `$1[i]` and the payload `$2[i]` for each
/// `i`, in this order, and counts them.
pub(crate) static OWE_START_NOTICES: TypedStatement = TypedStatement::new(
    "wf_start_owe_notices",
    "WITH owed AS MATERIALIZED ( \
         SELECT perennial.perennial_owe_notice(n.channel, n.payload) \
         FROM ( \
             SELECT u.channel, u.payload \
             FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS u(channel, payload, place) \
             ORDER BY u.place \
         ) n \
     ) \
     SELECT count(*)::bigint AS owed, \
            pg_current_xact_id()::text::bigint AS caller_transaction \
     FROM owed",
    &[ParameterType::TextArray, ParameterType::TextArray],
);

/// The payload of the doorbell that a start owes on each route.
pub(super) const START_DOORBELL_PAYLOAD: &str = "start";

/// The result columns of [`OWE_START_NOTICES`]: the notices that the statement
/// owed, and the id of the caller's transaction that owes them (it wrote the
/// runs, so it has one).
static OWED_COLUMNS: [CallerColumn; 2] = [
    CallerColumn {
        name: "owed",
        value_type: CallerType::Int8,
    },
    CallerColumn {
        name: "caller_transaction",
        value_type: CallerType::Int8,
    },
];

/// The result columns of a statement that gives no row.
const NO_COLUMNS: &[CallerColumn] = &[];

/// One new run, with its `NULL`able columns as options, borrowing payload, key
/// text, and trace carrier directly from the prepared item.
struct RunRow<'a> {
    id: Uuid,
    request_digest: Uuid,
    key_digest: Option<Uuid>,
    limit_key_digest: Option<Uuid>,
    trace_id: Option<Uuid>,
    started_at: DateTime<Utc>,
    due_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
    workflow_version_id: i32,
    run_limit_id: Option<i32>,
    form: i16,
    retention_class_id: i16,
    input: &'a [u8],
    key_text: Option<&'a [u8]>,
    trace_carrier: Option<&'a str>,
    origin: i16,
    started_by_run: Option<Uuid>,
    started_by_step: Option<i32>,
    rerun_of: Option<Uuid>,
    rerun_root: Option<Uuid>,
    schedule_name_id: Option<i32>,
    fired_by: Option<i16>,
    fire_command_id: Option<Uuid>,
    skipped_before: Option<i32>,
    start_priority: Option<i16>,
    answer_due_at: DateTime<Utc>,
    answer_route_id: i32,
    answer_limit_kind: i16,
    answer_limit_wait_seq: i64,
    answer_limit_arrives_at: DateTime<Utc>,
}

impl RunRow<'_> {
    /// The mask of the `NULL` columns: bit `n` for the column with the number
    /// `n` in the statement text.
    fn null_mask(&self) -> i32 {
        let nulls = [
            self.key_digest.is_none(),
            self.limit_key_digest.is_none(),
            self.trace_id.is_none(),
            self.deadline.is_none(),
            self.run_limit_id.is_none(),
            self.key_text.is_none(),
            self.trace_carrier.is_none(),
            self.started_by_run.is_none(),
            self.started_by_step.is_none(),
            self.rerun_of.is_none(),
            self.rerun_root.is_none(),
            self.schedule_name_id.is_none(),
            self.fired_by.is_none(),
            self.fire_command_id.is_none(),
            self.skipped_before.is_none(),
            self.start_priority.is_none(),
        ];
        nulls
            .iter()
            .enumerate()
            .filter(|(_, is_null)| **is_null)
            .fold(0_i32, |mask, (bit, _)| mask | (1_i32 << bit))
    }
}

fn run_row<'a>(
    item: &'a PreparedWorkflowStart,
    meta: &ResolvedWorkflowItem,
    row: &PreparedInsertRow,
    lineage: StartLineage,
) -> RunRow<'a> {
    let (origin, started_by_run, started_by_step) = lineage.columns();
    let (rerun_of, rerun_root) = lineage.rerun_columns();
    let (schedule_name_id, fired_by, fire_command_id, skipped_before) = lineage.fire_columns();
    let (answer_limit_kind, answer_limit_wait_seq, answer_limit_arrives_at) = match row.disposition
    {
        super::StartLimitDisposition::Unlimited => (1_i16, 0_i64, DateTime::<Utc>::UNIX_EPOCH),
        super::StartLimitDisposition::HoldsPlace { .. } => {
            (2_i16, 0_i64, DateTime::<Utc>::UNIX_EPOCH)
        }
        super::StartLimitDisposition::WaitingForPlace { wait_seq, .. } => {
            (3_i16, wait_seq, DateTime::<Utc>::UNIX_EPOCH)
        }
        super::StartLimitDisposition::ArrivesWhenDue { arrives_at, .. } => {
            (4_i16, 0_i64, arrives_at)
        }
    };
    RunRow {
        id: item.workflow_run_id,
        request_digest: item.request_digest,
        key_digest: item.once.as_ref().map(|key| key.key_digest),
        limit_key_digest: meta.limit_key_digest,
        trace_id: item.trace.as_ref().map(|trace| trace.trace_id),
        started_at: meta.started_at,
        due_at: meta.due_at,
        deadline: meta.deadline,
        workflow_version_id: meta.workflow_version_id,
        run_limit_id: meta.run_limit_id,
        form: meta.form.as_i16(),
        retention_class_id: item.retention_class_id,
        input: item.encoded_input.as_slice(),
        key_text: item
            .once
            .as_ref()
            .map(|key| key.encoded_key_text.as_slice()),
        trace_carrier: item
            .trace
            .as_ref()
            .map(|trace| trace.trace_carrier.as_str()),
        origin,
        started_by_run,
        started_by_step,
        rerun_of,
        rerun_root,
        schedule_name_id,
        fired_by,
        fire_command_id,
        skipped_before,
        start_priority: item.priority_override,
        answer_due_at: row.entry_due_at,
        answer_route_id: meta.route_id,
        answer_limit_kind,
        answer_limit_wait_seq,
        answer_limit_arrives_at,
    }
}

/// The first parameter values of [`INSERT_RUNS_WAKE_UPS_AND_FEED`], the ones of
/// the runs, in the order of its text: 24 arrays, the fire time, the null mask,
/// the first-answer arrays.
fn run_values(rows: &[RunRow<'_>], fire_time: Option<DateTime<Utc>>) -> Vec<StatementValue> {
    let nil = Uuid::nil();
    let epoch = DateTime::<Utc>::UNIX_EPOCH;
    let uuids = |column: fn(&RunRow<'_>) -> Option<Uuid>| {
        StatementValue::UuidArray(rows.iter().map(|row| column(row).unwrap_or(nil)).collect())
    };
    let times = |column: fn(&RunRow<'_>) -> DateTime<Utc>| {
        StatementValue::TimestamptzArray(rows.iter().map(column).collect())
    };
    let mut values = vec![
        StatementValue::UuidArray(rows.iter().map(|row| row.id).collect()),
        StatementValue::UuidArray(rows.iter().map(|row| row.request_digest).collect()),
        uuids(|row| row.key_digest),
        uuids(|row| row.limit_key_digest),
        uuids(|row| row.trace_id),
        times(|row| row.started_at),
        times(|row| row.due_at),
        StatementValue::TimestamptzArray(
            rows.iter()
                .map(|row| row.deadline.unwrap_or(epoch))
                .collect(),
        ),
        StatementValue::Int4Array(rows.iter().map(|row| row.workflow_version_id).collect()),
        StatementValue::Int4Array(
            rows.iter()
                .map(|row| row.run_limit_id.unwrap_or(0))
                .collect(),
        ),
        StatementValue::Int2Array(rows.iter().map(|row| row.form).collect()),
        StatementValue::Int2Array(rows.iter().map(|row| row.retention_class_id).collect()),
        StatementValue::ByteaArray(rows.iter().map(|row| row.input.to_vec()).collect()),
        StatementValue::ByteaArray(
            rows.iter()
                .map(|row| row.key_text.map_or_else(Vec::new, <[u8]>::to_vec))
                .collect(),
        ),
        StatementValue::TextArray(
            rows.iter()
                .map(|row| row.trace_carrier.map_or_else(String::new, str::to_owned))
                .collect(),
        ),
        StatementValue::Int2Array(rows.iter().map(|row| row.origin).collect()),
        uuids(|row| row.started_by_run),
        StatementValue::Int4Array(
            rows.iter()
                .map(|row| row.started_by_step.unwrap_or(0))
                .collect(),
        ),
        uuids(|row| row.rerun_of),
        uuids(|row| row.rerun_root),
        StatementValue::Int4Array(
            rows.iter()
                .map(|row| row.schedule_name_id.unwrap_or(0))
                .collect(),
        ),
        StatementValue::Int2Array(rows.iter().map(|row| row.fired_by.unwrap_or(0)).collect()),
        uuids(|row| row.fire_command_id),
        StatementValue::Int4Array(
            rows.iter()
                .map(|row| row.skipped_before.unwrap_or(0))
                .collect(),
        ),
        match fire_time {
            Some(time) => StatementValue::Timestamptz(time),
            None => StatementValue::Null(CallerType::Timestamptz),
        },
        StatementValue::Int4Array(rows.iter().map(RunRow::null_mask).collect()),
    ];
    values.extend(answer_values(rows));
    values
}

/// The first-answer column arrays of the run rows, in statement order.
fn answer_values(rows: &[RunRow<'_>]) -> [StatementValue; 5] {
    [
        StatementValue::TimestamptzArray(rows.iter().map(|row| row.answer_due_at).collect()),
        StatementValue::Int4Array(rows.iter().map(|row| row.answer_route_id).collect()),
        StatementValue::Int2Array(rows.iter().map(|row| row.answer_limit_kind).collect()),
        StatementValue::Int8Array(rows.iter().map(|row| row.answer_limit_wait_seq).collect()),
        StatementValue::TimestamptzArray(
            rows.iter().map(|row| row.answer_limit_arrives_at).collect(),
        ),
    ]
}

/// The null mask of one wake-up queue row: a set bit says that the column of
/// that bit is NULL (see [`wake_up_values`]).
fn wake_up_null_mask(row: &PreparedInsertRow, meta: &ResolvedWorkflowItem) -> i32 {
    let nulls = [
        meta.limit_key_digest.is_none(),
        row.arrives_at.is_none(),
        row.parked_at.is_none(),
        row.limit_wait_seq.is_none(),
        row.entry_deadline.is_none(),
        meta.run_limit_id.is_none(),
    ];
    nulls
        .iter()
        .enumerate()
        .filter(|(_, is_null)| **is_null)
        .fold(0_i32, |mask, (bit, _)| mask | (1_i32 << bit))
}

/// The last parameter values of [`INSERT_RUNS_WAKE_UPS_AND_FEED`], the ones of
/// the wake-up entries: 12 arrays and the null mask (bit 0 the limit key, 1 the
/// arrival, 2 the parking, 3 the wait sequence, 4 the deadline, 5 the run
/// limit).
fn wake_up_values(
    items: &[PreparedWorkflowStart],
    resolved: &[ResolvedWorkflowItem],
    rows: &[PreparedInsertRow],
) -> Vec<StatementValue> {
    let nil = Uuid::nil();
    let epoch = DateTime::<Utc>::UNIX_EPOCH;
    let metas: Vec<&ResolvedWorkflowItem> =
        rows.iter().map(|row| &resolved[row.item_index]).collect();
    let masks: Vec<i32> = rows
        .iter()
        .zip(&metas)
        .map(|(row, meta)| wake_up_null_mask(row, meta))
        .collect();
    vec![
        StatementValue::UuidArray(
            rows.iter()
                .map(|row| items[row.item_index].workflow_run_id)
                .collect(),
        ),
        StatementValue::UuidArray(
            metas
                .iter()
                .map(|meta| meta.limit_key_digest.unwrap_or(nil))
                .collect(),
        ),
        StatementValue::TimestamptzArray(rows.iter().map(|row| row.entry_due_at).collect()),
        StatementValue::TimestamptzArray(
            rows.iter()
                .map(|row| row.arrives_at.unwrap_or(epoch))
                .collect(),
        ),
        StatementValue::TimestamptzArray(
            rows.iter()
                .map(|row| row.parked_at.unwrap_or(epoch))
                .collect(),
        ),
        StatementValue::Int8Array(
            rows.iter()
                .map(|row| row.limit_wait_seq.unwrap_or(0))
                .collect(),
        ),
        StatementValue::TimestamptzArray(
            rows.iter()
                .map(|row| row.entry_deadline.unwrap_or(epoch))
                .collect(),
        ),
        StatementValue::Int4Array(metas.iter().map(|meta| meta.route_id).collect()),
        StatementValue::Int4Array(
            metas
                .iter()
                .map(|meta| meta.run_limit_id.unwrap_or(0))
                .collect(),
        ),
        StatementValue::Int2Array(metas.iter().map(|meta| meta.priority).collect()),
        StatementValue::Int2Array(rows.iter().map(|row| row.state).collect()),
        StatementValue::Int2Array(
            rows.iter()
                .map(|row| items[row.item_index].retention_class_id)
                .collect(),
        ),
        StatementValue::Int4Array(masks),
    ]
}

/// The answer of each item that the rows start.
pub(super) fn started_of(
    resolved: &[ResolvedWorkflowItem],
    rows: &[PreparedInsertRow],
    items: &[PreparedWorkflowStart],
) -> HashMap<usize, StartWorkflowItemOutcome> {
    rows.iter()
        .map(|row| {
            let meta = &resolved[row.item_index];
            let outcome = StartWorkflowItemOutcome::Started {
                workflow_run_id: items[row.item_index].workflow_run_id,
                workflow_version_id: meta.workflow_version_id,
                version: meta.version,
                form: meta.form,
                due_at: row.entry_due_at,
                deadline: meta.deadline,
                route_id: meta.route_id,
                limit: row.disposition,
            };
            (row.item_index, outcome)
        })
        .collect()
}

/// The write statement of the items that `rows` start. `lineage` names who
/// starts them.
///
/// Errors: [`CallerStatementRefused`] when a value does not fit the
/// declaration of the statement (a defect of this module).
pub(super) fn insert_statement(
    items: &[PreparedWorkflowStart],
    resolved: &[ResolvedWorkflowItem],
    rows: &[PreparedInsertRow],
    lineage: StartLineage,
) -> Result<CallerStatement, CallerStatementRefused> {
    let run_rows: Vec<RunRow<'_>> = rows
        .iter()
        .map(|row| {
            run_row(
                &items[row.item_index],
                &resolved[row.item_index],
                row,
                lineage,
            )
        })
        .collect();
    let mut values = run_values(&run_rows, lineage.fire_time());
    values.extend(wake_up_values(items, resolved, rows));
    values.push(StatementValue::Int2Array(
        run_rows
            .iter()
            .map(|row| row.start_priority.unwrap_or(0))
            .collect(),
    ));
    CallerStatement::with_shape(
        &INSERT_RUNS_WAKE_UPS_AND_FEED,
        values,
        NO_COLUMNS,
        RowShape::NoRows,
    )
}

/// Borrowed lineage and answer arrays of [`EngineInsertColumns`].
struct EngineLineageColumns {
    origins: Vec<i16>,
    started_by_runs: Vec<Uuid>,
    started_by_steps: Vec<i32>,
    rerun_ofs: Vec<Uuid>,
    rerun_roots: Vec<Uuid>,
    schedule_name_ids: Vec<i32>,
    fired_bys: Vec<i16>,
    fire_command_ids: Vec<Uuid>,
    skipped_befores: Vec<i32>,
    fire_time: Option<DateTime<Utc>>,
    run_null_masks: Vec<i32>,
    answer_due_ats: Vec<DateTime<Utc>>,
    answer_route_ids: Vec<i32>,
    answer_limit_kinds: Vec<i16>,
    answer_limit_wait_seqs: Vec<i64>,
    answer_limit_arrives_ats: Vec<DateTime<Utc>>,
    start_priorities: Vec<i16>,
}

impl EngineLineageColumns {
    fn of(run_rows: &[RunRow<'_>], fire_time: Option<DateTime<Utc>>) -> Self {
        let nil = Uuid::nil();
        Self {
            origins: run_rows.iter().map(|r| r.origin).collect(),
            started_by_runs: run_rows
                .iter()
                .map(|r| r.started_by_run.unwrap_or(nil))
                .collect(),
            started_by_steps: run_rows
                .iter()
                .map(|r| r.started_by_step.unwrap_or(0))
                .collect(),
            rerun_ofs: run_rows.iter().map(|r| r.rerun_of.unwrap_or(nil)).collect(),
            rerun_roots: run_rows
                .iter()
                .map(|r| r.rerun_root.unwrap_or(nil))
                .collect(),
            schedule_name_ids: run_rows
                .iter()
                .map(|r| r.schedule_name_id.unwrap_or(0))
                .collect(),
            fired_bys: run_rows.iter().map(|r| r.fired_by.unwrap_or(0)).collect(),
            fire_command_ids: run_rows
                .iter()
                .map(|r| r.fire_command_id.unwrap_or(nil))
                .collect(),
            skipped_befores: run_rows
                .iter()
                .map(|r| r.skipped_before.unwrap_or(0))
                .collect(),
            fire_time,
            run_null_masks: run_rows.iter().map(RunRow::null_mask).collect(),
            answer_due_ats: run_rows.iter().map(|r| r.answer_due_at).collect(),
            answer_route_ids: run_rows.iter().map(|r| r.answer_route_id).collect(),
            answer_limit_kinds: run_rows.iter().map(|r| r.answer_limit_kind).collect(),
            answer_limit_wait_seqs: run_rows.iter().map(|r| r.answer_limit_wait_seq).collect(),
            answer_limit_arrives_ats: run_rows.iter().map(|r| r.answer_limit_arrives_at).collect(),
            start_priorities: run_rows
                .iter()
                .map(|r| r.start_priority.unwrap_or(0))
                .collect(),
        }
    }
}

/// Wake-up-only arrays of [`EngineInsertColumns`]; the six columns shared with
/// `perennial_workflow_runs` are bound from [`EngineInsertColumns`] directly.
struct EngineWakeUpColumns {
    arrives_ats: Vec<DateTime<Utc>>,
    parked_ats: Vec<DateTime<Utc>>,
    limit_wait_seqs: Vec<i64>,
    deadlines: Vec<DateTime<Utc>>,
    priorities: Vec<i16>,
    states: Vec<i16>,
    null_masks: Vec<i32>,
}

impl EngineWakeUpColumns {
    fn of(resolved: &[ResolvedWorkflowItem], rows: &[PreparedInsertRow]) -> Self {
        let epoch = DateTime::<Utc>::UNIX_EPOCH;
        Self {
            arrives_ats: rows.iter().map(|r| r.arrives_at.unwrap_or(epoch)).collect(),
            parked_ats: rows.iter().map(|r| r.parked_at.unwrap_or(epoch)).collect(),
            limit_wait_seqs: rows.iter().map(|r| r.limit_wait_seq.unwrap_or(0)).collect(),
            deadlines: rows
                .iter()
                .map(|r| r.entry_deadline.unwrap_or(epoch))
                .collect(),
            priorities: rows
                .iter()
                .map(|r| resolved[r.item_index].priority)
                .collect(),
            states: rows.iter().map(|r| r.state).collect(),
            null_masks: rows
                .iter()
                .map(|r| wake_up_null_mask(r, &resolved[r.item_index]))
                .collect(),
        }
    }
}

/// Borrowed parameter arrays for [`INSERT_RUNS_WAKE_UPS_AND_FEED`] on the
/// engine's own transaction: zero byte copies of `input`, `key_text`, and
/// `trace_carrier`, and the six columns shared with `perennial_wake_up_queue`
/// are bound by reference.
struct EngineInsertColumns<'a> {
    ids: Vec<Uuid>,
    request_digests: Vec<Uuid>,
    key_digests: Vec<Uuid>,
    limit_key_digests: Vec<Uuid>,
    trace_ids: Vec<Uuid>,
    started_ats: Vec<DateTime<Utc>>,
    due_ats: Vec<DateTime<Utc>>,
    deadlines: Vec<DateTime<Utc>>,
    workflow_version_ids: Vec<i32>,
    run_limit_ids: Vec<i32>,
    forms: Vec<i16>,
    retention_class_ids: Vec<i16>,
    inputs: Vec<&'a [u8]>,
    key_texts: Vec<&'a [u8]>,
    trace_carriers: Vec<&'a str>,
    lineage: EngineLineageColumns,
    wake_ups: EngineWakeUpColumns,
}

impl<'a> EngineInsertColumns<'a> {
    fn of(
        items: &'a [PreparedWorkflowStart],
        resolved: &[ResolvedWorkflowItem],
        rows: &[PreparedInsertRow],
        lineage: StartLineage,
    ) -> Self {
        let nil = Uuid::nil();
        let epoch = DateTime::<Utc>::UNIX_EPOCH;
        let run_rows: Vec<RunRow<'a>> = rows
            .iter()
            .map(|row| {
                run_row(
                    &items[row.item_index],
                    &resolved[row.item_index],
                    row,
                    lineage,
                )
            })
            .collect();
        Self {
            ids: run_rows.iter().map(|r| r.id).collect(),
            request_digests: run_rows.iter().map(|r| r.request_digest).collect(),
            key_digests: run_rows
                .iter()
                .map(|r| r.key_digest.unwrap_or(nil))
                .collect(),
            limit_key_digests: run_rows
                .iter()
                .map(|r| r.limit_key_digest.unwrap_or(nil))
                .collect(),
            trace_ids: run_rows.iter().map(|r| r.trace_id.unwrap_or(nil)).collect(),
            started_ats: run_rows.iter().map(|r| r.started_at).collect(),
            due_ats: run_rows.iter().map(|r| r.due_at).collect(),
            deadlines: run_rows
                .iter()
                .map(|r| r.deadline.unwrap_or(epoch))
                .collect(),
            workflow_version_ids: run_rows.iter().map(|r| r.workflow_version_id).collect(),
            run_limit_ids: run_rows
                .iter()
                .map(|r| r.run_limit_id.unwrap_or(0))
                .collect(),
            forms: run_rows.iter().map(|r| r.form).collect(),
            retention_class_ids: run_rows.iter().map(|r| r.retention_class_id).collect(),
            inputs: run_rows.iter().map(|r| r.input).collect(),
            key_texts: run_rows.iter().map(|r| r.key_text.unwrap_or(&[])).collect(),
            trace_carriers: run_rows
                .iter()
                .map(|r| r.trace_carrier.unwrap_or(""))
                .collect(),
            lineage: EngineLineageColumns::of(&run_rows, lineage.fire_time()),
            wake_ups: EngineWakeUpColumns::of(resolved, rows),
        }
    }

    async fn execute_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        let bound = INSERT_RUNS_WAKE_UPS_AND_FEED
            .bind()
            .value(&self.ids)
            .value(&self.request_digests)
            .value(&self.key_digests)
            .value(&self.limit_key_digests)
            .value(&self.trace_ids)
            .value(&self.started_ats)
            .value(&self.due_ats)
            .value(&self.deadlines)
            .value(&self.workflow_version_ids)
            .value(&self.run_limit_ids)
            .value(&self.forms)
            .value(&self.retention_class_ids)
            .value(&self.inputs)
            .value(&self.key_texts)
            .value(&self.trace_carriers)
            .value(&self.lineage.origins)
            .value(&self.lineage.started_by_runs)
            .value(&self.lineage.started_by_steps)
            .value(&self.lineage.rerun_ofs)
            .value(&self.lineage.rerun_roots)
            .value(&self.lineage.schedule_name_ids)
            .value(&self.lineage.fired_bys)
            .value(&self.lineage.fire_command_ids)
            .value(&self.lineage.skipped_befores)
            .value(&self.lineage.fire_time)
            .value(&self.lineage.run_null_masks)
            .value(&self.lineage.answer_due_ats)
            .value(&self.lineage.answer_route_ids)
            .value(&self.lineage.answer_limit_kinds)
            .value(&self.lineage.answer_limit_wait_seqs)
            .value(&self.lineage.answer_limit_arrives_ats)
            .value(&self.ids)
            .value(&self.limit_key_digests)
            .value(&self.lineage.answer_due_ats)
            .value(&self.wake_ups.arrives_ats)
            .value(&self.wake_ups.parked_ats)
            .value(&self.wake_ups.limit_wait_seqs)
            .value(&self.wake_ups.deadlines)
            .value(&self.lineage.answer_route_ids)
            .value(&self.run_limit_ids)
            .value(&self.wake_ups.priorities)
            .value(&self.wake_ups.states)
            .value(&self.retention_class_ids)
            .value(&self.wake_ups.null_masks)
            .value(&self.lineage.start_priorities)
            .finish();
        execute_in(tx, log, &bound, deadline).await
    }
}

/// Executes [`INSERT_RUNS_WAKE_UPS_AND_FEED`] directly on the engine's
/// transaction without cloning `input`, `key_text`, or `trace_carrier`.
pub(super) async fn execute_insert_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    resolved: &[ResolvedWorkflowItem],
    rows: &[PreparedInsertRow],
    lineage: StartLineage,
    deadline: WorkDeadline,
) -> Result<u64, StatementFailure> {
    let cols = EngineInsertColumns::of(items, resolved, rows, lineage);
    cols.execute_in(tx, log, deadline).await
}

#[cfg(any(test, feature = "test-support"))]
/// The caller statements of the workflow start's rows and notices, for the
/// declared-column check of the test adapter.
pub(crate) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let build = |statement: &TypedStatement, columns: &'static [CallerColumn], shape: RowShape| {
        crate::history::rerun::caller::with_ignored_parameters(statement, columns, shape)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()))
    };
    vec![
        build(&INSERT_RUNS_WAKE_UPS_AND_FEED, NO_COLUMNS, RowShape::NoRows),
        build(&OWE_START_NOTICES, &OWED_COLUMNS, RowShape::One),
    ]
}

/// The notices that a start owes in its transaction.
pub(super) struct StartNotices {
    channels: Vec<String>,
    /// The payload of each channel, in the order of `channels`.
    payloads: Vec<String>,
}

impl StartNotices {
    /// The doorbell of each route in `routes` (a claimable entry was written to
    /// it), in the order of `routes`, then the notice of the arrivals. Pure.
    pub(super) fn of(routes: &[i32], to_arrive: RunsToArrive) -> Self {
        let mut channels: Vec<String> = routes
            .iter()
            .map(|route_id| route_doorbell_channel(*route_id).as_str().to_owned())
            .collect();
        let mut payloads = vec![START_DOORBELL_PAYLOAD.to_owned(); channels.len()];
        match to_arrive {
            RunsToArrive::NoneWaits => {}
            RunsToArrive::SomeWait => {
                channels.push(WAITING_RUNS_NOTICE_CHANNEL.to_owned());
                payloads.push(RUN_TO_ARRIVE_NOTICE_PAYLOAD.to_owned());
            }
        }
        Self { channels, payloads }
    }

    /// Whether the start owes no notice. Pure.
    pub(super) fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }
}

/// The statement that owes `notices`: one row with the count of notices owed.
///
/// Errors: [`CallerStatementRefused`] as [`insert_statement`].
pub(super) fn owe_notices_statement(
    notices: StartNotices,
) -> Result<CallerStatement, CallerStatementRefused> {
    CallerStatement::new(
        &OWE_START_NOTICES,
        vec![
            StatementValue::TextArray(notices.channels),
            StatementValue::TextArray(notices.payloads),
        ],
        &OWED_COLUMNS,
    )
}

#[cfg(test)]
mod borrowed_insert_tests {
    use super::*;
    use crate::workflow_engine::start::{
        prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem, WorkflowStartTrace,
    };
    use perennial_core_model::core::declarations::WorkflowForm;
    use perennial_core_model::core::SendOnce;

    #[test]
    fn engine_insert_columns_borrow_payload_key_and_trace_without_copying() {
        let now = Utc::now();
        let mut items = Vec::with_capacity(10);
        let mut resolved = Vec::with_capacity(10);
        let mut rows = Vec::with_capacity(10);
        for index in 0..10 {
            let mut raw = vec![b'"'];
            raw.resize(64 * 1024 + 1, b'y');
            raw.push(b'"');
            let mut item = WorkflowStartItem::new("wf.borrowed", None, 1, raw);
            item.once = Some(SendOnce::new(format!("wf-key-{index}"), 60).expect("valid key"));
            item.trace = Some(WorkflowStartTrace {
                trace_id: Uuid::new_v4(),
                trace_carrier: format!(r#"{{"traceparent":"00-wf-{index:04}-01"}}"#),
            });
            let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
                .expect("prepared workflow start");
            items.push(prepared);
            let meta = ResolvedWorkflowItem {
                index,
                started_at: now,
                due_at: now,
                is_delayed: false,
                deadline: None,
                workflow_version_id: 10,
                version: 1,
                form: WorkflowForm::DurableFunction,
                priority: 50,
                route_id: 3,
                run_limit_id: None,
                run_limit_name: None,
                limit_key_digest: None,
            };
            rows.push(PreparedInsertRow::unlimited(&meta));
            resolved.push(meta);
        }

        let cols = EngineInsertColumns::of(&items, &resolved, &rows, StartLineage::Caller);
        let stmt = insert_statement(&items, &resolved, &rows, StartLineage::Caller)
            .expect("caller insert statement");
        assert_eq!(cols.inputs.len(), 10);
        assert_eq!(stmt.parameters().len(), 45);
        for (i, item) in items.iter().enumerate() {
            assert_eq!(cols.inputs[i].as_ptr(), item.encoded_input.as_ptr());
            assert_eq!(cols.inputs[i].len(), item.encoded_input.len());
            let expected_key = &item.once.as_ref().expect("start key").encoded_key_text;
            assert_eq!(cols.key_texts[i].as_ptr(), expected_key.as_ptr());
            assert_eq!(cols.key_texts[i].len(), expected_key.len());
            let expected_carrier = &item.trace.as_ref().expect("trace").trace_carrier;
            assert_eq!(cols.trace_carriers[i].as_ptr(), expected_carrier.as_ptr());
            assert_eq!(cols.trace_carriers[i].len(), expected_carrier.len());
        }
    }
}
