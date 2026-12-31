//! Leaf-named task reads, monotonic retention-loss absence classification,
//! attempt history reads, `ValueCodec` decoding with `ValueErased`, and bounded
//! keyset-paginated task run listings.
//!
//! Critical query-plan invariant:
//! - Every by-id query against a partitioned task fact leaf table
//!   (`perennial_task_runs_<leaf>`, `perennial_task_run_ends_<leaf>`,
//!   `perennial_task_run_superseded_attempts_<leaf>`,
//!   `perennial_attempt_drain_releases_<leaf>`) names BOTH primary-key
//!   columns (`(id, retention_class_id)` or `(task_run_id, retention_class_id)`)
//!   so `plan_cache_mode = force_generic_plan` always picks an index scan on an
//!   unanalyzed leaf and never falls back to a sequential scan.
//! - Multi-table by-id reads execute inside one `REPEATABLE READ` snapshot with
//!   savepoint-guarded leaf probes so missing leaves (`42P01`) never abort the
//!   outer snapshot across multiple candidate retention classes.
//! - On miss, `perennial_partition_ranges` is queried in a fresh post-probe
//!   snapshot so any concurrent purge (`purged_at IS NOT NULL`) or drop
//!   (`state IN (3, 4, 5)` / `42P01`) monotonically produces
//!   [`TaskAbsenceReason::RunDroppedByRetention`].

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_in, query_unnamed_in, read_on, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::output_chunks::{
    read_output_chunks, OutputChunkError, ReadOutputChunksRequest, ReadOutputOutcome,
};
use crate::broker::published_values::{
    read_published_value, PublishedValueError, ReadPublishedValueOutcome,
};
use crate::broker::range_absence::{
    absence_after_the_look, absence_in, range_absence_columns, RangeSeen,
};
use crate::broker::schedules::ScheduleFiredBy;
use crate::broker::step_value_home::completed_step_end_without_result;
use crate::broker::value_tree_root::{
    owner_of_task_run, root_of_task_run, task_run_tree_facts_sql, workflow_run_root_sql,
    TaskRunTreeFacts, TASK_RUN_TREE_FACTS_STATEMENT, WORKFLOW_RUN_ROOT_STATEMENT,
};
use crate::feed::decode::end_cause_of;
use crate::feed::event::TaskRunEndCause;
use crate::history::identity::keys::task_key_digest;
use crate::history::identity::uuid7::{is_client_uuid7, is_engine_uuid8, uuid_time_birth_at};
use crate::history::partitions::range_of_id::range_of_id;
use crate::history::reads::detail::place_drain_releases;
use crate::history::reads::{
    DecodedValue, LiveAttemptFacts, PageRequestError, RunKeyText, RunQueue, TaskAbsenceReason,
    TaskAttemptEntryStatus, TaskAttemptsRead, TaskEndRead, TaskInputRead, TaskListCursor,
    TaskListEntry, TaskListPage, TaskListPageRequest, TaskOutputRead, TaskPublishedValueRead,
    TaskReadOutcome, TaskRunAttemptEntry, TaskRunDetail, TaskRunEndRecord, TaskRunLifecycleState,
    TaskRunRecord,
};
use crate::workflow_engine::hooks::end_cause::cancel_cause_of_stopper;
use crate::workflow_engine::hooks::input_text::EndHookInputTextError;
use crate::workflow_engine::hooks::resolve::{resolve_end_hook_input_text_in, StoredHookInput};
use perennial_core_db::db::retention_class_cache::CachedClass;
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, Row, SizedValue, SqlScript,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{
    AttemptEndedBy, ChildProcessExitKind, RunEndKind, SeatEndCode, TaskRunStateCode,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, KEY_TEXT_PLAIN_MAXIMUM, LIVE_SCAN_MAXIMUM,
};
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_model::core::task::{
    AttemptStopCause, DeadlineScope, InvocationKind, TaskRunOrigin,
};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, value_tree_root, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError,
};

static HISTORY_READS_CHECKOUT_TAG: TypedStatement =
    TypedStatement::new("history_reads_checkout", "SELECT 1", &[]);

pub(crate) static PROBE_ATTEMPT_QUEUE_BY_ID: TypedStatement = TypedStatement::new(
    "history_reads_probe_attempt_queue",
    "SELECT \
         q.task_run_id, q.retention_class_id, q.state, q.attempt, q.claims, q.suspect_count, \
         q.due_at, q.arrives_at, q.parked_at, q.claimed_at, q.begun_at, q.lease_until, \
         q.stop_requested_at, q.stop_cause, q.worker_id, q.claim_generation, \
         q.limit_wait_seq, q.run_limit_id, q.deadline, tn.name AS task_name \
     FROM perennial.perennial_attempt_queue q \
     JOIN perennial.perennial_task_names tn ON tn.task_name_id = q.task_name_id \
     WHERE q.task_run_id = $1",
    &[ParameterType::Uuid],
);

static LOAD_FAMILY_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "history_reads_load_family_classes",
    "SELECT retention_class_id, kind, leaf_days \
     FROM perennial.perennial_retention_classes \
     WHERE family = $1 \
       AND ($2::smallint IS NULL OR retention_class_id = $2) \
     ORDER BY kind, retention_class_id",
    &[ParameterType::Int2, ParameterType::Int2],
);

static PROBE_COVERING_RANGES: TypedStatement = TypedStatement::new(
    "history_reads_probe_covering_ranges",
    concat!(
        "SELECT ",
        range_absence_columns!(),
        " \
     FROM perennial.perennial_retention_classes rc JOIN ",
        range_of_id!("rc.retention_class_id", "$3"),
        " \
     WHERE rc.family = $1 \
       AND rc.kind = 1 \
       AND ($2::smallint IS NULL OR rc.retention_class_id = $2) \
     ORDER BY p.retention_class_id ASC"
    ),
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Uuid,
    ],
);

/// The columns of a list row for the task run `t`, and the joins that give them.
macro_rules! listed_run_columns {
    () => {
        "t.id, t.retention_class_id, t.task_name_id, tn.name AS task_name, \
         t.origin, t.priority, t.max_attempts, t.sent_at, t.due_at, t.deadline, \
         t.rerun_of_task_run_id, t.rerun_root_task_run_id, t.invocation, \
         qu.name AS queue_name, \
         coalesce(q.attempt, e.final_attempt) AS attempt, \
         coalesce(q.worker_id, e.worker_id) AS worker_id, \
         coalesce(q.claimed_at, e.claimed_at) AS claimed_at, \
         coalesce(q.begun_at, e.began_at) AS began_at, \
         ec.code AS error_code, \
         q.state AS live_state, \
         e.outcome AS end_outcome, \
         e.ended_at AS ended_at"
    };
}
macro_rules! listed_run_joins {
    () => {
        "JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
     LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
     LEFT JOIN perennial.perennial_task_run_ends e \
       ON e.task_run_id = t.id \
      AND e.retention_class_id = t.retention_class_id \
     LEFT JOIN perennial.perennial_claim_routes cr ON cr.route_id = t.route_id \
     LEFT JOIN perennial.perennial_queues qu ON qu.queue_id = cr.queue_id \
     LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id"
    };
}

/// The task runs with no filter, newest first. `$1` and `$2` the run and the class below
/// which the page starts, `$3` rows. The start is always given, because a generic plan takes
/// no index range from a parameter that can be NULL.
static LIST_TASK_RUNS_ALL: TypedStatement = TypedStatement::new(
    "history_reads_list_task_runs_all",
    concat!(
        "SELECT ",
        listed_run_columns!(),
        " FROM perennial.perennial_task_runs t ",
        listed_run_joins!(),
        " WHERE (t.id, t.retention_class_id) < ($1::uuid, $2::smallint) \
          ORDER BY t.id DESC, t.retention_class_id DESC \
          LIMIT $3::bigint"
    ),
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

/// The task runs that a filter takes, newest first. `$1` name, `$2` class, `$3` origin (NULL:
/// every one), `$4` and `$5` the start as in [`LIST_TASK_RUNS_ALL`], `$6` rows, `$7` the most
/// runs that the page looks at. No index holds the runs of one task, so without `$7` the list
/// of a rare name reads the whole history.
///
/// `scan_end_id` and `scan_end_class` are the last run of that range, or NULL when the
/// history ends before it. They are in every row, and a page with no run has one row with
/// `id` NULL, so one snapshot gives the page and the place where the next one starts.
static LIST_TASK_RUNS_FILTERED: TypedStatement = TypedStatement::new(
    "history_reads_list_task_runs_filtered",
    concat!(
        "WITH scan_end AS MATERIALIZED ( \
             SELECT r.id AS scan_end_id, r.retention_class_id AS scan_end_class \
             FROM perennial.perennial_task_runs r \
             WHERE (r.id, r.retention_class_id) < ($4::uuid, $5::smallint) \
             ORDER BY r.id DESC, r.retention_class_id DESC \
             OFFSET $7::bigint - 1 LIMIT 1 \
         ), page AS ( \
             SELECT ",
        listed_run_columns!(),
        " FROM ( \
                 SELECT r.* FROM perennial.perennial_task_runs r \
                 WHERE (r.id, r.retention_class_id) < ($4::uuid, $5::smallint) \
                 ORDER BY r.id DESC, r.retention_class_id DESC \
                 LIMIT $7::bigint \
             ) t ",
        listed_run_joins!(),
        " WHERE ($1::text IS NULL OR tn.name = $1) \
               AND ($2::smallint IS NULL OR t.retention_class_id = $2) \
               AND ($3::smallint IS NULL OR t.origin = $3) \
             ORDER BY t.id DESC, t.retention_class_id DESC \
             LIMIT $6::bigint \
         ) \
         SELECT scan_end.scan_end_id, scan_end.scan_end_class, page.* \
         FROM (VALUES (1)) AS always(one) \
         LEFT JOIN scan_end ON true \
         LEFT JOIN page ON true \
         ORDER BY page.id DESC, page.retention_class_id DESC"
    ),
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// The task runs with an open entry, newest first. Parameters, order and the two `scan_end`
/// columns as in [`LIST_TASK_RUNS_FILTERED`]; `$7` is the most open entries that the page
/// looks at.
static LIST_TASK_RUNS_LIVE_ONLY: TypedStatement = TypedStatement::new(
    "history_reads_list_task_runs_live_only",
    "WITH scan_end AS MATERIALIZED ( \
         SELECT o.task_run_id AS scan_end_id, o.retention_class_id AS scan_end_class \
         FROM perennial.perennial_attempt_queue o \
         WHERE (o.task_run_id, o.retention_class_id) < ($4::uuid, $5::smallint) \
         ORDER BY o.task_run_id DESC, o.retention_class_id DESC \
         OFFSET $7::bigint - 1 LIMIT 1 \
     ), page AS ( \
         SELECT \
             t.id, t.retention_class_id, t.task_name_id, tn.name AS task_name, \
             t.origin, t.priority, t.max_attempts, t.sent_at, t.due_at, t.deadline, \
             t.rerun_of_task_run_id, t.rerun_root_task_run_id, t.invocation, \
             qu.name AS queue_name, \
             bl.attempt, bl.worker_id, bl.claimed_at, bl.begun_at AS began_at, \
             NULL::text AS error_code, \
             bl.live_state, \
             NULL::smallint AS end_outcome, \
             NULL::timestamptz AS ended_at \
         FROM ( \
             SELECT q.task_run_id, q.retention_class_id, q.origin, q.state AS live_state, \
                    q.attempt, q.worker_id, q.claimed_at, q.begun_at \
             FROM perennial.perennial_attempt_queue q \
             WHERE (q.task_run_id, q.retention_class_id) < ($4::uuid, $5::smallint) \
             ORDER BY q.task_run_id DESC, q.retention_class_id DESC \
             LIMIT $7::bigint \
         ) bl \
         JOIN perennial.perennial_task_runs t \
           ON t.id = bl.task_run_id \
          AND t.retention_class_id = bl.retention_class_id \
         JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
         LEFT JOIN perennial.perennial_claim_routes cr ON cr.route_id = t.route_id \
         LEFT JOIN perennial.perennial_queues qu ON qu.queue_id = cr.queue_id \
         WHERE ($1::text IS NULL OR tn.name = $1) \
           AND ($2::smallint IS NULL OR bl.retention_class_id = $2) \
           AND ($3::smallint IS NULL OR bl.origin = $3) \
         ORDER BY t.id DESC, t.retention_class_id DESC \
         LIMIT $6::bigint \
     ) \
     SELECT scan_end.scan_end_id, scan_end.scan_end_class, page.* \
     FROM (VALUES (1)) AS always(one) \
     LEFT JOIN scan_end ON true \
     LEFT JOIN page ON true \
     ORDER BY page.id DESC, page.retention_class_id DESC",
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// The newest task runs with the facts of a list row. Each `LATERAL ... LIMIT 1`
/// keeps the plan at one probe for each run: with plain joins PostgreSQL reads
/// the whole table of the ends once the window has about 10,000 runs.
static LIST_RECENT_TASK_RUNS: TypedStatement = TypedStatement::new(
    "history_reads_list_recent_task_runs",
    "WITH recent AS MATERIALIZED ( \
         SELECT t.id, t.retention_class_id, t.task_name_id, t.route_id, t.invocation, \
                t.origin, t.priority, t.max_attempts, t.sent_at, t.due_at, t.deadline, \
                t.rerun_of_task_run_id, t.rerun_root_task_run_id \
           FROM perennial.perennial_task_runs t \
          ORDER BY t.id DESC, t.retention_class_id DESC LIMIT $1 \
     ) \
     SELECT \
         r.id, r.retention_class_id, r.task_name_id, tn.name AS task_name, \
         r.origin, r.priority, r.max_attempts, r.sent_at, r.due_at, r.deadline, \
         r.rerun_of_task_run_id, r.rerun_root_task_run_id, r.invocation, \
         qu.name AS queue_name, \
         coalesce(q.attempt, e.final_attempt) AS attempt, \
         coalesce(q.worker_id, e.worker_id) AS worker_id, \
         coalesce(q.claimed_at, e.claimed_at) AS claimed_at, \
         coalesce(q.begun_at, e.began_at) AS began_at, \
         ec.code AS error_code, \
         q.state AS live_state, \
         e.outcome AS end_outcome, \
         e.ended_at AS ended_at, \
         perennial.perennial_now() AS as_of \
     FROM recent r \
     JOIN perennial.perennial_task_names tn ON tn.task_name_id = r.task_name_id \
     LEFT JOIN LATERAL ( \
         SELECT x.state, x.attempt, x.worker_id, x.claimed_at, x.begun_at \
           FROM perennial.perennial_attempt_queue x WHERE x.task_run_id = r.id LIMIT 1) q ON true \
     LEFT JOIN LATERAL ( \
         SELECT x.outcome, x.final_attempt, x.worker_id, x.claimed_at, x.began_at, x.ended_at, \
                x.error_code_id \
           FROM perennial.perennial_task_run_ends x \
          WHERE x.task_run_id = r.id AND x.retention_class_id = r.retention_class_id \
          LIMIT 1) e ON true \
     LEFT JOIN perennial.perennial_claim_routes cr ON cr.route_id = r.route_id \
     LEFT JOIN perennial.perennial_queues qu ON qu.queue_id = cr.queue_id \
     LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
     ORDER BY r.id DESC, r.retention_class_id DESC",
    &[ParameterType::Int8],
);

static PROBE_TASK_KEY_ROW: TypedStatement = TypedStatement::new(
    "history_reads_probe_task_key_row",
    "SELECT \
         subject_id, \
         subject_kind, \
         state, \
         end_kind, \
         CASE WHEN expires_at IS NOT NULL AND isfinite(expires_at) \
              THEN expires_at \
              ELSE NULL \
         END AS kept_until, \
         (state = 1 OR (state = 2 AND expires_at IS NOT NULL AND perennial.perennial_clock_timestamp() < expires_at)) AS still_active \
     FROM perennial.perennial_idempotency_keys \
     WHERE key_digest = $1",
    &[ParameterType::Uuid],
);

static SAVEPOINT_LEAF_PROBE: SqlScript = SqlScript::new(
    "history_reads_savepoint_leaf",
    "SAVEPOINT perennial_leaf_probe",
);
static RELEASE_SAVEPOINT_LEAF_PROBE: SqlScript = SqlScript::new(
    "history_reads_release_savepoint_leaf",
    "RELEASE SAVEPOINT perennial_leaf_probe",
);
static ROLLBACK_SAVEPOINT_LEAF_PROBE: SqlScript = SqlScript::new(
    "history_reads_rollback_savepoint_leaf",
    "ROLLBACK TO SAVEPOINT perennial_leaf_probe",
);

/// Outcome of looking up a task run by its idempotency key in
/// `perennial_idempotency_keys`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyedTaskRunRead {
    /// Active key row exists (open, within its finite post-end keep window, or
    /// retained indefinitely). Answers directly from the key row even after the
    /// run's fact partition has been dropped.
    Found {
        task_run_id: Uuid,
        end_kind: Option<RunEndKind>,
        kept_until: Option<DateTime<Utc>>,
    },
    /// No active key row exists for `(task_name, key)` (never written or past
    /// its finite keep window). Non-refusal answer.
    NoKeyRow,
}

/// Errors returned by task read operations.
#[derive(Debug, thiserror::Error)]
pub enum TaskReadError {
    #[error(transparent)]
    Page(#[from] PageRequestError),
    #[error(
        "invalid task name length: {actual_bytes} bytes (expected 1..={DEFINITION_NAME_MAX_BYTES})"
    )]
    InvalidTaskName { actual_bytes: usize },
    #[error("invalid idempotency key length: {actual_bytes} bytes (expected 1..={KEY_TEXT_PLAIN_MAXIMUM})")]
    InvalidKey { actual_bytes: usize },
    #[error("value codec error: {0}")]
    Codec(#[from] ValueCodecError),
    #[error(transparent)]
    OutputChunk(#[from] OutputChunkError),
    #[error(transparent)]
    PublishedValue(#[from] PublishedValueError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<ContractBreach> for TaskReadError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(breach.into())
    }
}

// ---------------------------------------------------------------------------
// Leaf-named SQL builders (always predicate on BOTH primary-key columns)
// ---------------------------------------------------------------------------

/// Builds the leaf-named by-id query on `perennial_task_runs_<leaf>`.
/// Names both PK columns `(id, retention_class_id)` for generic-plan safety.
pub(crate) fn build_task_run_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT \
             t.id, t.retention_class_id, t.task_name_id, tn.name AS task_name, \
             t.route_id, cr.queue_id, q.name AS queue_name, \
             t.options_id, t.run_limit_id, t.limit_key_digest, \
             t.priority, t.max_attempts, t.origin, t.invocation, \
             t.workflow_run_id, t.step_seq, t.hook_index, \
             t.sent_by_workflow_run_id, t.sent_by_step_seq, \
             t.schedule_name_id, sn.name AS schedule_name, \
             t.fired_by, t.fire_command_id, t.skipped_before, \
             t.rerun_of_task_run_id, t.rerun_root_task_run_id, \
             t.request_digest, t.key_digest, t.key_text, t.trace_id, t.trace_carrier, \
             t.sent_at, t.due_at, t.deadline, t.deadline_scope \
         FROM perennial.{leaf_name} t \
         JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
         LEFT JOIN perennial.perennial_claim_routes cr ON cr.route_id = t.route_id \
         LEFT JOIN perennial.perennial_queues q ON q.queue_id = cr.queue_id \
         LEFT JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = t.schedule_name_id \
         WHERE t.id = $1 AND t.retention_class_id = $2"
    )
}

/// Builds the leaf-named input read query on `perennial_task_runs_<leaf>`.
/// Names both PK columns `(id, retention_class_id)` for generic-plan safety.
pub(crate) fn build_task_run_input_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT t.id, t.retention_class_id, t.origin, t.workflow_run_id, \
                t.rerun_root_task_run_id, sn.name AS schedule_name, t.input \
         FROM perennial.{leaf_name} t \
         LEFT JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = t.schedule_name_id \
         WHERE t.id = $1 AND t.retention_class_id = $2"
    )
}

/// Builds the leaf-named by-id query on `perennial_task_run_ends_<leaf>`.
/// Names both PK columns `(task_run_id, retention_class_id)` for generic-plan safety.
pub(crate) fn build_task_run_end_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT \
             e.task_run_id, e.retention_class_id, e.xact_id, e.origin, \
             e.outcome, e.ended_by, e.ended_at, \
             e.final_attempt, e.claims, e.worker_id, e.claim_generation, \
             e.claimed_at, e.began_at, e.ended_how, e.exit_kind, e.exit_value, \
             e.error_code_id, ec.code AS error_code, e.error_message, \
             e.result, e.error_data \
         FROM perennial.{leaf_name} e \
         LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1 AND e.retention_class_id = $2"
    )
}

/// Builds the leaf-named attempt-history query on
/// `perennial_task_run_superseded_attempts_<leaf>`.
/// Names `(task_run_id, retention_class_id)` matching the primary-key prefix
/// `(task_run_id, attempt, retention_class_id)` and walks `attempt ASC`.
pub(crate) fn build_superseded_attempts_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT \
             s.attempt, s.claims, s.worker_id, s.claim_generation, \
             s.claimed_at, s.began_at, s.ended_at, s.retry_due_at, \
             s.ended_by, s.ended_how, s.exit_kind, s.exit_value, \
             s.error_code_id, ec.code AS error_code, s.error_message, s.error_data \
         FROM perennial.{leaf_name} s \
         LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = s.error_code_id \
         WHERE s.task_run_id = $1 AND s.retention_class_id = $2 \
         ORDER BY s.attempt ASC"
    )
}

/// The most drain releases that the history read returns for one task run.
///
/// The claim counter of a queue row stops at 32,767 (`smallint`) and does not
/// bound the releases: a run that a worker drain released more often than this
/// has more rows than the read promises. The read fails closed instead of
/// returning a long list.
pub const MAX_DRAIN_RELEASES_PER_RUN: usize = 32_767;

/// Builds the leaf-named drain-release query on
/// `perennial_attempt_drain_releases_<leaf>`.
/// Names `(task_run_id, retention_class_id)`, the prefix of
/// `(task_run_id, retention_class_id, claim_generation)`.
/// Returns at most `MAX_DRAIN_RELEASES_PER_RUN + 1` rows: the extra row shows
/// that the bound was passed.
pub(crate) fn build_drain_releases_by_id_sql(leaf_name: &str) -> String {
    let limit = MAX_DRAIN_RELEASES_PER_RUN + 1;
    format!(
        "SELECT \
             d.attempt, d.claims, d.worker_id, d.claim_generation, \
             d.claimed_at, d.began_at, d.released_at \
         FROM perennial.{leaf_name} d \
         WHERE d.task_run_id = $1 AND d.retention_class_id = $2 \
         ORDER BY d.attempt ASC, d.released_at ASC \
         LIMIT {limit}"
    )
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

pub fn retention_family_of_task_run_id(task_run_id: Uuid) -> Option<RetentionFamily> {
    if is_client_uuid7(task_run_id) {
        Some(RetentionFamily::Task)
    } else if is_engine_uuid8(task_run_id) {
        Some(RetentionFamily::Workflow)
    } else {
        None
    }
}

/// The retention classes of `family`: all of them, first the periods in ascending id and
/// then the forever class, or only `known_class_id`.
///
/// Errors: the failed read, or a class row outside its contract.
#[compiled_once]
pub async fn load_candidate_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    known_class_id: Option<i16>,
    deadline: WorkDeadline,
) -> Result<Vec<(i16, RetentionClassMeta)>, BrokerError> {
    if let Some(class_id) = known_class_id {
        let (found, _) = tx.retention_class_cache().find(&[class_id]);
        if let Some(cached) = found.get(&class_id) {
            if cached.family == family {
                return Ok(vec![(class_id, cached.meta)]);
            }
            return Ok(Vec::new());
        }
    }

    let family_code = family.as_i16();
    let rows = query_in(
        tx,
        log,
        &LOAD_FAMILY_RETENTION_CLASSES
            .bind()
            .value(&family_code)
            .value(&known_class_id)
            .finish(),
        deadline,
    )
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    let mut cached = Vec::with_capacity(rows.len());
    for row in &rows {
        let class_id: i16 = column(row, &LOAD_FAMILY_RETENTION_CLASSES, "retention_class_id")?;
        let kind: i16 = column(row, &LOAD_FAMILY_RETENTION_CLASSES, "kind")?;
        let leaf_days: Option<i16> = column(row, &LOAD_FAMILY_RETENTION_CLASSES, "leaf_days")?;
        let meta = match kind {
            1 => {
                let days = leaf_days
                    .and_then(|d| u16::try_from(d).ok())
                    .ok_or_else(|| RowDecodeError::Shape {
                        statement: LOAD_FAMILY_RETENTION_CLASSES.name(),
                        reason: format!(
                            "period retention class {class_id} has invalid leaf_days {leaf_days:?}"
                        ),
                    })?;
                RetentionClassMeta::Period { leaf_days: days }
            }
            2 => RetentionClassMeta::Forever,
            other => {
                return Err(RowDecodeError::Shape {
                    statement: LOAD_FAMILY_RETENTION_CLASSES.name(),
                    reason: format!("unknown retention class kind {other}"),
                }
                .into());
            }
        };
        out.push((class_id, meta));
        cached.push((class_id, CachedClass { family, meta }));
    }
    if known_class_id.is_none() {
        tx.retention_class_cache().remember_family(family, &cached);
    } else if !cached.is_empty() {
        tx.retention_class_cache().remember(&cached);
    }
    Ok(out)
}

enum LeafQueryOutcome {
    Rows(Vec<Row>),
    MissingLeaf,
}

#[compiled_once]
async fn probe_leaf_with_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    stmt_name: &'static str,
    sql: &str,
    task_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<LeafQueryOutcome, BrokerError> {
    probe_with_savepoint(
        tx,
        log,
        stmt_name,
        sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&task_run_id, &retention_class_id],
        deadline,
    )
    .await
}

/// Runs `sql` inside a savepoint, so that a leaf that does not exist (`42P01`)
/// fails only this statement and not the snapshot.
#[compiled_once]
async fn probe_with_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    stmt_name: &'static str,
    sql: &str,
    types: &[ParameterType],
    params: &[&dyn SizedValue],
    deadline: WorkDeadline,
) -> Result<LeafQueryOutcome, BrokerError> {
    log.log_script(&SAVEPOINT_LEAF_PROBE);
    tx.run_script(&SAVEPOINT_LEAF_PROBE, deadline).await?;

    match query_unnamed_in(tx, log, stmt_name, sql, types, params, deadline).await {
        Ok(rows) => {
            log.log_script(&RELEASE_SAVEPOINT_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_LEAF_PROBE, deadline)
                .await?;
            Ok(LeafQueryOutcome::Rows(rows))
        }
        Err(failure) if is_undefined_table(&failure) => {
            log.log_script(&ROLLBACK_SAVEPOINT_LEAF_PROBE);
            tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_LEAF_PROBE, deadline)
                .await?;
            log.log_script(&RELEASE_SAVEPOINT_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_LEAF_PROBE, deadline)
                .await?;
            Ok(LeafQueryOutcome::MissingLeaf)
        }
        Err(failure) => Err(BrokerError::from(failure)),
    }
}

/// The tree facts of the task run row `row` of [`task_run_tree_facts_sql`].
fn tree_facts_of_row(row: &Row) -> Result<TaskRunTreeFacts, BrokerError> {
    Ok(TaskRunTreeFacts {
        workflow_run_id: decode_col(row, TASK_RUN_TREE_FACTS_STATEMENT, "workflow_run_id")?,
        rerun_root_task_run_id: decode_col(
            row,
            TASK_RUN_TREE_FACTS_STATEMENT,
            "rerun_root_task_run_id",
        )?,
        step_seq: decode_col(row, TASK_RUN_TREE_FACTS_STATEMENT, "step_seq")?,
    })
}

/// The codec root of a task run in `tx` (the rule of
/// [`perennial_core_model::core::value_codec::value_tree_root`]): for a run that a workflow
/// run owns, the root of that workflow run is read from its leaf, in the
/// retention class of the task run.
///
/// Errors: a missing leaf or a missing workflow run row of an owned task run
/// is a defect of the stored data ([`BrokerError::ReadContract`]).
#[compiled_once]
pub async fn tree_root_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    class_id: i16,
    meta: RetentionClassMeta,
    facts: TaskRunTreeFacts,
    deadline: WorkDeadline,
) -> Result<CodecRoot, BrokerError> {
    let Some(workflow_run_id) = facts.workflow_run_id else {
        return Ok(root_of_task_run(task_run_id, facts, None));
    };
    let leaf = retention_leaf_name("perennial_workflow_runs", workflow_run_id, class_id, meta)?;
    let sql = workflow_run_root_sql(&leaf);
    match probe_leaf_with_savepoint(
        tx,
        log,
        WORKFLOW_RUN_ROOT_STATEMENT,
        &sql,
        workflow_run_id,
        class_id,
        deadline,
    )
    .await?
    {
        LeafQueryOutcome::Rows(rows) => {
            let Some(row) = rows.first() else {
                let owner = owner_of_task_run(workflow_run_id, task_run_id);
                return Err(ContractBreach::row_missing(owner, &leaf).into());
            };
            let owner_root: Option<Uuid> =
                decode_col(row, WORKFLOW_RUN_ROOT_STATEMENT, "root_workflow_run_id")?;
            Ok(root_of_task_run(task_run_id, facts, owner_root))
        }
        LeafQueryOutcome::MissingLeaf => Err(ContractBreach::partition_missing(
            owner_of_task_run(workflow_run_id, task_run_id),
            &leaf,
        )
        .into()),
    }
}

/// The subject of a breach of a task run whose end row was read. Pure.
fn ended_run(task_run_id: Uuid) -> String {
    format!("task run {task_run_id}, which has an end row,")
}

/// Post-probe monotonic absence classification against `perennial_partition_ranges`.
///
/// Must always execute on a fresh snapshot strictly AFTER probing the fact leaf(s)
/// so any concurrent drop/purge is guaranteed to be visible.
#[compiled_once]
pub(crate) async fn classify_absent_task_run_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    family: RetentionFamily,
    task_run_id: Uuid,
    known_class_id: Option<i16>,
    missing_leaf_classes: &HashSet<i16>,
    deadline: WorkDeadline,
) -> Result<TaskAbsenceReason, BrokerError> {
    let family_code = family.as_i16();
    let rows = read_on(
        conn,
        log,
        &PROBE_COVERING_RANGES
            .bind()
            .value(&family_code)
            .value(&known_class_id)
            .value(&task_run_id)
            .finish(),
        deadline,
    )
    .await?;

    let ranges = ranges_seen(&rows, task_run_id, missing_leaf_classes)?;
    Ok(absence_after_the_look(&ranges))
}

/// The ranges of the rows of [`PROBE_COVERING_RANGES`] for `task_run_id`, with the
/// classes whose leaf does not exist.
fn ranges_seen(
    rows: &[Row],
    task_run_id: Uuid,
    missing_leaf_classes: &HashSet<i16>,
) -> Result<Vec<RangeSeen>, BrokerError> {
    rows.iter()
        .map(|row| {
            RangeSeen::of_row(row, &PROBE_COVERING_RANGES, task_run_id, |class_id| {
                missing_leaf_classes.contains(&class_id)
            })
        })
        .collect()
}

fn decode_col<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a Row,
    statement: &'static str,
    col: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(col).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column: col,
            cause,
        })
    })
}

/// The input of a hook task run (origin 5 or 6): the end hook input text that
/// its stored reference resolves to in `tx`, each value decoded with `codec`
/// ([`crate::workflow_engine::hooks::input_text`]). A rerun stores it as its
/// own input. An erased value of the subject is an erased input.
async fn hook_input_in(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    stored: StoredHookInput<'_>,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<DecodedValue, TaskReadError> {
    let text = resolve_end_hook_input_text_in(tx, log, stored, codec, deadline).await?;
    match text {
        Ok(text) => Ok(DecodedValue::Decoded(text)),
        Err(EndHookInputTextError::ValueErased { erased, .. }) => Ok(DecodedValue::Erased(erased)),
        Err(EndHookInputTextError::ValueNotDecoded { cause, .. }) => {
            Err(TaskReadError::Codec(cause))
        }
    }
}

fn decode_value_with_codec(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    role: CodecRole,
    codec_root: CodecRoot,
) -> Result<DecodedValue, ValueCodecError> {
    let ctx = CodecContext::new(role, codec_root);
    match decode_stored_bytes(codec, stored, &ctx) {
        Ok(plain) => Ok(DecodedValue::Decoded(plain)),
        Err(ValueCodecError::Erased(erased)) => Ok(DecodedValue::Erased(erased)),
        Err(other) => Err(other),
    }
}

/// The typed stop cause of a live attempt row. `None`: no stop was requested.
fn stop_cause_of(row: &Row) -> Result<Option<AttemptStopCause>, BrokerError> {
    let stmt = &PROBE_ATTEMPT_QUEUE_BY_ID;
    let raw: Option<i16> = column(row, stmt, "stop_cause")?;
    raw.map(|code| {
        AttemptStopCause::from_db_code(code).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: stmt.name(),
                reason: format!("unknown stop cause {code}"),
            })
        })
    })
    .transpose()
}

fn decode_live_attempt_row(row: &Row) -> Result<(i16, LiveAttemptFacts), BrokerError> {
    let stmt = &PROBE_ATTEMPT_QUEUE_BY_ID;
    let retention_class_id: i16 = column(row, stmt, "retention_class_id")?;
    let state_raw: i16 = column(row, stmt, "state")?;
    let state = AttemptQueueState::from_db_code(state_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason: format!("unknown attempt queue state {state_raw}"),
        })
    })?;
    let run_limit_id: Option<i32> = column(row, stmt, "run_limit_id")?;
    let facts = LiveAttemptFacts {
        state,
        state_code: state.public_state_code(),
        limit_place: LiveAttemptFacts::derive_limit_place(run_limit_id, state),
        attempt: column(row, stmt, "attempt")?,
        claims: column(row, stmt, "claims")?,
        suspect_count: column(row, stmt, "suspect_count")?,
        due_at: column(row, stmt, "due_at")?,
        arrives_at: column(row, stmt, "arrives_at")?,
        parked_at: column(row, stmt, "parked_at")?,
        claimed_at: column(row, stmt, "claimed_at")?,
        begun_at: column(row, stmt, "begun_at")?,
        lease_until: column(row, stmt, "lease_until")?,
        stop_requested_at: column(row, stmt, "stop_requested_at")?,
        stop_cause: stop_cause_of(row)?,
        worker_id: column(row, stmt, "worker_id")?,
        claim_generation: column(row, stmt, "claim_generation")?,
        limit_wait_seq: column(row, stmt, "limit_wait_seq")?,
        deadline: column(row, stmt, "deadline")?,
    };
    Ok((retention_class_id, facts))
}

/// The shape error of a row of `statement` that holds `reason`.
fn row_shape(statement: &'static str, reason: String) -> BrokerError {
    BrokerError::RowDecode(RowDecodeError::Shape { statement, reason })
}

fn decode_task_run_row(
    row: &Row,
    codec: Option<&dyn ValueCodec>,
) -> Result<TaskRunRecord, TaskReadError> {
    let (mut record, raw_key) = decode_task_run_row_raw(row)?;
    record.idempotency_key = match raw_key {
        Some(bytes) => Some(decode_run_key_bytes(
            bytes,
            "history_reads_task_run_by_id",
            record.task_run_id,
            record.rerun_root_task_run_id,
            codec,
        )?),
        None => None,
    };
    Ok(record)
}

fn decode_run_key_bytes(
    bytes: &[u8],
    stmt: &'static str,
    run_id: Uuid,
    rerun_root: Option<Uuid>,
    codec: Option<&dyn ValueCodec>,
) -> Result<RunKeyText, TaskReadError> {
    let root = value_tree_root(None, rerun_root, run_id);
    match decode_value_with_codec(codec, bytes, CodecRole::KeyText, root)? {
        DecodedValue::Decoded(plain) => {
            String::from_utf8(plain)
                .map(RunKeyText::Decoded)
                .map_err(|_| {
                    row_shape(stmt, "the idempotency key text is not UTF-8".to_owned()).into()
                })
        }
        DecodedValue::Erased(erased) => Ok(RunKeyText::Erased(erased)),
    }
}

fn decode_task_run_row_raw<'a>(
    row: &'a Row,
) -> Result<(TaskRunRecord, Option<&'a [u8]>), BrokerError> {
    const STMT: &str = "history_reads_task_run_by_id";
    let origin_raw: i16 = decode_col(row, STMT, "origin")?;
    let origin = TaskRunOrigin::from_db_code(origin_raw)
        .ok_or_else(|| row_shape(STMT, format!("unknown task run origin {origin_raw}")))?;
    let invocation_raw: i16 = decode_col(row, STMT, "invocation")?;
    let invocation = InvocationKind::from_db_code(invocation_raw)
        .ok_or_else(|| row_shape(STMT, format!("unknown invocation kind {invocation_raw}")))?;
    let deadline_scope_raw: Option<i16> = decode_col(row, STMT, "deadline_scope")?;
    let deadline_scope = match deadline_scope_raw {
        None => None,
        Some(raw) => Some(
            DeadlineScope::from_db_code(raw)
                .ok_or_else(|| row_shape(STMT, format!("unknown deadline_scope {raw}")))?,
        ),
    };
    let fired_by_raw: Option<i16> = decode_col(row, STMT, "fired_by")?;
    let fired_by = match fired_by_raw {
        None => None,
        Some(raw) => Some(
            ScheduleFiredBy::from_db_code(raw)
                .ok_or_else(|| row_shape(STMT, format!("unknown fired_by {raw}")))?,
        ),
    };
    let task_run_id: Uuid = decode_col(row, STMT, "id")?;
    let rerun_root_task_run_id: Option<Uuid> = decode_col(row, STMT, "rerun_root_task_run_id")?;
    let queue_name: Option<String> = decode_col(row, STMT, "queue_name")?;
    let queue =
        RunQueue::of(invocation, queue_name).map_err(|error| row_shape(STMT, error.to_string()))?;
    let fire_time = match origin {
        TaskRunOrigin::ScheduleFire => Some(uuid_time_birth_at(task_run_id).ok_or_else(|| {
            row_shape(STMT, "a schedule fire run id holds no fire time".to_owned())
        })?),
        TaskRunOrigin::Send
        | TaskRunOrigin::Rerun
        | TaskRunOrigin::WorkflowStep
        | TaskRunOrigin::StepHook
        | TaskRunOrigin::RunHook
        | TaskRunOrigin::SentByDurableFunction
        | TaskRunOrigin::SentByTaskRun => None,
    };

    let record = TaskRunRecord {
        task_run_id,
        retention_class_id: decode_col(row, STMT, "retention_class_id")?,
        task_name_id: decode_col(row, STMT, "task_name_id")?,
        task_name: decode_col(row, STMT, "task_name")?,
        route_id: decode_col(row, STMT, "route_id")?,
        queue_id: decode_col(row, STMT, "queue_id")?,
        queue,
        options_id: decode_col(row, STMT, "options_id")?,
        run_limit_id: decode_col(row, STMT, "run_limit_id")?,
        limit_key_digest: decode_col(row, STMT, "limit_key_digest")?,
        priority: decode_col(row, STMT, "priority")?,
        max_attempts: decode_col(row, STMT, "max_attempts")?,
        origin,
        invocation,
        workflow_run_id: decode_col(row, STMT, "workflow_run_id")?,
        step_seq: decode_col(row, STMT, "step_seq")?,
        hook_index: decode_col(row, STMT, "hook_index")?,
        sent_by_workflow_run_id: decode_col(row, STMT, "sent_by_workflow_run_id")?,
        sent_by_step_seq: decode_col(row, STMT, "sent_by_step_seq")?,
        schedule_name_id: decode_col(row, STMT, "schedule_name_id")?,
        schedule_name: decode_col(row, STMT, "schedule_name")?,
        fire_time,
        fired_by,
        fire_command_id: decode_col(row, STMT, "fire_command_id")?,
        skipped_before: decode_col(row, STMT, "skipped_before")?,
        rerun_of_task_run_id: decode_col(row, STMT, "rerun_of_task_run_id")?,
        rerun_root_task_run_id,
        request_digest: decode_col(row, STMT, "request_digest")?,
        key_digest: decode_col(row, STMT, "key_digest")?,
        idempotency_key: None,
        trace_id: decode_col(row, STMT, "trace_id")?,
        trace_carrier: decode_col(row, STMT, "trace_carrier")?,
        sent_at: decode_col(row, STMT, "sent_at")?,
        due_at: decode_col(row, STMT, "due_at")?,
        deadline: decode_col(row, STMT, "deadline")?,
        deadline_scope,
    };
    let raw_key: Option<&'a [u8]> = decode_col(row, STMT, "key_text")?;
    Ok((record, raw_key))
}

/// The seat end code of the nullable column `ended_how`.
fn decode_seat_end(row: &Row, stmt: &'static str) -> Result<Option<SeatEndCode>, BrokerError> {
    let raw: Option<i16> = decode_col(row, stmt, "ended_how")?;
    raw.map(|code| {
        SeatEndCode::from_db_code(code)
            .ok_or_else(|| row_shape(stmt, format!("unknown ended_how {code}")))
    })
    .transpose()
}

/// The child process exit kind of the nullable column `exit_kind`.
fn decode_exit_kind(
    row: &Row,
    stmt: &'static str,
) -> Result<Option<ChildProcessExitKind>, BrokerError> {
    let raw: Option<i16> = decode_col(row, stmt, "exit_kind")?;
    raw.map(|code| {
        ChildProcessExitKind::from_db_code(code)
            .ok_or_else(|| row_shape(stmt, format!("unknown exit_kind {code}")))
    })
    .transpose()
}

/// The typed cause of an end of kind `end` with the stored error code
/// `error_code`. A run that completed has no cause; every other end stores a
/// code.
///
/// The code `TASK_CANCELLED` of a cancelled end is the stored code of every
/// stopper; the cause is the one that `ended_by` names, so the answer is a
/// [`CancelCause`](perennial_core_model::catalog::CancelCause) and never the feed's
/// stopped-at-stop-request cause.
fn decode_end_cause(
    stmt: &'static str,
    end: RunEndKind,
    ended_by: AttemptEndedBy,
    error_code: Option<&str>,
) -> Result<TaskRunEndCause, BrokerError> {
    let cause = match (end, error_code) {
        (RunEndKind::Completed, _) => Ok(TaskRunEndCause::NoCause),
        (RunEndKind::Failed | RunEndKind::Cancelled | RunEndKind::DeadlinePassed, Some(text)) => {
            end_cause_of(end, text.to_owned())
                .map_err(|refusal| row_shape(stmt, format!("the end cause is refused: {refusal}")))
        }
        (RunEndKind::Failed | RunEndKind::Cancelled | RunEndKind::DeadlinePassed, None) => Err(
            row_shape(stmt, format!("an end of kind {end:?} stores no error code")),
        ),
    }?;
    match cause {
        TaskRunEndCause::StoppedAtStopRequest => cancel_cause_of_stopper(ended_by)
            .map(TaskRunEndCause::Cancel)
            .ok_or_else(|| {
                row_shape(
                    stmt,
                    format!(
                        "a cancelled end was written by {}, which writes no cancelled end",
                        ended_by.as_str()
                    ),
                )
            }),
        TaskRunEndCause::NoCause
        | TaskRunEndCause::BuiltIn(_)
        | TaskRunEndCause::Cancel(_)
        | TaskRunEndCause::Deadline(_)
        | TaskRunEndCause::DeclaredError(_) => Ok(cause),
    }
}

fn decode_task_run_end_row(
    row: &Row,
    codec: Option<&dyn ValueCodec>,
    codec_root: CodecRoot,
) -> Result<TaskRunEndRecord, TaskReadError> {
    let (mut record, raw_result, raw_error_data) = decode_task_run_end_row_raw(row)?;
    record.result = match raw_result {
        Some(bytes) => Some(decode_value_with_codec(
            codec,
            bytes,
            CodecRole::Output,
            codec_root,
        )?),
        None => None,
    };
    record.error_data = match raw_error_data {
        Some(bytes) => Some(decode_value_with_codec(
            codec,
            bytes,
            CodecRole::ErrorData,
            codec_root,
        )?),
        None => None,
    };
    Ok(record)
}

type RawTaskRunEndRow<'a> = (TaskRunEndRecord, Option<&'a [u8]>, Option<&'a [u8]>);

fn decode_task_run_end_row_raw<'a>(row: &'a Row) -> Result<RawTaskRunEndRow<'a>, BrokerError> {
    const STMT: &str = "history_reads_task_run_end_by_id";
    let origin_raw: i16 = decode_col(row, STMT, "origin")?;
    let origin = TaskRunOrigin::from_db_code(origin_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason: format!("unknown task run end origin {origin_raw}"),
        })
    })?;
    let outcome_raw: i16 = decode_col(row, STMT, "outcome")?;
    let outcome = RunEndKind::from_db_code(outcome_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason: format!("unknown task run end outcome {outcome_raw}"),
        })
    })?;
    let ended_by_raw: i16 = decode_col(row, STMT, "ended_by")?;
    let ended_by = AttemptEndedBy::from_db_code(ended_by_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason: format!("unknown task run ended_by {ended_by_raw}"),
        })
    })?;

    let raw_result: Option<&'a [u8]> = decode_col(row, STMT, "result")?;
    let task_run_id: Uuid = decode_col(row, STMT, "task_run_id")?;
    if let (TaskRunOrigin::WorkflowStep, RunEndKind::Completed, None) =
        (origin, outcome, raw_result)
    {
        return Err(completed_step_end_without_result(task_run_id).into());
    }
    let raw_error_data: Option<&'a [u8]> = decode_col(row, STMT, "error_data")?;
    let error_code: Option<String> = decode_col(row, STMT, "error_code")?;
    let record = TaskRunEndRecord {
        task_run_id,
        retention_class_id: decode_col(row, STMT, "retention_class_id")?,
        xact_id: decode_col(row, STMT, "xact_id")?,
        origin,
        outcome,
        ended_by,
        ended_at: decode_col(row, STMT, "ended_at")?,
        final_attempt: decode_col(row, STMT, "final_attempt")?,
        claims: decode_col(row, STMT, "claims")?,
        worker_id: decode_col(row, STMT, "worker_id")?,
        claim_generation: decode_col(row, STMT, "claim_generation")?,
        claimed_at: decode_col(row, STMT, "claimed_at")?,
        began_at: decode_col(row, STMT, "began_at")?,
        ended_how: decode_seat_end(row, STMT)?,
        exit_kind: decode_exit_kind(row, STMT)?,
        exit_value: decode_col(row, STMT, "exit_value")?,
        error_code_id: decode_col(row, STMT, "error_code_id")?,
        cause: decode_end_cause(STMT, outcome, ended_by, error_code.as_deref())?,
        error_code,
        error_message: decode_col(row, STMT, "error_message")?,
        result: None,
        error_data: None,
    };
    Ok((record, raw_result, raw_error_data))
}

fn decode_superseded_attempt_row(
    row: &Row,
    codec: Option<&dyn ValueCodec>,
    codec_root: CodecRoot,
) -> Result<TaskRunAttemptEntry, TaskReadError> {
    const STMT: &str = "history_reads_superseded_attempts_by_id";
    let ended_by_raw: i16 = decode_col(row, STMT, "ended_by")?;
    let ended_by = AttemptEndedBy::from_db_code(ended_by_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason: format!("unknown superseded attempt ended_by {ended_by_raw}"),
        })
    })?;
    let raw_error_data: Option<&[u8]> = decode_col(row, STMT, "error_data")?;
    let error_data = match raw_error_data {
        Some(bytes) => Some(decode_value_with_codec(
            codec,
            bytes,
            CodecRole::ErrorData,
            codec_root,
        )?),
        None => None,
    };

    let error_code: Option<String> = decode_col(row, STMT, "error_code")?;
    Ok(TaskRunAttemptEntry {
        attempt: decode_col(row, STMT, "attempt")?,
        status: TaskAttemptEntryStatus::Superseded,
        claims: decode_col(row, STMT, "claims")?,
        worker_id: Some(decode_col(row, STMT, "worker_id")?),
        claim_generation: Some(decode_col(row, STMT, "claim_generation")?),
        claimed_at: Some(decode_col(row, STMT, "claimed_at")?),
        began_at: Some(decode_col(row, STMT, "began_at")?),
        ended_at: Some(decode_col(row, STMT, "ended_at")?),
        retry_due_at: Some(decode_col(row, STMT, "retry_due_at")?),
        ended_by: Some(ended_by),
        ended_how: decode_seat_end(row, STMT)?,
        exit_kind: decode_exit_kind(row, STMT)?,
        exit_value: decode_col(row, STMT, "exit_value")?,
        error_code_id: Some(decode_col(row, STMT, "error_code_id")?),
        cause: decode_end_cause(STMT, RunEndKind::Failed, ended_by, error_code.as_deref())?,
        error_code,
        error_message: decode_col(row, STMT, "error_message")?,
        error_data,
    })
}

fn decode_drain_release_row(row: &Row) -> Result<TaskRunAttemptEntry, TaskReadError> {
    const STMT: &str = "history_reads_drain_releases_by_id";
    Ok(TaskRunAttemptEntry {
        attempt: decode_col(row, STMT, "attempt")?,
        status: TaskAttemptEntryStatus::ReleasedAtDrain,
        claims: decode_col(row, STMT, "claims")?,
        worker_id: Some(decode_col(row, STMT, "worker_id")?),
        claim_generation: Some(decode_col(row, STMT, "claim_generation")?),
        claimed_at: Some(decode_col(row, STMT, "claimed_at")?),
        began_at: Some(decode_col(row, STMT, "began_at")?),
        ended_at: Some(decode_col(row, STMT, "released_at")?),
        retry_due_at: None,
        ended_by: None,
        ended_how: None,
        exit_kind: None,
        exit_value: None,
        error_code_id: None,
        error_code: None,
        error_message: None,
        cause: TaskRunEndCause::NoCause,
        error_data: None,
    })
}

/// The drain releases of one task run. `None` when the leaf is absent.
async fn drain_release_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    class_id: i16,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<Option<Vec<TaskRunAttemptEntry>>, TaskReadError> {
    let leaf = retention_leaf_name(
        "perennial_attempt_drain_releases",
        task_run_id,
        class_id,
        meta,
    )?;
    let sql = build_drain_releases_by_id_sql(&leaf);
    match probe_leaf_with_savepoint(
        tx,
        log,
        "history_reads_drain_releases_by_id",
        &sql,
        task_run_id,
        class_id,
        deadline,
    )
    .await?
    {
        LeafQueryOutcome::MissingLeaf => Ok(None),
        LeafQueryOutcome::Rows(rows) => {
            if rows.len() > MAX_DRAIN_RELEASES_PER_RUN {
                return Err(TaskReadError::Broker(BrokerError::RowDecode(
                    RowDecodeError::Shape {
                        statement: "history_reads_drain_releases_by_id",
                        reason: format!(
                            "task run {task_run_id} has more than {MAX_DRAIN_RELEASES_PER_RUN} drain releases"
                        ),
                    },
                )));
            }
            let mut entries = Vec::with_capacity(rows.len());
            for row in &rows {
                entries.push(decode_drain_release_row(row)?);
            }
            Ok(Some(entries))
        }
    }
}

/// Locates a task run's retention class, its codec root and its tree facts
/// inside an already-open `REPEATABLE READ` transaction, recording any candidate
/// classes whose leaf hit `42P01`.
/// A task run that a class holds: the class, its codec root and the facts of
/// its row that decide the root and the owning step.
struct LocatedTaskRun {
    class_id: i16,
    meta: RetentionClassMeta,
    root: CodecRoot,
    facts: TaskRunTreeFacts,
}

async fn locate_task_run_class_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    task_run_id: Uuid,
    known_class_id: Option<i16>,
    deadline: WorkDeadline,
) -> Result<(Option<LocatedTaskRun>, HashSet<i16>), BrokerError> {
    let mut missing_leaf_classes = HashSet::new();
    let candidates = load_candidate_classes_in(tx, log, family, known_class_id, deadline).await?;
    for (class_id, meta) in candidates {
        let leaf = retention_leaf_name("perennial_task_runs", task_run_id, class_id, meta)?;
        let sql = task_run_tree_facts_sql(&leaf);
        match probe_leaf_with_savepoint(
            tx,
            log,
            TASK_RUN_TREE_FACTS_STATEMENT,
            &sql,
            task_run_id,
            class_id,
            deadline,
        )
        .await?
        {
            LeafQueryOutcome::MissingLeaf => {
                missing_leaf_classes.insert(class_id);
            }
            LeafQueryOutcome::Rows(rows) => {
                if let Some(row) = rows.first() {
                    let facts = tree_facts_of_row(row)?;
                    let root =
                        tree_root_in(tx, log, task_run_id, class_id, meta, facts, deadline).await?;
                    return Ok((
                        Some(LocatedTaskRun {
                            class_id,
                            meta,
                            root,
                            facts,
                        }),
                        missing_leaf_classes,
                    ));
                }
            }
        }
    }
    Ok((None, missing_leaf_classes))
}

/// The result of locating a task run across retention classes inside a
/// transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskLocateOutcome {
    Found(LocatedTaskRunRow),
    Absent(TaskAbsenceReason),
}

/// A task run that a locate found: where its row is, and the workflow run
/// that owns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocatedTaskRunRow {
    pub location: crate::workflow_engine::change_waiters::TaskRunLocation,
    /// The workflow run that owns the task run: a step run or a hook run
    /// (origins 4, 5, 6). `None` for a task run that no workflow run owns.
    pub owning_workflow_run_id: Option<Uuid>,
}

/// Finds the retention class of a task run by its id inside the open
/// transaction `tx`. Exact twin of `locate_workflow_run_in`. The id names the
/// family of the class: a step run and a hook run are in the class of their
/// workflow run. Reads only; writes nothing and does not end `tx`.
pub async fn locate_task_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<TaskLocateOutcome, BrokerError> {
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(TaskLocateOutcome::Absent(TaskAbsenceReason::RunNotFound));
    };
    let (located, missing_leaf_classes) =
        locate_task_run_class_in(tx, log, family, task_run_id, None, deadline).await?;
    if let Some(found) = located {
        return Ok(TaskLocateOutcome::Found(LocatedTaskRunRow {
            location: crate::workflow_engine::change_waiters::TaskRunLocation {
                task_run_id,
                retention_class_id: found.class_id,
            },
            owning_workflow_run_id: found.facts.workflow_run_id,
        }));
    }
    let family_code = family.as_i16();
    let none_class: Option<i16> = None;
    let rows = query_in(
        tx,
        log,
        &PROBE_COVERING_RANGES
            .bind()
            .value(&family_code)
            .value(&none_class)
            .value(&task_run_id)
            .finish(),
        deadline,
    )
    .await?;
    let ranges = ranges_seen(&rows, task_run_id, &missing_leaf_classes)?;
    let reason = absence_in(tx, log, &ranges, deadline).await?;
    Ok(TaskLocateOutcome::Absent(reason))
}

// ---------------------------------------------------------------------------
// Public read entry points
// ---------------------------------------------------------------------------

/// The step of the owning workflow run that a task run is the work of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StepOwner {
    workflow_run_id: Uuid,
    step_seq: i32,
}

/// The step that the task run `task_run_id` is the work of.
fn step_owner_of(task_run_id: Uuid, facts: TaskRunTreeFacts) -> Result<StepOwner, ContractBreach> {
    match (facts.workflow_run_id, facts.step_seq) {
        (Some(workflow_run_id), Some(step_seq)) => Ok(StepOwner {
            workflow_run_id,
            step_seq,
        }),
        (owner, step) => Err(ContractBreach::impossible(
            format!("task run {task_run_id}"),
            format!(
                "it has no attempt queue row and no end row, and it names the workflow run \
                 {owner:?} and the step {step:?}"
            ),
        )),
    }
}

/// Reads the full task run detail (`perennial_task_runs` + live queue entry or
/// `perennial_task_run_ends`) using leaf-named by-id queries that name both PK
/// columns, decoding terminal result / error data via `codec`.
#[compiled_once]
pub async fn read_task_run_detail(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    codec: Option<&dyn ValueCodec>,
    codec_root_override: Option<CodecRoot>,
) -> Result<TaskReadOutcome<TaskRunDetail>, TaskReadError> {
    let read = TaskRunRead {
        task_run_id,
        known_retention_class_id,
        codec,
        codec_root_override,
    };
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(read.absent(TaskAbsenceReason::RunNotFound));
    };
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let found = look_for_detail_in_snapshot(&mut tx, log, family, read, deadline).await?;
    roll_back(tx, deadline).await?;
    outcome_on(&mut conn, log, family, read, found, deadline).await
}

/// The outcome of the look `found` of a read whose snapshot ended. An absent
/// run is classified on `conn`, in a fresh snapshot after the look.
async fn outcome_on<T>(
    conn: &mut PooledConnection,
    log: StatementLog,
    family: RetentionFamily,
    read: TaskRunRead<'_>,
    found: RunLook<T>,
    deadline: WorkDeadline,
) -> Result<TaskReadOutcome<T>, TaskReadError> {
    let missing_leaf_classes = match found {
        RunLook::Found(value) => return Ok(TaskReadOutcome::Found(value)),
        RunLook::NotFound {
            missing_leaf_classes,
        } => missing_leaf_classes,
    };
    let reason = classify_absent_task_run_on(
        conn,
        log,
        family,
        read.task_run_id,
        read.known_retention_class_id,
        &missing_leaf_classes,
        deadline,
    )
    .await?;
    Ok(read.absent(reason))
}

/// Reads the full public state of a task run in codec-free stored form inside
/// an already-open transaction, which holds the run leaf of `location`
/// ([`crate::broker::workflow_reads::hold_leaf_in`]). Returns `Ok(None)` if the
/// task run row does not exist.
///
/// The transaction may be `READ COMMITTED`: each statement of the read then
/// has a snapshot of its own. Between two of them the purge can delete the run,
/// and the parts do not fit ([`BrokerError::ReadContract`]). The run is then
/// read once more from its row. A deleted run never comes back, so the second
/// look finds no row. Parts that do not fit there are a defect of the stored
/// data. An inline attempt that ends between two statements shows its end
/// already in the first look (`look_out_of_queue_in`).
///
/// Errors: a failed statement; the parts do not fit at the second look.
pub async fn read_stored_task_run_state_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: crate::workflow_engine::change_waiters::TaskRunLocation,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<Option<crate::workflow_engine::stored_run::StoredTaskRunState>, BrokerError> {
    let first_look = match read_stored_task_run_parts_in(tx, log, location, meta, deadline).await {
        Ok(read) => return Ok(read),
        Err(BrokerError::ReadContract(first_look)) => first_look,
        Err(error) => return Err(error),
    };
    tracing::debug!(
        task_run_id = %location.task_run_id,
        cause = %first_look,
        "the parts of a task run do not fit ({first_look}); it is read once more"
    );
    read_stored_task_run_parts_in(tx, log, location, meta, deadline).await
}

/// One look of [`read_stored_task_run_state_in_tx`]: the run row, its entry,
/// and, with no entry, its end or its inline attempt.
#[compiled_once]
async fn read_stored_task_run_parts_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: crate::workflow_engine::change_waiters::TaskRunLocation,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<Option<crate::workflow_engine::stored_run::StoredTaskRunState>, BrokerError> {
    use crate::broker::public_state::{
        PublicLiveAttempt, PublicTaskRunFacts, PublicTaskRunLifecycle,
    };
    let task_run_id = location.task_run_id;
    let class_id = location.retention_class_id;
    let runs_leaf = retention_leaf_name("perennial_task_runs", task_run_id, class_id, meta)?;
    let runs_sql = build_task_run_by_id_sql(&runs_leaf);
    let rows = query_unnamed_in(
        tx,
        log,
        "history_reads_task_run_by_id",
        &runs_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&task_run_id, &class_id],
        deadline,
    )
    .await?;
    let Some(run_row) = first_row(rows) else {
        return Ok(None);
    };
    let (run, stored_key_text) = decode_task_run_row_raw(&run_row)?;
    let key_codec_root = value_tree_root(None, run.rerun_root_task_run_id, run.task_run_id);
    let public_run = PublicTaskRunFacts::try_from(&run)
        .map_err(|reason| row_shape("history_reads_task_run_by_id", reason.to_owned()))?;
    let live_rows = query_in(
        tx,
        log,
        &PROBE_ATTEMPT_QUEUE_BY_ID
            .bind()
            .value(&task_run_id)
            .finish(),
        deadline,
    )
    .await?;
    if let Some(live_row) = first_row(live_rows) {
        let (_, live_facts) = decode_live_attempt_row(&live_row)?;
        return Ok(Some(
            crate::workflow_engine::stored_run::StoredTaskRunState {
                run: public_run,
                state: PublicTaskRunLifecycle::Live(PublicLiveAttempt::from(&live_facts)),
                limit_place: live_facts.limit_place,
                key_codec_root,
                value_codec_root: key_codec_root,
                stored_key_text: stored_key_text.map(<[u8]>::to_vec),
                stored_result: None,
                stored_error_data: None,
            },
        ));
    }
    read_stored_non_queued_task_state_in_tx(
        tx,
        log,
        &run,
        public_run,
        key_codec_root,
        stored_key_text.map(<[u8]>::to_vec),
        class_id,
        meta,
        deadline,
    )
    .await
    .map(Some)
}

async fn read_stored_non_queued_task_state_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &TaskRunRecord,
    public_run: crate::broker::public_state::PublicTaskRunFacts,
    key_codec_root: CodecRoot,
    stored_key_text: Option<Vec<u8>>,
    class_id: i16,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<crate::workflow_engine::stored_run::StoredTaskRunState, BrokerError> {
    use crate::broker::public_state::{
        PublicLiveAttempt, PublicTaskRunEnd, PublicTaskRunLifecycle,
    };
    use perennial_core_model::catalog::LimitPlace;
    let task_run_id = run.task_run_id;
    let facts = TaskRunTreeFacts {
        workflow_run_id: run.workflow_run_id,
        rerun_root_task_run_id: run.rerun_root_task_run_id,
        step_seq: run.step_seq,
    };
    let class = (class_id, meta);
    let found =
        look_out_of_queue_in(tx, log, run, class, facts, EndsLeaf::Exists, deadline).await?;
    let end_row = match found {
        OutOfQueue::Ended(end_row) => end_row,
        OutOfQueue::Live(live) => {
            return Ok(crate::workflow_engine::stored_run::StoredTaskRunState {
                run: public_run,
                state: PublicTaskRunLifecycle::Live(PublicLiveAttempt::from(&live)),
                limit_place: live.limit_place,
                key_codec_root,
                value_codec_root: key_codec_root,
                stored_key_text,
                stored_result: None,
                stored_error_data: None,
            });
        }
        OutOfQueue::MissingLeaf => {
            return Err(ContractBreach::impossible(
                format!("task run {task_run_id}"),
                "it has a row, and the leaf of its ends does not exist",
            )
            .into());
        }
    };
    let value_codec_root =
        tree_root_in(tx, log, task_run_id, class_id, meta, facts, deadline).await?;
    let (end, raw_result, raw_error_data) = decode_task_run_end_row_raw(&end_row)?;
    let limit_place = match run.run_limit_id {
        Some(_) => LimitPlace::PlaceReleased,
        None => LimitPlace::NoRunLimit,
    };
    Ok(crate::workflow_engine::stored_run::StoredTaskRunState {
        run: public_run,
        state: PublicTaskRunLifecycle::Ended(Box::new(PublicTaskRunEnd::from(&end))),
        limit_place,
        key_codec_root,
        value_codec_root,
        stored_key_text,
        stored_result: raw_result.map(<[u8]>::to_vec),
        stored_error_data: raw_error_data.map(<[u8]>::to_vec),
    })
}

/// Builds the leaf-named query of the definition name of a task run on
/// `perennial_task_runs_<leaf>`. It names both PK columns and selects no value.
pub(crate) fn build_task_run_definition_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT tn.name AS task_name \
         FROM perennial.{leaf_name} t \
         JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
         WHERE t.id = $1 AND t.retention_class_id = $2"
    )
}

/// Reads the name of the task of a task run, and nothing else: no value of
/// the run is read or decoded, so a stored value that no codec reads does not
/// fail the read. The run is absent for the reasons that
/// [`read_task_run_detail`] gives.
///
/// Errors: the failure of the read. The read writes nothing.
pub async fn read_task_run_definition(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
) -> Result<TaskReadOutcome<String>, TaskReadError> {
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason: TaskAbsenceReason::RunNotFound,
        });
    };
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let look = in_transaction::look_for_definition_in(&mut tx, log, family, task_run_id, deadline);
    let missing_leaf_classes = match look.await? {
        in_transaction::RunLook::Found(name) => {
            roll_back(tx, deadline).await?;
            return Ok(TaskReadOutcome::Found(name));
        }
        in_transaction::RunLook::NotFound {
            missing_leaf_classes,
        } => missing_leaf_classes,
    };
    roll_back(tx, deadline).await?;
    let reason = classify_absent_task_run_on(
        &mut conn,
        log,
        family,
        task_run_id,
        None,
        &missing_leaf_classes,
        deadline,
    )
    .await?;
    Ok(TaskReadOutcome::Absent {
        task_run_id,
        reason,
    })
}

/// Reads a task run's stored input bytes from its `perennial_task_runs_<leaf>`
/// partition, decoding it under the context of its stored input
/// ([`crate::workflow_engine::stored_input`]: a scheduled task run under its
/// schedule's synthetic root, any other under its tree's root; a hook task
/// run's reference resolves to its end hook input text) and preserving
/// [`DecodedValue::Erased`] when the encryption key was erased.
/// `codec_root_override` replaces the root of that context, not its role.
pub async fn read_task_run_input(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    codec: Option<&dyn ValueCodec>,
    codec_root_override: Option<CodecRoot>,
) -> Result<TaskReadOutcome<TaskInputRead>, TaskReadError> {
    let read = TaskRunRead {
        task_run_id,
        known_retention_class_id,
        codec,
        codec_root_override,
    };
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(read.absent(TaskAbsenceReason::RunNotFound));
    };
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let found = look_for_input_in(&mut tx, log, family, read, deadline).await?;
    roll_back(tx, deadline).await?;
    outcome_on(&mut conn, log, family, read, found, deadline).await
}

mod end_read;
pub mod in_transaction;
mod inline_attempt;

#[cfg(any(test, feature = "test-support"))]
pub use in_transaction::test_reads::{assert_reads_as_on_the_pool, detail_in_a_transaction};
#[cfg(any(test, feature = "test-support"))]
pub use in_transaction::END_READ;
use in_transaction::{
    look_for_detail_in_snapshot, look_for_input_in, look_out_of_queue_in, EndsLeaf, OutOfQueue,
    RunLook,
};
pub use in_transaction::{
    read_task_run_definition_in, read_task_run_detail_in, read_task_run_input_in, TaskRunRead,
};
use inline_attempt::InlineLook;
#[cfg(any(test, feature = "test-support"))]
pub use inline_attempt::INLINE_ATTEMPT_STATEMENT;

pub(crate) use end_read::{
    build_task_run_end_probe_sql, read_task_run_end_checked, CheckedEndRead, ExpectedTaskName,
};

/// Probes a task run's live-or-terminal end status (`Pending` vs `Ended` vs
/// `Absent`) of any definition: [`read_task_run_end_checked`].
pub async fn read_task_run_end(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    codec: Option<&dyn ValueCodec>,
    codec_root_override: Option<CodecRoot>,
) -> Result<TaskReadOutcome<TaskEndRead>, TaskReadError> {
    let read = read_task_run_end_checked(
        pool,
        log,
        task_run_id,
        known_retention_class_id,
        codec,
        codec_root_override,
        ExpectedTaskName::Any,
    )
    .await?;
    match read {
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason,
        }),
        TaskReadOutcome::Found(CheckedEndRead::Read(end)) => Ok(TaskReadOutcome::Found(end)),
        TaskReadOutcome::Found(CheckedEndRead::OfAnotherDefinition { found_name }) => {
            Err(ContractBreach::impossible(
                format!("the read of the end of task run {task_run_id}"),
                format!("it asked for any task, and it refused the task {found_name}"),
            )
            .into())
        }
    }
}

/// Reads the ordered attempt history of a task run. Drain releases of an
/// attempt come first (`perennial_attempt_drain_releases_<leaf>`, attempt then
/// release time). Then the superseded rows
/// (`perennial_task_run_superseded_attempts_<leaf>`, `attempt ASC`), then either
/// the live attempt (`perennial_attempt_queue`) or the final attempt on
/// `perennial_task_run_ends_<leaf>`. A missing drain-release leaf is the same
/// absence as a missing superseded leaf.
#[compiled_once]
pub async fn read_task_run_attempts(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    codec: Option<&dyn ValueCodec>,
    codec_root_override: Option<CodecRoot>,
) -> Result<TaskReadOutcome<TaskAttemptsRead>, TaskReadError> {
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason: TaskAbsenceReason::RunNotFound,
        });
    };

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let live_rows = query_in(
        &mut tx,
        log,
        &PROBE_ATTEMPT_QUEUE_BY_ID
            .bind()
            .value(&task_run_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let live_opt = match first_row(live_rows) {
        Some(row) => {
            let (cid, facts) = decode_live_attempt_row(&row)?;
            if known_retention_class_id.is_none_or(|known| known == cid) {
                Some((cid, facts))
            } else {
                None
            }
        }
        None => None,
    };

    let effective_class_filter = live_opt
        .as_ref()
        .map(|(cid, _)| *cid)
        .or(known_retention_class_id);
    let (located, mut missing_leaf_classes) = locate_task_run_class_in(
        &mut tx,
        log,
        family,
        task_run_id,
        effective_class_filter,
        deadline,
    )
    .await?;

    let Some(LocatedTaskRun {
        class_id,
        meta,
        root: default_root,
        facts,
    }) = located
    else {
        roll_back(tx, deadline).await?;
        let reason = classify_absent_task_run_on(
            &mut conn,
            log,
            family,
            task_run_id,
            known_retention_class_id,
            &missing_leaf_classes,
            deadline,
        )
        .await?;
        return Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason,
        });
    };

    let codec_root = codec_root_override.unwrap_or(default_root);
    let sup_leaf = retention_leaf_name(
        "perennial_task_run_superseded_attempts",
        task_run_id,
        class_id,
        meta,
    )?;
    let sup_sql = build_superseded_attempts_by_id_sql(&sup_leaf);
    let mut attempts = match probe_leaf_with_savepoint(
        &mut tx,
        log,
        "history_reads_superseded_attempts_by_id",
        &sup_sql,
        task_run_id,
        class_id,
        deadline,
    )
    .await?
    {
        LeafQueryOutcome::MissingLeaf => {
            missing_leaf_classes.insert(class_id);
            roll_back(tx, deadline).await?;
            let reason = classify_absent_task_run_on(
                &mut conn,
                log,
                family,
                task_run_id,
                Some(class_id),
                &missing_leaf_classes,
                deadline,
            )
            .await?;
            return Ok(TaskReadOutcome::Absent {
                task_run_id,
                reason,
            });
        }
        LeafQueryOutcome::Rows(rows) => {
            let mut entries = Vec::with_capacity(rows.len() + 1);
            for row in &rows {
                entries.push(decode_superseded_attempt_row(row, codec, codec_root)?);
            }
            entries
        }
    };

    if let Some((_, live)) = live_opt {
        attempts.extend(claimed_attempt_entry(&live));
    } else {
        let ends_leaf =
            retention_leaf_name("perennial_task_run_ends", task_run_id, class_id, meta)?;
        let ends_sql = build_task_run_end_by_id_sql(&ends_leaf);
        match probe_leaf_with_savepoint(
            &mut tx,
            log,
            "history_reads_task_run_end_by_id",
            &ends_sql,
            task_run_id,
            class_id,
            deadline,
        )
        .await?
        {
            LeafQueryOutcome::MissingLeaf => {
                missing_leaf_classes.insert(class_id);
                roll_back(tx, deadline).await?;
                let reason = classify_absent_task_run_on(
                    &mut conn,
                    log,
                    family,
                    task_run_id,
                    Some(class_id),
                    &missing_leaf_classes,
                    deadline,
                )
                .await?;
                return Ok(TaskReadOutcome::Absent {
                    task_run_id,
                    reason,
                });
            }
            LeafQueryOutcome::Rows(end_rows) => match end_rows.first() {
                Some(end_row) => {
                    let end = decode_task_run_end_row(end_row, codec, codec_root)?;
                    attempts.extend(final_attempt_entry(end).map_err(BrokerError::from)?);
                }
                None => {
                    let owner = step_owner_of(task_run_id, facts)?;
                    let look = inline_attempt::read_inline_attempt_in(
                        &mut tx,
                        log,
                        task_run_id,
                        owner,
                        class_id,
                        meta,
                        deadline,
                    )
                    .await?;
                    match look {
                        InlineLook::Attempt(inline) => attempts.extend(inline.claimed_entry()),
                        InlineLook::Ended => {
                            let run = format!("task run {task_run_id}");
                            let what = "one snapshot shows no end row, and then its end";
                            return Err(ContractBreach::impossible(run, what).into());
                        }
                    }
                }
            },
        }
    }

    let Some(drains) =
        drain_release_rows_in(&mut tx, log, task_run_id, class_id, meta, deadline).await?
    else {
        missing_leaf_classes.insert(class_id);
        roll_back(tx, deadline).await?;
        let reason = classify_absent_task_run_on(
            &mut conn,
            log,
            family,
            task_run_id,
            Some(class_id),
            &missing_leaf_classes,
            deadline,
        )
        .await?;
        return Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason,
        });
    };
    let attempts = place_drain_releases(drains, attempts);

    roll_back(tx, deadline).await?;
    Ok(TaskReadOutcome::Found(TaskAttemptsRead {
        task_run_id,
        retention_class_id: class_id,
        attempts,
    }))
}

/// The claim of a live attempt that a worker holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AttemptClaim {
    worker_id: i32,
    claim_generation: Option<i64>,
    claimed_at: DateTime<Utc>,
    began_at: Option<DateTime<Utc>>,
}

/// The entry of a live attempt that a worker claimed.
fn live_attempt_entry(
    attempt: i16,
    state: AttemptQueueState,
    claims: i16,
    claim: AttemptClaim,
) -> TaskRunAttemptEntry {
    TaskRunAttemptEntry {
        attempt,
        status: TaskAttemptEntryStatus::Live(state),
        claims,
        worker_id: Some(claim.worker_id),
        claim_generation: claim.claim_generation,
        claimed_at: Some(claim.claimed_at),
        began_at: claim.began_at,
        ended_at: None,
        retry_due_at: None,
        ended_by: None,
        ended_how: None,
        exit_kind: None,
        exit_value: None,
        error_code_id: None,
        error_code: None,
        error_message: None,
        cause: TaskRunEndCause::NoCause,
        error_data: None,
    }
}

/// The entry of the live attempt of a run, once a worker claimed it. An
/// attempt that no worker claimed has no worker and no claim time, so it is no
/// entry of the attempt history.
fn claimed_attempt_entry(live: &LiveAttemptFacts) -> Option<TaskRunAttemptEntry> {
    let (Some(worker_id), Some(claimed_at)) = (live.worker_id, live.claimed_at) else {
        return None;
    };
    Some(live_attempt_entry(
        live.attempt,
        live.state,
        live.claims,
        AttemptClaim {
            worker_id,
            claim_generation: live.claim_generation,
            claimed_at,
            began_at: live.begun_at,
        },
    ))
}

/// The entry of the last attempt of an ended run: none for a run that ended
/// before any attempt began. Pure.
///
/// Errors: [`RowDecodeError::Shape`] for a final attempt without its claim
/// count (CHECK `perennial_task_run_ends_attempt_group` holds them together).
fn final_attempt_entry(
    end: TaskRunEndRecord,
) -> Result<Option<TaskRunAttemptEntry>, RowDecodeError> {
    let Some(final_attempt) = end.final_attempt else {
        return Ok(None);
    };
    let Some(claims) = end.claims else {
        return Err(RowDecodeError::Shape {
            statement: "history_reads_task_run_end_by_id",
            reason: format!(
                "the end of task run {} names final attempt {final_attempt} and no claim count \
                 (CHECK perennial_task_run_ends_attempt_group)",
                end.task_run_id
            ),
        });
    };
    Ok(Some(TaskRunAttemptEntry {
        attempt: final_attempt,
        status: TaskAttemptEntryStatus::Final(end.outcome),
        claims,
        worker_id: end.worker_id,
        claim_generation: end.claim_generation,
        claimed_at: end.claimed_at,
        began_at: end.began_at,
        ended_at: Some(end.ended_at),
        retry_due_at: None,
        ended_by: Some(end.ended_by),
        ended_how: end.ended_how,
        exit_kind: end.exit_kind,
        exit_value: end.exit_value,
        error_code_id: end.error_code_id,
        error_code: end.error_code,
        error_message: end.error_message,
        cause: end.cause,
        error_data: end.error_data,
    }))
}

/// Reads output chunks for a task run attempt, classifying missing leaves
/// (`42P01`) or purged/dropped ranges monotonically into
/// [`TaskAbsenceReason::RunDroppedByRetention`].
pub async fn read_task_run_output_chunks(
    pool: &CorePool,
    log: StatementLog,
    request: &ReadOutputChunksRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<TaskReadOutcome<TaskOutputRead>, TaskReadError> {
    let Some(family) = retention_family_of_task_run_id(request.task_run_id) else {
        return Ok(TaskReadOutcome::Absent {
            task_run_id: request.task_run_id,
            reason: TaskAbsenceReason::RunNotFound,
        });
    };

    match read_output_chunks(pool, log, request, codec).await? {
        ReadOutputOutcome::Chunks {
            chunks,
            has_more,
            attempt_ended,
        } => {
            if chunks.is_empty() && !attempt_ended {
                // Verify the run was not purged from a pinned leaf while returning zero rows.
                let deadline = pool.caller_work_deadline();
                let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
                let mut tx = conn
                    .begin(IsolationLevel::RepeatableRead, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                let (located, missing) = locate_task_run_class_in(
                    &mut tx,
                    log,
                    family,
                    request.task_run_id,
                    Some(request.retention_class_id),
                    deadline,
                )
                .await?;
                roll_back(tx, deadline).await?;
                if located.is_none() {
                    let reason = classify_absent_task_run_on(
                        &mut conn,
                        log,
                        family,
                        request.task_run_id,
                        Some(request.retention_class_id),
                        &missing,
                        deadline,
                    )
                    .await?;
                    return Ok(TaskReadOutcome::Absent {
                        task_run_id: request.task_run_id,
                        reason,
                    });
                }
            }
            Ok(TaskReadOutcome::Found(TaskOutputRead {
                task_run_id: request.task_run_id,
                retention_class_id: request.retention_class_id,
                chunks,
                has_more,
                attempt_ended,
            }))
        }
        ReadOutputOutcome::MissingLeaf { .. } => {
            let deadline = pool.caller_work_deadline();
            let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
            let mut missing = HashSet::new();
            missing.insert(request.retention_class_id);
            let reason = classify_absent_task_run_on(
                &mut conn,
                log,
                family,
                request.task_run_id,
                Some(request.retention_class_id),
                &missing,
                deadline,
            )
            .await?;
            Ok(TaskReadOutcome::Absent {
                task_run_id: request.task_run_id,
                reason,
            })
        }
    }
}

/// Reads one named published value for a task run with monotonic retention-loss
/// absence classification.
pub async fn read_task_run_published_value(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    value_name_id: i32,
    codec: Option<&dyn ValueCodec>,
    codec_root: Option<CodecRoot>,
) -> Result<TaskReadOutcome<TaskPublishedValueRead>, TaskReadError> {
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason: TaskAbsenceReason::RunNotFound,
        });
    };

    match read_published_value(
        pool,
        log,
        task_run_id,
        retention_class_id,
        value_name_id,
        codec,
        codec_root,
    )
    .await?
    {
        ReadPublishedValueOutcome::Found(val) => {
            Ok(TaskReadOutcome::Found(TaskPublishedValueRead::Found(val)))
        }
        ReadPublishedValueOutcome::NotPublishedYet => {
            let deadline = pool.caller_work_deadline();
            let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
            let mut tx = conn
                .begin(IsolationLevel::RepeatableRead, deadline)
                .await
                .map_err(BrokerError::from)?;
            let (located, missing) = locate_task_run_class_in(
                &mut tx,
                log,
                family,
                task_run_id,
                Some(retention_class_id),
                deadline,
            )
            .await?;
            roll_back(tx, deadline).await?;
            if located.is_none() {
                let reason = classify_absent_task_run_on(
                    &mut conn,
                    log,
                    family,
                    task_run_id,
                    Some(retention_class_id),
                    &missing,
                    deadline,
                )
                .await?;
                return Ok(TaskReadOutcome::Absent {
                    task_run_id,
                    reason,
                });
            }
            Ok(TaskReadOutcome::Found(
                TaskPublishedValueRead::NotPublishedYet,
            ))
        }
        ReadPublishedValueOutcome::MissingLeaf { .. } => {
            let deadline = pool.caller_work_deadline();
            let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
            let mut missing = HashSet::new();
            missing.insert(retention_class_id);
            let reason = classify_absent_task_run_on(
                &mut conn,
                log,
                family,
                task_run_id,
                Some(retention_class_id),
                &missing,
                deadline,
            )
            .await?;
            Ok(TaskReadOutcome::Absent {
                task_run_id,
                reason,
            })
        }
    }
}

/// Where the listed task run of `row` waits. Pure.
///
/// Errors: an unknown invocation, or a queue name that disagrees with it.
fn listed_queue(row: &Row, stmt: &'static TypedStatement) -> Result<RunQueue, BrokerError> {
    let shape = |reason| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason,
        })
    };
    let raw: i16 = column(row, stmt, "invocation").map_err(BrokerError::from)?;
    let invocation = InvocationKind::from_db_code(raw)
        .ok_or_else(|| shape(format!("unknown task run invocation {raw}")))?;
    let name: Option<String> = column(row, stmt, "queue_name").map_err(BrokerError::from)?;
    RunQueue::of(invocation, name).map_err(|error| shape(error.to_string()))
}

/// The listed task run of `row`, which selects the columns of a list row by
/// their names.
///
/// Errors: a column that does not decode, or a stored code that is not known.
fn listed_run(row: &Row, stmt: &'static TypedStatement) -> Result<TaskListEntry, BrokerError> {
    let origin_raw: i16 = column(row, stmt, "origin")?;
    let origin = TaskRunOrigin::from_db_code(origin_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason: format!("unknown task run origin {origin_raw}"),
        })
    })?;
    let live_state_raw: Option<i16> = column(row, stmt, "live_state")?;
    let end_outcome_raw: Option<i16> = column(row, stmt, "end_outcome")?;

    let end_outcome = match end_outcome_raw {
        None => None,
        Some(raw) => Some(RunEndKind::from_db_code(raw).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: stmt.name(),
                reason: format!("unknown task run end outcome {raw}"),
            })
        })?),
    };

    let state_code = match (live_state_raw, end_outcome) {
        (Some(raw), _) => AttemptQueueState::from_db_code(raw)
            .ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: stmt.name(),
                    reason: format!("unknown live queue state {raw}"),
                })
            })?
            .public_state_code(),
        (None, Some(_)) => TaskRunStateCode::Ended,
        (None, None) => TaskRunStateCode::Waiting,
    };

    Ok(TaskListEntry {
        task_run_id: column(row, stmt, "id")?,
        retention_class_id: column(row, stmt, "retention_class_id")?,
        task_name_id: column(row, stmt, "task_name_id")?,
        task_name: column(row, stmt, "task_name")?,
        queue: listed_queue(row, stmt)?,
        attempt: column(row, stmt, "attempt")?,
        worker_id: column(row, stmt, "worker_id")?,
        claimed_at: column(row, stmt, "claimed_at")?,
        began_at: column(row, stmt, "began_at")?,
        error_code: column(row, stmt, "error_code")?,
        origin,
        priority: column(row, stmt, "priority")?,
        max_attempts: column(row, stmt, "max_attempts")?,
        sent_at: column(row, stmt, "sent_at")?,
        due_at: column(row, stmt, "due_at")?,
        deadline: column(row, stmt, "deadline")?,
        state_code,
        end_outcome,
        ended_at: column(row, stmt, "ended_at")?,
        rerun_of_task_run_id: column(row, stmt, "rerun_of_task_run_id")?,
        rerun_root_task_run_id: column(row, stmt, "rerun_root_task_run_id")?,
    })
}

/// One of the newest task runs, with the wait that its public state hides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecentTaskRun {
    pub run: TaskListEntry,
    /// Whether the run waits for a place of its run limit.
    pub waits_for_place: bool,
    /// The database time of the read, the same for every run of it.
    pub as_of: DateTime<Utc>,
}

/// Reads the newest `limit` task runs, newest first: one statement, and one
/// probe of the queue and of the ends for each run, whatever the size of the
/// tables.
///
/// Errors: a failed checkout or statement, or a row that does not decode.
pub async fn read_recent_task_runs(
    pool: &CorePool,
    log: StatementLog,
    limit: u32,
) -> Result<Vec<RecentTaskRun>, BrokerError> {
    let stmt = &LIST_RECENT_TASK_RUNS;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, stmt, deadline).await?;
    let limit = i64::from(limit);
    let bound = stmt.bind().value(&limit).finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    rows.iter()
        .map(|row| {
            let live_state: Option<i16> = column(row, stmt, "live_state")?;
            let waits_for_place = live_state.and_then(AttemptQueueState::from_db_code)
                == Some(AttemptQueueState::WaitsForLimitPlace);
            Ok(RecentTaskRun {
                run: listed_run(row, stmt)?,
                waits_for_place,
                as_of: column(row, stmt, "as_of")?,
            })
        })
        .collect()
}

/// Lists task runs using bounded keyset pagination (`1..=PAGE_MAXIMUM = 1,000`),
/// ordered descending by `(task_run_id DESC, retention_class_id DESC)`.
///
/// A page of a list with a filter looks at [`LIVE_SCAN_MAXIMUM`] entries at most. It can hold
/// fewer runs than its size, or none, and still have a next page: `has_more` tells that, not
/// the count of its entries.
pub async fn list_task_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &TaskListPageRequest,
) -> Result<TaskListPage, TaskReadError> {
    list_task_runs_within(pool, log, request, LIVE_SCAN_MAXIMUM).await
}

/// [`list_task_runs`], with `scan_maximum` as the most entries that a page of a live or a
/// filtered list looks at.
async fn list_task_runs_within(
    pool: &CorePool,
    log: StatementLog,
    request: &TaskListPageRequest,
    scan_maximum: usize,
) -> Result<TaskListPage, TaskReadError> {
    request.validate()?;
    let fetch_limit = i64::try_from(request.size.saturating_add(1)).unwrap_or(1_001);
    let origin_code = request.origin.map(TaskRunOrigin::to_db_code);
    let (start_id, start_class) = request.after.map_or((Uuid::max(), i16::MAX), |cursor| {
        (cursor.task_run_id, cursor.retention_class_id)
    });
    let has_filter = request.task_name.is_some()
        || request.retention_class_id.is_some()
        || origin_code.is_some();
    // With no filter the first entries are the page, so the scan needs no more of them.
    let scan_limit = match has_filter {
        true => i64::try_from(scan_maximum).unwrap_or(10_000),
        false => fetch_limit,
    };

    let deadline = pool.caller_work_deadline();
    if !request.live_only && !has_filter {
        let stmt = &LIST_TASK_RUNS_ALL;
        let mut conn = checkout_batch(pool, stmt, deadline).await?;
        let bound = stmt
            .bind()
            .value(&start_id)
            .value(&start_class)
            .value(&fetch_limit)
            .finish();
        let rows = read_on(&mut conn, log, &bound, deadline)
            .await
            .map_err(BrokerError::from)?;
        return page_of_runs(rows.iter(), stmt, request.size);
    }
    let stmt = match request.live_only {
        true => &LIST_TASK_RUNS_LIVE_ONLY,
        false => &LIST_TASK_RUNS_FILTERED,
    };
    let mut conn = checkout_batch(pool, stmt, deadline).await?;
    let bound = stmt
        .bind()
        .value(&request.task_name)
        .value(&request.retention_class_id)
        .value(&origin_code)
        .value(&start_id)
        .value(&start_class)
        .value(&fetch_limit)
        .value(&scan_limit)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    page_within_a_scan(&rows, stmt, request.size)
}

/// The page of `rows`, which hold one run more than `size` when there is a next page.
fn page_of_runs<'a>(
    rows: impl ExactSizeIterator<Item = &'a Row>,
    stmt: &'static TypedStatement,
    size: usize,
) -> Result<TaskListPage, TaskReadError> {
    let has_more = rows.len() > size;
    let entries = rows
        .take(size)
        .map(|row| listed_run(row, stmt))
        .collect::<Result<Vec<_>, _>>()?;
    let next_cursor = entries
        .last()
        .filter(|_| has_more)
        .map(|last| TaskListCursor {
            task_run_id: last.task_run_id,
            retention_class_id: last.retention_class_id,
        });
    Ok(TaskListPage {
        entries,
        next_cursor,
        has_more,
    })
}

/// The page of the rows of [`LIST_TASK_RUNS_FILTERED`] or [`LIST_TASK_RUNS_LIVE_ONLY`]. A page
/// that stops at its bound, and not at the end of the list, goes on below the last entry that
/// it looked at.
fn page_within_a_scan(
    rows: &[Row],
    stmt: &'static TypedStatement,
    size: usize,
) -> Result<TaskListPage, TaskReadError> {
    let Some(first) = rows.first() else {
        return Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason: "the page has no row, and an empty page has one".to_owned(),
        })
        .into());
    };
    let scan_end_id: Option<Uuid> =
        column(first, stmt, "scan_end_id").map_err(BrokerError::from)?;
    let scan_end_class: Option<i16> =
        column(first, stmt, "scan_end_class").map_err(BrokerError::from)?;
    let first_run: Option<Uuid> = column(first, stmt, "id").map_err(BrokerError::from)?;
    let runs = match first_run {
        Some(_) => rows,
        None => &[],
    };
    let page = page_of_runs(runs.iter(), stmt, size)?;
    match (page.has_more, scan_end_id, scan_end_class) {
        (false, Some(task_run_id), Some(retention_class_id)) => Ok(TaskListPage {
            next_cursor: Some(TaskListCursor {
                task_run_id,
                retention_class_id,
            }),
            has_more: true,
            ..page
        }),
        (true, _, _) | (false, None, _) | (false, Some(_), None) => Ok(page),
    }
}

/// Looks up the active task run recorded for `(task_name, key)` directly from
/// `perennial_idempotency_keys` by its primary key (`key_digest`).
///
/// Returns [`KeyedTaskRunRead::Found`] while the run is open, within its
/// finite post-end `keep` window, or retained indefinitely (`keep IS NULL`),
/// even after the run's fact partition leaf has been dropped. Returns
/// [`KeyedTaskRunRead::NoKeyRow`] when no row exists or the finite keep window
/// has elapsed.
pub async fn read_task_run_for_key(
    pool: &CorePool,
    log: StatementLog,
    task_name: &str,
    key: &str,
) -> Result<KeyedTaskRunRead, TaskReadError> {
    let name_len = task_name.len();
    if name_len == 0 || name_len > DEFINITION_NAME_MAX_BYTES {
        return Err(TaskReadError::InvalidTaskName {
            actual_bytes: name_len,
        });
    }
    let key_len = key.len();
    if key_len == 0 || key_len > KEY_TEXT_PLAIN_MAXIMUM {
        return Err(TaskReadError::InvalidKey {
            actual_bytes: key_len,
        });
    }

    let key_digest = task_key_digest(task_name, key);
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PROBE_TASK_KEY_ROW, deadline).await?;
    let stmt = PROBE_TASK_KEY_ROW.bind().value(&key_digest).finish();
    let rows = read_on(&mut conn, log, &stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Ok(KeyedTaskRunRead::NoKeyRow);
    };

    let subject_kind: i16 =
        column(&row, &PROBE_TASK_KEY_ROW, "subject_kind").map_err(BrokerError::from)?;
    let still_active: bool =
        column(&row, &PROBE_TASK_KEY_ROW, "still_active").map_err(BrokerError::from)?;
    if subject_kind != 1 || !still_active {
        return Ok(KeyedTaskRunRead::NoKeyRow);
    }

    let task_run_id: Uuid =
        column(&row, &PROBE_TASK_KEY_ROW, "subject_id").map_err(BrokerError::from)?;
    let end_kind_raw: Option<i16> =
        column(&row, &PROBE_TASK_KEY_ROW, "end_kind").map_err(BrokerError::from)?;
    let end_kind = match end_kind_raw {
        None => None,
        Some(raw) => Some(RunEndKind::from_db_code(raw).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: PROBE_TASK_KEY_ROW.name(),
                reason: format!("unknown task run end_kind {raw}"),
            })
        })?),
    };
    let kept_until: Option<DateTime<Utc>> =
        column(&row, &PROBE_TASK_KEY_ROW, "kept_until").map_err(BrokerError::from)?;

    Ok(KeyedTaskRunRead::Found {
        task_run_id,
        end_kind,
        kept_until,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use chrono::Utc;
    use serde_json::Value;
    use uuid::Uuid;

    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::broker::output_chunks::{
        append_output_chunk, AppendOutputChunkRequest, OutputChunkData,
    };
    use crate::broker::partition_maintenance::{
        close_eligible_ranges, drop_expired_ranges, ensure_partition_coverage,
    };
    use crate::broker::published_values::{
        publish_task_value, PublishTaskValueRequest, PublishedValueData,
    };
    use crate::history::commands::{CloseOptions, CoverageOptions, DropOptions};
    use crate::history::ddl::runtime_names::period_leaf_name;
    use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::history::identity::uuid7::mint_task_id_at;
    use crate::history::periods::aligned_range_for_date;
    use crate::test_support::partitions::covered_task_range;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_model::core::lifecycle::AttemptFence;
    use perennial_core_model::core::value_codec::encode_stored_bytes;

    struct ToggleEraseCodec {
        key: u8,
        erased: AtomicBool,
    }

    impl ToggleEraseCodec {
        fn new(key: u8) -> Self {
            Self {
                key,
                erased: AtomicBool::new(false),
            }
        }
    }

    impl ValueCodec for ToggleEraseCodec {
        fn encode(&self, plain: &[u8], ctx: &CodecContext) -> Vec<u8> {
            let salt = self.key ^ ctx.root.uuid().as_bytes()[15];
            plain.iter().map(|b| b ^ salt).collect()
        }

        fn decode(&self, encoded: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
            if self.erased.load(Ordering::SeqCst) {
                return None;
            }
            let salt = self.key ^ ctx.root.uuid().as_bytes()[15];
            Some(encoded.iter().map(|b| b ^ salt).collect())
        }
    }

    fn plan_contains_node_on_relation(plan: &Value, node_type: &str, relation: &str) -> bool {
        let matches_here = plan.get("Node Type").and_then(Value::as_str) == Some(node_type)
            && plan.get("Relation Name").and_then(Value::as_str) == Some(relation);
        if matches_here {
            return true;
        }
        if let Some(children) = plan.get("Plans").and_then(Value::as_array) {
            return children
                .iter()
                .any(|child| plan_contains_node_on_relation(child, node_type, relation));
        }
        false
    }

    async fn seed_error_code(fx: &TaskSendFixture, id: i32, code: &str) {
        sql::query(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(id)
        .bind(code)
        .execute(&fx.pool)
        .await
        .unwrap();
    }

    async fn send_plain(
        fx: &TaskSendFixture,
        class_id: i16,
        plain_input: &[u8],
        cfg: &PrepareSendConfig<'_>,
    ) -> Uuid {
        let mut item = TaskSendItem::new("plain_task", class_id, plain_input.to_vec());
        item.max_attempts = 3;
        let prepared = prepare_task_send(&item, cfg).unwrap();
        match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    async fn mark_begun(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
        sql::query_scalar(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1 \
             RETURNING claim_generation",
        )
        .bind(task_run_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn leaf_named_reads_cover_live_superseded_ended_output_published_and_erased_codec() {
        let fx = TaskSendFixture::new().await;
        seed_error_code(&fx, 9201, "RETRY_ME").await;
        let codec = ToggleEraseCodec::new(0x4B);
        let cfg = PrepareSendConfig::default().with_codec(&codec);

        // Register a task published value slot.
        sql::query(
            "INSERT INTO perennial.perennial_value_names (value_name_id, owner_kind, task_name_id, name) \
             VALUES (501, 1, $1, 'progress') ON CONFLICT DO NOTHING",
        )
        .bind(fx.ids.task_names["plain_task"])
        .execute(&fx.pool)
        .await
        .unwrap();

        let run_id = send_plain(&fx, fx.period_14d_class, b"{\"job\":7}", &cfg).await;

        // 1. Live waiting detail read (with known_retention_class_id = None -> multi-class discovery).
        let TaskReadOutcome::Found(live_detail) = read_task_run_detail(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected live detail");
        };
        assert_eq!(live_detail.run.task_name, "plain_task");
        assert_eq!(live_detail.run.origin, TaskRunOrigin::Send);
        assert!(matches!(
            live_detail.state,
            TaskRunLifecycleState::Live(ref live)
                if live.state == AttemptQueueState::Waiting
                    && live.state_code == TaskRunStateCode::Waiting
        ));
        assert_reads_as_on_the_pool(&fx.core, run_id, None, Some(&codec)).await;

        // 2. Begin attempt 1, write output chunk + published value, then retry (creates superseded attempt 1).
        let gen1 = mark_begun(&fx, run_id).await;
        let fence1 = AttemptFence::new(run_id, gen1, fx.ids.worker_id, 1).unwrap();
        let out_res = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence: fence1,
                retention_class_id: fx.period_14d_class,
                data: b"chunk-1".to_vec(),
                codec_root: CodecRoot::task_run(fence1.task_run_id),
                limit: perennial_core_model::core::task::OutputLimit::Unlimited,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert!(matches!(
            out_res,
            crate::broker::output_chunks::AppendOutputOutcome::Appended { seq: 1, .. }
        ));

        let pub_res = publish_task_value(
            &fx.core,
            StatementLog::Off,
            crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence: fence1,
                retention_class_id: fx.period_14d_class,
                value_name_id: 501,
                value: b"{\"pct\":50}".to_vec(),
                codec_root: CodecRoot::task_run(fence1.task_run_id),
                stored_value_limit: None,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert!(matches!(
            pub_res,
            crate::broker::published_values::PublishTaskValueOutcome::Published {
                publish_count: 1,
                ..
            }
        ));

        let err_data_1 = encode_stored_bytes(
            Some(&codec),
            b"{\"attempt\":1}",
            &CodecContext::new(CodecRole::ErrorData, CodecRoot::task_run(run_id)),
            None,
        )
        .unwrap();
        let (retry_status, next_attempt): (String, Option<i16>) = sql::query_as(
            "SELECT write_status, next_attempt FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, p_outcome => 2::smallint, \
                 p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                 p_ended_how => 19::smallint, p_error_code => 'RETRY_ME', \
                 p_error_message => 'transient', p_error_data => $5, \
                 p_retry => true, p_retry_delay => interval '0 seconds' \
             )",
        )
        .bind(run_id)
        .bind(fx.period_14d_class)
        .bind(fx.ids.worker_id)
        .bind(gen1)
        .bind(&err_data_1)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(retry_status, "APPLIED");
        assert_eq!(next_attempt, Some(2));

        // Attempt 2 is live and no worker claimed it: the history holds [Superseded(1)] only.
        let TaskReadOutcome::Found(live_attempts) = read_task_run_attempts(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected attempts");
        };
        assert_eq!(live_attempts.attempts.len(), 1);
        assert_eq!(live_attempts.attempts[0].attempt, 1);
        assert_eq!(
            live_attempts.attempts[0].status,
            TaskAttemptEntryStatus::Superseded
        );
        assert_eq!(
            live_attempts.attempts[0].error_data,
            Some(DecodedValue::Decoded(b"{\"attempt\":1}".to_vec()))
        );

        // 3. Begin attempt 2 and complete with codec-encoded output.
        let gen2 = mark_begun(&fx, run_id).await;
        let encoded_output = encode_stored_bytes(
            Some(&codec),
            b"{\"result\":\"ok\"}",
            &CodecContext::new(CodecRole::Output, CodecRoot::task_run(run_id)),
            None,
        )
        .unwrap();
        let end_status: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                 p_worker_id => $3, p_claim_generation => $4, p_attempt => 2::smallint, \
                 p_ended_how => 19::smallint, p_result => $5 \
             )",
        )
        .bind(run_id)
        .bind(fx.period_14d_class)
        .bind(fx.ids.worker_id)
        .bind(gen2)
        .bind(&encoded_output)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(end_status, "APPLIED");

        // Verify ended detail, input, attempts, output chunks, and published values decode cleanly.
        let TaskReadOutcome::Found(ended_detail) = read_task_run_detail(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected ended detail");
        };
        match &ended_detail.state {
            TaskRunLifecycleState::Ended(end) => {
                assert_eq!(end.outcome, RunEndKind::Completed);
                assert_eq!(end.final_attempt, Some(2));
                assert_eq!(
                    end.result,
                    Some(DecodedValue::Decoded(b"{\"result\":\"ok\"}".to_vec()))
                );
            }
            other => panic!("expected Ended, got {other:?}"),
        }
        assert_reads_as_on_the_pool(&fx.core, run_id, None, Some(&codec)).await;

        let TaskReadOutcome::Found(input_read) = read_task_run_input(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected input read");
        };
        assert_eq!(
            input_read.input,
            DecodedValue::Decoded(b"{\"job\":7}".to_vec())
        );

        let TaskReadOutcome::Found(final_attempts) = read_task_run_attempts(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected final attempts");
        };
        assert_eq!(final_attempts.attempts.len(), 2);
        assert_eq!(
            final_attempts.attempts[1].status,
            TaskAttemptEntryStatus::Final(RunEndKind::Completed)
        );

        let TaskReadOutcome::Found(out_page) = read_task_run_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest::new(run_id, fx.period_14d_class, 1, 0),
            Some(&codec),
        )
        .await
        .unwrap() else {
            panic!("expected output chunks");
        };
        assert!(out_page.attempt_ended);
        assert_eq!(out_page.chunks.len(), 1);
        assert_eq!(
            out_page.chunks[0].data,
            OutputChunkData::Decoded(b"chunk-1".to_vec())
        );

        let TaskReadOutcome::Found(TaskPublishedValueRead::Found(pub_val)) =
            read_task_run_published_value(
                &fx.core,
                StatementLog::Off,
                run_id,
                fx.period_14d_class,
                501,
                Some(&codec),
                None,
            )
            .await
            .unwrap()
        else {
            panic!("expected published value");
        };
        assert_eq!(
            pub_val.value,
            PublishedValueData::Decoded(b"{\"pct\":50}".to_vec())
        );

        // 4. Erase key -> reads still succeed structurally and return Erased(...)!
        codec.erased.store(true, Ordering::SeqCst);
        let TaskReadOutcome::Found(erased_in) = read_task_run_input(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected input read with erased payload");
        };
        assert!(matches!(erased_in.input, DecodedValue::Erased(_)));
        assert_reads_as_on_the_pool(&fx.core, run_id, None, Some(&codec)).await;

        let TaskReadOutcome::Found(TaskEndRead::Ended(erased_end)) = read_task_run_end(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected ended read with erased output");
        };
        assert!(matches!(erased_end.result, Some(DecodedValue::Erased(_))));

        let TaskReadOutcome::Found(erased_attempts) = read_task_run_attempts(
            &fx.core,
            StatementLog::Off,
            run_id,
            None,
            Some(&codec),
            None,
        )
        .await
        .unwrap() else {
            panic!("expected attempts with erased error_data");
        };
        assert!(matches!(
            erased_attempts.attempts[0].error_data,
            Some(DecodedValue::Erased(_))
        ));
    }

    #[tokio::test]
    async fn retention_absence_handles_42p01_pinned_purge_open_closed_and_forever_precedence() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // Unknown UUID inside currently open period range -> RunNotFoundMayStillCommit.
        let db_now: DateTime<Utc> = sql::query_scalar("SELECT perennial.perennial_now()")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        let phantom_open = mint_task_id_at(db_now.timestamp_millis()).unwrap();
        assert_eq!(
            read_task_run_detail(&fx.core, StatementLog::Off, phantom_open, None, None, None)
                .await
                .unwrap(),
            TaskReadOutcome::Absent {
                task_run_id: phantom_open,
                reason: TaskAbsenceReason::RunNotFoundMayStillCommit,
            }
        );
        assert_reads_as_on_the_pool(&fx.core, phantom_open, None, None).await;

        // Create runs across period_14d, period_30d (for closed/unpurged & pinned-purge checks),
        // and forever classes before advancing the clock, then end all three.
        let period_id = send_plain(&fx, fx.period_14d_class, b"{\"p\":1}", &cfg).await;
        let purged_id = send_plain(&fx, fx.period_30d_class, b"{\"purged\":true}", &cfg).await;
        let forever_id = send_plain(&fx, fx.forever_class, b"{\"f\":1}", &cfg).await;
        for (id, cid) in [
            (period_id, fx.period_14d_class),
            (purged_id, fx.period_30d_class),
            (forever_id, fx.forever_class),
        ] {
            let gen = mark_begun(&fx, id).await;
            let _: String = sql::query_scalar(
                "SELECT write_status FROM perennial.perennial_end_task_run( \
                     p_task_run_id => $1, p_retention_class_id => $2, \
                     p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                     p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                     p_ended_how => 19::smallint, p_result => $5 \
                 )",
            )
            .bind(id)
            .bind(cid)
            .bind(fx.ids.worker_id)
            .bind(gen)
            .bind(&b"\x00ok"[..])
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        }

        // Step 1: advance past both 1d and 7d range upper bounds and close eligible ranges.
        fx.advance_clock(Duration::from_secs(8 * 86_400)).await;
        let _ = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
            .await
            .unwrap();
        // Step 2: advance past 14d retention (but still inside 30d retention) and drop period_14d leaf.
        fx.advance_clock(Duration::from_secs(15 * 86_400)).await;
        let _ = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
            .await
            .unwrap();

        // Period run -> RunDroppedByRetention across detail, end, input, output, published reads!
        assert_eq!(
            read_task_run_detail(&fx.core, StatementLog::Off, period_id, None, None, None)
                .await
                .unwrap(),
            TaskReadOutcome::Absent {
                task_run_id: period_id,
                reason: TaskAbsenceReason::RunDroppedByRetention,
            }
        );
        assert_eq!(
            read_task_run_end(&fx.core, StatementLog::Off, period_id, None, None, None)
                .await
                .unwrap(),
            TaskReadOutcome::Absent {
                task_run_id: period_id,
                reason: TaskAbsenceReason::RunDroppedByRetention,
            }
        );
        assert_eq!(
            read_task_run_output_chunks(
                &fx.core,
                StatementLog::Off,
                &ReadOutputChunksRequest::new(period_id, fx.period_14d_class, 1, 0),
                None,
            )
            .await
            .unwrap(),
            TaskReadOutcome::Absent {
                task_run_id: period_id,
                reason: TaskAbsenceReason::RunDroppedByRetention,
            }
        );

        assert_reads_as_on_the_pool(&fx.core, period_id, None, None).await;

        // Multi-class precedence: forever_id lives in forever_class while period_14d leaf
        // at the same timestamp was dropped (42P01) -> MUST still return Found!
        assert!(matches!(
            read_task_run_detail(&fx.core, StatementLog::Off, forever_id, None, None, None)
                .await
                .unwrap(),
            TaskReadOutcome::Found(_)
        ));
        assert_reads_as_on_the_pool(&fx.core, forever_id, None, None).await;

        // Closed UNPURGED range (`state = 2, purged_at IS NULL` in period_30d_class) -> RunNotFound.
        let unpurged_phantom = mint_task_id_at(db_now.timestamp_millis()).unwrap();
        assert_eq!(
            read_task_run_detail(
                &fx.core,
                StatementLog::Off,
                unpurged_phantom,
                Some(fx.period_30d_class),
                None,
                None
            )
            .await
            .unwrap(),
            TaskReadOutcome::Absent {
                task_run_id: unpurged_phantom,
                reason: TaskAbsenceReason::RunNotFound,
            }
        );
        assert_reads_as_on_the_pool(&fx.core, unpurged_phantom, Some(fx.period_30d_class), None)
            .await;

        // Pinned-leaf purge (`state = 2, purged_at IS NOT NULL`) -> RunDroppedByRetention.
        let lower_id: Uuid = sql::query_scalar(
            "SELECT lower_id FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
        )
        .bind(fx.period_30d_class)
        .bind(purged_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        let lower_date = crate::history::periods::uuid_utc_date(lower_id).unwrap();
        let runs_leaf =
            period_leaf_name("perennial_task_runs", fx.period_30d_class, lower_date).unwrap();
        let ends_leaf =
            period_leaf_name("perennial_task_run_ends", fx.period_30d_class, lower_date).unwrap();
        sql::query(&format!(
            "DELETE FROM perennial.{} WHERE task_run_id = $1 AND retention_class_id = $2",
            ends_leaf.as_str()
        ))
        .bind(purged_id)
        .bind(fx.period_30d_class)
        .execute(&fx.pool)
        .await
        .unwrap();
        sql::query(&format!(
            "DELETE FROM perennial.{} WHERE id = $1 AND retention_class_id = $2",
            runs_leaf.as_str()
        ))
        .bind(purged_id)
        .bind(fx.period_30d_class)
        .execute(&fx.pool)
        .await
        .unwrap();
        sql::query(
            "UPDATE perennial.perennial_partition_ranges \
             SET purged_at = perennial.perennial_now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
        )
        .bind(fx.period_30d_class)
        .bind(purged_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        assert_eq!(
            read_task_run_detail(
                &fx.core,
                StatementLog::Off,
                purged_id,
                Some(fx.period_30d_class),
                None,
                None
            )
            .await
            .unwrap(),
            TaskReadOutcome::Absent {
                task_run_id: purged_id,
                reason: TaskAbsenceReason::RunDroppedByRetention,
            }
        );
        assert_reads_as_on_the_pool(&fx.core, purged_id, Some(fx.period_30d_class), None).await;
    }

    #[tokio::test]
    async fn explain_under_force_generic_plan_uses_index_scan_with_zero_seqscan_on_unanalyzed_leaves(
    ) {
        let fx = TaskSendFixture::new().await;
        let db_now: DateTime<Utc> = sql::query_scalar("SELECT perennial.perennial_now()")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        let sample_id = mint_task_id_at(db_now.timestamp_millis()).unwrap();
        let (lower_date, _) = aligned_range_for_date(db_now.date_naive(), 1);

        let runs_leaf =
            period_leaf_name("perennial_task_runs", fx.period_14d_class, lower_date).unwrap();
        let ends_leaf =
            period_leaf_name("perennial_task_run_ends", fx.period_14d_class, lower_date).unwrap();
        let sup_leaf = period_leaf_name(
            "perennial_task_run_superseded_attempts",
            fx.period_14d_class,
            lower_date,
        )
        .unwrap();

        let (client, connection) = tokio_postgres::connect(fx.pool.url(), tokio_postgres::NoTls)
            .await
            .unwrap();
        let handle = tokio::spawn(async move {
            let _ = connection.await;
        });

        // Force generic plan on an unanalyzed leaf table!
        client
            .batch_execute("SET plan_cache_mode = force_generic_plan;")
            .await
            .unwrap();

        let cases = [
            (
                "p_runs",
                runs_leaf.as_str(),
                build_task_run_by_id_sql(runs_leaf.as_str()),
            ),
            (
                "p_ends",
                ends_leaf.as_str(),
                build_task_run_end_by_id_sql(ends_leaf.as_str()),
            ),
            (
                "p_sup",
                sup_leaf.as_str(),
                build_superseded_attempts_by_id_sql(sup_leaf.as_str()),
            ),
        ];

        for (prep_name, leaf_rel, sql_text) in cases {
            client
                .batch_execute(&format!(
                    "PREPARE {prep_name} (uuid, smallint) AS {sql_text};"
                ))
                .await
                .unwrap();
            let explain_row = client
                .query_one(
                    &format!(
                        "EXPLAIN (FORMAT JSON) EXECUTE {prep_name} ('{}'::uuid, {}::smallint)",
                        sample_id, fx.period_14d_class
                    ),
                    &[],
                )
                .await
                .unwrap();
            let explain_json: Value = explain_row.get(0);
            let plan = &explain_json[0]["Plan"];

            assert!(
                !plan_contains_node_on_relation(plan, "Seq Scan", leaf_rel),
                "generic plan for {prep_name} fell back to Seq Scan on unanalyzed leaf {leaf_rel}: {plan}"
            );
            assert!(
                plan_contains_node_on_relation(plan, "Index Scan", leaf_rel)
                    || plan_contains_node_on_relation(plan, "Index Only Scan", leaf_rel),
                "generic plan for {prep_name} must use Index Scan on leaf {leaf_rel}: {plan}"
            );
        }

        drop(client);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn the_list_shows_the_error_code_and_the_attempt_of_a_failed_run() {
        let fx = TaskSendFixture::new().await;
        seed_error_code(&fx, 9201, "CARD_DECLINED").await;
        let config = PrepareSendConfig::default();
        let id = send_plain(&fx, fx.period_14d_class, b"{}", &config).await;
        let generation = mark_begun(&fx, id).await;
        let status: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, p_outcome => 2::smallint, \
                 p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                 p_ended_how => 19::smallint, p_error_code => 'CARD_DECLINED', \
                 p_error_message => 'declined' \
             )",
        )
        .bind(id)
        .bind(fx.period_14d_class)
        .bind(fx.ids.worker_id)
        .bind(generation)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(status, "APPLIED");

        let page = list_task_runs(
            &fx.core,
            StatementLog::Off,
            &TaskListPageRequest::first(10).unwrap(),
        )
        .await
        .unwrap();

        let run = &page.entries[0];
        assert_eq!(run.error_code.as_deref(), Some("CARD_DECLINED"));
        assert_eq!(
            (run.attempt, run.worker_id),
            (Some(1), Some(fx.ids.worker_id))
        );
    }

    #[tokio::test]
    async fn paginated_task_run_listing_walks_keyset_cursors_and_filters_cleanly() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        let mut created = Vec::new();
        for i in 0..5 {
            let id = send_plain(
                &fx,
                fx.period_14d_class,
                format!("{{\"i\":{i}}}").as_bytes(),
                &cfg,
            )
            .await;
            created.push(id);
        }
        // End the first 2 so we have 3 live and 2 ended runs.
        for &id in &created[..2] {
            let gen = mark_begun(&fx, id).await;
            let _: String = sql::query_scalar(
                "SELECT write_status FROM perennial.perennial_end_task_run( \
                     p_task_run_id => $1, p_retention_class_id => $2, \
                     p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                     p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                     p_ended_how => 19::smallint, p_result => $5 \
                 )",
            )
            .bind(id)
            .bind(fx.period_14d_class)
            .bind(fx.ids.worker_id)
            .bind(gen)
            .bind(&b"\x00done"[..])
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        }

        // Walk all 5 runs 2 at a time using opaque pc_... cursors.
        let mut seen = Vec::new();
        let mut req = TaskListPageRequest::first(2)
            .unwrap()
            .with_task_name("plain_task");
        loop {
            let page = list_task_runs(&fx.core, StatementLog::Off, &req)
                .await
                .unwrap();
            seen.extend(page.entries.iter().map(|e| e.task_run_id));
            if let Some(cursor) = page.next_cursor {
                assert!(page.has_more);
                let text = cursor.to_text().unwrap();
                let parsed = TaskListCursor::parse(&text).unwrap();
                req = TaskListPageRequest::after(parsed, 2)
                    .unwrap()
                    .with_task_name("plain_task");
            } else {
                assert!(!page.has_more);
                break;
            }
        }
        assert_eq!(seen.len(), 5);
        // Descending order by task_run_id.
        let mut expected_desc = created.clone();
        expected_desc.reverse();
        assert_eq!(seen, expected_desc);

        let whole = list_task_runs(
            &fx.core,
            StatementLog::Off,
            &TaskListPageRequest::first(10).unwrap(),
        )
        .await
        .unwrap();
        let (waiting, ended) = (&whole.entries[0], &whole.entries[4]);
        assert_eq!(waiting.queue, RunQueue::Named("default".to_owned()));
        assert_eq!((waiting.attempt, waiting.worker_id), (Some(1), None));
        assert_eq!((waiting.claimed_at, waiting.began_at), (None, None));
        assert_eq!(
            (ended.attempt, ended.worker_id),
            (Some(1), Some(fx.ids.worker_id))
        );
        assert!(ended.claimed_at.is_some() && ended.began_at.is_some());
        assert_eq!(ended.error_code, None);

        // Live-only filter returns only the 3 live runs.
        let live_page = list_task_runs(
            &fx.core,
            StatementLog::Off,
            &TaskListPageRequest::first(10).unwrap().with_live_only(true),
        )
        .await
        .unwrap();
        assert_eq!(live_page.entries.len(), 3);
        assert!(!live_page.has_more);
        assert!(live_page
            .entries
            .iter()
            .all(|e| e.state_code == TaskRunStateCode::Waiting && e.end_outcome.is_none()));
    }

    /// The columns of `perennial.<table>` but for `changed`, as a list for a copy of a row.
    async fn columns_but(client: &tokio_postgres::Client, table: &str, changed: &[&str]) -> String {
        client
            .query_one(
                "SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum) FROM pg_attribute \
                 WHERE attrelid = ('perennial.' || $1::text)::regclass AND attnum > 0 \
                   AND NOT attisdropped AND attname <> ALL ($2::text[])",
                &[&table, &changed],
            )
            .await
            .expect("the columns of a table")
            .get(0)
    }

    /// Copies the first run `count` times, with newer ids, as runs of the task `task_name_id`.
    /// The partition range and the ids are of one instant.
    async fn copy_runs(
        fx: &TaskSendFixture,
        client: &tokio_postgres::Client,
        count: usize,
        task_name_id: i32,
    ) {
        let now = Utc::now();
        let covered = covered_task_range(&fx.core, fx.period_14d_class, now).await;
        assert_eq!(covered.retention_class_id, fx.period_14d_class);
        let ids: Vec<Uuid> = (0..count)
            .map(|_| mint_task_id_at(now.timestamp_millis()).expect("an id of now"))
            .collect();
        let columns = columns_but(client, "perennial_task_runs", &["id", "task_name_id"]).await;
        let sql = format!(
            "INSERT INTO perennial.perennial_task_runs (id, task_name_id, {columns}) \
             SELECT made.new_id, $2, {columns} \
             FROM (SELECT * FROM perennial.perennial_task_runs ORDER BY id LIMIT 1) first, \
                  unnest($1::uuid[]) AS made(new_id)"
        );
        let copied = client
            .execute(&sql, &[&ids, &task_name_id])
            .await
            .expect("copy the run");
        assert_eq!(usize::try_from(copied).ok(), Some(count));
    }

    /// Registers the task `name` with the options of `plain_task`, and gives its id.
    async fn copy_task_name(client: &tokio_postgres::Client, name: &str) -> i32 {
        let columns = columns_but(client, "perennial_task_names", &["task_name_id", "name"]).await;
        let sql = format!(
            "INSERT INTO perennial.perennial_task_names (task_name_id, name, {columns}) \
             SELECT (SELECT max(task_name_id) + 1 FROM perennial.perennial_task_names), $1, {columns} \
             FROM perennial.perennial_task_names WHERE name = 'plain_task' RETURNING task_name_id"
        );
        client
            .query_one(&sql, &[&name])
            .await
            .expect("a second name")
            .get(0)
    }

    /// The rows that the scans of `table` read in one run of `statement`: what they gave and
    /// what their filters left out, over all loops.
    async fn rows_read(
        client: &tokio_postgres::Client,
        statement: &TypedStatement,
        values: &str,
    ) -> i64 {
        let types: Vec<&str> = statement
            .parameter_types()
            .iter()
            .map(|parameter| ParameterType::sql_name(*parameter))
            .collect();
        client
            .batch_execute(&format!(
                "SET plan_cache_mode = force_generic_plan; DEALLOCATE ALL; \
                 PREPARE list_page ({}) AS {}",
                types.join(", "),
                statement.sql()
            ))
            .await
            .expect("prepare the list");
        let plan: serde_json::Value = client
            .query_one(
                &format!("EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE list_page ({values})"),
                &[],
            )
            .await
            .expect("the plan of the list")
            .get(0);
        let mut nodes = vec![&plan[0]["Plan"]];
        let mut read = 0.0;
        while let Some(node) = nodes.pop() {
            nodes.extend(node["Plans"].as_array().into_iter().flatten());
            let relation = node["Relation Name"].as_str().unwrap_or_default();
            if relation.starts_with("perennial_task_runs") {
                let of = |key: &str| node[key].as_f64().unwrap_or(0.0);
                read += (of("Actual Rows") + of("Rows Removed by Filter")) * of("Actual Loops");
            }
        }
        read.round() as i64
    }

    /// A filtered page looks at its bound of runs, whatever the size of the history. It goes on
    /// where it stopped, so the walk finds every run of a rare name.
    #[tokio::test]
    async fn a_filtered_page_reads_its_bound_of_runs_and_the_walk_finds_each_match() {
        let fx = TaskSendFixture::new().await;
        let rare = send_plain(
            &fx,
            fx.period_14d_class,
            b"{}",
            &PrepareSendConfig::default(),
        )
        .await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        let other = copy_task_name(&client, "another_task").await;
        copy_runs(&fx, &client, 500, other).await;
        client
            .batch_execute("ANALYZE perennial.perennial_task_runs")
            .await
            .expect("analyze the runs");

        let top = "'ffffffff-ffff-ffff-ffff-ffffffffffff', 32767::int2";
        for name in ["plain_task", "no_such_task"] {
            let values = format!("'{name}', NULL, NULL, {top}, 11, 50");
            let read = rows_read(&client, &LIST_TASK_RUNS_FILTERED, &values).await;
            assert!(read <= 2 * 50, "{name}: {read} runs read for a bound of 50");
        }

        for (name, found) in [("plain_task", vec![rare]), ("no_such_task", Vec::new())] {
            let mut request = TaskListPageRequest::first(10).unwrap().with_task_name(name);
            let mut seen = Vec::new();
            let mut pages = 0;
            loop {
                let page = list_task_runs_within(&fx.core, StatementLog::Off, &request, 50)
                    .await
                    .unwrap();
                pages += 1;
                seen.extend(page.entries.iter().map(|entry| entry.task_run_id));
                assert_eq!(page.has_more, page.next_cursor.is_some());
                let Some(cursor) = page.next_cursor else {
                    break;
                };
                assert!(pages < 20, "{name}: the walk ends");
                request = TaskListPageRequest::after(cursor, 10)
                    .unwrap()
                    .with_task_name(name);
            }
            // 501 runs: ten full ranges of 50, and the last run.
            assert_eq!((seen, pages), (found, 11), "{name}");
        }
    }

    /// A live list with more open runs than its bound goes on, so no open run is left out. Each
    /// filter stands behind the bound.
    #[tokio::test]
    async fn a_filtered_live_page_goes_on_past_its_bound_and_leaves_no_open_run_out() {
        let fx = TaskSendFixture::new().await;
        let rare = send_plain(
            &fx,
            fx.period_14d_class,
            b"{}",
            &PrepareSendConfig::default(),
        )
        .await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        let other = copy_task_name(&client, "another_task").await;
        copy_runs(&fx, &client, 200, other).await;
        let entries = columns_but(
            &client,
            "perennial_attempt_queue",
            &["task_run_id", "task_name_id"],
        )
        .await;
        client
            .batch_execute(&format!(
                "INSERT INTO perennial.perennial_attempt_queue (task_run_id, task_name_id, {entries}) \
                 SELECT t.id, t.task_name_id, {} \
                 FROM perennial.perennial_attempt_queue q, perennial.perennial_task_runs t \
                 WHERE q.task_run_id = '{rare}' AND t.id <> '{rare}'; \
                 ANALYZE perennial.perennial_attempt_queue",
                entries
                    .split(", ")
                    .map(|column| format!("q.{column}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
            .await
            .expect("an open entry for each run");

        let first = || TaskListPageRequest::first(10).unwrap().with_live_only(true);
        let page = list_task_runs_within(
            &fx.core,
            StatementLog::Off,
            &first().with_task_name("plain_task"),
            50,
        )
        .await
        .unwrap();
        assert_eq!((page.entries.len(), page.has_more), (0, true));

        let mut request = first().with_task_name("plain_task");
        let mut seen = Vec::new();
        for _page in 0..20 {
            let page = list_task_runs_within(&fx.core, StatementLog::Off, &request, 50)
                .await
                .unwrap();
            seen.extend(page.entries.iter().map(|entry| entry.task_run_id));
            assert_eq!(page.has_more, page.next_cursor.is_some());
            let Some(cursor) = page.next_cursor else {
                break;
            };
            request = TaskListPageRequest::after(cursor, 10)
                .unwrap()
                .with_live_only(true)
                .with_task_name("plain_task");
        }
        assert_eq!(seen, vec![rare]);

        // With no filter the walk holds every open run once.
        let mut request = first();
        let mut every = 0;
        loop {
            let page = list_task_runs_within(&fx.core, StatementLog::Off, &request, 50)
                .await
                .unwrap();
            every += page.entries.len();
            let Some(cursor) = page.next_cursor else {
                break;
            };
            request = TaskListPageRequest::after(cursor, 10)
                .unwrap()
                .with_live_only(true);
        }
        assert_eq!(every, 201);
    }

    /// A page deep in the history starts at its cursor and does not read the newer runs again.
    #[tokio::test]
    async fn a_page_after_a_cursor_does_not_read_the_runs_above_it() {
        let fx = TaskSendFixture::new().await;
        let oldest = send_plain(
            &fx,
            fx.period_14d_class,
            b"{}",
            &PrepareSendConfig::default(),
        )
        .await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        let name: i32 = client
            .query_one(
                "SELECT task_name_id FROM perennial.perennial_task_runs",
                &[],
            )
            .await
            .expect("the name of the run")
            .get(0);
        copy_runs(&fx, &client, 500, name).await;
        client
            .batch_execute("ANALYZE perennial.perennial_task_runs")
            .await
            .expect("analyze the runs");
        let near_the_end: Uuid = client
            .query_one(
                "SELECT id FROM perennial.perennial_task_runs ORDER BY id OFFSET 5 LIMIT 1",
                &[],
            )
            .await
            .expect("a run near the end")
            .get(0);

        let start = format!("'{near_the_end}', {}::int2", fx.period_14d_class);
        let read = rows_read(&client, &LIST_TASK_RUNS_ALL, &format!("{start}, 11")).await;
        assert!(read <= 11, "{read} runs read for the last 5");

        let cursor = TaskListCursor {
            task_run_id: near_the_end,
            retention_class_id: fx.period_14d_class,
        };
        let page = list_task_runs(
            &fx.core,
            StatementLog::Off,
            &TaskListPageRequest::after(cursor, 10).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!((page.entries.len(), page.has_more), (5, false));
        assert_eq!(
            page.entries.last().map(|entry| entry.task_run_id),
            Some(oldest)
        );
    }

    /// One end row as the history read statement answers it, with each
    /// code as an SQL literal so a test can break one field.
    struct EndWire {
        origin: &'static str,
        outcome: &'static str,
        ended_by: &'static str,
        error_code: &'static str,
        ended_how: &'static str,
        exit_kind: &'static str,
    }

    impl EndWire {
        fn completed() -> Self {
            Self {
                origin: "1",
                outcome: "1",
                ended_by: "1",
                error_code: "NULL",
                ended_how: "NULL",
                exit_kind: "NULL",
            }
        }

        async fn row(&self, client: &tokio_postgres::Client) -> Row {
            let sql = format!(
                "SELECT {origin}::int2 AS origin, {outcome}::int2 AS outcome, \
                        {ended_by}::int2 AS ended_by, NULL::bytea AS result, \
                        NULL::bytea AS error_data, {error_code}::text AS error_code, \
                        gen_random_uuid() AS task_run_id, 1::int2 AS retention_class_id, \
                        1::int8 AS xact_id, now() AS ended_at, NULL::int2 AS final_attempt, \
                        NULL::int2 AS claims, NULL::int4 AS worker_id, \
                        NULL::int8 AS claim_generation, NULL::timestamptz AS claimed_at, \
                        NULL::timestamptz AS began_at, {ended_how}::int2 AS ended_how, \
                        {exit_kind}::int2 AS exit_kind, NULL::int4 AS exit_value, \
                        NULL::int4 AS error_code_id, NULL::text AS error_message",
                origin = self.origin,
                outcome = self.outcome,
                ended_by = self.ended_by,
                error_code = self.error_code,
                ended_how = self.ended_how,
                exit_kind = self.exit_kind,
            );
            client
                .query_one(sql.as_str(), &[])
                .await
                .expect("an end row")
        }
    }

    fn shape_reason(refused: TaskReadError) -> String {
        match refused {
            TaskReadError::Broker(BrokerError::RowDecode(RowDecodeError::Shape {
                statement,
                reason,
            })) => {
                assert_eq!(statement, "history_reads_task_run_end_by_id");
                reason
            }
            other => panic!("not a row shape refusal: {other:?}"),
        }
    }

    /// A stored end row decodes into typed values. A row with a code outside
    /// its closed set, or an end that needs an error code and has none, is
    /// refused as a row of the wrong shape that names the field; nothing is
    /// read as a default.
    #[tokio::test]
    async fn a_stored_end_row_decodes_into_typed_values_and_a_broken_one_is_refused() {
        let pool = crate::test_support::migrated_pool().await;
        let client = crate::test_support::connect(pool.url()).await;
        let root = CodecRoot::task_run(Uuid::new_v4());

        let completed =
            decode_task_run_end_row(&EndWire::completed().row(&client).await, None, root)
                .expect("a completed end row");
        assert_eq!(completed.outcome, RunEndKind::Completed);
        assert_eq!(completed.origin, TaskRunOrigin::Send);
        assert_eq!(completed.cause, TaskRunEndCause::NoCause);
        assert_eq!(completed.ended_how, None);

        let failed = EndWire {
            outcome: "2",
            error_code: "'UNHANDLED_EXCEPTION'",
            ended_how: "1",
            ..EndWire::completed()
        };
        let failed = decode_task_run_end_row(&failed.row(&client).await, None, root)
            .expect("a failed end row");
        assert_eq!(failed.outcome, RunEndKind::Failed);
        assert_eq!(failed.ended_how, SeatEndCode::from_db_code(1));
        assert!(
            matches!(failed.cause, TaskRunEndCause::BuiltIn(_)),
            "{failed:?}"
        );

        let broken = [
            (
                EndWire {
                    origin: "99",
                    ..EndWire::completed()
                },
                "origin 99",
            ),
            (
                EndWire {
                    outcome: "9",
                    ..EndWire::completed()
                },
                "outcome 9",
            ),
            (
                EndWire {
                    ended_by: "99",
                    ..EndWire::completed()
                },
                "ended_by 99",
            ),
            (
                EndWire {
                    ended_how: "999",
                    ..EndWire::completed()
                },
                "ended_how 999",
            ),
            (
                EndWire {
                    exit_kind: "99",
                    ..EndWire::completed()
                },
                "exit_kind 99",
            ),
            (
                EndWire {
                    outcome: "2",
                    error_code: "NULL",
                    ..EndWire::completed()
                },
                "stores no error code",
            ),
            (
                EndWire {
                    outcome: "3",
                    error_code: "'NOT_A_CANCEL_CAUSE'",
                    ..EndWire::completed()
                },
                "the end cause is refused",
            ),
        ];
        for (wire, expected) in broken {
            let refused = decode_task_run_end_row(&wire.row(&client).await, None, root)
                .expect_err("a broken end row is refused");
            let reason = shape_reason(refused);
            assert!(reason.contains(expected), "{expected}: {reason}");
        }
    }

    /// The final attempt of an ended run carries the claim count of its end
    /// row; a final attempt without one is a row of the wrong shape, never an
    /// attempt with one claim. A run that ended before any attempt began has
    /// no final attempt entry.
    #[tokio::test]
    async fn the_final_attempt_entry_takes_its_claim_count_from_the_end_row() {
        let pool = crate::test_support::migrated_pool().await;
        let client = crate::test_support::connect(pool.url()).await;
        let root = CodecRoot::task_run(Uuid::new_v4());
        let decoded = decode_task_run_end_row(&EndWire::completed().row(&client).await, None, root)
            .expect("a completed end row");
        assert_eq!(final_attempt_entry(decoded.clone()).ok(), Some(None));

        let claimed_twice = TaskRunEndRecord {
            final_attempt: Some(1),
            claims: Some(2),
            ..decoded.clone()
        };
        let entry = final_attempt_entry(claimed_twice)
            .expect("an end row with its attempt group")
            .expect("a final attempt entry");
        assert_eq!((entry.attempt, entry.claims), (1, 2));

        let without_claims = TaskRunEndRecord {
            final_attempt: Some(1),
            claims: None,
            ..decoded
        };
        let refused = final_attempt_entry(without_claims);
        let Err(RowDecodeError::Shape { statement, reason }) = &refused else {
            panic!("a final attempt without its claim count is refused, got {refused:?}");
        };
        assert_eq!(*statement, "history_reads_task_run_end_by_id");
        assert!(reason.contains("no claim count"), "{reason}");
    }

    /// The stored code `TASK_CANCELLED` of a cancelled end names no cause: the
    /// path that stopped the run does, so each stopper reads as its own
    /// cancel cause and a path that writes no cancelled end is refused.
    #[test]
    fn a_cancelled_end_reads_the_cancel_cause_of_the_path_that_stopped_it() {
        use perennial_core_model::catalog::CancelCause;
        let stoppers = [
            (
                AttemptEndedBy::TaskRunCancel,
                CancelCause::TaskRunCancelledByOperator,
            ),
            (
                AttemptEndedBy::WorkflowRunEnding,
                CancelCause::CancelledByWorkflowEnding,
            ),
            (
                AttemptEndedBy::StoppedByWorkflowCode,
                CancelCause::StoppedByWorkflowCode,
            ),
            (
                AttemptEndedBy::TaskRunCancelByRun,
                CancelCause::CancelledByRun,
            ),
            (
                AttemptEndedBy::RefusedByRunLimit,
                CancelCause::RefusedByRunLimit,
            ),
        ];
        for (ended_by, cause) in stoppers {
            let read = decode_end_cause(
                "test",
                RunEndKind::Cancelled,
                ended_by,
                Some("TASK_CANCELLED"),
            )
            .expect("a stopper that writes a cancelled end");
            assert_eq!(read, TaskRunEndCause::Cancel(cause), "{ended_by:?}");
        }
        for ended_by in [
            AttemptEndedBy::Worker,
            AttemptEndedBy::Recovery,
            AttemptEndedBy::DeadlineExpiry,
            AttemptEndedBy::TaskRunRecordUnreadable,
        ] {
            let refused = decode_end_cause(
                "test",
                RunEndKind::Cancelled,
                ended_by,
                Some("TASK_CANCELLED"),
            );
            assert!(refused.is_err(), "{ended_by:?}");
        }
    }

    /// Proves that `decode_task_run_end_row_raw` borrows `result` and
    /// `error_data` directly from `tokio_postgres::Row` without allocating
    /// temporary `Vec<u8>` buffers before codec decoding.
    #[tokio::test]
    async fn decode_task_run_end_row_borrows_stored_bytes_directly_from_row() {
        let fx = TaskSendFixture::new().await;
        let task_run_id = Uuid::new_v4();
        let mut stored_result = Vec::with_capacity(64 * 1024 + 1);
        stored_result.push(perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN);
        stored_result.extend_from_slice(&vec![b'r'; 64 * 1024]);
        let mut stored_error_data = Vec::with_capacity(16 * 1024 + 1);
        stored_error_data.push(perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN);
        stored_error_data.extend_from_slice(&vec![b'e'; 16 * 1024]);

        let stmt = perennial_core_db::db::TypedStatement::new(
            "test_task_end_row_borrow",
            "SELECT $1::uuid AS task_run_id, \
                    1::smallint AS retention_class_id, \
                    1::bigint AS xact_id, \
                    1::smallint AS origin, \
                    1::smallint AS outcome, \
                    1::smallint AS ended_by, \
                    now() AS ended_at, \
                    1::smallint AS final_attempt, \
                    1::smallint AS claims, \
                    NULL::integer AS worker_id, \
                    NULL::bigint AS claim_generation, \
                    NULL::timestamptz AS claimed_at, \
                    NULL::timestamptz AS began_at, \
                    NULL::smallint AS ended_how, \
                    NULL::smallint AS exit_kind, \
                    NULL::integer AS exit_value, \
                    NULL::integer AS error_code_id, \
                    NULL::text AS error_code, \
                    NULL::text AS error_message, \
                    $2::bytea AS result, \
                    $3::bytea AS error_data",
            &[
                ParameterType::Uuid,
                ParameterType::Bytea,
                ParameterType::Bytea,
            ],
        );
        let deadline = fx.core.worker_parent_work_deadline();
        let mut conn = fx
            .core
            .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
            .await
            .expect("checkout");
        let rows = conn
            .query(
                &stmt
                    .bind()
                    .value(&task_run_id)
                    .value(&stored_result)
                    .value(&stored_error_data)
                    .finish(),
                deadline,
            )
            .await
            .expect("query synthetic task end row");
        let row = &rows[0];
        let expected_result_ptr = row.get::<_, &[u8]>("result").as_ptr();
        let expected_error_ptr = row.get::<_, &[u8]>("error_data").as_ptr();

        let (_record, raw_result, raw_error_data) =
            decode_task_run_end_row_raw(row).expect("decode task end raw row");
        assert_eq!(
            raw_result.expect("borrowed result").as_ptr(),
            expected_result_ptr
        );
        assert_eq!(
            raw_error_data.expect("borrowed error_data").as_ptr(),
            expected_error_ptr
        );
    }

    /// A warm `load_candidate_classes_in` lookup with `known_class_id: Some(..)`
    /// serves the class from `RetentionClassCache` with 0 SQL statements.
    #[tokio::test]
    async fn load_candidate_classes_in_with_known_class_hits_cache_without_query() {
        let fx = TaskSendFixture::new().await;
        let deadline = fx.core.worker_parent_work_deadline();
        let mut conn = fx
            .core
            .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
            .await
            .expect("checkout");
        let mut tx = conn
            .begin(
                perennial_core_db::db::IsolationLevel::ReadCommitted,
                deadline,
            )
            .await
            .expect("begin tx");

        // First call populates the pool's RetentionClassCache.
        let first = load_candidate_classes_in(
            &mut tx,
            StatementLog::Off,
            RetentionFamily::Task,
            Some(fx.period_14d_class),
            deadline,
        )
        .await
        .expect("first class load");
        assert_eq!(first.len(), 1);

        // Second call hits cache with zero SQL statements.
        let capture = crate::test_support::LogCapture::new();
        let _installed = capture.set_default();
        let second = load_candidate_classes_in(
            &mut tx,
            StatementLog::Info,
            RetentionFamily::Task,
            Some(fx.period_14d_class),
            deadline,
        )
        .await
        .expect("cached class load");
        assert_eq!(second, first);

        let sql_calls = capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter(|event| event.field("statement") == Some("history_reads_load_family_classes"))
            .count();
        assert_eq!(
            sql_calls, 0,
            "warm known-class lookup must not query perennial_retention_classes"
        );
        let _ = tx.rollback(deadline).await;
    }
}
