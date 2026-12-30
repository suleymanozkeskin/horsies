//! The usual start of one workflow run in one round trip: one statement in autocommit
//! that writes the run, or writes nothing ([`start_in_one_statement`]).
//!
//! It serves the start of one run by an app that names its version, with no run limit
//! and with no key or a new key. In every other case it writes no run and says so
//! ([`OneStatementStart::NotWritten`]), and the caller starts with the transaction
//! ([`super::start_workflow_with_lineage`]). So each refusal of a start comes from the
//! transaction, and this module names none.
//!
//! The statement writes what the transaction writes for such a start: the pair of the
//! route and the priority, the key, the run with its feed event, and its wake-up entry.
//! Each step reads the rows of the step before it, so the order is the order of the
//! transaction.
//!
//! The notice of the route goes as the notice of a send of one item does ([`Doorbells`]). On
//! a connection that keeps its session the start owes none: a second statement goes to the
//! connection with it and rings the doorbell of the route after the commit of the start
//! ([`RING_DOORBELL_OF_ONE_START`]), and no drain follows. A doorbell that is not rung costs
//! time only: the claim poll of a worker finds the entry. Through a transaction pooler the
//! commit of the start owes the notice in the outbox.
//!
//! It takes its locks in this order, and it writes only at READ COMMITTED
//! ([`runs_at_read_committed`]):
//!
//! 1. The call lock ([`LOCK_NS_CALL`]), tried and never waited for. The age of the id
//!    is read after it, as the statement for a send of one item does
//!    (`broker::send_in_one_statement`): a repeat that gets this lock after the last
//!    moment of the id knows that no copy runs, and that none can start.
//! 2. The root start lock ([`LOCK_NS_ROOT_START_ID`]), which the transaction takes too:
//!    a repeat waits there for an open first copy.
//! 3. The id range, shared, in the `THEN` of the `CASE` that took the root start lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::insert::START_DOORBELL_PAYLOAD;
use super::{
    StartLimitDisposition, StartLineage, StartWorkflowAnswer, StartWorkflowError,
    StartWorkflowItemOutcome,
};
use crate::broker::core_rows::{
    checkout_batch, column, query_on, query_with_follower_on, StatementLog,
};
use crate::broker::doorbells::ROUTE_DOORBELL_PREFIX;
use crate::broker::enqueue_task::{is_unique_violation, NoticeDrain};
use crate::broker::error::BrokerError;
use crate::broker::send_in_one_statement::{Doorbells, CLOCK_SKEW_MICROS, EXACT_MICROS_MAXIMUM};
use crate::history::identity::uuid7::uuid7_birth_at;
use crate::history::partitions::range_of_id::range_of_id;
use crate::workflow_engine::start::{
    PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    runs_at_read_committed, BoundStatement, CorePool, Followed, FollowerEnd, ParameterType, Row,
    StatementFailure, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::declarations::{RetentionFamily, WorkflowForm};
use perennial_core_model::core::defaults::{
    LOCK_NS_CALL, LOCK_NS_ROOT_START_ID, STORED_VALUE_MAXIMUM,
};

/// `held.at` is NULL when a repeat holds the call lock, and above READ COMMITTED, where
/// the lock is not asked for; then nothing is written.
///
/// The last condition of `go` is one `CASE`: it asks the level of the statement first,
/// then it takes the root start lock, and only then it admits the id range. Two
/// conditions joined by `AND` have no fixed order, so the three are one expression.
///
/// The run waits for the pair of the route and the priority, and for the key: the count
/// of a step that writes needs all its rows.
///
/// The inserts name every column that the inserts of the transaction name, so no column
/// default can make a row differ (`start_statement/insert.rs`).
///
/// An expected retention class of the version that is NULL is not compared
/// ([`ClassCompare`]).
static START_ONE_RUN: TypedStatement = TypedStatement::new(
    "wf_start_one_run_in_one_statement",
    concat!("WITH held AS MATERIALIZED ( \
         SELECT CASE WHEN NOT (", runs_at_read_committed!(), ") THEN NULL \
             WHEN pg_try_advisory_xact_lock($25::integer, hashtext($1::uuid::text)) \
             THEN perennial.perennial_clock_timestamp() END AS at \
     ), go AS MATERIALIZED ( \
         SELECT w.form, wv.workflow_version_id, wv.version, r.route_id, \
             coalesce($10::smallint, wv.wake_up_priority) AS priority, \
             c.db_now AS started_at, t.due_at, e.deadline \
         FROM (SELECT perennial.perennial_now() AS db_now, perennial.perennial_clock_timestamp() AS called_at) c \
         CROSS JOIN LATERAL ( \
             SELECT greatest( \
                 coalesce($5::timestamptz, greatest(c.called_at, c.db_now) + $6::bigint * interval '1 microsecond'), \
                 c.called_at, c.db_now) AS due_at \
         ) t \
         CROSS JOIN held \
         CROSS JOIN perennial.perennial_cluster_settings s \
         JOIN perennial.perennial_workflows w ON w.name = $17::text \
         JOIN perennial.perennial_workflow_versions wv \
             ON wv.workflow_id = w.workflow_id AND wv.version = $18::smallint AND wv.run_limit_id IS NULL \
         JOIN perennial.perennial_claim_routes r \
             ON r.kind = 2 AND r.queue_id = wv.wake_up_queue_id \
             AND r.workflow_version_id = wv.workflow_version_id AND r.execution_mode = wv.execution_mode \
         CROSS JOIN LATERAL ( \
             SELECT CASE $7::smallint \
                 WHEN 1 THEN CASE WHEN wv.run_deadline_kind = 1 THEN t.due_at + wv.run_deadline_length END \
                 WHEN 2 THEN $8::timestamptz \
                 WHEN 3 THEN t.due_at + $9::bigint * interval '1 microsecond' \
             END AS deadline \
         ) e \
         WHERE $24::bigint <= s.stored_value_limit \
             AND wv.retention_class_id = coalesce($26::smallint, wv.retention_class_id) \
             AND (e.deadline IS NULL OR e.deadline > t.due_at) \
             AND held.at IS NOT NULL \
             AND held.at - $19::timestamptz <= $20::bigint * interval '1 microsecond' \
             AND $19::timestamptz - c.called_at <= $20::bigint * interval '1 microsecond' \
             AND CASE WHEN NOT (", runs_at_read_committed!(), ") THEN false \
                 WHEN pg_advisory_xact_lock($21::integer, perennial.perennial_workflow_run_lock_key($1::uuid)) IS NOT NULL \
                 THEN CASE WHEN $16::boolean THEN perennial.perennial_id_range_admit_one(( \
                         SELECT p.range_id FROM (SELECT 1) AS one JOIN ", range_of_id!("$11::smallint", "$1::uuid"), " \
                     )) ELSE true END \
                 ELSE false END \
     ), route_priority AS ( \
         INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT go.route_id, go.priority FROM go \
         ON CONFLICT (route_id, priority) DO NOTHING RETURNING 1 \
     ), new_key AS ( \
         INSERT INTO perennial.perennial_idempotency_keys ( \
             key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) \
         SELECT $3::uuid, $1::uuid, $2::uuid, NULL, $15::bigint * interval '1 microsecond', 2::smallint, 1::smallint, NULL \
         FROM go WHERE $3::uuid IS NOT NULL AND (SELECT count(*) FROM route_priority) >= 0 \
         ON CONFLICT (key_digest) DO NOTHING RETURNING 1 \
     ), run AS ( \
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
             start_priority) \
         SELECT \
             $1::uuid, $1::uuid, NULL, $2::uuid, $3::uuid, \
             NULL, NULL, NULL, \
             NULL, NULL, NULL, $4::uuid, \
             COALESCE(NULLIF($4::uuid, '00000000-0000-0000-0000-000000000000'::uuid), perennial.perennial_mint_trace_id()), \
             perennial.perennial_mint_span_id(), \
             go.started_at, go.due_at, NULL, NULL, go.deadline, NULL, \
             NULL, NULL, NULL, NULL, \
             NULL, NULL, go.workflow_version_id, NULL, \
             NULL, 0, 0, 1, CASE WHEN go.form = 2 THEN 1 ELSE NULL END, \
             CASE WHEN go.form = 2 THEN 0 ELSE NULL END, NULL, NULL, NULL, \
             NULL, NULL, NULL, NULL, \
             go.due_at, go.route_id, 1::smallint, NULL, \
             NULL, 1::smallint, \
             NULL, NULL, NULL, go.form, 0::smallint, 1::smallint, \
             0::smallint, 0::smallint, 1::smallint, CASE WHEN go.form = 1 THEN 2::smallint ELSE NULL END, \
             1::smallint, NULL, NULL, NULL, NULL, $11::smallint, $12::bytea, \
             NULL, $14::bytea, NULL, $13::text, 1, \
             $10::smallint \
         FROM go \
         WHERE (SELECT count(*) FROM route_priority) >= 0 \
             AND CASE WHEN $3::uuid IS NULL THEN true ELSE (SELECT count(*) FROM new_key) = 1 END \
         RETURNING id, form, workflow_version_id, started_at, due_at, deadline \
     ), feed AS ( \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, nextval('perennial.perennial_feed_pending_seq'), 1::smallint, \
             perennial.perennial_feed_event(4::smallint, run.id, NULL::uuid, 1::smallint, run.form, \
                 run.workflow_version_id::bigint, run.started_at, NULL::bytea, NULL::text) \
         FROM run \
     ), entry AS ( \
         INSERT INTO perennial.perennial_wake_up_queue ( \
             workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
             parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
             worker_id, run_limit_id, priority, state, retention_class_id, \
             queue_stripe, cluster_stripe) \
         SELECT run.id, NULL, run.due_at, NULL, NULL, \
             NULL, NULL, NULL, NULL, go.route_id, \
             NULL, NULL, go.priority, 1::smallint, $11::smallint, \
             NULL, NULL \
         FROM run CROSS JOIN go \
     ) \
     SELECT run.id, run.workflow_version_id, go.version, run.form, run.due_at, run.deadline, go.route_id, \
         CASE WHEN $27::boolean \
             THEN perennial.perennial_owe_notice($22::text || go.route_id::text, $23::text) END AS owed \
     FROM run CROSS JOIN go"),
    &[
        ParameterType::Uuid, // $1 id
        ParameterType::Uuid, // $2 request_digest
        ParameterType::Uuid, // $3 key_digest
        ParameterType::Uuid, // $4 trace_id
        ParameterType::Timestamptz, // $5 the due time that the call names
        ParameterType::Int8, // $6 or the microseconds after the call
        ParameterType::Int2, // $7 how the deadline is made
        ParameterType::Timestamptz, // $8 the deadline that the call names
        ParameterType::Int8, // $9 or the microseconds after the due time
        ParameterType::Int2, // $10 the priority that the call gives
        ParameterType::Int2, // $11 retention_class_id
        ParameterType::Bytea, // $12 input
        ParameterType::Text, // $13 trace_carrier
        ParameterType::Bytea, // $14 key_text
        ParameterType::Int8, // $15 keep_micros
        ParameterType::Bool, // $16 whether the class has id ranges
        ParameterType::Text, // $17 workflow name
        ParameterType::Int2, // $18 version
        ParameterType::Timestamptz, // $19 the time of the id
        ParameterType::Int8, // $20 the clock skew in microseconds
        ParameterType::Int4, // $21 the class id of the root start lock
        ParameterType::Text, // $22 the prefix of a route doorbell
        ParameterType::Text, // $23 the payload of the doorbell
        ParameterType::Int8, // $24 stored bytes of the start
        ParameterType::Int4, // $25 the class id of the call lock
        ParameterType::Int2, // $26 the expected retention class of the version, NULL: not compared
        ParameterType::Bool, // $27 whether the commit owes the notice of the route in the outbox
    ],
);

/// The follower of [`START_ONE_RUN`]: it rings the doorbell of the route of the workflow run
/// `$3` when the wake-up entry of that run waits. It goes to the connection together with the
/// start, and the server runs it after the commit of the start, in a transaction of its own
/// that writes nothing.
///
/// A start that wrote nothing has no entry, and the follower finds no row. A repeat of a
/// start whose first copy still waits rings once more, and a worker answers with one claim.
/// An entry that a worker claimed before the follower ran needs no doorbell, and gets none.
///
/// It sets `synchronous_commit` off for its own transaction, for the reason that the
/// follower of a send has (`broker::send_in_one_statement`): it has nothing to keep, and its
/// commit must not wait for a flush while it holds the notify lock of the server.
static RING_DOORBELL_OF_ONE_START: TypedStatement = TypedStatement::new(
    "wf_ring_doorbell_of_one_run",
    "SELECT set_config('synchronous_commit', 'off', true), \
         pg_notify($1::text || q.route_id::text, $2::text) \
     FROM perennial.perennial_wake_up_queue q \
     WHERE q.workflow_run_id = $3::uuid AND q.state = 1",
    &[
        ParameterType::Text, // $1 the prefix of a route doorbell
        ParameterType::Text, // $2 the payload of the doorbell
        ParameterType::Uuid, // $3 the workflow run
    ],
);

/// Whether the statement compares the retention class of the start with the class that
/// the registry has for the version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClassCompare {
    /// The process remembered the class of the version
    /// (`broker::send_defaults_cache`). A registration can change it, so the statement
    /// writes only when the version still has it.
    WithTheRegistry,
    /// The caller gave the class, or a read of the registry gave it for this call: the
    /// statement writes it as it is.
    NotCompared,
}

/// Whether the statement started the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OneStatementStart {
    /// The run is committed.
    Started(StartWorkflowAnswer),
    /// No run is written. The transaction answers this start.
    NotWritten(NotWritten),
}

/// Why the statement started no run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotWritten {
    /// The client saw it before the statement: no round trip was used.
    NotAsked(NotAsked),
    /// The server saw it: a version that is not registered or that has a run limit, a
    /// compared retention class that the version has no more, a key that exists, a closed
    /// id range, a value over the limit, a time that the rules refuse, a call lock that a
    /// repeat holds, or a statement that does not run at READ COMMITTED.
    AtTheServer,
}

/// Why the client does not ask the server for the start in one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotAsked {
    /// The `COMMIT` of the call has a duty, such as the check of the claim of an attempt.
    CommitHasADuty,
    /// A run, a schedule or a rerun made the start.
    OtherOrigin,
    /// The start names a run limit.
    RunLimit,
    /// The start names no version: the transaction reads the newest one.
    NoVersionNamed,
    /// The pool has not read the retention class of the run yet, or not found it open.
    ClassNotRead,
    /// A time or a size outside the exact range of the statement, or an id with no time.
    OutOfRange,
}

/// The due time of a start, as the statement takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DueAs {
    /// The instant that the call names. The statement raises it to the time of the call.
    Named(DateTime<Utc>),
    /// This many whole microseconds after the time of the call; zero for a start now.
    AfterCall(i64),
}

/// The deadline of a start, as the statement takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeadlineAs {
    /// The run deadline of the version: its length after the due time, or none.
    OfVersion,
    /// The instant that the call names.
    Named(DateTime<Utc>),
    /// This many whole microseconds after the due time.
    AfterDue(i64),
    /// No deadline, whatever the version declares.
    NoDeadline,
}

impl DeadlineAs {
    /// The value of the parameter `$7` of [`START_ONE_RUN`]. Pure.
    const fn kind_code(self) -> i16 {
        match self {
            Self::OfVersion => 1,
            Self::Named(_) => 2,
            Self::AfterDue(_) => 3,
            Self::NoDeadline => 4,
        }
    }
}

/// What the statement takes of a start beside the fields of the start itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Asked {
    version: i16,
    id_time: DateTime<Utc>,
    has_ranges: bool,
    due: DueAs,
    deadline: DeadlineAs,
    stored_bytes: i64,
    /// The class that the version must have in the registry, when the statement compares
    /// it ([`ClassCompare`]).
    expected_class: Option<i16>,
}

/// `length` in whole microseconds, when it has no part of a microsecond and the server
/// multiplies it exactly ([`EXACT_MICROS_MAXIMUM`]). Pure.
///
/// The transaction adds a length with nanoseconds and the server cuts the sum. The
/// statement cuts each part. So a length with a part of a microsecond is not asked.
fn whole_micros(length: Duration) -> Option<i64> {
    let whole = length.subsec_nanos().is_multiple_of(1_000);
    i64::try_from(length.as_micros())
        .ok()
        .filter(|micros| whole && *micros <= EXACT_MICROS_MAXIMUM)
}

/// The due time of `item`, whose id was made at `id_time`. Pure.
///
/// Errors: [`NotAsked::OutOfRange`] for a delay that [`whole_micros`] does not take, and
/// for an instant more than [`EXACT_MICROS_MAXIMUM`] microseconds after the id: the
/// deadline of the version after such an instant can leave the range of the server.
fn due_of(item: &PreparedWorkflowStart, id_time: DateTime<Utc>) -> Result<DueAs, NotAsked> {
    match item.due {
        WorkflowStartDue::Immediate => Ok(DueAs::AfterCall(0)),
        WorkflowStartDue::AfterDelay(delay) => whole_micros(delay)
            .map(DueAs::AfterCall)
            .ok_or(NotAsked::OutOfRange),
        WorkflowStartDue::At(instant) => {
            let ahead = instant.signed_duration_since(id_time).num_microseconds();
            match ahead {
                Some(micros) if micros <= EXACT_MICROS_MAXIMUM => Ok(DueAs::Named(instant)),
                Some(_) | None => Err(NotAsked::OutOfRange),
            }
        }
    }
}

/// The deadline of `item`, whose due time is `due`. Pure.
///
/// Errors: [`NotAsked::OutOfRange`] for a length that [`whole_micros`] does not take, and
/// for a length after a named due instant that has a part of a microsecond.
fn deadline_of(item: &PreparedWorkflowStart, due: DueAs) -> Result<DeadlineAs, NotAsked> {
    match (item.deadline, due) {
        (WorkflowStartDeadline::OfVersion, _) => Ok(DeadlineAs::OfVersion),
        (WorkflowStartDeadline::NoDeadline, _) => Ok(DeadlineAs::NoDeadline),
        (WorkflowStartDeadline::At(instant), _) => Ok(DeadlineAs::Named(instant)),
        (WorkflowStartDeadline::AfterDue(length), DueAs::AfterCall(_)) => whole_micros(length)
            .map(DeadlineAs::AfterDue)
            .ok_or(NotAsked::OutOfRange),
        (WorkflowStartDeadline::AfterDue(length), DueAs::Named(instant)) => {
            match instant.timestamp_subsec_nanos().is_multiple_of(1_000) {
                true => whole_micros(length)
                    .map(DeadlineAs::AfterDue)
                    .ok_or(NotAsked::OutOfRange),
                false => Err(NotAsked::OutOfRange),
            }
        }
    }
}

/// Whether the retention class `class_id` has id ranges, from the classes that `pool` has
/// read.
///
/// Errors: [`NotAsked::ClassNotRead`] for a class that the pool has not read, that is no
/// class of workflow runs, or that is a forever class which the pool has not found open.
fn class_has_ranges(pool: &CorePool, class_id: i16) -> Result<bool, NotAsked> {
    pool.retention_class_cache()
        .class_has_ranges(RetentionFamily::Workflow, class_id)
        .ok_or(NotAsked::ClassNotRead)
}

/// The version that the statement starts for `item`, a start of `lineage`, by the facts of
/// the call that every copy of it shares: an app made it, it names no run limit, and it
/// names its version. Pure.
///
/// The repeat of a start reads the same rule (`broker::repeat`): a call for which this
/// is an error took the transaction, which needs a `COMMIT` of its client. No copy of
/// such a call commits after its client gave up.
///
/// Errors: [`NotAsked::OtherOrigin`], [`NotAsked::RunLimit`], [`NotAsked::NoVersionNamed`].
pub(crate) fn version_for_the_statement(
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
) -> Result<i16, NotAsked> {
    if lineage != StartLineage::Caller {
        return Err(NotAsked::OtherOrigin);
    }
    if item.declared_run_limit.is_some() {
        return Err(NotAsked::RunLimit);
    }
    item.version.ok_or(NotAsked::NoVersionNamed)
}

/// What the statement takes of `item`, a start of `lineage` on `pool` whose retention
/// class is compared as `compare` says.
///
/// Errors: the first reason of [`NotAsked`] that the start gives.
fn asked_of(
    pool: &CorePool,
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
    compare: ClassCompare,
) -> Result<Asked, NotAsked> {
    if pool.commit_has_a_duty() {
        return Err(NotAsked::CommitHasADuty);
    }
    let version = version_for_the_statement(item, lineage)?;
    let stored = item.stored_bytes();
    let stored_bytes = i64::try_from(stored)
        .ok()
        .filter(|_| stored <= STORED_VALUE_MAXIMUM)
        .ok_or(NotAsked::OutOfRange)?;
    let id_time = uuid7_birth_at(item.workflow_run_id).ok_or(NotAsked::OutOfRange)?;
    let due = due_of(item, id_time)?;
    Ok(Asked {
        version,
        id_time,
        has_ranges: class_has_ranges(pool, item.retention_class_id)?,
        due,
        deadline: deadline_of(item, due)?,
        stored_bytes,
        expected_class: match compare {
            ClassCompare::WithTheRegistry => Some(item.retention_class_id),
            ClassCompare::NotCompared => None,
        },
    })
}

/// The answer of the run that the statement wrote, from its row.
fn started_of_row(row: &Row) -> Result<StartWorkflowItemOutcome, BrokerError> {
    let form: i16 = column(row, &START_ONE_RUN, "form")?;
    let form = WorkflowForm::from_i16(form).map_err(|error| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: START_ONE_RUN.name(),
            reason: error.to_string(),
        })
    })?;
    Ok(StartWorkflowItemOutcome::Started {
        workflow_run_id: column(row, &START_ONE_RUN, "id")?,
        workflow_version_id: column(row, &START_ONE_RUN, "workflow_version_id")?,
        version: column(row, &START_ONE_RUN, "version")?,
        form,
        due_at: column(row, &START_ONE_RUN, "due_at")?,
        deadline: column(row, &START_ONE_RUN, "deadline")?,
        route_id: column(row, &START_ONE_RUN, "route_id")?,
        limit: StartLimitDisposition::Unlimited,
    })
}

/// The refusal of a failed statement. It ran in autocommit, so a lost reply leaves the
/// commit unknown. Pure.
fn start_failure(failure: StatementFailure, item: &PreparedWorkflowStart) -> StartWorkflowError {
    if is_unique_violation(&failure) {
        return StartWorkflowError::WorkflowRunIdConflict {
            workflow_run_id: item.workflow_run_id,
        };
    }
    match failure {
        failure @ StatementFailure::OutcomeUnknown { .. } => StartWorkflowError::OutcomeUnknown {
            statement: failure.statement(),
            source: failure,
        },
        failure
        @ (StatementFailure::NotSent { .. } | StatementFailure::StatementRefused { .. }) => {
            StartWorkflowError::Broker(failure.into())
        }
    }
}

/// Runs [`START_ONE_RUN`] for `item` and gives its rows: one row when the run is written.
/// `doorbells` says how the doorbell of its route reaches the workers: a second statement
/// rings it with the start, or the commit of the start owes it in the outbox.
///
/// Errors: as [`start_in_one_statement`].
async fn run_statement(
    pool: &CorePool,
    log: StatementLog,
    item: &PreparedWorkflowStart,
    asked: &Asked,
    (doorbells, deadline): (Doorbells, WorkDeadline),
) -> Result<Vec<Row>, StartWorkflowError> {
    let (once, trace) = (item.once.as_ref(), item.trace.as_ref());
    let key_digest = once.map(|key| key.key_digest);
    let key_text = once.map(|key| key.encoded_key_text.as_slice());
    let keep_micros = once.and_then(|key| key.keep_micros);
    let trace_id = trace.map(|trace| trace.trace_id);
    let carrier = trace.map(|trace| trace.trace_carrier.as_str());
    let (due_named, due_after) = match asked.due {
        DueAs::Named(instant) => (Some(instant), None),
        DueAs::AfterCall(micros) => (None, Some(micros)),
    };
    let (deadline_named, deadline_after) = match asked.deadline {
        DeadlineAs::Named(instant) => (Some(instant), None),
        DeadlineAs::AfterDue(micros) => (None, Some(micros)),
        DeadlineAs::OfVersion | DeadlineAs::NoDeadline => (None, None),
    };
    let deadline_kind = asked.deadline.kind_code();
    let owes = doorbells.are_owed();
    let bound = START_ONE_RUN
        .bind()
        .value(&item.workflow_run_id)
        .value(&item.request_digest)
        .value(&key_digest)
        .value(&trace_id)
        .value(&due_named)
        .value(&due_after)
        .value(&deadline_kind)
        .value(&deadline_named)
        .value(&deadline_after)
        .value(&item.priority_override)
        .value(&item.retention_class_id)
        .value(&item.encoded_input)
        .value(&carrier)
        .value(&key_text)
        .value(&keep_micros)
        .value(&asked.has_ranges)
        .value(&item.workflow_name)
        .value(&asked.version)
        .value(&asked.id_time)
        .value(&CLOCK_SKEW_MICROS)
        .value(&LOCK_NS_ROOT_START_ID)
        .value(&ROUTE_DOORBELL_PREFIX)
        .value(&START_DOORBELL_PAYLOAD)
        .value(&asked.stored_bytes)
        .value(&LOCK_NS_CALL)
        .value(&asked.expected_class)
        .value(&owes)
        .finish();
    match doorbells {
        Doorbells::RungWithTheWrite => start_and_ring(pool, log, &bound, item, deadline).await,
        Doorbells::OwedInTheOutbox => start_alone(pool, log, &bound, item, deadline).await,
    }
}

/// Runs `start`, the bound [`START_ONE_RUN`] of `item`, alone. Its commit owes the notice of
/// the route in the outbox.
///
/// Errors: as [`start_in_one_statement`].
async fn start_alone(
    pool: &CorePool,
    log: StatementLog,
    start: &BoundStatement<'_>,
    item: &PreparedWorkflowStart,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StartWorkflowError> {
    let mut connection = checkout_batch(pool, &START_ONE_RUN, deadline).await?;
    query_on(&mut connection, log, start, deadline)
        .await
        .map_err(|failure| start_failure(failure, item))
}

/// Runs `start`, the bound [`START_ONE_RUN`] of `item`, with its follower
/// [`RING_DOORBELL_OF_ONE_START`], and gives the rows of the start. The pair is one round
/// trip on a connection that rang the doorbell of a start before. On its first pair the two
/// go one after the other, with the prepare of the follower between them.
///
/// A follower that failed does not change the answer: it is logged as a warning, and the
/// claim poll of a worker finds the entry that the start wrote.
///
/// Errors: as [`start_in_one_statement`], for the start.
async fn start_and_ring(
    pool: &CorePool,
    log: StatementLog,
    start: &BoundStatement<'_>,
    item: &PreparedWorkflowStart,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StartWorkflowError> {
    let ring = RING_DOORBELL_OF_ONE_START
        .bind()
        .value(&ROUTE_DOORBELL_PREFIX)
        .value(&START_DOORBELL_PAYLOAD)
        .value(&item.workflow_run_id)
        .finish();
    let mut connection = checkout_batch(pool, &START_ONE_RUN, deadline).await?;
    let Followed { rows, follower } =
        query_with_follower_on(&mut connection, log, start, &ring, deadline)
            .await
            .map_err(|failure| start_failure(failure, item))?;
    match follower {
        FollowerEnd::Ran => {}
        FollowerEnd::Failed(failure) => tracing::warn!(
            workflow_run_id = %item.workflow_run_id,
            error = %failure,
            "the statement that rings the doorbell of a start failed: {failure}; when the start \
             wrote its workflow run, the claim poll of a worker finds the run",
        ),
    }
    Ok(rows)
}

/// Starts the run of `item`, a start of `lineage`, in one statement in autocommit, or
/// writes no run. `compare` says whether the statement compares the retention class of
/// `item` with the class of its version: a class that differs writes no run.
///
/// The commit holds every row of the start: the run, its feed event, its key and its
/// wake-up entry. The doorbell of the route rings right after the commit; through a
/// transaction pooler the commit owes the notice too, and `drain` sends it. A `NotWritten`
/// answer can leave a row of the route priorities, which every start may write.
///
/// Errors: [`StartWorkflowError::WorkflowRunIdConflict`];
/// [`StartWorkflowError::OutcomeUnknown`] when the reply was lost, and then the start may
/// have committed; [`StartWorkflowError::Broker`] for a failed checkout, a refused
/// statement or a row that does not decode.
pub(crate) async fn start_in_one_statement(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
    compare: ClassCompare,
) -> Result<OneStatementStart, StartWorkflowError> {
    let asked = match asked_of(pool, item, lineage, compare) {
        Ok(asked) => asked,
        Err(why) => return Ok(OneStatementStart::NotWritten(NotWritten::NotAsked(why))),
    };
    let deadline = pool.caller_work_deadline();
    let doorbells = Doorbells::of_one_item(pool.protocol());
    let rows = run_statement(pool, log, item, &asked, (doorbells, deadline)).await?;
    let Some(row) = rows.first() else {
        return Ok(OneStatementStart::NotWritten(NotWritten::AtTheServer));
    };
    let started = started_of_row(row)?;
    match doorbells {
        Doorbells::RungWithTheWrite => drain.told_by_the_write(),
        Doorbells::OwedInTheOutbox => drain.after_commit(),
    }
    Ok(OneStatementStart::Started(StartWorkflowAnswer {
        item: started,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::identity::uuid7::mint_workflow_id;
    use crate::test_support::queue_plans::{
        plan_in_a_core_session, reads_index, whole_relation_reads,
    };
    use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};

    fn start(due: WorkflowStartDue, deadline: WorkflowStartDeadline) -> PreparedWorkflowStart {
        PreparedWorkflowStart {
            workflow_run_id: mint_workflow_id().expect("an id"),
            workflow_name: "w".to_owned(),
            version: Some(1),
            priority_override: None,
            retention_class_id: 3,
            request_digest: uuid::Uuid::nil(),
            encoded_input: b"{}".to_vec(),
            started_at: Utc::now(),
            due,
            deadline,
            once: None,
            declared_run_limit: None,
            trace: None,
        }
    }

    /// A length with a part of a microsecond, or above the exact range of the server, is
    /// not taken: the transaction would store another instant.
    #[test]
    fn a_length_is_taken_only_as_whole_microseconds_in_the_exact_range() {
        assert_eq!(whole_micros(Duration::ZERO), Some(0));
        assert_eq!(whole_micros(Duration::from_micros(7)), Some(7));
        assert_eq!(whole_micros(Duration::from_nanos(7_001)), None);
        let most = u64::try_from(EXACT_MICROS_MAXIMUM).expect("a positive bound");
        assert_eq!(
            whole_micros(Duration::from_micros(most)),
            Some(EXACT_MICROS_MAXIMUM)
        );
        assert_eq!(whole_micros(Duration::from_micros(most + 1)), None);
    }

    /// Each due time of a start, as the statement takes it.
    #[test]
    fn the_due_time_is_an_instant_or_whole_microseconds_after_the_call() {
        let made = Utc::now();
        let none = WorkflowStartDeadline::OfVersion;
        let due = |due| due_of(&start(due, none), made);
        assert_eq!(due(WorkflowStartDue::Immediate), Ok(DueAs::AfterCall(0)));
        assert_eq!(
            due(WorkflowStartDue::AfterDelay(Duration::from_secs(1))),
            Ok(DueAs::AfterCall(1_000_000))
        );
        assert_eq!(
            due(WorkflowStartDue::AfterDelay(Duration::from_nanos(1))),
            Err(NotAsked::OutOfRange)
        );
        let later = made + chrono::Duration::hours(1);
        assert_eq!(due(WorkflowStartDue::At(later)), Ok(DueAs::Named(later)));
        let earlier = made - chrono::Duration::hours(1);
        assert_eq!(
            due(WorkflowStartDue::At(earlier)),
            Ok(DueAs::Named(earlier))
        );
        let too_far = made + chrono::Duration::microseconds(EXACT_MICROS_MAXIMUM + 1);
        assert_eq!(
            due(WorkflowStartDue::At(too_far)),
            Err(NotAsked::OutOfRange)
        );
    }

    /// Each deadline of a start, as the statement takes it. A length after a named due
    /// instant with a part of a microsecond is not taken.
    #[test]
    fn the_deadline_is_of_the_version_named_after_due_or_none() {
        let now = WorkflowStartDue::Immediate;
        let after_call = DueAs::AfterCall(0);
        let deadline = |deadline, due| deadline_of(&start(now, deadline), due);
        let hour = Duration::from_secs(3_600);
        let instant = Utc::now();
        assert_eq!(
            deadline(WorkflowStartDeadline::OfVersion, after_call),
            Ok(DeadlineAs::OfVersion)
        );
        assert_eq!(
            deadline(WorkflowStartDeadline::NoDeadline, after_call),
            Ok(DeadlineAs::NoDeadline)
        );
        assert_eq!(
            deadline(WorkflowStartDeadline::At(instant), after_call),
            Ok(DeadlineAs::Named(instant))
        );
        assert_eq!(
            deadline(WorkflowStartDeadline::AfterDue(hour), after_call),
            Ok(DeadlineAs::AfterDue(3_600_000_000))
        );
        assert_eq!(
            deadline(
                WorkflowStartDeadline::AfterDue(Duration::from_nanos(1)),
                after_call
            ),
            Err(NotAsked::OutOfRange)
        );
        let whole =
            DateTime::<Utc>::from_timestamp_micros(1_800_000_000_000_001).expect("an instant");
        assert_eq!(
            deadline(WorkflowStartDeadline::AfterDue(hour), DueAs::Named(whole)),
            Ok(DeadlineAs::AfterDue(3_600_000_000))
        );
        let with_a_part = whole + chrono::Duration::nanoseconds(1);
        assert_eq!(
            deadline(
                WorkflowStartDeadline::AfterDue(hour),
                DueAs::Named(with_a_part)
            ),
            Err(NotAsked::OutOfRange)
        );
    }

    /// The codes of the parameter `$7` are the codes that the `CASE` of the statement reads.
    #[test]
    fn the_codes_of_the_deadline_are_the_codes_of_the_statement() {
        let instant = Utc::now();
        assert_eq!(DeadlineAs::OfVersion.kind_code(), 1);
        assert_eq!(DeadlineAs::Named(instant).kind_code(), 2);
        assert_eq!(DeadlineAs::AfterDue(1).kind_code(), 3);
        assert_eq!(DeadlineAs::NoDeadline.kind_code(), 4);
        let sql = START_ONE_RUN.sql();
        for arm in [
            "WHEN 1 THEN CASE WHEN wv.run_deadline_kind = 1",
            "WHEN 2 THEN $8::timestamptz",
            "WHEN 3 THEN t.due_at + $9::bigint",
        ] {
            assert!(sql.contains(arm), "{arm}");
        }
        assert!(!sql.contains("WHEN 4 THEN"), "no deadline has no arm");
    }

    /// The plan of the statement for any values, under the settings of a kept session of
    /// the core. It reads the workflow by its name, the version and the wake-up route by
    /// their identities, and the id range by the index of the ranges. The one relation
    /// that it reads as a whole is the one row of the cluster settings.
    #[tokio::test]
    async fn the_statement_reads_the_registry_and_the_id_range_by_their_indexes() {
        let h = GraphTestHarness::new(HarnessConfig::default()).await;
        let client = crate::test_support::connect(h.db.url()).await;

        let plan = plan_in_a_core_session(&client, START_ONE_RUN.sql()).await;

        for index in [
            "perennial_workflows_name_key",
            "perennial_workflow_versions_identity",
            "perennial_claim_routes_wake_up_identity",
            "perennial_partition_ranges_identity",
        ] {
            assert!(reads_index(&plan, index), "{index}: {plan:#?}");
        }
        let whole = whole_relation_reads(&plan);
        assert!(
            whole
                .iter()
                .all(|line| line.contains("perennial_cluster_settings")),
            "{whole:#?}"
        );
        drop(client);
        h.teardown().await;
    }
}
