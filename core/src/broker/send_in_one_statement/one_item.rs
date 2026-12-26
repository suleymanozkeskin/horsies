//! The one statement for a send of exactly one item.
//!
//! It writes and refuses what the form for a list does ([`super`]). The form for a list
//! reads its items from arrays and sums up over them, and for one item that costs more
//! than the writes of the feed event and the queue entry together. The test
//! `send_equivalence_tests` holds the two forms and the transaction to the same rows.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{
    send_failure, CallFacts, ItemTimes, OneStatementRequest, StatementRows, CLOCK_SKEW_MICROS,
};
use crate::broker::core_rows::{checkout_batch, query_on, StatementLog};
use crate::broker::enqueue_task::{SendTaskError, SEND_DOORBELL_PAYLOAD};
use crate::core::defaults::LOCK_NS_CALL;
use crate::core::history::enqueue::PreparedTaskSend;
use crate::core::history::partitions::range_of_id::range_of_id;
use crate::db::{runs_at_read_committed, CorePool, ParameterType, TypedStatement, WorkDeadline};
use crate::worker::doorbells::ROUTE_DOORBELL_PREFIX;

/// The call lock comes first, and the age of the id is read after it: a repeat that got the
/// lock after the last moment of the id knows that no copy runs, and that none can start.
/// `held.at` is NULL when a repeat holds the lock, and above READ COMMITTED, where the lock is
/// not asked for; then nothing is written.
///
/// A send with no key does not wait for the route pair before it writes its run. No other
/// session waits for the new rows of such a send, so the order takes no part in a deadlock.
///
/// An expected fact that is NULL is not compared. The admission of the id range has no
/// range when none is open: then it answers that NULL is not open, and nothing is written.
///
/// The last condition of `go` is a `CASE` that asks the level of the statement first
/// ([`runs_at_read_committed`]): above READ COMMITTED `go` has no row, and the admission
/// of the id range, which locks a row at such a level, is not called.
static SEND_ONE_ITEM: TypedStatement = TypedStatement::new(
    "enqueue_send_one_item",
    concat!("WITH held AS MATERIALIZED ( \
         SELECT CASE WHEN NOT (", runs_at_read_committed!(), ") THEN NULL \
             WHEN pg_try_advisory_xact_lock($29::integer, hashtext($1::uuid::text)) \
             THEN horsies.horsies_clock_timestamp() END AS at \
     ), go AS MATERIALIZED ( \
         SELECT t.task_name_id, t.options_id, r.route_id, d.due_at, d.deadline \
         FROM (SELECT horsies.horsies_now() AS db_now, horsies.horsies_clock_timestamp() AS called_at) c \
         CROSS JOIN LATERAL ( \
             SELECT coalesce($6::timestamptz, greatest(c.called_at, c.db_now) + $7::bigint * interval '1 microsecond') AS due_at, \
                 coalesce($8::timestamptz, greatest(c.called_at, c.db_now) + $9::bigint * interval '1 microsecond') AS deadline \
         ) d \
         CROSS JOIN held \
         CROSS JOIN horsies.horsies_cluster_settings s \
         JOIN horsies.horsies_task_names t ON t.name = $19::text AND t.kind = 1 AND t.run_limit_id IS NULL \
         JOIN horsies.horsies_queues q ON q.queue_id = CASE WHEN $20::text IS NULL THEN t.queue_id \
             ELSE (SELECT n.queue_id FROM horsies.horsies_queues n WHERE n.name = $20::text) END \
         JOIN horsies.horsies_claim_routes r \
             ON r.kind = 1 AND r.queue_id = q.queue_id AND r.execution_mode = t.execution_mode \
         WHERE t.options_id = coalesce($21::integer, t.options_id) \
             AND q.priority = coalesce($22::smallint, q.priority) \
             AND t.retention_class_id = coalesce($23::smallint, t.retention_class_id) \
             AND $28::bigint <= s.stored_value_limit \
             AND (d.deadline IS NULL OR d.deadline > d.due_at) \
             AND held.at IS NOT NULL \
             AND ($24::timestamptz IS NULL \
                 OR (held.at - $24::timestamptz <= $25::bigint * interval '1 microsecond' \
                     AND $24::timestamptz - c.called_at <= $25::bigint * interval '1 microsecond')) \
             AND CASE WHEN NOT (", runs_at_read_committed!(), ") THEN false \
                 WHEN $18::boolean THEN horsies.horsies_id_range_admit_one(( \
                     SELECT p.range_id FROM (SELECT 1) AS one JOIN ", range_of_id!("$13::smallint", "$1::uuid"), " \
                 )) ELSE true END \
     ), route_priority AS ( \
         INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
         SELECT go.route_id, $11::smallint FROM go \
         ON CONFLICT (route_id, priority) DO NOTHING RETURNING 1 \
     ), new_key AS ( \
         INSERT INTO horsies.horsies_idempotency_keys ( \
             key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) \
         SELECT $3::uuid, $1::uuid, $2::uuid, NULL, $17::bigint * interval '1 microsecond', 1::smallint, 1::smallint, NULL \
         FROM go WHERE $3::uuid IS NOT NULL AND (SELECT count(*) FROM route_priority) >= 0 \
         ON CONFLICT (key_digest) DO NOTHING RETURNING 1 \
     ), run AS ( \
         INSERT INTO horsies.horsies_task_runs ( \
             id, request_digest, key_digest, trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, \
             priority, max_attempts, retention_class_id, origin, deadline_scope, answer_due_at, answer_limit_kind, \
             invocation, input, trace_carrier, key_text) \
         SELECT $1::uuid, $2::uuid, $3::uuid, $4::uuid, $5::timestamptz, go.due_at, go.deadline, go.task_name_id, \
             go.route_id, go.options_id, $11::smallint, $12::smallint, $13::smallint, 1::smallint, $10::smallint, go.due_at, \
             1::smallint, 1::smallint, $14::bytea, $15::text, $16::bytea \
         FROM go WHERE CASE WHEN $3::uuid IS NULL THEN true ELSE (SELECT count(*) FROM new_key) = 1 END \
         RETURNING id, due_at, deadline, task_name_id, route_id, sent_at \
     ), feed AS ( \
         INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, nextval('horsies.horsies_feed_pending_seq'), 1::smallint, \
             horsies.horsies_feed_event(1::smallint, run.id, NULL::uuid, 1::smallint, 1::smallint, run.task_name_id::bigint, \
                 run.sent_at, NULL::bytea, NULL::text) \
         FROM run \
     ), entry AS ( \
         INSERT INTO horsies.horsies_attempt_queue ( \
             task_run_id, due_at, deadline, route_id, task_name_id, priority, state, attempt, claims, origin, \
             suspect_count, retention_class_id) \
         SELECT run.id, run.due_at, run.deadline, run.route_id, run.task_name_id, $11::smallint, 1::smallint, 1::smallint, \
             0::smallint, 1::smallint, 0::smallint, $13::smallint \
         FROM run \
     ) \
     SELECT run.id, run.due_at, run.deadline, run.route_id, \
         horsies.horsies_owe_notice($26::text || run.route_id::text, $27::text) AS owed \
     FROM run"),
    &[
        ParameterType::Uuid, // $1 id
        ParameterType::Uuid, // $2 request_digest
        ParameterType::Uuid, // $3 key_digest
        ParameterType::Uuid, // $4 trace_id
        ParameterType::Timestamptz, // $5 sent_at
        ParameterType::Timestamptz, // $6 the due time that the call names
        ParameterType::Int8, // $7 or the microseconds after the call
        ParameterType::Timestamptz, // $8 the deadline that the call names
        ParameterType::Int8, // $9 or the microseconds after the call
        ParameterType::Int2, // $10 deadline_scope
        ParameterType::Int2, // $11 priority
        ParameterType::Int2, // $12 max_attempts
        ParameterType::Int2, // $13 retention_class_id
        ParameterType::Bytea, // $14 input
        ParameterType::Text, // $15 trace_carrier
        ParameterType::Bytea, // $16 key_text
        ParameterType::Int8, // $17 keep_micros
        ParameterType::Bool, // $18 whether the class has id ranges
        ParameterType::Text, // $19 task name
        ParameterType::Text, // $20 queue name
        ParameterType::Int4, // $21 expected options_id
        ParameterType::Int2, // $22 expected queue priority
        ParameterType::Int2, // $23 expected retention class of the task
        ParameterType::Timestamptz, // $24 the time of the id, NULL: not compared
        ParameterType::Int8, // $25 the clock skew in microseconds
        ParameterType::Text, // $26 the prefix of a route doorbell
        ParameterType::Text, // $27 the payload of the doorbell
        ParameterType::Int8, // $28 stored bytes of the item
        ParameterType::Int4, // $29 the class id of the call lock
    ],
);

/// Sends `item`, the one item of `request`, or writes no task run: then no row comes back.
///
/// Errors: as [`super::send_in_one_statement`].
pub(super) async fn send_one_item(
    pool: &CorePool,
    log: StatementLog,
    (request, item): (&OneStatementRequest<'_>, &PreparedTaskSend),
    (facts, has_range, times): (&CallFacts, bool, ItemTimes),
    deadline: WorkDeadline,
) -> Result<StatementRows, SendTaskError> {
    let queue = item.queue_override.as_deref();
    let (once, trace, made_with) = (item.once.as_ref(), item.trace.as_ref(), request.made_with);
    let key_digest = once.map(|key| key.key_digest);
    let key_text = once.map(|key| key.encoded_key_text.as_slice());
    let keep_micros = once.and_then(|key| key.keep_micros);
    let trace_id = trace.map(|trace| trace.trace_id);
    let carrier = trace.map(|trace| trace.trace_carrier.as_str());
    let scope = item.deadline.map(|deadline| deadline.scope().to_db_code());
    let compared = made_with.map(|made_with| made_with.compared_facts(queue));
    let options_id = compared.map(|facts| facts.options_id);
    let queue_priority = compared.map(|facts| facts.queue_priority);
    let class_id = compared.and_then(|facts| facts.retention_class_id);
    let id_time = facts.id_times.map(|(oldest, _newest)| oldest);
    let bound = SEND_ONE_ITEM
        .bind()
        .value(&item.task_run_id)
        .value(&item.request_digest)
        .value(&key_digest)
        .value(&trace_id)
        .value(&item.sent_at)
        .value(&times.due_named)
        .value(&times.due_after)
        .value(&times.deadline_at)
        .value(&times.deadline_after)
        .value(&scope)
        .value(&item.priority)
        .value(&item.max_attempts)
        .value(&item.retention_class_id)
        .value(&item.encoded_input)
        .value(&carrier)
        .value(&key_text)
        .value(&keep_micros)
        .value(&has_range)
        .value(&item.task_name)
        .value(&queue)
        .value(&options_id)
        .value(&queue_priority)
        .value(&class_id)
        .value(&id_time)
        .value(&CLOCK_SKEW_MICROS)
        .value(&ROUTE_DOORBELL_PREFIX)
        .value(&SEND_DOORBELL_PAYLOAD)
        .value(&facts.total_bytes)
        .value(&LOCK_NS_CALL)
        .finish();
    let mut connection = checkout_batch(pool, &SEND_ONE_ITEM, deadline).await?;
    query_on(&mut connection, log, &bound, deadline)
        .await
        .map(|rows| (&SEND_ONE_ITEM, rows))
        .map_err(|failure| send_failure(failure, request.items))
}
