//! The one statement for a send of exactly one item.
//!
//! It writes and refuses what the form for a list does ([`super`]), except the notice of
//! the route. The form for a list reads its items from arrays and sums up over them, and
//! for one item that costs more than the writes of the feed event and the queue entry
//! together. The test `send_equivalence_tests` holds the two forms and the transaction to
//! the same rows.
//!
//! On a connection that keeps its session, the form for one item owes no notice. A second
//! statement goes to the connection with it and rings the doorbell of the route after the
//! commit of the send ([`RING_DOORBELL_OF_ONE_RUN`]). So the commit of the send calls no
//! `pg_notify` and writes no outbox row, and no drain follows it. A doorbell that is not
//! rung costs time only: the claim poll of a worker finds the entry.
//!
//! Through a transaction pooler the form owes its notice in the outbox, as the form for a
//! list does ([`super::Doorbells`]): two statements in one write need a pooler that answers
//! both in order, and Perennial asks no pooler for that.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{
    send_failure, CallFacts, Doorbells, ItemTimes, OneStatementRequest, StatementRows,
    CLOCK_SKEW_MICROS, RING_DOORBELL_STATEMENT,
};
use crate::broker::cluster_value_limit::within_value_limit;
use crate::broker::core_rows::{checkout_batch, query_on, query_with_follower_on, StatementLog};
use crate::broker::doorbells::ROUTE_DOORBELL_PREFIX;
use crate::broker::enqueue_task::{SendTaskError, SEND_DOORBELL_PAYLOAD};
use crate::history::enqueue::PreparedTaskSend;
use crate::history::partitions::range_of_id::range_of_id;
use perennial_core_db::db::{
    runs_at_read_committed, BoundStatement, CorePool, Followed, FollowerEnd, ParameterType, Row,
    TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::LOCK_NS_CALL;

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
             WHEN pg_try_advisory_xact_lock($27::integer, hashtext($1::uuid::text)) \
             THEN perennial.perennial_clock_timestamp() END AS at \
     ), go AS MATERIALIZED ( \
         SELECT t.task_name_id, t.options_id, r.route_id, d.due_at, d.deadline \
         FROM (SELECT perennial.perennial_now() AS db_now, perennial.perennial_clock_timestamp() AS called_at) c \
         CROSS JOIN LATERAL ( \
             SELECT coalesce($6::timestamptz, greatest(c.called_at, c.db_now) + $7::bigint::float8 * interval '1 microsecond') AS due_at, \
                 coalesce($8::timestamptz, greatest(c.called_at, c.db_now) + $9::bigint::float8 * interval '1 microsecond') AS deadline \
         ) d \
         CROSS JOIN held \
         CROSS JOIN perennial.perennial_cluster_settings s \
         JOIN perennial.perennial_task_names t ON t.name = $19::text AND t.kind = 1 AND t.run_limit_id IS NULL \
         JOIN perennial.perennial_queues q ON q.queue_id = CASE WHEN $20::text IS NULL THEN t.queue_id \
             ELSE (SELECT n.queue_id FROM perennial.perennial_queues n WHERE n.name = $20::text) END \
         JOIN perennial.perennial_claim_routes r \
             ON r.kind = 1 AND r.queue_id = q.queue_id AND r.execution_mode = t.execution_mode \
         WHERE t.options_id = coalesce($21::integer, t.options_id) \
             AND q.priority = coalesce($22::smallint, q.priority) \
             AND t.retention_class_id = coalesce($23::smallint, t.retention_class_id) \
             AND ", within_value_limit!("$26::bigint", "s"), " \
             AND (d.deadline IS NULL OR d.deadline > d.due_at) \
             AND held.at IS NOT NULL \
             AND ($24::timestamptz IS NULL \
                 OR (held.at - $24::timestamptz <= $25::bigint::float8 * interval '1 microsecond' \
                     AND $24::timestamptz - c.called_at <= $25::bigint::float8 * interval '1 microsecond')) \
             AND CASE WHEN NOT (", runs_at_read_committed!(), ") THEN false \
                 WHEN $18::boolean THEN perennial.perennial_id_range_admit_one(( \
                     SELECT p.range_id FROM (SELECT 1) AS one JOIN ", range_of_id!("$13::smallint", "$1::uuid"), " \
                 )) ELSE true END \
     ), route_priority AS ( \
         INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT go.route_id, $11::smallint FROM go \
         ON CONFLICT (route_id, priority) DO NOTHING RETURNING 1 \
     ), new_key AS ( \
         INSERT INTO perennial.perennial_idempotency_keys ( \
             key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) \
         SELECT $3::uuid, $1::uuid, $2::uuid, NULL, $17::bigint::float8 * interval '1 microsecond', 1::smallint, 1::smallint, NULL \
         FROM go WHERE $3::uuid IS NOT NULL AND (SELECT count(*) FROM route_priority) >= 0 \
         ON CONFLICT (key_digest) DO NOTHING RETURNING 1 \
     ), run AS ( \
         INSERT INTO perennial.perennial_task_runs ( \
             id, request_digest, key_digest, trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, \
             priority, max_attempts, retention_class_id, origin, deadline_scope, answer_due_at, answer_limit_kind, \
             invocation, input, trace_carrier, key_text) \
         SELECT $1::uuid, $2::uuid, $3::uuid, $4::uuid, $5::timestamptz, go.due_at, go.deadline, go.task_name_id, \
             go.route_id, go.options_id, $11::smallint, $12::smallint, $13::smallint, 1::smallint, $10::smallint, go.due_at, \
             1::smallint, 1::smallint, $14::bytea, $15::text, $16::bytea \
         FROM go WHERE CASE WHEN $3::uuid IS NULL THEN true ELSE (SELECT count(*) FROM new_key) = 1 END \
         RETURNING id, due_at, deadline, task_name_id, route_id, sent_at \
     ), feed AS ( \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), 1::smallint, \
             perennial.perennial_feed_event(1::smallint, run.id, NULL::uuid, 1::smallint, 1::smallint, run.task_name_id::bigint, \
                 run.sent_at, NULL::bytea, NULL::text) \
         FROM run \
     ), entry AS ( \
         INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, deadline, route_id, task_name_id, priority, state, attempt, claims, origin, \
             suspect_count, retention_class_id) \
         SELECT run.id, run.due_at, run.deadline, run.route_id, run.task_name_id, $11::smallint, 1::smallint, 1::smallint, \
             0::smallint, 1::smallint, 0::smallint, $13::smallint \
         FROM run \
     ) \
     SELECT run.id, run.due_at, run.deadline, run.route_id, \
         CASE WHEN $28::boolean \
             THEN perennial.perennial_owe_notice($29::text || run.route_id::text, $30::text) END AS owed \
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
        ParameterType::Int8, // $26 stored bytes of the item
        ParameterType::Int4, // $27 the class id of the call lock
        ParameterType::Bool, // $28 whether the commit owes the notice of the route in the outbox
        ParameterType::Text, // $29 the prefix of a route doorbell
        ParameterType::Text, // $30 the payload of the doorbell
    ],
);

/// The follower of [`SEND_ONE_ITEM`]: it rings the doorbell of the route of the task run
/// `$3` when the entry of that run waits. It goes to the connection together with the
/// send, and the server runs it after the commit of the send, in a transaction of its own
/// that writes nothing.
///
/// A send that wrote nothing has no entry, and the follower finds no row. A repeat of a
/// send whose first copy still waits rings once more, and a worker answers with one claim.
/// An entry that a worker claimed before the follower ran needs no doorbell, and gets none.
///
/// It sets `synchronous_commit` off for its own transaction, as a claim does. A
/// `pg_notify` gives its transaction an id at the commit, and the read of the entry can
/// write WAL (it prunes a page). A commit with an id and WAL waits for the flush, and for
/// a synchronous standby, while it holds the notify lock of the server. This transaction
/// has nothing to keep: its commit waits for neither.
static RING_DOORBELL_OF_ONE_RUN: TypedStatement = TypedStatement::new(
    RING_DOORBELL_STATEMENT,
    "SELECT set_config('synchronous_commit', 'off', true), \
         pg_notify($1::text || q.route_id::text, $2::text) \
     FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = $3::uuid AND q.state = 1",
    &[
        ParameterType::Text, // $1 the prefix of a route doorbell
        ParameterType::Text, // $2 the payload of the doorbell
        ParameterType::Uuid, // $3 the task run
    ],
);

/// Sends `item`, the one item of `request`, or writes no task run: then no row comes back.
/// `doorbells` says how the doorbell of its route reaches the workers: a second statement
/// rings it with the send, or the commit of the send owes it in the outbox.
///
/// Errors: as [`super::send_in_one_statement`].
pub(super) async fn send_one_item(
    pool: &CorePool,
    log: StatementLog,
    (request, item): (&OneStatementRequest<'_>, &PreparedTaskSend),
    (facts, has_range, times): (&CallFacts, bool, ItemTimes),
    (doorbells, deadline): (Doorbells, WorkDeadline),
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
    let owes = doorbells.are_owed();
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
        .value(&facts.total_bytes)
        .value(&LOCK_NS_CALL)
        .value(&owes)
        .value(&ROUTE_DOORBELL_PREFIX)
        .value(&SEND_DOORBELL_PAYLOAD)
        .finish();
    let rows = match doorbells {
        Doorbells::RungWithTheWrite => send_and_ring(pool, log, &bound, item, deadline).await,
        Doorbells::OwedInTheOutbox => send_alone(pool, log, &bound, item, deadline).await,
    };
    rows.map(|rows| (&SEND_ONE_ITEM, rows))
}

/// Runs `send`, the bound [`SEND_ONE_ITEM`] of `item`, alone. Its commit owes the notice of
/// the route in the outbox.
///
/// Errors: as [`super::send_in_one_statement`].
async fn send_alone(
    pool: &CorePool,
    log: StatementLog,
    send: &BoundStatement<'_>,
    item: &PreparedTaskSend,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, SendTaskError> {
    let mut connection = checkout_batch(pool, &SEND_ONE_ITEM, deadline).await?;
    query_on(&mut connection, log, send, deadline)
        .await
        .map_err(|failure| send_failure(failure, std::slice::from_ref(item)))
}

/// Runs `send`, the bound [`SEND_ONE_ITEM`] of `item`, with its follower
/// [`RING_DOORBELL_OF_ONE_RUN`], and gives the rows of the send. The pair is one round
/// trip on a connection that rang a doorbell before. On its first pair the two go one
/// after the other, with the prepare of the follower between them.
///
/// A follower that failed does not change the answer: it is logged as a warning, and the
/// claim poll of a worker finds the entry that the send wrote.
///
/// Errors: as [`super::send_in_one_statement`], for the send.
async fn send_and_ring(
    pool: &CorePool,
    log: StatementLog,
    send: &BoundStatement<'_>,
    item: &PreparedTaskSend,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, SendTaskError> {
    let ring = RING_DOORBELL_OF_ONE_RUN
        .bind()
        .value(&ROUTE_DOORBELL_PREFIX)
        .value(&SEND_DOORBELL_PAYLOAD)
        .value(&item.task_run_id)
        .finish();
    let mut connection = checkout_batch(pool, &SEND_ONE_ITEM, deadline).await?;
    let Followed { rows, follower } =
        query_with_follower_on(&mut connection, log, send, &ring, deadline)
            .await
            .map_err(|failure| send_failure(failure, std::slice::from_ref(item)))?;
    match follower {
        FollowerEnd::Ran => {}
        FollowerEnd::Failed(failure) => tracing::warn!(
            task_run_id = %item.task_run_id,
            error = %failure,
            "the statement that rings the doorbell of a send failed: {failure}; when the send \
             wrote its task run, the claim poll of a worker finds the run",
        ),
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::{
        checkout_batch, StatementLog, WorkDeadline, RING_DOORBELL_OF_ONE_RUN,
        ROUTE_DOORBELL_PREFIX, SEND_DOORBELL_PAYLOAD,
    };
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
    use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_db::db::PooledConnection;

    /// The value of `synchronous_commit` in the session of `connection`, read by a
    /// statement of its own.
    async fn synchronous_commit_of(
        connection: &mut PooledConnection,
        deadline: WorkDeadline,
    ) -> String {
        let answer = connection
            .query_unnamed(
                "test_read_synchronous_commit",
                perennial_core_db::db::CommitOfRun::ShowsNothing,
                "SELECT current_setting('synchronous_commit')",
                &[],
                &[],
                deadline,
            )
            .await
            .expect("read the setting of the session");
        answer.rows[0].get(0)
    }

    /// The text of the statement that rings the doorbell sets `synchronous_commit` off for
    /// its own transaction, with the call that a claim uses. So its commit waits for no
    /// flush and for no standby while it holds the notify lock of the server, and a warning
    /// of a cancelled wait can only come from the send.
    #[test]
    fn the_statement_that_rings_the_doorbell_commits_with_synchronous_commit_off() {
        let sql = RING_DOORBELL_OF_ONE_RUN.sql();
        assert!(
            sql.contains("set_config('synchronous_commit', 'off', true)"),
            "{sql}"
        );
    }

    /// On a server, the statement that rings the doorbell has the value `off` of
    /// `synchronous_commit` in its own transaction only: its own answer names the value,
    /// and the session has its value `on` again after it.
    #[tokio::test]
    async fn the_statement_that_rings_the_doorbell_sets_the_value_for_its_transaction_only() {
        let fx = TaskSendFixture::new().await;
        let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        let waiting = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send");
        let drain = NoticeDrain::LeaveInOutbox;
        let _sent = send_task(
            &fx.core,
            StatementLog::Off,
            drain,
            &waiting,
            SendMode::Fresh,
        )
        .await
        .expect("the send writes the entry of its run");
        let deadline = fx.core.caller_work_deadline();
        let mut connection = checkout_batch(&fx.core, &RING_DOORBELL_OF_ONE_RUN, deadline)
            .await
            .expect("a checkout");
        let _set = connection
            .execute_unnamed(
                "test_set_synchronous_commit",
                perennial_core_db::db::CommitOfRun::ShowsNothing,
                "SET synchronous_commit = on",
                &[],
                &[],
                deadline,
            )
            .await
            .expect("set the value of the session");
        let ring = RING_DOORBELL_OF_ONE_RUN
            .bind()
            .value(&ROUTE_DOORBELL_PREFIX)
            .value(&SEND_DOORBELL_PAYLOAD)
            .value(&waiting.task_run_id)
            .finish();

        let rows = connection
            .query(&ring, deadline)
            .await
            .expect("the statement runs");

        let in_its_transaction: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
        assert_eq!(in_its_transaction, ["off"], "the entry of the run waits");
        assert_eq!(synchronous_commit_of(&mut connection, deadline).await, "on");
        // The session has a value of its own now, so it does not go back to its pool.
        connection.discard();
    }

    /// The statement that rings the doorbell reads the entry of the run in the queue, which
    /// has no partitions, and no table of the runs.
    #[test]
    fn the_statement_that_rings_the_doorbell_reads_the_queue_entry_only() {
        let sql = RING_DOORBELL_OF_ONE_RUN.sql();
        assert_eq!(sql.matches("perennial.").count(), 1, "{sql}");
        assert!(
            sql.contains("FROM perennial.perennial_attempt_queue q"),
            "{sql}"
        );
    }
}
