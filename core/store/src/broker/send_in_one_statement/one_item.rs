//! The one statement for a send of exactly one item, in two texts: [`SEND_ONE_ITEM`] for an
//! item with no key, and [`SEND_ONE_KEYED_ITEM`]. The text with no key has no step for one,
//! because a step that writes nothing still costs its part of the plan at each send.
//!
//! Both write and refuse what the form for a list does ([`super`]), with two differences: the
//! notice of the route, and the pair of the route and the priority. The form for a list writes
//! a pair that is missing, and the form for one item leaves that to the transaction. The form for
//! a list reads its items from arrays and sums up over them, and for one item that costs more
//! than the writes of the feed event and the queue entry together. The test
//! `send_equivalence` holds the two forms and the transaction to the same rows.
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
    send_failure, CallFacts, ConnectionOfSend, Doorbells, ItemTimes, OneStatementRequest,
    StatementRows, CLOCK_SKEW_MICROS, RING_DOORBELL_STATEMENT,
};
use crate::broker::cluster_value_limit::within_value_limit;
use crate::broker::core_rows::{query_on, query_with_follower_on, StatementLog};
use crate::broker::doorbells::ROUTE_DOORBELL_PREFIX;
use crate::broker::enqueue_task::{SendTaskError, SEND_DOORBELL_PAYLOAD};
use crate::history::enqueue::PreparedTaskSend;
use crate::history::partitions::range_of_id::range_of_id;
use chrono::{DateTime, Utc};
use perennial_core_db::db::{
    runs_at_read_committed, BoundStatement, Followed, FollowerEnd, ParameterBinder, ParameterType,
    Row, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::LOCK_NS_CALL;
use perennial_core_model::wire::scalars::latest_readable_time;
use uuid::Uuid;

/// The steps `held` and `go` of both statements, with the parameters of
/// [`ONE_ITEM_PARAMETERS`]. `go` has one row, or no row: then nothing is written.
///
/// The call lock comes first, and the age of the id is read after it: a repeat that got the
/// lock after the last moment of the id knows that no copy runs, and that none can start.
/// `held.at` is NULL when a repeat holds the lock, and above READ COMMITTED, where the lock is
/// not asked for; then nothing is written.
///
/// An expected fact that is NULL is not compared. The admission of the id range has no
/// range when none is open: then it answers that NULL is not open, and nothing is written.
///
/// The last condition of `go` is a `CASE` that asks the level of the statement first
/// ([`runs_at_read_committed`]): above READ COMMITTED `go` has no row, and the admission
/// of the id range, which locks a row at such a level, is not called.
///
/// Then it asks for the pair of the route and the priority, because a claim reads only the
/// routes and priorities that have a pair. The statement reads the pair and does not write it:
/// a pair is never deleted, so the pair that the snapshot shows stays. When there is none, the
/// transaction writes it with the send. That is the first send of a route with a priority.
macro_rules! held_and_go {
    () => {
        concat!("held AS MATERIALIZED ( \
         SELECT CASE WHEN NOT (", runs_at_read_committed!(), ") THEN NULL \
             WHEN pg_try_advisory_xact_lock($24::integer, hashtext($1::uuid::text)) \
             THEN perennial.perennial_clock_timestamp() END AS at \
     ), go AS MATERIALIZED ( \
         SELECT t.task_name_id, t.options_id, r.route_id, d.due_at, d.deadline \
         FROM (SELECT perennial.perennial_now() AS db_now, perennial.perennial_clock_timestamp() AS called_at) c \
         CROSS JOIN LATERAL ( \
             SELECT coalesce($5::timestamptz, greatest(c.called_at, c.db_now) + $6::bigint::float8 * interval '1 microsecond') AS due_at, \
                 coalesce($7::timestamptz, greatest(c.called_at, c.db_now) + $8::bigint::float8 * interval '1 microsecond') AS deadline \
         ) d \
         CROSS JOIN held \
         CROSS JOIN perennial.perennial_cluster_settings s \
         JOIN perennial.perennial_task_names t ON t.name = $16::text AND t.kind = 1 AND t.run_limit_id IS NULL \
         JOIN perennial.perennial_queues q ON q.queue_id = CASE WHEN $17::text IS NULL THEN t.queue_id \
             ELSE (SELECT n.queue_id FROM perennial.perennial_queues n WHERE n.name = $17::text) END \
         JOIN perennial.perennial_claim_routes r \
             ON r.kind = 1 AND r.queue_id = q.queue_id AND r.execution_mode = t.execution_mode \
         WHERE t.options_id = coalesce($18::integer, t.options_id) \
             AND q.priority = coalesce($19::smallint, q.priority) \
             AND t.retention_class_id = coalesce($20::smallint, t.retention_class_id) \
             AND ", within_value_limit!("$23::bigint", "s"), " \
             AND (d.deadline IS NULL OR d.deadline > d.due_at) \
             AND greatest(d.due_at, d.deadline) <= $28::timestamptz \
             AND held.at IS NOT NULL \
             AND ($21::timestamptz IS NULL \
                 OR (held.at - $21::timestamptz <= $22::bigint::float8 * interval '1 microsecond' \
                     AND $21::timestamptz - c.called_at <= $22::bigint::float8 * interval '1 microsecond')) \
             AND CASE WHEN NOT (", runs_at_read_committed!(), ") THEN false \
                 WHEN NOT EXISTS (SELECT 1 FROM perennial.perennial_route_priorities pair \
                     WHERE pair.route_id = r.route_id AND pair.priority = $10::smallint) THEN false \
                 WHEN $15::boolean THEN perennial.perennial_id_range_admit_one(( \
                     SELECT p.range_id FROM (SELECT 1) AS one JOIN ", range_of_id!("$12::smallint", "$1::uuid"), " \
                 )) ELSE true END \
     )")
    };
}

/// The step `run` of a statement: it writes the task run from the row of `go`.
/// `$key_columns` and `$key_values` name the key columns of a keyed item with their values,
/// and `$condition` is the condition of the write. All three are empty for an item with no key.
macro_rules! run {
    ($key_columns:literal, $key_values:literal, $condition:literal) => {
        concat!("run AS ( \
         INSERT INTO perennial.perennial_task_runs ( \
             id, request_digest, trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, \
             priority, max_attempts, retention_class_id, origin, deadline_scope, answer_due_at, answer_limit_kind, \
             invocation, input, trace_carrier", $key_columns, ") \
         SELECT $1::uuid, $2::uuid, $3::uuid, $4::timestamptz, go.due_at, go.deadline, go.task_name_id, \
             go.route_id, go.options_id, $10::smallint, $11::smallint, $12::smallint, 1::smallint, $9::smallint, go.due_at, \
             1::smallint, 1::smallint, $13::bytea, $14::text", $key_values, " \
         FROM go", $condition, " \
         RETURNING id, due_at, deadline, task_name_id, route_id, sent_at \
     )")
    };
}

/// The steps `feed` and `entry` of both statements, and their answer: the written run, or
/// no row.
macro_rules! feed_entry_and_answer {
    () => {
        "feed AS ( \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), 1::smallint, \
             perennial.perennial_feed_event(1::smallint, run.id, NULL::uuid, 1::smallint, 1::smallint, run.task_name_id::bigint, \
                 run.sent_at, NULL::bytea, NULL::text) \
         FROM run \
     ), entry AS ( \
         INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, deadline, route_id, task_name_id, priority, state, attempt, claims, origin, \
             suspect_count, retention_class_id) \
         SELECT run.id, run.due_at, run.deadline, run.route_id, run.task_name_id, $10::smallint, 1::smallint, 1::smallint, \
             0::smallint, 1::smallint, 0::smallint, $12::smallint \
         FROM run \
     ) \
     SELECT run.id, run.due_at, run.deadline, run.route_id, \
         CASE WHEN $25::boolean \
             THEN perennial.perennial_owe_notice($26::text || run.route_id::text, $27::text) END AS owed \
     FROM run"
    };
}

/// The parameters of [`SEND_ONE_KEYED_ITEM`]: those of [`ONE_ITEM_PARAMETERS`], then the
/// three of the key.
const KEYED_ITEM_PARAMETERS: &[ParameterType] = &[
    ParameterType::Uuid,        // $1 id
    ParameterType::Uuid,        // $2 request_digest
    ParameterType::Uuid,        // $3 trace_id
    ParameterType::Timestamptz, // $4 sent_at
    ParameterType::Timestamptz, // $5 the due time that the call names
    ParameterType::Int8,        // $6 or the microseconds after the call
    ParameterType::Timestamptz, // $7 the deadline that the call names
    ParameterType::Int8,        // $8 or the microseconds after the call
    ParameterType::Int2,        // $9 deadline_scope
    ParameterType::Int2,        // $10 priority
    ParameterType::Int2,        // $11 max_attempts
    ParameterType::Int2,        // $12 retention_class_id
    ParameterType::Bytea,       // $13 input
    ParameterType::Text,        // $14 trace_carrier
    ParameterType::Bool,        // $15 whether the class has id ranges
    ParameterType::Text,        // $16 task name
    ParameterType::Text,        // $17 queue name
    ParameterType::Int4,        // $18 expected options_id
    ParameterType::Int2,        // $19 expected queue priority
    ParameterType::Int2,        // $20 expected retention class of the task
    ParameterType::Timestamptz, // $21 the time of the id, NULL: not compared
    ParameterType::Int8,        // $22 the clock skew in microseconds
    ParameterType::Int8,        // $23 stored bytes of the item
    ParameterType::Int4,        // $24 the class id of the call lock
    ParameterType::Bool,        // $25 whether the commit owes the notice of the route in the outbox
    ParameterType::Text,        // $26 the prefix of a route doorbell
    ParameterType::Text,        // $27 the payload of the doorbell
    ParameterType::Timestamptz, // $28 the latest time that every client reads
    ParameterType::Uuid,        // $29 key_digest
    ParameterType::Bytea,       // $30 key_text
    ParameterType::Int8,        // $31 keep_micros
];

/// The parameters `$1` to `$28`, which both statements have. [`ItemValues::bind`] gives
/// their values.
const ONE_ITEM_PARAMETERS: &[ParameterType] = KEYED_ITEM_PARAMETERS.split_at(28).0;

/// The send of one item that has no key. It has no step for a key, so it never waits for
/// another send.
static SEND_ONE_ITEM: TypedStatement = TypedStatement::new(
    "enqueue_send_one_item",
    concat!(
        "WITH ",
        held_and_go!(),
        ", ",
        run!("", "", ""),
        ", ",
        feed_entry_and_answer!()
    ),
    ONE_ITEM_PARAMETERS,
);

/// The send of one item with a key: the key is written before the run, and the run only
/// when the key is new. An insert of the key waits for another transaction that has
/// written the same key and not ended.
static SEND_ONE_KEYED_ITEM: TypedStatement = TypedStatement::new(
    "enqueue_send_one_keyed_item",
    concat!("WITH ", held_and_go!(), ", new_key AS ( \
         INSERT INTO perennial.perennial_idempotency_keys ( \
             key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) \
         SELECT $29::uuid, $1::uuid, $2::uuid, NULL, $31::bigint::float8 * interval '1 microsecond', 1::smallint, 1::smallint, NULL \
         FROM go \
         ON CONFLICT (key_digest) DO NOTHING RETURNING 1 \
     ), ", run!(", key_digest, key_text", ", $29::uuid, $30::bytea", " WHERE (SELECT count(*) FROM new_key) = 1"), ", ",
        feed_entry_and_answer!()),
    KEYED_ITEM_PARAMETERS,
);

/// The follower of the send of one item: it rings the doorbell of the route of the task run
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

/// The values of the parameters that both statements have ([`ONE_ITEM_PARAMETERS`]), made from
/// one call. The statement borrows them.
struct ItemValues<'a> {
    item: &'a PreparedTaskSend,
    trace_id: Option<Uuid>,
    trace_carrier: Option<&'a str>,
    times: ItemTimes,
    deadline_scope: Option<i16>,
    has_range: bool,
    queue: Option<&'a str>,
    options_id: Option<i32>,
    queue_priority: Option<i16>,
    class_id: Option<i16>,
    id_time: Option<DateTime<Utc>>,
    total_bytes: i64,
    owes: bool,
    latest_time: DateTime<Utc>,
}

impl<'a> ItemValues<'a> {
    fn new(
        (request, item): (&OneStatementRequest<'a>, &'a PreparedTaskSend),
        (facts, has_range, times): (&CallFacts, bool, ItemTimes),
        doorbells: Doorbells,
    ) -> Self {
        let queue = item.queue_override.as_deref();
        let trace = item.trace.as_ref();
        let compared = request
            .made_with
            .map(|made_with| made_with.compared_facts(queue));
        Self {
            item,
            trace_id: trace.map(|trace| trace.trace_id),
            trace_carrier: trace.map(|trace| trace.trace_carrier.as_str()),
            times,
            deadline_scope: item.deadline.map(|deadline| deadline.scope().to_db_code()),
            has_range,
            queue,
            options_id: compared.map(|facts| facts.options_id),
            queue_priority: compared.map(|facts| facts.queue_priority),
            class_id: compared.and_then(|facts| facts.retention_class_id),
            id_time: facts.id_times.map(|(oldest, _newest)| oldest),
            total_bytes: facts.total_bytes,
            owes: doorbells.are_owed(),
            latest_time: latest_readable_time(),
        }
    }

    /// `statement` with the values of `$1` to `$28`.
    fn bind<'b>(&'b self, statement: &'b TypedStatement) -> ParameterBinder<'b> {
        statement
            .bind()
            .value(&self.item.task_run_id)
            .value(&self.item.request_digest)
            .value(&self.trace_id)
            .value(&self.item.sent_at)
            .value(&self.times.due_named)
            .value(&self.times.due_after)
            .value(&self.times.deadline_at)
            .value(&self.times.deadline_after)
            .value(&self.deadline_scope)
            .value(&self.item.priority)
            .value(&self.item.max_attempts)
            .value(&self.item.retention_class_id)
            .value(&self.item.encoded_input)
            .value(&self.trace_carrier)
            .value(&self.has_range)
            .value(&self.item.task_name)
            .value(&self.queue)
            .value(&self.options_id)
            .value(&self.queue_priority)
            .value(&self.class_id)
            .value(&self.id_time)
            .value(&CLOCK_SKEW_MICROS)
            .value(&self.total_bytes)
            .value(&LOCK_NS_CALL)
            .value(&self.owes)
            .value(&ROUTE_DOORBELL_PREFIX)
            .value(&SEND_DOORBELL_PAYLOAD)
            .value(&self.latest_time)
    }
}

/// Sends `item`, the one item of `request`, or writes no task run: then no row comes back.
/// `doorbells` says how the doorbell of its route reaches the workers: a second statement
/// rings it with the send, or the commit of the send owes it in the outbox.
///
/// Errors: as [`super::send_in_one_statement`].
pub(super) async fn send_one_item(
    connection: ConnectionOfSend<'_>,
    log: StatementLog,
    (request, item): (&OneStatementRequest<'_>, &PreparedTaskSend),
    facts: (&CallFacts, bool, ItemTimes),
    (doorbells, deadline): (Doorbells, WorkDeadline),
) -> Result<StatementRows, SendTaskError> {
    let values = ItemValues::new((request, item), facts, doorbells);
    let (statement, send) = match item.once.as_ref() {
        None => (&SEND_ONE_ITEM, values.bind(&SEND_ONE_ITEM).finish()),
        Some(once) => {
            let bound = values
                .bind(&SEND_ONE_KEYED_ITEM)
                .value(&once.key_digest)
                .value(&once.encoded_key_text)
                .value(&once.keep_micros)
                .finish();
            (&SEND_ONE_KEYED_ITEM, bound)
        }
    };
    let rows = match doorbells {
        Doorbells::RungWithTheWrite => send_and_ring(connection, log, &send, item, deadline).await,
        Doorbells::OwedInTheOutbox => send_alone(connection, log, &send, item, deadline).await,
    };
    rows.map(|rows| (statement, rows))
}

/// Runs `send`, the bound statement of `item`, alone. Its commit owes the notice of the
/// route in the outbox.
///
/// Errors: as [`super::send_in_one_statement`].
async fn send_alone(
    connection: ConnectionOfSend<'_>,
    log: StatementLog,
    send: &BoundStatement<'_>,
    item: &PreparedTaskSend,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, SendTaskError> {
    let mut connection = connection.checked_out(send.statement(), deadline).await?;
    query_on(&mut connection, log, send, deadline)
        .await
        .map_err(|failure| send_failure(failure, std::slice::from_ref(item)))
}

/// Runs `send`, the bound statement of `item`, with its follower
/// [`RING_DOORBELL_OF_ONE_RUN`], and gives the rows of the send. The pair is one round
/// trip on a connection that rang a doorbell before. On its first pair the two go one
/// after the other, with the prepare of the follower between them.
///
/// A follower that failed does not change the answer: it is logged as a warning, and the
/// claim poll of a worker finds the entry that the send wrote.
///
/// Errors: as [`super::send_in_one_statement`], for the send.
async fn send_and_ring(
    connection: ConnectionOfSend<'_>,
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
    let mut connection = connection.checked_out(send.statement(), deadline).await?;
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
mod plan_tests;

#[cfg(test)]
mod tests {
    use super::{
        StatementLog, WorkDeadline, RING_DOORBELL_OF_ONE_RUN, ROUTE_DOORBELL_PREFIX,
        SEND_DOORBELL_PAYLOAD,
    };
    use crate::broker::core_rows::checkout_batch;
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
