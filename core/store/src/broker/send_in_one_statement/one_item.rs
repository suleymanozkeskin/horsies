//! The one statement for a send of exactly one item, in four texts ([`statement_of`]): for an item
//! with no key and for one with a key, each for a route that is known to have the priority of the
//! item and for another one. A text has no step that its send does not need, because a step that
//! writes nothing or finds its row still costs its part of the plan at each send.
//!
//! A send reads no row of its task, its queue or its route. The client gives the ids, with the
//! digest of the registry that they come from, and the statement writes them only while the
//! registry has that digest ([`RegisteredTarget`]).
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
    send_failure, CallFacts, ConnectionOfSend, Doorbells, ItemTimes, StatementRows,
    CLOCK_SKEW_MICROS, RING_DOORBELL_STATEMENT,
};
use crate::broker::cluster_value_limit::within_value_limit;
use crate::broker::core_rows::{query_on, query_with_follower_on, StatementLog};
use crate::broker::doorbells::ROUTE_DOORBELL_PREFIX;
use crate::broker::enqueue_task::{SendTaskError, SEND_DOORBELL_PAYLOAD};
use crate::history::enqueue::PreparedTaskSend;
use crate::history::partitions::range_of_id::range_of_id;
use chrono::{DateTime, Utc};
use perennial_core_db::db::send_defaults_cache::{PriorityOnRoute, RegisteredTarget};
use perennial_core_db::db::{
    runs_at_read_committed, BoundStatement, Followed, FollowerEnd, ParameterBinder, ParameterType,
    Row, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::LOCK_NS_CALL;
use perennial_core_model::core::keys::PreparedOnceKey;
use perennial_core_model::wire::scalars::latest_readable_time;
use uuid::Uuid;

/// The steps `held` and `go` of every statement, with the parameters of
/// [`ONE_ITEM_PARAMETERS`]. `go` has one row, or no row: then nothing is written.
///
/// The call lock comes first, and the age of the id is read after it: a repeat that got the
/// lock after the last moment of the id knows that no copy runs, and that none can start.
/// `held.at` is NULL when a repeat holds the lock, and above READ COMMITTED, where the lock is
/// not asked for; then nothing is written.
///
/// `$19` is the digest of the registry that gave the ids `$16` to `$18`. When the registry has
/// another one, `go` has no row. The admission of the id range has no range when none is open:
/// then it answers that NULL is not open, and nothing is written.
///
/// The last condition of `go` is a `CASE` that asks the level of the statement first
/// ([`runs_at_read_committed`]): above READ COMMITTED `go` has no row, and the admission
/// of the id range, which locks a row at such a level, is not called.
///
/// `$route_has_priority` is the next arm of that `CASE`: empty, or [`the_route_has_the_priority`].
macro_rules! held_and_go {
    ($route_has_priority:expr) => {
        concat!("held AS MATERIALIZED ( \
         SELECT CASE WHEN NOT (", runs_at_read_committed!(), ") THEN NULL \
             WHEN pg_try_advisory_xact_lock($23::integer, hashtext($1::uuid::text)) \
             THEN perennial.perennial_clock_timestamp() END AS at \
     ), go AS MATERIALIZED ( \
         SELECT $16::integer AS task_name_id, $17::integer AS options_id, $18::integer AS route_id, d.due_at, d.deadline \
         FROM (SELECT perennial.perennial_now() AS db_now, perennial.perennial_clock_timestamp() AS called_at) c \
         CROSS JOIN LATERAL ( \
             SELECT coalesce($5::timestamptz, greatest(c.called_at, c.db_now) + $6::bigint::float8 * interval '1 microsecond') AS due_at, \
                 coalesce($7::timestamptz, greatest(c.called_at, c.db_now) + $8::bigint::float8 * interval '1 microsecond') AS deadline \
         ) d \
         CROSS JOIN held \
         JOIN perennial.perennial_cluster_settings s ON s.registry_digest = $19::uuid \
         WHERE ", within_value_limit!("$22::bigint", "s"), " \
             AND (d.deadline IS NULL OR d.deadline > d.due_at) \
             AND greatest(d.due_at, d.deadline) <= $27::timestamptz \
             AND held.at IS NOT NULL \
             AND ($20::timestamptz IS NULL \
                 OR (held.at - $20::timestamptz <= $21::bigint::float8 * interval '1 microsecond' \
                     AND $20::timestamptz - c.called_at <= $21::bigint::float8 * interval '1 microsecond')) \
             AND CASE WHEN NOT (", runs_at_read_committed!(), ") THEN false", $route_has_priority, " \
                 WHEN $15::boolean THEN perennial.perennial_id_range_admit_one(( \
                     SELECT p.range_id FROM (SELECT 1) AS one JOIN ", range_of_id!("$12::smallint", "$1::uuid"), " \
                 )) ELSE true END \
     )")
    };
}

/// The arm of the last condition of `go` that looks for the pair of the route and the priority,
/// because a claim reads only the routes and priorities that have a pair. The statement reads
/// the pair and does not write it: a pair is never deleted, so the pair that the snapshot shows
/// stays. When there is none, the transaction writes it with the send. That is the first send of
/// a route with a priority that is not the one of the queue of the task.
macro_rules! the_route_has_the_priority {
    () => {
        " \
                 WHEN NOT EXISTS (SELECT 1 FROM perennial.perennial_route_priorities pair \
                     WHERE pair.route_id = $18::integer AND pair.priority = $10::smallint) THEN false"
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

/// The steps `feed` and `entry` of every statement, and its answer: the written run, or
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
         CASE WHEN $24::boolean \
             THEN perennial.perennial_owe_notice($25::text || run.route_id::text, $26::text) END AS owed \
     FROM run"
    };
}

/// The step `new_key` of a statement for an item with a key: it writes the key when `go` has a
/// row and no other call has the key.
macro_rules! new_key {
    () => {
        "new_key AS ( \
         INSERT INTO perennial.perennial_idempotency_keys ( \
             key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) \
         SELECT $28::uuid, $1::uuid, $2::uuid, NULL, $30::bigint::float8 * interval '1 microsecond', 1::smallint, 1::smallint, NULL \
         FROM go \
         ON CONFLICT (key_digest) DO NOTHING RETURNING 1 \
     )"
    };
}

/// The text for an item with no key. It has no step for a key, so it never waits for another
/// send. `$route_has_priority` is that of [`held_and_go`].
macro_rules! send_of_an_item {
    ($route_has_priority:expr) => {
        concat!(
            "WITH ",
            held_and_go!($route_has_priority),
            ", ",
            run!("", "", ""),
            ", ",
            feed_entry_and_answer!()
        )
    };
}

/// The text for an item with a key: the key is written before the run, and the run only when
/// the key is new. An insert of the key waits for another transaction that has written the same
/// key and not ended. `$route_has_priority` is that of [`held_and_go`].
macro_rules! send_of_a_keyed_item {
    ($route_has_priority:expr) => {
        concat!(
            "WITH ",
            held_and_go!($route_has_priority),
            ", ",
            new_key!(),
            ", ",
            run!(
                ", key_digest, key_text",
                ", $28::uuid, $29::bytea",
                " WHERE (SELECT count(*) FROM new_key) = 1"
            ),
            ", ",
            feed_entry_and_answer!()
        )
    };
}

/// The parameters of a statement for an item with a key: those of [`ONE_ITEM_PARAMETERS`], then
/// the three of the key.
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
    ParameterType::Int4,        // $16 task_name_id
    ParameterType::Int4,        // $17 options_id
    ParameterType::Int4,        // $18 route_id
    ParameterType::Uuid,        // $19 the digest of the registry that gave the three ids
    ParameterType::Timestamptz, // $20 the time of the id, NULL: not compared
    ParameterType::Int8,        // $21 the clock skew in microseconds
    ParameterType::Int8,        // $22 stored bytes of the item
    ParameterType::Int4,        // $23 the class id of the call lock
    ParameterType::Bool,        // $24 whether the commit owes the notice of the route in the outbox
    ParameterType::Text,        // $25 the prefix of a route doorbell
    ParameterType::Text,        // $26 the payload of the doorbell
    ParameterType::Timestamptz, // $27 the latest time that every client reads
    ParameterType::Uuid,        // $28 key_digest
    ParameterType::Bytea,       // $29 key_text
    ParameterType::Int8,        // $30 keep_micros
];

/// The parameters `$1` to `$27`, which every statement has. [`ItemValues::bind`] gives their
/// values.
const ONE_ITEM_PARAMETERS: &[ParameterType] = KEYED_ITEM_PARAMETERS.split_at(27).0;

/// The usual send: an item with no key, with the priority of the queue of its task.
static SEND_ONE_ITEM: TypedStatement = TypedStatement::new(
    "enqueue_send_one_item",
    send_of_an_item!(""),
    ONE_ITEM_PARAMETERS,
);

/// An item with no key and another priority, or on a queue that the call names.
static SEND_ONE_ITEM_WITH_ITS_PRIORITY: TypedStatement = TypedStatement::new(
    "enqueue_send_one_item_with_its_priority",
    send_of_an_item!(the_route_has_the_priority!()),
    ONE_ITEM_PARAMETERS,
);

/// An item with a key, with the priority of the queue of its task.
static SEND_ONE_KEYED_ITEM: TypedStatement = TypedStatement::new(
    "enqueue_send_one_keyed_item",
    send_of_a_keyed_item!(""),
    KEYED_ITEM_PARAMETERS,
);

/// An item with a key and another priority, or on a queue that the call names.
static SEND_ONE_KEYED_ITEM_WITH_ITS_PRIORITY: TypedStatement = TypedStatement::new(
    "enqueue_send_one_keyed_item_with_its_priority",
    send_of_a_keyed_item!(the_route_has_the_priority!()),
    KEYED_ITEM_PARAMETERS,
);

/// The statement for an item with the key `once` on a route of which `priority` says what is
/// known. Pure.
fn statement_of(
    once: Option<&PreparedOnceKey>,
    priority: PriorityOnRoute,
) -> &'static TypedStatement {
    match (once, priority) {
        (None, PriorityOnRoute::GivenByTheRegistration) => &SEND_ONE_ITEM,
        (None, PriorityOnRoute::NotKnown) => &SEND_ONE_ITEM_WITH_ITS_PRIORITY,
        (Some(_), PriorityOnRoute::GivenByTheRegistration) => &SEND_ONE_KEYED_ITEM,
        (Some(_), PriorityOnRoute::NotKnown) => &SEND_ONE_KEYED_ITEM_WITH_ITS_PRIORITY,
    }
}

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

/// What the client knows of the one item of a send before its statement.
pub(super) struct OneItem<'a> {
    pub item: &'a PreparedTaskSend,
    pub times: ItemTimes,
    /// Whether the retention class of the item has id ranges.
    pub has_range: bool,
    pub target: RegisteredTarget,
    pub priority: PriorityOnRoute,
}

/// The values of the parameters that every statement has ([`ONE_ITEM_PARAMETERS`]), made from
/// one call. The statement borrows them.
struct ItemValues<'a> {
    item: &'a PreparedTaskSend,
    trace_id: Option<Uuid>,
    trace_carrier: Option<&'a str>,
    times: ItemTimes,
    deadline_scope: Option<i16>,
    has_range: bool,
    target: RegisteredTarget,
    registry_digest: Uuid,
    id_time: Option<DateTime<Utc>>,
    total_bytes: i64,
    owes: bool,
    latest_time: DateTime<Utc>,
}

impl<'a> ItemValues<'a> {
    fn new(known: &OneItem<'a>, facts: &CallFacts, doorbells: Doorbells) -> Self {
        let item = known.item;
        let trace = item.trace.as_ref();
        Self {
            item,
            trace_id: trace.map(|trace| trace.trace_id),
            trace_carrier: trace.map(|trace| trace.trace_carrier.as_str()),
            times: known.times,
            deadline_scope: item.deadline.map(|deadline| deadline.scope().to_db_code()),
            has_range: known.has_range,
            target: known.target,
            registry_digest: known.target.registry.stored(),
            id_time: facts.id_times.map(|(oldest, _newest)| oldest),
            total_bytes: facts.total_bytes,
            owes: doorbells.are_owed(),
            latest_time: latest_readable_time(),
        }
    }

    /// `statement` with the values of `$1` to `$27`.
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
            .value(&self.target.task_name_id)
            .value(&self.target.options_id)
            .value(&self.target.route_id)
            .value(&self.registry_digest)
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

/// Sends the item of `known`, or writes no task run: then no row comes back. `doorbells` says
/// how the doorbell of its route reaches the workers: a second statement rings it with the send,
/// or the commit of the send owes it in the outbox.
///
/// Errors: as [`super::send_in_one_statement`].
pub(super) async fn send_one_item(
    connection: ConnectionOfSend<'_>,
    log: StatementLog,
    (known, facts): (OneItem<'_>, &CallFacts),
    (doorbells, deadline): (Doorbells, WorkDeadline),
) -> Result<StatementRows, SendTaskError> {
    let item = known.item;
    let values = ItemValues::new(&known, facts, doorbells);
    let statement = statement_of(item.once.as_ref(), known.priority);
    let bound = values.bind(statement);
    let send = match item.once.as_ref() {
        None => bound.finish(),
        Some(once) => bound
            .value(&once.key_digest)
            .value(&once.encoded_key_text)
            .value(&once.keep_micros)
            .finish(),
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
