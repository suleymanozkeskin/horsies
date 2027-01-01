//! The usual send in one round trip: one statement in autocommit that writes every item,
//! or writes nothing ([`send_in_one_statement`]).
//!
//! It serves a send of an app with no run limit and no key conflict. In every other case it writes
//! no run and says so ([`OneStatementSend::NotWritten`]), and the caller sends with the
//! transaction ([`super::enqueue_task`]). So each refusal of a send comes from the
//! transaction, and this module names none.
//!
//! Sends of one item that wait for a connection together can go in one list too: a group
//! ([`group`]). A list is one call or a group, and its [`WriteMode`] says which.
//!
//! A send that cannot take the statement, because its commit holds the claim of an attempt or
//! because its caller owns the transaction, calls a function of the schema ([`by_function`]).
//!
//! There are two forms of the statement: one for exactly one item ([`one_item`]), and the one
//! below for a list. They write and refuse the same, except the notice of the route and the
//! route priority. The list owes the notice in the outbox, and the one item has it rung by a
//! second statement in the same round trip; through a transaction pooler the one item owes it
//! too. The list writes a route priority that is missing, and the one item writes nothing then:
//! the transaction writes the route priority with the send, once for a route and a priority.
//!
//! Both forms write only at READ COMMITTED ([`runs_at_read_committed`]). They insert the key,
//! and the list its route priorities, with `ON CONFLICT DO NOTHING`. When another send
//! committed the same row after the snapshot of the statement, READ COMMITTED sees the conflict
//! and inserts nothing.
//! Above READ COMMITTED the server refuses the statement with `40001`, and the admission of an
//! id range locks its row there. The statement has such a level only on a session that the pool
//! does not set: behind PgBouncer in transaction mode, with a default level above READ
//! COMMITTED. There it writes nothing, and the transaction sends at READ COMMITTED.
//!
//! The steps of the statement run in the order of the transaction, each one after the
//! rows of the step before it: the admission of the id ranges, the route priorities, the
//! key, the task runs with their feed events, the queue entries, and for a list the
//! notices owed.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub(crate) mod by_function;
pub(crate) mod group;
mod one_item;

use one_item::OneItem;

use crate::broker::cluster_value_limit::{value_limit_columns, within_value_limit};
use std::collections::HashMap;
use std::hash::Hash;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{checkout_batch, column, query_on, StatementLog};
use crate::broker::doorbells::ROUTE_DOORBELL_PREFIX;
use crate::broker::enqueue_task::{
    is_unique_violation, NoticeDrain, SendItemOutcome, SendLimitDisposition, SendMode,
    SendTaskBatchAnswer, SendTaskError, SendTaskLineage, SEND_DOORBELL_PAYLOAD,
};
use crate::broker::error::BrokerError;
use crate::history::enqueue::{PreparedTaskSend, TaskSendDeadline, TaskSendDue};
use crate::history::identity::uuid7::uuid7_birth_at;
use crate::history::partitions::range_of_id::range_of_id;
use perennial_core_db::db::claim_of_call::ClaimOfCall;
use perennial_core_db::db::send_defaults_cache::{NoTarget, RegisteredTarget, TaskSendDefaults};
use perennial_core_db::db::{
    runs_at_read_committed, AutocommitWrite, BoundStatement, CorePool, ParameterType,
    PooledConnection, Row, StatementFailure, StatementProtocol, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::defaults::{
    LOCK_NS_CALL, MAX_CLIENT_CLOCK_SKEW_SECS, STORED_VALUE_MAXIMUM,
};
use perennial_core_model::wire::scalars::latest_readable_time;

/// The largest whole number up to which the server multiplies an interval exactly: it
/// takes the factor as a double. A longer time goes to the transaction.
pub(crate) const EXACT_MICROS_MAXIMUM: i64 = 1 << 53;

/// How far the clock of a client may be off, in microseconds.
pub(crate) const CLOCK_SKEW_MICROS: i64 = MAX_CLIENT_CLOCK_SKEW_SECS * 1_000_000;

/// The name of the statement that rings the doorbell of a send of one item ([`one_item`]).
/// A test that cuts the statement names it.
pub const RING_DOORBELL_STATEMENT: &str = "enqueue_ring_doorbell_of_one_run";

/// Which form of the statement sends the items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementForm {
    /// The form for one item when there is one item, else the form for a list.
    ByCount,
    /// The form for a list, also for one item: a test compares the forms.
    #[cfg(any(test, feature = "test-support"))]
    List,
}

/// Whether the statement sent the items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OneStatementSend {
    /// Every item is committed.
    Sent(SendTaskBatchAnswer),
    /// No task run is written. The transaction answers this send.
    NotWritten(NotWritten),
}

/// Why the statement sent no item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotWritten {
    /// The client saw it before the statement: no round trip was used.
    NotAsked(NotAsked),
    /// The server saw it: a registry that changed after the client read it, a key that exists,
    /// a closed id range, a value over the limit, a time that the rules refuse, a statement that
    /// does not run at READ COMMITTED, or for one item a route that no send with its
    /// priority has used.
    AtTheServer,
}

/// Why the client does not ask the server for the send in one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotAsked {
    /// The `COMMIT` of the call has a duty, and this module has no statement that does it: it
    /// serves one item with no key and no run limit of a queued attempt
    /// ([`by_function::send_for_attempt`]).
    CommitHasADuty,
    /// A run made the send, or it is a rerun or a fire of a schedule.
    OtherOrigin,
    /// An item names a run limit. A task can have one that its item does not name:
    /// [`NotAsked::NoTarget`].
    RunLimit,
    /// More than one item has a key: a conflict of one must undo the others.
    SeveralKeys,
    /// The pool has not read the retention class of an item yet, or not found it open.
    ClassNotRead,
    /// The registry gives no target for an item.
    NoTarget(NoTarget),
    /// A time or a size outside the exact range of the statement.
    OutOfRange,
}

/// What the statement for a list does when a rule refuses one of its items.
///
/// Some rules hold for the whole list, and then no item is written in either mode: a call lock
/// that is not free, an id range that is missing or not open, and ids that are too old or too
/// new.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteMode {
    /// The items are one call: it writes every item or none. It takes the call lock of the
    /// first id, for which a repeat asks. The value limit holds for the bytes of all items
    /// together.
    AllOrNothing { total_bytes: i64 },
    /// Each item is a call of its own ([`group`]): it leaves out an item that a rule refuses
    /// and writes the others. It takes the call lock of every id. The value limit holds for
    /// each item.
    EachOnItsOwn,
}

/// A [`WriteMode`] as the statement takes it.
struct ModeParameters {
    /// What the value limit of a batch is compared with. `None`: each item is on its own, and
    /// the statement compares its input.
    bytes_of_the_batch: Option<i64>,
    each_on_its_own: bool,
}

impl WriteMode {
    /// The one place that turns a mode into parameters. Pure.
    fn parameters(self) -> ModeParameters {
        match self {
            Self::AllOrNothing { total_bytes } => ModeParameters {
                bytes_of_the_batch: Some(total_bytes),
                each_on_its_own: false,
            },
            Self::EachOnItsOwn => ModeParameters {
                bytes_of_the_batch: None,
                each_on_its_own: true,
            },
        }
    }
}

/// Parameters: the items `$1` to `$19`, the targets (a task with a queue) `$20` to `$23`,
/// and the facts of the call `$24` to `$33`. The call locks come first, and the age of the ids
/// is read after them, as in [`one_item`]. A target is the ids that the client read and the
/// digest of the registry that gave them ([`RegisteredTarget`]): it is no row of `target` when
/// the registry has another digest. A due time or a deadline after `$33` is refused.
///
/// `$24` and `$31` say the [`WriteMode`]. An item whose target is not found is no row of
/// `item`, and when each item is on its own, neither is one that a rule refuses: so nothing
/// after that step sees it. A batch stops in `fits` for such an item.
static SEND_ITEMS: TypedStatement = TypedStatement::new(
    "enqueue_send_in_one_statement",
    concat!("WITH held AS MATERIALIZED ( \
         SELECT CASE WHEN NOT (", runs_at_read_committed!(), ") THEN NULL \
                     WHEN (SELECT pg_catalog.bool_and(pg_try_advisory_xact_lock($30::integer, hashtext(k.id::text))) \
                           FROM pg_catalog.unnest( \
                               CASE WHEN $31::boolean THEN $1::uuid[] ELSE ($1::uuid[])[1:1] END \
                           ) AS k(id)) \
                     THEN perennial.perennial_clock_timestamp() END AS at \
     ), call AS MATERIALIZED ( \
         SELECT c.db_now, c.called_at, greatest(c.called_at, c.db_now) AS counts_from, \
                s.registry_digest, ", value_limit_columns!("s"), " \
         FROM (SELECT perennial.perennial_now() AS db_now, \
                      perennial.perennial_clock_timestamp() AS called_at) c \
         CROSS JOIN perennial.perennial_cluster_settings s \
     ), target AS MATERIALIZED ( \
         SELECT w.target, w.task_name_id, w.options_id, w.route_id \
         FROM unnest($20::integer[], $21::integer[], $22::integer[], $23::uuid[]) \
              WITH ORDINALITY AS w(task_name_id, options_id, route_id, registry_digest, target) \
         JOIN call c ON c.registry_digest = w.registry_digest \
     ), item AS MATERIALIZED ( \
         SELECT u.*, d.due_at, d.deadline, t.task_name_id, t.options_id, t.route_id \
         FROM unnest( \
                  $1::uuid[], $2::bigint[], $3::uuid[], $4::uuid[], $5::uuid[], \
                  $6::timestamptz[], $7::timestamptz[], $8::bigint[], $9::timestamptz[], \
                  $10::bigint[], $11::smallint[], $12::smallint[], $13::smallint[], \
                  $14::smallint[], $15::bytea[], $16::text[], $17::bytea[], $18::bigint[], \
                  $19::boolean[] \
              ) WITH ORDINALITY AS u( \
                  id, target, request_digest, key_digest, trace_id, \
                  sent_at, due_named, due_after, deadline_at, \
                  deadline_after, deadline_scope, priority, max_attempts, \
                  class_id, input, trace_carrier, key_text, keep_micros, \
                  has_range, place \
              ) \
         JOIN target t ON t.target = u.target \
         CROSS JOIN call c \
         CROSS JOIN LATERAL ( \
             SELECT coalesce(u.due_named, c.counts_from + u.due_after::float8 * interval '1 microsecond') \
                        AS due_at, \
                    coalesce(u.deadline_at, c.counts_from + u.deadline_after::float8 * interval '1 microsecond') \
                        AS deadline \
         ) d \
         WHERE NOT $31::boolean \
            OR ((d.deadline <= d.due_at) IS NOT TRUE \
                AND greatest(d.due_at, d.deadline) <= $33::timestamptz \
                AND ", within_value_limit!("octet_length(u.input)", "c"), ") \
     ), id_range AS MATERIALIZED ( \
         SELECT DISTINCT p.range_id \
         FROM item i \
         LEFT JOIN ", range_of_id!("i.class_id", "i.id"), " \
         WHERE i.has_range \
     ), fits AS MATERIALIZED ( \
         SELECT 1 \
         FROM call c \
         CROSS JOIN held \
         WHERE ", runs_at_read_committed!(), " \
           AND ($31::boolean OR ", within_value_limit!("$24::bigint", "c"), ") \
           AND held.at IS NOT NULL \
           AND ($25::timestamptz IS NULL \
                OR (held.at - $25::timestamptz <= $27::bigint::float8 * interval '1 microsecond' \
                    AND $26::timestamptz - c.called_at <= $27::bigint::float8 * interval '1 microsecond')) \
           AND ($31::boolean OR (SELECT count(*) FROM target) = pg_catalog.cardinality($20::integer[])) \
           AND NOT EXISTS ( \
               SELECT 1 FROM item i \
               WHERE i.deadline <= i.due_at OR greatest(i.due_at, i.deadline) > $33::timestamptz) \
           AND NOT EXISTS (SELECT 1 FROM id_range g WHERE g.range_id IS NULL) \
     ), admitted AS MATERIALIZED ( \
         SELECT perennial.perennial_id_range_admit(ARRAY(SELECT g.range_id FROM id_range g)) AS not_open \
         FROM fits \
     ), go AS MATERIALIZED ( \
         SELECT 1 FROM admitted a WHERE pg_catalog.cardinality(a.not_open) = 0 \
     ), route_priority AS ( \
         INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT DISTINCT i.route_id, i.priority \
         FROM item i CROSS JOIN go \
         ORDER BY 1, 2 \
         ON CONFLICT (route_id, priority) DO NOTHING \
         RETURNING 1 \
     ), new_key AS ( \
         INSERT INTO perennial.perennial_idempotency_keys ( \
             key_digest, subject_id, request_digest, expires_at, keep, \
             subject_kind, state, end_kind \
         ) \
         SELECT i.key_digest, i.id, i.request_digest, NULL, \
                i.keep_micros::float8 * interval '1 microsecond', 1::smallint, 1::smallint, NULL \
         FROM item i CROSS JOIN go \
         WHERE i.key_digest IS NOT NULL AND (SELECT count(*) FROM route_priority) >= 0 \
         ON CONFLICT (key_digest) DO NOTHING \
         RETURNING 1 \
     ), writes AS MATERIALIZED ( \
         SELECT 1 FROM go \
         WHERE (SELECT count(*) FROM new_key) = (SELECT pg_catalog.count(i.key_digest) FROM item i) \
     ), run AS ( \
         INSERT INTO perennial.perennial_task_runs ( \
             id, request_digest, key_digest, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, options_id, priority, \
             max_attempts, retention_class_id, origin, deadline_scope, answer_due_at, \
             answer_limit_kind, invocation, input, trace_carrier, key_text \
         ) \
         SELECT i.id, i.request_digest, i.key_digest, i.trace_id, \
                i.sent_at, i.due_at, i.deadline, i.task_name_id, i.route_id, i.options_id, \
                i.priority, i.max_attempts, i.class_id, 1::smallint, i.deadline_scope, \
                i.due_at, 1::smallint, 1::smallint, i.input, i.trace_carrier, i.key_text \
         FROM item i CROSS JOIN writes \
         ORDER BY i.id \
         RETURNING id, origin, invocation, task_name_id, sent_at \
     ), feed AS ( \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, \
                pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
                count(*)::smallint, \
                string_agg( \
                    perennial.perennial_feed_event( \
                        1::smallint, r.id, NULL::uuid, r.origin, r.invocation, \
                        r.task_name_id::bigint, r.sent_at, NULL::bytea, NULL::text \
                    ), \
                    ''::bytea ORDER BY r.id \
                ) \
         FROM run r \
         HAVING count(*) > 0 \
         RETURNING 1 \
     ), entry AS ( \
         INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, deadline, route_id, task_name_id, priority, state, \
             attempt, claims, origin, suspect_count, retention_class_id \
         ) \
         SELECT i.id, i.due_at, i.deadline, i.route_id, i.task_name_id, i.priority, 1::smallint, \
                1::smallint, 0::smallint, 1::smallint, 0::smallint, i.class_id \
         FROM item i CROSS JOIN writes \
         WHERE (SELECT count(*) FROM feed) = 1 \
         ORDER BY i.id \
         RETURNING 1 \
     ), notice AS MATERIALIZED ( \
         SELECT CASE WHEN $32::boolean \
             THEN perennial.perennial_owe_notice($28::text || o.route_id::text, $29::text) END AS owed \
         FROM (SELECT DISTINCT t.route_id FROM target t ORDER BY t.route_id) o \
         WHERE (SELECT count(*) FROM entry) > 0 \
     ) \
     SELECT i.id, i.due_at, i.deadline, i.route_id \
     FROM item i CROSS JOIN writes \
     WHERE (SELECT count(*) FROM notice) > 0 \
     ORDER BY i.place"),
    &[
        ParameterType::UuidArray,        // $1 id
        ParameterType::Int8Array,        // $2 target, counted from 1
        ParameterType::UuidArray,        // $3 request_digest
        ParameterType::UuidArray,        // $4 key_digest
        ParameterType::UuidArray,        // $5 trace_id
        ParameterType::TimestamptzArray, // $6 sent_at
        ParameterType::TimestamptzArray, // $7 the due time that the call names
        ParameterType::Int8Array,        // $8 or the microseconds after the call
        ParameterType::TimestamptzArray, // $9 the deadline that the call names
        ParameterType::Int8Array,        // $10 or the microseconds after the call
        ParameterType::Int2Array,        // $11 deadline_scope
        ParameterType::Int2Array,        // $12 priority
        ParameterType::Int2Array,        // $13 max_attempts
        ParameterType::Int2Array,        // $14 retention_class_id
        ParameterType::ByteaArray,       // $15 input
        ParameterType::TextArray,        // $16 trace_carrier
        ParameterType::ByteaArray,       // $17 key_text
        ParameterType::Int8Array,        // $18 keep_micros
        ParameterType::BoolArray,        // $19 whether the class has id ranges
        ParameterType::Int4Array,        // $20 task_name_id of a target
        ParameterType::Int4Array,        // $21 its options_id
        ParameterType::Int4Array,        // $22 its route_id
        ParameterType::UuidArray,        // $23 the digest of the registry that gave its ids
        ParameterType::Int8,             // $24 the bytes of a batch, NULL: each item is on its own
        ParameterType::Timestamptz,      // $25 the oldest id time, NULL: not compared
        ParameterType::Timestamptz,      // $26 the newest id time
        ParameterType::Int8,             // $27 the clock skew in microseconds
        ParameterType::Text,             // $28 the prefix of a route doorbell
        ParameterType::Text,             // $29 the payload of the doorbell
        ParameterType::Int4,             // $30 the class id of the call lock
        ParameterType::Bool,             // $31 whether each item is on its own
        ParameterType::Bool, // $32 whether the commit owes the notices of the routes in the outbox
        ParameterType::Timestamptz, // $33 the latest time that every client reads
    ],
);

/// A send that the statement may write.
pub struct OneStatementRequest<'a> {
    /// 1 to 1,000 items of one task.
    pub items: &'a [PreparedTaskSend],
    /// What a read of the registry gave for the task of the items: the statement writes its ids
    /// while the registry still has its digest.
    pub made_with: &'a TaskSendDefaults,
    pub lineage: Option<SendTaskLineage>,
    pub mode: SendMode,
    pub form: StatementForm,
}

/// The due time and the deadline of an item, as the statement takes them: each one is an
/// instant or a time after the call.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ItemTimes {
    due_named: Option<DateTime<Utc>>,
    due_after: Option<i64>,
    deadline_at: Option<DateTime<Utc>>,
    deadline_after: Option<i64>,
}

/// The facts of the call that hold for every item.
struct CallFacts {
    total_bytes: i64,
    id_times: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

/// The distinct targets of a list, in the order of their first item, and the target of each
/// item, counted from 1.
struct DistinctTargets<T> {
    targets: Vec<T>,
    of_item: Vec<i64>,
}

/// `length` in whole microseconds, or [`NotAsked::OutOfRange`]. Pure.
fn exact_micros(length: Duration) -> Result<i64, NotAsked> {
    i64::try_from(length.as_micros())
        .ok()
        .filter(|micros| *micros <= EXACT_MICROS_MAXIMUM)
        .ok_or(NotAsked::OutOfRange)
}

/// The times of `item`. They can be later than the latest time that every client reads: the
/// server compares them, because only it knows the time of the call. Pure.
///
/// Errors: [`NotAsked::OutOfRange`].
fn times_of(item: &PreparedTaskSend) -> Result<ItemTimes, NotAsked> {
    let mut times = ItemTimes::default();
    let after_call = match item.due {
        TaskSendDue::Immediate => Some(Duration::ZERO),
        TaskSendDue::AfterDelay(delay) => Some(delay),
        TaskSendDue::At(instant) => {
            times.due_named = Some(instant);
            None
        }
    };
    if let Some(delay) = after_call {
        times.due_after = Some(exact_micros(delay)?);
    }
    match (item.deadline, item.due, after_call) {
        (None, _, _) => {}
        (Some(TaskSendDeadline::At { instant, .. }), _, _) => times.deadline_at = Some(instant),
        (Some(TaskSendDeadline::AfterDue { duration, .. }), _, Some(delay)) => {
            let length = delay.checked_add(duration).ok_or(NotAsked::OutOfRange)?;
            times.deadline_after = Some(exact_micros(length)?);
        }
        (Some(TaskSendDeadline::AfterDue { duration, .. }), TaskSendDue::At(due), None) => {
            let instant = ChronoDuration::from_std(duration)
                .ok()
                .and_then(|length| due.checked_add_signed(length));
            times.deadline_at = Some(instant.ok_or(NotAsked::OutOfRange)?);
        }
        (
            Some(TaskSendDeadline::AfterDue { .. }),
            TaskSendDue::Immediate | TaskSendDue::AfterDelay(_),
            None,
        ) => {
            panic!("a due time that is no instant counts from the call")
        }
    }
    Ok(times)
}

/// The facts of the call. Pure.
///
/// Only a [`SendMode::Fresh`] call has the times of its ids, so only that one is refused when it is
/// too old to start. The answer that no first copy can start any more ([`super::repeat::first_copy`])
/// rests on it: a repeat takes the transaction, never this statement.
///
/// Errors: the first reason of [`NotAsked`] that an item gives.
fn call_facts(request: &OneStatementRequest<'_>) -> Result<CallFacts, NotAsked> {
    if request.lineage.is_some() {
        return Err(NotAsked::OtherOrigin);
    }
    let items = request.items;
    if items.iter().any(|item| item.declared_run_limit.is_some()) {
        return Err(NotAsked::RunLimit);
    }
    if items.iter().filter(|item| item.once.is_some()).count() > 1 {
        return Err(NotAsked::SeveralKeys);
    }
    let total: usize = items.iter().map(PreparedTaskSend::stored_bytes).sum();
    let total_bytes = i64::try_from(total)
        .ok()
        .filter(|_| total <= STORED_VALUE_MAXIMUM)
        .ok_or(NotAsked::OutOfRange)?;
    let mut oldest: Option<DateTime<Utc>> = None;
    let mut newest: Option<DateTime<Utc>> = None;
    for item in items {
        let birth = uuid7_birth_at(item.task_run_id).ok_or(NotAsked::OutOfRange)?;
        oldest = Some(oldest.map_or(birth, |current| current.min(birth)));
        newest = Some(newest.map_or(birth, |current| current.max(birth)));
    }
    let id_times = match request.mode {
        SendMode::Repeat => None,
        SendMode::Fresh => oldest.zip(newest),
    };
    Ok(CallFacts {
        total_bytes,
        id_times,
    })
}

/// Whether the class of each item has id ranges, from the classes that `pool` has read.
///
/// Errors: [`NotAsked::ClassNotRead`].
fn range_flags(pool: &CorePool, items: &[PreparedTaskSend]) -> Result<Vec<bool>, NotAsked> {
    pool.retention_class_cache()
        .classes_have_ranges(
            RetentionFamily::Task,
            items.iter().map(|item| item.retention_class_id),
        )
        .ok_or(NotAsked::ClassNotRead)
}

/// What the client knows of `item`, the one item of `request`, whose retention class has id
/// ranges when `has_range` says so. Pure.
///
/// Errors: the first reason of [`NotAsked`] that the item gives.
fn known_of_one_item<'a>(
    request: &OneStatementRequest<'a>,
    item: &'a PreparedTaskSend,
    has_range: bool,
) -> Result<OneItem<'a>, NotAsked> {
    let queue = item.queue_override.as_deref();
    Ok(OneItem {
        item,
        times: times_of(item)?,
        has_range,
        target: request
            .made_with
            .target(&item.task_name, queue)
            .map_err(NotAsked::NoTarget)?,
        priority: request.made_with.priority_on_route(queue, item.priority),
    })
}

/// What the client knows of the items of a list before its statement: one value for each item,
/// and their targets.
struct KnownOfItems {
    /// Whether the retention class of each item has id ranges.
    has_range: Vec<bool>,
    times: Vec<ItemTimes>,
    targets: TargetColumns,
}

impl KnownOfItems {
    /// What the client knows of the items of `request`, from the classes that `pool` has read.
    ///
    /// Errors: the first reason of [`NotAsked`] that an item gives.
    fn of(pool: &CorePool, request: &OneStatementRequest<'_>) -> Result<Self, NotAsked> {
        Ok(Self {
            has_range: range_flags(pool, request.items)?,
            times: request
                .items
                .iter()
                .map(times_of)
                .collect::<Result<_, _>>()?,
            targets: TargetColumns::of_call(request)?,
        })
    }
}

/// The distinct targets of a list whose items have the targets `of_items`, in their order.
/// Pure.
fn distinct_targets<T: Copy + Eq + Hash>(
    of_items: impl ExactSizeIterator<Item = T>,
) -> DistinctTargets<T> {
    let mut places: HashMap<T, i64> = HashMap::new();
    let mut targets = Vec::new();
    let mut of_item = Vec::with_capacity(of_items.len());
    for target in of_items {
        let next = targets.len() as i64 + 1;
        let place = *places.entry(target).or_insert_with(|| {
            targets.push(target);
            next
        });
        of_item.push(place);
    }
    DistinctTargets { targets, of_item }
}

/// Sends the items of `request` in one statement in autocommit, or writes no task run.
///
/// The commit holds every row of the send: the runs, their feed events, the key and the
/// queue entries. The commit of a list holds the notices owed too, and `drain` is told
/// after it. A send of one item on a pool that keeps its sessions owes no notice: a second
/// statement rings the doorbell of its route after the commit, in the round trip of the
/// send on a connection that rang one before ([`one_item`]). Through a transaction pooler
/// it owes as a list does ([`Doorbells`]). A `NotWritten` answer to a list can leave route
/// priority rows, which every send may write.
///
/// Errors: [`SendTaskError::TaskRunIdConflict`]; [`SendTaskError::OutcomeUnknown`] when the
/// reply was lost, and then the send may have committed; [`SendTaskError::Broker`] for a
/// failed checkout, a refused statement or a row that does not decode.
pub async fn send_in_one_statement(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    request: OneStatementRequest<'_>,
) -> Result<OneStatementSend, SendTaskError> {
    let connection = ConnectionOfSend::FromPool(pool);
    let way = (connection, pool.caller_work_deadline());
    send_in_one_statement_on(pool, log, drain, request, way).await
}

/// [`send_in_one_statement`] on `connection`, a connection of `pool`, within `deadline`. The
/// connection is back in the pool when the answer comes.
///
/// Errors: as [`send_in_one_statement`].
pub(crate) async fn send_in_one_statement_on(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    request: OneStatementRequest<'_>,
    (connection, deadline): (ConnectionOfSend<'_>, WorkDeadline),
) -> Result<OneStatementSend, SendTaskError> {
    let not_asked = |why| Ok(OneStatementSend::NotWritten(NotWritten::NotAsked(why)));
    if pool.commit_has_a_duty() {
        let way = (connection, deadline);
        return send_under_a_duty(pool, log, drain, &request, way).await;
    }
    let facts = match call_facts(&request) {
        Ok(facts) => facts,
        Err(why) => return not_asked(why),
    };
    let single = match (request.form, request.items) {
        (StatementForm::ByCount, [item]) => Some(item),
        (StatementForm::ByCount, _) => None,
        #[cfg(any(test, feature = "test-support"))]
        (StatementForm::List, _) => None,
    };
    let ((statement, rows), doorbells) = match single {
        Some(item) => {
            let Some(has_range) = pool
                .retention_class_cache()
                .class_has_ranges(RetentionFamily::Task, item.retention_class_id)
            else {
                return not_asked(NotAsked::ClassNotRead);
            };
            let known = match known_of_one_item(&request, item, has_range) {
                Ok(known) => known,
                Err(why) => return not_asked(why),
            };
            let doorbells = Doorbells::of_one_item(pool.protocol());
            let (send, way) = ((known, &facts), (doorbells, deadline));
            let sent = one_item::send_one_item(connection, log, send, way);
            (sent.await?, doorbells)
        }
        None => {
            let known = match KnownOfItems::of(pool, &request) {
                Ok(known) => known,
                Err(why) => return not_asked(why),
            };
            let sent = send_list(connection, log, request.items, (&facts, known), deadline);
            (sent.await?, Doorbells::OwedInTheOutbox)
        }
    };
    if rows.is_empty() {
        return Ok(OneStatementSend::NotWritten(NotWritten::AtTheServer));
    }
    let items = rows
        .iter()
        .map(|row| sent_of_row(statement, row))
        .collect::<Result<_, _>>()?;
    match doorbells {
        Doorbells::RungWithTheWrite => drain.told_by_the_write(),
        Doorbells::OwedInTheOutbox => drain.after_commit(),
    }
    Ok(OneStatementSend::Sent(SendTaskBatchAnswer { items }))
}

/// The send of a call whose `COMMIT` has a duty. When the duty is the claim of the queued
/// attempt that sends, and it sends one item, the function of the schema writes the send and
/// holds the claim ([`by_function::send_for_attempt`]). Every other such call is not asked.
///
/// Errors: as [`send_in_one_statement`].
async fn send_under_a_duty(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    request: &OneStatementRequest<'_>,
    (connection, deadline): (ConnectionOfSend<'_>, WorkDeadline),
) -> Result<OneStatementSend, SendTaskError> {
    let not_asked = OneStatementSend::NotWritten(NotWritten::NotAsked(NotAsked::CommitHasADuty));
    let fence = match (pool.autocommit_write(), request.lineage, request.mode) {
        (
            AutocommitWrite::HoldsTheClaim(ClaimOfCall::Attempt(fence)),
            Some(SendTaskLineage::SentByTaskRun { task_run_id }),
            SendMode::Fresh,
        ) if task_run_id == fence.task_run_id => fence,
        _ => return Ok(not_asked),
    };
    let [item] = request.items else {
        return Ok(not_asked);
    };
    let known = by_function::KnownOfRegistry {
        has_id_ranges: pool
            .retention_class_cache()
            .class_has_ranges(RetentionFamily::Task, item.retention_class_id),
        read: request.made_with,
    };
    let send = (item, known);
    let sent = by_function::send_for_attempt(connection, log, send, fence, deadline).await?;
    let Some(item) = sent else {
        return Ok(OneStatementSend::NotWritten(NotWritten::AtTheServer));
    };
    drain.after_commit();
    Ok(OneStatementSend::Sent(SendTaskBatchAnswer {
        items: vec![item],
    }))
}

/// Where the statement of a send gets its connection.
pub(crate) enum ConnectionOfSend<'a> {
    /// The send checks one out of this pool.
    FromPool(&'a CorePool),
    /// The send has this one: it waited for it before ([`crate::broker::waiting_sends`]). It
    /// is on the heap, so a send that checks one out carries no room for it.
    Held(Box<PooledConnection>),
}

impl ConnectionOfSend<'_> {
    /// The connection, for a send whose first statement is `first` and whose deadline is
    /// `deadline`.
    ///
    /// Errors: the failed checkout as the `NotSent` of `first`.
    async fn checked_out(
        self,
        first: &TypedStatement,
        deadline: WorkDeadline,
    ) -> Result<PooledConnection, BrokerError> {
        match self {
            Self::FromPool(pool) => checkout_batch(pool, first, deadline).await,
            Self::Held(connection) => Ok(*connection),
        }
    }
}

/// How the doorbells of the routes of a committed send, or of a committed start of a
/// workflow run (`workflow_engine::start_statement::one_statement`), reach the workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Doorbells {
    /// A second statement rings the doorbell after the commit of the write
    /// ([`one_item`]): nothing is owed, and no drain follows.
    RungWithTheWrite,
    /// The commit of the write owes them in the outbox, and a drain sends them.
    OwedInTheOutbox,
}

impl Doorbells {
    /// The way of a send of one item, or of a start of one run, on a pool that sends its
    /// statements with `protocol`. Pure.
    ///
    /// A pool that keeps its sessions rings with the write. A pool for a transaction pooler
    /// owes: the pair is two statements in one write, each with its own `Sync`, and a
    /// pooler must answer both in order on one server connection. Perennial asks a pooler
    /// for one statement in one write only.
    pub(crate) fn of_one_item(protocol: StatementProtocol) -> Self {
        match protocol {
            StatementProtocol::PreparedPerConnection => Self::RungWithTheWrite,
            StatementProtocol::UnnamedOnly => Self::OwedInTheOutbox,
        }
    }

    /// Whether the statement of the write owes the notices in the outbox. Pure.
    pub(crate) fn are_owed(self) -> bool {
        match self {
            Self::RungWithTheWrite => false,
            Self::OwedInTheOutbox => true,
        }
    }
}

/// The rows of a statement, with the statement that they come from.
type StatementRows = (&'static TypedStatement, Vec<Row>);

/// The answer of one written item, from a row of `statement`.
fn sent_of_row(statement: &TypedStatement, row: &Row) -> Result<SendItemOutcome, BrokerError> {
    Ok(SendItemOutcome::Sent {
        task_run_id: column(row, statement, "id")?,
        due_at: column(row, statement, "due_at")?,
        deadline: column(row, statement, "deadline")?,
        route_id: column(row, statement, "route_id")?,
        limit: SendLimitDisposition::Unlimited,
    })
}

/// The refusal of a failed statement. It ran in autocommit, so a lost reply leaves the
/// commit unknown. Pure.
fn send_failure(failure: StatementFailure, items: &[PreparedTaskSend]) -> SendTaskError {
    if is_unique_violation(&failure) {
        let first = items
            .first()
            .map_or_else(Uuid::nil, |item| item.task_run_id);
        return SendTaskError::TaskRunIdConflict { task_run_id: first };
    }
    match failure {
        failure @ StatementFailure::OutcomeUnknown { .. } => SendTaskError::OutcomeUnknown {
            statement: failure.statement(),
            source: failure,
        },
        failure
        @ (StatementFailure::NotSent { .. } | StatementFailure::StatementRefused { .. }) => {
            SendTaskError::Broker(failure.into())
        }
    }
}

/// The columns of the items that the statement takes, one value for each item.
struct ItemColumns<'a> {
    ids: Vec<Uuid>,
    digests: Vec<Uuid>,
    keys: Vec<Option<Uuid>>,
    key_texts: Vec<Option<&'a [u8]>>,
    keeps: Vec<Option<i64>>,
    trace_ids: Vec<Option<Uuid>>,
    carriers: Vec<Option<&'a str>>,
    sent_ats: Vec<DateTime<Utc>>,
    scopes: Vec<Option<i16>>,
    priorities: Vec<i16>,
    max_attempts: Vec<i16>,
    classes: Vec<i16>,
    inputs: Vec<&'a [u8]>,
}

impl<'a> ItemColumns<'a> {
    /// The columns of `items`, in their order. Pure.
    fn of(items: impl Iterator<Item = &'a PreparedTaskSend> + Clone) -> Self {
        let once = || items.clone().map(|item| item.once.as_ref());
        let trace = || items.clone().map(|item| item.trace.as_ref());
        let scope_of = |item: &PreparedTaskSend| {
            let deadline = item.deadline?;
            Some(deadline.scope().to_db_code())
        };
        Self {
            ids: items.clone().map(|item| item.task_run_id).collect(),
            digests: items.clone().map(|item| item.request_digest).collect(),
            keys: once().map(|key| key.map(|key| key.key_digest)).collect(),
            key_texts: once()
                .map(|key| key.map(|key| key.encoded_key_text.as_slice()))
                .collect(),
            keeps: once()
                .map(|key| key.and_then(|key| key.keep_micros))
                .collect(),
            trace_ids: trace().map(|t| t.map(|t| t.trace_id)).collect(),
            carriers: trace()
                .map(|t| t.map(|t| t.trace_carrier.as_str()))
                .collect(),
            sent_ats: items.clone().map(|item| item.sent_at).collect(),
            scopes: items.clone().map(scope_of).collect(),
            priorities: items.clone().map(|item| item.priority).collect(),
            max_attempts: items.clone().map(|item| item.max_attempts).collect(),
            classes: items.clone().map(|item| item.retention_class_id).collect(),
            inputs: items.map(|item| item.encoded_input.as_slice()).collect(),
        }
    }
}

/// The columns of the times of the items, one value for each item.
struct TimeColumns {
    due_named: Vec<Option<DateTime<Utc>>>,
    due_after: Vec<Option<i64>>,
    deadline_at: Vec<Option<DateTime<Utc>>>,
    deadline_after: Vec<Option<i64>>,
}

impl TimeColumns {
    /// The columns of `times`, in their order. Pure.
    fn of<'t>(times: impl Iterator<Item = &'t ItemTimes> + Clone) -> Self {
        Self {
            due_named: times.clone().map(|times| times.due_named).collect(),
            due_after: times.clone().map(|times| times.due_after).collect(),
            deadline_at: times.clone().map(|times| times.deadline_at).collect(),
            deadline_after: times.map(|times| times.deadline_after).collect(),
        }
    }
}

/// The columns of the targets: the ids that the statement writes, and the digest of the registry
/// that gave them.
struct TargetColumns {
    of_item: Vec<i64>,
    task_name_ids: Vec<i32>,
    options_ids: Vec<i32>,
    route_ids: Vec<i32>,
    registries: Vec<Uuid>,
}

impl TargetColumns {
    /// The targets of the items of `request`, which are one call of one task: one for each
    /// queue. Pure.
    ///
    /// Errors: the first reason of [`NotAsked`] that an item gives.
    fn of_call(request: &OneStatementRequest<'_>) -> Result<Self, NotAsked> {
        let named = request
            .items
            .iter()
            .map(|item| (item.task_name.as_str(), item.queue_override.as_deref()));
        let DistinctTargets { targets, of_item } = distinct_targets(named);
        let targets: Vec<RegisteredTarget> = targets
            .into_iter()
            .map(|(task, queue)| request.made_with.target(task, queue))
            .collect::<Result<_, _>>()
            .map_err(NotAsked::NoTarget)?;
        Ok(Self::of_targets(of_item, &targets))
    }

    /// The columns of `targets` in their order. `of_item` names the target of each item, counted
    /// from 1. Pure.
    fn of_targets(of_item: Vec<i64>, targets: &[RegisteredTarget]) -> Self {
        Self {
            of_item,
            task_name_ids: targets.iter().map(|target| target.task_name_id).collect(),
            options_ids: targets.iter().map(|target| target.options_id).collect(),
            route_ids: targets.iter().map(|target| target.route_id).collect(),
            registries: targets
                .iter()
                .map(|target| target.registry.stored())
                .collect(),
        }
    }
}

/// The values of [`SEND_ITEMS`] for one list: the statement borrows them.
struct ListValues<'a> {
    items: ItemColumns<'a>,
    times: TimeColumns,
    has_range: Vec<bool>,
    targets: TargetColumns,
    mode: ModeParameters,
    /// The oldest and the newest time of the ids; the ages are not compared without them.
    oldest_id: Option<DateTime<Utc>>,
    newest_id: Option<DateTime<Utc>>,
    /// Whether the commit owes the notices of the routes in the outbox.
    owes: bool,
    latest_time: DateTime<Utc>,
}

impl ListValues<'_> {
    /// [`SEND_ITEMS`] with these values.
    fn bind(&self) -> BoundStatement<'_> {
        SEND_ITEMS
            .bind()
            .value(&self.items.ids)
            .value(&self.targets.of_item)
            .value(&self.items.digests)
            .value(&self.items.keys)
            .value(&self.items.trace_ids)
            .value(&self.items.sent_ats)
            .value(&self.times.due_named)
            .value(&self.times.due_after)
            .value(&self.times.deadline_at)
            .value(&self.times.deadline_after)
            .value(&self.items.scopes)
            .value(&self.items.priorities)
            .value(&self.items.max_attempts)
            .value(&self.items.classes)
            .value(&self.items.inputs)
            .value(&self.items.carriers)
            .value(&self.items.key_texts)
            .value(&self.items.keeps)
            .value(&self.has_range)
            .value(&self.targets.task_name_ids)
            .value(&self.targets.options_ids)
            .value(&self.targets.route_ids)
            .value(&self.targets.registries)
            .value(&self.mode.bytes_of_the_batch)
            .value(&self.oldest_id)
            .value(&self.newest_id)
            .value(&CLOCK_SKEW_MICROS)
            .value(&ROUTE_DOORBELL_PREFIX)
            .value(&SEND_DOORBELL_PAYLOAD)
            .value(&LOCK_NS_CALL)
            .value(&self.mode.each_on_its_own)
            .value(&self.owes)
            .value(&self.latest_time)
            .finish()
    }
}

/// Sends `items`, which are one call, with the form for a list, or writes no task run: then no
/// row comes back.
async fn send_list(
    connection: ConnectionOfSend<'_>,
    log: StatementLog,
    items: &[PreparedTaskSend],
    (facts, known): (&CallFacts, KnownOfItems),
    deadline: WorkDeadline,
) -> Result<StatementRows, SendTaskError> {
    let (oldest_id, newest_id) = facts.id_times.unzip();
    let values = ListValues {
        items: ItemColumns::of(items.iter()),
        times: TimeColumns::of(known.times.iter()),
        has_range: known.has_range,
        targets: known.targets,
        mode: WriteMode::AllOrNothing {
            total_bytes: facts.total_bytes,
        }
        .parameters(),
        oldest_id,
        newest_id,
        owes: true,
        latest_time: latest_readable_time(),
    };
    let bound = values.bind();
    let mut connection = connection.checked_out(&SEND_ITEMS, deadline).await?;
    query_on(&mut connection, log, &bound, deadline)
        .await
        .map(|rows| (&SEND_ITEMS, rows))
        .map_err(|failure| send_failure(failure, items))
}

#[cfg(test)]
mod batch_plan_tests;
