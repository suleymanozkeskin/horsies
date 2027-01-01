//! The statement of a group: sends of one item that waited for a connection together
//! ([`crate::broker::waiting_sends`]).
//!
//! A group is one run of the statement for a list ([`SEND_ITEMS`]) and one commit, but each
//! of its sends is a call of its own, with an answer of its own:
//!
//! - It leaves out a send that it cannot write and writes the others
//!   ([`WriteMode::EachOnItsOwn`]): a send whose deadline has passed, one with a time that not
//!   every client reads, one with a value over the limit, and one whose registry rows differ
//!   from what it remembers. The statement for one item has the same rules, so such a send has
//!   its answer, as it gets it alone.
//! - The statement takes the call lock of every id. A repeat of one send asks for the lock of
//!   that send, so it knows that the group still runs ([`crate::broker::repeat::first_copy`]).
//! - A target is a task and a queue with the facts that a send compares: two sends of one task
//!   can remember different facts.
//! - The commit owes no notice. A second statement rings each route once after the commit, in
//!   the round trip of the group, as for a send of one item.
//!
//! A few rules hold for the whole group ([`WriteMode`]). When one of them refuses it, or when
//! the server refuses the statement, no send is written and each one goes alone.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{
    call_facts, distinct_targets, sent_of_row, times_of, CallFacts, DistinctTargets, ItemColumns,
    ItemTimes, ListValues, NotAsked, TargetColumns, TimeColumns, WriteMode, SEND_ITEMS,
};
use crate::broker::core_rows::{column, query_with_follower_on, StatementLog};
use crate::broker::doorbells::ROUTE_DOORBELL_PREFIX;
use crate::broker::enqueue_task::{SendItemOutcome, SEND_DOORBELL_PAYLOAD};
use crate::broker::error::BrokerError;
use crate::broker::waiting_sends::SendOfOneItem;
use crate::history::enqueue::PreparedTaskSend;
use perennial_core_db::db::send_defaults_cache::ComparedFacts;
use perennial_core_db::db::{
    CheckoutFailure, CorePool, Followed, FollowerEnd, NotSentCause, ParameterType,
    PooledConnection, Row, StatementFailure, TypedStatement, UnknownOutcomeCause, WorkDeadline,
};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::defaults::PAYLOAD_LIMIT;
use perennial_core_model::wire::scalars::latest_readable_time;

/// The most sends of one group. The statement holds the call lock of each one up to its
/// commit, and a server has 64 entries in its shared lock table for each connection that it
/// allows (`max_locks_per_transaction`, its default). So groups on every connection of a
/// server take at most half of that table. A larger group would save little: at 32 sends the
/// fixed cost of the statement is spread already.
pub(crate) const GROUP_SENDS_MAXIMUM: usize = 32;

/// The most stored bytes of one group; one larger send goes alone. A connection
/// on which a statement sent more than [`PAYLOAD_LIMIT`] leaves its pool, so small sends that
/// go together must stay below it. The other half is room for the ids, the names and the
/// trace carriers of the sends.
pub(crate) const GROUP_BYTES_MAXIMUM: u64 = PAYLOAD_LIMIT.size_bytes() / 2;

/// The follower of the statement of a group: it rings each route on which a task run of `$3`
/// waits, once. The server runs it after the commit of the group, in a transaction of its own
/// that writes nothing. The rules are those of the follower of one item: a group that wrote
/// nothing rings nothing, and `synchronous_commit` is off for this transaction only.
static RING_DOORBELLS_OF_A_GROUP: TypedStatement = TypedStatement::new(
    "enqueue_ring_doorbells_of_a_group",
    "SELECT set_config('synchronous_commit', 'off', true), \
         pg_notify($1::text || waits.route_id::text, $2::text) \
     FROM (SELECT DISTINCT q.route_id FROM perennial.perennial_attempt_queue q \
           WHERE q.task_run_id = ANY ($3::uuid[]) AND q.state = 1) waits",
    &[
        ParameterType::Text,      // $1 the prefix of a route doorbell
        ParameterType::Text,      // $2 the payload of the doorbell
        ParameterType::UuidArray, // $3 the task runs of the group
    ],
);

/// One send of a group, with the facts of its call.
pub(crate) struct GroupMember {
    /// Shared with the call: it sends the item alone when no group wrote or refused it.
    item: Arc<PreparedTaskSend>,
    times: ItemTimes,
    has_range: bool,
    compared: Option<ComparedFacts>,
    id_time: DateTime<Utc>,
    stored_bytes: i64,
}

/// Why a send goes alone also when others wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoGroupFor {
    /// The insert of a key can wait for another transaction that holds the key, and the whole
    /// group would wait with it.
    KeyedSend,
    /// The one statement cannot write it.
    NotAsked(NotAsked),
}

impl GroupMember {
    /// `send` as a member of a group on `pool`. It reads no server.
    ///
    /// Errors: [`NoGroupFor`].
    pub(crate) fn of(pool: &CorePool, send: &SendOfOneItem<'_>) -> Result<Self, NoGroupFor> {
        let item = send.item;
        if item.once.is_some() {
            return Err(NoGroupFor::KeyedSend);
        }
        if pool.commit_has_a_duty() {
            return Err(NoGroupFor::NotAsked(NotAsked::CommitHasADuty));
        }
        let facts = call_facts(&send.request()).map_err(NoGroupFor::NotAsked)?;
        let CallFacts {
            total_bytes: stored_bytes,
            id_times: Some((id_time, _same_id)),
        } = facts
        else {
            panic!("a first copy of a send compares the time of its id")
        };
        let has_range = pool
            .retention_class_cache()
            .class_has_ranges(RetentionFamily::Task, item.retention_class_id)
            .ok_or(NoGroupFor::NotAsked(NotAsked::ClassNotRead))?;
        let queue = item.queue_override.as_deref();
        Ok(Self {
            item: Arc::clone(item),
            times: times_of(item).map_err(NoGroupFor::NotAsked)?,
            has_range,
            compared: send
                .made_with
                .map(|made_with| made_with.compared_facts(queue)),
            id_time,
            stored_bytes,
        })
    }

    /// The bytes that count for [`GROUP_BYTES_MAXIMUM`].
    pub(crate) fn stored_bytes(&self) -> u64 {
        self.stored_bytes.unsigned_abs()
    }
}

/// What the statement of a group did with one of its sends.
pub(crate) enum EndOfMember {
    Written(SendItemOutcome),
    /// The send is written, and its row does not decode.
    Unreadable(BrokerError),
    /// A rule refuses the send, or its registry rows differ. Nothing of it is written, and no
    /// copy of it can write later.
    LeftOut,
}

/// What the statement of a group did.
pub(crate) enum GroupEnd {
    /// It wrote one send or more. One end for each send of the group, in their order.
    Written(Vec<EndOfMember>),
    /// It wrote no send, and no copy of it can write later. It does not say why.
    NotWritten,
    /// Its reply was lost: each send may be written.
    ReplyLost(StatementFailure),
}

/// The failure of a send that got no connection, for the cause `why`. Nothing was sent. Pure.
pub(crate) fn no_connection(why: CheckoutFailure) -> StatementFailure {
    StatementFailure::NotSent {
        statement: SEND_ITEMS.name(),
        cause: NotSentCause::Checkout(why),
    }
}

/// The failure of a send whose group gave no answer within `bound`, the time of its call. The
/// group is not cancelled and can still commit. Pure.
pub(crate) fn no_answer_in_time(bound: Duration) -> StatementFailure {
    StatementFailure::OutcomeUnknown {
        statement: SEND_ITEMS.name(),
        cause: UnknownOutcomeCause::CommitNotAnswered { bound },
    }
}

/// The failure of a send whose group ended and gave it no answer. The group may have committed.
/// Pure.
pub(crate) fn no_answer_of_the_group() -> StatementFailure {
    StatementFailure::OutcomeUnknown {
        statement: SEND_ITEMS.name(),
        cause: UnknownOutcomeCause::WorkEndedWithNoAnswer,
    }
}

/// The values of the statement for the sends `members`. Pure.
fn values_of(members: &[GroupMember]) -> ListValues<'_> {
    let targets = members.iter().map(|member| {
        let item = &member.item;
        let queue = item.queue_override.as_deref();
        (item.task_name.as_str(), queue, member.compared)
    });
    let DistinctTargets { targets, of_item } = distinct_targets(targets);
    ListValues {
        items: ItemColumns::of(members.iter().map(|member| member.item.as_ref())),
        times: TimeColumns::of(members.iter().map(|member| &member.times)),
        has_range: members.iter().map(|member| member.has_range).collect(),
        targets: TargetColumns::of_targets(of_item, targets.into_iter()),
        mode: WriteMode::EachOnItsOwn.parameters(),
        oldest_id: members.iter().map(|member| member.id_time).min(),
        newest_id: members.iter().map(|member| member.id_time).max(),
        owes: false,
        latest_time: latest_readable_time(),
    }
}

/// Sends `members`, at most [`GROUP_SENDS_MAXIMUM`] sends, in one statement in autocommit on
/// `connection`, within `deadline`, and rings the doorbell of each route once after its commit.
///
/// A follower that failed does not change the answer: it is logged as a warning, and the claim
/// poll of a worker finds the entries that the group wrote.
pub(crate) async fn send_group(
    connection: &mut PooledConnection,
    log: StatementLog,
    members: &[GroupMember],
    deadline: WorkDeadline,
) -> GroupEnd {
    let values = values_of(members);
    let send = values.bind();
    let ring = RING_DOORBELLS_OF_A_GROUP
        .bind()
        .value(&ROUTE_DOORBELL_PREFIX)
        .value(&SEND_DOORBELL_PAYLOAD)
        .value(&values.items.ids)
        .finish();
    let Followed { rows, follower } =
        match query_with_follower_on(connection, log, &send, &ring, deadline).await {
            Ok(followed) => followed,
            Err(lost @ StatementFailure::OutcomeUnknown { .. }) => {
                return GroupEnd::ReplyLost(lost)
            }
            Err(
                failure @ (StatementFailure::NotSent { .. }
                | StatementFailure::StatementRefused { .. }),
            ) => {
                tracing::debug!(error = %failure, "a group of sends was not written: {failure}");
                return GroupEnd::NotWritten;
            }
        };
    match follower {
        FollowerEnd::Ran => {}
        FollowerEnd::Failed(failure) => tracing::warn!(
            sends = members.len(),
            error = %failure,
            "the statement that rings the doorbells of a group of sends failed: {failure}; when \
             the group wrote its task runs, the claim poll of a worker finds them",
        ),
    }
    match rows.as_slice() {
        [] => GroupEnd::NotWritten,
        rows => GroupEnd::Written(ends_of(rows, members)),
    }
}

/// The end of each send of `members`, from the rows of the statement: one row for each send
/// that it wrote, in the order of the sends.
///
/// Panics when a row names no send of the group or comes in another order. The statement gives
/// no such row, and an answer from it would tell a call about the run of another one.
fn ends_of(rows: &[Row], members: &[GroupMember]) -> Vec<EndOfMember> {
    let mut rows = rows.iter().map(|row| (run_of_row(row), row)).peekable();
    let end_of =
        |member: &GroupMember| match rows.next_if(|(run, _row)| *run == member.item.task_run_id) {
            None => EndOfMember::LeftOut,
            Some((_run, row)) => match sent_of_row(&SEND_ITEMS, row) {
                Ok(outcome) => EndOfMember::Written(outcome),
                Err(error) => EndOfMember::Unreadable(error),
            },
        };
    let ends = members.iter().map(end_of).collect();
    assert!(
        rows.next().is_none(),
        "the statement of a group answers its sends in their order"
    );
    ends
}

/// The run that `row` of the statement is about.
///
/// Panics when the row names none: the statement selects the id that the client gave.
fn run_of_row(row: &Row) -> Uuid {
    match column(row, &SEND_ITEMS, "id") {
        Ok(run) => run,
        Err(error) => panic!("the statement of a group names each run that it wrote: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::RING_DOORBELLS_OF_A_GROUP;
    use crate::broker::round_trip_ceilings::SEND_OF_A_GROUP_STATEMENTS;
    use crate::broker::send_in_one_statement::SEND_ITEMS;

    /// The names that the counting tests use are the names of the two statements.
    #[test]
    fn the_statements_of_a_group_have_their_pinned_names() {
        let names = [SEND_ITEMS.name(), RING_DOORBELLS_OF_A_GROUP.name()];
        assert_eq!(names, SEND_OF_A_GROUP_STATEMENTS);
    }

    /// The statement that rings the doorbells of a group sets `synchronous_commit` off for its
    /// own transaction. So its commit waits for no flush and for no standby while it holds the
    /// notify lock of the server, and it reads the queue entries only.
    #[test]
    fn the_ring_of_a_group_commits_with_synchronous_commit_off() {
        let sql = RING_DOORBELLS_OF_A_GROUP.sql();
        assert!(
            sql.contains("set_config('synchronous_commit', 'off', true)"),
            "{sql}"
        );
        assert_eq!(sql.matches("perennial.").count(), 1, "{sql}");
    }
}
