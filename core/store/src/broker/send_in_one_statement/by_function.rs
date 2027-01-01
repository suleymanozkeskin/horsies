//! The send of one item by the function `perennial_send_one_task_run` of the schema: one call
//! in the place of the statements of the send transaction.
//!
//! It serves the sends that the statement for one item ([`super::one_item`]) cannot write: a
//! send in a transaction that a caller owns ([`send_in_caller_by_function`]), and a send of
//! an attempt, whose commit must hold the claim of the attempt ([`send_for_attempt`]). The
//! function writes what that statement writes, or nothing. When it writes nothing, the
//! statements of the send transaction answer the send, and they name each refusal. The notice
//! of the route is owed in the outbox.
//!
//! The function takes one item with no key and no run limit ([`ItemFacts::of`]), with the ids
//! that a read of the registry gave ([`KnownOfRegistry`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{send_failure, sent_of_row, times_of, ConnectionOfSend, ItemTimes, CLOCK_SKEW_MICROS};
use crate::broker::caller_transaction::runner::{CallerRun, CallerTxError};
use crate::broker::caller_transaction::values::{
    at_most_batch, column, param, param_opt, read, read_opt,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    DurableSendLineage, SendItemOutcome, SendLimitDisposition, SendTaskError, SEND_DOORBELL_PAYLOAD,
};
use crate::broker::installation::InstallationId;
use crate::history::enqueue::PreparedTaskSend;
use crate::history::identity::uuid7::uuid7_birth_at;
use crate::history::rerun::caller::CallerTransactionId;
use crate::history::rerun::{
    CallerColumn, CallerStatement, CallerTransaction, CallerType, StatementValue,
};
use perennial_core_db::db::claim_of_call::ClaimOfCall;
use perennial_core_db::db::send_defaults_cache::{
    PriorityOnRoute, RegisteredTarget, TaskSendDefaults,
};
use perennial_core_db::db::{BoundStatement, ParameterType, TypedStatement, WorkDeadline};
use perennial_core_model::core::defaults::{LOCK_NS_CALL, STORED_VALUE_MAXIMUM};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::wire::scalars::latest_readable_time;

/// The origin of a task run that an app sends.
const ORIGIN_SEND: i16 = 1;
/// The origin of a task run that a recorded step of a durable function sends.
const ORIGIN_SENT_BY_DURABLE_RUN: i16 = 7;
/// The origin of a task run that an attempt sends.
const ORIGIN_SENT_BY_TASK_RUN: i16 = 8;

/// The parameters are those of the function, in its order. The run has the columns of the
/// other statements of a send ([`sent_of_row`]).
static SEND_ONE_ITEM_BY_FUNCTION: TypedStatement = TypedStatement::new(
    "enqueue_send_one_item_by_function",
    "SELECT sent_run_id AS id, sent_due_at AS due_at, sent_deadline AS deadline, \
         sent_route_id AS route_id, sent_transaction_id \
     FROM perennial.perennial_send_one_task_run( \
         $1::uuid, $2::uuid, $3::uuid, $4::timestamptz, $5::timestamptz, $6::bigint, \
         $7::timestamptz, $8::bigint, $9::smallint, $10::smallint, $11::smallint, $12::smallint, \
         $13::boolean, $14::bytea, $15::text, $16::bigint, $17::uuid, $18::integer, $19::integer, \
         $20::integer, $21::boolean, $22::uuid, $23::integer, $24::timestamptz, $25::bigint, \
         $26::smallint, $27::uuid, $28::integer, $29::integer, $30::bigint, $31::smallint, \
         $32::text, $33::timestamptz)",
    &[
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
        ParameterType::Bool,        // $13 whether the class has id ranges, NULL: not known
        ParameterType::Bytea,       // $14 input
        ParameterType::Text,        // $15 trace_carrier
        ParameterType::Int8,        // $16 stored bytes of the item
        ParameterType::Uuid,        // $17 the digest of the registry that gave the next three
        ParameterType::Int4,        // $18 task_name_id
        ParameterType::Int4,        // $19 options_id
        ParameterType::Int4,        // $20 route_id
        ParameterType::Bool,        // $21 whether the registration gave the route the priority
        ParameterType::Uuid,        // $22 the installation of the sender, NULL: not compared
        ParameterType::Int4,        // $23 the class id of the call lock, NULL: not taken
        ParameterType::Timestamptz, // $24 the time of the id
        ParameterType::Int8,        // $25 the clock skew in microseconds
        ParameterType::Int2,        // $26 origin
        ParameterType::Uuid,        // $27 the run that sends
        ParameterType::Int4,        // $28 its step
        ParameterType::Int4,        // $29 the worker of the claim
        ParameterType::Int8,        // $30 the generation of the claim
        ParameterType::Int2,        // $31 the attempt of the claim
        ParameterType::Text,        // $32 the payload of the doorbell
        ParameterType::Timestamptz, // $33 the latest time that every client reads
    ],
);

static SENT_COLUMNS: &[CallerColumn] = &[
    column("id", CallerType::Uuid),
    column("due_at", CallerType::Timestamptz),
    column("deadline", CallerType::Timestamptz),
    column("route_id", CallerType::Int4),
    column("sent_transaction_id", CallerType::Int8),
];

/// Who sends in a transaction that the function does not end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SenderInCaller {
    /// An app, on a connection that its caller chose. The function writes nothing on another
    /// installation than this one, which is the installation of the client.
    App(InstallationId),
    /// A recorded step of a durable function, on a transaction of the core.
    DurableRun(DurableSendLineage),
}

/// The run that the function wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentRun {
    pub outcome: SendItemOutcome,
    pub route_id: i32,
    /// The transaction that holds the run and owes the notice of its route.
    pub transaction: CallerTransactionId,
}

/// Whether the function sent the item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FunctionSend {
    Sent(SentRun),
    /// Nothing is written: the statements of the send transaction answer this send.
    NotWritten,
}

/// The facts of an item that the function takes.
struct ItemFacts {
    target: RegisteredTarget,
    priority: PriorityOnRoute,
    has_id_ranges: Option<bool>,
    times: ItemTimes,
    stored_bytes: i64,
    id_time: DateTime<Utc>,
}

impl ItemFacts {
    /// The facts of `item`, whose sender knows `known` of the registry, or `None` for an item
    /// that the function does not take: one with a key or a run limit, one with a time or a size
    /// outside its exact range, and one for which the registry gave the sender no target. Pure.
    fn of(item: &PreparedTaskSend, known: KnownOfRegistry<'_>) -> Option<Self> {
        if item.once.is_some() || item.declared_run_limit.is_some() {
            return None;
        }
        let queue = item.queue_override.as_deref();
        let stored = item.stored_bytes();
        Some(Self {
            target: known.read.target(&item.task_name, queue).ok()?,
            priority: known.read.priority_on_route(queue, item.priority),
            has_id_ranges: known.has_id_ranges,
            times: times_of(item).ok()?,
            stored_bytes: i64::try_from(stored)
                .ok()
                .filter(|_| stored <= STORED_VALUE_MAXIMUM)?,
            id_time: uuid7_birth_at(item.task_run_id)?,
        })
    }
}

/// The run and the step that a call of the function names as the sender, with the origin.
#[derive(Clone, Copy)]
struct Sender {
    origin: i16,
    run_id: Option<Uuid>,
    step_seq: Option<i32>,
}

/// The values of one call of the function that do not stand in the item as they are: `None` is
/// SQL `NULL`.
struct CallValues<'a> {
    item: &'a PreparedTaskSend,
    facts: ItemFacts,
    /// `None` for a send of a durable function: its step holds the request.
    request_digest: Option<Uuid>,
    trace_id: Option<Uuid>,
    trace_carrier: Option<&'a str>,
    deadline_scope: Option<i16>,
    registry_digest: Uuid,
    route_has_priority: bool,
    installation: Option<Uuid>,
    call_lock: Option<i32>,
    sender: Sender,
    claim_worker_id: Option<i32>,
    claim_generation: Option<i64>,
    claim_attempt: Option<i16>,
    latest_time: DateTime<Utc>,
}

/// What a sender knows of the registry: whether the retention class of the item has id ranges
/// (`None`: it does not know), and what a read gave for its task. The function writes the ids of
/// that read while the registry has its digest.
#[derive(Debug, Clone, Copy)]
pub struct KnownOfRegistry<'a> {
    pub has_id_ranges: Option<bool>,
    pub read: &'a TaskSendDefaults,
}

impl<'a> CallValues<'a> {
    /// The values of a send of `item` by `sender`, with no installation, call lock or claim.
    fn new(item: &'a PreparedTaskSend, facts: ItemFacts, sender: Sender) -> Self {
        let trace = item.trace.as_ref();
        Self {
            item,
            registry_digest: facts.target.registry.stored(),
            route_has_priority: match facts.priority {
                PriorityOnRoute::GivenByTheRegistration => true,
                PriorityOnRoute::NotKnown => false,
            },
            facts,
            request_digest: (sender.origin != ORIGIN_SENT_BY_DURABLE_RUN)
                .then_some(item.request_digest),
            trace_id: trace.map(|trace| trace.trace_id),
            trace_carrier: trace.map(|trace| trace.trace_carrier.as_str()),
            deadline_scope: item.deadline.map(|deadline| deadline.scope().to_db_code()),
            installation: None,
            call_lock: None,
            sender,
            claim_worker_id: None,
            claim_generation: None,
            claim_attempt: None,
            latest_time: latest_readable_time(),
        }
    }

    /// The statement with these values, for a connection of the core.
    fn bind(&self) -> BoundStatement<'_> {
        SEND_ONE_ITEM_BY_FUNCTION
            .bind()
            .value(&self.item.task_run_id)
            .value(&self.request_digest)
            .value(&self.trace_id)
            .value(&self.item.sent_at)
            .value(&self.facts.times.due_named)
            .value(&self.facts.times.due_after)
            .value(&self.facts.times.deadline_at)
            .value(&self.facts.times.deadline_after)
            .value(&self.deadline_scope)
            .value(&self.item.priority)
            .value(&self.item.max_attempts)
            .value(&self.item.retention_class_id)
            .value(&self.facts.has_id_ranges)
            .value(&self.item.encoded_input)
            .value(&self.trace_carrier)
            .value(&self.facts.stored_bytes)
            .value(&self.registry_digest)
            .value(&self.facts.target.task_name_id)
            .value(&self.facts.target.options_id)
            .value(&self.facts.target.route_id)
            .value(&self.route_has_priority)
            .value(&self.installation)
            .value(&self.call_lock)
            .value(&self.facts.id_time)
            .value(&CLOCK_SKEW_MICROS)
            .value(&self.sender.origin)
            .value(&self.sender.run_id)
            .value(&self.sender.step_seq)
            .value(&self.claim_worker_id)
            .value(&self.claim_generation)
            .value(&self.claim_attempt)
            .value(&SEND_DOORBELL_PAYLOAD)
            .value(&self.latest_time)
            .finish()
    }

    /// The values for the driver of a caller, which takes each value as its own: the input and
    /// the trace carrier are copied.
    fn for_caller(&self) -> Vec<StatementValue> {
        vec![
            param(self.item.task_run_id),
            param_opt(self.request_digest),
            param_opt(self.trace_id),
            param(self.item.sent_at),
            param_opt(self.facts.times.due_named),
            param_opt(self.facts.times.due_after),
            param_opt(self.facts.times.deadline_at),
            param_opt(self.facts.times.deadline_after),
            param_opt(self.deadline_scope),
            param(self.item.priority),
            param(self.item.max_attempts),
            param(self.item.retention_class_id),
            param_opt(self.facts.has_id_ranges),
            param(self.item.encoded_input.clone()),
            param_opt(self.trace_carrier.map(str::to_owned)),
            param(self.facts.stored_bytes),
            param(self.registry_digest),
            param(self.facts.target.task_name_id),
            param(self.facts.target.options_id),
            param(self.facts.target.route_id),
            param(self.route_has_priority),
            param_opt(self.installation),
            param_opt(self.call_lock),
            param(self.facts.id_time),
            param(CLOCK_SKEW_MICROS),
            param(self.sender.origin),
            param_opt(self.sender.run_id),
            param_opt(self.sender.step_seq),
            param_opt(self.claim_worker_id),
            param_opt(self.claim_generation),
            param_opt(self.claim_attempt),
            param(SEND_DOORBELL_PAYLOAD.to_owned()),
            param(self.latest_time),
        ]
    }
}

/// Sends `item` by the function in the transaction of `run`, for `sender`. `known` is what the
/// sender knows of the registry. The transaction owes the notice of the route at its commit.
///
/// One round trip on the connection of `run`, and none for an item that the function does not
/// take ([`FunctionSend::NotWritten`]).
///
/// Errors: the driver failed the statement, and then the transaction of the caller is aborted;
/// a row that does not fit the declared columns.
pub(crate) async fn send_in_caller_by_function<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    item: &PreparedTaskSend,
    known: KnownOfRegistry<'_>,
    sender: SenderInCaller,
) -> Result<FunctionSend, CallerTxError> {
    let Some(facts) = ItemFacts::of(item, known) else {
        return Ok(FunctionSend::NotWritten);
    };
    let (named, installation) = match sender {
        SenderInCaller::App(installation) => (
            Sender {
                origin: ORIGIN_SEND,
                run_id: None,
                step_seq: None,
            },
            Some(installation.as_uuid()),
        ),
        SenderInCaller::DurableRun(lineage) => (
            Sender {
                origin: ORIGIN_SENT_BY_DURABLE_RUN,
                run_id: Some(lineage.sent_by_workflow_run_id),
                step_seq: Some(lineage.sent_by_step_seq),
            },
            None,
        ),
    };
    let mut values = CallValues::new(item, facts, named);
    values.installation = installation;
    let statement = CallerStatement::with_shape(
        &SEND_ONE_ITEM_BY_FUNCTION,
        values.for_caller(),
        SENT_COLUMNS,
        at_most_batch()?,
    )?;
    let rows = run.rows(&statement).await?;
    let Some(row) = rows.rows().first() else {
        return Ok(FunctionSend::NotWritten);
    };
    let route_id: i32 = read(row, &statement, "route_id")?;
    let outcome = SendItemOutcome::Sent {
        task_run_id: read(row, &statement, "id")?,
        due_at: read(row, &statement, "due_at")?,
        deadline: read_opt(row, &statement, "deadline")?,
        route_id,
        limit: SendLimitDisposition::Unlimited,
    };
    let transaction = read(row, &statement, "sent_transaction_id")?;
    Ok(FunctionSend::Sent(SentRun {
        outcome,
        route_id,
        transaction: CallerTransactionId::from_i64(transaction),
    }))
}

/// Sends `item` by the function for the attempt of `fence`, in autocommit: the commit holds the
/// claim of the attempt and owes the notice of the route. `None`: nothing is written.
/// `known` is what the sender knows of the registry.
///
/// The function takes the call lock, as the statement for one item does, so a repeat of a lost
/// call knows whether this one still runs.
///
/// Errors: as [`super::send_in_one_statement`]; a refused statement whose claim is gone
/// (`perennial_core_db::db::claim_of_call::is_claim_of_call_lost`), and then nothing is written.
pub(super) async fn send_for_attempt(
    connection: ConnectionOfSend<'_>,
    log: StatementLog,
    (item, known): (&PreparedTaskSend, KnownOfRegistry<'_>),
    fence: AttemptFence,
    deadline: WorkDeadline,
) -> Result<Option<SendItemOutcome>, SendTaskError> {
    let Some(facts) = ItemFacts::of(item, known) else {
        return Ok(None);
    };
    let sender = Sender {
        origin: ORIGIN_SENT_BY_TASK_RUN,
        run_id: Some(fence.task_run_id),
        step_seq: None,
    };
    let mut values = CallValues::new(item, facts, sender);
    values.call_lock = Some(LOCK_NS_CALL);
    values.claim_worker_id = Some(fence.worker_id);
    values.claim_generation = Some(fence.claim_generation);
    values.claim_attempt = Some(fence.attempt);
    let statement = values.bind();
    let mut connection = connection
        .checked_out(&SEND_ONE_ITEM_BY_FUNCTION, deadline)
        .await?;
    log.log(&SEND_ONE_ITEM_BY_FUNCTION);
    let written = connection
        .query_that_holds_the_claim(&statement, ClaimOfCall::Attempt(fence), deadline)
        .await;
    connection.ring_commit_bell_after(&written);
    let rows = written.map_err(|failure| send_failure(failure, std::slice::from_ref(item)))?;
    let sent = rows.first();
    Ok(sent
        .map(|row| sent_of_row(&SEND_ONE_ITEM_BY_FUNCTION, row))
        .transpose()?)
}

/// The statement of this module, for the declared-column check of the test adapter.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let statement = &SEND_ONE_ITEM_BY_FUNCTION;
    let at_most = at_most_batch().expect("the row bound of the statement");
    let built =
        crate::history::rerun::caller::with_ignored_parameters(statement, SENT_COLUMNS, at_most)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()));
    vec![built]
}

#[cfg(test)]
mod tests;
