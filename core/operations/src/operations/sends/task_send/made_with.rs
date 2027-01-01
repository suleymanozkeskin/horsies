//! The options that a send was made with, the first statement of a send, and the compare
//! of a repeat.
//!
//! The options that a call leaves out come from the registry, with the ids that a send writes,
//! and the pool remembers them. A registration can change them, so what a process remembers is a
//! guess: the statement that writes compares the digest of the registry that gave it with the
//! digest that the registry has now ([`RegistryDigest`](perennial_core_db::db::send_defaults_cache::RegistryDigest)).
//!
//! One call is made with one set of options: every copy of it writes these or nothing,
//! and its lost call record names them. So a send that was made with remembered options
//! never takes other options. When its statement writes nothing, a read of the registry
//! tells why ([`registry_now`]). When the registry has the same digest, the
//! statement wrote nothing for another cause, and the transaction
//! sends the same items. When the registry changed, the send writes nothing and
//! asks its call for a new build, which reads the registry
//! (`CoreOperation::apply_once_into`). A registration that changes another task is such a
//! change too: an id means what it meant only while the digest is the same.
//! A repeat looks for the first copy with the options of its record ([`repeated`]). Only
//! when it finds none and must write, it reads the registry and compares the options that
//! its items hold with it ([`repeat_write`]): no send stores an option that no statement
//! or read compared with the registry.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;
use std::sync::Arc;

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::operation::Tried;
use crate::operations::wire::families::sends::resolve::task_send_defaults;
use crate::operations::CallSite;
use perennial_core_db::db::send_defaults_cache::TaskSendDefaults;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::{Failure, RefusalKind};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::{
    NoticeDrain, SendMode, SendTaskAnswer, SendTaskBatchAnswer, SendTaskLineage,
};
use perennial_core_store::broker::repeat::{
    look_for_first_copy_of_send_items, look_for_first_copy_of_sends, outcome_of_one_send,
    write_of_repeated_send, write_of_repeated_sends, FilledByDefinition, FirstCopyLook,
    NotCommittedCause, OptionsOfLostSend, RepeatOutcome, RepeatWrite,
};
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use perennial_core_store::broker::waiting_sends::{send_one_item, SendOfOneItem};
use perennial_core_store::history::enqueue::{
    OptionSource, PreparedTaskSend, PreparedTaskSendBatch, TaskSendItem,
};

/// The defaults that the items of one send were made with, as the process remembered
/// them. All items name one task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MadeWith {
    defaults: TaskSendDefaults,
    filled: Vec<FilledByDefinition>,
}

impl MadeWith {
    /// `defaults`, which filled the options that `items` left out. Pure.
    pub fn of<'a>(
        items: impl IntoIterator<Item = &'a TaskSendItem>,
        defaults: TaskSendDefaults,
    ) -> Self {
        let filled = items
            .into_iter()
            .map(|item| FilledByDefinition {
                priority: item.priority_source,
                retention: item.retention_source,
            })
            .collect();
        Self { defaults, filled }
    }
}

/// Where the options come from that the call of a send left out, and so what compares
/// them with the registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OptionsOfSend {
    /// The maker of the call gave every option and read no registry, so no statement can write
    /// the send: the transaction writes the options as they are.
    GivenByTheMaker,
    /// The call read them from the registry. It writes them as they are: with the statement while
    /// the registry has the digest of that read, else with the transaction.
    ReadForTheCall(TaskSendDefaults),
    /// The process remembered them. The first statement of the send compares the digest of
    /// their registry; when it writes nothing, a read compares them before
    /// the transaction. A repeat that must write compares them too.
    Remembered(MadeWith),
    /// The process that lost the call remembered them, and this value repeats that call
    /// from its lost call text: for each item, the options that the definition filled.
    /// A repeat that must write compares them with the registry. Such a value never
    /// runs as a first copy.
    RememberedByTheLostCall(Vec<FilledByDefinition>),
}

impl OptionsOfSend {
    /// The options of a send that is read from the text of a lost call. Pure.
    pub(crate) fn of_lost_call(options: OptionsOfLostSend) -> Self {
        match options {
            OptionsOfLostSend::AsTheCallReadThem => Self::GivenByTheMaker,
            OptionsOfLostSend::RememberedNotCompared(filled) => {
                Self::RememberedByTheLostCall(filled)
            }
        }
    }

    /// What the lost call record of the send says of its options. Pure.
    pub(crate) fn in_the_record(&self) -> OptionsOfLostSend {
        match self.filled() {
            None => OptionsOfLostSend::AsTheCallReadThem,
            Some(filled) => OptionsOfLostSend::RememberedNotCompared(filled.to_vec()),
        }
    }

    /// What a read of the registry gave for the task, for this call or for an earlier one of the
    /// process. A statement can write only a send that has it. Pure.
    pub(super) fn read_of_the_registry(&self) -> Option<&TaskSendDefaults> {
        match self {
            Self::ReadForTheCall(read) => Some(read),
            Self::Remembered(made_with) => Some(&made_with.defaults),
            Self::GivenByTheMaker | Self::RememberedByTheLostCall(_) => None,
        }
    }

    /// For each item, the options that the definition filled, when a process
    /// remembered them and no read of the registry gave them to this call. Pure.
    fn filled(&self) -> Option<&[FilledByDefinition]> {
        match self {
            Self::GivenByTheMaker | Self::ReadForTheCall(_) => None,
            Self::Remembered(made_with) => Some(&made_with.filled),
            Self::RememberedByTheLostCall(filled) => Some(filled),
        }
    }
}

/// What the first copy of a send does with its options.
#[derive(Debug, Clone, Copy)]
pub(super) enum FirstCopy<'a> {
    /// The statement compares the digest of the registry of the remembered defaults. When it
    /// writes nothing, a read of the registry compares them: the transaction sends the same
    /// items when the registry still gives them, else the send asks its call for a new
    /// build.
    ComparesRemembered(&'a MadeWith),
    /// The call read its options. When the statement writes nothing, the transaction sends the
    /// same items.
    WritesAsRead(&'a TaskSendDefaults),
    /// The maker of the call gave its options: the transaction sends the items.
    WritesByTheTransaction,
}

impl OptionsOfSend {
    /// What the first copy of a send with these options does. A value that repeats a
    /// lost call from its text never runs as a first copy: `None`.
    pub(super) fn of_the_first_copy(&self) -> Option<FirstCopy<'_>> {
        match self {
            Self::GivenByTheMaker => Some(FirstCopy::WritesByTheTransaction),
            Self::ReadForTheCall(read) => Some(FirstCopy::WritesAsRead(read)),
            Self::Remembered(made_with) => Some(FirstCopy::ComparesRemembered(made_with)),
            Self::RememberedByTheLostCall(_) => None,
        }
    }
}

/// `items`, whose left-out options `filled` names, made with `defaults`. An option that
/// the caller gave stays. Pure.
fn made_with_defaults(
    items: &[PreparedTaskSend],
    filled: &[FilledByDefinition],
    defaults: &TaskSendDefaults,
) -> Vec<PreparedTaskSend> {
    items
        .iter()
        .zip(filled)
        .map(|(item, filled)| {
            let mut item = item.clone();
            item.max_attempts = defaults.max_attempts;
            match filled.priority {
                OptionSource::Caller => {}
                OptionSource::Definition => {
                    item.priority = defaults.queue_priority(item.queue_override.as_deref());
                }
            }
            match (filled.retention, defaults.retention_class_id) {
                (OptionSource::Definition, Some(class_id)) => {
                    item.retention_class_id = class_id;
                }
                (OptionSource::Caller, _) | (OptionSource::Definition, None) => {}
            }
            item
        })
        .collect()
}

/// Whether `defaults` gives `items` the options that they hold: the items are equal to
/// themselves made with `defaults`. `filled` has one entry for each item. Pure.
fn holds_the_options_of(
    items: &[PreparedTaskSend],
    filled: &[FilledByDefinition],
    defaults: &TaskSendDefaults,
) -> bool {
    items.len() == filled.len() && made_with_defaults(items, filled, defaults) == items
}

/// The items of the first copy of a send.
#[derive(Clone, Copy)]
pub(super) enum ItemsOfFirstCopy<'a> {
    /// One item, which can go with the sends of other calls that wait for a connection. It is
    /// shared with them, and the call keeps it for its transaction and its lost call record.
    One(&'a Arc<PreparedTaskSend>),
    /// The items of one batch: they go alone.
    Batch(&'a [PreparedTaskSend]),
}

impl<'a> ItemsOfFirstCopy<'a> {
    fn as_slice(self) -> &'a [PreparedTaskSend] {
        match self {
            Self::One(item) => std::slice::from_ref(item.as_ref()),
            Self::Batch(items) => items,
        }
    }
}

/// `item` made again with the defaults that the registry gives now, when `options` are
/// remembered ones: a statement compared them with the registry and wrote nothing. Options
/// that the call read stay as they are. The pool remembers what the read gave, and it forgets
/// the defaults of a task that the registry refuses.
///
/// The request digest marks an option that the call left out and holds no value of it, so the
/// item keeps its digest. For a send with no lost call record: such a record names the options
/// of its item.
///
/// Errors: as [`task_send_defaults`]. Nothing is written.
pub(super) async fn with_the_options_of_the_registry<'a>(
    on: &Connected,
    site: &CallSite,
    item: &'a PreparedTaskSend,
    options: &OptionsOfSend,
) -> Result<Cow<'a, PreparedTaskSend>, Failure> {
    let made_with = match options {
        OptionsOfSend::Remembered(made_with) => made_with,
        OptionsOfSend::GivenByTheMaker
        | OptionsOfSend::ReadForTheCall(_)
        | OptionsOfSend::RememberedByTheLostCall(_) => return Ok(Cow::Borrowed(item)),
    };
    let queues: Vec<&str> = item.queue_override.as_deref().into_iter().collect();
    let items = std::slice::from_ref(item);
    let read = task_send_defaults(on, site.call, &item.task_name, &queues).await;
    if matches!(&read, Err(Failure::Refused { kind, .. }) if is_refused_by_the_registry(kind)) {
        forget_the_defaults_of(on, site, items)?;
    }
    let mut again = made_with_defaults(items, &made_with.filled, &read?);
    match again.pop() {
        Some(again) => Ok(Cow::Owned(again)),
        None => panic!("a send that was made with remembered options names one entry for its item"),
    }
}

/// What the first statement of a send gave.
pub(super) enum FirstStatement {
    /// The statement sent every item.
    Sent(SendTaskBatchAnswer),
    /// The statement wrote nothing, and its reply says so: no copy of it can write later.
    NotWritten,
}

/// Sends `items` in one statement. `made_with` is what a read of the registry gave for their
/// task: the statement writes its ids while the registry has its digest.
///
/// Errors: the failure of the statement. After a lost reply the statement may have
/// written.
pub(super) async fn first_statement(
    on: &Connected,
    site: &CallSite,
    items: ItemsOfFirstCopy<'_>,
    made_with: &TaskSendDefaults,
    lineage: Option<SendTaskLineage>,
) -> Result<FirstStatement, Failure> {
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    let sent = match items {
        ItemsOfFirstCopy::One(item) => {
            let send = SendOfOneItem {
                item,
                made_with,
                lineage,
            };
            send_one_item(&pools, on.statement_log(), send)
                .await
                .map_err(|error| error.failure(site))?
        }
        ItemsOfFirstCopy::Batch(items) => {
            let request = OneStatementRequest {
                items,
                made_with,
                lineage,
                mode: SendMode::Fresh,
                form: StatementForm::ByCount,
            };
            let drain = NoticeDrain::Pump(&pools);
            send_in_one_statement(pools.main(), on.statement_log(), drain, request)
                .await
                .map_err(|error| error.failure(site))?
        }
    };
    match sent {
        OneStatementSend::Sent(answer) => Ok(FirstStatement::Sent(answer)),
        OneStatementSend::NotWritten(why) => {
            tracing::debug!(?why, "the one statement of a send wrote nothing");
            Ok(FirstStatement::NotWritten)
        }
    }
}

/// The pool of `on` forgets the defaults of the task of `items`: a statement that
/// compared them wrote nothing, so the next call reads the registry.
///
/// Errors: the failure of a client whose pools are closed.
pub(super) fn forget_the_defaults_of(
    on: &Connected,
    site: &CallSite,
    items: &[PreparedTaskSend],
) -> Result<(), Failure> {
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    if let Some(first) = items.first() {
        pools.main().send_defaults().forget(&first.task_name);
    }
    Ok(())
}

/// What the first copy of a send, or of the start of a workflow run, does after the step
/// of its statement. `A` is the answer that the statement gives.
pub(crate) enum AfterFirstStatement<A> {
    /// The statement wrote the call.
    Written(A),
    /// The transaction writes the items of the value.
    Transaction,
    /// The value writes nothing: the registry does not give its remembered options any
    /// more, so the call builds its operation again.
    NewBuild,
}

/// The step of the statement of the first copy of a send of `items`, as `first_copy`
/// says.
///
/// A value whose maker gave its options has no statement: it goes on to the transaction. When
/// the statement writes nothing, a value whose options the call read goes on to
/// the transaction. A value with remembered options reads the registry first
/// ([`registry_now`]): the statement compared its digest only when it was asked, and its
/// answer does not say why it wrote nothing. When the registry still has that digest, the value
/// goes on to the transaction. Else the pool
/// forgets the defaults of the task and the value writes nothing: the new build sends
/// with one statement again, where the transaction takes eleven.
///
/// Errors: as [`first_statement`]; as [`registry_now`]; as [`forget_the_defaults_of`].
pub(super) async fn first_copy_statement(
    on: &Connected,
    site: &CallSite,
    items: ItemsOfFirstCopy<'_>,
    first_copy: FirstCopy<'_>,
    lineage: Option<SendTaskLineage>,
) -> Result<AfterFirstStatement<SendTaskBatchAnswer>, Failure> {
    let (read, remembered) = match first_copy {
        FirstCopy::ComparesRemembered(made_with) => (&made_with.defaults, Some(made_with)),
        FirstCopy::WritesAsRead(read) => (read, None),
        FirstCopy::WritesByTheTransaction => return Ok(AfterFirstStatement::Transaction),
    };
    match first_statement(on, site, items, read, lineage).await? {
        FirstStatement::Sent(answer) => return Ok(AfterFirstStatement::Written(answer)),
        FirstStatement::NotWritten => {}
    }
    let Some(made_with) = remembered else {
        return Ok(AfterFirstStatement::Transaction);
    };
    let items = items.as_slice();
    let compared = ComparedWith::TheRememberedDefaults(made_with);
    match registry_now(on, site, items, compared).await? {
        RegistryNow::GivesTheOptions => Ok(AfterFirstStatement::Transaction),
        RegistryNow::GivesOtherOptions | RegistryNow::RefusesTheCall => {
            forget_the_defaults_of(on, site, items)?;
            Ok(AfterFirstStatement::NewBuild)
        }
    }
}

/// Whether the read of the defaults of a task was refused because the registry has no
/// such task, no queue for it, or no such queue: the refusals of [`task_send_defaults`]
/// that the write of a send gives too. Pure.
fn is_refused_by_the_registry(kind: &RefusalKind) -> bool {
    matches!(
        kind,
        RefusalKind::Deploy(
            DeployCode::TaskNotRegistered
                | DeployCode::TaskNotQueued
                | DeployCode::QueueNotRegistered
        )
    )
}

/// What a read of the registry is compared with.
#[derive(Debug, Clone, Copy)]
enum ComparedWith<'a> {
    /// The defaults that the pool remembered, with the options that they filled: the
    /// first copy of a send, whose statement compared their digest and wrote nothing.
    TheRememberedDefaults(&'a MadeWith),
    /// For each item, the options that the definition filled: a repeat, which holds no
    /// defaults and writes only when it finds no first copy.
    TheOptionsOfTheItems(&'a [FilledByDefinition]),
}

impl ComparedWith<'_> {
    /// Whether `now`, the defaults that the registry gives now, give `items` what this
    /// value names. Pure.
    ///
    /// A first copy: `now` gives, for the queue of each item, the ids and the digest that its
    /// statement had, and the options that the items hold. Then the statement wrote
    /// nothing for another cause than the registry. Another digest is another registry, also
    /// when it gives this task the same ids and options.
    /// A repeat: `now` gives the items the options that they hold. Other stored options
    /// that give the same attempts, priority and class do not refuse a repeat.
    fn is_given_by(self, items: &[PreparedTaskSend], now: &TaskSendDefaults) -> bool {
        match self {
            Self::TheRememberedDefaults(made_with) => {
                let the_same_targets = items.iter().all(|item| {
                    let (task, queue) = (&item.task_name, item.queue_override.as_deref());
                    made_with.defaults.target(task, queue) == now.target(task, queue)
                });
                the_same_targets && holds_the_options_of(items, &made_with.filled, now)
            }
            Self::TheOptionsOfTheItems(filled) => holds_the_options_of(items, filled, now),
        }
    }
}

/// What a read of the registry says of the options that a send, or the start of a workflow
/// run, was made with. For a send, [`ComparedWith::is_given_by`] compares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegistryNow {
    /// It gives the call what it is compared with.
    GivesTheOptions,
    /// It gives the call other options, or other facts than its statement compared.
    GivesOtherOptions,
    /// It has no such definition, no queue for it, or no such queue. The write of the call
    /// is refused for the same cause.
    RefusesTheCall,
}

impl RegistryNow {
    /// Whether a repeat whose remembered options the registry answers in this way may
    /// write. When the registry refuses the read, the write of the repeat is refused for
    /// the same cause, so the repeat may try it: its refusal says what happened. Pure.
    pub(crate) const fn repeat_write(self) -> RepeatWrite {
        match self {
            Self::GivesTheOptions | Self::RefusesTheCall => RepeatWrite::Allowed,
            Self::GivesOtherOptions => RepeatWrite::OptionsOfDefinitionDiffer,
        }
    }
}

/// Reads the defaults of the task of `items` from the registry and compares them as
/// `compared` says. The pool remembers what the read gave.
///
/// Errors: the failure of the read, when the registry did not refuse it. Nothing is
/// written.
async fn registry_now(
    on: &Connected,
    site: &CallSite,
    items: &[PreparedTaskSend],
    compared: ComparedWith<'_>,
) -> Result<RegistryNow, Failure> {
    let Some(first) = items.first() else {
        return Ok(RegistryNow::GivesTheOptions);
    };
    let queues: Vec<&str> = items
        .iter()
        .filter_map(|item| item.queue_override.as_deref())
        .collect();
    match task_send_defaults(on, site.call, &first.task_name, &queues).await {
        Ok(now) => match compared.is_given_by(items, &now) {
            true => Ok(RegistryNow::GivesTheOptions),
            false => Ok(RegistryNow::GivesOtherOptions),
        },
        Err(Failure::Refused { kind, .. }) if is_refused_by_the_registry(&kind) => {
            Ok(RegistryNow::RefusesTheCall)
        }
        Err(failure) => Err(failure),
    }
}

/// Whether a repeat of `items` may write them when it finds no first copy.
///
/// Options that the call read, or that its maker gave, are written as they are. Options
/// that a process remembered were compared by no statement when the first copy is
/// absent, so the repeat reads the registry now and compares: it writes only what the
/// registry still gives ([`RegistryNow::repeat_write`]).
///
/// Errors: as [`registry_now`]. Nothing is written.
async fn repeat_write(
    on: &Connected,
    site: &CallSite,
    items: &[PreparedTaskSend],
    options: &OptionsOfSend,
) -> Result<RepeatWrite, Failure> {
    let Some(filled) = options.filled() else {
        return Ok(RepeatWrite::Allowed);
    };
    let compared = ComparedWith::TheOptionsOfTheItems(filled);
    registry_now(on, site, items, compared)
        .await
        .map(RegistryNow::repeat_write)
}

/// Repeats one send without cloning `item` into a one-element batch.
pub(super) async fn repeated_one(
    on: &Connected,
    site: &CallSite,
    item: &PreparedTaskSend,
    lineage: Option<SendTaskLineage>,
    options: &OptionsOfSend,
) -> Result<RepeatOutcome<SendTaskAnswer>, Failure> {
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    let (pool, log) = (pools.main(), on.statement_log());
    let items = std::slice::from_ref(item);
    let looked = look_for_first_copy_of_send_items(pool, log, items)
        .await
        .map_err(|error| error.failure(site))?;
    let absent = match looked {
        FirstCopyLook::Answered(outcome) => {
            return outcome_of_one_send(outcome).map_err(|error| error.failure(site));
        }
        FirstCopyLook::MustWrite(absent) => absent,
    };
    let write = repeat_write(on, site, items, options).await?;
    let drain = NoticeDrain::Pump(&pools);
    write_of_repeated_send(pool, log, drain, item, lineage, (absent, write))
        .await
        .map_err(|error| error.failure(site))
}

/// Repeats the send of `batch`, whose options are `options`, as a call from `lineage`.
///
/// Steps, in order: the look for the first copy, with the options of `batch`; when the
/// look answers the call, that answer; else the compare of remembered options with the
/// registry ([`repeat_write`]); then the write of the repeat, or its refusal when the
/// options differ. So the registry is read only when the repeat must write, and a
/// failure of that read comes after every answer that a first copy gives.
///
/// Errors: the failure of the look, of the compare or of the write. The write may have
/// committed after a lost reply.
pub(super) async fn repeated(
    on: &Connected,
    site: &CallSite,
    batch: &PreparedTaskSendBatch,
    lineage: Option<SendTaskLineage>,
    options: &OptionsOfSend,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, Failure> {
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    let (pool, log) = (pools.main(), on.statement_log());
    let looked = look_for_first_copy_of_sends(pool, log, batch)
        .await
        .map_err(|error| error.failure(site))?;
    let absent = match looked {
        FirstCopyLook::Answered(outcome) => return Ok(outcome),
        FirstCopyLook::MustWrite(absent) => absent,
    };
    let write = repeat_write(on, site, &batch.items, options).await?;
    let drain = NoticeDrain::Pump(&pools);
    write_of_repeated_sends(pool, log, drain, batch, lineage, (absent, write))
        .await
        .map_err(|error| error.failure(site))
}

/// The end of the repeat copy of a send, or of the start of a workflow run, inside its
/// call, from the outcome of the repeat.
///
/// A repeat that found no first copy, when none can commit any more and the registry
/// has other options than the remembered ones, asks the call for a new build: no copy
/// of the value is written or can be, and the new value takes the options of the
/// registry. Every other outcome ends the try as `answer_of` says. The call `repeat`
/// does not take this function: it has no request to build from, so it gives its
/// caller the answer "first call not committed". Pure.
///
/// Errors: as `answer_of`.
pub(crate) fn tried_of_repeat_in_call<T, A>(
    outcome: RepeatOutcome<T>,
    answer_of: impl FnOnce(RepeatOutcome<T>) -> Result<A, Failure>,
) -> Result<Tried<A>, Failure> {
    match outcome {
        RepeatOutcome::RefusedFirstCallNotCommitted {
            cause: NotCommittedCause::OptionsOfDefinitionDiffer,
        } => Ok(Tried::BuildAgain),
        outcome @ (RepeatOutcome::Repaired { .. }
        | RepeatOutcome::RefusedFirstCallNotCommitted {
            cause: NotCommittedCause::RangeClosed { .. },
        }
        | RepeatOutcome::OutcomeUnknowable { .. }) => answer_of(outcome).map(Tried::Answered),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::sends::task_send::convert::repeated_answer;
    use perennial_core_db::db::send_defaults_cache::{
        QueueOfTask, RegistryDigest, RouteOnQueue, RunLimitOfTask,
    };
    use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig};
    use std::collections::HashMap;
    use uuid::Uuid;

    fn queue(priority: i16) -> QueueOfTask {
        QueueOfTask {
            priority,
            route: RouteOnQueue::Registered { route_id: 4 },
        }
    }

    /// What the registry number `registry` gives: each option is made from `factor`.
    fn defaults(registry: u128, factor: i16) -> TaskSendDefaults {
        TaskSendDefaults {
            registry: RegistryDigest::of_stored(Uuid::from_u128(registry)),
            task_name: "t".into(),
            task_name_id: 8,
            options_id: 3,
            max_attempts: factor,
            run_limit: RunLimitOfTask::Unlimited,
            retention_class_id: Some(factor),
            own_queue: queue(10 * factor),
            named_queues: HashMap::new(),
        }
    }

    /// One item that leaves its options out and one whose caller gave them, with what
    /// the definition filled in each.
    fn two_sends() -> (Vec<PreparedTaskSend>, Vec<FilledByDefinition>) {
        let left_out = TaskSendItem {
            priority: 10,
            max_attempts: 1,
            ..TaskSendItem::new("t", 1, b"1".to_vec())
        };
        let given = TaskSendItem {
            priority: 7,
            priority_source: OptionSource::Caller,
            retention_class_id: 9,
            retention_source: OptionSource::Caller,
            ..left_out.clone()
        };
        let items = [left_out, given];
        let MadeWith { filled, .. } = MadeWith::of(&items, defaults(1, 1));
        let prepared = items
            .iter()
            .map(|item| prepare_task_send(item, &PrepareSendConfig::default()).expect("a send"))
            .collect();
        (prepared, filled)
    }

    #[test]
    fn a_send_made_with_other_defaults_takes_them_and_keeps_the_options_of_its_caller() {
        let (prepared, filled) = two_sends();
        let again = made_with_defaults(&prepared, &filled, &defaults(2, 3));
        let facts: Vec<(i16, i16, i16)> = again
            .iter()
            .map(|item| (item.max_attempts, item.priority, item.retention_class_id))
            .collect();
        assert_eq!(facts, [(3, 30, 3), (3, 7, 9)]);
        assert_eq!(again[0].request_digest, prepared[0].request_digest);
    }

    #[test]
    fn the_defaults_that_made_a_send_hold_its_options_and_changed_ones_do_not() {
        let (prepared, filled) = two_sends();
        assert!(holds_the_options_of(&prepared, &filled, &defaults(1, 1)));
        assert!(holds_the_options_of(&prepared, &filled, &defaults(2, 1)));
        assert!(!holds_the_options_of(&prepared, &filled, &defaults(1, 3)));
        assert!(!holds_the_options_of(
            &prepared,
            &filled[..1],
            &defaults(1, 1)
        ));
    }

    /// Another registry that gives the task the same ids and options: the statement of a first
    /// copy compared its digest, so the first copy is built again. A repeat compares only the
    /// options that its items hold.
    #[test]
    fn another_registry_with_the_same_options_differs_for_a_first_copy_and_not_for_a_repeat() {
        let (prepared, filled) = two_sends();
        let made_with = MadeWith {
            defaults: defaults(1, 1),
            filled: filled.clone(),
        };
        let first_copy = ComparedWith::TheRememberedDefaults(&made_with);
        let repeat = ComparedWith::TheOptionsOfTheItems(&filled);
        let (the_same, another_registry, other_attempts) =
            (defaults(1, 1), defaults(2, 1), defaults(2, 3));

        assert!(first_copy.is_given_by(&prepared, &the_same));
        assert!(!first_copy.is_given_by(&prepared, &another_registry));
        assert!(!first_copy.is_given_by(&prepared, &other_attempts));

        assert!(repeat.is_given_by(&prepared, &the_same));
        assert!(repeat.is_given_by(&prepared, &another_registry));
        assert!(!repeat.is_given_by(&prepared, &other_attempts));
    }

    /// Another priority of a queue that an item names is another registry for a first copy, also
    /// when the caller gave the priority of the item. A repeat keeps that priority.
    #[test]
    fn another_priority_of_a_named_queue_differs_for_a_first_copy() {
        let on_a_named_queue = TaskSendItem {
            priority: 7,
            priority_source: OptionSource::Caller,
            max_attempts: 1,
            queue_override: Some("named".to_owned()),
            ..TaskSendItem::new("t", 1, b"1".to_vec())
        };
        let with_the_queue = |registry: u128, priority: i16| TaskSendDefaults {
            named_queues: HashMap::from([("named".to_owned(), queue(priority))]),
            ..defaults(registry, 1)
        };
        let made_with = MadeWith::of([&on_a_named_queue], with_the_queue(1, 5));
        let prepared = [
            prepare_task_send(&on_a_named_queue, &PrepareSendConfig::default()).expect("a send"),
        ];
        let first_copy = ComparedWith::TheRememberedDefaults(&made_with);
        let repeat = ComparedWith::TheOptionsOfTheItems(&made_with.filled);

        assert!(first_copy.is_given_by(&prepared, &with_the_queue(1, 5)));
        assert!(!first_copy.is_given_by(&prepared, &with_the_queue(2, 6)));
        assert!(repeat.is_given_by(&prepared, &with_the_queue(2, 6)));
    }

    #[test]
    fn the_record_names_remembered_options_and_a_repeat_by_text_reads_them_back() {
        let (_prepared, filled) = two_sends();
        let read = OptionsOfSend::ReadForTheCall(defaults(1, 1));
        assert_eq!(read.in_the_record(), OptionsOfLostSend::AsTheCallReadThem);
        assert!(matches!(
            read.of_the_first_copy(),
            Some(FirstCopy::WritesAsRead(_))
        ));
        let by_text = OptionsOfSend::of_lost_call(OptionsOfLostSend::AsTheCallReadThem);
        assert_eq!(by_text, OptionsOfSend::GivenByTheMaker);
        assert_eq!(by_text.read_of_the_registry(), None);
        let by_text =
            OptionsOfSend::of_lost_call(OptionsOfLostSend::RememberedNotCompared(filled.clone()));
        assert_eq!(
            by_text.in_the_record(),
            OptionsOfLostSend::RememberedNotCompared(filled)
        );
        assert!(by_text.of_the_first_copy().is_none());
    }

    #[test]
    fn a_repeat_inside_its_call_asks_for_a_new_build_only_when_the_options_differ() {
        let answer_of = |outcome: RepeatOutcome<u8>| {
            repeated_answer(outcome, &[]).map(|(answer, _committed)| answer)
        };
        let options_differ: RepeatOutcome<u8> = RepeatOutcome::RefusedFirstCallNotCommitted {
            cause: NotCommittedCause::OptionsOfDefinitionDiffer,
        };
        let asked = tried_of_repeat_in_call(options_differ, answer_of);
        assert!(matches!(asked, Ok(Tried::BuildAgain)), "{asked:?}");

        let range_closed: RepeatOutcome<u8> = RepeatOutcome::RefusedFirstCallNotCommitted {
            cause: NotCommittedCause::RangeClosed {
                retention_class_id: 1,
                range_id: 1,
            },
        };
        let refused = tried_of_repeat_in_call(range_closed, answer_of);
        assert!(
            matches!(
                &refused,
                Err(Failure::Refused {
                    kind: RefusalKind::RepeatRefusedFirstCallNotCommitted,
                    ..
                })
            ),
            "{refused:?}"
        );

        let repaired = RepeatOutcome::Repaired {
            first_call_committed: true,
            answer: 7_u8,
        };
        let answered = tried_of_repeat_in_call(repaired, answer_of);
        assert!(matches!(answered, Ok(Tried::Answered(7))), "{answered:?}");
    }

    #[test]
    fn a_repeat_writes_nothing_only_when_the_registry_gives_other_options() {
        let same = RegistryNow::GivesTheOptions.repeat_write();
        assert_eq!(same, RepeatWrite::Allowed);
        let refused = RegistryNow::RefusesTheCall.repeat_write();
        assert_eq!(refused, RepeatWrite::Allowed);
        let other = RegistryNow::GivesOtherOptions.repeat_write();
        assert_eq!(other, RepeatWrite::OptionsOfDefinitionDiffer);
    }
}
