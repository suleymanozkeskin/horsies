//! The task sends and the task reruns on the caller's connection.
//!
//! - Same database, unkeyed: the rows are written inline on the caller's
//!   transaction ([`apply_send_in_caller`]).
//! - Same database, keyed: the call is held in `horsies_caller_commands` and
//!   applied after the caller's commit.
//! - Separate app database: the call is deferred into the outbox of that
//!   database.
//!
//! Every function runs on a [`CallerRun`] and never commits and never rolls
//! back. The own-pool prelude of a call (the route priorities) is not here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::enqueue_task::{
    apply_send_in_caller, load_class_kinds, read_clock, resolve_period_ranges, RerunLineage,
    SendMode,
};
use crate::broker::outbox::{
    app_outbox_insert_statement, encode_task_rerun_command_payload,
    encode_task_send_batch_command_payload, encode_task_send_command_payload,
    held_caller_command_statement, AppOutbox, CallerBatchOutcome, CallerCommandKind,
    CallerSendOutcome, DeferredCallRecord, DeferredCallStorage, DeferredRunEntry, DeferredVerb,
    HeldCallOrigin, Keying, OutboxError, RunDefinition, TaskRerunCommandPayload,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::BATCH_ITEM_MAXIMUM;
use crate::core::history::enqueue::resolve::{
    check_sizes_and_skew, period_requests, stored_limit_of,
};
use crate::core::history::enqueue::{PreparedTaskSend, PreparedTaskSendBatch, SendValidationError};
use crate::core::history::identity::uuid7::is_client_uuid7;
use crate::core::history::rerun::caller::{CallerTransactionId, OwedAtCommit};
use crate::core::history::rerun::{CallerCommit, CallerTransaction};
use crate::operations::caller::call_error::CallerCallError;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::values::{read, read_opt};

/// The rows of a held command: one entry for each run that the call creates.
fn run_entries(items: &[PreparedTaskSend]) -> Vec<DeferredRunEntry> {
    items
        .iter()
        .map(|item| DeferredRunEntry::in_class(item.task_run_id, item.retention_class_id))
        .collect()
}

/// The definition of the runs of a task call: the task of its first item.
/// Every item of a send, a batch or a rerun is a run of one task.
fn task_definition(items: &[PreparedTaskSend]) -> RunDefinition {
    let Some(first) = items.first() else {
        panic!("a task call holds no item: the callers check the batch size first")
    };
    RunDefinition::Task {
        task_name: first.task_name.clone(),
    }
}

/// A record of a call written on the horsies database.
fn same_database_record(
    app_database: AppDatabaseName,
    storage: DeferredCallStorage,
    kind: CallerCommandKind,
    command_id: Uuid,
    items: &[PreparedTaskSend],
    caller_transaction: Option<CallerTransactionId>,
) -> DeferredCallRecord {
    let keying = Keying::of_any(items.iter().map(|item| Keying::of_once(&item.once)));
    DeferredCallRecord {
        app_database,
        storage,
        verb: DeferredVerb::of(kind, keying),
        command_id,
        caller_transaction,
        run_entries: run_entries(items),
        definition: task_definition(items),
    }
}

/// Holds the command `command_id` of `kind` with `payload` in
/// `horsies_caller_commands` on the caller's transaction: checks the sizes and
/// the clock skew of `items`, finds and admits their period ranges, inserts
/// the queued command and owes the relay notice. Returns the id of the
/// caller's transaction.
///
/// Errors: [`OutboxError::InvalidCommandId`], [`OutboxError::Send`] for an
/// item that fails a check or a range that is not open,
/// [`OutboxError::CallerStatement`] for a statement that failed.
async fn hold_command<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    command_id: Uuid,
    kind: CallerCommandKind,
    items: &[PreparedTaskSend],
    payload: Vec<u8>,
    mode: SendMode,
) -> Result<CallerTransactionId, CallerCallError> {
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id }.into());
    }
    let (db_now, limit) = read_clock(run).await?;
    check_sizes_and_skew(items, mode, db_now, stored_limit_of(limit)?)?;
    let class_kinds = load_class_kinds(run, items).await?;
    let requests = period_requests(items, &class_kinds)?;
    let (item_range_ids, ranges) = resolve_period_ranges(run, items, requests).await?;
    let sorted: Vec<i32> = ranges.into_iter().collect();
    let statement = held_caller_command_statement(command_id, kind, payload, &sorted)?;
    let row = run.one(&statement).await?;
    let inserted: Option<Uuid> = read_opt(&row, &statement, "command_id")?;
    if inserted.is_some() {
        let xid: i64 = read(&row, &statement, "caller_transaction")?;
        return Ok(CallerTransactionId::from_i64(xid));
    }
    let not_open: Option<String> = read_opt(&row, &statement, "not_open_ranges")?;
    let not_open_set = not_open
        .as_deref()
        .unwrap_or("")
        .split(',')
        .filter_map(|part| part.trim().parse::<i32>().ok())
        .collect();
    Err(crate::core::history::enqueue::resolve::range_not_open(
        items,
        &item_range_ids,
        &not_open_set,
    )
    .into())
}

/// Inserts the call into the outbox of the separate app database on the
/// caller's transaction there, under the shared call lock.
async fn insert_into_outbox<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    outbox: &AppOutbox,
    command_id: Uuid,
    kind: CallerCommandKind,
    payload: Vec<u8>,
) -> Result<(), CallerCallError> {
    let statement = app_outbox_insert_statement(outbox, command_id, kind, payload)?;
    let _row = run.one(&statement).await?;
    Ok(())
}

/// A single task send on the caller's transaction on the horsies database.
///
/// Unkeyed: written inline. Keyed: held. The route priorities of the send
/// were written in autocommit before the caller's transaction. The outcome
/// comes with what the caller's transaction owes at its commit: the
/// doorbells of an inline send, or the relay notice of a held one.
pub(crate) async fn send_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    item: &PreparedTaskSend,
    mode: SendMode,
) -> Result<CallerCommit<CallerSendOutcome>, CallerCallError> {
    send_in_caller_with_origin(run, app_database, item, mode, HeldCallOrigin::Caller).await
}

/// A task send on the caller's transaction with its held-call origin.
pub(crate) async fn send_in_caller_with_origin<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    item: &PreparedTaskSend,
    mode: SendMode,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<CallerSendOutcome>, CallerCallError> {
    let items = std::slice::from_ref(item);
    if item.once.is_none() {
        let applied = apply_send_in_caller(run, items, None, mode, origin).await?;
        return written_send(applied, app_database, CallerCommandKind::TaskSend, item);
    }
    let payload = encode_task_send_command_payload(item, origin)?;
    let xid = hold_command(
        run,
        item.task_run_id,
        CallerCommandKind::TaskSend,
        items,
        payload,
        mode,
    )
    .await?;
    Ok(held_outcome(
        CallerSendOutcome::Deferred {
            call: same_database_record(
                app_database,
                DeferredCallStorage::SameDbHeld,
                CallerCommandKind::TaskSend,
                item.task_run_id,
                items,
                Some(xid),
            ),
            caller_transaction_xid: xid.as_i64(),
        },
        xid,
    ))
}

/// The outcome of a held call, whose transaction `xid` owes the relay
/// notice of the held command.
fn held_outcome<A>(outcome: A, xid: CallerTransactionId) -> CallerCommit<A> {
    CallerCommit::new(outcome, OwedAtCommit::Notices(xid))
}

/// The outcome of a send that was written inline, with the doorbells that its
/// caller's transaction owes.
fn written_send(
    applied: CallerCommit<crate::broker::enqueue_task::AppliedSendBatch>,
    app_database: AppDatabaseName,
    kind: CallerCommandKind,
    item: &PreparedTaskSend,
) -> Result<CallerCommit<CallerSendOutcome>, CallerCallError> {
    let (applied, owed) = applied.into_parts();
    let outcome = applied.answer.items.into_iter().next().ok_or_else(|| {
        CallerCallError::from(OutboxError::MalformedPayload {
            reason: "an inline send gave no outcome",
        })
    })?;
    Ok(CallerCommit::new(
        CallerSendOutcome::Written {
            outcome,
            call: same_database_record(
                app_database,
                DeferredCallStorage::SameDbInline,
                kind,
                item.task_run_id,
                std::slice::from_ref(item),
                None,
            ),
            notice_routes: applied.notice_routes,
        },
        owed,
    ))
}

/// A task send batch on the caller's transaction on the horsies database.
///
/// All unkeyed: written inline. Any keyed: the whole batch is held as one
/// command (`kind = 7`).
pub(crate) async fn send_batch_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    batch: &PreparedTaskSendBatch,
    explicit_command_id: Option<Uuid>,
    mode: SendMode,
) -> Result<CallerCommit<CallerBatchOutcome>, CallerCallError> {
    send_batch_in_caller_with_origin(
        run,
        app_database,
        batch,
        explicit_command_id,
        mode,
        HeldCallOrigin::Caller,
    )
    .await
}

/// A task send batch on the caller's transaction with its held-call origin.
pub(crate) async fn send_batch_in_caller_with_origin<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    batch: &PreparedTaskSendBatch,
    explicit_command_id: Option<Uuid>,
    mode: SendMode,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<CallerBatchOutcome>, CallerCallError> {
    check_batch_size(&batch.items)?;
    let command_id = explicit_command_id.unwrap_or(batch.items[0].task_run_id);
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id }.into());
    }
    if batch.items.iter().all(|item| item.once.is_none()) {
        let applied = apply_send_in_caller(run, &batch.items, None, mode, origin).await?;
        return Ok(applied.map(|applied| CallerBatchOutcome::Written {
            answer: applied.answer,
            call: same_database_record(
                app_database,
                DeferredCallStorage::SameDbInline,
                CallerCommandKind::TaskSendBatch,
                command_id,
                &batch.items,
                None,
            ),
            notice_routes: applied.notice_routes,
        }));
    }
    let payload = encode_task_send_batch_command_payload(batch, origin)?;
    let xid = hold_command(
        run,
        command_id,
        CallerCommandKind::TaskSendBatch,
        &batch.items,
        payload,
        mode,
    )
    .await?;
    Ok(held_outcome(
        CallerBatchOutcome::Deferred {
            call: same_database_record(
                app_database,
                DeferredCallStorage::SameDbHeld,
                CallerCommandKind::TaskSendBatch,
                command_id,
                &batch.items,
                Some(xid),
            ),
            caller_transaction_xid: xid.as_i64(),
        },
        xid,
    ))
}

/// The refusal of an empty batch or a batch above the item maximum.
fn check_batch_size(items: &[PreparedTaskSend]) -> Result<(), CallerCallError> {
    if items.is_empty() {
        return Err(SendValidationError::BatchEmpty.into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }
    Ok(())
}

/// A prepared task rerun on the caller's transaction on the horsies database.
///
/// Unkeyed: written inline with its lineage. Keyed: held (`kind = 4`).
pub(crate) async fn rerun_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    command_id: Uuid,
    rerun: &TaskRerunCommandPayload,
    mode: SendMode,
) -> Result<CallerCommit<CallerSendOutcome>, CallerCallError> {
    rerun_in_caller_with_origin(
        run,
        app_database,
        command_id,
        rerun,
        mode,
        HeldCallOrigin::Caller,
    )
    .await
}

/// A task rerun on the caller's transaction with its held-call origin.
pub(crate) async fn rerun_in_caller_with_origin<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    command_id: Uuid,
    rerun: &TaskRerunCommandPayload,
    mode: SendMode,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<CallerSendOutcome>, CallerCallError> {
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id }.into());
    }
    let items = std::slice::from_ref(&rerun.send);
    if rerun.send.once.is_none() {
        let lineage = RerunLineage {
            rerun_of_task_run_id: rerun.source_task_run_id,
            rerun_root_task_run_id: rerun.rerun_root_task_run_id,
        };
        let applied = apply_send_in_caller(run, items, Some(lineage), mode, origin).await?;
        return written_send(
            applied,
            app_database,
            CallerCommandKind::TaskRerun,
            &rerun.send,
        );
    }
    let payload = encode_task_rerun_command_payload(rerun, origin)?;
    let xid = hold_command(
        run,
        command_id,
        CallerCommandKind::TaskRerun,
        items,
        payload,
        mode,
    )
    .await?;
    Ok(held_outcome(
        CallerSendOutcome::Deferred {
            call: same_database_record(
                app_database,
                DeferredCallStorage::SameDbHeld,
                CallerCommandKind::TaskRerun,
                command_id,
                items,
                Some(xid),
            ),
            caller_transaction_xid: xid.as_i64(),
        },
        xid,
    ))
}

/// A record of a call deferred into the outbox of the separate app database.
fn outbox_record(
    outbox: &AppOutbox,
    kind: CallerCommandKind,
    command_id: Uuid,
    items: &[PreparedTaskSend],
) -> DeferredCallRecord {
    same_database_record(
        outbox.database().clone(),
        DeferredCallStorage::SeparateAppOutbox,
        kind,
        command_id,
        items,
        None,
    )
}

/// Defers a task send into the outbox of a separate app database.
pub(crate) async fn outbox_send<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    outbox: &AppOutbox,
    item: &PreparedTaskSend,
) -> Result<DeferredCallRecord, CallerCallError> {
    if !is_client_uuid7(item.task_run_id) {
        return Err(OutboxError::InvalidCommandId {
            command_id: item.task_run_id,
        }
        .into());
    }
    let payload = encode_task_send_command_payload(item, HeldCallOrigin::Caller)?;
    insert_into_outbox(
        run,
        outbox,
        item.task_run_id,
        CallerCommandKind::TaskSend,
        payload,
    )
    .await?;
    Ok(outbox_record(
        outbox,
        CallerCommandKind::TaskSend,
        item.task_run_id,
        std::slice::from_ref(item),
    ))
}

/// Defers a task send batch into the outbox of a separate app database.
pub(crate) async fn outbox_send_batch<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    outbox: &AppOutbox,
    batch: &PreparedTaskSendBatch,
    explicit_command_id: Option<Uuid>,
) -> Result<DeferredCallRecord, CallerCallError> {
    check_batch_size(&batch.items)?;
    let command_id = explicit_command_id.unwrap_or(batch.items[0].task_run_id);
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id }.into());
    }
    let payload = encode_task_send_batch_command_payload(batch, HeldCallOrigin::Caller)?;
    insert_into_outbox(
        run,
        outbox,
        command_id,
        CallerCommandKind::TaskSendBatch,
        payload,
    )
    .await?;
    Ok(outbox_record(
        outbox,
        CallerCommandKind::TaskSendBatch,
        command_id,
        &batch.items,
    ))
}

/// Defers a prepared task rerun into the outbox of a separate app database.
pub(crate) async fn outbox_rerun<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    outbox: &AppOutbox,
    command_id: Uuid,
    rerun: &TaskRerunCommandPayload,
) -> Result<DeferredCallRecord, CallerCallError> {
    outbox_rerun_with_origin(run, outbox, command_id, rerun, HeldCallOrigin::Caller).await
}

/// A prepared task rerun queued in the outbox of a separate app database
/// with the held-call origin of its caller.
pub(crate) async fn outbox_rerun_with_origin<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    outbox: &AppOutbox,
    command_id: Uuid,
    rerun: &TaskRerunCommandPayload,
    origin: HeldCallOrigin,
) -> Result<DeferredCallRecord, CallerCallError> {
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id }.into());
    }
    let payload = encode_task_rerun_command_payload(rerun, origin)?;
    insert_into_outbox(
        run,
        outbox,
        command_id,
        CallerCommandKind::TaskRerun,
        payload,
    )
    .await?;
    Ok(outbox_record(
        outbox,
        CallerCommandKind::TaskRerun,
        command_id,
        std::slice::from_ref(&rerun.send),
    ))
}
