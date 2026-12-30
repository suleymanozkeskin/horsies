//! Test helpers: the outbox rows of task sends and workflow starts, in the
//! names form that the calls build ([`OutboxRow`]).
//!
//! A test makes a row from the prepared call that it already has and the
//! retention that the row names (an outbox row names its retention; the relay
//! resolves the class). The `_in_tx` helpers write the row on the core's own
//! transaction on a separate app database and leave the commit to the test.
//! No helper writes a prepared call into an outbox: an outbox row has no
//! prepared form.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::caller_transaction::runner::CallerRun;
use crate::broker::core_rows::StatementLog;
use crate::broker::outbox::call_names::{
    encode_outbox_start, encode_outbox_start_batch, encode_outbox_task_send,
    encode_outbox_task_send_batch, unclassed_entries, unclassed_entry, OutboxOnce, OutboxRetention,
    OutboxRow, OutboxStartItem, OutboxTaskItem,
};
use crate::broker::outbox::{
    batch_keying, test_definition_of, AppOutbox, CallerCommandKind, DeferredCallRecord,
    DeferredVerb, HeldWriteError, Keying, OutboxError, RunDefinition,
};
use crate::history::enqueue::{PreparedTaskSend, PreparedTaskSendBatch};
use crate::history::rerun::caller::OwnTransaction;
use crate::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartValidationError,
};
use crate::workflow_engine::start_statement::StartWorkflowError;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::core::keys::PreparedOnceKey;

/// The retention that the 14-day classes of the task and workflow test
/// fixtures (`period_14d_class`, the workflow class of `GraphTestHarness`)
/// register: a test row that names it resolves to those classes.
pub(crate) const FIXTURE_RETENTION: OutboxRetention = OutboxRetention::Days(14);

fn outbox_once_of(once: &PreparedOnceKey) -> OutboxOnce {
    OutboxOnce {
        key_digest: Some(once.key_digest),
        encoded_text: once.encoded_key_text.clone(),
        keep_micros: once.keep_micros,
    }
}

/// The names-form item of the prepared send `item`, with the retention
/// `retention`. The priority is the explicit priority of `item`. Pure.
fn outbox_task_item_of(item: &PreparedTaskSend, retention: OutboxRetention) -> OutboxTaskItem {
    OutboxTaskItem {
        task_run_id: item.task_run_id,
        task_name: item.task_name.clone(),
        queue_override: item.queue_override.clone(),
        priority: Some(item.priority),
        retention,
        encoded_input: item.encoded_input.clone(),
        sent_at: item.sent_at,
        due: item.due,
        deadline: item.deadline,
        once: item.once.as_ref().map(outbox_once_of),
        declared_run_limit: item.declared_run_limit.clone(),
        trace: item.trace.clone(),
    }
}

/// The names-form item of the prepared start `start`, with the retention
/// `retention`. Pure.
///
/// # Panics
///
/// When `start` names no version: a test start names one.
pub(crate) fn outbox_start_item_of(
    start: &PreparedWorkflowStart,
    retention: OutboxRetention,
) -> OutboxStartItem {
    OutboxStartItem {
        workflow_run_id: start.workflow_run_id,
        workflow_name: start.workflow_name.clone(),
        version: start.version.expect("a test start names its version"),
        priority_override: start.priority_override,
        retention,
        encoded_input: start.encoded_input.clone(),
        started_at: start.started_at,
        due: start.due,
        deadline: start.deadline,
        once: start.once.as_ref().map(outbox_once_of),
        declared_run_limit: start.declared_run_limit.clone(),
        trace: start.trace.clone(),
    }
}

fn task_definition_of(items: &[PreparedTaskSend]) -> RunDefinition {
    let first = items.first().expect("a test send names an item");
    RunDefinition::Task {
        task_name: first.task_name.clone(),
    }
}

/// The outbox row of the task send `item` (kind 3) on `outbox`. Pure.
pub(crate) fn outbox_send_row(
    outbox: &AppOutbox,
    item: &PreparedTaskSend,
    retention: OutboxRetention,
) -> Result<OutboxRow, OutboxError> {
    let payload = encode_outbox_task_send(&outbox_task_item_of(item, retention))?;
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id: item.task_run_id,
        verb: DeferredVerb::of(CallerCommandKind::TaskSend, Keying::of_once(&item.once)),
        payload,
        definition: task_definition_of(std::slice::from_ref(item)),
        run_entries: unclassed_entry(item.task_run_id),
    })
}

/// The outbox row of the task send batch `batch` (kind 7) on `outbox`. The
/// command id is `explicit_command_id`, else the run id of the first item.
/// Pure.
pub(crate) fn outbox_send_batch_row(
    outbox: &AppOutbox,
    batch: &PreparedTaskSendBatch,
    explicit_command_id: Option<Uuid>,
    retention: OutboxRetention,
) -> Result<OutboxRow, OutboxError> {
    let items: Vec<OutboxTaskItem> = batch
        .items
        .iter()
        .map(|item| outbox_task_item_of(item, retention))
        .collect();
    let payload = encode_outbox_task_send_batch(&items)?;
    let run_ids: Vec<Uuid> = batch.items.iter().map(|item| item.task_run_id).collect();
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id: explicit_command_id.unwrap_or(batch.items[0].task_run_id),
        verb: DeferredVerb::of(
            CallerCommandKind::TaskSendBatch,
            Keying::of_any(batch.items.iter().map(|item| Keying::of_once(&item.once))),
        ),
        payload,
        definition: task_definition_of(&batch.items),
        run_entries: unclassed_entries(&run_ids),
    })
}

/// The outbox row of the workflow start `item` (kind 1) on `outbox`. Pure.
pub(crate) fn outbox_start_row(
    outbox: &AppOutbox,
    item: &PreparedWorkflowStart,
    retention: OutboxRetention,
) -> Result<OutboxRow, OutboxError> {
    let payload = encode_outbox_start(&outbox_start_item_of(item, retention))?;
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id: item.workflow_run_id,
        verb: DeferredVerb::of(
            CallerCommandKind::WorkflowStart,
            Keying::of_once(&item.once),
        ),
        payload,
        definition: test_definition_of(std::slice::from_ref(item)),
        run_entries: unclassed_entry(item.workflow_run_id),
    })
}

/// The outbox row of the workflow start batch `batch` (kind 6) on `outbox`.
/// The command id is `explicit_command_id`, else the run id of the first
/// item. Pure.
pub(crate) fn outbox_start_batch_row(
    outbox: &AppOutbox,
    batch: &PreparedWorkflowStartBatch,
    explicit_command_id: Option<Uuid>,
    retention: OutboxRetention,
) -> Result<OutboxRow, OutboxError> {
    let first = batch.items.first().map(|item| item.workflow_run_id);
    let Some(command_id) = explicit_command_id.or(first) else {
        return Err(
            StartWorkflowError::Validation(WorkflowStartValidationError::BatchEmpty).into(),
        );
    };
    let items: Vec<OutboxStartItem> = batch
        .items
        .iter()
        .map(|item| outbox_start_item_of(item, retention))
        .collect();
    let payload = encode_outbox_start_batch(&items)?;
    let run_ids: Vec<Uuid> = batch
        .items
        .iter()
        .map(|item| item.workflow_run_id)
        .collect();
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id,
        verb: DeferredVerb::of(
            CallerCommandKind::WorkflowStartBatch,
            batch_keying(&batch.items),
        ),
        payload,
        definition: test_definition_of(&batch.items),
        run_entries: unclassed_entries(&run_ids),
    })
}

/// The [`OutboxError`] of a failed write of an outbox row: a statement that
/// failed is a corrupt record with the statement's text.
fn outbox_error_of(error: HeldWriteError) -> OutboxError {
    match error {
        HeldWriteError::Start(error) => OutboxError::Start(error),
        HeldWriteError::Command(error) => error,
        HeldWriteError::Statement(error) => OutboxError::CorruptCommandRecord {
            reason: error.to_string(),
        },
    }
}

/// Writes `row` in the open transaction `app_tx` on a separate app database,
/// under the shared call lock, through the core's own transaction.
async fn write_in_tx(
    app_tx: &mut Transaction<'_>,
    deadline: WorkDeadline,
    row: OutboxRow,
) -> Result<DeferredCallRecord, OutboxError> {
    let mut own = OwnTransaction::new(app_tx, deadline);
    let mut run = CallerRun::new(&mut own);
    row.write(&mut run).await.map_err(outbox_error_of)
}

/// One task send into the outbox of a separate app database, in the open
/// transaction `app_tx` there.
pub(crate) async fn outbox_send_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    item: &PreparedTaskSend,
    retention: OutboxRetention,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    write_in_tx(app_tx, deadline, outbox_send_row(outbox, item, retention)?).await
}

/// One task send batch into the outbox of a separate app database.
pub(crate) async fn outbox_send_batch_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    batch: &PreparedTaskSendBatch,
    explicit_command_id: Option<Uuid>,
    retention: OutboxRetention,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let row = outbox_send_batch_row(outbox, batch, explicit_command_id, retention)?;
    write_in_tx(app_tx, deadline, row).await
}

/// One workflow start into the outbox of a separate app database; its
/// command id is the new run's id.
pub(crate) async fn outbox_start_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    item: &PreparedWorkflowStart,
    retention: OutboxRetention,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    write_in_tx(app_tx, deadline, outbox_start_row(outbox, item, retention)?).await
}

/// One workflow start batch into the outbox of a separate app database (the
/// relay applies it all or none).
pub(crate) async fn outbox_start_batch_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    batch: &PreparedWorkflowStartBatch,
    explicit_command_id: Option<Uuid>,
    retention: OutboxRetention,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let row = outbox_start_batch_row(outbox, batch, explicit_command_id, retention)?;
    write_in_tx(app_tx, deadline, row).await
}

/// One writer per form of every task send and workflow start row, each tied to
/// the decoder of its form: the held form (a row on the Perennial database) and
/// the names form (an outbox row on a separate app database).
#[cfg(test)]
mod form_tests {
    use super::*;
    use crate::broker::outbox::call_names::{
        decode_outbox_start, decode_outbox_start_batch, decode_outbox_task_send,
        decode_outbox_task_send_batch,
    };
    use crate::broker::outbox::{
        decode_caller_command_payload, decode_held_workflow_payload, encode_start_batch_payload,
        encode_start_payload, encode_task_send_batch_command_payload,
        encode_task_send_command_payload, DecodedCallerCommand, HeldCallOrigin,
        HeldWorkflowCommand, HeldWorkflowKind,
    };
    use crate::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
    };
    use crate::workflow_engine::start::{
        prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
        WorkflowStartBatch, WorkflowStartItem,
    };
    use perennial_core_model::core::config::app_databases::AppDatabaseName;

    /// The two forms of a row, by where it is written.
    #[derive(Debug, Clone, Copy)]
    enum Form {
        /// A held row on the Perennial database.
        Held,
        /// An outbox row on a separate app database.
        Outbox,
    }

    /// The calls that write a row of either form.
    #[derive(Debug, Clone, Copy)]
    enum Call {
        TaskSend,
        TaskSendBatch,
        Start,
        StartBatch,
    }

    const FORMS: [Form; 2] = [Form::Held, Form::Outbox];
    const CALLS: [Call; 4] = [
        Call::TaskSend,
        Call::TaskSendBatch,
        Call::Start,
        Call::StartBatch,
    ];

    /// The prepared calls of the table: two items for each batch.
    struct Prepared {
        send: PreparedTaskSend,
        send_batch: PreparedTaskSendBatch,
        start: PreparedWorkflowStart,
        start_batch: PreparedWorkflowStartBatch,
    }

    fn prepared() -> Prepared {
        let task = |input: &[u8]| TaskSendItem::new("form.task", 3, input.to_vec());
        let workflow = |input: &[u8]| WorkflowStartItem::new("form.wf", Some(1), 3, input.to_vec());
        let config = PrepareSendConfig::default();
        let start_config = PrepareWorkflowStartConfig::default();
        Prepared {
            send: prepare_task_send(&task(b"{\"a\":1}"), &config).expect("a send"),
            send_batch: prepare_task_send_batch(
                &TaskSendBatch::new(vec![task(b"{\"b\":1}"), task(b"{\"b\":2}")]),
                &config,
            )
            .expect("a send batch"),
            start: prepare_workflow_start(&workflow(b"{\"c\":1}"), &start_config).expect("a start"),
            start_batch: prepare_workflow_start_batch(
                &WorkflowStartBatch::new(vec![workflow(b"{\"d\":1}"), workflow(b"{\"d\":2}")]),
                &start_config,
            )
            .expect("a start batch"),
        }
    }

    fn outbox() -> AppOutbox {
        AppOutbox::in_public_schema_without_notice(
            AppDatabaseName::parse("orders").expect("a database name"),
        )
    }

    /// The bytes that the writer of `form` makes for `call`.
    fn written(form: Form, call: Call, prepared: &Prepared) -> Vec<u8> {
        let retention = FIXTURE_RETENTION;
        let origin = HeldCallOrigin::Caller;
        match (form, call) {
            (Form::Held, Call::TaskSend) => {
                encode_task_send_command_payload(&prepared.send, origin).expect("held send")
            }
            (Form::Held, Call::TaskSendBatch) => {
                encode_task_send_batch_command_payload(&prepared.send_batch, origin)
                    .expect("held send batch")
            }
            (Form::Held, Call::Start) => {
                encode_start_payload(&prepared.start, origin).expect("held start")
            }
            (Form::Held, Call::StartBatch) => {
                encode_start_batch_payload(&prepared.start_batch, origin).expect("held start batch")
            }
            (Form::Outbox, Call::TaskSend) => {
                outbox_send_row(&outbox(), &prepared.send, retention)
                    .expect("outbox send")
                    .payload
            }
            (Form::Outbox, Call::TaskSendBatch) => {
                outbox_send_batch_row(&outbox(), &prepared.send_batch, None, retention)
                    .expect("outbox send batch")
                    .payload
            }
            (Form::Outbox, Call::Start) => {
                outbox_start_row(&outbox(), &prepared.start, retention)
                    .expect("outbox start")
                    .payload
            }
            (Form::Outbox, Call::StartBatch) => {
                outbox_start_batch_row(&outbox(), &prepared.start_batch, None, retention)
                    .expect("outbox start batch")
                    .payload
            }
        }
    }

    /// The run ids that the decoder of `form` reads from `bytes` as `call`;
    /// the refusal of the decoder when `bytes` are not of its form.
    fn read_by(form: Form, call: Call, bytes: &[u8]) -> Result<Vec<Uuid>, OutboxError> {
        match (form, call) {
            (Form::Held, Call::TaskSend) => {
                match decode_caller_command_payload(CallerCommandKind::TaskSend, bytes)?.0 {
                    DecodedCallerCommand::TaskSend(send) => Ok(vec![send.task_run_id]),
                    other @ (DecodedCallerCommand::TaskRerun(_)
                    | DecodedCallerCommand::TaskSendBatch(_)) => {
                        panic!("a held send decoded as {other:?}")
                    }
                }
            }
            (Form::Held, Call::TaskSendBatch) => {
                match decode_caller_command_payload(CallerCommandKind::TaskSendBatch, bytes)?.0 {
                    DecodedCallerCommand::TaskSendBatch(batch) => {
                        Ok(batch.items.iter().map(|item| item.task_run_id).collect())
                    }
                    other @ (DecodedCallerCommand::TaskSend(_)
                    | DecodedCallerCommand::TaskRerun(_)) => {
                        panic!("a held send batch decoded as {other:?}")
                    }
                }
            }
            (Form::Held, Call::Start) => {
                match decode_held_workflow_payload(HeldWorkflowKind::Start, bytes)?.0 {
                    HeldWorkflowCommand::Start(start) => Ok(vec![start.workflow_run_id]),
                    HeldWorkflowCommand::StartBatch(_) => panic!("a held start decoded as a batch"),
                }
            }
            (Form::Held, Call::StartBatch) => {
                match decode_held_workflow_payload(HeldWorkflowKind::StartBatch, bytes)?.0 {
                    HeldWorkflowCommand::StartBatch(batch) => Ok(batch
                        .items
                        .iter()
                        .map(|item| item.workflow_run_id)
                        .collect()),
                    HeldWorkflowCommand::Start(_) => panic!("a held batch decoded as a start"),
                }
            }
            (Form::Outbox, Call::TaskSend) => Ok(vec![decode_outbox_task_send(bytes)?.task_run_id]),
            (Form::Outbox, Call::TaskSendBatch) => Ok(decode_outbox_task_send_batch(bytes)?
                .iter()
                .map(|item| item.task_run_id)
                .collect()),
            (Form::Outbox, Call::Start) => Ok(vec![decode_outbox_start(bytes)?.workflow_run_id]),
            (Form::Outbox, Call::StartBatch) => Ok(decode_outbox_start_batch(bytes)?
                .iter()
                .map(|item| item.workflow_run_id)
                .collect()),
        }
    }

    /// The run ids that `call` creates, in item order.
    fn run_ids(call: Call, prepared: &Prepared) -> Vec<Uuid> {
        match call {
            Call::TaskSend => vec![prepared.send.task_run_id],
            Call::TaskSendBatch => prepared
                .send_batch
                .items
                .iter()
                .map(|item| item.task_run_id)
                .collect(),
            Call::Start => vec![prepared.start.workflow_run_id],
            Call::StartBatch => prepared
                .start_batch
                .items
                .iter()
                .map(|item| item.workflow_run_id)
                .collect(),
        }
    }

    /// Every writer of a task send or workflow start row is read by the
    /// decoder of its form, as the runs it wrote, and refused by the decoder
    /// of the other form.
    #[test]
    fn each_start_and_send_writer_is_read_by_the_decoder_of_its_form_and_refused_by_the_other() {
        let prepared = prepared();
        for call in CALLS {
            for form in FORMS {
                let other = match form {
                    Form::Held => Form::Outbox,
                    Form::Outbox => Form::Held,
                };
                let bytes = written(form, call, &prepared);
                assert_eq!(
                    read_by(form, call, &bytes).ok(),
                    Some(run_ids(call, &prepared)),
                    "{form:?} reads its own {call:?} row as the runs it wrote"
                );
                assert!(
                    read_by(other, call, &bytes).is_err(),
                    "{other:?} refuses a {form:?} {call:?} row"
                );
            }
        }
    }
}
