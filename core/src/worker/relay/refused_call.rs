//! The feed event of a held call that its apply refused, in the statement that
//! stores the refusal with the command row.
//!
//! One statement writes the answer and the event, so both commit or neither
//! does: a try that ends without a commit writes no event, and a command that
//! has its answer is not applied again, so a call has one event.
//!
//! The row of the command loses its payload with the answer. The names of the
//! call are read from the payload here, only for a refused call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{payload_form_of, KnownPayload, PayloadForm};
use perennial_core_db::db::{ParameterType, TypedStatement};
use perennial_core_store::broker::outbox::call_names::{
    decode_outbox_signal_or_start, decode_outbox_start, decode_outbox_start_batch,
    decode_outbox_task_rerun, decode_outbox_task_send, decode_outbox_task_send_batch,
    decode_outbox_workflow_rerun, OutboxStartItem,
};
use perennial_core_store::broker::outbox::{
    decode_caller_command_payload, decode_held_signal_payload, decode_held_workflow_payload,
    decode_outbox_signal_payload, decode_workflow_rerun_payload, CallRefusedAtApply,
    CallerCommandKind, DecodedCallerCommand, HeldSignalCommand, HeldSignalKind, HeldWorkflowKind,
};
use perennial_core_store::feed::held_call_refused::{
    code_text_of, definition_name_bytes, DEFINITION_NOT_NAMED, DEFINITION_NOT_READABLE,
    DEFINITION_NOT_REGISTERED, DEFINITION_WORKFLOW_NAME, NO_ITEM,
};
use perennial_core_store::workflow_engine::expected_run::RefDefinition;
use perennial_core_store::workflow_engine::start::PreparedWorkflowStart;

/// Moves the command row `$1` to state 2 with the refusal (`$2` answer code,
/// `$3` answer detail) and writes its feed event of kind 11.
///
/// `$4` is the run of the call, `$5` the refusal tag and `$6` the refused item
/// of a batch. The definition is the registry row of the task name `$7`, or of
/// the version `$9` of the workflow `$8`; with no such row it is `$10`. `$11` is
/// the text of the code.
pub(super) static REFUSE_CALLER_COMMAND: TypedStatement = TypedStatement::new(
    "relay_refuse_caller_command",
    "WITH refused AS ( \
         UPDATE perennial.perennial_caller_commands \
         SET state = 2::smallint, \
             applied_at = perennial.perennial_now(), \
             answer = $2, \
             answer_detail = $3, \
             payload = NULL \
         WHERE command_id = $1 \
         RETURNING command_id, kind, applied_at \
     ) \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('perennial.perennial_feed_pending_seq'), \
         1::smallint, \
         perennial.perennial_feed_event( \
             11::smallint, \
             r.command_id, \
             $4, \
             r.kind, \
             $5, \
             $6, \
             r.applied_at, \
             coalesce( \
                 (SELECT '\\x01'::bytea || int4send(t.task_name_id) \
                  FROM perennial.perennial_task_names t \
                  WHERE t.name = $7), \
                 (SELECT '\\x02'::bytea || int4send(v.workflow_version_id) \
                  FROM perennial.perennial_workflows w \
                  JOIN perennial.perennial_workflow_versions v ON v.workflow_id = w.workflow_id \
                  WHERE w.name = $8 AND v.version = $9), \
                 $10 \
             ) || convert_to($11, 'UTF8'), \
             NULL::text \
         ) \
     FROM refused r",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
    ],
);

/// The definition that the payload of a call names.
#[derive(Debug, Clone, PartialEq, Eq)]
enum NamedDefinition {
    Task {
        name: String,
    },
    WorkflowVersion {
        name: String,
        version: i16,
    },
    /// A signal names the workflow of its run ref, without the version.
    WorkflowOfAnyVersion {
        name: String,
    },
    /// A run ref made from an id names no definition.
    NotNamed,
}

/// What the payload of a call says.
struct ReadCall {
    definition: NamedDefinition,
    /// The receiving run of a signal. Every other call makes the run of its
    /// command id, or is a batch.
    receiving_run: Option<Uuid>,
}

fn of_definition(definition: NamedDefinition) -> ReadCall {
    ReadCall {
        definition,
        receiving_run: None,
    }
}

fn of_task(name: String) -> ReadCall {
    of_definition(NamedDefinition::Task { name })
}

fn of_start(start: PreparedWorkflowStart) -> ReadCall {
    let name = start.workflow_name;
    of_definition(match start.version {
        Some(version) => NamedDefinition::WorkflowVersion { name, version },
        None => NamedDefinition::WorkflowOfAnyVersion { name },
    })
}

fn of_outbox_start(start: OutboxStartItem) -> ReadCall {
    of_definition(NamedDefinition::WorkflowVersion {
        name: start.workflow_name,
        version: start.version,
    })
}

fn of_signal(command: HeldSignalCommand) -> ReadCall {
    match command {
        HeldSignalCommand::Signal {
            target, expected, ..
        } => ReadCall {
            definition: match expected.definition {
                RefDefinition::Named(name) => NamedDefinition::WorkflowOfAnyVersion { name },
                RefDefinition::NotKnown => NamedDefinition::NotNamed,
            },
            receiving_run: Some(target.workflow_run_id),
        },
        HeldSignalCommand::SignalOrStart { start, .. } => of_start(*start),
    }
}

/// The call of an outbox row, which holds names. `None`: it does not read. Pure.
fn read_names(kind: CallerCommandKind, payload: &[u8]) -> Option<ReadCall> {
    match kind {
        CallerCommandKind::TaskSend => decode_outbox_task_send(payload)
            .ok()
            .map(|item| of_task(item.task_name)),
        CallerCommandKind::TaskSendBatch => decode_outbox_task_send_batch(payload)
            .ok()?
            .into_iter()
            .next()
            .map(|item| of_task(item.task_name)),
        CallerCommandKind::TaskRerun => {
            decode_outbox_task_rerun(payload)
                .ok()
                .map(|rerun| match rerun.source_task_name {
                    Some(name) => of_task(name),
                    None => of_definition(NamedDefinition::NotNamed),
                })
        }
        CallerCommandKind::WorkflowStart => decode_outbox_start(payload).ok().map(of_outbox_start),
        CallerCommandKind::WorkflowStartBatch => decode_outbox_start_batch(payload)
            .ok()?
            .into_iter()
            .next()
            .map(of_outbox_start),
        CallerCommandKind::WorkflowRerun => {
            decode_outbox_workflow_rerun(payload).ok().map(|rerun| {
                of_definition(match rerun.target {
                    Some((name, version)) => NamedDefinition::WorkflowVersion { name, version },
                    None => NamedDefinition::NotNamed,
                })
            })
        }
        CallerCommandKind::Signal => decode_outbox_signal_payload(payload)
            .ok()
            .map(|(command, _)| of_signal(command)),
        CallerCommandKind::SignalOrStart => decode_outbox_signal_or_start(payload)
            .ok()
            .map(|call| of_outbox_start(call.start)),
    }
}

/// The call of a held row of the Perennial database. `None`: it does not read.
/// Pure.
fn read_prepared(kind: CallerCommandKind, payload: &[u8]) -> Option<ReadCall> {
    let first_start = |workflow_kind| {
        let (mut command, _) = decode_held_workflow_payload(workflow_kind, payload).ok()?;
        command.items_mut().first().cloned().map(of_start)
    };
    let signal = |signal_kind| {
        decode_held_signal_payload(signal_kind, payload)
            .ok()
            .map(|(command, _)| of_signal(command))
    };
    match kind {
        CallerCommandKind::TaskSend
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::TaskSendBatch => {
            let (command, _) = decode_caller_command_payload(kind, payload).ok()?;
            match command {
                DecodedCallerCommand::TaskSend(item) => Some(of_task(item.task_name)),
                DecodedCallerCommand::TaskRerun(rerun) => Some(of_task(rerun.send.task_name)),
                DecodedCallerCommand::TaskSendBatch(batch) => batch
                    .items
                    .into_iter()
                    .next()
                    .map(|item| of_task(item.task_name)),
            }
        }
        CallerCommandKind::WorkflowStart => first_start(HeldWorkflowKind::Start),
        CallerCommandKind::WorkflowStartBatch => first_start(HeldWorkflowKind::StartBatch),
        CallerCommandKind::WorkflowRerun => decode_workflow_rerun_payload(payload)
            .ok()
            .map(|(command, _)| of_start(command.start)),
        CallerCommandKind::Signal => signal(HeldSignalKind::Signal),
        CallerCommandKind::SignalOrStart => signal(HeldSignalKind::SignalOrStart),
    }
}

fn read_call(kind: CallerCommandKind, payload: &[u8]) -> Option<ReadCall> {
    match payload_form_of(payload) {
        PayloadForm::Known(KnownPayload::Names) => read_names(kind, payload),
        PayloadForm::Known(KnownPayload::Prepared) => read_prepared(kind, payload),
        PayloadForm::OfNewerVersion { .. } | PayloadForm::Malformed => None,
    }
}

/// The parameters of [`REFUSE_CALLER_COMMAND`] beyond the answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RefusedCallEvent {
    /// The run that the call would have made, or the receiving run of a signal.
    /// `None`: a batch, or a signal that does not read.
    pub(super) run: Option<Uuid>,
    pub(super) refusal_tag: i16,
    /// The refused item of a batch from 0, or [`NO_ITEM`].
    pub(super) item: i64,
    pub(super) task_name: Option<String>,
    pub(super) workflow_name: Option<String>,
    pub(super) workflow_version: Option<i16>,
    /// The definition when no registry row has the names above.
    pub(super) definition_without_row: Vec<u8>,
    pub(super) code_text: &'static str,
}

/// The run of the call `command_id`. Pure.
fn run_of(kind: CallerCommandKind, command_id: Uuid, read: Option<&ReadCall>) -> Option<Uuid> {
    match kind {
        CallerCommandKind::TaskSend
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::WorkflowStart
        | CallerCommandKind::WorkflowRerun
        | CallerCommandKind::SignalOrStart => Some(command_id),
        CallerCommandKind::Signal => read.and_then(|call| call.receiving_run),
        CallerCommandKind::TaskSendBatch | CallerCommandKind::WorkflowStartBatch => None,
    }
}

/// The refused item of `refusal` in a call of `kind`. Pure.
fn item_of(kind: CallerCommandKind, refusal: &CallRefusedAtApply) -> i64 {
    match kind {
        CallerCommandKind::TaskSendBatch | CallerCommandKind::WorkflowStartBatch => {
            refusal.item_index().map_or(NO_ITEM, i64::from)
        }
        CallerCommandKind::TaskSend
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::WorkflowStart
        | CallerCommandKind::WorkflowRerun
        | CallerCommandKind::Signal
        | CallerCommandKind::SignalOrStart => NO_ITEM,
    }
}

/// The event of the call `command_id` of `kind`, which `refusal` ended. Pure.
pub(super) fn refused_call_event(
    command_id: Uuid,
    kind: CallerCommandKind,
    payload: Option<&[u8]>,
    refusal: &CallRefusedAtApply,
) -> RefusedCallEvent {
    let read = payload.and_then(|payload| read_call(kind, payload));
    let run = run_of(kind, command_id, read.as_ref());
    let (task_name, workflow_name, workflow_version, definition_without_row) =
        match read.map(|call| call.definition) {
            None => (None, None, None, vec![DEFINITION_NOT_READABLE]),
            Some(NamedDefinition::NotNamed) => (None, None, None, vec![DEFINITION_NOT_NAMED]),
            Some(NamedDefinition::Task { name }) => {
                let absent = definition_name_bytes(DEFINITION_NOT_REGISTERED, &name);
                (Some(name), None, None, absent)
            }
            Some(NamedDefinition::WorkflowVersion { name, version }) => {
                let absent = definition_name_bytes(DEFINITION_NOT_REGISTERED, &name);
                (None, Some(name), Some(version), absent)
            }
            Some(NamedDefinition::WorkflowOfAnyVersion { name }) => (
                None,
                None,
                None,
                definition_name_bytes(DEFINITION_WORKFLOW_NAME, &name),
            ),
        };
    RefusedCallEvent {
        run,
        refusal_tag: i16::from(refusal.stored_tag()),
        item: item_of(kind, refusal),
        task_name,
        workflow_name,
        workflow_version,
        definition_without_row,
        code_text: code_text_of(refusal),
    }
}
