//! The feed event of a held call that its apply refused (kind 11): the bytes of
//! its definition and of its code, and the decoder of the event.
//!
//! The call committed with the transaction of its caller, so no other fact tells
//! the caller or an operator that nothing came of it. The event has no run row:
//! its subject is the call.
//!
//! The data is the definition of the call, then the text of its code:
//!
//! | first byte | definition | bytes after it |
//! |---|---|---|
//! | 0 | the stored call does not read | none |
//! | 1 | a registered task | its name id i32 |
//! | 2 | a registered workflow version | its id i32 |
//! | 3 | a name that no registry row has | length i16, the name |
//! | 4 | a workflow name with no version (a signal) | length i16, the name |
//! | 5 | the call names no definition (a run ref made from an id) | none |
//!
//! The rest of the data is the code text of a deployment refusal, of a refusal
//! of the call and of a refused signal; it is empty for every other refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::decode::{id32, name_of, subject, DecodeFacts, EventDecodeError};
use super::event::{FeedEvent, HeldCallDefinition, HeldCallRefused};
use super::layouts::{i16_at, i32_at};
use super::packed::PackedEvent;
use crate::broker::outbox::{
    CallRefusedAtApply, CallerCommandKind, SignalRefusedAtApply, REFUSAL_TAG_DEPLOY,
    REFUSAL_TAG_ID_RANGE_CLOSED, REFUSAL_TAG_INVALID_CALL, REFUSAL_TAG_KEY_CONFLICT,
    REFUSAL_TAG_PAYLOAD_MALFORMED, REFUSAL_TAG_RERUN_SOURCE_COMPLETED,
    REFUSAL_TAG_RERUN_SOURCE_IS_CHILD, REFUSAL_TAG_RERUN_SOURCE_NOT_ENDED,
    REFUSAL_TAG_RUN_DROPPED_BY_RETENTION, REFUSAL_TAG_RUN_DROPPED_OUTSIDE_RETENTION,
    REFUSAL_TAG_RUN_LIMIT_FULL, REFUSAL_TAG_RUN_NOT_FOUND,
    REFUSAL_TAG_RUN_NOT_FOUND_MAY_STILL_COMMIT, REFUSAL_TAG_RUN_OF_ANOTHER_DEFINITION,
    REFUSAL_TAG_SIGNAL, REFUSAL_TAG_TASK_RUN_ID_CONFLICT, REFUSAL_TAG_VALUE_ERASED,
    REFUSAL_TAG_WORKFLOW_KEY_CONFLICT, REFUSAL_TAG_WORKFLOW_RUN_ID_CONFLICT,
};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::events::{
    HeldCallReasonNotice, HeldCallRefusalNotice, HeldCallRunNotice, HeldCallVerbNotice,
    RunRefNotice,
};

/// The stored call does not read.
pub(crate) const DEFINITION_NOT_READABLE: u8 = 0;
/// A registered task, by its name id. The statement of the relay writes it.
pub(crate) const DEFINITION_TASK: u8 = 1;
/// A registered workflow version, by its id. The statement of the relay writes
/// it.
pub(crate) const DEFINITION_VERSIONED_WORKFLOW: u8 = 2;
/// A name that no registry row has.
pub(crate) const DEFINITION_NOT_REGISTERED: u8 = 3;
/// A workflow name with no version.
pub(crate) const DEFINITION_WORKFLOW_NAME: u8 = 4;
/// The call names no definition.
pub(crate) const DEFINITION_NOT_NAMED: u8 = 5;

/// The stored number of a refusal that concerns the whole call.
pub(crate) const NO_ITEM: i64 = -1;

/// The bytes of the definition form `tag` with the name `name`. Pure.
///
/// Panics for a name over 32,767 bytes: a definition name has at most
/// `DEFINITION_NAME_MAX_BYTES`, so a longer one is a defect of the caller.
pub(crate) fn definition_name_bytes(tag: u8, name: &str) -> Vec<u8> {
    let Ok(length) = i16::try_from(name.len()) else {
        panic!(
            "the definition name of a held call has {} bytes, over the maximum of a stored length",
            name.len()
        )
    };
    let mut out = Vec::with_capacity(3 + name.len());
    out.push(tag);
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(name.as_bytes());
    out
}

/// The refusals of a signal, each with its stored text. The texts are those of
/// the reasons that `call_answer` gives.
const SIGNAL_REASONS: [(HeldCallReasonNotice, &str); 7] = [
    (
        HeldCallReasonNotice::SignalRefusedWorkflowRunEnding,
        "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
    ),
    (HeldCallReasonNotice::RunAlreadyEnded, "RUN_ALREADY_ENDED"),
    (HeldCallReasonNotice::SignalBufferFull, "SIGNAL_BUFFER_FULL"),
    (
        HeldCallReasonNotice::SignalDedupKeyConflict,
        "SIGNAL_DEDUP_KEY_CONFLICT",
    ),
    (HeldCallReasonNotice::KeyRunEnding, "KEY_RUN_ENDING"),
    (
        HeldCallReasonNotice::KeyRunEndedInsideWindow,
        "KEY_RUN_ENDED_INSIDE_WINDOW",
    ),
    (
        HeldCallReasonNotice::KeyRunEndedKeyKeptForever,
        "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
    ),
];

/// The stored text of the refusal of a signal. Pure.
const fn signal_code_text(refusal: &SignalRefusedAtApply) -> &'static str {
    match refusal {
        SignalRefusedAtApply::RunEnding { .. } => SIGNAL_REASONS[0].1,
        SignalRefusedAtApply::RunEnded { .. } => SIGNAL_REASONS[1].1,
        SignalRefusedAtApply::BufferFull { .. } => SIGNAL_REASONS[2].1,
        SignalRefusedAtApply::DedupKeyConflict { .. } => SIGNAL_REASONS[3].1,
        SignalRefusedAtApply::KeyRunEnding { .. } => SIGNAL_REASONS[4].1,
        SignalRefusedAtApply::KeyRunEndedInsideWindow {
            window_ends_at: Some(_),
            ..
        } => SIGNAL_REASONS[5].1,
        SignalRefusedAtApply::KeyRunEndedInsideWindow {
            window_ends_at: None,
            ..
        } => SIGNAL_REASONS[6].1,
    }
}

/// The code text that the data of the event ends with: empty for a refusal that
/// its tag names alone. Pure.
pub(crate) fn code_text_of(refusal: &CallRefusedAtApply) -> &'static str {
    match refusal {
        CallRefusedAtApply::DeployRefused { code, .. } => code.as_str(),
        CallRefusedAtApply::InvalidCallRefused { code, .. } => code.as_str(),
        CallRefusedAtApply::Signal(refusal) => signal_code_text(refusal),
        CallRefusedAtApply::KeyConflict { .. }
        | CallRefusedAtApply::RunLimitFull { .. }
        | CallRefusedAtApply::IdRangeClosed { .. }
        | CallRefusedAtApply::TaskRunIdConflict { .. }
        | CallRefusedAtApply::PayloadMalformed
        | CallRefusedAtApply::RerunSourceCompleted { .. }
        | CallRefusedAtApply::RerunSourceNotEnded { .. }
        | CallRefusedAtApply::RerunSourceIsChild { .. }
        | CallRefusedAtApply::RunNotFound { .. }
        | CallRefusedAtApply::RunDroppedByRetention { .. }
        | CallRefusedAtApply::RunDroppedOutsideRetention { .. }
        | CallRefusedAtApply::RunNotFoundMayStillCommit { .. }
        | CallRefusedAtApply::RunOfAnotherDefinition { .. }
        | CallRefusedAtApply::ValueErased { .. }
        | CallRefusedAtApply::WorkflowKeyConflict { .. }
        | CallRefusedAtApply::WorkflowRunIdConflict { .. } => "",
    }
}

/// The command kind of the stored code of the event.
fn command_kind(event: &PackedEvent) -> Result<CallerCommandKind, EventDecodeError> {
    CallerCommandKind::from_db_code(event.code).ok_or(EventDecodeError::CodeNotInCatalog {
        kind: event.kind,
        field: "call kind",
        code: i64::from(event.code),
    })
}

/// The registry id that a name lookup of the event needs.
pub(crate) enum NeededName {
    TaskName(i32),
    WorkflowVersion(i32),
}

/// The registry row that the definition of `event` names. `None`: its name is in
/// the event, or it has none. Pure.
pub(crate) fn needed_name(event: &PackedEvent) -> Option<NeededName> {
    let id = i32_at(&event.data, 1)?;
    match *event.data.first()? {
        DEFINITION_TASK => Some(NeededName::TaskName(id)),
        DEFINITION_VERSIONED_WORKFLOW => Some(NeededName::WorkflowVersion(id)),
        _ => None,
    }
}

fn data_shape(event: &PackedEvent) -> EventDecodeError {
    EventDecodeError::DataShape {
        kind: event.kind,
        expected: "the definition of the call, then the text of its code",
        bytes: event.data.len(),
    }
}

/// The name at byte 1 of the data, and the bytes after it.
fn stored_name(event: &PackedEvent) -> Result<(String, &[u8]), EventDecodeError> {
    let shape = || data_shape(event);
    let length = i16_at(&event.data, 1)
        .and_then(|length| usize::try_from(length).ok())
        .ok_or_else(shape)?;
    let name = event.data.get(3..3 + length).ok_or_else(shape)?;
    let name = std::str::from_utf8(name).map_err(|_| shape())?;
    Ok((name.to_owned(), &event.data[3 + length..]))
}

/// The definition of the call, and the bytes of its code text.
fn definition_and_code<'event>(
    event: &'event PackedEvent,
    facts: &DecodeFacts,
) -> Result<(HeldCallDefinition, &'event [u8]), EventDecodeError> {
    let shape = || data_shape(event);
    let data = event.data.as_slice();
    let id = || i32_at(data, 1).ok_or_else(shape);
    match *data.first().ok_or_else(shape)? {
        DEFINITION_NOT_READABLE => Ok((HeldCallDefinition::NotReadable, &data[1..])),
        DEFINITION_NOT_NAMED => Ok((HeldCallDefinition::NotNamed, &data[1..])),
        DEFINITION_TASK => {
            let name = name_of(&facts.task_names, "task name", i64::from(id()?))?;
            Ok((HeldCallDefinition::Task { name }, &data[5..]))
        }
        DEFINITION_VERSIONED_WORKFLOW => {
            let id = id()?;
            let (name, version) = facts.workflow_versions.get(&id).cloned().ok_or(
                EventDecodeError::NameNotRegistered {
                    registry: "workflow version",
                    id: i64::from(id),
                },
            )?;
            Ok((HeldCallDefinition::Workflow { name, version }, &data[5..]))
        }
        DEFINITION_NOT_REGISTERED => stored_name(event)
            .map(|(name, rest)| (HeldCallDefinition::NotRegistered { name }, rest)),
        DEFINITION_WORKFLOW_NAME => stored_name(event)
            .map(|(name, rest)| (HeldCallDefinition::WorkflowOfAnyVersion { name }, rest)),
        _ => Err(shape()),
    }
}

/// The refusal that the stored tag `tag` names, with the code text of the tags
/// that have one. `None`: this build has no such refusal. Pure.
fn refusal_of_tag(tag: u8, text: &str) -> Option<HeldCallRefusalNotice> {
    let reason = |code| Some(HeldCallRefusalNotice::Reason { code });
    match tag {
        REFUSAL_TAG_KEY_CONFLICT | REFUSAL_TAG_WORKFLOW_KEY_CONFLICT => {
            reason(HeldCallReasonNotice::KeyConflict)
        }
        REFUSAL_TAG_RUN_LIMIT_FULL => reason(HeldCallReasonNotice::RunLimitFull),
        REFUSAL_TAG_ID_RANGE_CLOSED => reason(HeldCallReasonNotice::IdRangeClosed),
        REFUSAL_TAG_TASK_RUN_ID_CONFLICT | REFUSAL_TAG_WORKFLOW_RUN_ID_CONFLICT => {
            reason(HeldCallReasonNotice::RunIdTaken)
        }
        REFUSAL_TAG_PAYLOAD_MALFORMED => reason(HeldCallReasonNotice::CallNotReadable),
        REFUSAL_TAG_RERUN_SOURCE_COMPLETED => {
            reason(HeldCallReasonNotice::RerunRefusedSourceCompleted)
        }
        REFUSAL_TAG_RERUN_SOURCE_NOT_ENDED => {
            reason(HeldCallReasonNotice::RerunRefusedSourceNotEnded)
        }
        REFUSAL_TAG_RERUN_SOURCE_IS_CHILD => reason(HeldCallReasonNotice::RerunSourceIsChild),
        REFUSAL_TAG_RUN_NOT_FOUND => reason(HeldCallReasonNotice::RunNotFound),
        REFUSAL_TAG_RUN_DROPPED_BY_RETENTION => reason(HeldCallReasonNotice::RunDroppedByRetention),
        REFUSAL_TAG_RUN_DROPPED_OUTSIDE_RETENTION => {
            reason(HeldCallReasonNotice::RunDroppedOutsideRetention)
        }
        REFUSAL_TAG_RUN_NOT_FOUND_MAY_STILL_COMMIT => {
            reason(HeldCallReasonNotice::RunNotFoundMayStillCommit)
        }
        REFUSAL_TAG_RUN_OF_ANOTHER_DEFINITION => {
            reason(HeldCallReasonNotice::RunOfAnotherDefinition)
        }
        REFUSAL_TAG_VALUE_ERASED => reason(HeldCallReasonNotice::ValueErased),
        REFUSAL_TAG_DEPLOY => {
            DeployCode::from_str_code(text).map(|code| HeldCallRefusalNotice::Deploy { code })
        }
        REFUSAL_TAG_INVALID_CALL => InvalidCallCode::from_str_code(text)
            .map(|code| HeldCallRefusalNotice::InvalidCall { code }),
        REFUSAL_TAG_SIGNAL => SIGNAL_REASONS
            .iter()
            .find(|(_, stored)| *stored == text)
            .map(|(code, _)| HeldCallRefusalNotice::Reason { code: *code }),
        _ => None,
    }
}

/// The refusal of a command as its feed event tells it. Pure.
pub(crate) fn notice_of(refusal: &CallRefusedAtApply) -> HeldCallRefusalNotice {
    match refusal_of_tag(refusal.stored_tag(), code_text_of(refusal)) {
        Some(notice) => notice,
        None => {
            panic!("the refusal {refusal:?} of a held call has a stored tag with no public code")
        }
    }
}

/// Why the apply refused the call of a stored event.
fn refusal_of(
    event: &PackedEvent,
    code_text: &[u8],
) -> Result<HeldCallRefusalNotice, EventDecodeError> {
    let unknown = || EventDecodeError::CodeNotInCatalog {
        kind: event.kind,
        field: "refusal",
        code: i64::from(event.detail),
    };
    let text = std::str::from_utf8(code_text).map_err(|_| data_shape(event))?;
    let tag = u8::try_from(event.detail).map_err(|_| unknown())?;
    refusal_of_tag(tag, text).ok_or_else(unknown)
}

/// The verb of a held call of `kind`. Pure.
pub(crate) const fn verb_of(kind: CallerCommandKind) -> HeldCallVerbNotice {
    match kind {
        CallerCommandKind::TaskSend => HeldCallVerbNotice::Send,
        CallerCommandKind::TaskSendBatch => HeldCallVerbNotice::SendBatch,
        CallerCommandKind::WorkflowStart => HeldCallVerbNotice::Start,
        CallerCommandKind::WorkflowStartBatch => HeldCallVerbNotice::StartBatch,
        CallerCommandKind::Signal => HeldCallVerbNotice::Signal,
        CallerCommandKind::SignalOrStart => HeldCallVerbNotice::SignalOrStart,
        CallerCommandKind::TaskRerun | CallerCommandKind::WorkflowRerun => {
            HeldCallVerbNotice::Rerun
        }
    }
}

/// The run of the call: `other` is the run that the call would have made, or the
/// receiving run of a signal.
fn run_of(kind: CallerCommandKind, other: Option<Uuid>) -> HeldCallRunNotice {
    match (kind, other) {
        (CallerCommandKind::TaskSendBatch | CallerCommandKind::WorkflowStartBatch, _) => {
            HeldCallRunNotice::RunsOfBatch
        }
        (CallerCommandKind::TaskSend | CallerCommandKind::TaskRerun, Some(id)) => {
            HeldCallRunNotice::Run {
                run: RunRefNotice::Task { id },
            }
        }
        (
            CallerCommandKind::WorkflowStart
            | CallerCommandKind::WorkflowRerun
            | CallerCommandKind::Signal
            | CallerCommandKind::SignalOrStart,
            Some(id),
        ) => HeldCallRunNotice::Run {
            run: RunRefNotice::Workflow { id },
        },
        (_, None) => HeldCallRunNotice::NotReadable,
    }
}

/// Decodes a kind 11 event. Pure.
///
/// Errors: [`EventDecodeError`].
pub(super) fn decode_held_call_refused(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let kind = command_kind(event)?;
    let (definition, code_text) = definition_and_code(event, facts)?;
    let item = match event.number {
        NO_ITEM => None,
        number => Some(
            id32(number)
                .and_then(|item| u32::try_from(item).ok())
                .ok_or(EventDecodeError::NumberOutOfRange {
                    kind: event.kind,
                    field: "batch item",
                    value: number,
                })?,
        ),
    };
    Ok(FeedEvent::HeldCallRefused(HeldCallRefused {
        call: subject(event)?,
        verb: verb_of(kind),
        run: run_of(kind, event.other),
        definition,
        item,
        refusal: refusal_of(event, code_text)?,
        refused_at: event.at,
    }))
}
