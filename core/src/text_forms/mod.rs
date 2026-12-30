//! The text forms of the lost calls that `app.repeat` repairs.
//!
//! Every lost call that creates runs or sends a signal keeps its request in
//! the `OutcomeUnknown` text form. The form holds one subtag byte
//! ([`LostCallSubtag`]) and the request of the call. The four subtags of the
//! sends and the starts are encoded in `broker::repeat`; the others have a
//! module here, one for each subtag.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use crate::client_calls::refusal_of::text_form as convert;
pub mod signal;
pub mod signal_or_start;
pub mod task_rerun;
pub mod workflow_rerun;

// The text forms of the ids, positions, tokens and cursors of v9 (`to_text`,
// `parse`), and the error of a text form.
pub use perennial_core_model::core::id_texts::{
    ChangeTokenText, ChildProcessIncidentIdText, DeferredCallText, FeedPositionText,
    FeedPositionWithin, PageCursorText, QuarantineIdText, TaskRunIdText, TextFormError,
    TextFormKind, WorkerIdText, WorkflowRunIdText, TEXT_FORM_FORMAT_VERSION,
};

use crate::broker::outbox::RunDefinition;
use crate::broker::repeat::{
    OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch, OutcomeUnknownWorkflowStart,
    OutcomeUnknownWorkflowStartBatch,
};
use crate::history::rerun::RerunKey;
use crate::workflow_engine::signals::{PreparedSignal, SignalDedupOrigin};
use crate::workflow_engine::start::PreparedWorkflowStart;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::decode_text_form;
use perennial_core_model::refusal::{TaskRunId, WorkflowRunId};
use signal::OutcomeUnknownSignal;
use signal_or_start::OutcomeUnknownSignalOrStart;
use task_rerun::OutcomeUnknownTaskRerun;
use workflow_rerun::LostWorkflowRerun;

/// The operation that a lost call text holds: the first byte of its payload.
/// Closed: a new repeatable operation is a new subtag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LostCallSubtag {
    TaskSend,
    TaskSendBatch,
    WorkflowStart,
    WorkflowStartBatch,
    Signal,
    SignalOrStart,
    TaskRerun,
    WorkflowRerun,
}

impl LostCallSubtag {
    /// Every subtag, in the order of its byte.
    pub const ALL: [Self; 8] = [
        Self::TaskSend,
        Self::TaskSendBatch,
        Self::WorkflowStart,
        Self::WorkflowStartBatch,
        Self::Signal,
        Self::SignalOrStart,
        Self::TaskRerun,
        Self::WorkflowRerun,
    ];

    /// The byte of the subtag in the payload.
    pub const fn byte(self) -> u8 {
        match self {
            Self::TaskSend => 1,
            Self::TaskSendBatch => 2,
            Self::WorkflowStart => 3,
            Self::WorkflowStartBatch => 4,
            Self::Signal => 5,
            Self::SignalOrStart => 6,
            Self::TaskRerun => 7,
            Self::WorkflowRerun => 8,
        }
    }

    /// The subtag of `byte`, or `None` for a byte that no subtag has.
    pub const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::TaskSend),
            2 => Some(Self::TaskSendBatch),
            3 => Some(Self::WorkflowStart),
            4 => Some(Self::WorkflowStartBatch),
            5 => Some(Self::Signal),
            6 => Some(Self::SignalOrStart),
            7 => Some(Self::TaskRerun),
            8 => Some(Self::WorkflowRerun),
            _ => None,
        }
    }
}

/// The subtag of the lost call text `text`: the operation that `app.repeat`
/// runs again. Reads one byte after the checks of the text form (its prefix,
/// its byte cap and its checksum).
///
/// Errors: [`TextFormError`] for a text that is not a well-formed
/// `OutcomeUnknown` text form, or whose first payload byte is no subtag.
pub fn subtag_of_text(text: &str) -> Result<LostCallSubtag, TextFormError> {
    let payload = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
    payload
        .first()
        .copied()
        .and_then(LostCallSubtag::from_byte)
        .ok_or(TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "unknown OutcomeUnknown operation tag",
        })
}

/// Whether a lost call had a key of its caller. The same call again repairs a
/// keyed call; only a repeat of its text repairs a call with no key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LostCallKey {
    Keyed,
    Unkeyed,
}

impl LostCallKey {
    fn of(is_keyed: bool) -> Self {
        match is_keyed {
            true => Self::Keyed,
            false => Self::Unkeyed,
        }
    }
}

/// Whether the caller of the signal gave it a dedup key.
fn has_dedup_key(signal: &PreparedSignal) -> bool {
    match signal.dedup_origin() {
        SignalDedupOrigin::CallerKey => true,
        SignalDedupOrigin::RequestId => false,
    }
}

/// Whether the lost call of the text `text` had a key of its caller. Pure:
/// reads the text only. A batch is keyed when an item has a key. A signal is
/// keyed when its caller gave a dedup key, and so is a signal or start: the key
/// of its start does not stop a second delivery of the signal.
///
/// Errors: [`TextFormError`] for a text that is not a well-formed
/// `OutcomeUnknown` text form of one of the eight subtags.
pub fn key_of_text(text: &str) -> Result<LostCallKey, TextFormError> {
    let is_keyed = match subtag_of_text(text)? {
        LostCallSubtag::TaskSend => OutcomeUnknownTaskSend::parse(text)?.send.once.is_some(),
        LostCallSubtag::TaskSendBatch => {
            let batch = OutcomeUnknownTaskSendBatch::parse(text)?.batch;
            batch.items.iter().any(|item| item.once.is_some())
        }
        LostCallSubtag::WorkflowStart => OutcomeUnknownWorkflowStart::parse(text)?
            .start
            .once
            .is_some(),
        LostCallSubtag::WorkflowStartBatch => {
            let batch = OutcomeUnknownWorkflowStartBatch::parse(text)?.batch;
            batch.items.iter().any(|item| item.once.is_some())
        }
        LostCallSubtag::Signal => has_dedup_key(&OutcomeUnknownSignal::parse(text)?.signal),
        LostCallSubtag::SignalOrStart => {
            has_dedup_key(&OutcomeUnknownSignalOrStart::parse(text)?.signal)
        }
        LostCallSubtag::TaskRerun => OutcomeUnknownTaskRerun::parse(text)?.request.once.is_some(),
        LostCallSubtag::WorkflowRerun => match LostWorkflowRerun::parse(text)?.request.key {
            RerunKey::Keyed(_) => true,
            RerunKey::Unkeyed => false,
        },
    };
    Ok(LostCallKey::of(is_keyed))
}

/// The runs that a lost call names: the runs that its first copy created or
/// the run that it signaled, and what those runs are runs of. Closed: a lost
/// call names task runs or workflow runs, never both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LostCallRuns {
    /// The task runs of a send, a batch or a rerun, in call order, and the
    /// name of their task.
    Task {
        runs: Vec<TaskRunId>,
        task_name: String,
    },
    /// The workflow runs of a start, a batch, a rerun or a signal or start
    /// (its start's run), or the run that a signal named, in call order. The
    /// definition is `RunDefinition::Workflow` for every call but a signal,
    /// whose runs have `RunDefinition::SignalTarget`.
    Workflow {
        runs: Vec<WorkflowRunId>,
        definition: RunDefinition,
    },
}

fn task_runs(ids: Vec<uuid::Uuid>, task_name: String) -> LostCallRuns {
    LostCallRuns::Task {
        runs: ids.into_iter().map(TaskRunId::new).collect(),
        task_name,
    }
}

fn workflow_runs(ids: Vec<uuid::Uuid>, definition: RunDefinition) -> LostCallRuns {
    LostCallRuns::Workflow {
        runs: ids.into_iter().map(WorkflowRunId::new).collect(),
        definition,
    }
}

/// The definition of the runs of a lost workflow start: its name, its version
/// and its form.
///
/// Errors: [`TextFormError::Malformed`] for a start that names no version (a
/// client always names one).
fn start_definition(
    start: &PreparedWorkflowStart,
    form: WorkflowForm,
) -> Result<RunDefinition, TextFormError> {
    match start.version {
        Some(version) => Ok(RunDefinition::Workflow {
            workflow_name: start.workflow_name.clone(),
            version,
            form,
        }),
        None => Err(TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "a lost workflow start text names no workflow version",
        }),
    }
}

/// The runs that the lost call text `text` names. Pure: reads the text only.
///
/// Decodes the base64url + checksum envelope once for the `text_forms` subtags
/// (`Signal`, `SignalOrStart`, `TaskRerun`, `WorkflowRerun`) instead of
/// decoding once for the subtag and a second time for the payload.
///
/// Errors: [`TextFormError`] for a text that is not a well-formed
/// `OutcomeUnknown` text form of one of the eight subtags, a rerun text that
/// holds no new run id, or a workflow start text that names no version.
pub fn runs_of_text(text: &str) -> Result<LostCallRuns, TextFormError> {
    let payload = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
    let subtag = payload
        .first()
        .copied()
        .and_then(LostCallSubtag::from_byte)
        .ok_or_else(|| malformed("unknown OutcomeUnknown operation tag"))?;
    match subtag {
        LostCallSubtag::TaskSend => {
            let send = OutcomeUnknownTaskSend::parse(text)?.send;
            Ok(task_runs(vec![send.task_run_id], send.task_name))
        }
        LostCallSubtag::TaskSendBatch => {
            let items = OutcomeUnknownTaskSendBatch::parse(text)?.batch.items;
            let task_name = items.first().map(|item| item.task_name.clone());
            let ids = items.iter().map(|item| item.task_run_id).collect();
            match task_name {
                Some(name) => Ok(task_runs(ids, name)),
                None => Err(malformed("a lost task batch text holds no item")),
            }
        }
        LostCallSubtag::WorkflowStart => {
            let lost = OutcomeUnknownWorkflowStart::parse(text)?;
            let definition = start_definition(&lost.start, lost.form)?;
            Ok(workflow_runs(vec![lost.start.workflow_run_id], definition))
        }
        LostCallSubtag::WorkflowStartBatch => workflow_batch_runs(text),
        LostCallSubtag::Signal => {
            let target = OutcomeUnknownSignal::from_payload(&payload)?
                .signal
                .target();
            Ok(workflow_runs(
                vec![target.workflow_run_id],
                RunDefinition::SignalTarget,
            ))
        }
        LostCallSubtag::SignalOrStart => {
            let lost = OutcomeUnknownSignalOrStart::from_payload(&payload)?;
            let definition = start_definition(&lost.start, lost.form)?;
            Ok(workflow_runs(vec![lost.start.workflow_run_id], definition))
        }
        LostCallSubtag::TaskRerun => {
            let lost = OutcomeUnknownTaskRerun::from_payload(&payload)?;
            let request = lost.request;
            match request.new_task_run_id.or(request.command_id) {
                Some(run) => Ok(task_runs(vec![run], lost.task_name)),
                None => Err(malformed("a lost task rerun text holds no new run id")),
            }
        }
        LostCallSubtag::WorkflowRerun => {
            let lost = LostWorkflowRerun::from_payload(&payload)?;
            Ok(workflow_runs(
                vec![lost.request.command_id],
                lost.definition.run_definition(),
            ))
        }
    }
}

fn workflow_batch_runs(text: &str) -> Result<LostCallRuns, TextFormError> {
    let lost = OutcomeUnknownWorkflowStartBatch::parse(text)?;
    let first = lost
        .batch
        .items
        .first()
        .ok_or_else(|| malformed("a lost workflow batch text holds no item"))?;
    let definition = start_definition(first, lost.form)?;
    let ids = lost
        .batch
        .items
        .iter()
        .map(|item| item.workflow_run_id)
        .collect();
    Ok(workflow_runs(ids, definition))
}

fn malformed(reason: &'static str) -> TextFormError {
    TextFormError::Malformed {
        expected: TextFormKind::OutcomeUnknown,
        reason,
    }
}

#[cfg(test)]
mod tests {
    use super::LostCallSubtag;

    #[test]
    fn each_subtag_has_its_own_byte_and_reads_back() {
        for subtag in LostCallSubtag::ALL {
            assert_eq!(LostCallSubtag::from_byte(subtag.byte()), Some(subtag));
        }
        let mut bytes: Vec<u8> = LostCallSubtag::ALL.iter().map(|s| s.byte()).collect();
        bytes.dedup();
        assert_eq!(bytes.len(), LostCallSubtag::ALL.len());
    }

    #[test]
    fn a_byte_without_a_subtag_reads_as_none() {
        assert_eq!(LostCallSubtag::from_byte(0), None);
        assert_eq!(LostCallSubtag::from_byte(9), None);
    }

    /// Exact-count test: `runs_of_text` decodes a `TaskRerun` text form
    /// with a 64 KiB `input_override` once (rather than twice via `subtag_of_text`
    /// + `parse`), keeping total allocations low and avoiding a second decode.
    #[test]
    fn runs_of_text_decodes_text_form_once_for_text_forms_subtags() {
        use super::{runs_of_text, task_rerun::OutcomeUnknownTaskRerun, LostCallRuns};
        use crate::history::rerun::TaskRerunRequest;
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;
        use uuid::Uuid;

        let command_id = Uuid::from_u128(0x10);
        let source_id = Uuid::from_u128(0x20);
        let mut request = TaskRerunRequest::new(source_id, 1, "retry".to_owned());
        request.command_id = Some(command_id);
        request.new_task_run_id = Some(command_id);
        request.input_override = Some(vec![b'z'; 64 * 1024]);
        let text = OutcomeUnknownTaskRerun {
            task_name: "orders.charge".to_owned(),
            request,
        }
        .to_text()
        .expect("encode rerun text");

        let before_parse = alloc_count_of_this_thread();
        let _parsed = OutcomeUnknownTaskRerun::parse(&text).expect("parse once");
        let single_parse_allocs = alloc_count_of_this_thread() - before_parse;

        let before_runs = alloc_count_of_this_thread();
        let runs = runs_of_text(&text).expect("runs_of_text");
        let runs_allocs = alloc_count_of_this_thread() - before_runs;

        assert!(matches!(runs, LostCallRuns::Task { ref runs, .. } if runs.len() == 1));
        assert!(
            runs_allocs <= single_parse_allocs + 2,
            "runs_of_text must decode once (allocs={runs_allocs}, single parse={single_parse_allocs})"
        );
    }
}

#[cfg(test)]
mod runs_tests;
