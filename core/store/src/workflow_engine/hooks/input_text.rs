//! The input that a host receives for a hook run: one JSON text built from
//! the subject's end that the run's stored reference names.
//!
//! The begin of each attempt of a hook task run (origins 5 and 6) gives this
//! text as the body of the run frame (`run`, `shared_run`), where a plain task
//! run gives the text of its input value. Each wake-up of a hook workflow run
//! (origin 6) gives it as the run's input to the graph build and to the
//! durable function body. A rerun of a hook task run stores it as its own
//! input. The host reads it as `RunEndHookInput` or `StepEndHookInput`.
//!
//! Each stored value of the subject is decoded with the value codec (its role,
//! the tree's root as codec root) and placed in the text as the plain JSON
//! that the codec gives, byte for byte. The members, in this order:
//!
//! - Run end: `end_hook_input` (the format version, 2), `subject`
//!   (`"RUN_END"`), `run_id`, `workflow_name`, `workflow_version`, `form` (`DURABLE_FUNCTION` or `GRAPH`), `input`
//!   (the run's input; for a run that is itself a hook run, its own end hook
//!   input text, nested), `end_kind` (`COMPLETED`, `FAILED`, `CANCELLED`,
//!   `DEADLINE_PASSED`),
//!   `end_cause`, `outcome`, `ended_at` (RFC 3339, microseconds, UTC),
//!   `end_request` (`{"kind":"NOT_REQUESTED"}` or
//!   `{"kind":"REQUESTED","window_ends_at":..}`).
//! - Step end: `end_hook_input` (2), `subject` (`"STEP_END"`), `run_id`,
//!   `step_seq` (the stored step number), `step_state` (`SUCCEEDED`, `FAILED`,
//!   `CANCELLED`, `KEPT_RUNNING`), `end_cause`, `work`
//!   (`{"kind":"TASK_RUN","id":..,"superseded_attempts":..}` or
//!   `{"kind":"CHILD_RUN","id":..}`, or `{"kind":"NO_RUN"}` for a step whose
//!   start was refused), `input` (the input of the step's task run or child
//!   run, or the input that the refused start had), `outcome`, `ended_at` (when
//!   the run recorded the step's end). A step whose start was refused is
//!   `FAILED`, and its `outcome` holds the code of the refusal. It has no
//!   `input` member when no row could hold its input
//!   ([`super::refused_step::RefusedStepInput::NotStored`]): the reader refuses
//!   the text, and the code of the hook does not run.
//! - `end_cause`: `{"kind":"NONE"}` (completed), `{"kind":"STORED_ERROR"}`
//!   (failed with the error of `outcome`, whose code names the cause),
//!   `{"kind":"WORKFLOW_FAILURE","code":"FAILED_BY_OPERATOR"|"FAILED_BY_RUN",
//!   "reason":..}` (a fail command and its reason), `{"kind":"CANCEL","code":..}`
//!   (a `CancelCause`), `{"kind":"DEADLINE","code":..}` (a `DeadlineCause`),
//!   or, for a step end only, `{"kind":"CHILD_KEPT_RUNNING"}` (the run ended and
//!   left the child run running). A child step names its child run's cause.
//! - `outcome`: `{"kind":"VALUE","value":..}` (a stored value: a run's or a
//!   step's result), `{"kind":"ERROR","code":..,"message":..,"data":..}` (a
//!   stored error; `message` and `data` are left out when the error has
//!   none), or `{"kind":"NONE"}` (nothing stored: a cancelled or released
//!   step, a run that ended with no value of its own).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;

use chrono::{DateTime, SecondsFormat, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::workflow_engine::args_merge::decode_step_error_envelope;
use crate::workflow_engine::hooks::end_cause::{ResolvedEndCause, ResolvedStepEndCause};
use crate::workflow_engine::hooks::refused_step::{RefusedStepEnd, RefusedStepInput};
use crate::workflow_engine::hooks::resolve::{
    ResolvedEndHookInput, ResolvedEndRequest, ResolvedRunEnd, ResolvedRunInput, ResolvedStepEnd,
    ResolvedStepOutcome, ResolvedStepState, ResolvedStepWork, HOOK_SUBJECT_CHAIN_MAXIMUM,
};
use perennial_core_model::catalog::{DeadlineCause, RunEndKind};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes_borrowed, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
    ValueErased,
};

/// The format version that the text names in `end_hook_input`.
pub const END_HOOK_INPUT_TEXT_VERSION: u8 = 2;

/// The value of a subject that a text holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndHookInputValue {
    /// The input of the run, or of the step's task run or child run, or of the
    /// refused start of a step.
    Input,
    /// The result of a completed run or a succeeded step.
    Result,
    /// The data of a stored error.
    ErrorData,
}

/// Why the text cannot be built. Nothing was written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndHookInputTextError {
    /// The codec cannot decode a value now: no codec for a value with the
    /// custom header, or the codec panicked: it can clear after a deployment
    /// change. Or the stored value has no header that this build knows: only a
    /// newer build can read it, and when there is none, the value is broken.
    #[error("end hook input: the {value:?} value cannot be decoded: {cause}")]
    ValueNotDecoded {
        value: EndHookInputValue,
        cause: ValueCodecError,
    },
    /// The codec erased a value (its key is destroyed): the input can never
    /// be read again.
    #[error("end hook input: the {value:?} value is erased: {erased}")]
    ValueErased {
        value: EndHookInputValue,
        erased: ValueErased,
    },
}

/// Why no text of an end was built.
enum NoText {
    /// The codec does not give a value of the end.
    Value(EndHookInputTextError),
    /// The end breaks its contract.
    Broken(ContractBreach),
}

impl From<EndHookInputTextError> for NoText {
    fn from(refused: EndHookInputTextError) -> Self {
        Self::Value(refused)
    }
}

impl From<ContractBreach> for NoText {
    fn from(breach: ContractBreach) -> Self {
        Self::Broken(breach)
    }
}

/// The JSON text of `resolved`, its values decoded with `codec`. A run end
/// whose input is another end holds that end's text as its `input`; the
/// texts are built from the innermost end out. Pure.
///
/// Errors (outer): a stored end that breaks its contract: a stored value on a
/// cancelled or expired end, an outcome with no envelope, a stored error that
/// is no error envelope. The inner one is a value that the codec does not give.
///
/// Panics (a defect) on a chain of run ends deeper than
/// [`HOOK_SUBJECT_CHAIN_MAXIMUM`], which the resolve never builds.
pub fn end_hook_input_text(
    resolved: &ResolvedEndHookInput,
    codec: Option<&dyn ValueCodec>,
) -> Result<Result<Vec<u8>, EndHookInputTextError>, ContractBreach> {
    match text_of(resolved, codec) {
        Ok(text) => Ok(Ok(text)),
        Err(NoText::Value(refused)) => Ok(Err(refused)),
        Err(NoText::Broken(breach)) => Err(breach),
    }
}

/// The text of [`end_hook_input_text`].
fn text_of(
    resolved: &ResolvedEndHookInput,
    codec: Option<&dyn ValueCodec>,
) -> Result<Vec<u8>, NoText> {
    let mut hook_subjects: Vec<&ResolvedRunEnd> = Vec::new();
    let mut current = resolved;
    let innermost = loop {
        match current {
            ResolvedEndHookInput::Step(end) => break step_end_text(end, codec)?,
            ResolvedEndHookInput::RefusedStep(end) => break refused_step_end_text(end, codec)?,
            ResolvedEndHookInput::Run(end) => match &end.input {
                ResolvedRunInput::Value { stored, context } => {
                    let values = Values {
                        codec,
                        root: CodecRoot::workflow_run(end.root_workflow_run_id),
                    };
                    let input = values.plain_in(EndHookInputValue::Input, stored, *context)?;
                    break run_end_text(end, &input, codec)?;
                }
                ResolvedRunInput::EndHookInput(inner) => {
                    assert!(
                        hook_subjects.len() < HOOK_SUBJECT_CHAIN_MAXIMUM,
                        "end hook input of run {}: the chain of run ends passes \
                         {HOOK_SUBJECT_CHAIN_MAXIMUM} levels",
                        resolved_run_id(resolved)
                    );
                    hook_subjects.push(end);
                    current = inner;
                }
            },
        }
    };
    hook_subjects
        .into_iter()
        .rev()
        .try_fold(innermost, |input, end| run_end_text(end, &input, codec))
}

/// The run whose end `resolved` is. Pure.
fn resolved_run_id(resolved: &ResolvedEndHookInput) -> Uuid {
    match resolved {
        ResolvedEndHookInput::Run(end) => end.run.workflow_run_id,
        ResolvedEndHookInput::Step(end) => end.run.workflow_run_id,
        ResolvedEndHookInput::RefusedStep(end) => end.run.workflow_run_id,
    }
}

/// The text of a run end whose `input` member is the JSON `input`.
fn run_end_text(
    end: &ResolvedRunEnd,
    input: &[u8],
    codec: Option<&dyn ValueCodec>,
) -> Result<Vec<u8>, NoText> {
    let values = Values {
        codec,
        root: CodecRoot::workflow_run(end.root_workflow_run_id),
    };
    let mut text = Text::open("RUN_END");
    text.text_member("run_id", &end.run.workflow_run_id.to_string());
    text.text_member("workflow_name", &end.workflow_name);
    text.raw_member(
        "workflow_version",
        end.workflow_version.to_string().as_bytes(),
    );
    text.text_member("form", end.form.as_text());
    text.raw_member("input", input);
    text.text_member("end_kind", end.end.as_str());
    text.raw_member("end_cause", end_cause_json(&end.end_cause).as_bytes());
    let outcome = run_outcome(end, &values)?;
    text.raw_member("outcome", &outcome);
    text.text_member("ended_at", &instant(end.ended_at));
    let request = match end.end_request {
        ResolvedEndRequest::NotRequested => r#"{"kind":"NOT_REQUESTED"}"#.to_owned(),
        ResolvedEndRequest::WindowEndsAt(at) => format!(
            r#"{{"kind":"REQUESTED","window_ends_at":{}}}"#,
            json_string(&instant(at))
        ),
    };
    text.raw_member("end_request", request.as_bytes());
    Ok(text.close())
}

/// The outcome of a run: its stored result or error, by its end kind. The
/// table's CHECK keeps a stored value to the completed and failed ends.
fn run_outcome(end: &ResolvedRunEnd, values: &Values<'_>) -> Result<Vec<u8>, NoText> {
    let subject = format!("workflow run {}", end.run.workflow_run_id);
    match (&end.stored_result_or_error, end.end) {
        (None, _) => Ok(br#"{"kind":"NONE"}"#.to_vec()),
        (Some(stored), RunEndKind::Completed) => Ok(values.value_outcome(stored)?),
        (Some(stored), RunEndKind::Failed) => values.error_outcome(stored, &subject),
        (Some(_), RunEndKind::Cancelled | RunEndKind::DeadlinePassed) => {
            let what = format!(
                "it ended {} with a stored result or error",
                end.end.as_str()
            );
            Err(ContractBreach::impossible(subject, what).into())
        }
    }
}

fn step_end_text(end: &ResolvedStepEnd, codec: Option<&dyn ValueCodec>) -> Result<Vec<u8>, NoText> {
    let values = Values {
        codec,
        root: CodecRoot::workflow_run(end.root_workflow_run_id),
    };
    let mut text = Text::open("STEP_END");
    text.text_member("run_id", &end.run.workflow_run_id.to_string());
    text.raw_member("step_seq", end.step_seq.to_string().as_bytes());
    let state = match end.step_state {
        ResolvedStepState::Succeeded => "SUCCEEDED",
        ResolvedStepState::Failed => "FAILED",
        ResolvedStepState::Cancelled => "CANCELLED",
        ResolvedStepState::KeptRunning => "KEPT_RUNNING",
    };
    text.text_member("step_state", state);
    let cause = match &end.end_cause {
        ResolvedStepEndCause::WorkEnded(cause) => end_cause_json(cause),
        ResolvedStepEndCause::ChildKeptRunning => r#"{"kind":"CHILD_KEPT_RUNNING"}"#.to_owned(),
    };
    text.raw_member("end_cause", cause.as_bytes());
    let work = match end.work {
        ResolvedStepWork::TaskRun {
            id,
            superseded_attempts,
        } => format!(
            r#"{{"kind":"TASK_RUN","id":"{id}","superseded_attempts":{superseded_attempts}}}"#
        ),
        ResolvedStepWork::ChildRun(id) => format!(r#"{{"kind":"CHILD_RUN","id":"{id}"}}"#),
    };
    text.raw_member("work", work.as_bytes());
    text.raw_member(
        "input",
        &values.plain(EndHookInputValue::Input, &end.stored_input)?,
    );
    let outcome = step_outcome(end, &values)?;
    text.raw_member("outcome", &outcome);
    text.text_member("ended_at", &instant(end.ended_at));
    Ok(text.close())
}

/// The text of the end of a step whose start was refused.
///
/// Errors: an input that the codec does not give; an error that is no error
/// envelope.
fn refused_step_end_text(
    end: &RefusedStepEnd,
    codec: Option<&dyn ValueCodec>,
) -> Result<Vec<u8>, NoText> {
    let values = Values {
        codec,
        root: CodecRoot::workflow_run(end.root_workflow_run_id),
    };
    let run = end.run.workflow_run_id;
    let subject = format!("step {} of workflow run {run}", end.step_seq);
    let refusal = decode_step_error_envelope(&end.error).map_err(|cause| {
        ContractBreach::does_not_decode(format!("the stored error of {subject}"), cause)
    })?;
    let cause = DeadlineCause::from_str_code(&refusal.code)
        .map_or(ResolvedEndCause::StoredError, ResolvedEndCause::Deadline);
    let mut text = Text::open("STEP_END");
    text.text_member("run_id", &run.to_string());
    text.raw_member("step_seq", end.step_seq.to_string().as_bytes());
    text.text_member("step_state", "FAILED");
    text.raw_member("end_cause", end_cause_json(&cause).as_bytes());
    text.raw_member("work", br#"{"kind":"NO_RUN"}"#);
    match &end.input {
        RefusedStepInput::Stored(input) => {
            text.raw_member("input", &values.plain(EndHookInputValue::Input, input)?);
        }
        RefusedStepInput::NotStored => {}
    }
    text.raw_member("outcome", &values.error_outcome(&end.error, &subject)?);
    text.text_member("ended_at", &instant(end.ended_at));
    Ok(text.close())
}

/// The `end_cause` member of a run's end or of a step's ended work.
fn end_cause_json(cause: &ResolvedEndCause) -> String {
    match cause {
        ResolvedEndCause::NoCause => r#"{"kind":"NONE"}"#.to_owned(),
        ResolvedEndCause::StoredError => r#"{"kind":"STORED_ERROR"}"#.to_owned(),
        ResolvedEndCause::FailedByCommand { issuer, reason } => format!(
            r#"{{"kind":"WORKFLOW_FAILURE","code":{},"reason":{}}}"#,
            json_string(issuer.failure_cause().as_str()),
            json_string(reason)
        ),
        ResolvedEndCause::Cancel(cancel) => format!(
            r#"{{"kind":"CANCEL","code":{}}}"#,
            json_string(cancel.as_str())
        ),
        ResolvedEndCause::Deadline(deadline) => format!(
            r#"{{"kind":"DEADLINE","code":{}}}"#,
            json_string(deadline.as_str())
        ),
    }
}

/// The outcome of a step with work. Its outcome row always stores the
/// envelope (the row's CHECK: only a signal wait names a signal instead).
fn step_outcome(end: &ResolvedStepEnd, values: &Values<'_>) -> Result<Vec<u8>, NoText> {
    let subject = format!(
        "step {} of workflow run {}",
        end.step_seq, end.run.workflow_run_id
    );
    match &end.outcome {
        ResolvedStepOutcome::NoOutcomeRow => Ok(br#"{"kind":"NONE"}"#.to_vec()),
        ResolvedStepOutcome::Succeeded {
            stored_envelope: Some(stored),
        } => Ok(values.value_outcome(stored)?),
        ResolvedStepOutcome::Failed {
            stored_envelope: Some(stored),
            ..
        } => values.error_outcome(stored, &subject),
        ResolvedStepOutcome::Succeeded {
            stored_envelope: None,
        }
        | ResolvedStepOutcome::Failed {
            stored_envelope: None,
            ..
        } => {
            let outcome = format!("the outcome of {subject}");
            Err(ContractBreach::fact_missing(outcome, "envelope").into())
        }
    }
}

/// The decoder of the stored values of one tree.
struct Values<'a> {
    codec: Option<&'a dyn ValueCodec>,
    root: CodecRoot,
}

impl Values<'_> {
    /// The plain JSON of one stored value of the tree, borrowed when stored
    /// with the plain header.
    fn plain<'s>(
        &self,
        value: EndHookInputValue,
        stored: &'s [u8],
    ) -> Result<Cow<'s, [u8]>, EndHookInputTextError> {
        let role = match value {
            EndHookInputValue::Input => CodecRole::Input,
            EndHookInputValue::Result => CodecRole::Output,
            EndHookInputValue::ErrorData => CodecRole::ErrorData,
        };
        self.plain_in(value, stored, CodecContext::new(role, self.root))
    }

    /// The plain JSON of one stored value, decoded under `context`.
    fn plain_in<'s>(
        &self,
        value: EndHookInputValue,
        stored: &'s [u8],
        context: CodecContext,
    ) -> Result<Cow<'s, [u8]>, EndHookInputTextError> {
        match decode_stored_bytes_borrowed(self.codec, stored, &context) {
            Ok(plain) => Ok(plain),
            Err(ValueCodecError::Erased(erased)) => {
                Err(EndHookInputTextError::ValueErased { value, erased })
            }
            Err(
                cause @ (ValueCodecError::StoredSizeExceeded { .. }
                | ValueCodecError::KeyTextTooLong { .. }
                | ValueCodecError::RecordedValueTooLarge { .. }
                | ValueCodecError::CodecPanicked { .. }
                | ValueCodecError::CodecReturnedFailure { .. }
                | ValueCodecError::CodecMissingForEncodedValue { .. }
                | ValueCodecError::MalformedHeader { .. }),
            ) => Err(EndHookInputTextError::ValueNotDecoded { value, cause }),
        }
    }

    /// `{"kind":"VALUE","value":..}` of a stored result.
    fn value_outcome(&self, stored: &[u8]) -> Result<Vec<u8>, EndHookInputTextError> {
        let plain = self.plain(EndHookInputValue::Result, stored)?;
        let mut out = br#"{"kind":"VALUE","value":"#.to_vec();
        out.extend_from_slice(&plain);
        out.push(b'}');
        Ok(out)
    }

    /// `{"kind":"ERROR",..}` of a stored error envelope of `subject`.
    fn error_outcome(&self, stored: &[u8], subject: &str) -> Result<Vec<u8>, NoText> {
        let envelope = decode_step_error_envelope(stored).map_err(|cause| {
            ContractBreach::does_not_decode(format!("the stored error of {subject}"), cause)
        })?;
        let mut out =
            format!(r#"{{"kind":"ERROR","code":{}"#, json_string(&envelope.code)).into_bytes();
        if let Some(message) = &envelope.message {
            out.extend_from_slice(format!(r#","message":{}"#, json_string(message)).as_bytes());
        }
        if let Some(data) = &envelope.data_stored {
            out.extend_from_slice(br#","data":"#);
            out.extend_from_slice(&self.plain(EndHookInputValue::ErrorData, data)?);
        }
        out.push(b'}');
        Ok(out)
    }
}

/// One JSON object in its member order.
struct Text {
    bytes: Vec<u8>,
}

impl Text {
    /// The object with its format version and its subject.
    fn open(subject: &str) -> Self {
        let bytes = format!(
            r#"{{"end_hook_input":{END_HOOK_INPUT_TEXT_VERSION},"subject":{}"#,
            json_string(subject)
        )
        .into_bytes();
        Self { bytes }
    }

    fn text_member(&mut self, name: &str, value: &str) {
        self.raw_member(name, json_string(value).as_bytes());
    }

    /// A member whose value is JSON text already.
    fn raw_member(&mut self, name: &str, json: &[u8]) {
        self.bytes.push(b',');
        self.bytes.extend_from_slice(json_string(name).as_bytes());
        self.bytes.push(b':');
        self.bytes.extend_from_slice(json);
    }

    fn close(mut self) -> Vec<u8> {
        self.bytes.push(b'}');
        self.bytes
    }
}

fn json_string(text: &str) -> String {
    serde_json::Value::String(text.to_owned()).to_string()
}

fn instant(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}
