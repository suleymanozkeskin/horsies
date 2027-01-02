//! The typed detail of a quarantine: one variant per reason, with the facts of
//! that reason. The reason of a quarantine is the variant of its detail, so a
//! quarantine cannot name one reason and hold the facts of another.
//!
//! Three forms of one detail:
//! - the stored form, `quarantine_detail` on the run row: tagged JSON (the tag
//!   `reason` is the API name of the reason). Each text is cut at
//!   [`QUARANTINE_DETAIL_TEXT_MAXIMUM`] bytes of its stored form with
//!   [`DETAIL_TEXT_CUT_MARKER`] at its end; the problems of a refused graph
//!   build are kept up to [`QUARANTINE_DETAIL_PROBLEMS_KEPT`], with the count of
//!   all. The stored form always fits `QUARANTINE_DETAIL_MAXIMUM`, the bound of
//!   the column;
//! - the event form, `data` of the typed "quarantined" event: the numbers and
//!   codes of the detail and the count of a list, big-endian, never a text;
//! - the API form, `Quarantine.detail`: the text of
//!   [`render_quarantine_detail`].
//!
//! The crash-limit quarantine of the begin and the release is written by SQL
//! (`perennial_crash_limit_detail`, `perennial_crash_limit_event_data`) in the same
//! two forms as [`QuarantineDetail::WakeUpCrashLimitReached`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::{Deserialize, Serialize};

use super::live_call::CodeAtStep;
use perennial_core_model::catalog::{DeployCode, QuarantineReason};
use perennial_core_model::core::defaults::QUARANTINE_DETAIL_MAXIMUM;
use perennial_core_model::core::sql_state::SqlStateCode;
use perennial_core_model::core::task::unstorable_result::StorageRefusedBy;
use perennial_core_model::core::value_codec::ValueCodecError;

/// The most bytes of the stored form of one text of a detail (8 KiB).
pub const QUARANTINE_DETAIL_TEXT_MAXIMUM: usize = 8 * 1024;
/// The most problems of a refused graph build that a detail keeps; its count
/// holds them all.
pub const QUARANTINE_DETAIL_PROBLEMS_KEPT: usize = 100;
/// The most bytes of the stored form of the text of one kept problem. The kept
/// problems, at this size and with their codes, fit the column bound
/// `QUARANTINE_DETAIL_MAXIMUM`; at [`QUARANTINE_DETAIL_TEXT_MAXIMUM`] each they
/// would not.
pub const QUARANTINE_PROBLEM_TEXT_MAXIMUM: usize = 512;
/// The most bytes of the stored form of a problem code.
pub const QUARANTINE_PROBLEM_CODE_MAXIMUM: usize = 64;
/// The text at the end of a text that a detail cut.
pub const DETAIL_TEXT_CUT_MARKER: &str = " [cut]";

/// The JSON bytes of one kept problem around its code and its text.
const PROBLEM_JSON_OVERHEAD: usize = 24;
/// The JSON bytes of a refused build's detail around its problems.
const BUILD_REFUSED_JSON_OVERHEAD: usize = 96;

const _: () = assert!(
    QUARANTINE_DETAIL_PROBLEMS_KEPT
        * (QUARANTINE_PROBLEM_CODE_MAXIMUM
            + QUARANTINE_PROBLEM_TEXT_MAXIMUM
            + 2 * DETAIL_TEXT_CUT_MARKER.len()
            + PROBLEM_JSON_OVERHEAD)
        + BUILD_REFUSED_JSON_OVERHEAD
        <= QUARANTINE_DETAIL_MAXIMUM,
    "the kept problems of a refused build must fit the column bound"
);

const _: () = assert!(
    3 * (QUARANTINE_DETAIL_TEXT_MAXIMUM + DETAIL_TEXT_CUT_MARKER.len()) + 512
        <= QUARANTINE_DETAIL_MAXIMUM,
    "a detail with its texts at the maximum must fit the column bound"
);

/// A text of a detail, cut at a bound of its stored (JSON) form. Only
/// [`DetailText::cut`] and the decoder of a stored detail make one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DetailText(String);

impl DetailText {
    /// The text, cut at [`QUARANTINE_DETAIL_TEXT_MAXIMUM`] bytes of its
    /// stored form with the marker. Pure.
    pub fn cut(text: &str) -> Self {
        Self::cut_at(text, QUARANTINE_DETAIL_TEXT_MAXIMUM)
    }

    /// The text, cut at `maximum` bytes of its stored form with the marker.
    /// Pure.
    pub fn cut_at(text: &str, maximum: usize) -> Self {
        let mut stored = 0_usize;
        for (at, ch) in text.char_indices() {
            stored += stored_bytes(ch);
            if stored > maximum {
                let mut kept = text.get(..at).unwrap_or_default().to_owned();
                kept.push_str(DETAIL_TEXT_CUT_MARKER);
                return Self(kept);
            }
        }
        Self(text.to_owned())
    }

    /// The text as stored.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The bytes of one character in a JSON string, as `serde_json` writes it.
const fn stored_bytes(ch: char) -> usize {
    match ch {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
        '\u{00}'..='\u{1f}' => 6,
        other => other.len_utf8(),
    }
}

/// Where code of the run raised (reason 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CodePlace {
    /// The body of a durable function.
    DurableFunctionBody,
    /// The graph builder of a graph run's first wake-up.
    GraphBuilder,
    /// The compute function of a `record` call of a durable function body.
    RecordedFunction,
}

/// Why a step's definition is outside the version's `step_definitions`
/// (reason 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StepDefinitionMiss {
    /// No definition of that name is registered.
    NotRegistered,
    /// The definition is registered and the list does not name it.
    NotListed,
    /// The list that the call itself declares (`among`) does not name it.
    NotInCallCandidates,
}

/// The record that did not read, or the value of the run that does not store
/// (reason 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UnreadableRecord {
    /// The run's stored input.
    RunInput,
    /// The input of a graph step, made from its stored parts at its start.
    StepInput,
    /// The stored outcome of a recorded step.
    StepOutcome,
    /// The metadata or the value of a recorded value step (a record, a patch,
    /// a time, an id).
    RecordedValue,
    /// The stored answer or refusal of a recorded call.
    RecordedCall,
    /// The stored answer of a wait step.
    WaitAnswer,
    /// A value of the run (an input, an output, error data, a published value, a
    /// recorded value) that has no stored form, for a cause that is not a failure of
    /// the value codec: a run whose codec failed is due again.
    ValueToStore,
    /// A row that the engine keeps for the run, or the answer of one of its
    /// statements, that breaks the contract of its reader.
    EngineRow,
}

impl UnreadableRecord {
    /// The name of the record in the wire form of a wake-up end.
    pub const fn name(self) -> &'static str {
        match self {
            Self::RunInput => "RUN_INPUT",
            Self::StepInput => "STEP_INPUT",
            Self::StepOutcome => "STEP_OUTCOME",
            Self::RecordedValue => "RECORDED_VALUE",
            Self::RecordedCall => "RECORDED_CALL",
            Self::WaitAnswer => "WAIT_ANSWER",
            Self::ValueToStore => "VALUE_TO_STORE",
            Self::EngineRow => "ENGINE_ROW",
        }
    }

    /// The record that `name` names, when it is one of the closed set. Pure.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "RUN_INPUT" => Some(Self::RunInput),
            "STEP_INPUT" => Some(Self::StepInput),
            "STEP_OUTCOME" => Some(Self::StepOutcome),
            "RECORDED_VALUE" => Some(Self::RecordedValue),
            "RECORDED_CALL" => Some(Self::RecordedCall),
            "WAIT_ANSWER" => Some(Self::WaitAnswer),
            "VALUE_TO_STORE" => Some(Self::ValueToStore),
            "ENGINE_ROW" => Some(Self::EngineRow),
            _ => None,
        }
    }
}

/// The definition that a step, an end hook, a ref or a sent call names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DetailTarget {
    /// A task, by name.
    Task { name: DetailText },
    /// A workflow, by name (any version).
    Workflow { name: DetailText },
    /// One version of a workflow.
    WorkflowVersion { name: DetailText, version: i16 },
}

impl DetailTarget {
    /// A task target. Pure.
    pub fn task(name: &str) -> Self {
        Self::Task {
            name: DetailText::cut(name),
        }
    }

    /// A workflow target. Pure.
    pub fn workflow(name: &str) -> Self {
        Self::Workflow {
            name: DetailText::cut(name),
        }
    }

    /// A workflow version target. Pure.
    pub fn workflow_version(name: &str, version: i16) -> Self {
        Self::WorkflowVersion {
            name: DetailText::cut(name),
            version,
        }
    }
}

/// The call of a step that met a deployment cause (reason 14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StepCallKind {
    RunStep,
    RunChild,
    RunInlineStep,
    RunDatabaseStep,
    Send,
    Start,
    SignalOrStart,
    /// A node of a graph, at its build or its start.
    GraphNode,
    Signal,
    RequestEnd,
    CommandWorkflowRun,
    CancelTaskRun,
    ReadOtherRun,
    WaitFirst,
    WaitAll,
}

/// The recorded call that sends or starts a run outside the run (reason 16).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SentCall {
    Send,
    Start,
    SignalOrStart,
}

/// What the body did after a suspension began (reason 12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NextCall {
    /// The body made another context call, as this step.
    ContextCall { step_seq: i32 },
    /// The body returned.
    BodyReturned,
}

/// One kept problem of a refused graph build.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetailProblem {
    pub code: DetailText,
    pub text: DetailText,
}

impl DetailProblem {
    /// A problem with its code and its text, each cut at its bound. Pure.
    pub fn new(code: &str, text: &str) -> Self {
        Self {
            code: DetailText::cut_at(code, QUARANTINE_PROBLEM_CODE_MAXIMUM),
            text: DetailText::cut_at(text, QUARANTINE_PROBLEM_TEXT_MAXIMUM),
        }
    }
}

/// What is wrong with what a durable function returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReturnFault {
    /// A value that is not of the declared type.
    TypeMismatch,
    /// No result of a workflow.
    NotAResult,
    /// A value, or the data of a declared error, of the declared type that has
    /// no stored form.
    ValueNotStorable,
    /// A text that is no JSON, so no row can hold it.
    TextNotJson,
    /// A value, or the data of a declared error, whose stored form reads back as
    /// another value.
    ReadsBackAsAnother,
}

/// The detail of a quarantine: one variant per reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QuarantineDetail {
    /// 1: code of the run raised.
    WorkflowCodeRaised {
        place: CodePlace,
        message: DetailText,
    },
    /// 2: the code does something else at the recorded step.
    JournalMismatch {
        step_seq: i32,
        cause: DetailText,
        code_now: CodeAtStep,
    },
    /// 3: the code makes the call of a recorded step with another input.
    StepInputChanged {
        step_seq: i32,
        cause: DetailText,
        code_now: CodeAtStep,
    },
    /// 4: a blamed wake-up brought the crash count to the crash limit, or a
    /// worker with a lower limit began a wake-up of the run.
    WakeUpCrashLimitReached { crash_count: i16, crash_limit: i16 },
    /// 5: a step whose definition is outside the version's `step_definitions`.
    StepNotInDefinitions {
        step_seq: i32,
        target: DetailTarget,
        miss: StepDefinitionMiss,
    },
    /// 6: a segment reached its step limit.
    SegmentFull {
        step_seq: i32,
        segment: i32,
        step_limit: i32,
    },
    /// 7: a record of the run did not read.
    RecordUnreadable {
        record: UnreadableRecord,
        cause: DetailText,
    },
    /// 9: a wake-up ended with no recorded end.
    WakeUpEndNotRecorded { wake_up_generation: i64 },
    /// 10: a new segment names a version that is not registered.
    NewSegmentVersionNotRegistered { requested_version: i16 },
    /// 11: the graph build broke its rules.
    GraphBuildRefused {
        problem_count: u32,
        problems: Vec<DetailProblem>,
    },
    /// 12: the body went on after its suspension began.
    DurableSuspendSwallowed {
        suspended_step: i32,
        next_call: NextCall,
    },
    /// 13: a step's end hook names a target that is not registered.
    EndHookTargetNotInDefinitions { step_seq: i32, target: DetailTarget },
    /// 14: a step met a deployment cause, for example a value that the codec
    /// refuses; the call wrote nothing.
    StepStartDeploymentProblem {
        step_seq: i32,
        call: StepCallKind,
        deploy_code: DeployCode,
    },
    /// 15: a member or a read names a run outside `observed_definitions`.
    ObservedRunNotInDefinitions { step_seq: i32, target: DetailTarget },
    /// 16: a recorded send or start names a target that is not registered.
    SentRunNotInDefinitions {
        step_seq: i32,
        call: SentCall,
        target: DetailTarget,
    },
    /// 17: the server refused a statement of the engine for this run, for a
    /// cause that stays, in the wake-up that reached the crash limit.
    DatabaseStatementRefused {
        /// The name of the statement in the log of the statements.
        statement: DetailText,
        sqlstate: SqlStateCode,
        /// The primary message of the server.
        message: DetailText,
    },
    /// 18: a new segment names a version that accepts no signal of a name that
    /// the run buffers.
    NewSegmentDropsBufferedSignal {
        requested_version: i16,
        signal: DetailText,
    },
    /// 19: a new segment names a version with another run limit than the version
    /// of the run.
    NewSegmentChangesRunLimit { requested_version: i16 },
    /// 20: the function returned a value of another type.
    ReturnTypeMismatch { message: DetailText },
    /// 21: the function returned no result of a workflow.
    ReturnNotATaskResult { message: DetailText },
    /// 22: the function returned a value that has no stored form.
    ReturnValueNotStorable { message: DetailText },
    /// 23: the text of the returned value is no JSON.
    ReturnTextNotJson { message: DetailText },
    /// 24: the returned value reads back from its stored form as another value.
    ResultDoesNotReadBack { message: DetailText },
    /// 25: the value codec of the app failed on the value that ends the run.
    ResultRefusedByValueCodec { message: DetailText },
}

/// A stored detail that does not decode: a defect of its writer or a row that
/// the core did not write.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("quarantine detail of {bytes} bytes does not decode: {cause}")]
pub struct QuarantineDetailUnreadable {
    pub bytes: usize,
    pub cause: String,
}

impl QuarantineDetail {
    /// The reason of this detail. Pure.
    pub const fn reason(&self) -> QuarantineReason {
        match self {
            Self::WorkflowCodeRaised { .. } => QuarantineReason::WorkflowCodeRaised,
            Self::JournalMismatch { .. } => QuarantineReason::JournalMismatch,
            Self::StepInputChanged { .. } => QuarantineReason::StepInputChanged,
            Self::WakeUpCrashLimitReached { .. } => QuarantineReason::WakeUpCrashLimitReached,
            Self::StepNotInDefinitions { .. } => QuarantineReason::StepNotInDefinitions,
            Self::SegmentFull { .. } => QuarantineReason::SegmentFull,
            Self::RecordUnreadable { .. } => QuarantineReason::RecordUnreadable,
            Self::WakeUpEndNotRecorded { .. } => QuarantineReason::WakeUpEndNotRecorded,
            Self::NewSegmentVersionNotRegistered { .. } => {
                QuarantineReason::NewSegmentVersionNotRegistered
            }
            Self::GraphBuildRefused { .. } => QuarantineReason::GraphBuildRefused,
            Self::DurableSuspendSwallowed { .. } => QuarantineReason::DurableSuspendSwallowed,
            Self::EndHookTargetNotInDefinitions { .. } => {
                QuarantineReason::EndHookTargetNotInDefinitions
            }
            Self::StepStartDeploymentProblem { .. } => QuarantineReason::StepStartDeploymentProblem,
            Self::ObservedRunNotInDefinitions { .. } => {
                QuarantineReason::ObservedRunNotInDefinitions
            }
            Self::SentRunNotInDefinitions { .. } => QuarantineReason::SentRunNotInDefinitions,
            Self::DatabaseStatementRefused { .. } => QuarantineReason::DatabaseStatementRefused,
            Self::NewSegmentDropsBufferedSignal { .. } => {
                QuarantineReason::NewSegmentDropsBufferedSignal
            }
            Self::NewSegmentChangesRunLimit { .. } => QuarantineReason::NewSegmentChangesRunLimit,
            Self::ReturnTypeMismatch { .. } => QuarantineReason::ReturnTypeMismatch,
            Self::ReturnNotATaskResult { .. } => QuarantineReason::ReturnNotATaskResult,
            Self::ReturnValueNotStorable { .. } => QuarantineReason::ReturnValueNotStorable,
            Self::ReturnTextNotJson { .. } => QuarantineReason::ReturnTextNotJson,
            Self::ResultDoesNotReadBack { .. } => QuarantineReason::ResultDoesNotReadBack,
            Self::ResultRefusedByValueCodec { .. } => QuarantineReason::ResultRefusedByValueCodec,
        }
    }

    /// The detail of code of the run that raised (reason 1). Pure.
    pub fn code_raised(place: CodePlace, message: &str) -> Self {
        Self::WorkflowCodeRaised {
            place,
            message: DetailText::cut(message),
        }
    }

    /// The detail of a function whose return the run cannot end with (reasons
    /// from 20). Pure.
    pub fn return_refused(fault: ReturnFault, message: &str) -> Self {
        let message = DetailText::cut(message);
        match fault {
            ReturnFault::TypeMismatch => Self::ReturnTypeMismatch { message },
            ReturnFault::NotAResult => Self::ReturnNotATaskResult { message },
            ReturnFault::ValueNotStorable => Self::ReturnValueNotStorable { message },
            ReturnFault::TextNotJson => Self::ReturnTextNotJson { message },
            ReturnFault::ReadsBackAsAnother => Self::ResultDoesNotReadBack { message },
        }
    }

    /// The detail of a run whose last value the value codec of the app did not
    /// encode for `cause` (reason 25). Pure.
    pub fn end_not_encoded(cause: &ValueCodecError) -> Self {
        Self::ResultRefusedByValueCodec {
            message: DetailText::cut(&StorageRefusedBy::ValueCodec.message(cause)),
        }
    }

    /// The detail of a call that differs from its recorded step (reason 2).
    /// Pure.
    pub fn journal_mismatch(step_seq: i32, cause: &str, code_now: CodeAtStep) -> Self {
        Self::JournalMismatch {
            step_seq,
            cause: DetailText::cut(cause),
            code_now,
        }
    }

    /// The detail of a recorded step whose input changed (reason 3). Pure.
    pub fn step_input_changed(step_seq: i32, cause: &str, code_now: CodeAtStep) -> Self {
        Self::StepInputChanged {
            step_seq,
            cause: DetailText::cut(cause),
            code_now,
        }
    }

    /// The detail of a record that did not read (reason 7). Pure.
    pub fn record_unreadable(record: UnreadableRecord, cause: &str) -> Self {
        Self::RecordUnreadable {
            record,
            cause: DetailText::cut(cause),
        }
    }

    /// The detail of a statement that the server refused with `sqlstate`
    /// (reason 17). Pure.
    pub fn statement_refused(statement: &str, sqlstate: SqlStateCode, message: &str) -> Self {
        Self::DatabaseStatementRefused {
            statement: DetailText::cut(statement),
            sqlstate,
            message: DetailText::cut(message),
        }
    }

    /// The detail of a refused graph build: the count of all its problems and
    /// the first [`QUARANTINE_DETAIL_PROBLEMS_KEPT`]. Pure.
    ///
    /// Panics (a defect): more problems than a `u32` counts.
    pub fn graph_build_refused<I>(problems: I) -> Self
    where
        I: ExactSizeIterator<Item = DetailProblem>,
    {
        let count = problems.len();
        let problem_count = u32::try_from(count).unwrap_or_else(|_| {
            panic!("a refused graph build counts {count} problems, more than a u32 holds")
        });
        Self::GraphBuildRefused {
            problem_count,
            problems: problems.take(QUARANTINE_DETAIL_PROBLEMS_KEPT).collect(),
        }
    }

    /// The stored form: tagged JSON of 1 to `QUARANTINE_DETAIL_MAXIMUM` bytes.
    /// Pure.
    ///
    /// Panics (defects, with the reason and the cause): a detail that JSON
    /// cannot hold; a stored form outside the column bound, which the text and
    /// problem bounds rule out.
    pub fn encode(&self) -> Vec<u8> {
        let bytes = serde_json::to_vec(self).unwrap_or_else(|cause| {
            panic!(
                "quarantine detail of reason {:?} does not encode as JSON: {cause}",
                self.reason()
            )
        });
        assert!(
            (1..=QUARANTINE_DETAIL_MAXIMUM).contains(&bytes.len()),
            "quarantine detail of reason {:?} encodes to {} bytes, outside 1..={QUARANTINE_DETAIL_MAXIMUM}",
            self.reason(),
            bytes.len()
        );
        bytes
    }

    /// The detail of a stored form. Pure.
    ///
    /// Errors: bytes that are not the stored form of a detail.
    pub fn decode(bytes: &[u8]) -> Result<Self, QuarantineDetailUnreadable> {
        serde_json::from_slice(bytes).map_err(|cause| QuarantineDetailUnreadable {
            bytes: bytes.len(),
            cause: cause.to_string(),
        })
    }

    /// The event form: the numbers and codes of the detail and the count of a
    /// list, big-endian, never a text. Pure.
    pub fn event_data(&self) -> Vec<u8> {
        let mut data = EventData::default();
        match self {
            Self::WorkflowCodeRaised { place, .. } => data.code(place_code(*place)),
            Self::JournalMismatch { step_seq, .. }
            | Self::StepInputChanged { step_seq, .. }
            | Self::ObservedRunNotInDefinitions { step_seq, .. } => data.step(*step_seq),
            Self::WakeUpCrashLimitReached {
                crash_count,
                crash_limit,
            } => data.small(*crash_count).small(*crash_limit),
            Self::StepNotInDefinitions { step_seq, miss, .. } => {
                data.step(*step_seq).code(miss_code(*miss))
            }
            Self::SegmentFull {
                step_seq,
                segment,
                step_limit,
            } => data.step(*step_seq).step(*segment).step(*step_limit),
            Self::RecordUnreadable { record, .. } => data.code(record_code(*record)),
            Self::WakeUpEndNotRecorded { wake_up_generation } => data.large(*wake_up_generation),
            Self::NewSegmentVersionNotRegistered { requested_version }
            | Self::NewSegmentDropsBufferedSignal {
                requested_version, ..
            }
            | Self::NewSegmentChangesRunLimit { requested_version } => {
                data.small(*requested_version)
            }
            Self::GraphBuildRefused { problem_count, .. } => data.count(*problem_count),
            Self::DurableSuspendSwallowed {
                suspended_step,
                next_call,
            } => data.step(*suspended_step).next_call(*next_call),
            Self::EndHookTargetNotInDefinitions { step_seq, target } => {
                data.step(*step_seq).code(target_code(target))
            }
            Self::StepStartDeploymentProblem {
                step_seq,
                call,
                deploy_code,
            } => data
                .step(*step_seq)
                .code(call_code(*call))
                .code(deploy_code_number(*deploy_code)),
            Self::SentRunNotInDefinitions { step_seq, call, .. } => {
                data.step(*step_seq).code(sent_call_code(*call))
            }
            Self::DatabaseStatementRefused { sqlstate, .. } => data.sql_state(*sqlstate),
            // The reason says all that is no text.
            Self::ReturnTypeMismatch { .. }
            | Self::ReturnNotATaskResult { .. }
            | Self::ReturnValueNotStorable { .. }
            | Self::ReturnTextNotJson { .. }
            | Self::ResultDoesNotReadBack { .. }
            | Self::ResultRefusedByValueCodec { .. } => &mut data,
        };
        data.bytes
    }
}

/// The bytes of an event form, written field by field.
#[derive(Debug, Default)]
struct EventData {
    bytes: Vec<u8>,
}

impl EventData {
    fn code(&mut self, code: u8) -> &mut Self {
        self.bytes.push(code);
        self
    }

    fn small(&mut self, value: i16) -> &mut Self {
        self.bytes.extend_from_slice(&value.to_be_bytes());
        self
    }

    fn step(&mut self, value: i32) -> &mut Self {
        self.bytes.extend_from_slice(&value.to_be_bytes());
        self
    }

    fn count(&mut self, value: u32) -> &mut Self {
        self.bytes.extend_from_slice(&value.to_be_bytes());
        self
    }

    fn large(&mut self, value: i64) -> &mut Self {
        self.bytes.extend_from_slice(&value.to_be_bytes());
        self
    }

    /// The five characters of the code, one byte each.
    fn sql_state(&mut self, sqlstate: SqlStateCode) -> &mut Self {
        self.bytes.extend_from_slice(sqlstate.as_str().as_bytes());
        self
    }

    fn next_call(&mut self, next: NextCall) -> &mut Self {
        match next {
            NextCall::ContextCall { step_seq } => self.code(1).step(step_seq),
            NextCall::BodyReturned => self.code(2),
        }
    }
}

/// The event code of a place. Pure.
pub const fn place_code(place: CodePlace) -> u8 {
    match place {
        CodePlace::DurableFunctionBody => 1,
        CodePlace::GraphBuilder => 2,
        CodePlace::RecordedFunction => 3,
    }
}

/// The event code of a miss. Pure.
pub const fn miss_code(miss: StepDefinitionMiss) -> u8 {
    match miss {
        StepDefinitionMiss::NotRegistered => 1,
        StepDefinitionMiss::NotListed => 2,
        StepDefinitionMiss::NotInCallCandidates => 3,
    }
}

/// The event code of an unreadable record. Pure.
pub const fn record_code(record: UnreadableRecord) -> u8 {
    match record {
        UnreadableRecord::RunInput => 1,
        UnreadableRecord::StepInput => 2,
        UnreadableRecord::StepOutcome => 3,
        UnreadableRecord::RecordedValue => 4,
        UnreadableRecord::RecordedCall => 5,
        UnreadableRecord::WaitAnswer => 6,
        UnreadableRecord::ValueToStore => 7,
        UnreadableRecord::EngineRow => 8,
    }
}

/// The event code of a target's kind. Pure.
pub const fn target_code(target: &DetailTarget) -> u8 {
    match target {
        DetailTarget::Task { .. } => 1,
        DetailTarget::Workflow { .. } => 2,
        DetailTarget::WorkflowVersion { .. } => 3,
    }
}

/// The event code of a step call. Pure.
pub const fn call_code(call: StepCallKind) -> u8 {
    match call {
        StepCallKind::RunStep => 1,
        StepCallKind::RunChild => 2,
        StepCallKind::RunInlineStep => 3,
        StepCallKind::RunDatabaseStep => 4,
        StepCallKind::Send => 5,
        StepCallKind::Start => 6,
        StepCallKind::SignalOrStart => 7,
        StepCallKind::GraphNode => 8,
        StepCallKind::Signal => 9,
        StepCallKind::RequestEnd => 10,
        StepCallKind::CommandWorkflowRun => 11,
        StepCallKind::CancelTaskRun => 12,
        StepCallKind::ReadOtherRun => 13,
        StepCallKind::WaitFirst => 14,
        StepCallKind::WaitAll => 15,
    }
}

/// The event code of a sent call. Pure.
pub const fn sent_call_code(call: SentCall) -> u8 {
    match call {
        SentCall::Send => 1,
        SentCall::Start => 2,
        SentCall::SignalOrStart => 3,
    }
}

/// The API text of a detail (`Quarantine.detail`): the reason's facts in
/// words, with the kept problems of a refused build. The one renderer of a
/// stored detail. Pure.
pub fn render_quarantine_detail(detail: &QuarantineDetail) -> String {
    use QuarantineDetail as D;
    match detail {
        D::WorkflowCodeRaised { place, message } => render_raised(*place, message),
        D::JournalMismatch {
            step_seq, cause, ..
        }
        | D::StepInputChanged {
            step_seq, cause, ..
        } => render_step_cause(*step_seq, cause),
        D::WakeUpCrashLimitReached {
            crash_count,
            crash_limit,
        } => render_crash_limit(*crash_count, *crash_limit),
        D::StepNotInDefinitions {
            step_seq,
            target,
            miss,
        } => render_missed_step(*step_seq, target, *miss),
        D::SegmentFull {
            step_seq,
            segment,
            step_limit,
        } => format!("step {step_seq}: segment {segment} reached its step limit of {step_limit}"),
        D::RecordUnreadable { record, cause } => render_unreadable(*record, cause),
        D::WakeUpEndNotRecorded { wake_up_generation } => {
            format!("the wake-up of generation {wake_up_generation} ended with no recorded end")
        }
        D::NewSegmentVersionNotRegistered { requested_version } => {
            render_refused_segment(*requested_version, "is not registered")
        }
        D::GraphBuildRefused {
            problem_count,
            problems,
        } => render_refused_build(*problem_count, problems),
        D::DurableSuspendSwallowed {
            suspended_step,
            next_call,
        } => render_swallowed_suspend(*suspended_step, *next_call),
        D::EndHookTargetNotInDefinitions { step_seq, target } => render_end_hook(*step_seq, target),
        D::StepStartDeploymentProblem {
            step_seq,
            call,
            deploy_code,
        } => render_start_problem(*step_seq, *call, *deploy_code),
        D::ObservedRunNotInDefinitions { step_seq, target } => render_observed(*step_seq, target),
        D::SentRunNotInDefinitions {
            step_seq,
            call,
            target,
        } => render_sent_run(*step_seq, *call, target),
        D::DatabaseStatementRefused {
            statement,
            sqlstate,
            message,
        } => render_refused_statement(statement, sqlstate, message),
        D::NewSegmentDropsBufferedSignal {
            requested_version,
            signal,
        } => render_dropped_signal(*requested_version, signal),
        D::NewSegmentChangesRunLimit { requested_version } => render_refused_segment(
            *requested_version,
            "has another run limit than the version of the run",
        ),
        D::ReturnTypeMismatch { message }
        | D::ReturnNotATaskResult { message }
        | D::ReturnValueNotStorable { message }
        | D::ReturnTextNotJson { message }
        | D::ResultDoesNotReadBack { message }
        | D::ResultRefusedByValueCodec { message } => message.as_str().to_owned(),
    }
}

/// The text of workflow code that raised. Pure.
fn render_raised(place: CodePlace, message: &DetailText) -> String {
    format!("{} raised: {}", place_words(place), message.as_str())
}

/// The text of a step that the replay refused. Pure.
fn render_step_cause(step_seq: i32, cause: &DetailText) -> String {
    format!("step {step_seq}: {}", cause.as_str())
}

/// The text of a record that did not read. Pure.
fn render_unreadable(record: UnreadableRecord, cause: &DetailText) -> String {
    format!("{} did not read: {}", record_words(record), cause.as_str())
}

/// The text of a run whose crash count reached the limit. Pure.
fn render_crash_limit(crash_count: i16, crash_limit: i16) -> String {
    format!("the wake-up crash count reached {crash_count}; the crash limit is {crash_limit}")
}

/// The text of a step whose target the version cannot run. Pure.
fn render_missed_step(step_seq: i32, target: &DetailTarget, miss: StepDefinitionMiss) -> String {
    format!(
        "step {step_seq} runs {}, which {}",
        target_words(target),
        miss_words(miss)
    )
}

/// The text of a step whose start met a problem of the deployment. Pure.
fn render_start_problem(step_seq: i32, call: StepCallKind, deploy_code: DeployCode) -> String {
    format!(
        "step {step_seq} ({}): {}",
        call_words(call),
        deploy_code.as_str()
    )
}

/// The text of an end hook on a target that is not registered. Pure.
fn render_end_hook(step_seq: i32, target: &DetailTarget) -> String {
    format!(
        "step {step_seq} declares an end hook on {}, which is not registered",
        target_words(target)
    )
}

/// The text of a step that reads a run of a definition that the version does not
/// list. Pure.
fn render_observed(step_seq: i32, target: &DetailTarget) -> String {
    format!(
        "step {step_seq} names a run of {}, which the version's observed_definitions do not list",
        target_words(target)
    )
}

/// The text of a recorded send or start on a target that is not registered.
/// Pure.
fn render_sent_run(step_seq: i32, call: SentCall, target: &DetailTarget) -> String {
    format!(
        "step {step_seq} ({}) names {}, which is not registered",
        sent_call_words(call),
        target_words(target)
    )
}

/// The text of a new segment on a version that does not accept the buffered
/// signal `signal`. Pure.
fn render_dropped_signal(requested_version: i16, signal: &DetailText) -> String {
    let rule = format!(
        "does not accept the signal `{}` that the run buffers",
        signal.as_str()
    );
    render_refused_segment(requested_version, &rule)
}

/// The text of a new segment that cannot run on the version that it names:
/// `rule` says what the version does. Pure.
fn render_refused_segment(requested_version: i16, rule: &str) -> String {
    format!("a new segment names version {requested_version}, which {rule}")
}

/// The text of a statement that the server refused. Pure.
fn render_refused_statement(
    statement: &DetailText,
    sqlstate: &SqlStateCode,
    message: &DetailText,
) -> String {
    format!(
        "the database refused the statement `{}` of Perennial with {sqlstate}: {}",
        statement.as_str(),
        message.as_str()
    )
}

/// The text of a refused build: the count and each kept problem. Pure.
fn render_refused_build(problem_count: u32, problems: &[DetailProblem]) -> String {
    let mut text = format!("the graph build has {problem_count} problem(s)");
    for problem in problems {
        text.push_str("; ");
        text.push_str(problem.code.as_str());
        text.push_str(": ");
        text.push_str(problem.text.as_str());
    }
    let more = (problem_count as usize).saturating_sub(problems.len());
    if more > 0 {
        text.push_str(&format!("; and {more} more"));
    }
    text
}

/// The text of a swallowed suspension. Pure.
fn render_swallowed_suspend(suspended_step: i32, next_call: NextCall) -> String {
    match next_call {
        NextCall::ContextCall { step_seq } => format!(
            "the body went on after the suspension of step {suspended_step}: it called step {step_seq}"
        ),
        NextCall::BodyReturned => format!(
            "the body went on after the suspension of step {suspended_step}: it returned"
        ),
    }
}

const fn place_words(place: CodePlace) -> &'static str {
    match place {
        CodePlace::DurableFunctionBody => "the durable function body",
        CodePlace::GraphBuilder => "the graph builder",
        CodePlace::RecordedFunction => "the compute function of a recorded value",
    }
}

const fn miss_words(miss: StepDefinitionMiss) -> &'static str {
    match miss {
        StepDefinitionMiss::NotRegistered => "is not registered",
        StepDefinitionMiss::NotListed => "the version's step_definitions do not list",
        StepDefinitionMiss::NotInCallCandidates => "is not in the call's among list",
    }
}

const fn record_words(record: UnreadableRecord) -> &'static str {
    match record {
        UnreadableRecord::RunInput => "the run's input",
        UnreadableRecord::StepInput => "the input of a step",
        UnreadableRecord::StepOutcome => "the outcome of a recorded step",
        UnreadableRecord::RecordedValue => "a recorded value",
        UnreadableRecord::RecordedCall => "the record of a recorded call",
        UnreadableRecord::WaitAnswer => "the answer of a wait",
        UnreadableRecord::ValueToStore => "a value to store",
        UnreadableRecord::EngineRow => "a row that Perennial keeps for the run",
    }
}

fn target_words(target: &DetailTarget) -> String {
    match target {
        DetailTarget::Task { name } => format!("the task {:?}", name.as_str()),
        DetailTarget::Workflow { name } => format!("the workflow {:?}", name.as_str()),
        DetailTarget::WorkflowVersion { name, version } => {
            format!("the workflow {:?} version {version}", name.as_str())
        }
    }
}

const fn call_words(call: StepCallKind) -> &'static str {
    match call {
        StepCallKind::RunStep => "run_step",
        StepCallKind::RunChild => "run_child",
        StepCallKind::RunInlineStep => "run_inline_step",
        StepCallKind::RunDatabaseStep => "run_database_step",
        StepCallKind::Send => "send",
        StepCallKind::Start => "start",
        StepCallKind::SignalOrStart => "signal_or_start",
        StepCallKind::GraphNode => "graph node",
        StepCallKind::Signal => "signal",
        StepCallKind::RequestEnd => "request_end",
        StepCallKind::CommandWorkflowRun => "command_workflow_run",
        StepCallKind::CancelTaskRun => "cancel_task_run",
        StepCallKind::ReadOtherRun => "read_other_run",
        StepCallKind::WaitFirst => "wait_first",
        StepCallKind::WaitAll => "wait_all",
    }
}

const fn sent_call_words(call: SentCall) -> &'static str {
    match call {
        SentCall::Send => "send",
        SentCall::Start => "start",
        SentCall::SignalOrStart => "signal_or_start",
    }
}

/// The event code of a deploy code: its position in the catalog order of
/// `DeployCode`, written out so that a new code changes no older number. Pure.
#[expect(
    clippy::too_many_lines,
    reason = "one arm for each deploy code: the arms are the numbering"
)]
pub const fn deploy_code_number(code: DeployCode) -> u8 {
    match code {
        DeployCode::DatabaseServerDiskFull => 1,
        DeployCode::DatabaseAuthenticationRefused => 2,
        DeployCode::DatabasePermissionDenied => 3,
        DeployCode::DatabaseSchemaObjectMissing => 4,
        DeployCode::DatabaseSchemaNewerThanClient => 5,
        DeployCode::DatabaseSchemaOlderThanClient => 6,
        DeployCode::DatabaseReadOnly => 7,
        DeployCode::DatabaseConfigurationLimitReached => 8,
        DeployCode::DatabaseDropped => 9,
        DeployCode::TaskNotRegistered => 10,
        DeployCode::WorkflowVersionNotRegistered => 11,
        DeployCode::NameNeverRegistered => 12,
        DeployCode::QueueNotRegistered => 13,
        DeployCode::QueueNotServedForTaskMode => 14,
        DeployCode::RetentionClassNotRegistered => 15,
        DeployCode::RunLimitNotRegistered => 16,
        DeployCode::RunLimitOfDefinitionDiffers => 17,
        DeployCode::ScheduleNotRegistered => 18,
        DeployCode::ScheduleTargetNotRegistered => 19,
        DeployCode::ClusterSettingsNotRegistered => 20,
        DeployCode::SendsAndStartsTurnedOff => 21,
        DeployCode::ClientClockSkewTooLarge => 22,
        DeployCode::ValueOverRegisteredLimit => 23,
        DeployCode::BatchTooLarge => 24,
        DeployCode::CallerConnectionOtherDatabase => 25,
        DeployCode::AppDatabaseReadRefused => 26,
        DeployCode::RunValueUnreadable => 27,
        DeployCode::RunErrorCodeUnknown => 28,
        DeployCode::ValueCodecRefused => 29,
        DeployCode::EndHookTargetMaximumReached => 30,
        DeployCode::DatabaseSchemaNotOwnChain => 31,
        DeployCode::DatabaseSchemaVersionDiffersFromClient => 32,
        DeployCode::DatabaseOfOtherClientFamily => 33,
        DeployCode::DatabaseConnectionSettingsUnreadable => 34,
        DeployCode::RunLimitDefinitionConflict => 35,
        DeployCode::TaskRunLimitConflict => 36,
        DeployCode::WorkflowFormConflict => 37,
        DeployCode::VersionDefinitionConflict => 38,
        DeployCode::ScheduleNameOwnedByData => 39,
        DeployCode::WorkerHostNameInvalid => 40,
        DeployCode::RegistryIdRangeExhausted => 41,
        DeployCode::WorkerPlacementNotOnLinux => 42,
        DeployCode::WorkerAllowedCpusUnreadable => 43,
        DeployCode::WorkerTooFewCoresForOwnCore => 44,
        DeployCode::WorkerCpuTopologyUnreadable => 45,
        DeployCode::WorkerThreadsUnlisted => 46,
        DeployCode::WorkerThreadsAboveMaximum => 47,
        DeployCode::WorkerThreadCpusRefused => 48,
        DeployCode::ChildStartHookFailed => 49,
        DeployCode::ChildBootAttemptsExhausted => 50,
        // 51 was `CHILD_SLOT_DEFECTS_REPEATED`. A stored detail can have it, so no code takes it again.
        DeployCode::ChildBaselineOverLimit => 52,
        DeployCode::SessionUrlKeepsNoSessionState => 53,
        DeployCode::AppDatabaseRelayListenNotDelivered => 54,
        DeployCode::ListenerSubscriptionLimitReached => 55,
        DeployCode::SchemaMigrationBlockedByOlderWorkers => 56,
        DeployCode::DatabaseDataCorrupted => 57,
        DeployCode::AppDatabaseIsEngineDatabase => 58,
        DeployCode::AppDatabaseOutboxSchemaOld => 59,
        DeployCode::DatabaseAuthorizationSpecificationInvalid => 60,
        DeployCode::DatabaseTableMissing => 61,
        DeployCode::DatabaseColumnMissing => 62,
        DeployCode::DatabaseFunctionMissing => 63,
        DeployCode::DatabaseSchemaMissing => 64,
        DeployCode::DatabaseInstallationNotRecorded => 65,
        DeployCode::DatabaseInstallationTableMissing => 66,
        // 67 was `WORKER_STOPPED_DURING_CHECK`. A stored detail can have it, so no code takes it again.
        DeployCode::DatabaseServerVersionUnsupported => 68,
        DeployCode::WakeUpRouteNotRegistered => 69,
        DeployCode::TaskNotQueued => 70,
        DeployCode::AppDatabaseOutboxOfAnotherInstallation => 71,
        DeployCode::DatabaseConnectionVariableRefused => 72,
        DeployCode::RunLimitWaitCycleWithAnotherBuild => 73,
        DeployCode::AppPreloadRefused => 74,
        DeployCode::ScheduleNameOwnedByOtherSet => 75,
        DeployCode::OptionsOfDefinitionDiffer => 76,
        DeployCode::DatabasePasswordMissing => 77,
        DeployCode::DatabaseAuthenticationFailedInClient => 78,
        DeployCode::DatabasePartitionMissing => 79,
        DeployCode::DatabaseSchemaHasNoUpgradePath => 80,
        DeployCode::DatabaseServerCertificateRefused => 81,
    }
}

#[cfg(test)]
#[path = "detail_tests.rs"]
pub(crate) mod tests;
