//! Run ids, run refs, run states, facts, answers of reads, and run events.
//!
//! A run is named by a ref. A ref holds no client and does no I/O. A task run, a durable-function run and a graph run
//! have three ref types, so a call that only one kind takes (`request_end`, `wait_output`) refuses the others at build
//! time. `of_id` makes a ref from the id alone: it names no definition, and its values are left encoded. A closed
//! family of facts with different data per member is one enum with a variant per member (an origin, an attempt end, a
//! fire, a run event).

use std::convert::Infallible;
use std::fmt;
use std::marker::PhantomData;
use std::str::FromStr;

use crate::code_sets::*;
use crate::definitions::{
    BuiltInCode, DefinitionRef, ExecutionKind, MatchKey, NoError, Signal, Value, WhenFull,
};
use crate::mirror::deploy_code_to_core;
use crate::outcomes::StepError;
use crate::reasons::*;
use crate::run_ops::{RerunSource, StoredError};
use crate::sealed::Sealed;
use perennial_core::catalog::DeployCausePasses;
use perennial_core::client::WorkerExitCode as CoreWorkerExitCode;
use perennial_core::definitions::WorkflowForm as CoreWorkflowForm;
use serde::de::DeserializeOwned;

mod json_form;

/// An instant (UTC).
pub type Timestamp = chrono::DateTime<chrono::Utc>;

/// An opaque id with one text form. The text is the canonical text of its core text form: `Display` writes it,
/// `FromStr` reads it (and refuses `TextFormMalformed`, `TextOfAnotherKind` or `TextFromNewerFormat`), and serde
/// writes and reads the same text.
macro_rules! opaque_id {
    ($($(#[$doc:meta])* $name:ident: $core:ty;)*) => {$(
        $(#[$doc])*
        #[derive(Clone, PartialEq, Eq, Hash)]
        pub struct $name {
            core: $core,
        }
        impl $name {
            /// The id of a core text form (zero heap allocation for fixed-size ids).
            pub(crate) fn of_text_form(core: $core) -> $name {
                $name { core }
            }
            /// Encodes the opaque canonical text form on demand.
            fn to_canonical_text(&self) -> String {
                crate::link::text_of(self.core.to_text())
            }
        }
        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("text", &self.to_canonical_text())
                    .finish()
            }
        }
        impl FromStr for $name {
            type Err = InvalidCall<ParseInvalid>;
            /// Refuses `TextFormMalformed`, `TextOfAnotherKind` or `TextFromNewerFormat`.
            fn from_str(text: &str) -> Result<$name, InvalidCall<ParseInvalid>> {
                match <$core>::parse(text) {
                    Ok(core) => Ok($name::of_text_form(core)),
                    Err(error) => Err(crate::link::invalid_parse_text(&error)),
                }
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.to_canonical_text())
            }
        }
        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.to_canonical_text())
            }
        }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = <String as serde::Deserialize>::deserialize(deserializer)?;
                text.parse::<$name>().map_err(serde::de::Error::custom)
            }
        }
    )*};
}

/// The way back from an id to its core text form, for each id that a call takes.
macro_rules! id_that_a_call_takes {
    ($($name:ident: $core:ty;)*) => {$(
        impl $name {
            /// The core text form of the id without base64/SHA-256 re-decoding.
            pub(crate) fn to_text_form(&self) -> $core {
                self.core.clone()
            }
        }
    )*};
}

use perennial_core::text_forms::{
    ChangeTokenText, ChildProcessIncidentIdText, FeedPositionText, PageCursorText,
    QuarantineIdText, TaskRunIdText, WorkerIdText, WorkflowRunIdText,
};

// An id has one text form: `Display` writes it, `FromStr` reads it (v9 `to_text` and `parse`).
opaque_id! {
    /// The id of a task run. Opaque.
    TaskRunId: TaskRunIdText;
    /// The id of a workflow run (a graph run or a durable-function run). Opaque.
    WorkflowRunId: WorkflowRunIdText;
    /// The id of one quarantine of a run. A quarantine id never becomes current again.
    QuarantineId: QuarantineIdText;
    /// The id of a worker.
    WorkerId: WorkerIdText;
    /// The id of one incident of a shared child process that died without a known culprit.
    ChildProcessIncidentId: ChildProcessIncidentIdText;
    /// A token of one seen change of a state or a published value; a later wait gives the next change after it.
    ChangeToken: ChangeTokenText;
    /// The position of one event in the event feed: the user never builds or reads it, only saves it and passes it
    /// back. It marks the place to resume from, one position per event.
    FeedPosition: FeedPositionText;
}

/// The cursor of the next page of a list.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PageCursor {
    // The canonical text form: a list call passes it to the core as `&str`, with no second encoding.
    text: String,
}

impl PageCursor {
    pub(crate) fn of_text_form(core: PageCursorText) -> PageCursor {
        PageCursor {
            text: crate::link::text_of(core.to_text()),
        }
    }

    pub(crate) fn to_text_form(&self) -> PageCursorText {
        match PageCursorText::parse(&self.text) {
            Ok(core) => core,
            Err(error) => crate::link::defect(
                "PageCursor".to_owned(),
                format!("a valid id did not parse back: {error}"),
            ),
        }
    }
}

impl FromStr for PageCursor {
    type Err = InvalidCall<ParseInvalid>;
    fn from_str(text: &str) -> Result<PageCursor, InvalidCall<ParseInvalid>> {
        match PageCursorText::parse(text) {
            Ok(core) => Ok(PageCursor::of_text_form(core)),
            Err(error) => Err(crate::link::invalid_parse_text(&error)),
        }
    }
}

impl fmt::Display for PageCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl serde::Serialize for PageCursor {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text)
    }
}

impl<'de> serde::Deserialize<'de> for PageCursor {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        text.parse::<PageCursor>().map_err(serde::de::Error::custom)
    }
}

id_that_a_call_takes! {
    TaskRunId: TaskRunIdText;
    WorkflowRunId: WorkflowRunIdText;
    QuarantineId: QuarantineIdText;
    WorkerId: WorkerIdText;
    ChangeToken: ChangeTokenText;
    FeedPosition: FeedPositionText;
}

/// The link of a trace id in a task detail of the web UI: `"https://traces.example.com/{trace_id}".parse::<TraceLink>()`.
/// The template is an `http` or `https` URL with one `{trace_id}`; another text refuses `TextFormMalformed`. `Display`
/// writes the template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceLink {
    pub(crate) template: perennial_core::web::TraceLinkTemplate,
}

impl FromStr for TraceLink {
    type Err = InvalidCall<ParseInvalid>;
    /// Refuses `TextFormMalformed`; the detail names the rule that does not hold.
    fn from_str(text: &str) -> Result<TraceLink, InvalidCall<ParseInvalid>> {
        match perennial_core::web::TraceLinkTemplate::parse(text) {
            Ok(template) => Ok(TraceLink { template }),
            Err(refused) => Err(crate::link::refused_parse(
                perennial_core::catalog::InvalidCallCode::TextFormMalformed,
                refused.to_string(),
            )),
        }
    }
}

impl fmt::Display for TraceLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.template.as_str())
    }
}

impl TaskRunId {
    pub(crate) fn of_core(id: perennial_core::refusal::TaskRunId) -> TaskRunId {
        TaskRunId::of_text_form(TaskRunIdText(id.uuid()))
    }
    pub(crate) fn to_core(&self) -> perennial_core::refusal::TaskRunId {
        perennial_core::refusal::TaskRunId::new(self.to_text_form().0)
    }
}

impl WorkflowRunId {
    pub(crate) fn of_core(id: perennial_core::refusal::WorkflowRunId) -> WorkflowRunId {
        WorkflowRunId::of_text_form(WorkflowRunIdText(id.uuid()))
    }
    pub(crate) fn to_core(&self) -> perennial_core::refusal::WorkflowRunId {
        perennial_core::refusal::WorkflowRunId::new(self.to_text_form().0)
    }
}

impl QuarantineId {
    pub(crate) fn of_core(id: perennial_core::operations::reads::QuarantineId) -> QuarantineId {
        QuarantineId::of_text_form(QuarantineIdText {
            event_seq: id.event_seq(),
            workflow_run_id: None,
        })
    }
    /// The id of a quarantine of the workflow run `run`: its text form names the run.
    pub(crate) fn of_core_in(
        run: &WorkflowRunId,
        id: perennial_core::operations::reads::QuarantineId,
    ) -> QuarantineId {
        QuarantineId::of_text_form(QuarantineIdText {
            event_seq: id.event_seq(),
            workflow_run_id: Some(run.to_core().uuid()),
        })
    }
    pub(crate) fn to_core(&self) -> perennial_core::operations::reads::QuarantineId {
        perennial_core::operations::reads::QuarantineId::from_event_seq(
            self.to_text_form().event_seq,
        )
    }
}

/// The worker of an attempt as its body sees it: the worker process that claimed it, or the test runtime that ran it
/// (no worker process claimed it, so it has no `WorkerId`). Python and TypeScript write this as the union
/// `WorkerId | RanOnTestRuntime`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AttemptWorker {
    Worker(WorkerId),
    RanOnTestRuntime,
}

impl WorkerId {
    pub(crate) fn of_core(core: WorkerIdText) -> WorkerId {
        WorkerId::of_text_form(core)
    }
    pub(crate) fn to_core(&self) -> WorkerIdText {
        self.to_text_form()
    }
}

impl ChildProcessIncidentId {
    pub(crate) fn of_core(core: ChildProcessIncidentIdText) -> ChildProcessIncidentId {
        ChildProcessIncidentId::of_text_form(core)
    }
}

impl ChangeToken {
    pub(crate) fn of_core(core: ChangeTokenText) -> ChangeToken {
        ChangeToken::of_text_form(core)
    }
    pub(crate) fn to_core(&self) -> ChangeTokenText {
        self.to_text_form()
    }
}

impl PageCursor {
    /// The cursor of the text that a list of the core gave.
    pub(crate) fn of_text(text: String) -> PageCursor {
        PageCursor { text }
    }
    pub(crate) fn of_core(core: &PageCursorText) -> PageCursor {
        PageCursor::of_text_form(core.clone())
    }
    /// The text of the cursor, which each list of the core reads with its own cursor type.
    pub(crate) fn as_text(&self) -> &str {
        &self.text
    }
}

impl FeedPosition {
    pub(crate) fn of_core(core: FeedPositionText) -> FeedPosition {
        FeedPosition::of_text_form(core)
    }
    pub(crate) fn to_core(&self) -> FeedPositionText {
        self.to_text_form()
    }
}

/// A stored value left encoded (a read through a ref made by `of_id`, or a parsed stored call).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedValue {
    pub text: String,
    pub size_bytes: u64,
}

/// The wire form of an encoded value is its JSON text, as stored (the form of `serde_json`).
impl serde::Serialize for EncodedValue {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let raw = serde_json::value::RawValue::from_string(self.text.clone())
            .map_err(serde::ser::Error::custom)?;
        raw.serialize(serializer)
    }
}
impl<'de> serde::Deserialize<'de> for EncodedValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        let text = raw.get().to_owned();
        let size_bytes = text.len() as u64;
        Ok(EncodedValue { text, size_bytes })
    }
}

/// The declared error's data existed and was erased: its codec key was destroyed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorDataErased;

/// The data of a declared error left encoded: no data, encoded data, or data erased because its codec key was
/// destroyed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncodedErrorData {
    NoData,
    Encoded(EncodedValue),
    Erased(ErrorDataErased),
}

/// A declared error left encoded: its code and its data state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedError {
    pub code: String,
    pub data: EncodedErrorData,
}

/// The wire form of an encoded error: `{"code": .., "data": ..}`, with `data` absent for no data
/// and `{"kind": "ERROR_DATA_ERASED"}` for erased data.
impl serde::Serialize for EncodedError {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        match &self.data {
            EncodedErrorData::NoData => {
                let mut state = serializer.serialize_struct("EncodedError", 1)?;
                state.serialize_field("code", &self.code)?;
                state.end()
            }
            EncodedErrorData::Encoded(value) => {
                let mut state = serializer.serialize_struct("EncodedError", 2)?;
                state.serialize_field("code", &self.code)?;
                state.serialize_field("data", value)?;
                state.end()
            }
            EncodedErrorData::Erased(_) => {
                let mut state = serializer.serialize_struct("EncodedError", 2)?;
                state.serialize_field("code", &self.code)?;
                state.serialize_field("data", &serde_json::json!({"kind": "ERROR_DATA_ERASED"}))?;
                state.end()
            }
        }
    }
}
/// Decode raw stored/wire error data JSON into [`EncodedErrorData`].
///
/// Matches Python and TypeScript:
/// - JSON `null` maps to [`EncodedErrorData::NoData`].
/// - Only an exact single-member object `{"kind":"ERROR_DATA_ERASED"}` (with no
///   duplicate keys) maps to [`EncodedErrorData::Erased`].
/// - Every other valid JSON value keeps its raw text as
///   [`EncodedErrorData::Encoded`].
pub(crate) fn encoded_error_data_of_raw(raw: &str) -> Result<EncodedErrorData, String> {
    let trimmed = raw.trim();
    if trimmed == "null" {
        return Ok(EncodedErrorData::NoData);
    }
    serde_json::value::RawValue::from_string(raw.to_owned()).map_err(|cause| cause.to_string())?;
    let is_erased = is_exact_erased_marker(raw);
    if is_erased {
        return Ok(EncodedErrorData::Erased(ErrorDataErased));
    }
    Ok(EncodedErrorData::Encoded(EncodedValue {
        text: raw.to_owned(),
        size_bytes: raw.len() as u64,
    }))
}

fn is_exact_erased_marker(raw: &str) -> bool {
    struct ErasedMarkerVisitor;

    impl<'de> serde::de::Visitor<'de> for ErasedMarkerVisitor {
        type Value = bool;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a JSON value")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
            let mut count: usize = 0;
            let mut matched = false;
            while let Some(key) = map.next_key::<String>()? {
                if count == 0 && key == "kind" {
                    let value = map.next_value::<serde_json::Value>()?;
                    matched = value.as_str() == Some("ERROR_DATA_ERASED");
                } else {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    matched = false;
                }
                count = count.saturating_add(1);
            }
            Ok(count == 1 && matched)
        }

        fn visit_bool<E: serde::de::Error>(self, _v: bool) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_i64<E: serde::de::Error>(self, _v: i64) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_u64<E: serde::de::Error>(self, _v: u64) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_f64<E: serde::de::Error>(self, _v: f64) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_str<E: serde::de::Error>(self, _v: &str) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_unit<E: serde::de::Error>(self) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<bool, A::Error> {
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(false)
        }
    }

    let mut deserializer = serde_json::Deserializer::from_str(raw);
    serde::Deserializer::deserialize_any(&mut deserializer, ErasedMarkerVisitor).unwrap_or(false)
}

impl<'de> serde::Deserialize<'de> for EncodedError {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Parts {
            code: String,
            data: Option<Box<serde_json::value::RawValue>>,
        }
        let parts = Parts::deserialize(deserializer)?;
        let data = match parts.data {
            None => EncodedErrorData::NoData,
            Some(raw) => encoded_error_data_of_raw(raw.get()).map_err(serde::de::Error::custom)?,
        };
        Ok(EncodedError {
            code: parts.code,
            data,
        })
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Run refs
// ---------------------------------------------------------------------------------------------------------------------

/// `CamelCase` as `SCREAMING_SNAKE_CASE`: the text of a code word.
pub(crate) fn screaming(camel: &str) -> String {
    let mut text = String::with_capacity(camel.len() + 4);
    for (index, letter) in camel.chars().enumerate() {
        if letter.is_ascii_uppercase() && index > 0 {
            text.push('_');
        }
        text.push(letter.to_ascii_uppercase());
    }
    text
}

/// A run ref as the target of a call: what each call answers for its run kind. Implemented by [`TaskRunRef`],
/// [`DurableRunRef`] and [`GraphRunRef`] only.
#[expect(
    private_bounds,
    reason = "a program cannot call the methods of the private supertrait `RerunSource`, which give types of the core"
)]
pub trait RunRef:
    'static
    + Sealed
    + crate::run_ops::RerunSource
    + crate::run_ops::RunOps<
        OpsIn = <Self as RunRef>::Input,
        OpsOut = <Self as RunRef>::Output,
        OpsFail = <Self as RunRef>::Error,
        OpsEnd = <Self as RunRef>::EndReason,
        OpsCode = <Self as RunRef>::StateCode,
        OpsFacts = <Self as RunRef>::Facts,
        OpsHow = <Self as RunRef>::CancelHow,
        OpsCancel = <Self as RunRef>::CancelReason,
        OpsChangeEnd = <Self as RunRef>::ChangeOfEndReason,
        OpsStep = <Self as RunRef>::StepOutcome,
    >
    + Clone
    + fmt::Debug
    + Send
    + Sync
{
    type Id: fmt::Display + fmt::Debug + Clone;
    type Input;
    type Output;
    /// The declared errors of the run ([`NoError`] for a graph).
    type Error;
    /// The reasons of `NotCompleted` when the run is waited for (`wait`, `ChangeOf::end`, a run end hook).
    type EndReason;
    /// The reasons of `NotCompleted` when the run is a step or a child of a durable function.
    type ChildEndReason;
    /// The reasons of `NotCompleted` when the run is a node of a graph.
    type NodeEndReason;
    type StateCode: Copy + fmt::Debug;
    type Facts;
    /// How a cancel treats running work: [`CancelScope`] for a task run, [`RunningSteps`] for a workflow run.
    type CancelHow: Send;
    /// The reasons of a `cancel` of the client.
    type CancelReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of a `cancel` of a task body's no-wait app.
    type NoWaitCancelReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of a `cancel` of a durable body (recorded).
    type RecordedCancelReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of `NotRerun`: `TaskRerunReason` or `WorkflowRerunReason`.
    type RerunReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of `NotRerun` of a keyed rerun: `KeyedTaskRerunReason` or `KeyedWorkflowRerunReason`.
    type KeyedRerunReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of `NotRerun` of a `repeat` of a lost rerun.
    type RepeatRerunReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of `NotRerun` of a `repeat` of a lost keyed rerun.
    type RepeatKeyedRerunReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of an unkeyed rerun in a caller transaction (written in it).
    type TransactionRerunReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of `ChangeOf::end` of this run (a task run can run inside a wake-up).
    type ChangeOfEndReason: Reason + crate::refusal_map::FromAnyRefusal + 'static;
    /// The outcome of this run as a step of a workflow run, as `app.step` reads it.
    type StepOutcome;
    fn id(&self) -> &Self::Id;
}

/// A workflow run ref: a durable-function run or a graph run. Signals, `pause`, `resume`, `unblock`, `fail`, the
/// state waits and the step reads take both.
pub trait WorkflowRef:
    RunRef<Id = WorkflowRunId, StateCode = WorkflowRunStateCode, Facts = WorkflowRunFacts>
    + crate::run_ops::WorkflowOps
{
    /// The reasons of `steps`: a graph run adds `GraphNotBuiltYet`.
    type StepsReadReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of `step`: a step number of a durable function, a node of a graph.
    type StepReadReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// The reasons of `step_end_hooks`.
    type StepEndHooksReadReason: Reason + crate::refusal_map::FromAnyRefusal;
    /// How a step read names a step: a 1-based step number (a durable function, at most 2,147,483,647) or a node id
    /// (a graph).
    // A step read takes the address of its form, so a node id on a
    // durable-function run (v9: `NodeIdOnDurableFunctionRun`) does not compile.
    type Step: crate::run_ops::IntoStepAddress;
}

/// A definition fact of a run reference: known from its definition or read, or `NotKnown` for an id-only ref.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefFact<T> {
    Known(T),
    NotKnown,
}

impl<T> RefFact<T> {
    /// The known value, or `None` when the ref does not carry it.
    pub fn known(self) -> Option<T> {
        match self {
            Self::Known(value) => Some(value),
            Self::NotKnown => None,
        }
    }

    pub fn is_known(&self) -> bool {
        matches!(self, Self::Known(_))
    }
}

/// A task run of one task: its id and the types of its input, value and declared errors.
pub struct TaskRunRef<In, T, E> {
    id: TaskRunId,
    task_name: Option<String>,
    types: PhantomData<fn() -> (In, T, E)>,
}

/// A run of one durable function.
pub struct DurableRunRef<In, T, E> {
    id: WorkflowRunId,
    workflow_name: Option<String>,
    workflow_version: Option<u16>,
    types: PhantomData<fn() -> (In, T, E)>,
}

/// A run of one graph. A graph declares no error.
pub struct GraphRunRef<In, T> {
    id: WorkflowRunId,
    workflow_name: Option<String>,
    workflow_version: Option<u16>,
    types: PhantomData<fn() -> (In, T)>,
}

macro_rules! ref_common {
    ($name:ident < $($param:ident),* >, $id:ty) => {
        impl<$($param),*> $name<$($param),*> {
            pub fn id(&self) -> &$id {
                &self.id
            }
        }
        impl<$($param),*> fmt::Debug for $name<$($param),*> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.id)
            }
        }
        impl<$($param),*> Sealed for $name<$($param),*> {}
    };
}

// ---------------------------------------------------------------------------------------------------------------------
// Clone and equality of the refs
// ---------------------------------------------------------------------------------------------------------------------

impl<In, T, E> Clone for TaskRunRef<In, T, E> {
    fn clone(&self) -> Self {
        TaskRunRef {
            id: self.id.clone(),
            task_name: self.task_name.clone(),
            types: PhantomData,
        }
    }
}

impl<In, T, E> Clone for DurableRunRef<In, T, E> {
    fn clone(&self) -> Self {
        DurableRunRef {
            id: self.id.clone(),
            workflow_name: self.workflow_name.clone(),
            workflow_version: self.workflow_version,
            types: PhantomData,
        }
    }
}

impl<In, T> Clone for GraphRunRef<In, T> {
    fn clone(&self) -> Self {
        GraphRunRef {
            id: self.id.clone(),
            workflow_name: self.workflow_name.clone(),
            workflow_version: self.workflow_version,
            types: PhantomData,
        }
    }
}

impl<In, T, E> PartialEq for TaskRunRef<In, T, E> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.task_name == other.task_name
    }
}

impl<In, T, E> PartialEq for DurableRunRef<In, T, E> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.workflow_name == other.workflow_name
            && self.workflow_version == other.workflow_version
    }
}

impl<In, T> PartialEq for GraphRunRef<In, T> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.workflow_name == other.workflow_name
            && self.workflow_version == other.workflow_version
    }
}

ref_common!(TaskRunRef<In, T, E>, TaskRunId);
ref_common!(DurableRunRef<In, T, E>, WorkflowRunId);
ref_common!(GraphRunRef<In, T>, WorkflowRunId);

impl<In, T, E> TaskRunRef<In, T, E> {
    /// A ref of the task `task_name` for the run `id`.
    pub(crate) fn of_parts(id: TaskRunId, task_name: String) -> TaskRunRef<In, T, E> {
        TaskRunRef {
            id,
            task_name: Some(task_name),
            types: PhantomData,
        }
    }

    pub(crate) fn task_name_str(&self) -> &str {
        self.task_name.as_deref().unwrap_or("")
    }

    /// A ref from the id alone with any phantom type parameters (for `text.parse::<AnyHeldCall>()` of a `TaskById` call).
    pub(crate) fn of_id_any(id: TaskRunId) -> TaskRunRef<In, T, E> {
        TaskRunRef {
            id,
            task_name: None,
            types: PhantomData,
        }
    }

    pub(crate) fn run_id(&self) -> RunId {
        RunId::Task(self.id.clone())
    }

    /// A ref of the same task, with the same readers, for the task run `id`. A workflow run id is a defect.
    pub(crate) fn with_run_id(&self, id: &RunId) -> TaskRunRef<In, T, E> {
        match id {
            RunId::Task(id) => TaskRunRef {
                id: id.clone(),
                task_name: self.task_name.clone(),
                types: PhantomData,
            },
            RunId::Workflow(id) => crate::link::defect(
                "run ref".to_owned(),
                format!(
                    "the workflow run {id} was given to a ref of the task {}",
                    self.task_name_str()
                ),
            ),
        }
    }
}

impl<In, T, E> TaskRunRef<In, T, E> {
    pub fn task_name(&self) -> RefFact<&str> {
        match self.task_name.as_deref() {
            Some(name) => RefFact::Known(name),
            None => RefFact::NotKnown,
        }
    }
}

impl TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
    /// A ref from the id alone: no definition check, values left encoded.
    pub fn of_id(id: TaskRunId) -> TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
        TaskRunRef {
            id,
            task_name: None,
            types: PhantomData,
        }
    }
}

impl<In, T, E> DurableRunRef<In, T, E> {
    /// A ref of the durable function `workflow_name` version `workflow_version` for the run `id`.
    pub(crate) fn of_parts(
        id: WorkflowRunId,
        workflow_name: String,
        workflow_version: u16,
    ) -> DurableRunRef<In, T, E> {
        DurableRunRef::of_name(id, workflow_name, Some(workflow_version))
    }

    /// A ref of the durable function `workflow_name` for the run `id`. `None`: the version of the run is not known.
    pub(crate) fn of_name(
        id: WorkflowRunId,
        workflow_name: String,
        workflow_version: Option<u16>,
    ) -> DurableRunRef<In, T, E> {
        DurableRunRef {
            id,
            workflow_name: Some(workflow_name),
            workflow_version,
            types: PhantomData,
        }
    }

    pub(crate) fn workflow_name_str(&self) -> &str {
        self.workflow_name.as_deref().unwrap_or("")
    }

    pub(crate) fn workflow_version_opt(&self) -> Option<u16> {
        self.workflow_version
    }

    pub(crate) fn run_id(&self) -> RunId {
        RunId::Workflow(self.id.clone())
    }

    /// A ref from the id alone with any phantom type parameters (for `text.parse::<AnyHeldCall>()` of a `WorkflowById` call).
    pub(crate) fn of_id_any(id: WorkflowRunId) -> DurableRunRef<In, T, E> {
        DurableRunRef {
            id,
            workflow_name: None,
            workflow_version: None,
            types: PhantomData,
        }
    }

    /// A ref of the same durable function, with the same readers, for the workflow run `id`.
    pub(crate) fn with_run_id(&self, id: &RunId) -> DurableRunRef<In, T, E> {
        match id {
            RunId::Workflow(id) => DurableRunRef {
                id: id.clone(),
                workflow_name: self.workflow_name.clone(),
                workflow_version: self.workflow_version,
                types: PhantomData,
            },
            RunId::Task(id) => crate::link::defect(
                "run ref".to_owned(),
                format!(
                    "the task run {id} was given to a ref of the workflow {}",
                    self.workflow_name_str()
                ),
            ),
        }
    }
}

impl<In, T, E> DurableRunRef<In, T, E> {
    pub fn workflow_name(&self) -> RefFact<&str> {
        match self.workflow_name.as_deref() {
            Some(name) => RefFact::Known(name),
            None => RefFact::NotKnown,
        }
    }
    pub fn workflow_version(&self) -> RefFact<u16> {
        match self.workflow_version {
            Some(version) => RefFact::Known(version),
            None => RefFact::NotKnown,
        }
    }
}

impl<In, T> GraphRunRef<In, T> {
    /// A ref of the graph `workflow_name` version `workflow_version` for the run `id`.
    pub(crate) fn of_parts(
        id: WorkflowRunId,
        workflow_name: String,
        workflow_version: u16,
    ) -> GraphRunRef<In, T> {
        GraphRunRef::of_name(id, workflow_name, Some(workflow_version))
    }

    /// A ref of the graph `workflow_name` for the run `id`. `None`: the version of the run is not known.
    pub(crate) fn of_name(
        id: WorkflowRunId,
        workflow_name: String,
        workflow_version: Option<u16>,
    ) -> GraphRunRef<In, T> {
        GraphRunRef {
            id,
            workflow_name: Some(workflow_name),
            workflow_version,
            types: PhantomData,
        }
    }

    pub(crate) fn workflow_name_str(&self) -> &str {
        self.workflow_name.as_deref().unwrap_or("")
    }

    pub(crate) fn workflow_version_opt(&self) -> Option<u16> {
        self.workflow_version
    }

    pub(crate) fn run_id(&self) -> RunId {
        RunId::Workflow(self.id.clone())
    }

    /// A ref from the id alone with any phantom type parameters (for `text.parse::<AnyHeldCall>()` of a `WorkflowById` call).
    pub(crate) fn of_id_any(id: WorkflowRunId) -> GraphRunRef<In, T> {
        GraphRunRef {
            id,
            workflow_name: None,
            workflow_version: None,
            types: PhantomData,
        }
    }

    /// A ref of the same graph, with the same readers, for the workflow run `id`.
    pub(crate) fn with_run_id(&self, id: &RunId) -> GraphRunRef<In, T> {
        match id {
            RunId::Workflow(id) => GraphRunRef {
                id: id.clone(),
                workflow_name: self.workflow_name.clone(),
                workflow_version: self.workflow_version,
                types: PhantomData,
            },
            RunId::Task(id) => crate::link::defect(
                "run ref".to_owned(),
                format!(
                    "the task run {id} was given to a ref of the workflow {}",
                    self.workflow_name_str()
                ),
            ),
        }
    }
}

impl<In, T> GraphRunRef<In, T> {
    pub fn workflow_name(&self) -> RefFact<&str> {
        match self.workflow_name.as_deref() {
            Some(name) => RefFact::Known(name),
            None => RefFact::NotKnown,
        }
    }
    pub fn workflow_version(&self) -> RefFact<u16> {
        match self.workflow_version {
            Some(version) => RefFact::Known(version),
            None => RefFact::NotKnown,
        }
    }
}

// A ref by id names the form it expects; a call through a ref of the wrong form answers
// `RunOfAnotherDefinition` (its `found` names the workflow).
impl DurableRunRef<EncodedValue, EncodedValue, EncodedError> {
    /// A ref from the id alone, for a durable-function run: it names no workflow, and its values are left encoded. A
    /// read, a wait or a rerun by it of a graph run answers `RunOfAnotherDefinition`.
    pub fn of_id(id: WorkflowRunId) -> DurableRunRef<EncodedValue, EncodedValue, EncodedError> {
        DurableRunRef {
            id,
            workflow_name: None,
            workflow_version: None,
            types: PhantomData,
        }
    }
}

impl GraphRunRef<EncodedValue, EncodedValue> {
    /// A ref from the id alone, for a graph run: it names no workflow, and its values are left encoded. A read, a wait
    /// or a rerun by it of a durable-function run answers `RunOfAnotherDefinition`.
    pub fn of_id(id: WorkflowRunId) -> GraphRunRef<EncodedValue, EncodedValue> {
        GraphRunRef {
            id,
            workflow_name: None,
            workflow_version: None,
            types: PhantomData,
        }
    }
}

impl<In: DeserializeOwned + 'static, T: DeserializeOwned + 'static, E: StoredError + 'static> RunRef
    for TaskRunRef<In, T, E>
{
    type Id = TaskRunId;
    type Input = In;
    type Output = T;
    type Error = E;
    type EndReason = TaskRunEndReason;
    type ChildEndReason = StepEndReason;
    type NodeEndReason = NodeEndReason;
    type StateCode = TaskRunStateCode;
    type Facts = TaskRunFacts;
    type CancelHow = CancelScope;
    type CancelReason = TaskCancelReason;
    type NoWaitCancelReason = NoWaitTaskCancelReason;
    type RecordedCancelReason = RecordedTaskCancelReason;
    type RerunReason = TaskRerunReason;
    type KeyedRerunReason = KeyedTaskRerunReason;
    type RepeatRerunReason = RepeatTaskRerunReason;
    type RepeatKeyedRerunReason = RepeatKeyedTaskRerunReason;
    type TransactionRerunReason = TxTaskRerunReason;
    type ChangeOfEndReason = ChangeOfTaskEndReason;
    type StepOutcome = Result<T, StepError<E, NodeEndReason>>;
    fn id(&self) -> &TaskRunId {
        &self.id
    }
}

impl<In, T, E> RerunSource for TaskRunRef<In, T, E> {
    fn rerun_task_name(&self) -> Option<&str> {
        self.task_name.as_deref()
    }
}

impl<In: DeserializeOwned + 'static, T: DeserializeOwned + 'static, E: StoredError + 'static> RunRef
    for DurableRunRef<In, T, E>
{
    type Id = WorkflowRunId;
    type Input = In;
    type Output = T;
    type Error = E;
    type EndReason = DurableRunEndReason;
    type ChildEndReason = DurableChildEndReason;
    type NodeEndReason = NodeEndReason;
    type StateCode = WorkflowRunStateCode;
    type Facts = WorkflowRunFacts;
    type CancelHow = RunningSteps;
    type CancelReason = WorkflowCommandReason;
    type NoWaitCancelReason = NoWaitWorkflowCommandReason;
    type RecordedCancelReason = RecordedWorkflowCommandReason;
    type RerunReason = WorkflowRerunReason;
    type KeyedRerunReason = KeyedWorkflowRerunReason;
    type RepeatRerunReason = RepeatWorkflowRerunReason;
    type RepeatKeyedRerunReason = RepeatKeyedWorkflowRerunReason;
    type TransactionRerunReason = TxWorkflowRerunReason;
    type ChangeOfEndReason = ChangeOfWorkflowEndReason;
    type StepOutcome = Result<T, StepError<E, ChildStepEndReason>>;
    fn id(&self) -> &WorkflowRunId {
        &self.id
    }
}

impl<In, T, E> RerunSource for DurableRunRef<In, T, E> {
    fn rerun_workflow_target(&self) -> Option<(&str, u16, CoreWorkflowForm)> {
        self.workflow_name
            .as_deref()
            .zip(self.workflow_version)
            .map(|(name, version)| (name, version, CoreWorkflowForm::DurableFunction))
    }
    fn rerun_workflow_form(&self) -> Option<CoreWorkflowForm> {
        Some(CoreWorkflowForm::DurableFunction)
    }
}

impl<In: DeserializeOwned + 'static, T: DeserializeOwned + 'static> RunRef for GraphRunRef<In, T> {
    type Id = WorkflowRunId;
    type Input = In;
    type Output = T;
    type Error = NoError;
    type EndReason = GraphRunEndReason;
    type ChildEndReason = GraphChildEndReason;
    type NodeEndReason = GraphNodeEndReason;
    type StateCode = WorkflowRunStateCode;
    type Facts = WorkflowRunFacts;
    type CancelHow = RunningSteps;
    type CancelReason = WorkflowCommandReason;
    type NoWaitCancelReason = NoWaitWorkflowCommandReason;
    type RecordedCancelReason = RecordedWorkflowCommandReason;
    type RerunReason = WorkflowRerunReason;
    type KeyedRerunReason = KeyedWorkflowRerunReason;
    type RepeatRerunReason = RepeatWorkflowRerunReason;
    type RepeatKeyedRerunReason = RepeatKeyedWorkflowRerunReason;
    type TransactionRerunReason = TxWorkflowRerunReason;
    type ChangeOfEndReason = ChangeOfWorkflowEndReason;
    type StepOutcome = Result<T, StepError<NoError, GraphChildStepEndReason>>;
    fn id(&self) -> &WorkflowRunId {
        &self.id
    }
}

impl<In, T> RerunSource for GraphRunRef<In, T> {
    fn rerun_workflow_target(&self) -> Option<(&str, u16, CoreWorkflowForm)> {
        self.workflow_name
            .as_deref()
            .zip(self.workflow_version)
            .map(|(name, version)| (name, version, CoreWorkflowForm::Graph))
    }
    fn rerun_workflow_form(&self) -> Option<CoreWorkflowForm> {
        Some(CoreWorkflowForm::Graph)
    }
}

impl<In: DeserializeOwned + 'static, T: DeserializeOwned + 'static, E: StoredError + 'static>
    WorkflowRef for DurableRunRef<In, T, E>
{
    type StepsReadReason = PageReadReason;
    type StepReadReason = DurableStepReadReason;
    type StepEndHooksReadReason = DurableStepEndHooksReadReason;
    type Step = u32;
}
impl<In: DeserializeOwned + 'static, T: DeserializeOwned + 'static> WorkflowRef
    for GraphRunRef<In, T>
{
    type StepsReadReason = GraphStepsReadReason;
    type StepReadReason = GraphStepReadReason;
    type StepEndHooksReadReason = GraphStepEndHooksReadReason;
    type Step = String;
}

/// What a step read names: the definition that the step runs ([`DefinitionRef`]), or the signal that a signal wait node
/// of a graph waits for (a [`Signal`] with no reply). `W`: the ref of the run that holds the step. Sealed.
pub trait StepReadDefinition<W>:
    Sealed + crate::run_ops::StepReadOps<<Self as StepReadDefinition<W>>::Outcome>
{
    /// How the step ends.
    type Outcome;
}

impl<R> Sealed for DefinitionRef<R> {}
impl<W: WorkflowRef, R: RunRef> StepReadDefinition<W> for DefinitionRef<R> {
    type Outcome = R::StepOutcome;
}
impl<P, R, M> Sealed for Signal<P, R, M> {}
// Only a graph has signal wait nodes, so a step read of a durable-function run with a signal does not compile.
impl<In, T, P: Value, M: MatchKey> StepReadDefinition<GraphRunRef<In, T>>
    for Signal<P, Infallible, M>
{
    type Outcome = Result<P, StepError<NoError, SignalWaitEndReason>>;
}

/// How a run of `R` ends, as a wait, `ChangeOf::end` or a run end hook sees it: its value, or `StepError` (a declared
/// error or `NotCompleted` with the reasons of its kind).
pub type RunOutcome<R> =
    Result<<R as RunRef>::Output, StepError<<R as RunRef>::Error, <R as RunRef>::EndReason>>;

/// How a run of `R` ends as a child of a durable function (`ctx.run_child`): the reasons of a child step.
pub type ChildOutcome<R> =
    Result<<R as RunRef>::Output, StepError<<R as RunRef>::Error, <R as RunRef>::ChildEndReason>>;

// ---------------------------------------------------------------------------------------------------------------------
// Run ends, states and facts
// ---------------------------------------------------------------------------------------------------------------------

/// How a run ended (a task run or a workflow run).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunEndKind {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
}

/// The wire form of a run end is its code text (`"COMPLETED"`, `"FAILED"`, `"CANCELLED"`, `"DEADLINE_PASSED"`).
impl serde::Serialize for RunEndKind {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&screaming(&format!("{self:?}")))
    }
}
impl<'de> serde::Deserialize<'de> for RunEndKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        match text.as_str() {
            "COMPLETED" => Ok(RunEndKind::Completed),
            "FAILED" => Ok(RunEndKind::Failed),
            "CANCELLED" => Ok(RunEndKind::Cancelled),
            "DEADLINE_PASSED" => Ok(RunEndKind::DeadlinePassed),
            other => Err(serde::de::Error::custom(format!(
                "`{other}` is not a run end kind"
            ))),
        }
    }
}

/// How a workflow step ended, as its step end hook sees it: the run end kinds, or `ChildKeptRunning` (the parent run
/// ended and left the step's child run, which keeps running).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepEndKind {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
    ChildKeptRunning,
}

/// Why a workflow run failed when its code returned no declared error, as a run end event names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowFailureCause {
    FailedByOperator,
    FailedByRun,
    /// A graph run ended because its end join was not met.
    EndJoinNotMet,
}

code_text!(WorkflowFailureCause);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskRunStateCode {
    Waiting,
    /// A step task run that waits for its workflow run to be active again.
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowRunStateCode {
    Active,
    Paused,
    Quarantined,
    QuarantinedWhilePaused,
    Ending,
    QuarantinedWhileEnding,
    Ended,
}

impl fmt::Display for TaskRunStateCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl fmt::Display for WorkflowRunStateCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// The state of a run of either kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunStateCode {
    Task(TaskRunStateCode),
    Workflow(WorkflowRunStateCode),
}

impl fmt::Display for RunStateCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task(state) => write!(f, "{state}"),
            Self::Workflow(state) => write!(f, "{state}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowCommand {
    Pause,
    Resume,
    Unblock,
    Fail,
    Cancel,
    RequestEnd,
    MoveToVersion,
}

/// Where a limited run stands with its run limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitPlace {
    NoRunLimit,
    HoldsPlace,
    WaitsForPlace,
    /// A delayed or caller-transaction run that asks for a place when it becomes due.
    ArrivesWhenDue,
    /// A limited run that ended and gave its place back.
    PlaceReleased,
}

/// The idempotency key of a run.
// "no key" is a named state (v9: `Option<RunKey>` with `None` for no key).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RunKey {
    /// The run was made with no idempotency key.
    NotKeyed,
    /// The key text.
    Value(String),
    /// The codec key of its run tree was destroyed, so the key text is gone.
    Erased,
}

/// The runs that `limits().list_runs` lists: runs that hold a place under the limit or runs that wait for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitRole {
    HoldsPlace,
    WaitsForPlace,
}

/// What made a run.
#[derive(Debug, Clone, PartialEq)]
pub enum Origin {
    /// A caller outside every run sent or started it.
    SentByCaller,
    /// A schedule fired it.
    ScheduledFire {
        schedule: String,
        fire_time: Timestamp,
    },
    /// A run's code sent or started it: a workflow run (`step`: the step that made it, when it is a step), or a task
    /// run whose attempt sent or started it through `attempt.app()` (`step` is `None`).
    SentByRun { run_id: RunId, step: Option<u32> },
    /// A rerun of `source`.
    RerunOf { source: RunId },
    /// An end hook of the run `run_id` (`step`: the step whose end started it; `None`: the run's end).
    EndHookOf {
        run_id: WorkflowRunId,
        step: Option<u32>,
    },
}

/// Where a task run is in its life, with its facts. `state` holds the end once the run ended.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TaskRunFacts {
    pub state: TaskRunState,
    pub task_name: String,
    pub queue: TaskRunQueue,
    pub origin: Origin,
    pub sent_at: Timestamp,
    pub due_at: Timestamp,
    /// The latest time at which the first attempt, or every attempt, may begin; `None`: no bound.
    pub start_by: Option<Timestamp>,
    pub idempotency_key: RunKey,
    pub operation_key: String,
    pub priority: u8,
    pub limit_place: LimitPlace,
    pub trace_id: Option<String>,
}

// A run-state read is a closed union by state; the end, the
// quarantine and the pause reason exist only inside the states that have them.
/// The state of a task run: open (with its state code), or ended (with its end).
#[derive(Debug, Clone, PartialEq)]
pub enum TaskRunState {
    Open(TaskRunOpen),
    Ended(RunEnded),
}

impl fmt::Display for TaskRunState {
    /// The text form: `OPEN <code>` or `ENDED <end>` (`OPEN RUNNING`, `ENDED COMPLETED`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open(open) => write!(f, "OPEN {}", screaming(&format!("{:?}", open.code))),
            Self::Ended(ended) => write!(f, "ENDED {}", screaming(&format!("{:?}", ended.end))),
        }
    }
}

/// A task run that has not ended.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TaskRunOpen {
    pub code: TaskRunOpenCode,
}

/// The state code of an open task run: a `TaskRunStateCode` other than `Ended`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskRunOpenCode {
    Waiting,
    /// A step task run that waits for its workflow run to be active again.
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
}

/// A run that ended: the one place where an end exists in a state read.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RunEnded {
    pub end: RunEndKind,
}

/// Where a task run waits for a worker: on a named queue, or nowhere because it is an inline or a database step of a
/// workflow run (it runs in the wake-up of that run).
#[derive(Debug, Clone, PartialEq)]
pub enum TaskRunQueue {
    OnQueue(OnQueue),
    InlineStepRun,
    DatabaseStepRun,
}

/// The queue of a task run.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct OnQueue {
    pub name: String,
}

/// The state of a workflow run, with the data that only that state has.
#[derive(Debug, Clone, PartialEq)]
pub enum WorkflowRunState {
    Open(WorkflowRunOpen),
    Paused(WorkflowRunPaused),
    Quarantined(WorkflowRunQuarantined),
    QuarantinedWhilePaused(WorkflowRunQuarantinedWhilePaused),
    Ended(RunEnded),
}

impl fmt::Display for WorkflowRunState {
    /// The text form: `OPEN <code>`, `PAUSED <reason>`, `<code> <quarantine reason>`, `QUARANTINED_WHILE_PAUSED
    /// <quarantine reason> <pause reason>` or `ENDED <end>` (`OPEN ACTIVE`, `QUARANTINED_WHILE_ENDING JOURNAL_MISMATCH`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open(open) => write!(f, "OPEN {}", screaming(&format!("{:?}", open.code))),
            Self::Paused(paused) => write!(
                f,
                "PAUSED {}",
                screaming(&format!("{:?}", paused.pause_reason))
            ),
            Self::Quarantined(quarantined) => write!(
                f,
                "{} {}",
                screaming(&format!("{:?}", quarantined.code)),
                screaming(&format!("{:?}", quarantined.quarantine.reason)),
            ),
            Self::QuarantinedWhilePaused(both) => write!(
                f,
                "QUARANTINED_WHILE_PAUSED {} {}",
                screaming(&format!("{:?}", both.quarantine.reason)),
                screaming(&format!("{:?}", both.pause_reason)),
            ),
            Self::Ended(ended) => write!(f, "ENDED {}", screaming(&format!("{:?}", ended.end))),
        }
    }
}

/// A workflow run that runs (`Active`) or is ending (`Ending`).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkflowRunOpen {
    pub code: WorkflowRunOpenCode,
}

/// The state code of an open workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowRunOpenCode {
    Active,
    Ending,
}

/// A paused workflow run; `pause_reason` says who paused it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkflowRunPaused {
    pub pause_reason: PauseReason,
}

/// A quarantined workflow run that was running (`Quarantined`) or ending (`QuarantinedWhileEnding`); `unblock`
/// returns it there.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkflowRunQuarantined {
    pub code: WorkflowRunQuarantinedCode,
    pub quarantine: Quarantine,
}

/// The state code of a quarantined workflow run that was not paused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowRunQuarantinedCode {
    Quarantined,
    QuarantinedWhileEnding,
}

/// A quarantined workflow run that was paused; `unblock` returns it to paused with `pause_reason`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkflowRunQuarantinedWhilePaused {
    pub quarantine: Quarantine,
    pub pause_reason: PauseReason,
}

/// The state code of a state, for the list filters (`TaskRunStateCode`, `WorkflowRunStateCode`).
macro_rules! code_into {
    ($($part:ident => $whole:ident { $($variant:ident),* });* $(;)?) => {$(
        impl From<$part> for $whole {
            fn from(code: $part) -> $whole {
                match code { $($part::$variant => $whole::$variant,)* }
            }
        }
    )*};
}

code_into!(
    TaskRunOpenCode => TaskRunStateCode { Waiting, WaitsForWorkflowRun, Claimed, Running, Cancelling };
    WorkflowRunOpenCode => WorkflowRunStateCode { Active, Ending };
    WorkflowRunQuarantinedCode => WorkflowRunStateCode { Quarantined, QuarantinedWhileEnding };
);

/// Why the engine quarantined a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QuarantineReason {
    WorkflowCodeRaised,
    /// A replay issued a different step sequence or kind than the journal holds.
    JournalMismatch,
    StepInputChanged,
    /// The count of failed wake-ups of the run reached `wake_up_crash_limit` at a crash of the child process alone, a
    /// blocked event loop, the wake-up time limit in the code of the run, or a body that did not stop. Or a worker with a
    /// lower limit began a wake-up of the run, and the count was at that limit already.
    WakeUpCrashLimitReached,
    StepNotInDefinitions,
    SentRunNotInDefinitions,
    ObservedRunNotInDefinitions,
    SegmentFull,
    /// A stored record of the run cannot be read, or does not decode into its declared type: the input of the run, a
    /// step outcome, a signal payload, a reply; or a row that Perennial keeps for the run breaks its contract. The detail
    /// names the record.
    RecordUnreadable,
    GraphBuildRefused,
    /// The worker process ended before it recorded the wake-up's end.
    WakeUpEndNotRecorded,
    EndHookTargetNotInDefinitions,
    NewSegmentVersionNotRegistered,
    /// Durable code caught or suppressed the engine's suspension point.
    DurableSuspendSwallowed,
    StepStartDeploymentProblem,
    /// The database refused a statement of Perennial for this run, for a cause that stays, in the wake-up that reached
    /// `wake_up_crash_limit`. The detail names the statement, the SQLSTATE and the text of the server.
    DatabaseStatementRefused,
    NewSegmentDropsBufferedSignal,
    NewSegmentChangesRunLimit,
    /// The function returned a value that is not of its declared type. The types of this client rule it out.
    ReturnTypeMismatch,
    /// The function returned something that is no result of a workflow. The types of this client rule it out.
    ReturnNotATaskResult,
    /// The function returned a value, or the data of a declared error, that has no stored form. A corrected build and
    /// `unblock` complete the run.
    ReturnValueNotStorable,
    /// The text of the returned value is no JSON, so no row can hold it. The detail names the fault of the text. A corrected
    /// build and `unblock` complete the run.
    ReturnTextNotJson,
    /// The function returned a value, or the data of a declared error, that reads back from its stored form as another
    /// value. Only the Python client gives it. A corrected build and `unblock` complete the run.
    ResultDoesNotReadBack,
    /// The value codec of the app failed on the value that ends the run, in the wake-up that reached
    /// `wake_up_crash_limit`. The detail names what the codec did. `unblock` completes the run when the codec works again.
    ResultRefusedByValueCodec,
}

/// The current quarantine of a run.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Quarantine {
    pub id: QuarantineId,
    pub reason: QuarantineReason,
    pub detail: String,
    pub since: Timestamp,
}

/// Who paused a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PauseReason {
    Operator,
    Run,
    Parent,
}

/// Whether a workflow run is a graph or a durable function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowForm {
    Graph,
    DurableFunction,
}

/// Where a workflow run is in its life, and the commands that its state allows now.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkflowRunFacts {
    pub state: WorkflowRunState,
    pub workflow_name: String,
    pub form: WorkflowForm,
    pub allowed_commands: Vec<WorkflowCommand>,
    pub workflow_version: u16,
    pub origin: Origin,
    pub started_at: Timestamp,
    pub due_at: Timestamp,
    pub deadline: Option<Timestamp>,
    pub limit_place: LimitPlace,
    pub idempotency_key: RunKey,
    pub end_requested_at: Option<Timestamp>,
    pub end_window_ends_at: Option<Timestamp>,
    pub pending_version_move: Option<u16>,
    pub trace_id: Option<String>,
}

/// How a worker child process exited.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildProcessExitKind {
    OsSignal,
    CoreStopped,
    ExitCode,
    ProtocolViolation,
    NotSeen,
}

/// Who wrote an attempt's end: its worker, or recovery (the reaper, the next wake-up).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndedBy {
    Worker,
    Recovery,
}

/// How an attempt ended. The exit facts that the end gave are in `AttemptEnded`, once, for every end.
#[derive(Debug, Clone, PartialEq)]
pub enum AttemptEnd {
    Completed {
        ended_at: Timestamp,
    },
    Failed {
        error: EncodedError,
        ended_at: Timestamp,
    },
    EndedByEngine {
        code: AttemptEndCode,
        ended_by: EndedBy,
        ended_at: Timestamp,
    },
    Cancelled {
        cause: CancelCause,
        ended_at: Timestamp,
    },
}

/// What Perennial wrote as the end of an attempt: a built-in code, or the deadline cause of a task run whose deadline
/// passed. A passed deadline is no failure code, so it has its own variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptEndCode {
    BuiltIn(BuiltInCode),
    DeadlinePassed(DeadlineCause),
}

impl AttemptEndCode {
    /// The stable code text (`"TASK_STUCK"`, `"DEADLINE_PASSED_BEFORE_ATTEMPT"`).
    pub fn text(self) -> &'static str {
        match self {
            Self::BuiltIn(code) => code.text(),
            Self::DeadlinePassed(cause) => ReasonCode::from(cause).text(),
        }
    }
}

impl fmt::Display for AttemptEndCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text())
    }
}

/// One attempt of a task run: open, released at a drain, or ended. An open or released attempt has no end and no exit
/// facts; they exist only in an ended attempt.
#[derive(Debug, Clone, PartialEq)]
pub enum AttemptFacts {
    Open(AttemptOpen),
    ReleasedAtDrain(AttemptReleasedAtDrain),
    Ended(AttemptEnded),
}

impl fmt::Display for AttemptFacts {
    /// The text form: `OPEN`, `RELEASED_AT_DRAIN`, or `ENDED` and the end: `ENDED COMPLETED`, `ENDED FAILED`,
    /// `ENDED BY_ENGINE <code>`, `ENDED CANCELLED <cause>`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open(_) => f.write_str("OPEN"),
            Self::ReleasedAtDrain(_) => f.write_str("RELEASED_AT_DRAIN"),
            Self::Ended(ended) => match &ended.end {
                AttemptEnd::Completed { .. } => f.write_str("ENDED COMPLETED"),
                AttemptEnd::Failed { .. } => f.write_str("ENDED FAILED"),
                AttemptEnd::EndedByEngine { code, .. } => {
                    write!(f, "ENDED BY_ENGINE {code}")
                }
                AttemptEnd::Cancelled { cause, .. } => {
                    write!(f, "ENDED CANCELLED {}", cause.text())
                }
            },
        }
    }
}

impl AttemptFacts {
    /// The number of the attempt (1-based), open or ended.
    pub fn number(&self) -> u32 {
        match self {
            Self::Open(open) => open.number,
            Self::ReleasedAtDrain(released) => released.number,
            Self::Ended(ended) => ended.number,
        }
    }

    /// The worker that claimed the attempt.
    pub fn worker(&self) -> &WorkerId {
        match self {
            Self::Open(open) => &open.worker,
            Self::ReleasedAtDrain(released) => &released.worker,
            Self::Ended(ended) => &ended.worker,
        }
    }

    /// How many times the attempt was claimed.
    pub fn claims(&self) -> u32 {
        match self {
            Self::Open(open) => open.claims,
            Self::ReleasedAtDrain(released) => released.claims,
            Self::Ended(ended) => ended.claims,
        }
    }

    /// When the worker claimed the attempt.
    pub fn claimed_at(&self) -> Timestamp {
        match self {
            Self::Open(open) => open.claimed_at,
            Self::ReleasedAtDrain(released) => released.claimed_at,
            Self::Ended(ended) => ended.claimed_at,
        }
    }

    /// When the body started; `None` before it started.
    pub fn began_at(&self) -> Option<Timestamp> {
        match self {
            Self::Open(open) => open.began_at,
            Self::ReleasedAtDrain(released) => Some(released.began_at),
            Self::Ended(ended) => ended.began_at,
        }
    }
}

/// An attempt that has not ended. `number` is 1-based. `began_at`: `None` until the body starts.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AttemptOpen {
    pub number: u32,
    pub worker: WorkerId,
    pub claims: u32,
    pub claimed_at: Timestamp,
    pub began_at: Option<Timestamp>,
}

/// An attempt that began, and that its worker released at a drain. It is not ended: the same `number` appears again
/// when a worker claims it again. `began_at` is always set.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AttemptReleasedAtDrain {
    pub number: u32,
    pub worker: WorkerId,
    pub claims: u32,
    pub claimed_at: Timestamp,
    pub began_at: Timestamp,
    pub released_at: Timestamp,
}

/// An attempt that ended: how (`end`), and the exit facts that the end gave (`None`: none).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AttemptEnded {
    pub number: u32,
    pub worker: WorkerId,
    pub claims: u32,
    pub claimed_at: Timestamp,
    pub began_at: Option<Timestamp>,
    pub ended_how: Option<BuiltInCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
    pub end: AttemptEnd,
}

/// Where a step of a workflow run is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepStateCode {
    Pending,
    Ready,
    Started,
    Succeeded,
    Failed,
    Skipped,
    Cancelled,
    KeptRunning,
}

/// What a step of a workflow run is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepKind {
    Task,
    InlineTask,
    DatabaseStep,
    Child,
    Sleep,
    SignalWait,
    Join,
    PublishedValue,
    RecordedValue,
    WaitForFirst,
    WaitForAll,
    StopSteps,
    Send,
    Start,
    Signal,
    SignalOrStart,
    RecordedRead,
    Reply,
    RecordedCommand,
}

/// One step of a workflow run, with no decoded value: open, ended (its run ended), skipped (it ran no run) or kept running
/// (a child step whose run keeps running).
#[derive(Debug, Clone, PartialEq)]
pub enum StepFacts {
    Open(StepOpen),
    Ended(StepEnded),
    Skipped(StepSkipped),
    KeptRunning(StepKeptRunning),
}

impl fmt::Display for StepFacts {
    /// The text form: `OPEN <state>`, `ENDED <state word of the end> <end>`, `SKIPPED` or `KEPT_RUNNING` (`OPEN STARTED`,
    /// `ENDED SUCCEEDED COMPLETED`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open(open) => write!(f, "OPEN {}", screaming(&format!("{:?}", open.state))),
            Self::Ended(ended) => write!(
                f,
                "ENDED {} {}",
                screaming(&format!("{:?}", step_state_of_end(ended.end))),
                screaming(&format!("{:?}", ended.end)),
            ),
            Self::Skipped(_) => f.write_str("SKIPPED"),
            Self::KeptRunning(_) => f.write_str("KEPT_RUNNING"),
        }
    }
}

impl StepFacts {
    /// The number of the step (1-based).
    pub fn number(&self) -> u32 {
        match self {
            Self::Open(step) => step.number,
            Self::Ended(step) => step.number,
            Self::Skipped(step) => step.number,
            Self::KeptRunning(step) => step.number,
        }
    }

    /// The node id of a graph step; `None` for a durable-function step.
    pub fn node(&self) -> Option<&str> {
        match self {
            Self::Open(step) => step.node.as_deref(),
            Self::Ended(step) => step.node.as_deref(),
            Self::Skipped(step) => step.node.as_deref(),
            Self::KeptRunning(step) => step.node.as_deref(),
        }
    }

    /// What the step is.
    pub fn kind(&self) -> StepKind {
        match self {
            Self::Open(step) => step.kind,
            Self::Ended(step) => step.kind,
            Self::Skipped(step) => step.kind,
            Self::KeptRunning(step) => step.kind,
        }
    }

    /// Where the step is in its life, as a state word: the field of an open step, the one state of a skipped or kept
    /// step, and for an ended step the word of its end (`Completed` is `Succeeded`, `Cancelled` is `Cancelled`, every
    /// other end is `Failed`).
    pub fn state(&self) -> StepStateCode {
        match self {
            Self::Open(step) => step.state.into(),
            Self::Ended(step) => step_state_of_end(step.end),
            Self::Skipped(_) => StepStateCode::Skipped,
            Self::KeptRunning(_) => StepStateCode::KeptRunning,
        }
    }

    /// When the step was recorded.
    pub fn recorded_at(&self) -> Timestamp {
        match self {
            Self::Open(step) => step.recorded_at,
            Self::Ended(step) => step.recorded_at,
            Self::Skipped(step) => step.recorded_at,
            Self::KeptRunning(step) => step.recorded_at,
        }
    }

    /// When the step ended; `None` for a step that has not ended (open, skipped or kept running).
    pub fn ended_at(&self) -> Option<Timestamp> {
        match self {
            Self::Ended(step) => Some(step.ended_at),
            Self::Open(_) | Self::Skipped(_) | Self::KeptRunning(_) => None,
        }
    }
}

/// The state of a step whose run ended with `end`: `Completed` is `Succeeded`, `Cancelled` is `Cancelled`, every other
/// end is `Failed`. The end is the only stored statement of how a step ended.
fn step_state_of_end(end: RunEndKind) -> StepStateCode {
    match end {
        RunEndKind::Completed => StepStateCode::Succeeded,
        RunEndKind::Cancelled => StepStateCode::Cancelled,
        RunEndKind::Failed | RunEndKind::DeadlinePassed => StepStateCode::Failed,
    }
}

/// A step that has not ended. `number` is 1-based; `node`: its node id (graph); `run`: the run that it made, or the
/// statement that it has none or has not made it yet.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StepOpen {
    pub number: u32,
    pub state: StepOpenCode,
    pub node: Option<String>,
    pub kind: StepKind,
    pub run: OpenStepRun,
    pub recorded_at: Timestamp,
}

/// The state code of a step that has not ended: a `StepStateCode` that is not an end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepOpenCode {
    Pending,
    Ready,
    Started,
}

/// A step whose run ended. `ended_at` is when the step ended; `recorded_at` is when its row was first written. `end`
/// is the only statement of how it ended: the state word of the step is derived from it (`StepFacts::state()`:
/// `Completed` is `Succeeded`, `Cancelled` is `Cancelled`, every other end is `Failed`).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StepEnded {
    pub number: u32,
    pub node: Option<String>,
    pub kind: StepKind,
    pub run: StepRun,
    pub recorded_at: Timestamp,
    pub ended_at: Timestamp,
    pub end: RunEndKind,
}

/// The run of an ended step: the run that it made, or the statement that the step has no run.
#[derive(Debug, Clone, PartialEq)]
pub enum StepRun {
    StepHasRun(StepHasRun),
    /// The step has no run: its kind never makes one (a sleep step), or the step ended before a run was made (its
    /// run limit was full, its deadline had passed, or its call was refused).
    StepHasNoRun,
}

/// The run of an open step: the run that it made, the statement that the step has no run, or the statement that
/// the run is not made yet.
#[derive(Debug, Clone, PartialEq)]
pub enum OpenStepRun {
    StepHasRun(StepHasRun),
    /// The kind of the step never makes a run (a sleep step).
    StepHasNoRun,
    /// The step has not made its run yet.
    StepRunNotMadeYet,
}

/// The run that a step made: its task run or child workflow run.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StepHasRun {
    pub run_id: RunId,
}

/// A step that never ran: it has no run and no end. Its state is `StepStateCode::Skipped` (the variant
/// `StepFacts::Skipped` is that state).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StepSkipped {
    pub number: u32,
    pub node: Option<String>,
    pub kind: StepKind,
    pub recorded_at: Timestamp,
}

/// A child workflow step that the parent run left running when it ended: `child` keeps running, so the step has no end.
/// `parent_ended_at`: when the parent run ended. Its state is `StepStateCode::KeptRunning` (the variant
/// `StepFacts::KeptRunning` is that state).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StepKeptRunning {
    pub number: u32,
    pub node: Option<String>,
    pub kind: StepKind,
    pub child: WorkflowRunId,
    pub recorded_at: Timestamp,
    pub parent_ended_at: Timestamp,
}

code_into!(
    StepOpenCode => StepStateCode { Pending, Ready, Started };
);

/// One step read with its definition: its facts and its typed outcome (`None`: not ended).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StepState<O> {
    pub facts: StepFacts,
    pub outcome: Option<O>,
}

/// The form of a run: a task run, a durable-function run or a graph run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunForm {
    Task,
    DurableFunction,
    Graph,
}

/// One run of a list. A task run and a workflow run are two variants, so a task row has no version and no workflow
/// state.
#[derive(Debug, Clone, PartialEq)]
pub enum RunSummary {
    Task(TaskRunSummary),
    Workflow(WorkflowRunSummary),
}

impl RunSummary {
    /// The id of the run of the row, of either kind.
    pub fn run_id(&self) -> RunId {
        match self {
            Self::Task(row) => RunId::Task(row.run_id.clone()),
            Self::Workflow(row) => RunId::Workflow(row.run_id.clone()),
        }
    }

    /// The name of the task or the workflow.
    pub fn name(&self) -> &str {
        match self {
            Self::Task(row) => &row.name,
            Self::Workflow(row) => &row.name,
        }
    }

    /// When the run was sent.
    pub fn sent_at(&self) -> Timestamp {
        match self {
            Self::Task(row) => row.sent_at,
            Self::Workflow(row) => row.sent_at,
        }
    }
}

/// One task run of a list. The variant `RunSummary::Task` names its form, so a tool makes its ref with
/// `TaskRunRef::of_id`.
// The model's `form` of a task row (always TASK) is the variant itself; Rust has no constant field.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TaskRunSummary {
    pub run_id: TaskRunId,
    pub name: String,
    pub state: TaskRunState,
    pub sent_at: Timestamp,
}

/// One workflow run of a list. `form` names its form, so a tool makes the ref of that form
/// (`DurableRunRef::of_id`, `GraphRunRef::of_id`).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkflowRunSummary {
    pub run_id: WorkflowRunId,
    pub form: WorkflowForm,
    pub name: String,
    pub workflow_version: u16,
    pub state: WorkflowRunState,
    pub sent_at: Timestamp,
}

/// What a cancel of a task run does when its body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelScope {
    StopIfRunning,
    OnlyIfNotRunning,
}

/// What an end of a workflow run does to steps whose body runs. Waiting and claimed steps are always cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunningSteps {
    StopRunningSteps,
    LetRunningStepsFinish,
}

/// A seen value, its token, and how many changes the reader skipped.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Seen<V> {
    pub value: V,
    pub token: ChangeToken,
    pub skipped: u32,
}

/// One page of a list (at most the page size asked; 1 to 1,000). `next_page`: `None` at the end.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_page: Option<PageCursor>,
}

/// One row of a run's history: the event and its commit time. A history row has no feed position; only the feed
/// gives positions.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HistoryRow {
    pub at: Timestamp,
    pub event: WorkflowRunEvent,
}

/// A page of a run list. `position`: the feed position of the page's snapshot (one per page, not per row); read the
/// feed from it after the list and no event is missed. `next_page` is `None` on the
/// last page.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RunPage {
    pub items: Vec<RunSummary>,
    pub next_page: Option<PageCursor>,
    pub position: FeedPosition,
}

/// One chunk of live output. `number` is 1-based within its attempt.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct OutputChunk {
    pub number: u32,
    pub data: Vec<u8>,
}

/// A read cursor in live output: chunk `number` (0: before the first chunk) of attempt `attempt` (1-based). Chunk
/// numbers start again at 1 in every attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputPosition {
    pub attempt: u32,
    pub number: u32,
}

/// Why a running body is asked to stop. `ClaimLost`: the attempt no longer holds its claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StopCause {
    TaskRunCancel,
    TaskRunCancelByRun,
    WorkflowRunEnding,
    StoppedByWorkflowCode,
    TimeoutPassed,
    WakeUpTimeLimit,
    WorkerDraining,
    ClaimLost,
}

/// A stop request that reached the attempt.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StopRequested {
    pub cause: StopCause,
    pub requested_at: Timestamp,
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules, queues, limits, the feed, workers and health
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScheduleStateCode {
    Firing,
    Paused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScheduleOwner {
    Code,
    Data,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ScheduleState {
    pub state: ScheduleStateCode,
    pub owner: ScheduleOwner,
    pub target: String,
    pub next_fire_at: Option<Timestamp>,
}

/// A schedule fire time that made no run.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct FireRefused {
    pub fire_time: Timestamp,
    pub code: FireRefusalCode,
    pub skipped_before: u32,
}

/// One entry of a schedule's fire history: the run that it made, or why it made none.
#[derive(Debug, Clone, PartialEq)]
pub enum Fire {
    Fired {
        fire_time: Timestamp,
        run_id: RunId,
        skipped_before: u32,
    },
    Refused(FireRefused),
}

/// Why a fire time made no run: one of eight causes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FireRefusalCode {
    IdRangeClosed,
    RunLimitFull,
    QueueNotServedForTaskMode,
    ValueOverRegisteredLimit,
    FireTimeTakenByAnotherRun,
    LimitKeyInvalid,
    StoredInputUnreadable,
    TargetIsNotAQueuedTask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueueStateCode {
    Claiming,
    Paused,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct QueueState {
    pub state: QueueStateCode,
    pub waiting: u64,
    pub claimed: u64,
}

/// Why each attempt of a task runs alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunsAloneCause {
    /// This run was alone in a new child process, and the process died.
    CrashedAlone { run_id: TaskRunId },
    /// This run held the event loop of its child process.
    BlockedEventLoop { run_id: TaskRunId },
    /// The body of this run did not stop.
    Stuck { run_id: TaskRunId },
    /// This run was alone in a new child process, and the process passed its memory limit.
    PassedMemoryLimitAlone { run_id: TaskRunId },
    /// An operator decided it, with this reason. Only `share_again` ends it.
    SetByOperator { reason: String },
}

/// Where the attempts of a task run (`tasks().state`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskState {
    /// On the seats of its declared execution.
    SharesProcess,
    /// The task stood in an incident of a shared child process. `runs_left` of its attempts still have to end alone
    /// without a crash; its other attempts share a process.
    OnTest { runs_left: u32, since: Timestamp },
    /// Each attempt runs alone. A task that the engine found shares a process again when `runs_without_crash` reaches
    /// 100; for `SetByOperator` it is 0 and is not counted.
    RunsAlone {
        cause: RunsAloneCause,
        since: Timestamp,
        runs_without_crash: u32,
    },
}

/// Where the attempts of a task run since a [`FeedEvent::TaskPlacementChanged`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskPlacementCode {
    /// Each attempt runs alone.
    RunsAlone,
    /// The attempts share a process again.
    SharesProcess,
}

/// Why the placement of a task changed ([`FeedEvent::TaskPlacementChanged`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPlacementCause {
    /// This run was alone in a new child process, and the process died.
    CrashedAlone { run_id: TaskRunId },
    /// This run held the event loop of its child process.
    BlockedEventLoop { run_id: TaskRunId },
    /// The body of this run did not stop.
    Stuck { run_id: TaskRunId },
    /// This run was alone in a new child process, and the process passed its memory limit.
    PassedMemoryLimitAlone { run_id: TaskRunId },
    /// An operator decided it, with this reason.
    SetByOperator { reason: String },
    /// 100 attempts of the task in sequence ran alone and ended without a crash.
    RanWithoutCrash,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RunLimitState {
    pub max_open: u32,
    /// The value that the database stored when the limit was first registered.
    pub initial_max_open: u32,
    pub when_full: WhenFull,
}

/// Where a new feed reader starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedStart {
    Now,
    Oldest,
    /// After this position (exclusive): the first event that the reader gets is the next one.
    After(FeedPosition),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerStateCode {
    Live,
    DrainRequested,
    Stopped,
    DeclaredDead,
}

/// The state of a worker's telemetry endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TelemetryState {
    Off,
    Binding,
    Serving,
    Down,
}

/// The state of a worker child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildProcessState {
    Serving,
    Closing,
    Draining,
    KilledExitNotSeen,
}

/// The drain clock of a child process: none, or running. It runs exactly when the state of the child process is
/// [`ChildProcessState::Draining`].
#[derive(Debug, Clone, PartialEq)]
pub enum DrainClock {
    /// The child process has no drain clock: it serves, it closes while its occupants finish, or it was killed.
    NoDrainClock,
    DrainClockRunning(DrainClockRunning),
}

/// The drain clock of a draining child process: it runs since `started_at`, when an occupant of the child process was
/// first stuck; the worker kills the child process at `deadline` at the latest.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct DrainClockRunning {
    pub started_at: Timestamp,
    pub deadline: Timestamp,
}

/// One child process in a worker snapshot (at most 64 listed per worker).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ChildProcessFacts {
    pub pid: u32,
    pub execution: ExecutionKind,
    pub state: ChildProcessState,
    pub occupants: u32,
    /// The number of occupants that are stuck.
    pub stuck: u32,
    pub drain: DrainClock,
}

/// An app database whose relay should listen and has no LISTEN: the relay polls its outbox, and the worker tries the
/// LISTEN again.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AppDatabaseWithoutListen {
    /// The name that the app declares for the database.
    pub name: String,
    /// Since when: the start of the worker, or the time at which it lost the connection.
    pub since: Timestamp,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkerFacts {
    pub id: WorkerId,
    pub profile: Option<String>,
    pub state: WorkerStateCode,
    pub hostname: String,
    pub pid: u32,
    pub started_at: Timestamp,
    pub snapshot_at: Timestamp,
    pub last_beat_at: Timestamp,
    pub memory_bytes: Option<u64>,
    pub children_memory_bytes: Option<u64>,
    pub cpu_millicores: Option<u32>,
    pub children_cpu_millicores: Option<u32>,
    pub attempts_running: u32,
    pub attempts_claimed: u32,
    pub wake_ups_running: u32,
    /// Seats in use: `attempts_running` + `wake_ups_running`.
    pub seats_busy: u32,
    pub seats_total: u32,
    pub seats_isolated: u32,
    pub seats_shared_async: u32,
    pub seats_shared_thread: u32,
    pub seats_down: u32,
    pub telemetry_state: TelemetryState,
    pub queues: Vec<String>,
    pub tasks_without_body: Vec<String>,
    pub tasks_without_body_count: u32,
    pub child_processes: Vec<ChildProcessFacts>,
    pub child_process_count: u32,
    /// The app databases whose relay should listen and has no LISTEN at the time of the snapshot, in name order.
    pub app_databases_without_listen: Vec<AppDatabaseWithoutListen>,
}

/// One worker of a health report: one that wrote a snapshot, or one that registered and wrote none yet.
#[derive(Debug, Clone, PartialEq)]
pub enum WorkerEntry {
    Reported(WorkerFacts),
    WithoutSnapshot {
        id: WorkerId,
        state: WorkerStateCode,
        started_at: Timestamp,
        last_beat_at: Timestamp,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HealthCheckName {
    /// The database schema matches this client version.
    Schema,
    /// Future time-bounded id ranges are made before the writes that need them.
    FutureIdRanges,
    /// Registered feed readers keep up within their lag bounds.
    FeedReaderLag,
    /// Every registered task has at least one live worker that carries its body.
    TaskBodyMissing,
    /// Feed sequencer pending rows and the age of the oldest event with no position.
    FeedSequencerLag,
    /// The oldest open run that pins retention ranges.
    PinnedRanges,
    /// Ending workflow runs drain within their end windows.
    EndingRuns,
    /// A live worker serves each queue and execution mode with due work.
    UnservedRoutes,
    /// Each relay of an app database that should listen has its LISTEN; without it the relay polls.
    AppDatabaseRelays,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HealthCheckStatus {
    Passing,
    Failing,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HealthCheck {
    pub name: HealthCheckName,
    pub status: HealthCheckStatus,
    pub detail: String,
}

/// The refused held calls of one refusal code, as the event of a refused held call names it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RefusedHeldCallCount {
    pub code: HeldCallRefusalCode,
    pub calls: u64,
}

/// Held calls that were refused at their apply: the transaction of the caller committed, and the run was not made.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RefusedHeldCalls {
    /// How far back the counts go: 24 hours, or less when that time has more than 10,000 refusals.
    pub window: std::time::Duration,
    /// Each code that refused a call, the most frequent first.
    pub by_code: Vec<RefusedHeldCallCount>,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HealthReport {
    pub workers: Vec<WorkerEntry>,
    pub checks: Vec<HealthCheck>,
    /// A fact for an operator: no check fails for it.
    pub refused_held_calls: RefusedHeldCalls,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RegisteredVersion {
    pub version: u16,
    pub queue: String,
    pub execution: ExecutionKind,
    pub registered_at: Timestamp,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RegisteredWorkflow {
    pub name: String,
    pub versions: Vec<RegisteredVersion>,
}

/// Why a worker process exited.
///
/// Numeric exit codes: `Stopped` 0, `ConfigInvalid` 1, `WorkerConfigMissing` 2,
/// `DeploymentProblem` 3, `TransientError` 4, `SelfStoppedByLiveness` 5,
/// `ModuleImportFailed` 6, `DeploymentProblemMayClear` 9, `UsageInvalid` 64, `WorkerDefect` 70.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerExitCode {
    Stopped,
    ConfigInvalid,
    WorkerConfigMissing,
    DeploymentProblem,
    /// A cause that may clear, for example a database that cannot be reached, a deadlock or a serialization
    /// conflict. The code in the line on stderr tells which.
    TransientError,
    SelfStoppedByLiveness,
    ModuleImportFailed,
    /// The deployment refused the worker for a cause that can pass with no change of the deployment, for example an
    /// older worker that still runs or a start hook that failed. Start the worker again.
    DeploymentProblemMayClear,
    UsageInvalid,
    /// A defect ended the worker (`EX_SOFTWARE` of sysexits.h), for example repeated defects of a child process slot:
    /// the `worker` command caught the panic of `serve`. The settings were accepted. Start the worker again; when it
    /// ends the same way again, a restart does not repair it: read the log.
    WorkerDefect,
}

impl WorkerExitCode {
    /// The process exit status of this code: `Stopped` 0, `ConfigInvalid` 1, `WorkerConfigMissing` 2,
    /// `DeploymentProblem` 3, `TransientError` 4, `SelfStoppedByLiveness` 5, `ModuleImportFailed` 6,
    /// `DeploymentProblemMayClear` 9, `UsageInvalid` 64, `WorkerDefect` 70 (from the table of the core). The numbers are
    /// the same in the three clients.
    pub const fn number(self) -> u8 {
        match self {
            Self::Stopped => 0,
            Self::ConfigInvalid => 1,
            Self::WorkerConfigMissing => 2,
            Self::DeploymentProblem => 3,
            Self::TransientError => 4,
            Self::SelfStoppedByLiveness => 5,
            Self::ModuleImportFailed => 6,
            Self::DeploymentProblemMayClear => 9,
            Self::UsageInvalid => 64,
            Self::WorkerDefect => CoreWorkerExitCode::WorkerDefect.number(),
        }
    }

    /// The exit code of a worker process whose `serve` was refused: a transient refusal is `TransientError`, a
    /// deploy refusal is `DeploymentProblem`, or `DeploymentProblemMayClear` when its cause can pass with no change of
    /// the deployment, a missing worker setting is `WorkerConfigMissing`. The match names every
    /// reason and every code of `serve`, so a new one fails the build.
    pub fn of_serve_reason(reason: &ServeReason) -> WorkerExitCode {
        match reason {
            ServeReason::InvalidCall(invalid) => match invalid.code {
                ServeInvalid::WorkerConfigMissing => WorkerExitCode::WorkerConfigMissing,
            },
            ServeReason::DeployError(refused) => {
                match deploy_code_to_core(DeployCode::from(refused.code)).cause_passes() {
                    DeployCausePasses::WithNoChange => WorkerExitCode::DeploymentProblemMayClear,
                    DeployCausePasses::AfterAChange => WorkerExitCode::DeploymentProblem,
                }
            }
            ServeReason::TransientError(_) => WorkerExitCode::TransientError,
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Run events: one family for the history of a workflow run and the event feed
// ---------------------------------------------------------------------------------------------------------------------

/// Why a workflow run's state changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StateChangeCause {
    PausedByOperator,
    PausedByRun,
    PausedByParent,
    ResumedByOperator,
    ResumedByRun,
    ResumedByParent,
    UnblockedByOperator,
    UnblockedByRun,
    EndingByReturn,
    EndingByCodeAfterEndRequest,
    EndingByOperatorFail,
    EndingByOperatorCancel,
    EndingByRunFail,
    EndingByRunCancel,
    EndingByParentCancel,
    EndingByEndWindow,
    EndingByEndWindowWaitingForLimitPlace,
    EndingByEndWindowWhileQueuePaused,
    EndingByDeadline,
    EndingByDeadlineWaitingForLimitPlace,
    EndingByDeadlineWhileQueuePaused,
    /// A run of a `Refuse` limit that arrived after a delay or a caller's commit found its key full.
    RefusedByRunLimit,
    Ended,
    /// An operator's cancel lifted the quarantine of a run quarantined while ending. The run keeps its intended end.
    QuarantineLiftedByOperatorCancel,
    /// A run's cancel lifted the quarantine of a run quarantined while ending. The run keeps its intended end.
    QuarantineLiftedByRunCancel,
}

/// The code of a declared error, as an event carries it. Feed and history events never carry the error's data;
/// read the run's outcome for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredErrorCode {
    pub code: String,
}

/// The cause on a task run end event.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskRunEndCause {
    BuiltIn(BuiltInCode),
    Cancel(CancelCause),
    Deadline(DeadlineCause),
    DeclaredError(DeclaredErrorCode),
    /// An operator cancel stopped the task run while it ran (its attempt ended at the stop request).
    StoppedAtStopRequest,
}

/// The code of a failed attempt that a retry followed.
#[derive(Debug, Clone, PartialEq)]
pub enum AttemptFailureCode {
    BuiltIn(BuiltInCode),
    DeclaredError(DeclaredErrorCode),
}

/// The cause on a workflow run end event. `BuiltIn`: Perennial failed the run with a built-in code (for example
/// `ResultTooLarge`, `UnhandledFailedOutcome`).
#[derive(Debug, Clone, PartialEq)]
pub enum WorkflowRunEndCause {
    BuiltIn(BuiltInCode),
    Failure(WorkflowFailureCause),
    Cancel(CancelCause),
    Deadline(DeadlineCause),
    DeclaredError(DeclaredErrorCode),
}

/// An event of a task run.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskRunEvent {
    Sent {
        run_id: TaskRunId,
        task_name: String,
        origin: Origin,
    },
    Ended {
        run_id: TaskRunId,
        end: RunEndKind,
        cause: Option<TaskRunEndCause>,
    },
    AttemptSuperseded {
        run_id: TaskRunId,
        attempt: u32,
        code: AttemptFailureCode,
    },
}

/// Why an end hook did not start a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndHookNotStartedCause {
    DepthLimitReached,
    RunLimitFull,
    /// A later deploy made the target task a database step task, which runs only inside a wake-up.
    TargetIsNotAQueuedTask,
}

/// The kind of a duplicate workflow inbox item that was dropped when applied to a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InboxItemKind {
    StepEnded,
    SignalArrived,
    ChildEnded,
    Command,
    OtherRunChanged,
    ReplyArrived,
}

/// One group of suspect runs of a shared child process death.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SuspectGroup {
    pub name: String,
    pub workflow_version: Option<u16>,
    pub count: u32,
    pub already_suspects: u32,
    pub runs: Vec<RunId>,
}

/// How a workflow wake-up ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WakeUpEndCode {
    /// The run waits, and only an event starts its next wake-up. Its deadline can still end it.
    Suspended,
    /// The run waits, and its next wake-up is due at a time: the end of a sleep, of a wait or of a
    /// retry delay.
    ReArmed,
    Yielded,
    WorkflowRunEnded,
    QuarantinedWorkflowRun,
    NewSegment,
    WorkerShutdownDrainBound,
    CrashedAloneInFreshChildProcess,
    TimeLimitAloneInOwnCode,
    WorkerLost,
    LostWithSharedChildProcess,
    KilledAsNeighbourOfBlockedLoop,
    BlockedSharedEventLoop,
    StuckChildKilled,
    EndNotRecorded,
    LostInReusedChildProcess,
    TimeLimitOnSharedSeat,
    TimeLimitInDatabaseCall,
    KilledAsNeighbourOfStuckOccupant,
    SeatOccupantLeaseExpired,
    SeatDefect,
    /// A database call of the wake-up failed for a cause that can clear. The wake-up is due again after a delay
    /// that grows with each failure in a row, and nobody is blamed.
    DatabaseCallFailed,
    /// The database refused a statement of the wake-up for a cause that stays. The refused transaction writes nothing.
    /// The run is due again after a delay that grows with each failure in a row. This end counts toward
    /// `wake_up_crash_limit`. At the limit the run is quarantined with this reason.
    DatabaseStatementRefused,
    /// A stored record of the run, or an answer of the database, broke the contract of its reader. The transaction that
    /// met it writes nothing. The run is due again after a delay that grows with each failure in a row. This end counts
    /// toward `wake_up_crash_limit`. At the limit the run is quarantined with this reason.
    RecordUnreadable,
    /// The value codec of the app failed on the value that ends the run: its output, or the data of its error. The run is
    /// due again after 30 seconds. This end counts toward `wake_up_crash_limit`. At the limit the run is quarantined with
    /// this reason.
    ResultRefusedByValueCodec,
    /// The database showed the wake-up begun, and its worker lived and did not hold it: a failover lost the record of
    /// its end.
    NotHeldByWorker,
    /// The wake-up was alone in a fresh child process, and the child went above its memory limit and ended itself. The
    /// wake-up is blamed.
    MemoryLimitAloneInFreshChildProcess,
}

/// The reason of an end request was erased: the value codec of the app no longer has the key of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndRequestReasonErased;

/// The reason of an end request: the text that the request gave, or erased. Only `history` can give an erased reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndRequestReason {
    Given(String),
    Erased(EndRequestReasonErased),
}

/// An event of a workflow run (its history; the feed holds the same events).
#[derive(Debug, Clone, PartialEq)]
pub enum WorkflowRunEvent {
    Started {
        run_id: WorkflowRunId,
        workflow_name: String,
        workflow_version: u16,
        origin: Origin,
    },
    /// `cause` is `None` when `end` is `RunEndKind::Completed`.
    Ended {
        run_id: WorkflowRunId,
        end: RunEndKind,
        cause: Option<WorkflowRunEndCause>,
    },
    SignalAccepted {
        run_id: WorkflowRunId,
        signal: String,
        delivery: crate::outcomes::SignalDelivery,
    },
    SignalConsumed {
        run_id: WorkflowRunId,
        signal: String,
        step: u32,
    },
    SignalNotConsumedAtEnd {
        run_id: WorkflowRunId,
        signal: String,
    },
    WakeUpEnded {
        run_id: WorkflowRunId,
        began_at: Timestamp,
        ended_at: Timestamp,
        steps_recorded: u32,
        ended_how: WakeUpEndCode,
        exit_kind: Option<ChildProcessExitKind>,
        exit_value: Option<i32>,
        generation: u64,
        worker: WorkerId,
    },
    StateChanged {
        run_id: WorkflowRunId,
        state: WorkflowRunStateCode,
        cause: StateChangeCause,
    },
    /// No `detail` (it can hold user exception text); read the run's [`Quarantine`] for it.
    Quarantined {
        run_id: WorkflowRunId,
        quarantine_id: QuarantineId,
        reason: QuarantineReason,
        since: Timestamp,
    },
    /// A command that changed no state was applied to workflow run `run_id`. `issued_by` is `None` for an operator, and
    /// `reason` is `None` when the command gave none.
    CommandApplied {
        run_id: WorkflowRunId,
        command: WorkflowCommand,
        reason: Option<String>,
        issued_by: Option<RunId>,
    },
    EndRequested {
        run_id: WorkflowRunId,
        window_ends_at: Timestamp,
        reason: EndRequestReason,
    },
    /// `step` is `Some` for a step end hook and `None` for a run end hook; `step` and `hook` are 1-based.
    EndHookNotStarted {
        run_id: WorkflowRunId,
        step: Option<u32>,
        hook: u32,
        code: EndHookNotStartedCause,
    },
    /// A parent workflow ended and left a child started with `ChildAtParentEnd::KeepRunning`.
    ChildStepKeptRunning {
        run_id: WorkflowRunId,
        step: u32,
        child: WorkflowRunId,
    },
    StepRecorded {
        run_id: WorkflowRunId,
        step: u32,
        kind: StepKind,
        state: StepStateCode,
    },
    /// A duplicate inbox item (equal to a delivery already recorded) was dropped.
    DuplicateInboxItemDropped {
        run_id: WorkflowRunId,
        item_kind: InboxItemKind,
    },
    VersionMoved {
        run_id: WorkflowRunId,
        version: u16,
    },
    VersionMoveRefused {
        run_id: WorkflowRunId,
        version: u16,
        detail: String,
    },
}

/// The suspects of a child process incident: the groups, or `DroppedByRetention` after the incident record window.
#[derive(Debug, Clone, PartialEq)]
pub enum IncidentSuspects {
    Groups(Vec<SuspectGroup>),
    DroppedByRetention,
}

/// The run of a refused held call.
#[derive(Debug, Clone, PartialEq)]
pub enum HeldCallRun {
    /// The run that a send or a rerun of a task would have made.
    TaskRun(TaskRunId),
    /// The run that a start or a rerun would have made, or the run that a signal was sent to.
    WorkflowRun(WorkflowRunId),
    /// The call is a batch: its runs are in the outcome that held it.
    RunsOfBatch,
    /// The stored signal does not read.
    CallNotReadable,
}

/// The definition that a refused held call names.
#[derive(Debug, Clone, PartialEq)]
pub enum HeldCallDefinition {
    Task {
        name: String,
    },
    Workflow {
        name: String,
        version: u16,
    },
    /// The workflow of a signal: its run ref does not name the version.
    WorkflowOfAnyVersion {
        name: String,
    },
    /// No registered definition has this name (and version).
    NotRegistered {
        name: String,
    },
    /// The call holds a run ref made from an id.
    NotNamed,
    /// The stored call does not read.
    CallNotReadable,
}

/// Why the apply refused a held call: the code of the reason that `held_answer` gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldCallReason {
    KeyConflict,
    RunLimitFull,
    IdRangeClosed,
    ValueErased,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RunNotFound,
    RunDroppedByRetention,
    RunDroppedOutsideRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    RunAlreadyEnded,
    SignalRefusedWorkflowRunEnding,
    SignalBufferFull,
    SignalDedupKeyConflict,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    /// Another run has the pre-assigned run id: a defect of the stored call.
    RunIdTaken,
    /// The stored call does not read: a defect of the stored call.
    CallNotReadable,
}

/// The code of the refusal of a held call. `Deploy` and `InvalidCall` are the causes of `ApplyRefused`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldCallRefusalCode {
    Reason(HeldCallReason),
    Deploy(DeployCode),
    InvalidCall(InvalidCallCode),
}

/// An event of the feed: a run event, a child process incident, a refused schedule fire, or a refused held call.
#[derive(Debug, Clone, PartialEq)]
pub enum FeedEvent {
    TaskRun(TaskRunEvent),
    WorkflowRun(WorkflowRunEvent),
    /// A shared child process died without a known culprit. Each suspect attempt ended
    /// `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`; it runs again, alone in an isolated child process, only if its retry
    /// policy lists that code.
    ChildProcessIncident {
        incident_id: ChildProcessIncidentId,
        worker: WorkerId,
        execution: ExecutionKind,
        exit_kind: ChildProcessExitKind,
        exit_value: Option<i32>,
        suspect_count: u16,
        suspects: IncidentSuspects,
    },
    ScheduleFireRefused {
        schedule: String,
        fire: FireRefused,
    },
    /// A call held by `tx.after_commit()` was refused at its apply. The caller's transaction committed, and nothing of
    /// the call was written.
    HeldCallRefused {
        call_id: uuid::Uuid,
        verb: CallName,
        run: HeldCallRun,
        definition: HeldCallDefinition,
        /// The refused item of a batch, from 0. `None`: the whole call.
        item: Option<u32>,
        code: HeldCallRefusalCode,
        refused_at: Timestamp,
    },
    /// The attempts of a task began to run alone, or share a process again. A test alone gives no event: the
    /// `ChildProcessIncident` before it names the suspects.
    TaskPlacementChanged {
        task: String,
        placement: TaskPlacementCode,
        cause: TaskPlacementCause,
    },
}

/// An event with its own feed position and commit time. Pass `position` as `acknowledge_to` to resume at the next event.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct EventAtPosition<E> {
    pub event: E,
    pub position: FeedPosition,
    pub at: Timestamp,
}

#[cfg(test)]
mod id_tests {
    use super::*;

    fn task_id() -> TaskRunId {
        TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(7),
        ))
    }

    #[test]
    fn a_trace_link_reads_back_and_a_text_that_is_no_template_names_its_rule() {
        let text = "https://traces.example.com/t/{trace_id}";
        let link: TraceLink = text.parse().expect("a template");
        assert_eq!(link.to_string(), text);
        for (text, rule) in [
            ("", "bytes"),
            ("https://traces.example.com/t", "0 times"),
            ("ftp://traces.example.com/{trace_id}", "https:// or http://"),
            ("https:///{trace_id}", "no host"),
        ] {
            let refused = text.parse::<TraceLink>().expect_err("no template");
            assert_eq!(refused.code, ParseInvalid::TextFormMalformed);
            assert_eq!(refused.field, "text");
            assert!(refused.detail.contains(rule), "{refused:?}");
        }
    }

    #[test]
    fn an_id_reads_back_from_its_text_to_an_equal_id() {
        let id = task_id();
        assert_eq!(id.to_string().parse::<TaskRunId>().expect("parses"), id);
    }

    #[test]
    fn an_id_of_the_core_converts_back_to_the_same_core_id() {
        let core = perennial_core::refusal::TaskRunId::new(uuid::Uuid::from_u128(9));
        assert_eq!(TaskRunId::of_core(core).to_core().uuid(), core.uuid());
    }

    #[test]
    fn a_text_of_another_kind_is_refused_with_its_code() {
        let workflow = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(1),
        ));
        let refused = workflow
            .to_string()
            .parse::<TaskRunId>()
            .expect_err("another kind");
        assert_eq!(refused.code, ParseInvalid::TextOfAnotherKind);
    }

    #[test]
    fn a_malformed_text_is_refused_as_malformed() {
        let refused = "x".parse::<WorkflowRunId>().expect_err("malformed");
        assert_eq!(refused.code, ParseInvalid::TextFormMalformed);
    }

    #[test]
    fn an_id_serializes_as_its_text_and_reads_back() {
        let id = task_id();
        let json = serde_json::to_string(&id).expect("serializes");
        assert_eq!(json, format!("\"{id}\""));
        assert_eq!(serde_json::from_str::<TaskRunId>(&json).expect("reads"), id);
    }

    /// The data text of an encoded error stays the stored JSON text through
    /// serde: object key order, a float spelling, whitespace and an integer
    /// above 64 bits are not rewritten.
    #[test]
    fn an_encoded_error_keeps_its_data_text_as_stored() {
        let data_text = r#"{"b":1,"a":1e2,"huge":340282366920938463463374607431768211455}"#;
        let json = format!(r#"{{"code":"CARD_DECLINED","data":{data_text}}}"#);
        let error: EncodedError = serde_json::from_str(&json).expect("reads");
        let EncodedErrorData::Encoded(value) = &error.data else {
            panic!("expected encoded data, got {:?}", error.data);
        };
        assert_eq!(value.text, data_text);
        assert_eq!(value.size_bytes, data_text.len() as u64);
        assert_eq!(serde_json::to_string(&error).expect("writes"), json);
    }

    /// Only the exact erased marker object is the erased state. An encoded
    /// object that carries `kind: "ERROR_DATA_ERASED"` beside another member
    /// stays encoded with its text.
    #[test]
    fn an_encoded_error_with_an_erased_marker_and_extra_member_stays_encoded() {
        let data_text = r#"{"kind":"ERROR_DATA_ERASED","extra":1}"#;
        let json = format!(r#"{{"code":"CARD_DECLINED","data":{data_text}}}"#);
        let error: EncodedError = serde_json::from_str(&json).expect("reads");
        assert_eq!(
            error.data,
            EncodedErrorData::Encoded(EncodedValue {
                text: data_text.to_owned(),
                size_bytes: data_text.len() as u64,
            })
        );
        let erased: EncodedError =
            serde_json::from_str(r#"{"code":"CARD_DECLINED","data":{"kind":"ERROR_DATA_ERASED"}}"#)
                .expect("reads");
        assert_eq!(erased.data, EncodedErrorData::Erased(ErrorDataErased));
        let absent: EncodedError =
            serde_json::from_str(r#"{"code":"CARD_DECLINED"}"#).expect("reads");
        assert_eq!(absent.data, EncodedErrorData::NoData);
    }

    #[test]
    fn an_encoded_error_with_duplicate_kind_stays_encoded_and_null_is_no_data() {
        let dup_text = r#"{"kind":"OTHER","kind":"ERROR_DATA_ERASED"}"#;
        let dup_json = format!(r#"{{"code":"CARD_DECLINED","data":{dup_text}}}"#);
        let dup: EncodedError = serde_json::from_str(&dup_json).expect("reads");
        assert_eq!(
            dup.data,
            EncodedErrorData::Encoded(EncodedValue {
                text: dup_text.to_owned(),
                size_bytes: dup_text.len() as u64,
            })
        );
        let null_data: EncodedError =
            serde_json::from_str(r#"{"code":"CARD_DECLINED","data":null}"#).expect("reads");
        assert_eq!(null_data.data, EncodedErrorData::NoData);
        let read_erased = <EncodedError as crate::run_ops::StoredError>::read_stored(
            "CARD_DECLINED",
            r#"{"kind":"ERROR_DATA_ERASED"}"#,
        )
        .expect("reads stored");
        assert_eq!(read_erased.data, EncodedErrorData::Erased(ErrorDataErased));
        let read_dup =
            <EncodedError as crate::run_ops::StoredError>::read_stored("CARD_DECLINED", dup_text)
                .expect("reads stored");
        assert_eq!(
            read_dup.data,
            EncodedErrorData::Encoded(EncodedValue {
                text: dup_text.to_owned(),
                size_bytes: dup_text.len() as u64,
            })
        );
    }
}

#[cfg(test)]
mod partial_eq_tests {
    use super::*;
    use crate::context::{FirstOf2, ReplyAnswer, StepEnd, StopRequestAnswer};
    use crate::outcomes::{MaybeSent, NotCompleted, SendOutcome, Sent};
    use crate::reasons::TransientError;

    #[test]
    fn origins_outcomes_state_facts_and_enums_compare_by_value() {
        let task_id = TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(5),
        ));
        let workflow_id = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(6),
        ));
        let at: Timestamp = "2026-12-19T10:00:00Z".parse().expect("an instant");
        let origin = Origin::SentByRun {
            run_id: RunId::Task(task_id.clone()),
            step: Some(1),
        };
        assert_eq!(origin.clone(), origin);
        assert_ne!(origin, Origin::SentByCaller);

        let state = TaskRunFacts {
            state: TaskRunState::Open(TaskRunOpen {
                code: TaskRunOpenCode::Waiting,
            }),
            task_name: "t".to_owned(),
            queue: TaskRunQueue::OnQueue(OnQueue {
                name: "default".to_owned(),
            }),
            origin: origin.clone(),
            sent_at: at,
            due_at: at,
            start_by: None,
            idempotency_key: RunKey::NotKeyed,
            operation_key: "op".to_owned(),
            priority: 50,
            limit_place: LimitPlace::NoRunLimit,
            trace_id: None,
        };
        assert_eq!(state.clone(), state);

        let step = StepFacts::Open(StepOpen {
            number: 1,
            state: StepOpenCode::Started,
            node: Some("n".to_owned()),
            kind: StepKind::Task,
            run: OpenStepRun::StepHasRun(StepHasRun {
                run_id: RunId::Task(task_id.clone()),
            }),
            recorded_at: at,
        });
        assert_eq!(step.clone(), step);

        let event = WorkflowRunEvent::Started {
            run_id: workflow_id,
            workflow_name: "w".to_owned(),
            workflow_version: 1,
            origin,
        };
        assert_eq!(event.clone(), event);

        let outcome: SendOutcome<u32, (), ()> = SendOutcome::Sent(Sent { run: 1 });
        assert_eq!(outcome.clone(), outcome);
        assert_eq!(
            SendOutcome::<u32, (), ()>::MaybeSent(MaybeSent { run: 2, reason: () }),
            SendOutcome::MaybeSent(MaybeSent { run: 2, reason: () })
        );
        assert_eq!(NotCompleted { reason: 3u32 }, NotCompleted { reason: 3u32 });

        let reason = TransientError {
            code: TransientCode::DatabaseUnreachable,
            subject: ReasonSubject {
                call: CallName::Send,
                target: None,
            },
            detail: "down".to_owned(),
        };
        assert_eq!(reason.clone(), reason);
        let send_reason = SendReason::RunLimitFull(RunLimitFull {
            limit: "l".to_owned(),
            max_open: 1,
            subject: ReasonSubject {
                call: CallName::Send,
                target: None,
            },
            detail: "full".to_owned(),
        });
        assert_eq!(send_reason.clone(), send_reason);

        let wait = FirstOf2::<u32, u32>::Second(2);
        assert_eq!(wait, FirstOf2::<u32, u32>::Second(2));
        assert_eq!(ReplyAnswer::Replied(4u32), ReplyAnswer::Replied(4u32));
        assert_eq!(
            StopRequestAnswer::NoStopRequest,
            StopRequestAnswer::NoStopRequest
        );
        assert_eq!(StepEnd::<u32, u32, ()>::Ended(Ok(5)), StepEnd::Ended(Ok(5)));
    }
}

#[cfg(test)]
mod worker_exit_code_tests {
    use super::*;
    use crate::reasons::{CallName, DeployError, InvalidCall, ReasonSubject, TransientError};

    fn subject() -> ReasonSubject {
        ReasonSubject {
            call: CallName::Serve,
            target: None,
        }
    }

    #[test]
    fn each_worker_exit_code_has_its_number_in_the_order_of_the_three_clients() {
        let numbers = [
            (WorkerExitCode::Stopped, 0),
            (WorkerExitCode::ConfigInvalid, 1),
            (WorkerExitCode::WorkerConfigMissing, 2),
            (WorkerExitCode::DeploymentProblem, 3),
            (WorkerExitCode::TransientError, 4),
            (WorkerExitCode::SelfStoppedByLiveness, 5),
            (WorkerExitCode::ModuleImportFailed, 6),
            (WorkerExitCode::DeploymentProblemMayClear, 9),
            (WorkerExitCode::UsageInvalid, 64),
        ];
        for (code, number) in numbers {
            assert_eq!(code.number(), number, "{code:?}");
        }
    }

    #[test]
    fn a_refused_serve_gives_the_exit_code_of_its_reason() {
        let missing = ServeReason::InvalidCall(InvalidCall {
            code: ServeInvalid::WorkerConfigMissing,
            field: "worker".to_owned(),
            subject: subject(),
            detail: "no worker".to_owned(),
        });
        let deploy = ServeReason::DeployError(DeployError {
            code: ServeDeploy::DatabaseAuthenticationRefused,
            subject: subject(),
            detail: "refused".to_owned(),
        });
        let may_clear = ServeReason::DeployError(DeployError {
            code: ServeDeploy::ChildStartHookFailed,
            subject: subject(),
            detail: "the hook failed".to_owned(),
        });
        let transient = ServeReason::TransientError(TransientError {
            code: ServeTransient::DatabaseUnreachable,
            subject: subject(),
            detail: "no route".to_owned(),
        });
        assert_eq!(
            WorkerExitCode::of_serve_reason(&missing),
            WorkerExitCode::WorkerConfigMissing
        );
        assert_eq!(
            WorkerExitCode::of_serve_reason(&deploy),
            WorkerExitCode::DeploymentProblem
        );
        assert_eq!(
            WorkerExitCode::of_serve_reason(&may_clear),
            WorkerExitCode::DeploymentProblemMayClear
        );
        assert_eq!(
            WorkerExitCode::of_serve_reason(&transient),
            WorkerExitCode::TransientError
        );
    }

    #[test]
    fn of_id_refs_return_not_known_and_round_trip_without_empty_string_or_zero() {
        let tid = TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0011),
        ));
        let wid = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0012),
        ));

        let task_ref = TaskRunRef::of_id(tid);
        assert_eq!(task_ref.task_name(), RefFact::NotKnown);
        let task_json = serde_json::to_value(&task_ref).expect("serialize task ref");
        let task_back: TaskRunRef<EncodedValue, EncodedValue, EncodedError> =
            serde_json::from_value(task_json).expect("deserialize task ref");
        assert_eq!(task_back.task_name(), RefFact::NotKnown);

        let durable_ref = DurableRunRef::of_id(wid.clone());
        assert_eq!(durable_ref.workflow_name(), RefFact::NotKnown);
        assert_eq!(durable_ref.workflow_version(), RefFact::NotKnown);
        let durable_json = serde_json::to_value(&durable_ref).expect("serialize durable ref");
        let durable_back: DurableRunRef<EncodedValue, EncodedValue, EncodedError> =
            serde_json::from_value(durable_json).expect("deserialize durable ref");
        assert_eq!(durable_back.workflow_name(), RefFact::NotKnown);
        assert_eq!(durable_back.workflow_version(), RefFact::NotKnown);

        let graph_ref = GraphRunRef::of_id(wid);
        assert_eq!(graph_ref.workflow_name(), RefFact::NotKnown);
        assert_eq!(graph_ref.workflow_version(), RefFact::NotKnown);
        let graph_json = serde_json::to_value(&graph_ref).expect("serialize graph ref");
        let graph_back: GraphRunRef<EncodedValue, EncodedValue> =
            serde_json::from_value(graph_json).expect("deserialize graph ref");
        assert_eq!(graph_back.workflow_name(), RefFact::NotKnown);
        assert_eq!(graph_back.workflow_version(), RefFact::NotKnown);
    }
}
