//! The context of the core as the test build of this crate sees it: the live one, or a list of recorded answers.
//!
//! Its methods have the names and the types of `DurableContextHandle`, which stands in its place in every other build.

use std::collections::VecDeque;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use perennial_core::host::{
    BodyFacts, ContextAnswer, ContextReply, DatabaseStepCall, DurableBodyError, DurableBodyResult,
    DurableChildRequest, DurableContextHandle, DurableHandle, DurableSleepRequest,
    DurableStepOutcome, DurableTaskBatch, DurableTaskRequest, InlineStepCall, ReceivedSignal,
    RecordBegun, RecordComputed, RecordSlot, RecordedSignalOrStart, UnreadableRecord,
};
use perennial_core::operations::wire::context::calls::WireContextCall;
use perennial_core::operations::wire::context::requests::SignalOrStartCall;
use perennial_core::operations::wire::families::sends::values::RetentionWire;
use perennial_core::refusal::BoundedText;
use uuid::Uuid;

/// A recorded answer to one call of a body.
#[derive(Debug)]
pub(crate) enum RecordedAnswer {
    Context(ContextAnswer),
    /// `signal_or_start` gives the retention of the run beside its answer.
    SignalOrStart(RecordedSignalOrStart, Option<RetentionWire>),
    SegmentStepsLeft(u32),
}

/// The answers that the calls of a body have not taken yet.
#[derive(Debug)]
pub(crate) struct RecordedAnswers(Mutex<VecDeque<RecordedAnswer>>);

impl RecordedAnswers {
    fn next(&self) -> RecordedAnswer {
        self.0
            .lock()
            .expect("no call panics with the lock")
            .pop_front()
            .expect("the body made more calls than the test gave answers for")
    }
}

pub(crate) enum CoreContext {
    Live(DurableContextHandle),
    Recorded(RecordedAnswers),
}

impl From<DurableContextHandle> for CoreContext {
    fn from(core: DurableContextHandle) -> CoreContext {
        CoreContext::Live(core)
    }
}

/// The calls with a typed answer.
macro_rules! typed_calls {
    ($($name:ident($($argument:ident: $given:ty),*) -> $answer:ty = $variant:pat => $value:expr),+ $(,)?) => {
        impl CoreContext {
            $(pub(crate) async fn $name(&self, $($argument: $given),*) -> Result<$answer, DurableBodyError> {
                match self {
                    CoreContext::Live(core) => core.$name($($argument),*).await,
                    CoreContext::Recorded(answers) => match answers.next() {
                        RecordedAnswer::Context($variant) => Ok($value),
                        other => panic!(concat!(stringify!($name), " got the answer {:?}"), other),
                    },
                }
            })+
        }
    };
}

typed_calls! {
    run_step(request: DurableTaskRequest) -> DurableStepOutcome = ContextAnswer::StepOutcome(outcome) => outcome,
    start_step(request: DurableTaskRequest) -> DurableHandle = ContextAnswer::Handle(handle) => handle,
    start_steps(batch: DurableTaskBatch) -> Vec<DurableHandle> = ContextAnswer::Handles(handles) => handles,
    run_inline_step(step: InlineStepCall) -> DurableStepOutcome = ContextAnswer::StepOutcome(outcome) => outcome,
    run_database_step(step: DatabaseStepCall) -> DurableStepOutcome = ContextAnswer::StepOutcome(outcome) => outcome,
    run_child(request: DurableChildRequest) -> DurableStepOutcome = ContextAnswer::StepOutcome(outcome) => outcome,
    start_child(request: DurableChildRequest) -> DurableHandle = ContextAnswer::Handle(handle) => handle,
    sleep(request: DurableSleepRequest) -> () = ContextAnswer::Done => (),
    stop_steps(handles: Vec<DurableHandle>) -> () = ContextAnswer::Done => (),
    record_begin() -> RecordBegun = ContextAnswer::RecordBegun(begun) => begun,
    record_finish(slot: RecordSlot, computed: RecordComputed) -> DurableStepOutcome = ContextAnswer::StepOutcome(outcome) => outcome,
    patch_applies(patch_id: String) -> bool = ContextAnswer::Bool(applies) => applies,
    now() -> DateTime<Utc> = ContextAnswer::Time(now) => now,
    new_id() -> Uuid = ContextAnswer::Id(id) => id,
    publish(name: String, plain_value: Vec<u8>) -> () = ContextAnswer::Done => (),
    reply(received: ReceivedSignal, plain_value: Vec<u8>) -> () = ContextAnswer::Done => (),
}

impl CoreContext {
    pub(crate) fn recorded(answers: Vec<RecordedAnswer>) -> CoreContext {
        CoreContext::Recorded(RecordedAnswers(Mutex::new(answers.into())))
    }

    pub(crate) fn facts(&self) -> &BodyFacts {
        match self {
            CoreContext::Live(core) => core.facts(),
            CoreContext::Recorded(_) => panic!("a recorded context has no facts of a run"),
        }
    }

    pub(crate) fn workflow_run_id(&self) -> Uuid {
        match self {
            CoreContext::Live(core) => core.workflow_run_id(),
            CoreContext::Recorded(_) => Uuid::nil(),
        }
    }

    pub(crate) async fn dispatch_named(&self, call: WireContextCall) -> ContextReply {
        match self {
            CoreContext::Live(core) => core.dispatch_named(call).await,
            CoreContext::Recorded(answers) => match answers.next() {
                RecordedAnswer::Context(answer) => ContextReply::Answer(answer),
                other => panic!("{call:?} got the answer {other:?}"),
            },
        }
    }

    pub(crate) async fn dispatch_signal_or_start_named(
        &self,
        call: SignalOrStartCall,
    ) -> Result<(RecordedSignalOrStart, Option<RetentionWire>), ContextReply> {
        match self {
            CoreContext::Live(core) => core.dispatch_signal_or_start_named(call).await,
            CoreContext::Recorded(answers) => match answers.next() {
                RecordedAnswer::SignalOrStart(answer, retention) => Ok((answer, retention)),
                other => panic!("signal_or_start got the answer {other:?}"),
            },
        }
    }

    pub(crate) fn keep_unreadable_record(
        &self,
        record: UnreadableRecord,
        declared_type: &BoundedText,
        cause: &BoundedText,
    ) {
        match self {
            CoreContext::Live(core) => core.keep_unreadable_record(record, declared_type, cause),
            // The panic of the client goes on, and the test reads it.
            CoreContext::Recorded(_) => {}
        }
    }

    pub(crate) fn keep_refused_call(&self, cause: &BoundedText) {
        match self {
            CoreContext::Live(core) => core.keep_refused_call(cause),
            // The panic of the client goes on, and the test reads it.
            CoreContext::Recorded(_) => {}
        }
    }

    pub(crate) fn segment_steps_left(&self) -> Result<u32, DurableBodyError> {
        match self {
            CoreContext::Live(core) => core.segment_steps_left(),
            CoreContext::Recorded(answers) => match answers.next() {
                RecordedAnswer::SegmentStepsLeft(left) => Ok(left),
                other => panic!("segment_steps_left got the answer {other:?}"),
            },
        }
    }

    pub(crate) fn new_segment_of(
        &self,
        target_workflow: &str,
        carry: Vec<u8>,
        target_version: Option<i16>,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        match self {
            CoreContext::Live(core) => core.new_segment_of(target_workflow, carry, target_version),
            CoreContext::Recorded(_) => panic!("no recorded answer of new_segment is read here"),
        }
    }
}
