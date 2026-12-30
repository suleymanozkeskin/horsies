//! The typed entry of `attempt.app`: the operations that a body of an attempt
//! calls on the app (a send, a start, a published read, a command), each with
//! its typed request and its typed answer.
//!
//! A direct attempt builds the operation from the request with the facts of the
//! client that serves its worker, and runs it with the origin of the attempt. A
//! relayed attempt writes the request, relays it, and reads the answer with the
//! reader of the answer type: the type that the answer writer of the operation
//! writes.
//! The operations are one list, [`attempt_app_operations!`], which gives each
//! its [`AttemptAppOperation`] impl and the list of their wire names.
//!
//! The state reads (`ReadTaskState`, `ReadWorkflowState`) answer the public
//! state of the run, which holds the facts that the wire carries and no
//! database-only fact, so their answers read back from the wire.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

#[cfg(test)]
mod tests;

use crate::client_calls::attempt::{AttemptApp, AttemptHandle};
use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, FailWorkflowRun, MoveWorkflowToVersion, PauseWorkflowRun,
    RequestWorkflowEnd, ResumeWorkflowRun, UnblockWorkflowRun,
};
use crate::operations::reads::{
    ReadTaskPublished, ReadTaskState, ReadWorkflowDefinition, ReadWorkflowPublished,
    ReadWorkflowState,
};
use crate::operations::repeat::Repeat;
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::{StartWorkflow, StartWorkflowBatch};
use crate::operations::wire::operation::{AttemptAppOperation, WireOperation};
use crate::operations::wire::run::{read_back, refusal_of_build};
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal,
    SubjectTarget,
};

/// States the operations of `attempt.app` once: each gets its
/// [`AttemptAppOperation`] impl, and [`ATTEMPT_APP_NAMES`] lists their wire
/// names.
macro_rules! attempt_app_operations {
    ($( $op:ty ),+ $(,)?) => {
        $( impl AttemptAppOperation for $op {} )+

        /// The wire names of the operations that have a typed entry.
        pub(crate) const ATTEMPT_APP_NAMES: &[&str] = &[
            $( <$op as WireOperation>::NAME ),+
        ];
    };
}

attempt_app_operations!(
    SendTask,
    SendTaskBatch,
    StartWorkflow,
    StartWorkflowBatch,
    SignalWorkflow,
    SignalOrStartWorkflow,
    ReadTaskState,
    ReadWorkflowState,
    ReadWorkflowDefinition,
    ReadTaskPublished,
    ReadWorkflowPublished,
    CancelTaskRun,
    CancelWorkflowRun,
    PauseWorkflowRun,
    ResumeWorkflowRun,
    UnblockWorkflowRun,
    FailWorkflowRun,
    RequestWorkflowEnd,
    MoveWorkflowToVersion,
    Repeat,
);

/// Runs the operation `O` built from `request`, in this process, as the
/// attempt of `handle`.
///
/// Steps, in order: the request passes the reader of the wire, as the request
/// of a relayed call does; the checks of the client that serves the worker of
/// the attempt; the build from the facts of that client; the run, with the
/// origin of the attempt as the origin of the call.
///
/// Errors: the refusal of the call, or of its build. A handle that no client
/// serves raises the defect `AttemptServesNoApp`.
pub(crate) async fn run_app_here<O: AttemptAppOperation>(
    handle: &AttemptHandle,
    request: O::Request,
) -> Result<O::Answer, Refusal> {
    let here = handle.here();
    let AttemptApp::OfClient(facts) = here.app else {
        PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::Dispatch),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::AttemptServesNoApp,
            },
        }
        .raise()
    };
    let target = O::target_of(&request);
    let request = read_back(O::CALL, target.clone(), O::REFUSALS, &request)?;
    facts.admitted_subject(O::CALL, target.clone())?;
    // The context of an attempt reads the left-out options from the registry: an attempt
    // makes one try and cannot build its operation again.
    let context = facts.build_context(here.origin, here.connected);
    let operation = O::build(request, &context)
        .await
        .map_err(|failure| refusal_of_build(O::CALL, target, failure, O::REFUSALS))?;
    operation.run_in_attempt(handle).await
}
