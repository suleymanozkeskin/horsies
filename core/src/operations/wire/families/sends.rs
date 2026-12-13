//! The creating calls and their reads on the wire: v9 `send`, `send_batch`,
//! `start`, `start_batch`, `rerun` (task and workflow, keyed or not),
//! `signal`, `signal_or_start`, `run_for_key` (task and workflow) and
//! `call_answer`.
//!
//! - [`requests`]: the members of `args`, with [`values`] for the retention,
//!   the key, the due time, the deadlines, the run limit and the trace.
//! - [`build`]: from a request to the prepared operation, with [`resolve`]
//!   for the reads that a build needs (the retention class, the location of a
//!   workflow run, the database clock).
//! - [`answers`] and [`keyed_answers`]: the answers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod answers;
pub mod build;
pub mod keyed_answers;
pub mod requests;
pub mod resolve;
pub mod values;

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod workflow_tests;

use crate::broker::outbox::{DeferredCallRecord, DeferredCallStorage};
use crate::operations::sends::keyed::{
    CallAnswer, CallAnswerSource, TaskRunForKey, WorkflowRunForKey,
};
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::{
    RerunWorkflowRun, StartWorkflow, StartWorkflowBatch,
};
use crate::operations::wire::families::caller::database::expected_horsies_name;
use crate::operations::wire::operation::{
    built, BuildContext, BuildFailure, BuildFuture, ReachedFrom, WireOperation,
};
use crate::operations::{CallName, CoreOperation, NoWaitOperation};
use crate::refusal::{ContractDefect, DefectCause, DefectSubject, HorsiesDefect, RefusalOf};
use build::CallContract;
use requests::{
    CallAnswerRequest, RerunTaskRunRequest, RerunWorkflowRunRequest, SendTaskBatchRequest,
    SendTaskRequest, SignalOrStartWorkflowRequest, SignalWorkflowRequest,
    StartWorkflowBatchRequest, StartWorkflowRequest,
};

/// The contract of the own-pool operation `O`.
const fn contract_of<O: CoreOperation>() -> CallContract {
    CallContract {
        call: O::CALL,
        refusals: O::REFUSALS,
    }
}

/// Who may run the no-wait operation `O`: an operation that waits for
/// nothing is reached from the body of an attempt as well.
const fn reached_from_no_wait<O: NoWaitOperation + WireOperation>() -> ReachedFrom {
    O::REACHED_FROM
}

const _: () = assert!(matches!(
    reached_from_no_wait::<SendTask>(),
    ReachedFrom::AppAndAttempt
));
const _: () = assert!(matches!(
    reached_from_no_wait::<StartWorkflow>(),
    ReachedFrom::AppAndAttempt
));

impl WireOperation for SendTask {
    const NAME: &'static str = "send_task";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = SendTaskRequest;

    fn build<'a>(request: SendTaskRequest, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(build::task_send(request, context))
    }
}

impl WireOperation for SendTaskBatch {
    const NAME: &'static str = "send_task_batch";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = SendTaskBatchRequest;

    fn build<'a>(
        request: SendTaskBatchRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(build::task_send_batch(request, context))
    }
}

impl WireOperation for RerunTaskRun {
    const NAME: &'static str = "rerun_task_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = RerunTaskRunRequest;

    fn build<'a>(
        request: RerunTaskRunRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(build::task_rerun(request, context))
    }
}

impl WireOperation for StartWorkflow {
    const NAME: &'static str = "start_workflow";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = StartWorkflowRequest;

    fn build<'a>(
        request: StartWorkflowRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let prepared = build::workflow_start(request, context, contract_of::<Self>()).await?;
            StartWorkflow::of_prepared(prepared).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for StartWorkflowBatch {
    const NAME: &'static str = "start_workflow_batch";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = StartWorkflowBatchRequest;

    fn build<'a>(
        request: StartWorkflowBatchRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let prepared =
                build::workflow_start_batch(request, context, contract_of::<Self>()).await?;
            StartWorkflowBatch::of_prepared(prepared).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for RerunWorkflowRun {
    const NAME: &'static str = "rerun_workflow_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = RerunWorkflowRunRequest;

    fn build<'a>(
        request: RerunWorkflowRunRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let rerun = build::workflow_rerun(request, context, contract_of::<Self>()).await?;
            RerunWorkflowRun::new(rerun).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for SignalWorkflow {
    const NAME: &'static str = "signal_workflow";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = SignalWorkflowRequest;

    fn build<'a>(
        request: SignalWorkflowRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let signal = build::signal(request, context, contract_of::<Self>()).await?;
            SignalWorkflow::prepare(signal).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for SignalOrStartWorkflow {
    const NAME: &'static str = "signal_or_start_workflow";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = SignalOrStartWorkflowRequest;

    fn build<'a>(
        request: SignalOrStartWorkflowRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let call = build::signal_or_start(request, context, contract_of::<Self>()).await?;
            SignalOrStartWorkflow::prepare(call).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for TaskRunForKey {
    const NAME: &'static str = "task_run_for_key";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for WorkflowRunForKey {
    const NAME: &'static str = "workflow_run_for_key";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

/// The answer read of the deferred call `call` for the client of `context`.
///
/// A call deferred into the outbox of a separate app database needs a pool
/// on that database, which the connected client does not hold: the defect
/// `AppDatabasePoolNotHeld`.
fn call_answer_of(call: DeferredCallRecord, context: &BuildContext<'_>) -> CallAnswer {
    match call.storage {
        DeferredCallStorage::SameDbInline | DeferredCallStorage::SameDbHeld => {
            let expected_database = expected_horsies_name(context.checked, &call);
            CallAnswer {
                call,
                source: CallAnswerSource::Horsies { expected_database },
            }
        }
        DeferredCallStorage::SeparateAppOutbox => HorsiesDefect {
            subject: DefectSubject::Call(CallName::CallAnswer),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::AppDatabasePoolNotHeld,
            },
        }
        .raise(),
    }
}

impl WireOperation for CallAnswer {
    const NAME: &'static str = "call_answer";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = CallAnswerRequest;

    fn build<'a>(
        request: CallAnswerRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        let site = resolve::build_site(CallName::CallAnswer);
        let built_answer = DeferredCallRecord::parse(&request.call.0)
            .map(|call| call_answer_of(call, context))
            .map_err(|error| BuildFailure::Failed(error.failure(&site)));
        Box::pin(std::future::ready(built_answer))
    }
}

crate::wire_family!(
    SendTask,
    SendTaskBatch,
    RerunTaskRun,
    StartWorkflow,
    StartWorkflowBatch,
    RerunWorkflowRun,
    SignalWorkflow,
    SignalOrStartWorkflow,
    TaskRunForKey,
    WorkflowRunForKey,
    CallAnswer,
);
