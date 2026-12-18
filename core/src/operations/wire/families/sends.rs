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

use std::sync::Arc;

use crate::broker::outbox::{AppOutbox, DeferredCallRecord, DeferredCallStorage};
use crate::broker::pools::{app_outbox_relay_pool, PoolSettingsError};
use crate::catalog::InvalidCallCode;
use crate::core::config::app_databases::AppDatabaseLocation;
use crate::db::{ConnectionEnvironment, LoopWork};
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
    built, BuildContext, BuildFailure, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use crate::operations::{CallName, CoreOperation, NoWaitOperation};
use crate::refusal::{CallField, Failure, RefusalKind, RefusalOf, SubjectTarget};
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
const _: () = assert!(matches!(
    reached_from_no_wait::<SendTaskBatch>(),
    ReachedFrom::AppAndAttempt
));
const _: () = assert!(matches!(
    reached_from_no_wait::<StartWorkflowBatch>(),
    ReachedFrom::AppAndAttempt
));
const _: () = assert!(matches!(
    reached_from_no_wait::<SignalWorkflow>(),
    ReachedFrom::AppAndAttempt
));
const _: () = assert!(matches!(
    reached_from_no_wait::<SignalOrStartWorkflow>(),
    ReachedFrom::AppAndAttempt
));

impl WireOperation for SendTask {
    const NAME: &'static str = "send_task";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = SendTaskRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

    fn build<'a>(request: SendTaskRequest, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(build::task_send(request, context))
    }
}

impl WireOperation for SendTaskBatch {
    const NAME: &'static str = "send_task_batch";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = SendTaskBatchRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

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
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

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
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

    fn build<'a>(
        request: StartWorkflowRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let form = request.workflow.form;
            let prepared = build::workflow_start(request, context, contract_of::<Self>()).await?;
            StartWorkflow::of_prepared(prepared, form).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for StartWorkflowBatch {
    const NAME: &'static str = "start_workflow_batch";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = StartWorkflowBatchRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

    fn build<'a>(
        request: StartWorkflowBatchRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let form = request.workflow.form;
            let prepared =
                build::workflow_start_batch(request, context, contract_of::<Self>()).await?;
            StartWorkflowBatch::of_prepared(prepared, form).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for RerunWorkflowRun {
    const NAME: &'static str = "rerun_workflow_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = RerunWorkflowRunRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

    fn build<'a>(
        request: RerunWorkflowRunRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let rerun = build::workflow_rerun(request, context, contract_of::<Self>()).await?;
            let definition =
                build::workflow_rerun_definition(&rerun, context, contract_of::<Self>()).await?;
            RerunWorkflowRun::new(rerun, definition).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for SignalWorkflow {
    const NAME: &'static str = "signal_workflow";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = SignalWorkflowRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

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
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = SignalOrStartWorkflowRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.subject_target()
    }

    fn build<'a>(
        request: SignalOrStartWorkflowRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let form = request.workflow.form;
            let call = build::signal_or_start(request, context, contract_of::<Self>()).await?;
            SignalOrStartWorkflow::prepare(call, form).map_err(BuildFailure::Refused)
        })
    }
}

impl WireOperation for TaskRunForKey {
    const NAME: &'static str = "task_run_for_key";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for WorkflowRunForKey {
    const NAME: &'static str = "workflow_run_for_key";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

/// The answer read of the deferred call `call` for the client of `context`.
///
/// A call deferred into the outbox of a separate app database is read on a
/// pool that the build opens on that database from the declaration of the
/// client (it connects at its first checkout, and the answer closes it).
///
/// Errors: `InvalidCall(APP_DATABASE_NOT_IN_CONFIG, database)` for a record
/// whose database the client does not declare;
/// `InvalidCall(CALL_OF_ANOTHER_DATABASE, call)` for a record of a separate
/// database that the client declares as the horsies database; the failure of
/// the pool settings (a URL, a TLS file or the environment that cannot be
/// read).
fn call_answer_of(
    call: DeferredCallRecord,
    context: &BuildContext<'_>,
) -> Result<CallAnswer, Failure> {
    match call.storage {
        DeferredCallStorage::SameDbInline | DeferredCallStorage::SameDbHeld => {
            let expected_database = expected_horsies_name(context.checked, &call);
            Ok(CallAnswer {
                call,
                source: CallAnswerSource::Horsies { expected_database },
            })
        }
        DeferredCallStorage::SeparateAppOutbox => {
            let source = separate_source(&call, context)?;
            Ok(CallAnswer { call, source })
        }
    }
}

/// The source of the answer of a call deferred into a separate app database:
/// its outbox and a pool on it.
fn separate_source(
    call: &DeferredCallRecord,
    context: &BuildContext<'_>,
) -> Result<CallAnswerSource, Failure> {
    let site = resolve::build_site(CallName::CallAnswer);
    let refused = |code: InvalidCallCode, field: CallField, detail: String| {
        Failure::refused(RefusalKind::InvalidCall { code, field }, &detail)
    };
    let app_databases = context.checked.config().app_databases.app_databases();
    let declared = app_databases
        .declared(call.app_database.as_str())
        .map_err(|error| {
            refused(
                InvalidCallCode::AppDatabaseNotInConfig,
                CallField::Database,
                error.to_string(),
            )
        })?;
    let AppDatabaseLocation::Separate(separate) = declared.location() else {
        return Err(refused(
            InvalidCallCode::CallOfAnotherDatabase,
            CallField::Call,
            format!(
                "the call is in the outbox of app database {}, which this client declares as the horsies database",
                call.app_database
            ),
        ));
    };
    let environment = ConnectionEnvironment::capture()
        .map_err(|cause| PoolSettingsError::Environment(cause).failure(&site))?;
    let pool = app_outbox_relay_pool(
        separate.database_url(),
        context.checked.config().connect().config(),
        LoopWork::NoLoops,
        &environment,
    )
    .map_err(|error| error.failure(&site))?;
    Ok(CallAnswerSource::App {
        outbox: AppOutbox::of_declaration(declared.name().clone(), separate),
        pool: Arc::new(pool),
    })
}

impl WireOperation for CallAnswer {
    const NAME: &'static str = "call_answer";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = CallAnswerRequest;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn build<'a>(
        request: CallAnswerRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        let site = resolve::build_site(CallName::CallAnswer);
        let built_answer = DeferredCallRecord::parse(&request.call.0)
            .map_err(|error| error.failure(&site))
            .and_then(|call| call_answer_of(call, context))
            .map_err(BuildFailure::Failed);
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
