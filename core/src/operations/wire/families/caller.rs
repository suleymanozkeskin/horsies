//! The calls inside a caller's transaction on the wire: v9 `send`,
//! `send_batch`, `start`, `start_batch`, `rerun`, `rerun_keyed`, `signal`
//! and `signal_or_start` of `app.transaction(conn)` and of
//! `app.transaction(conn, database=name)`.
//!
//! A request is `{"database": ..., "call": <the request of the own-pool
//! operation>}`: the call reads as the own-pool call does, and its database
//! ([`database`]) says where its rows go. The answers are in [`answers`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
#![expect(
    clippy::enum_variant_names,
    reason = "the closed name set that wire_caller_family! makes has one variant for each \
              caller operation type, and every such type ends in InCaller"
)]

pub mod answers;
pub mod database;
pub(crate) mod outbox;
#[cfg(test)]
mod outbox_tests;
pub(crate) mod step_tx;

#[cfg(test)]
mod tests;

use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::signals::{SignalOrStartWorkflowInCaller, SignalWorkflowInCaller};
use crate::operations::caller::task_send::{
    RerunTaskRunInCaller, SendTaskBatchInCaller, SendTaskInCaller,
};
use crate::operations::caller::workflow_start::{
    RerunWorkflowRunInCaller, StartWorkflowBatchInCaller, StartWorkflowInCaller,
};
use crate::operations::wire::families::sends::build::{self, CallContract};
use crate::operations::wire::families::sends::requests::{
    RerunTaskRunRequest, RerunWorkflowRunRequest, SendTaskBatchRequest, SendTaskRequest,
    SignalOrStartWorkflowRequest, SignalWorkflowRequest, StartWorkflowBatchRequest,
    StartWorkflowRequest,
};
use crate::operations::wire::operation::{
    BuildContext, BuildFailure, BuildFuture, StepCallerFuture, WireCallKind, WireCallerOperation,
};
use crate::operations::CallerOperation;
use crate::refusal::{CallField, SubjectTarget};
use crate::wire_request;
use crate::workflow_engine::durable::database_step::DatabaseStepTx;
use database::{resolve_database, CallerDatabaseWire, ResolvedDatabase};

/// A call in the caller's transaction: the database of the caller's
/// connection and the call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InCaller<R> {
    pub database: CallerDatabaseWire,
    pub call: R,
}

wire_request!(InCaller<SendTaskRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: SendTaskRequest => CallField::Call,
});

wire_request!(InCaller<SendTaskBatchRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: SendTaskBatchRequest => CallField::Call,
});

wire_request!(InCaller<RerunTaskRunRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: RerunTaskRunRequest => CallField::Call,
});

wire_request!(InCaller<StartWorkflowRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: StartWorkflowRequest => CallField::Call,
});

wire_request!(InCaller<StartWorkflowBatchRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: StartWorkflowBatchRequest => CallField::Call,
});

wire_request!(InCaller<RerunWorkflowRunRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: RerunWorkflowRunRequest => CallField::Call,
});

wire_request!(InCaller<SignalWorkflowRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: SignalWorkflowRequest => CallField::Call,
});

wire_request!(InCaller<SignalOrStartWorkflowRequest> {
    database: CallerDatabaseWire => CallField::Database,
    call: SignalOrStartWorkflowRequest => CallField::Call,
});

/// The contract of the caller operation `O`.
pub(super) const fn contract_of<O: CallerOperation>() -> CallContract {
    CallContract {
        call: O::CALL,
        refusals: O::REFUSALS,
    }
}

/// The database that `wire` names for the client of `context`.
fn database_of(
    context: &BuildContext<'_>,
    wire: &CallerDatabaseWire,
) -> Result<ResolvedDatabase, BuildFailure> {
    resolve_database(context.checked, wire).map_err(BuildFailure::Failed)
}

impl WireCallerOperation for SendTaskInCaller {
    const NAME: &'static str = "send_task_in_caller";
    type Request = InCaller<SendTaskRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            match &on.database {
                CallerDatabase::Horsies => {
                    let send = build::task_send(request.call, context).await?;
                    Ok(SendTaskInCaller::new(send, on.database, on.record_name))
                }
                CallerDatabase::App(outbox) => {
                    let row = outbox::send(&request.call, context, outbox)?;
                    Ok(SendTaskInCaller::new_outbox(
                        row,
                        on.database,
                        on.record_name,
                    ))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_send(request, tx))
    }
}

impl WireCallerOperation for SendTaskBatchInCaller {
    const NAME: &'static str = "send_task_batch_in_caller";
    type Request = InCaller<SendTaskBatchRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            match &on.database {
                CallerDatabase::Horsies => {
                    let batch = build::task_send_batch(request.call, context).await?;
                    Ok(SendTaskBatchInCaller::new(
                        batch,
                        on.database,
                        on.record_name,
                    ))
                }
                CallerDatabase::App(outbox) => {
                    let row = outbox::send_batch(&request.call, context, outbox)?;
                    Ok(SendTaskBatchInCaller::new_outbox(
                        row,
                        on.database,
                        on.record_name,
                    ))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_send_batch(request, tx))
    }
}

impl WireCallerOperation for RerunTaskRunInCaller {
    const NAME: &'static str = "rerun_task_run_in_caller";
    type Request = InCaller<RerunTaskRunRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            match &on.database {
                CallerDatabase::Horsies => {
                    let rerun = build::task_rerun(request.call, context).await?;
                    Ok(RerunTaskRunInCaller::new(
                        rerun,
                        on.database,
                        on.record_name,
                    ))
                }
                CallerDatabase::App(outbox) => {
                    let source = request.call.source.uuid();
                    let row = outbox::task_rerun(&request.call, context, outbox)?;
                    Ok(RerunTaskRunInCaller::new_outbox(
                        row,
                        source,
                        on.database,
                        on.record_name,
                    ))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_task_rerun(request, tx))
    }
}

impl WireCallerOperation for StartWorkflowInCaller {
    const NAME: &'static str = "start_workflow_in_caller";
    type Request = InCaller<StartWorkflowRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            let definition = request.call.workflow.definition();
            match &on.database {
                CallerDatabase::Horsies => {
                    let prepared =
                        build::workflow_start(request.call, context, contract_of::<Self>()).await?;
                    Ok(StartWorkflowInCaller::new(
                        prepared,
                        definition,
                        on.database,
                        on.record_name,
                    ))
                }
                CallerDatabase::App(outbox) => {
                    let row = outbox::start(&request.call, context, outbox)?;
                    Ok(StartWorkflowInCaller::new_outbox(
                        row,
                        definition,
                        on.database,
                        on.record_name,
                    ))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_start(request, tx))
    }
}

impl WireCallerOperation for StartWorkflowBatchInCaller {
    const NAME: &'static str = "start_workflow_batch_in_caller";
    type Request = InCaller<StartWorkflowBatchRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            let definition = request.call.workflow.definition();
            match &on.database {
                CallerDatabase::Horsies => {
                    let prepared =
                        build::workflow_start_batch(request.call, context, contract_of::<Self>())
                            .await?;
                    Ok(StartWorkflowBatchInCaller::new(
                        prepared,
                        definition,
                        on.database,
                        on.record_name,
                    ))
                }
                CallerDatabase::App(outbox) => {
                    let row = outbox::start_batch(&request.call, context, outbox)?;
                    Ok(StartWorkflowBatchInCaller::new_outbox(
                        row,
                        definition,
                        on.database,
                        on.record_name,
                    ))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_start_batch(request, tx))
    }
}

impl WireCallerOperation for RerunWorkflowRunInCaller {
    const NAME: &'static str = "rerun_workflow_run_in_caller";
    type Request = InCaller<RerunWorkflowRunRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            match &on.database {
                CallerDatabase::Horsies => {
                    let rerun =
                        build::workflow_rerun(request.call, context, contract_of::<Self>()).await?;
                    Ok(RerunWorkflowRunInCaller::new(
                        rerun,
                        on.database,
                        on.record_name,
                    ))
                }
                CallerDatabase::App(outbox) => {
                    let source = request.call.source.uuid();
                    let row = outbox::workflow_rerun(&request.call, context, outbox)?;
                    Ok(RerunWorkflowRunInCaller::new_outbox(
                        row,
                        source,
                        on.database,
                        on.record_name,
                    ))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_workflow_rerun(request, tx))
    }
}

impl WireCallerOperation for SignalWorkflowInCaller {
    const NAME: &'static str = "signal_workflow_in_caller";
    type Request = InCaller<SignalWorkflowRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            match on.database {
                CallerDatabase::Horsies => {
                    let (signal, knowledge) =
                        build::signal_in_caller(request.call, context, contract_of::<Self>())
                            .await?;
                    SignalWorkflowInCaller::on_horsies(signal, knowledge, on.record_name)
                        .map_err(BuildFailure::Refused)
                }
                CallerDatabase::App(outbox) => {
                    let target = request.call.run.uuid();
                    let row = outbox::signal(&request.call, context, &outbox)?;
                    Ok(SignalWorkflowInCaller::outbox(row, target))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_signal(request, tx))
    }
}

impl WireCallerOperation for SignalOrStartWorkflowInCaller {
    const NAME: &'static str = "signal_or_start_workflow_in_caller";
    type Request = InCaller<SignalOrStartWorkflowRequest>;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        request.call.subject_target()
    }

    fn caller_database(request: &Self::Request) -> &CallerDatabaseWire {
        &request.database
    }

    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let on = database_of(context, &request.database)?;
            let definition = request.call.workflow.definition();
            match on.database {
                CallerDatabase::Horsies => {
                    let call = build::signal_or_start(request.call, context, contract_of::<Self>())
                        .await?;
                    SignalOrStartWorkflowInCaller::on_horsies(call, definition, on.record_name)
                        .map_err(BuildFailure::Refused)
                }
                CallerDatabase::App(outbox) => {
                    let row = outbox::signal_or_start(&request.call, context, &outbox)?;
                    let new_run_id = row.command_id;
                    Ok(SignalOrStartWorkflowInCaller::outbox(
                        row, definition, new_run_id,
                    ))
                }
            }
        })
    }

    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a,
    {
        Box::pin(step_tx::run_signal_or_start(request, tx))
    }
}

crate::wire_caller_family!(
    SendTaskInCaller,
    SendTaskBatchInCaller,
    RerunTaskRunInCaller,
    StartWorkflowInCaller,
    StartWorkflowBatchInCaller,
    RerunWorkflowRunInCaller,
    SignalWorkflowInCaller,
    SignalOrStartWorkflowInCaller,
);
