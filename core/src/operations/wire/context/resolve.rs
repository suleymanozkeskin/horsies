//! Resolution of registry names on context wire calls into internal registry
//! ids, and reverse resolution of retention class ids on wire answers.
//!
//! Each lookup runs through [`DurableRegistryCache`] before any journal write:
//! registered rows are cached in memory for the worker's lifetime, while
//! unregistered names are never cached and answer the existing not-registered
//! refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::{checkout_batch, column, query_on};
use crate::broker::error::BrokerError;
use crate::broker::registries::RetentionFamily;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::DeployCode;
use crate::db::{ParameterType, TypedStatement};
use crate::host::{ContextAnswer, ContextCall};
use crate::operations::wire::context::answers::{
    RecordedReplyWire, RecordedSendWire, RecordedSignalOrStartWire, RecordedSignalWire,
    RecordedStartWire, RunLimitCapacity, SignalOrStartRefusalWire, StatementOutcomeWire,
};
use crate::operations::wire::context::calls::WireContextCall;
use crate::operations::wire::context::members::{
    HandleWire, RunLocationWire, StepOutcomeWire, TaskLocationWire,
};
use crate::operations::wire::context::request_members::{
    ChangeOfWire, ReadTargetWire, ReadWhatWire, TaskFactWire, WaitMemberWire, WatchedFactWire,
    WorkflowFactWire,
};
use crate::operations::wire::context::requests::{ReadOtherRunCall, WaitAllCall, WaitFirstCall};
use crate::operations::wire::context::scalars::NoMembers;
use crate::operations::wire::context::wait_answers::{
    RecordedCancelWire, RecordedCommandWire, RecordedEndRequestWire, RecordedReadWire,
    WaitAllAnswerWire, WaitFirstAnswerWire,
};
use crate::operations::wire::families::sends::values::RetentionWire;
use crate::operations::wire::operation::WireAnswer;
use crate::operations::wire::run::encode_answer;
use crate::workflow_engine::change_waiters::{
    TaskRunFact, TaskRunLocation, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::recorded_calls::{
    RecordedReadTarget, RecordedReadWhat, RecordedRunRefusal, RecordedSend, RecordedSignal,
    RecordedSignalOrStart, RecordedSignalOrStartRefusal, RecordedStart,
};
use crate::workflow_engine::durable::registry_cache::ValueNameOwner;
use crate::workflow_engine::durable::waits::{ChangeOfMember, WaitMember};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableContext, InvalidDurableCall, RecordBegun,
};
use crate::workflow_engine::quarantine::{QuarantineDetail, StepCallKind};
use crate::workflow_engine::signals::SentSignalRef;

/// An answer that has had any internal registry ids resolved to their wire
/// form, ready to be wrapped in [`WireReply::Answered`].
pub(crate) enum PreparedAnswer {
    Encoded(WireAnswer),
    RecordBegun(RecordBegun),
}

async fn resolve_retention_id(
    context: &DurableContext,
    family: RetentionFamily,
    retention: RetentionWire,
    call: StepCallKind,
) -> Result<i16, DurableBodyError> {
    let pool = context.pool();
    let log = context.statement_log();
    match context
        .registry_cache()
        .resolve_retention_id(&pool, log, family, retention)
        .await?
    {
        Some(id) => Ok(id),
        None => Err(DurableBodyError::Quarantine(
            QuarantineDetail::StepStartDeploymentProblem {
                step_seq: context.next_step_seq(),
                call,
                deploy_code: DeployCode::RetentionClassNotRegistered,
            },
        )),
    }
}

async fn resolve_retention_wire(
    context: &DurableContext,
    retention_class_id: i16,
) -> Result<RetentionWire, DurableBodyError> {
    let pool = context.pool();
    let log = context.statement_log();
    match context
        .registry_cache()
        .resolve_retention_wire(&pool, log, retention_class_id)
        .await?
    {
        Some(wire) => Ok(wire),
        None => Err(BrokerError::HistoryReadContract(format!(
            "retention class id {retention_class_id} is missing from horsies_retention_classes"
        ))
        .into()),
    }
}

async fn resolve_value_name_id(
    context: &DurableContext,
    owner: &ValueNameOwner,
    name: &str,
) -> Result<i32, DurableBodyError> {
    let pool = context.pool();
    let log = context.statement_log();
    match context
        .registry_cache()
        .resolve_value_name_id(&pool, log, owner, name)
        .await?
    {
        Some(id) => Ok(id),
        None => Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::PublishedValueNotDeclared {
                name: name.to_owned(),
                workflow: owner.name().to_owned(),
            },
        )),
    }
}

async fn resolve_run_location(
    context: &DurableContext,
    location: RunLocationWire,
    call: StepCallKind,
) -> Result<WorkflowRunLocation, DurableBodyError> {
    let retention_class_id =
        resolve_retention_id(context, RetentionFamily::Workflow, location.retention, call).await?;
    Ok(WorkflowRunLocation {
        workflow_run_id: location.workflow_run_id,
        retention_class_id,
    })
}

async fn resolve_task_location(
    context: &DurableContext,
    location: TaskLocationWire,
    call: StepCallKind,
) -> Result<TaskRunLocation, DurableBodyError> {
    let retention_class_id =
        resolve_retention_id(context, RetentionFamily::Task, location.retention, call).await?;
    Ok(TaskRunLocation {
        task_run_id: location.task_run_id,
        retention_class_id,
    })
}

async fn resolve_read_other_run(
    context: &DurableContext,
    call: ReadOtherRunCall,
) -> Result<ContextCall, DurableBodyError> {
    let (target, owner) = match call.target {
        ReadTargetWire::WorkflowRun { run, workflow_name } => {
            let resolved = resolve_run_location(context, run, StepCallKind::ReadOtherRun).await?;
            let owner = ValueNameOwner::Workflow(workflow_name.0.clone());
            (
                RecordedReadTarget::WorkflowRun {
                    run: resolved,
                    workflow_name: workflow_name.0,
                },
                owner,
            )
        }
        ReadTargetWire::TaskRun { run, task_name } => {
            let resolved = resolve_task_location(context, run, StepCallKind::ReadOtherRun).await?;
            let owner = ValueNameOwner::Task(task_name.0.clone());
            (
                RecordedReadTarget::TaskRun {
                    run: resolved,
                    task_name: task_name.0,
                },
                owner,
            )
        }
    };
    let what = match call.what {
        ReadWhatWire::State {} => RecordedReadWhat::State,
        ReadWhatWire::PublishedValue { value_name } => {
            let value_name_id = resolve_value_name_id(context, &owner, &value_name.0).await?;
            RecordedReadWhat::PublishedValue { value_name_id }
        }
    };
    Ok(ContextCall::ReadOtherRun { target, what })
}

async fn resolve_watched_fact(
    context: &DurableContext,
    watched: WatchedFactWire,
    call: StepCallKind,
) -> Result<WatchedFact, DurableBodyError> {
    match watched {
        WatchedFactWire::WorkflowRun { run, fact } => {
            let resolved_run = resolve_run_location(context, run, call).await?;
            let resolved_fact = match fact {
                WorkflowFactWire::End {} => WorkflowRunFact::End,
                WorkflowFactWire::State {} => WorkflowRunFact::State,
                WorkflowFactWire::PublishedValue {
                    workflow_name,
                    value_name,
                } => {
                    let owner = ValueNameOwner::Workflow(workflow_name.0);
                    let value_name_id =
                        resolve_value_name_id(context, &owner, &value_name.0).await?;
                    WorkflowRunFact::PublishedValue { value_name_id }
                }
            };
            Ok(WatchedFact::WorkflowRun {
                run: resolved_run,
                fact: resolved_fact,
            })
        }
        WatchedFactWire::TaskRun { run, fact } => {
            let resolved_run = resolve_task_location(context, run, call).await?;
            let resolved_fact = match fact {
                TaskFactWire::End {} => TaskRunFact::End,
                TaskFactWire::PublishedValue {
                    task_name,
                    value_name,
                } => {
                    let owner = ValueNameOwner::Task(task_name.0);
                    let value_name_id =
                        resolve_value_name_id(context, &owner, &value_name.0).await?;
                    TaskRunFact::PublishedValue { value_name_id }
                }
            };
            Ok(WatchedFact::TaskRun {
                run: resolved_run,
                fact: resolved_fact,
            })
        }
    }
}

async fn resolve_wait_members(
    context: &DurableContext,
    members: Vec<WaitMemberWire>,
    call: StepCallKind,
) -> Result<Vec<WaitMember>, DurableBodyError> {
    let mut resolved = Vec::with_capacity(members.len());
    for member in members {
        let converted = match member {
            WaitMemberWire::Step { handle } => WaitMember::Step(handle.into()),
            WaitMemberWire::Signal { arrival } => WaitMember::Signal(arrival.into()),
            WaitMemberWire::Change { member } => match member {
                ChangeOfWire::Observe { watched, after } => {
                    let watched = resolve_watched_fact(context, watched, call).await?;
                    WaitMember::Change(ChangeOfMember::Observe {
                        watched,
                        after: after.into(),
                    })
                }
                ChangeOfWire::Reply { sent } => {
                    let receiver = resolve_run_location(context, sent.receiver, call).await?;
                    WaitMember::Change(ChangeOfMember::Reply(SentSignalRef {
                        receiver,
                        dedup_digest: sent.dedup_digest,
                    }))
                }
            },
        };
        resolved.push(converted);
    }
    Ok(resolved)
}

async fn resolve_wait_first(
    context: &DurableContext,
    call: WaitFirstCall,
) -> Result<ContextCall, DurableBodyError> {
    let members = resolve_wait_members(context, call.members.0, StepCallKind::WaitFirst).await?;
    Ok(ContextCall::WaitFirst {
        members,
        until: call.until.into(),
    })
}

async fn resolve_wait_all(
    context: &DurableContext,
    call: WaitAllCall,
) -> Result<ContextCall, DurableBodyError> {
    let members = resolve_wait_members(context, call.members.0, StepCallKind::WaitAll).await?;
    Ok(ContextCall::WaitAll {
        members,
        early: call.early.0.into_iter().map(Into::into).collect(),
        until: call.until.into(),
    })
}

/// Resolves any named retention classes and published value names in `call`
/// into internal registry ids, yielding the typed [`ContextCall`].
pub(crate) async fn resolve_wire_call(
    context: &DurableContext,
    call: WireContextCall,
) -> Result<ContextCall, DurableBodyError> {
    let wf = RetentionFamily::Workflow;
    let task = RetentionFamily::Task;
    match call {
        WireContextCall::Direct(call) => Ok(call),
        WireContextCall::Send(c) => {
            let id = resolve_retention_id(context, task, c.retention, StepCallKind::Send).await?;
            Ok(ContextCall::Send(c.into_item(id)))
        }
        WireContextCall::Start(c) => {
            let id = resolve_retention_id(context, wf, c.retention, StepCallKind::Start).await?;
            Ok(ContextCall::Start(c.into_item(id)))
        }
        WireContextCall::Signal(c) => {
            let target =
                resolve_run_location(context, c.target.clone(), StepCallKind::Signal).await?;
            Ok(ContextCall::Signal(c.into_request(target)))
        }
        WireContextCall::SignalOrStart(c) => {
            let id =
                resolve_retention_id(context, wf, c.start.retention, StepCallKind::SignalOrStart)
                    .await?;
            Ok(ContextCall::SignalOrStart(c.into_request(id)))
        }
        WireContextCall::RequestEnd(c) => Ok(ContextCall::RequestEnd {
            target: resolve_run_location(context, c.target, StepCallKind::RequestEnd).await?,
            window: c.window.0,
            reason: c.reason.0,
        }),
        WireContextCall::CommandWorkflowRun(c) => Ok(ContextCall::CommandWorkflowRun {
            target: resolve_run_location(context, c.target, StepCallKind::CommandWorkflowRun)
                .await?,
            action: c.action.into(),
            reason: c.reason.0,
        }),
        WireContextCall::CancelTaskRun(c) => Ok(ContextCall::CancelTaskRun {
            target: resolve_task_location(context, c.target, StepCallKind::CancelTaskRun).await?,
            scope: c.scope.into(),
            reason: c.reason.0,
        }),
        WireContextCall::ReadOtherRun(c) => resolve_read_other_run(context, c).await,
        WireContextCall::WaitFirst(c) => resolve_wait_first(context, c).await,
        WireContextCall::WaitAll(c) => resolve_wait_all(context, c).await,
    }
}

/// Encodes `answer` into its wire form, resolving any internal retention class
/// id on a sent signal back to [`RetentionWire`].
pub(crate) async fn prepare_answer(
    context: &DurableContext,
    answer: ContextAnswer,
) -> Result<PreparedAnswer, DurableBodyError> {
    let encoded = match answer {
        ContextAnswer::Done => encode_answer(&NoMembers),
        ContextAnswer::StepOutcome(outcome) => encode_answer(&StepOutcomeWire::from(outcome)),
        ContextAnswer::Handle(step) => encode_answer(&HandleWire::from(step)),
        ContextAnswer::StepStatement(outcome) => {
            encode_answer(&StatementOutcomeWire::from(outcome))
        }
        ContextAnswer::Bool(flag) => encode_answer(&flag),
        ContextAnswer::Time(at) => encode_answer(&at),
        ContextAnswer::Id(id) => encode_answer(&id),
        ContextAnswer::RecordBegun(begun) => return Ok(PreparedAnswer::RecordBegun(begun)),
        ContextAnswer::Sent(sent) => {
            let capacity = capacity_of_send(context, &sent).await?;
            encode_answer(&RecordedSendWire::of(sent, capacity))
        }
        ContextAnswer::Started(started) => {
            let capacity = capacity_of_start(context, &started).await?;
            encode_answer(&RecordedStartWire::of(started, capacity))
        }
        ContextAnswer::Signalled(signal) => {
            encode_answer(&encode_signalled(context, signal).await?)
        }
        ContextAnswer::SignalOrStarted(answer) => {
            encode_answer(&encode_signal_or_started(context, answer).await?)
        }
        ContextAnswer::Replied(reply) => encode_answer(&RecordedReplyWire::from(reply)),
        ContextAnswer::EndRequested(request) => {
            encode_answer(&RecordedEndRequestWire::from(request))
        }
        ContextAnswer::Commanded(command) => encode_answer(&RecordedCommandWire::from(command)),
        ContextAnswer::TaskCancelled(cancel) => encode_answer(&RecordedCancelWire::from(cancel)),
        ContextAnswer::Read(read) => encode_answer(&RecordedReadWire::from(read)),
        ContextAnswer::WaitFirst(answer) => encode_answer(&WaitFirstAnswerWire::from(answer)),
        ContextAnswer::WaitAll(answer) => encode_answer(&WaitAllAnswerWire::from(answer)),
    };
    Ok(PreparedAnswer::Encoded(encoded))
}

/// The statement that reads the current capacity of a run limit.
static RUN_LIMIT_MAX_OPEN: TypedStatement = TypedStatement::new(
    "context_run_limit_max_open",
    "SELECT max_open FROM horsies.horsies_run_limits WHERE run_limit_id = $1",
    &[ParameterType::Int4],
);

/// The current `max_open` of the run limit `run_limit_id`, read when the
/// answer is encoded: a recorded refusal keeps the limit, not its capacity.
async fn current_max_open(
    context: &DurableContext,
    run_limit_id: i32,
) -> Result<i32, DurableBodyError> {
    let pool = context.pool();
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = checkout_batch(&pool, &RUN_LIMIT_MAX_OPEN, deadline).await?;
    let rows = query_on(
        &mut connection,
        context.statement_log(),
        &RUN_LIMIT_MAX_OPEN.bind().value(&run_limit_id).finish(),
        deadline,
    )
    .await?;
    let row = rows.first().ok_or_else(|| {
        BrokerError::HistoryReadContract(format!(
            "run limit {run_limit_id} is missing from horsies_run_limits"
        ))
    })?;
    Ok(column(row, &RUN_LIMIT_MAX_OPEN, "max_open")?)
}

async fn capacity_of_refusal(
    context: &DurableContext,
    refusal: &RecordedRunRefusal,
) -> Result<RunLimitCapacity, DurableBodyError> {
    match RunLimitCapacity::limit_to_read(refusal) {
        Some(run_limit_id) => Ok(RunLimitCapacity::MaxOpen(
            current_max_open(context, run_limit_id).await?,
        )),
        None => Ok(RunLimitCapacity::NoLimitNamed),
    }
}

async fn capacity_of_send(
    context: &DurableContext,
    sent: &RecordedSend,
) -> Result<RunLimitCapacity, DurableBodyError> {
    match sent {
        RecordedSend::Refused(refusal) => capacity_of_refusal(context, refusal).await,
        RecordedSend::Sent { .. } | RecordedSend::KeyReplayed { .. } => {
            Ok(RunLimitCapacity::NoLimitNamed)
        }
    }
}

async fn capacity_of_start(
    context: &DurableContext,
    started: &RecordedStart,
) -> Result<RunLimitCapacity, DurableBodyError> {
    match started {
        RecordedStart::Refused(refusal) => capacity_of_refusal(context, refusal).await,
        RecordedStart::Started { .. } | RecordedStart::KeyReplayed { .. } => {
            Ok(RunLimitCapacity::NoLimitNamed)
        }
    }
}

async fn capacity_of_signal_or_start(
    context: &DurableContext,
    refusal: &RecordedSignalOrStartRefusal,
) -> Result<RunLimitCapacity, DurableBodyError> {
    match refusal {
        RecordedSignalOrStartRefusal::Start(refused) => capacity_of_refusal(context, refused).await,
        RecordedSignalOrStartRefusal::KeyRunEnding { .. }
        | RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow { .. }
        | RecordedSignalOrStartRefusal::Signal(_) => Ok(RunLimitCapacity::NoLimitNamed),
    }
}

async fn encode_signalled(
    context: &DurableContext,
    signal: RecordedSignal,
) -> Result<RecordedSignalWire, DurableBodyError> {
    match signal {
        RecordedSignal::Accepted { sent, .. } => {
            let retention =
                resolve_retention_wire(context, sent.receiver.retention_class_id).await?;
            Ok(RecordedSignalWire::from_with_retention(signal, retention))
        }
        RecordedSignal::Refused(refusal) => Ok(RecordedSignalWire::Refused {
            refusal: refusal.into(),
        }),
    }
}

async fn encode_signal_or_started(
    context: &DurableContext,
    answer: RecordedSignalOrStart,
) -> Result<RecordedSignalOrStartWire, DurableBodyError> {
    match answer {
        RecordedSignalOrStart::StartedWithSignal { sent, .. }
        | RecordedSignalOrStart::SignaledOpenRun { sent, .. } => {
            let retention =
                resolve_retention_wire(context, sent.receiver.retention_class_id).await?;
            Ok(RecordedSignalOrStartWire::from_with_retention(
                answer,
                retention,
                RunLimitCapacity::NoLimitNamed,
            ))
        }
        RecordedSignalOrStart::Refused(refusal) => {
            let capacity = capacity_of_signal_or_start(context, &refusal).await?;
            Ok(RecordedSignalOrStartWire::Refused {
                refusal: SignalOrStartRefusalWire::of(refusal, capacity),
            })
        }
    }
}
