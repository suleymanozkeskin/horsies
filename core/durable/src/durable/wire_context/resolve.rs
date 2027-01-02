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

use crate::durable::recorded_calls::{
    RecordedReadTargetRequest, RecordedReadWhat, RecordedRunRefusal, RecordedSend, RecordedSignal,
    RecordedSignalOrStart, RecordedSignalOrStartRefusal, RecordedStart, TaskRunOfRef,
    TaskRunTarget, WorkflowRunOfRef, WorkflowRunTarget,
};
use crate::durable::waits::{
    ChangeOfMemberRequest, PublishedValueOfMember, TaskFactOfMember, WaitMemberRequest,
    WatchedFactRequest, WorkflowFactOfMember,
};
use crate::durable::wire_context::answers::{
    RecordedSendWire, RecordedSignalOrStartWire, RecordedSignalWire, RecordedStartWire,
    SignalOrStartRefusalWire, StatementOutcomeWire,
};
use crate::durable::wire_context::calls::WireContextCall;
use crate::durable::wire_context::members::{
    HandleWire, RunLocationWire, StartedChildWire, StepOutcomeWire, TaskLocationWire,
};
use crate::durable::wire_context::request_members::{
    ChangeOfWire, ReadTargetWire, ReadWhatWire, TaskFactWire, WaitMemberWire, WatchedFactWire,
    WorkflowFactWire,
};
use crate::durable::wire_context::requests::{
    ReadOtherRunCall, SendCall, StartCall, WaitAllCall, WaitFirstCall,
};
use crate::durable::wire_context::scalars::NoMembers;
use crate::durable::wire_context::wait_answers::{
    RecordedCancelWire, RecordedCommandWire, RecordedEndRequestWire, RecordedReadWire,
    WaitAllAnswerWire, WaitFirstAnswerWire,
};
use crate::durable::{DurableBodyError, DurableContext, RecordBegun};
use crate::host::{ContextAnswer, ContextCall};
use perennial_core_db::db::{ParameterType, TypedStatement};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::defaults::BATCH_ITEM_MAXIMUM;
use perennial_core_model::wire::scalars::Items;
use perennial_core_operations::operations::wire::families::sends::values::{
    LocationRetentionWire, RetentionWire,
};
use perennial_core_operations::operations::wire::operation::WireAnswer;
use perennial_core_operations::operations::wire::run::encode_answer;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{checkout_batch, column, query_on};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::quarantine::{
    DetailTarget, QuarantineDetail, SentCall, StepCallKind,
};
use perennial_core_store::workflow_engine::signals::SentSignalRef;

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

fn unregistered_task_send_quarantine(
    step_seq: i32,
    task_name: &str,
    call: StepCallKind,
    deploy_code: DeployCode,
) -> DurableBodyError {
    if deploy_code == DeployCode::TaskNotRegistered && matches!(call, StepCallKind::Send) {
        return DurableBodyError::Quarantine(QuarantineDetail::SentRunNotInDefinitions {
            step_seq,
            call: SentCall::Send,
            target: DetailTarget::task(task_name),
        });
    }
    DurableBodyError::Quarantine(QuarantineDetail::StepStartDeploymentProblem {
        step_seq,
        call,
        deploy_code,
    })
}

fn unregistered_workflow_start_quarantine(
    step_seq: i32,
    workflow_name: &str,
    version: Option<i16>,
    call: StepCallKind,
) -> DurableBodyError {
    let sent_call = match call {
        StepCallKind::Start => Some(SentCall::Start),
        StepCallKind::SignalOrStart => Some(SentCall::SignalOrStart),
        StepCallKind::RunStep
        | StepCallKind::RunChild
        | StepCallKind::RunInlineStep
        | StepCallKind::RunDatabaseStep
        | StepCallKind::Send
        | StepCallKind::GraphNode
        | StepCallKind::Signal
        | StepCallKind::RequestEnd
        | StepCallKind::CommandWorkflowRun
        | StepCallKind::CancelTaskRun
        | StepCallKind::ReadOtherRun
        | StepCallKind::WaitFirst
        | StepCallKind::WaitAll => None,
    };
    if let Some(sent_call) = sent_call {
        let target = match version {
            Some(v) => DetailTarget::workflow_version(workflow_name, v),
            None => DetailTarget::workflow(workflow_name),
        };
        return DurableBodyError::Quarantine(QuarantineDetail::SentRunNotInDefinitions {
            step_seq,
            call: sent_call,
            target,
        });
    }
    DurableBodyError::Quarantine(QuarantineDetail::StepStartDeploymentProblem {
        step_seq,
        call,
        deploy_code: DeployCode::WorkflowVersionNotRegistered,
    })
}

async fn resolve_task_send_retention_id(
    context: &DurableContext,
    task_name: &str,
    retention: Option<RetentionWire>,
    call: StepCallKind,
) -> Result<i16, DurableBodyError> {
    if let Some(retention) = retention {
        return resolve_retention_id(context, RetentionFamily::Task, retention, call).await;
    }
    let pool = context.pool();
    let log = context.statement_log();
    match context
        .registry_cache()
        .resolve_task_default_retention_id(&pool, log, task_name)
        .await?
    {
        Ok(id) => Ok(id),
        Err(deploy_code) => Err(unregistered_task_send_quarantine(
            context.next_step_seq(),
            task_name,
            call,
            deploy_code,
        )),
    }
}

async fn resolve_workflow_start_retention_id(
    context: &DurableContext,
    workflow_name: &str,
    version: Option<i16>,
    retention: Option<RetentionWire>,
    call: StepCallKind,
) -> Result<i16, DurableBodyError> {
    if let Some(retention) = retention {
        return resolve_retention_id(context, RetentionFamily::Workflow, retention, call).await;
    }
    let pool = context.pool();
    let log = context.statement_log();
    match context
        .registry_cache()
        .resolve_workflow_default_retention_id(&pool, log, workflow_name, version)
        .await?
    {
        Some(id) => Ok(id),
        None => Err(unregistered_workflow_start_quarantine(
            context.next_step_seq(),
            workflow_name,
            version,
            call,
        )),
    }
}

pub(super) async fn resolve_retention_wire(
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
        None => {
            let run = "the run that the answer names";
            Err(ContractBreach::class_not_registered(run, retention_class_id).into())
        }
    }
}

async fn resolve_run_location(
    context: &DurableContext,
    location: RunLocationWire,
    call: StepCallKind,
) -> Result<WorkflowRunTarget, DurableBodyError> {
    let retention = match location.retention {
        LocationRetentionWire::Days(days) => RetentionWire::Days(days),
        LocationRetentionWire::Forever => RetentionWire::Forever,
        LocationRetentionWire::NotKnown => {
            return Ok(WorkflowRunTarget::NotKnown(location.workflow_run_id))
        }
    };
    let retention_class_id =
        resolve_retention_id(context, RetentionFamily::Workflow, retention, call).await?;
    Ok(WorkflowRunTarget::Known(WorkflowRunLocation {
        workflow_run_id: location.workflow_run_id,
        retention_class_id,
    }))
}

async fn resolve_task_location(
    context: &DurableContext,
    location: TaskLocationWire,
    call: StepCallKind,
) -> Result<TaskRunTarget, DurableBodyError> {
    let retention = match location.retention {
        LocationRetentionWire::Days(days) => RetentionWire::Days(days),
        LocationRetentionWire::Forever => RetentionWire::Forever,
        LocationRetentionWire::NotKnown => {
            return Ok(TaskRunTarget::NotKnown(location.task_run_id))
        }
    };
    let retention_class_id =
        resolve_retention_id(context, RetentionFamily::Task, retention, call).await?;
    Ok(TaskRunTarget::Known(TaskRunLocation {
        task_run_id: location.task_run_id,
        retention_class_id,
    }))
}

async fn resolve_read_other_run(
    context: &DurableContext,
    call: ReadOtherRunCall,
) -> Result<ContextCall, DurableBodyError> {
    let target = match call.target {
        ReadTargetWire::WorkflowRun { run, expected } => RecordedReadTargetRequest::WorkflowRun {
            run: resolve_run_location(context, run, StepCallKind::ReadOtherRun).await?,
            expected: expected.into(),
        },
        ReadTargetWire::TaskRun { run, expected } => RecordedReadTargetRequest::TaskRun {
            run: resolve_task_location(context, run, StepCallKind::ReadOtherRun).await?,
            expected: expected.into(),
        },
    };
    let what = match call.what {
        ReadWhatWire::State {} => RecordedReadWhat::State,
        ReadWhatWire::PublishedValue { value_name } => RecordedReadWhat::PublishedValue {
            value_name: value_name.0,
        },
    };
    Ok(ContextCall::ReadOtherRun { target, what })
}

async fn resolve_watched_fact(
    context: &DurableContext,
    watched: WatchedFactWire,
    call: StepCallKind,
) -> Result<WatchedFactRequest, DurableBodyError> {
    Ok(match watched {
        WatchedFactWire::WorkflowRun {
            run,
            expected,
            fact,
        } => WatchedFactRequest::WorkflowRun {
            run: resolve_run_location(context, run, call).await?,
            expected: expected.into(),
            fact: match fact {
                WorkflowFactWire::End {} => WorkflowFactOfMember::End,
                WorkflowFactWire::State {} => WorkflowFactOfMember::State,
                WorkflowFactWire::PublishedValue { value_name } => {
                    let value = PublishedValueOfMember::Named(value_name.0);
                    WorkflowFactOfMember::PublishedValue(value)
                }
            },
        },
        WatchedFactWire::TaskRun {
            run,
            expected,
            fact,
        } => WatchedFactRequest::TaskRun {
            run: resolve_task_location(context, run, call).await?,
            expected: expected.into(),
            fact: match fact {
                TaskFactWire::End {} => TaskFactOfMember::End,
                TaskFactWire::PublishedValue { value_name } => {
                    let value = PublishedValueOfMember::Named(value_name.0);
                    TaskFactOfMember::PublishedValue(value)
                }
            },
        },
    })
}

async fn resolve_wait_members(
    context: &DurableContext,
    members: Vec<WaitMemberWire>,
    call: StepCallKind,
) -> Result<Vec<WaitMemberRequest>, DurableBodyError> {
    let mut resolved = Vec::with_capacity(members.len());
    for member in members {
        let converted = match member {
            WaitMemberWire::Step { handle } => WaitMemberRequest::Step(handle.into()),
            WaitMemberWire::Signal { arrival } => WaitMemberRequest::Signal(arrival.into()),
            WaitMemberWire::Change { member } => match member {
                ChangeOfWire::Observe { watched, after } => {
                    let watched = resolve_watched_fact(context, watched, call).await?;
                    WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
                        watched,
                        after: after.into(),
                    })
                }
                ChangeOfWire::Reply { sent } => {
                    let receiver = resolve_run_location(context, sent.receiver, call).await?;
                    WaitMemberRequest::Change(ChangeOfMemberRequest::Reply {
                        receiver,
                        dedup_digest: sent.dedup_digest,
                    })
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
        others: call.others.into(),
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

async fn resolve_send(
    context: &DurableContext,
    call: SendCall,
) -> Result<ContextCall, DurableBodyError> {
    let kind = StepCallKind::Send;
    let id =
        resolve_task_send_retention_id(context, &call.task_name.0, call.retention, kind).await?;
    let item = call.into_item(id, context.workflow_run_id());
    Ok(ContextCall::Send(item))
}

async fn resolve_start(
    context: &DurableContext,
    call: StartCall,
) -> Result<ContextCall, DurableBodyError> {
    let id = resolve_workflow_start_retention_id(
        context,
        &call.workflow_name.0,
        call.version.map(|version| version.0),
        call.retention,
        StepCallKind::Start,
    )
    .await?;
    let item = call.into_item(id, context.workflow_run_id());
    Ok(ContextCall::Start(item))
}

/// Resolves any named retention classes in `call` into internal registry ids,
/// yielding the typed [`ContextCall`].
pub(crate) async fn resolve_wire_call(
    context: &DurableContext,
    call: WireContextCall,
) -> Result<ContextCall, DurableBodyError> {
    match call {
        WireContextCall::Direct(call) => Ok(call),
        WireContextCall::Send(c) => resolve_send(context, c).await,
        WireContextCall::Start(c) => resolve_start(context, c).await,
        WireContextCall::Signal(c) => {
            let target =
                resolve_run_location(context, c.target.clone(), StepCallKind::Signal).await?;
            Ok(ContextCall::Signal(c.into_target_request(target)))
        }
        WireContextCall::SignalOrStart(c) => {
            let id = resolve_workflow_start_retention_id(
                context,
                &c.start.workflow_name.0,
                c.start.version.map(|v| v.0),
                c.start.retention,
                StepCallKind::SignalOrStart,
            )
            .await?;
            Ok(ContextCall::SignalOrStart(
                c.into_request(id, context.workflow_run_id()),
            ))
        }
        WireContextCall::RequestEnd(c) => Ok(ContextCall::RequestEnd {
            target: WorkflowRunOfRef {
                run: resolve_run_location(context, c.target, StepCallKind::RequestEnd).await?,
                expected: c.expected.into(),
            },
            window: c.window.0,
            reason: c.reason.into_string(),
        }),
        WireContextCall::CommandWorkflowRun(c) => Ok(ContextCall::CommandWorkflowRun {
            target: WorkflowRunOfRef {
                run: resolve_run_location(context, c.target, StepCallKind::CommandWorkflowRun)
                    .await?,
                expected: c.expected.into(),
            },
            action: c.action.into(),
            reason: c.reason.into_string(),
        }),
        WireContextCall::CancelTaskRun(c) => Ok(ContextCall::CancelTaskRun {
            target: TaskRunOfRef {
                run: resolve_task_location(context, c.target, StepCallKind::CancelTaskRun).await?,
                expected: c.expected.into(),
            },
            scope: c.scope.into(),
            reason: c.reason.into_string(),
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
        ContextAnswer::Handles(steps) => {
            // The engine gives one handle for each item of the call, whose count it checked.
            let steps = steps.into_iter().map(HandleWire::from).collect();
            encode_answer(&Items::<HandleWire, BATCH_ITEM_MAXIMUM>(steps))
        }
        ContextAnswer::ChildStarted(started) => encode_answer(&StartedChildWire::from(started)),
        ContextAnswer::StepStatement(outcome) => {
            encode_answer(&StatementOutcomeWire::from(outcome))
        }
        ContextAnswer::Bool(flag) => encode_answer(&flag),
        ContextAnswer::Time(at) => encode_answer(&at),
        ContextAnswer::Id(id) => encode_answer(&id),
        ContextAnswer::RecordBegun(begun) => return Ok(PreparedAnswer::RecordBegun(begun)),
        ContextAnswer::Sent(sent) => encode_answer(&RecordedSendWire::of(sent)),
        ContextAnswer::Started(started) => encode_answer(&RecordedStartWire::of(started)),
        ContextAnswer::Signalled(signal) => {
            encode_answer(&encode_signalled(context, signal).await?)
        }
        ContextAnswer::SignalOrStarted(answer) => {
            encode_answer(&encode_signal_or_started(context, answer).await?)
        }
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
                answer, retention,
            ))
        }
        RecordedSignalOrStart::Refused(refusal) => Ok(RecordedSignalOrStartWire::Refused {
            refusal: SignalOrStartRefusalWire::of(refusal),
        }),
    }
}

#[cfg(test)]
mod missing_definition_tests {
    use super::*;
    use perennial_core_model::catalog::QuarantineReason;

    /// The quarantine that `error` asks for.
    fn quarantine_of(error: &DurableBodyError) -> &QuarantineDetail {
        let DurableBodyError::Quarantine(detail) = error else {
            panic!("expected a quarantine, got {error:?}");
        };
        detail
    }

    #[test]
    fn unregistered_send_and_start_default_retention_quarantine_as_sent_run_not_in_definitions() {
        let send_err = unregistered_task_send_quarantine(
            1,
            "missing_task",
            StepCallKind::Send,
            DeployCode::TaskNotRegistered,
        );
        let detail = quarantine_of(&send_err);
        assert_eq!(detail.reason(), QuarantineReason::SentRunNotInDefinitions);
        assert!(matches!(
            detail,
            QuarantineDetail::SentRunNotInDefinitions {
                step_seq: 1,
                call: SentCall::Send,
                ..
            }
        ));

        let start_err =
            unregistered_workflow_start_quarantine(2, "missing_wf", Some(1), StepCallKind::Start);
        let detail = quarantine_of(&start_err);
        assert_eq!(detail.reason(), QuarantineReason::SentRunNotInDefinitions);
        assert!(matches!(
            detail,
            QuarantineDetail::SentRunNotInDefinitions {
                step_seq: 2,
                call: SentCall::Start,
                ..
            }
        ));

        let non_queued = unregistered_task_send_quarantine(
            3,
            "db_task",
            StepCallKind::Send,
            DeployCode::TaskNotQueued,
        );
        assert_eq!(
            quarantine_of(&non_queued).reason(),
            QuarantineReason::StepStartDeploymentProblem
        );
    }
}
