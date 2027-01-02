//! Exhaustive conversions from `perennial_core::events` (`FeedNotice`, `FeedEventNotice`,
//! `WorkflowRunNotice`, `TaskRunNotice`) to v10 `FeedEvent` and `WorkflowRunEvent`.

use perennial_core::catalog::{
    WakeUpEndCode as CoreWakeUpEndCode, WorkflowStateChangeCause as CoreStateChangeCause,
};
use perennial_core::events::{
    CommandIssuerNotice, CommandNotice, EndRequestReasonNotice, FailureNotice, FeedEventNotice,
    FeedNotice, FireRefusalNotice, HeldCallDefinitionNotice, HeldCallReasonNotice,
    HeldCallRefusalNotice, HeldCallRunNotice, HeldCallVerbNotice, HookNotStartedNotice,
    InboxItemNotice, IncidentModeNotice, IncidentSuspectsNotice, OptionalCount, OptionalExitKind,
    OptionalItem, OptionalReason, OptionalStep, OriginNotice, RunRefNotice, SignalDeliveryNotice,
    StepKindNotice, StepStateNotice, SuspectGroupNotice, TaskEndCauseNotice,
    TaskPlacementChangeNotice, TaskRunNotice, WorkflowEndCauseNotice, WorkflowRunNotice,
};
use perennial_core::text_forms::{ChildProcessIncidentIdText, WorkerIdText};

use crate::definitions::ExecutionKind;
use crate::outcomes::SignalDelivery;
use crate::reasons::{CallName, RunId};
use crate::runs::{
    AttemptFailureCode, ChildProcessIncidentId, DeclaredErrorCode, EndHookNotStartedCause,
    EndRequestReason, EndRequestReasonErased, FeedEvent, FireRefusalCode, FireRefused,
    HeldCallDefinition, HeldCallReason, HeldCallRefusalCode, HeldCallRun, InboxItemKind,
    IncidentSuspects, Origin, QuarantineId, StateChangeCause, StepKind, StepStateCode,
    SuspectGroup, TaskPlacementCause, TaskPlacementCode, TaskRunEndCause, TaskRunEvent, TaskRunId,
    WakeUpEndCode, WorkerId, WorkflowRunEndCause, WorkflowRunEvent, WorkflowRunId,
};

pub(crate) fn feed_event_of_notice(notice: &FeedNotice) -> FeedEvent {
    feed_event_of(&notice.event)
}

pub(crate) fn feed_event_of(event: &FeedEventNotice) -> FeedEvent {
    match event {
        FeedEventNotice::TaskRun { event } => FeedEvent::TaskRun(task_run_event_of(event)),
        FeedEventNotice::WorkflowRun { event } => {
            FeedEvent::WorkflowRun(workflow_run_event_of(event))
        }
        FeedEventNotice::ChildProcessIncident {
            incident_id,
            at: _,
            execution_mode,
            exit_kind,
            worker_id,
            exit_value,
            suspect_count,
            suspects,
        } => FeedEvent::ChildProcessIncident {
            incident_id: ChildProcessIncidentId::of_core(ChildProcessIncidentIdText(*incident_id)),
            worker: WorkerId::of_core(WorkerIdText(*worker_id)),
            execution: match execution_mode {
                IncidentModeNotice::SharedAsync => ExecutionKind::SharedAsync,
                IncidentModeNotice::SharedThread => ExecutionKind::SharedThread,
            },
            exit_kind: crate::mirror::child_process_exit_kind_of_core(*exit_kind),
            exit_value: optional_count_of(exit_value),
            suspect_count: crate::link::narrowed::<_, u16>("events_map.rs", suspect_count.get()),
            suspects: incident_suspects_of(suspects),
        },
        FeedEventNotice::ScheduleFireRefused {
            schedule,
            fire_time,
            code,
            refused_at: _,
            skipped_before,
        } => FeedEvent::ScheduleFireRefused {
            schedule: schedule.as_str().to_owned(),
            fire: FireRefused {
                fire_time: *fire_time,
                code: fire_refusal_notice_of(*code),
                skipped_before: skipped_before.get(),
            },
        },
        FeedEventNotice::HeldCallRefused {
            call,
            verb,
            run,
            definition,
            item,
            refusal,
            refused_at,
        } => FeedEvent::HeldCallRefused {
            call_id: *call,
            verb: held_call_verb_of(*verb),
            run: held_call_run_of(*run),
            definition: held_call_definition_of(definition),
            item: match item {
                OptionalItem::Absent => None,
                OptionalItem::Present { value } => Some(value.get()),
            },
            code: held_call_code_of(*refusal),
            refused_at: *refused_at,
        },
        FeedEventNotice::TaskPlacementChanged {
            task,
            change,
            changed_at: _,
        } => {
            let (placement, cause) = task_placement_of(change);
            FeedEvent::TaskPlacementChanged {
                task: task.as_str().to_owned(),
                placement,
                cause,
            }
        }
    }
}

/// The new placement of the task of `change`, and why it changed. Pure.
fn task_placement_of(
    change: &TaskPlacementChangeNotice,
) -> (TaskPlacementCode, TaskPlacementCause) {
    let run_of = |run| TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(run));
    let alone = |cause| (TaskPlacementCode::RunsAlone, cause);
    let shares = |cause| (TaskPlacementCode::SharesProcess, cause);
    match change {
        TaskPlacementChangeNotice::CrashedAlone { run } => {
            alone(TaskPlacementCause::CrashedAlone {
                run_id: run_of(*run),
            })
        }
        TaskPlacementChangeNotice::BlockedEventLoop { run } => {
            alone(TaskPlacementCause::BlockedEventLoop {
                run_id: run_of(*run),
            })
        }
        TaskPlacementChangeNotice::Stuck { run } => alone(TaskPlacementCause::Stuck {
            run_id: run_of(*run),
        }),
        TaskPlacementChangeNotice::PassedMemoryLimitAlone { run } => {
            alone(TaskPlacementCause::PassedMemoryLimitAlone {
                run_id: run_of(*run),
            })
        }
        TaskPlacementChangeNotice::SetAloneByOperator { reason } => {
            alone(TaskPlacementCause::SetByOperator {
                reason: reason.as_str().to_owned(),
            })
        }
        TaskPlacementChangeNotice::RanWithoutCrash => shares(TaskPlacementCause::RanWithoutCrash),
        TaskPlacementChangeNotice::SharedAgainByOperator { reason } => {
            shares(TaskPlacementCause::SetByOperator {
                reason: reason.as_str().to_owned(),
            })
        }
    }
}

pub(crate) fn workflow_run_event_of_notice(notice: &FeedNotice) -> WorkflowRunEvent {
    match &notice.event {
        FeedEventNotice::WorkflowRun { event } => workflow_run_event_of(event),
        other @ (FeedEventNotice::TaskRun { .. }
        | FeedEventNotice::ChildProcessIncident { .. }
        | FeedEventNotice::ScheduleFireRefused { .. }
        | FeedEventNotice::TaskPlacementChanged { .. }
        | FeedEventNotice::HeldCallRefused { .. }) => crate::link::defect(
            "history".to_owned(),
            format!("workflow history returned non-workflow event: {other:?}"),
        ),
    }
}

fn task_run_id_of(id: uuid::Uuid) -> TaskRunId {
    TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(id))
}

fn workflow_run_id_of(id: uuid::Uuid) -> WorkflowRunId {
    WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(id))
}

fn run_id_of_notice(run: RunRefNotice) -> RunId {
    match run {
        RunRefNotice::Task { id } => RunId::Task(task_run_id_of(id)),
        RunRefNotice::Workflow { id } => RunId::Workflow(workflow_run_id_of(id)),
    }
}

fn held_call_verb_of(verb: HeldCallVerbNotice) -> CallName {
    match verb {
        HeldCallVerbNotice::Send => CallName::Send,
        HeldCallVerbNotice::SendBatch => CallName::SendBatch,
        HeldCallVerbNotice::Start => CallName::Start,
        HeldCallVerbNotice::StartBatch => CallName::StartBatch,
        HeldCallVerbNotice::Signal => CallName::Signal,
        HeldCallVerbNotice::SignalOrStart => CallName::SignalOrStart,
        HeldCallVerbNotice::Rerun => CallName::Rerun,
    }
}

fn held_call_run_of(run: HeldCallRunNotice) -> HeldCallRun {
    match run {
        HeldCallRunNotice::Run {
            run: RunRefNotice::Task { id },
        } => HeldCallRun::TaskRun(task_run_id_of(id)),
        HeldCallRunNotice::Run {
            run: RunRefNotice::Workflow { id },
        } => HeldCallRun::WorkflowRun(workflow_run_id_of(id)),
        HeldCallRunNotice::RunsOfBatch => HeldCallRun::RunsOfBatch,
        HeldCallRunNotice::NotReadable => HeldCallRun::CallNotReadable,
    }
}

fn held_call_definition_of(definition: &HeldCallDefinitionNotice) -> HeldCallDefinition {
    match definition {
        HeldCallDefinitionNotice::Task { name } => HeldCallDefinition::Task {
            name: name.as_str().to_owned(),
        },
        HeldCallDefinitionNotice::Workflow { name, version } => HeldCallDefinition::Workflow {
            name: name.as_str().to_owned(),
            version: crate::link::narrowed::<_, u16>("events_map.rs", version.get()),
        },
        HeldCallDefinitionNotice::WorkflowOfAnyVersion { name } => {
            HeldCallDefinition::WorkflowOfAnyVersion {
                name: name.as_str().to_owned(),
            }
        }
        HeldCallDefinitionNotice::NotRegistered { name } => HeldCallDefinition::NotRegistered {
            name: name.as_str().to_owned(),
        },
        HeldCallDefinitionNotice::NotNamed => HeldCallDefinition::NotNamed,
        HeldCallDefinitionNotice::NotReadable => HeldCallDefinition::CallNotReadable,
    }
}

fn held_call_reason_of(reason: HeldCallReasonNotice) -> HeldCallReason {
    match reason {
        HeldCallReasonNotice::KeyConflict => HeldCallReason::KeyConflict,
        HeldCallReasonNotice::RunLimitFull => HeldCallReason::RunLimitFull,
        HeldCallReasonNotice::IdRangeClosed => HeldCallReason::IdRangeClosed,
        HeldCallReasonNotice::ValueErased => HeldCallReason::ValueErased,
        HeldCallReasonNotice::RerunRefusedSourceCompleted => {
            HeldCallReason::RerunRefusedSourceCompleted
        }
        HeldCallReasonNotice::RerunRefusedSourceNotEnded => {
            HeldCallReason::RerunRefusedSourceNotEnded
        }
        HeldCallReasonNotice::RerunSourceIsChild => HeldCallReason::RerunSourceIsChild,
        HeldCallReasonNotice::RunNotFound => HeldCallReason::RunNotFound,
        HeldCallReasonNotice::RunDroppedByRetention => HeldCallReason::RunDroppedByRetention,
        HeldCallReasonNotice::RunDroppedOutsideRetention => {
            HeldCallReason::RunDroppedOutsideRetention
        }
        HeldCallReasonNotice::RunNotFoundMayStillCommit => {
            HeldCallReason::RunNotFoundMayStillCommit
        }
        HeldCallReasonNotice::RunOfAnotherDefinition => HeldCallReason::RunOfAnotherDefinition,
        HeldCallReasonNotice::RunAlreadyEnded => HeldCallReason::RunAlreadyEnded,
        HeldCallReasonNotice::SignalRefusedWorkflowRunEnding => {
            HeldCallReason::SignalRefusedWorkflowRunEnding
        }
        HeldCallReasonNotice::SignalBufferFull => HeldCallReason::SignalBufferFull,
        HeldCallReasonNotice::SignalDedupKeyConflict => HeldCallReason::SignalDedupKeyConflict,
        HeldCallReasonNotice::KeyRunEnding => HeldCallReason::KeyRunEnding,
        HeldCallReasonNotice::KeyRunEndedInsideWindow => HeldCallReason::KeyRunEndedInsideWindow,
        HeldCallReasonNotice::KeyRunEndedKeyKeptForever => {
            HeldCallReason::KeyRunEndedKeyKeptForever
        }
        HeldCallReasonNotice::RunIdTaken => HeldCallReason::RunIdTaken,
        HeldCallReasonNotice::CallNotReadable => HeldCallReason::CallNotReadable,
    }
}

pub(crate) fn held_call_code_of(refusal: HeldCallRefusalNotice) -> HeldCallRefusalCode {
    match refusal {
        HeldCallRefusalNotice::Reason { code } => {
            HeldCallRefusalCode::Reason(held_call_reason_of(code))
        }
        HeldCallRefusalNotice::Deploy { code } => {
            HeldCallRefusalCode::Deploy(crate::mirror::deploy_code_of_core(code))
        }
        HeldCallRefusalNotice::InvalidCall { code } => {
            HeldCallRefusalCode::InvalidCall(crate::mirror::invalid_call_code_of_core(code))
        }
    }
}

fn optional_step_of(step: &OptionalStep) -> Option<u32> {
    match step {
        OptionalStep::Absent => None,
        OptionalStep::Present { value } => Some(value.get()),
    }
}

fn optional_exit_kind_of(kind: &OptionalExitKind) -> Option<crate::runs::ChildProcessExitKind> {
    match kind {
        OptionalExitKind::Absent => None,
        OptionalExitKind::Present { value } => {
            Some(crate::mirror::child_process_exit_kind_of_core(*value))
        }
    }
}

fn optional_count_of(count: &OptionalCount) -> Option<i32> {
    match count {
        OptionalCount::Absent => None,
        OptionalCount::Present { value } => Some(*value),
    }
}

fn optional_reason_of(reason: &OptionalReason) -> Option<String> {
    match reason {
        OptionalReason::Absent => None,
        OptionalReason::Present { value } => Some(value.as_str().to_owned()),
    }
}

fn end_request_reason_of(reason: &EndRequestReasonNotice) -> EndRequestReason {
    match reason {
        EndRequestReasonNotice::Given { value } => {
            EndRequestReason::Given(value.as_str().to_owned())
        }
        EndRequestReasonNotice::Erased => EndRequestReason::Erased(EndRequestReasonErased),
    }
}

fn origin_of_notice(origin: &OriginNotice) -> Origin {
    match origin {
        OriginNotice::SentByCaller => Origin::SentByCaller,
        OriginNotice::ScheduledFire {
            schedule,
            fire_time,
        } => Origin::ScheduledFire {
            schedule: schedule.as_str().to_owned(),
            fire_time: *fire_time,
        },
        OriginNotice::SentByRun { run, step } => Origin::SentByRun {
            run_id: run_id_of_notice(*run),
            step: optional_step_of(step),
        },
        OriginNotice::RerunOf { source } => Origin::RerunOf {
            source: run_id_of_notice(*source),
        },
        OriginNotice::EndHookOf { run, step } => Origin::EndHookOf {
            run_id: workflow_run_id_of(*run),
            step: optional_step_of(step),
        },
    }
}

fn task_run_event_of(event: &TaskRunNotice) -> TaskRunEvent {
    match event {
        TaskRunNotice::Sent {
            run,
            task_name,
            origin,
        } => TaskRunEvent::Sent {
            run_id: task_run_id_of(*run),
            task_name: task_name.as_str().to_owned(),
            origin: origin_of_notice(origin),
        },
        TaskRunNotice::Ended { run, end, cause } => TaskRunEvent::Ended {
            run_id: task_run_id_of(*run),
            end: crate::mirror::run_end_kind_of_core(*end),
            cause: match cause {
                TaskEndCauseNotice::NoCause => None,
                TaskEndCauseNotice::BuiltIn { code } => Some(TaskRunEndCause::BuiltIn(
                    crate::link::built_in_code_of_core(*code),
                )),
                TaskEndCauseNotice::Cancel { cause } => Some(TaskRunEndCause::Cancel(
                    crate::mirror::cancel_cause_of_core(*cause),
                )),
                TaskEndCauseNotice::StoppedAtStopRequest => {
                    Some(TaskRunEndCause::StoppedAtStopRequest)
                }
                TaskEndCauseNotice::Deadline { cause } => Some(TaskRunEndCause::Deadline(
                    crate::mirror::deadline_cause_of_core(*cause),
                )),
                TaskEndCauseNotice::DeclaredError { code } => {
                    Some(TaskRunEndCause::DeclaredError(DeclaredErrorCode {
                        code: code.as_str().to_owned(),
                    }))
                }
            },
        },
        TaskRunNotice::AttemptSuperseded {
            run,
            attempt,
            ended_how: _,
            code,
        } => TaskRunEvent::AttemptSuperseded {
            run_id: task_run_id_of(*run),
            attempt: attempt.get(),
            code: match code {
                FailureNotice::BuiltIn { code } => {
                    AttemptFailureCode::BuiltIn(crate::link::built_in_code_of_core(*code))
                }
                FailureNotice::DeclaredError { code } => {
                    AttemptFailureCode::DeclaredError(DeclaredErrorCode {
                        code: code.as_str().to_owned(),
                    })
                }
            },
        },
    }
}

pub(crate) fn workflow_run_event_of(event: &WorkflowRunNotice) -> WorkflowRunEvent {
    match event {
        WorkflowRunNotice::Started {
            run,
            workflow_name,
            workflow_version,
            origin,
        } => WorkflowRunEvent::Started {
            run_id: workflow_run_id_of(*run),
            workflow_name: workflow_name.as_str().to_owned(),
            workflow_version: crate::link::narrowed::<_, u16>(
                "events_map.rs",
                workflow_version.get(),
            ),
            origin: origin_of_notice(origin),
        },
        WorkflowRunNotice::Ended {
            run,
            event_seq: _,
            end,
            cause,
            command: _,
            reason: _,
        } => WorkflowRunEvent::Ended {
            run_id: workflow_run_id_of(*run),
            end: crate::mirror::run_end_kind_of_core(*end),
            cause: match cause {
                WorkflowEndCauseNotice::NoCause => None,
                WorkflowEndCauseNotice::BuiltIn { code } => Some(WorkflowRunEndCause::BuiltIn(
                    crate::link::built_in_code_of_core(*code),
                )),
                WorkflowEndCauseNotice::DeclaredError { code } => {
                    Some(WorkflowRunEndCause::DeclaredError(DeclaredErrorCode {
                        code: code.as_str().to_owned(),
                    }))
                }
                WorkflowEndCauseNotice::WorkflowFailure { cause } => {
                    Some(WorkflowRunEndCause::Failure(
                        crate::mirror::workflow_failure_cause_of_core(*cause),
                    ))
                }
                WorkflowEndCauseNotice::Cancel { cause } => Some(WorkflowRunEndCause::Cancel(
                    crate::mirror::cancel_cause_of_core(*cause),
                )),
                WorkflowEndCauseNotice::Deadline { cause } => Some(WorkflowRunEndCause::Deadline(
                    crate::mirror::deadline_cause_of_core(*cause),
                )),
            },
        },
        WorkflowRunNotice::SignalAccepted {
            run,
            signal,
            delivery,
        } => WorkflowRunEvent::SignalAccepted {
            run_id: workflow_run_id_of(*run),
            signal: signal.as_str().to_owned(),
            delivery: match delivery {
                SignalDeliveryNotice::Delivered => SignalDelivery::Delivered,
                SignalDeliveryNotice::Buffered => SignalDelivery::Buffered,
            },
        },
        WorkflowRunNotice::SignalConsumed {
            run,
            signal,
            signal_seq: _,
            step,
        } => WorkflowRunEvent::SignalConsumed {
            run_id: workflow_run_id_of(*run),
            signal: signal.as_str().to_owned(),
            step: step.get(),
        },
        WorkflowRunNotice::SignalNotConsumedAtEnd {
            run,
            event_seq: _,
            signal,
        } => WorkflowRunEvent::SignalNotConsumedAtEnd {
            run_id: workflow_run_id_of(*run),
            signal: signal.as_str().to_owned(),
        },
        WorkflowRunNotice::WakeUpEnded {
            run,
            generation,
            began_at,
            ended_at,
            worker_id,
            steps_recorded,
            ended_how,
            exit_kind,
            exit_value,
        } => WorkflowRunEvent::WakeUpEnded {
            run_id: workflow_run_id_of(*run),
            began_at: *began_at,
            ended_at: *ended_at,
            steps_recorded: crate::link::narrowed::<_, u32>("events_map.rs", *steps_recorded),
            ended_how: wake_up_end_code_of(*ended_how),
            exit_kind: optional_exit_kind_of(exit_kind),
            exit_value: optional_count_of(exit_value),
            generation: crate::link::narrowed::<_, u64>("events_map.rs", *generation),
            worker: WorkerId::of_core(WorkerIdText(*worker_id)),
        },
        WorkflowRunNotice::StateChanged {
            run,
            event_seq: _,
            cause,
            state,
            command: _,
            reason: _,
        } => WorkflowRunEvent::StateChanged {
            run_id: workflow_run_id_of(*run),
            state: crate::mirror::workflow_run_state_code_of_core(*state),
            cause: state_change_cause_of(*cause),
        },
        WorkflowRunNotice::Quarantined {
            run,
            quarantine_seq,
            reason,
            since,
        } => {
            let wf_id = workflow_run_id_of(*run);
            WorkflowRunEvent::Quarantined {
                quarantine_id: QuarantineId::of_core_in(
                    &wf_id,
                    perennial_core::operations::reads::QuarantineId::from_event_seq(
                        *quarantine_seq,
                    ),
                ),
                run_id: wf_id,
                reason: crate::mirror::quarantine_reason_of_core(*reason),
                since: *since,
            }
        }
        WorkflowRunNotice::CommandApplied {
            run,
            event_seq: _,
            action,
            command,
            reason,
        } => WorkflowRunEvent::CommandApplied {
            run_id: workflow_run_id_of(*run),
            command: crate::mirror::workflow_command_of_core(*action),
            reason: optional_reason_of(reason),
            issued_by: command_issuer_of(command),
        },
        WorkflowRunNotice::EndRequested {
            run,
            window_ends_at,
            reason,
        } => WorkflowRunEvent::EndRequested {
            run_id: workflow_run_id_of(*run),
            window_ends_at: *window_ends_at,
            reason: end_request_reason_of(reason),
        },
        WorkflowRunNotice::EndHookNotStarted {
            run,
            step,
            hook,
            cause,
        } => WorkflowRunEvent::EndHookNotStarted {
            run_id: workflow_run_id_of(*run),
            step: optional_step_of(step),
            hook: hook.get(),
            code: match cause {
                HookNotStartedNotice::DepthLimitReached => {
                    EndHookNotStartedCause::DepthLimitReached
                }
                HookNotStartedNotice::RunLimitFull => EndHookNotStartedCause::RunLimitFull,
                HookNotStartedNotice::TargetIsNotAQueuedTask => {
                    EndHookNotStartedCause::TargetIsNotAQueuedTask
                }
            },
        },
        WorkflowRunNotice::ChildStepKeptRunning {
            run,
            event_seq: _,
            step,
            child,
        } => WorkflowRunEvent::ChildStepKeptRunning {
            run_id: workflow_run_id_of(*run),
            step: step.get(),
            child: workflow_run_id_of(*child),
        },
        WorkflowRunNotice::StepRecorded {
            run,
            event_seq: _,
            step,
            kind,
            state,
        } => WorkflowRunEvent::StepRecorded {
            run_id: workflow_run_id_of(*run),
            step: step.get(),
            kind: step_kind_notice_of(*kind),
            state: step_state_notice_of(*state),
        },
        WorkflowRunNotice::DuplicateInboxItemDropped { run, item_kind } => {
            WorkflowRunEvent::DuplicateInboxItemDropped {
                run_id: workflow_run_id_of(*run),
                item_kind: match item_kind {
                    InboxItemNotice::StepEnded => InboxItemKind::StepEnded,
                    InboxItemNotice::SignalArrived => InboxItemKind::SignalArrived,
                    InboxItemNotice::ChildEnded => InboxItemKind::ChildEnded,
                    InboxItemNotice::Command => InboxItemKind::Command,
                    InboxItemNotice::OtherRunChanged => InboxItemKind::OtherRunChanged,
                    InboxItemNotice::ReplyArrived => InboxItemKind::ReplyArrived,
                },
            }
        }
        WorkflowRunNotice::VersionMoved {
            run,
            event_seq: _,
            version,
        } => WorkflowRunEvent::VersionMoved {
            run_id: workflow_run_id_of(*run),
            version: crate::link::narrowed::<_, u16>("events_map.rs", version.get()),
        },
        WorkflowRunNotice::VersionMoveRefused {
            run,
            event_seq: _,
            version,
            detail,
        } => WorkflowRunEvent::VersionMoveRefused {
            run_id: workflow_run_id_of(*run),
            version: crate::link::narrowed::<_, u16>("events_map.rs", version.get()),
            detail: detail.as_str().to_owned(),
        },
    }
}

fn command_issuer_of(command: &CommandNotice) -> Option<RunId> {
    match command {
        CommandNotice::NoCommand => None,
        CommandNotice::Command { issued_by, .. } => match issued_by {
            CommandIssuerNotice::Operator => None,
            CommandIssuerNotice::TaskRun { task_run } => {
                Some(RunId::Task(task_run_id_of(*task_run)))
            }
            CommandIssuerNotice::DurableRun { workflow_run, .. } => {
                Some(RunId::Workflow(workflow_run_id_of(*workflow_run)))
            }
        },
    }
}

fn incident_suspects_of(suspects: &IncidentSuspectsNotice) -> IncidentSuspects {
    match suspects {
        IncidentSuspectsNotice::DroppedByRetention => IncidentSuspects::DroppedByRetention,
        IncidentSuspectsNotice::Groups { groups } => IncidentSuspects::Groups(
            groups
                .items()
                .iter()
                .map(|group| match group {
                    SuspectGroupNotice::TaskRuns {
                        name,
                        count,
                        already_suspects,
                        runs,
                    } => SuspectGroup {
                        name: name.as_str().to_owned(),
                        workflow_version: None,
                        count: count.get(),
                        already_suspects: already_suspects.get(),
                        runs: runs
                            .items()
                            .iter()
                            .map(|id| RunId::Task(task_run_id_of(*id)))
                            .collect(),
                    },
                    SuspectGroupNotice::WorkflowRuns {
                        name,
                        version,
                        count,
                        already_suspects,
                        runs,
                    } => SuspectGroup {
                        name: name.as_str().to_owned(),
                        workflow_version: Some(crate::link::narrowed::<_, u16>(
                            "events_map.rs",
                            version.get(),
                        )),
                        count: count.get(),
                        already_suspects: already_suspects.get(),
                        runs: runs
                            .items()
                            .iter()
                            .map(|id| RunId::Workflow(workflow_run_id_of(*id)))
                            .collect(),
                    },
                })
                .collect(),
        ),
    }
}

fn fire_refusal_notice_of(code: FireRefusalNotice) -> FireRefusalCode {
    match code {
        FireRefusalNotice::IdRangeClosed => FireRefusalCode::IdRangeClosed,
        FireRefusalNotice::RunLimitFull => FireRefusalCode::RunLimitFull,
        FireRefusalNotice::QueueNotServedForTaskMode => FireRefusalCode::QueueNotServedForTaskMode,
        FireRefusalNotice::ValueOverRegisteredLimit => FireRefusalCode::ValueOverRegisteredLimit,
        FireRefusalNotice::FireTimeTakenByAnotherRun => FireRefusalCode::FireTimeTakenByAnotherRun,
        FireRefusalNotice::LimitKeyInvalid => FireRefusalCode::LimitKeyInvalid,
        FireRefusalNotice::StoredInputUnreadable => FireRefusalCode::StoredInputUnreadable,
        FireRefusalNotice::TargetIsNotAQueuedTask => FireRefusalCode::TargetIsNotAQueuedTask,
    }
}

fn step_kind_notice_of(kind: StepKindNotice) -> StepKind {
    match kind {
        StepKindNotice::QueuedTask => StepKind::Task,
        StepKindNotice::InlineTask => StepKind::InlineTask,
        StepKindNotice::DatabaseTask => StepKind::DatabaseStep,
        StepKindNotice::ChildWorkflow => StepKind::Child,
        StepKindNotice::Sleep => StepKind::Sleep,
        StepKindNotice::SignalWait => StepKind::SignalWait,
        StepKindNotice::RecordedCommand => StepKind::RecordedCommand,
        StepKindNotice::PublishedValue => StepKind::PublishedValue,
        StepKindNotice::RecordedValue => StepKind::RecordedValue,
        StepKindNotice::SignalReply => StepKind::Reply,
        StepKindNotice::RecordedRead => StepKind::RecordedRead,
        StepKindNotice::SignalOrStart => StepKind::SignalOrStart,
        StepKindNotice::WaitForFirst => StepKind::WaitForFirst,
        StepKindNotice::WaitForAll => StepKind::WaitForAll,
        StepKindNotice::StopSteps => StepKind::StopSteps,
        StepKindNotice::Signal => StepKind::Signal,
        StepKindNotice::Join => StepKind::Join,
        StepKindNotice::Send => StepKind::Send,
        StepKindNotice::Start => StepKind::Start,
    }
}

fn step_state_notice_of(state: StepStateNotice) -> StepStateCode {
    match state {
        StepStateNotice::Pending => StepStateCode::Pending,
        StepStateNotice::Ready => StepStateCode::Ready,
        StepStateNotice::Started => StepStateCode::Started,
        StepStateNotice::Succeeded => StepStateCode::Succeeded,
        StepStateNotice::Failed => StepStateCode::Failed,
        StepStateNotice::Skipped => StepStateCode::Skipped,
        StepStateNotice::Cancelled => StepStateCode::Cancelled,
        StepStateNotice::KeptRunning => StepStateCode::KeptRunning,
    }
}

fn wake_up_end_code_of(code: CoreWakeUpEndCode) -> WakeUpEndCode {
    match code {
        CoreWakeUpEndCode::Suspended => WakeUpEndCode::Suspended,
        CoreWakeUpEndCode::ReArmed => WakeUpEndCode::ReArmed,
        CoreWakeUpEndCode::Yielded => WakeUpEndCode::Yielded,
        CoreWakeUpEndCode::WorkflowRunEnded => WakeUpEndCode::WorkflowRunEnded,
        CoreWakeUpEndCode::QuarantinedWorkflowRun => WakeUpEndCode::QuarantinedWorkflowRun,
        CoreWakeUpEndCode::NewSegment => WakeUpEndCode::NewSegment,
        CoreWakeUpEndCode::WorkerShutdownDrainBound => WakeUpEndCode::WorkerShutdownDrainBound,
        CoreWakeUpEndCode::CrashedAloneInFreshChildProcess => {
            WakeUpEndCode::CrashedAloneInFreshChildProcess
        }
        CoreWakeUpEndCode::TimeLimitAloneInOwnCode => WakeUpEndCode::TimeLimitAloneInOwnCode,
        CoreWakeUpEndCode::WorkerLost => WakeUpEndCode::WorkerLost,
        CoreWakeUpEndCode::LostWithSharedChildProcess => WakeUpEndCode::LostWithSharedChildProcess,
        CoreWakeUpEndCode::KilledAsNeighbourOfBlockedLoop => {
            WakeUpEndCode::KilledAsNeighbourOfBlockedLoop
        }
        CoreWakeUpEndCode::BlockedSharedEventLoop => WakeUpEndCode::BlockedSharedEventLoop,
        CoreWakeUpEndCode::StuckChildKilled => WakeUpEndCode::StuckChildKilled,
        CoreWakeUpEndCode::EndNotRecorded => WakeUpEndCode::EndNotRecorded,
        CoreWakeUpEndCode::LostInReusedChildProcess => WakeUpEndCode::LostInReusedChildProcess,
        CoreWakeUpEndCode::TimeLimitOnSharedSeat => WakeUpEndCode::TimeLimitOnSharedSeat,
        CoreWakeUpEndCode::TimeLimitInDatabaseCall => WakeUpEndCode::TimeLimitInDatabaseCall,
        CoreWakeUpEndCode::KilledAsNeighbourOfStuckOccupant => {
            WakeUpEndCode::KilledAsNeighbourOfStuckOccupant
        }
        CoreWakeUpEndCode::SeatOccupantLeaseExpired => WakeUpEndCode::SeatOccupantLeaseExpired,
        CoreWakeUpEndCode::SeatDefect => WakeUpEndCode::SeatDefect,
        CoreWakeUpEndCode::DatabaseCallFailed => WakeUpEndCode::DatabaseCallFailed,
        CoreWakeUpEndCode::DatabaseStatementRefused => WakeUpEndCode::DatabaseStatementRefused,
        CoreWakeUpEndCode::RecordUnreadable => WakeUpEndCode::RecordUnreadable,
        CoreWakeUpEndCode::ResultRefusedByValueCodec => WakeUpEndCode::ResultRefusedByValueCodec,
        CoreWakeUpEndCode::NotHeldByWorker => WakeUpEndCode::NotHeldByWorker,
        CoreWakeUpEndCode::MemoryLimitAloneInFreshChildProcess => {
            WakeUpEndCode::MemoryLimitAloneInFreshChildProcess
        }
    }
}

fn state_change_cause_of(cause: CoreStateChangeCause) -> StateChangeCause {
    match cause {
        CoreStateChangeCause::PausedByOperator => StateChangeCause::PausedByOperator,
        CoreStateChangeCause::PausedByRun => StateChangeCause::PausedByRun,
        CoreStateChangeCause::PausedByParent => StateChangeCause::PausedByParent,
        CoreStateChangeCause::ResumedByOperator => StateChangeCause::ResumedByOperator,
        CoreStateChangeCause::ResumedByRun => StateChangeCause::ResumedByRun,
        CoreStateChangeCause::ResumedByParent => StateChangeCause::ResumedByParent,
        CoreStateChangeCause::UnblockedByOperator => StateChangeCause::UnblockedByOperator,
        CoreStateChangeCause::UnblockedByRun => StateChangeCause::UnblockedByRun,
        CoreStateChangeCause::EndingByReturn => StateChangeCause::EndingByReturn,
        CoreStateChangeCause::EndingByCodeAfterEndRequest => {
            StateChangeCause::EndingByCodeAfterEndRequest
        }
        CoreStateChangeCause::EndingByOperatorFail => StateChangeCause::EndingByOperatorFail,
        CoreStateChangeCause::EndingByOperatorCancel => StateChangeCause::EndingByOperatorCancel,
        CoreStateChangeCause::EndingByRunFail => StateChangeCause::EndingByRunFail,
        CoreStateChangeCause::EndingByRunCancel => StateChangeCause::EndingByRunCancel,
        CoreStateChangeCause::EndingByParentCancel => StateChangeCause::EndingByParentCancel,
        CoreStateChangeCause::EndingByEndWindow => StateChangeCause::EndingByEndWindow,
        CoreStateChangeCause::EndingByEndWindowWaitingForLimitPlace => {
            StateChangeCause::EndingByEndWindowWaitingForLimitPlace
        }
        CoreStateChangeCause::EndingByEndWindowWhileQueuePaused => {
            StateChangeCause::EndingByEndWindowWhileQueuePaused
        }
        CoreStateChangeCause::EndingByDeadline => StateChangeCause::EndingByDeadline,
        CoreStateChangeCause::EndingByDeadlineWaitingForLimitPlace => {
            StateChangeCause::EndingByDeadlineWaitingForLimitPlace
        }
        CoreStateChangeCause::EndingByDeadlineWhileQueuePaused => {
            StateChangeCause::EndingByDeadlineWhileQueuePaused
        }
        CoreStateChangeCause::RefusedByRunLimit => StateChangeCause::RefusedByRunLimit,
        CoreStateChangeCause::Ended => StateChangeCause::Ended,
        CoreStateChangeCause::QuarantineLiftedByOperatorCancel => {
            StateChangeCause::QuarantineLiftedByOperatorCancel
        }
        CoreStateChangeCause::QuarantineLiftedByRunCancel => {
            StateChangeCause::QuarantineLiftedByRunCancel
        }
    }
}
