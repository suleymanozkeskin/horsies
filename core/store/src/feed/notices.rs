//! The conversion of a decoded feed event into the event of the handler
//! wire.
//!
//! The wire type holds the same facts as the feed event. It differs in three
//! points, each on purpose:
//!
//! - Every text and number has a bound of the contract. A value over its bound
//!   refuses the conversion ([`NoticeRefusal`]); the writer drops the event
//!   and counts it.
//! - A fact whose fact row was swept is `DroppedByRetention`.
//! - A quarantine has no detail text: it can hold the text of a user
//!   exception. The detail of a refused version move is made from closed ids
//!   (no user text) and is on the wire.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use crate::feed::event::{
    AttemptFailureCode, ChildProcessIncident, CommandFacts, CommandIssuerFacts, EndRequestReason,
    FeedEvent, FireRefusalCode, HeldCallDefinition, HeldCallRefused, InboxItemKind,
    IncidentExecutionMode, IncidentSuspects, RunOrigin, ScheduleFireRefused, SignalDelivery,
    SuspectGroup, TaskPlacementChange, TaskPlacementChanged, TaskRunEndCause, TaskRunEvent,
    WakeUpEndFacts, WorkflowRunEndCause, WorkflowRunEvent,
};
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::core::task::error::ErrorCodeText;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_model::events::feed_values::{
    CommandIssuerNotice, CommandNotice, DeclaredCodeText, EndRequestReasonNotice, FailureNotice,
    FeedEventNotice, FireRefusalNotice, HeldCallDefinitionNotice, HookNotStartedNotice, HookNumber,
    InboxItemNotice, IncidentModeNotice, IncidentSuspectsNotice, NoticeName, OptionalCount,
    OptionalExitKind, OptionalItem, OptionalReason, OptionalStep, OriginNotice, ReasonText,
    RunRefNotice, SignalDeliveryNotice, SmallNumber, StepKindNotice, StepNumber, StepStateNotice,
    SuspectGroupList, SuspectGroupNotice, SuspectRunIds, TaskEndCauseNotice,
    TaskPlacementChangeNotice, TaskRunNotice, WorkflowEndCauseNotice, WorkflowRunNotice,
    MAX_EVENT_HOOK,
};
use perennial_core_model::events::records::FeedNotice;
use perennial_core_model::events::schema::ListRefusal;

/// Why a feed event has no place on the handler wire.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NoticeRefusal {
    /// A text is over the bound of its field.
    #[error("the field {field} has {chars} characters; the bound is {bound}")]
    TextOverBound {
        field: &'static str,
        chars: usize,
        bound: usize,
    },
    /// A number is outside the bound of its field.
    #[error("the field {field} holds {value}, which is outside its bound")]
    NumberOutOfBound { field: &'static str, value: i64 },
    /// A list is over the count or the wire bytes of its field.
    #[error("the list {field} is refused: {refusal}")]
    ListRefused {
        field: &'static str,
        refusal: ListRefusal,
    },
}

/// The wire event of `event`. Pure.
///
/// Errors: [`NoticeRefusal`] for a text or a number over the bound of its
/// field.
pub fn notice_of(event: &FeedEvent) -> Result<FeedNotice, NoticeRefusal> {
    let notice = match event {
        FeedEvent::TaskRun(task) => FeedEventNotice::TaskRun {
            event: task_run(task)?,
        },
        FeedEvent::WorkflowRun(workflow) => FeedEventNotice::WorkflowRun {
            event: workflow_run(workflow)?,
        },
        FeedEvent::ChildProcessIncident(incident) => incident_notice(incident)?,
        FeedEvent::ScheduleFireRefused(refused) => fire_refused(refused)?,
        FeedEvent::HeldCallRefused(refused) => held_call_refused(refused)?,
        FeedEvent::TaskPlacementChanged(changed) => task_placement_changed(changed)?,
    };
    Ok(FeedNotice { event: notice })
}

fn text<const MAX: usize>(
    field: &'static str,
    value: &str,
) -> Result<BoundedText<MAX>, NoticeRefusal> {
    BoundedText::new(value.to_owned()).map_err(|over| NoticeRefusal::TextOverBound {
        field,
        chars: over.chars,
        bound: over.bound,
    })
}

fn number<const MIN: u32, const MAX: u32>(
    field: &'static str,
    value: u32,
) -> Result<BoundedU32<MIN, MAX>, NoticeRefusal> {
    BoundedU32::try_from(value).map_err(|_outside| NoticeRefusal::NumberOutOfBound {
        field,
        value: i64::from(value),
    })
}

fn name(field: &'static str, value: &str) -> Result<NoticeName, NoticeRefusal> {
    text(field, value)
}

fn step(field: &'static str, value: u32) -> Result<StepNumber, NoticeRefusal> {
    number(field, value)
}

fn small(field: &'static str, value: u32) -> Result<SmallNumber, NoticeRefusal> {
    number(field, value)
}

fn reason_text(field: &'static str, value: &str) -> Result<ReasonText, NoticeRefusal> {
    text(field, value)
}

fn optional_reason(
    field: &'static str,
    value: &Option<String>,
) -> Result<OptionalReason, NoticeRefusal> {
    match value {
        None => Ok(OptionalReason::Absent),
        Some(text_value) => Ok(OptionalReason::Present {
            value: reason_text(field, text_value)?,
        }),
    }
}

fn end_request_reason(
    field: &'static str,
    value: &EndRequestReason,
) -> Result<EndRequestReasonNotice, NoticeRefusal> {
    match value {
        EndRequestReason::Given(text_value) => Ok(EndRequestReasonNotice::Given {
            value: reason_text(field, text_value)?,
        }),
        EndRequestReason::Erased => Ok(EndRequestReasonNotice::Erased),
    }
}

fn run_ref(source: perennial_core_model::refusal::RunId) -> RunRefNotice {
    match source {
        perennial_core_model::refusal::RunId::Task(id) => RunRefNotice::Task { id: id.uuid() },
        perennial_core_model::refusal::RunId::Workflow(id) => {
            RunRefNotice::Workflow { id: id.uuid() }
        }
    }
}

fn step_state_notice(state: WorkflowStepState) -> StepStateNotice {
    match state {
        WorkflowStepState::Pending => StepStateNotice::Pending,
        WorkflowStepState::Ready => StepStateNotice::Ready,
        WorkflowStepState::Started => StepStateNotice::Started,
        WorkflowStepState::Succeeded => StepStateNotice::Succeeded,
        WorkflowStepState::Failed => StepStateNotice::Failed,
        WorkflowStepState::Skipped => StepStateNotice::Skipped,
        WorkflowStepState::Cancelled => StepStateNotice::Cancelled,
        WorkflowStepState::KeptRunning => StepStateNotice::KeptRunning,
    }
}

fn step_kind_notice(kind: WorkflowStepKind) -> StepKindNotice {
    match kind {
        WorkflowStepKind::QueuedTask => StepKindNotice::QueuedTask,
        WorkflowStepKind::InlineTask => StepKindNotice::InlineTask,
        WorkflowStepKind::DatabaseTask => StepKindNotice::DatabaseTask,
        WorkflowStepKind::ChildWorkflow => StepKindNotice::ChildWorkflow,
        WorkflowStepKind::Sleep => StepKindNotice::Sleep,
        WorkflowStepKind::SignalWait => StepKindNotice::SignalWait,
        WorkflowStepKind::RecordedCommand => StepKindNotice::RecordedCommand,
        WorkflowStepKind::PublishedValue => StepKindNotice::PublishedValue,
        WorkflowStepKind::RecordedValue => StepKindNotice::RecordedValue,
        WorkflowStepKind::SignalReply => StepKindNotice::SignalReply,
        WorkflowStepKind::RecordedRead => StepKindNotice::RecordedRead,
        WorkflowStepKind::SignalOrStart => StepKindNotice::SignalOrStart,
        WorkflowStepKind::WaitForFirst => StepKindNotice::WaitForFirst,
        WorkflowStepKind::WaitForAll => StepKindNotice::WaitForAll,
        WorkflowStepKind::StopSteps => StepKindNotice::StopSteps,
        WorkflowStepKind::Signal => StepKindNotice::Signal,
        WorkflowStepKind::Join => StepKindNotice::Join,
        WorkflowStepKind::Send => StepKindNotice::Send,
        WorkflowStepKind::Start => StepKindNotice::Start,
    }
}

fn optional_step(field: &'static str, source: Option<u32>) -> Result<OptionalStep, NoticeRefusal> {
    match source {
        None => Ok(OptionalStep::Absent),
        Some(number) => step(field, number).map(|value| OptionalStep::Present { value }),
    }
}

/// A hook number: the store and the number both count hooks from 1.
fn hook_number(field: &'static str, source: u16) -> Result<HookNumber, NoticeRefusal> {
    number::<1, MAX_EVENT_HOOK>(field, u32::from(source))
}

fn origin(source: &RunOrigin) -> Result<OriginNotice, NoticeRefusal> {
    Ok(match source {
        RunOrigin::SentByCaller => OriginNotice::SentByCaller,
        RunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => OriginNotice::ScheduledFire {
            schedule: name("origin.schedule", schedule)?,
            fire_time: *fire_time,
        },
        RunOrigin::SentByRun { run, step } => OriginNotice::SentByRun {
            run: run_ref(*run),
            step: optional_step("origin.step", *step)?,
        },
        RunOrigin::RerunOf { source } => OriginNotice::RerunOf {
            source: run_ref(*source),
        },
        RunOrigin::EndHookOf { run, step } => OriginNotice::EndHookOf {
            run: *run,
            step: optional_step("origin.step", *step)?,
        },
    })
}

/// The wire text of a declared code. An error code text is at most as long as
/// the wire bound, so the text is kept whole. Pure.
fn declared(code: &ErrorCodeText) -> DeclaredCodeText {
    DeclaredCodeText::cut(code.as_str())
}

fn end_cause(source: &TaskRunEndCause) -> TaskEndCauseNotice {
    match source {
        TaskRunEndCause::NoCause => TaskEndCauseNotice::NoCause,
        TaskRunEndCause::BuiltIn(code) => TaskEndCauseNotice::BuiltIn { code: *code },
        TaskRunEndCause::Cancel(cause) => TaskEndCauseNotice::Cancel { cause: *cause },
        TaskRunEndCause::StoppedAtStopRequest => TaskEndCauseNotice::StoppedAtStopRequest,
        TaskRunEndCause::Deadline(cause) => TaskEndCauseNotice::Deadline { cause: *cause },
        TaskRunEndCause::DeclaredError(declared_error) => TaskEndCauseNotice::DeclaredError {
            code: declared(&declared_error.code),
        },
    }
}

fn workflow_end_cause(source: &WorkflowRunEndCause) -> WorkflowEndCauseNotice {
    match source {
        WorkflowRunEndCause::NoCause => WorkflowEndCauseNotice::NoCause,
        WorkflowRunEndCause::BuiltIn(code) => WorkflowEndCauseNotice::BuiltIn { code: *code },
        WorkflowRunEndCause::DeclaredError(declared_error) => {
            WorkflowEndCauseNotice::DeclaredError {
                code: declared(&declared_error.code),
            }
        }
        WorkflowRunEndCause::WorkflowFailure(cause) => {
            WorkflowEndCauseNotice::WorkflowFailure { cause: *cause }
        }
        WorkflowRunEndCause::Cancel(cause) => WorkflowEndCauseNotice::Cancel { cause: *cause },
        WorkflowRunEndCause::Deadline(cause) => WorkflowEndCauseNotice::Deadline { cause: *cause },
    }
}

fn failure_notice(source: &AttemptFailureCode) -> FailureNotice {
    match source {
        AttemptFailureCode::BuiltIn(code) => FailureNotice::BuiltIn { code: *code },
        AttemptFailureCode::DeclaredError(declared_error) => FailureNotice::DeclaredError {
            code: declared(&declared_error.code),
        },
    }
}

fn task_run(source: &TaskRunEvent) -> Result<TaskRunNotice, NoticeRefusal> {
    Ok(match source {
        TaskRunEvent::Sent {
            run,
            task_name,
            origin: made_by,
        } => TaskRunNotice::Sent {
            run: *run,
            task_name: name("task_name", task_name)?,
            origin: origin(made_by)?,
        },
        TaskRunEvent::Ended { run, end, cause } => TaskRunNotice::Ended {
            run: *run,
            end: *end,
            cause: end_cause(cause),
        },
        TaskRunEvent::AttemptSuperseded {
            run,
            attempt,
            ended_how,
            code,
        } => TaskRunNotice::AttemptSuperseded {
            run: *run,
            attempt: small("attempt", *attempt)?,
            ended_how: *ended_how,
            code: failure_notice(code),
        },
    })
}

fn command(source: &Option<CommandFacts>) -> CommandNotice {
    match source {
        None => CommandNotice::NoCommand,
        Some(facts) => CommandNotice::Command {
            command_id: facts.command_id,
            issued_by: match facts.issued_by {
                CommandIssuerFacts::Operator => CommandIssuerNotice::Operator,
                CommandIssuerFacts::TaskRun { task_run } => {
                    CommandIssuerNotice::TaskRun { task_run }
                }
                CommandIssuerFacts::DurableRun { workflow_run, step } => {
                    CommandIssuerNotice::DurableRun { workflow_run, step }
                }
            },
        },
    }
}

fn wake_up_ended(run: Uuid, facts: &WakeUpEndFacts) -> WorkflowRunNotice {
    WorkflowRunNotice::WakeUpEnded {
        run,
        generation: facts.generation,
        began_at: facts.began_at,
        ended_at: facts.ended_at,
        worker_id: facts.worker_id,
        steps_recorded: facts.steps_recorded,
        ended_how: facts.ended_how,
        exit_kind: facts.exit_kind.map_or(OptionalExitKind::Absent, |value| {
            OptionalExitKind::Present { value }
        }),
        exit_value: facts.exit_value.map_or(OptionalCount::Absent, |value| {
            OptionalCount::Present { value }
        }),
    }
}

fn signal_delivery(source: SignalDelivery) -> SignalDeliveryNotice {
    match source {
        SignalDelivery::Delivered => SignalDeliveryNotice::Delivered,
        SignalDelivery::Buffered => SignalDeliveryNotice::Buffered,
    }
}

fn inbox_item(source: InboxItemKind) -> InboxItemNotice {
    match source {
        InboxItemKind::StepEnded => InboxItemNotice::StepEnded,
        InboxItemKind::SignalArrived => InboxItemNotice::SignalArrived,
        InboxItemKind::ChildEnded => InboxItemNotice::ChildEnded,
        InboxItemKind::Command => InboxItemNotice::Command,
        InboxItemKind::OtherRunChanged => InboxItemNotice::OtherRunChanged,
        InboxItemKind::ReplyArrived => InboxItemNotice::ReplyArrived,
    }
}

fn hook_cause(source: HookNotStartedCause) -> HookNotStartedNotice {
    match source {
        HookNotStartedCause::DepthLimitReached => HookNotStartedNotice::DepthLimitReached,
        HookNotStartedCause::RunLimitFull => HookNotStartedNotice::RunLimitFull,
        HookNotStartedCause::TargetIsNotAQueuedTask => HookNotStartedNotice::TargetIsNotAQueuedTask,
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one exhaustive match with one arm per workflow run event: a new feed event fails \
              to compile here until it has a wire form"
)]
fn workflow_run(source: &WorkflowRunEvent) -> Result<WorkflowRunNotice, NoticeRefusal> {
    match source {
        WorkflowRunEvent::Started {
            run,
            workflow_name,
            workflow_version,
            origin: made_by,
        } => started(*run, workflow_name, *workflow_version, made_by),
        WorkflowRunEvent::SignalAccepted {
            run,
            signal,
            delivery,
        } => Ok(WorkflowRunNotice::SignalAccepted {
            run: *run,
            signal: name("signal", signal)?,
            delivery: signal_delivery(*delivery),
        }),
        WorkflowRunEvent::EndRequested {
            run,
            window_ends_at,
            reason,
        } => Ok(WorkflowRunNotice::EndRequested {
            run: *run,
            window_ends_at: *window_ends_at,
            reason: end_request_reason("reason", reason)?,
        }),
        WorkflowRunEvent::SignalConsumed {
            run,
            signal,
            signal_seq,
            step: consumed_step,
        } => Ok(WorkflowRunNotice::SignalConsumed {
            run: *run,
            signal: name("signal", signal)?,
            signal_seq: *signal_seq,
            step: step("step", *consumed_step)?,
        }),
        WorkflowRunEvent::WakeUpEnded { run, facts } => Ok(wake_up_ended(*run, facts)),
        WorkflowRunEvent::StateChanged {
            run,
            event_seq,
            cause,
            state,
            command: issued,
            reason,
        } => Ok(WorkflowRunNotice::StateChanged {
            run: *run,
            event_seq: *event_seq,
            cause: *cause,
            state: *state,
            command: command(issued),
            reason: optional_reason("reason", reason)?,
        }),
        WorkflowRunEvent::Ended {
            run,
            event_seq,
            end,
            cause,
            command: issued,
            reason,
        } => Ok(WorkflowRunNotice::Ended {
            run: *run,
            event_seq: *event_seq,
            end: *end,
            cause: workflow_end_cause(cause),
            command: command(issued),
            reason: optional_reason("reason", reason)?,
        }),
        WorkflowRunEvent::Quarantined {
            run,
            quarantine_seq,
            reason,
            since,
        } => Ok(WorkflowRunNotice::Quarantined {
            run: *run,
            quarantine_seq: *quarantine_seq,
            reason: *reason,
            since: *since,
        }),
        WorkflowRunEvent::CommandApplied {
            run,
            event_seq,
            action,
            command: issued,
            reason,
        } => Ok(WorkflowRunNotice::CommandApplied {
            run: *run,
            event_seq: *event_seq,
            action: *action,
            command: command(issued),
            reason: optional_reason("reason", reason)?,
        }),
        WorkflowRunEvent::EndHookNotStarted {
            run,
            step,
            hook,
            cause,
        } => end_hook_not_started(*run, *step, *hook, *cause),
        WorkflowRunEvent::StepRecorded {
            run,
            event_seq,
            step: recorded_step,
            kind,
            state,
        } => Ok(WorkflowRunNotice::StepRecorded {
            run: *run,
            event_seq: *event_seq,
            step: step("step", *recorded_step)?,
            kind: step_kind_notice(*kind),
            state: step_state_notice(*state),
        }),
        WorkflowRunEvent::ChildStepKeptRunning {
            run,
            event_seq,
            step: kept_step,
            child,
        } => Ok(WorkflowRunNotice::ChildStepKeptRunning {
            run: *run,
            event_seq: *event_seq,
            step: step("step", *kept_step)?,
            child: *child,
        }),
        WorkflowRunEvent::SignalNotConsumedAtEnd {
            run,
            event_seq,
            signal,
        } => Ok(WorkflowRunNotice::SignalNotConsumedAtEnd {
            run: *run,
            event_seq: *event_seq,
            signal: name("signal", signal)?,
        }),
        WorkflowRunEvent::DuplicateInboxItemDropped { run, item_kind } => {
            Ok(WorkflowRunNotice::DuplicateInboxItemDropped {
                run: *run,
                item_kind: inbox_item(*item_kind),
            })
        }
        WorkflowRunEvent::VersionMoved {
            run,
            event_seq,
            version,
        } => Ok(WorkflowRunNotice::VersionMoved {
            run: *run,
            event_seq: *event_seq,
            version: small("version", u32::from(*version))?,
        }),
        WorkflowRunEvent::VersionMoveRefused {
            run,
            event_seq,
            version,
            detail,
        } => Ok(WorkflowRunNotice::VersionMoveRefused {
            run: *run,
            event_seq: *event_seq,
            version: small("version", u32::from(*version))?,
            detail: text("detail", detail)?,
        }),
    }
}

fn started(
    run: Uuid,
    workflow_name: &str,
    workflow_version: u16,
    made_by: &RunOrigin,
) -> Result<WorkflowRunNotice, NoticeRefusal> {
    Ok(WorkflowRunNotice::Started {
        run,
        workflow_name: name("workflow_name", workflow_name)?,
        workflow_version: small("workflow_version", u32::from(workflow_version))?,
        origin: origin(made_by)?,
    })
}

fn end_hook_not_started(
    run: Uuid,
    step: Option<u32>,
    hook: u16,
    cause: HookNotStartedCause,
) -> Result<WorkflowRunNotice, NoticeRefusal> {
    Ok(WorkflowRunNotice::EndHookNotStarted {
        run,
        step: optional_step("step", step)?,
        hook: hook_number("hook", hook)?,
        cause: hook_cause(cause),
    })
}

fn incident_notice(source: &ChildProcessIncident) -> Result<FeedEventNotice, NoticeRefusal> {
    Ok(FeedEventNotice::ChildProcessIncident {
        incident_id: source.incident_id,
        at: source.at,
        execution_mode: match source.execution_mode {
            IncidentExecutionMode::SharedAsync => IncidentModeNotice::SharedAsync,
            IncidentExecutionMode::SharedThread => IncidentModeNotice::SharedThread,
        },
        exit_kind: source.exit_kind,
        worker_id: source.worker_id,
        exit_value: match source.exit_value {
            None => OptionalCount::Absent,
            Some(value) => OptionalCount::Present { value },
        },
        suspect_count: small("suspect_count", u32::from(source.suspect_count))?,
        suspects: suspects_notice(&source.suspects)?,
    })
}

fn suspects_notice(source: &IncidentSuspects) -> Result<IncidentSuspectsNotice, NoticeRefusal> {
    match source {
        IncidentSuspects::DroppedByRetention => Ok(IncidentSuspectsNotice::DroppedByRetention),
        IncidentSuspects::Groups(groups) => {
            let notices = groups
                .iter()
                .map(suspect_group_notice)
                .collect::<Result<Vec<SuspectGroupNotice>, NoticeRefusal>>()?;
            let groups =
                SuspectGroupList::new(notices).map_err(|refusal| NoticeRefusal::ListRefused {
                    field: "suspects",
                    refusal,
                })?;
            Ok(IncidentSuspectsNotice::Groups { groups })
        }
    }
}

fn suspect_group_notice(source: &SuspectGroup) -> Result<SuspectGroupNotice, NoticeRefusal> {
    match source {
        SuspectGroup::TaskRuns {
            name: group_name,
            count,
            already_suspects,
            runs,
        } => Ok(SuspectGroupNotice::TaskRuns {
            name: name("suspects.name", group_name)?,
            count: number("suspects.count", *count)?,
            already_suspects: number("suspects.already_suspects", *already_suspects)?,
            runs: suspect_runs(runs)?,
        }),
        SuspectGroup::WorkflowRuns {
            name: group_name,
            version,
            count,
            already_suspects,
            runs,
        } => Ok(SuspectGroupNotice::WorkflowRuns {
            name: name("suspects.name", group_name)?,
            version: small("suspects.version", u32::from(*version))?,
            count: number("suspects.count", *count)?,
            already_suspects: number("suspects.already_suspects", *already_suspects)?,
            runs: suspect_runs(runs)?,
        }),
    }
}

fn suspect_runs(runs: &[Uuid]) -> Result<SuspectRunIds, NoticeRefusal> {
    SuspectRunIds::new(runs.to_vec()).map_err(|refusal| NoticeRefusal::ListRefused {
        field: "suspects.runs",
        refusal,
    })
}

fn fire_refused(source: &ScheduleFireRefused) -> Result<FeedEventNotice, NoticeRefusal> {
    Ok(FeedEventNotice::ScheduleFireRefused {
        schedule: name("schedule", &source.schedule)?,
        fire_time: source.fire_time,
        code: match source.code {
            FireRefusalCode::IdRangeClosed => FireRefusalNotice::IdRangeClosed,
            FireRefusalCode::RunLimitFull => FireRefusalNotice::RunLimitFull,
            FireRefusalCode::QueueNotServedForTaskMode => {
                FireRefusalNotice::QueueNotServedForTaskMode
            }
            FireRefusalCode::ValueOverRegisteredLimit => {
                FireRefusalNotice::ValueOverRegisteredLimit
            }
            FireRefusalCode::FireTimeTakenByAnotherRun => {
                FireRefusalNotice::FireTimeTakenByAnotherRun
            }
            FireRefusalCode::LimitKeyInvalid => FireRefusalNotice::LimitKeyInvalid,
            FireRefusalCode::StoredInputUnreadable => FireRefusalNotice::StoredInputUnreadable,
            FireRefusalCode::TargetIsNotAQueuedTask => FireRefusalNotice::TargetIsNotAQueuedTask,
        },
        refused_at: source.refused_at,
        skipped_before: number("skipped_before", source.skipped_before)?,
    })
}

fn task_placement_changed(source: &TaskPlacementChanged) -> Result<FeedEventNotice, NoticeRefusal> {
    Ok(FeedEventNotice::TaskPlacementChanged {
        task: name("task", &source.task)?,
        change: match &source.change {
            TaskPlacementChange::CrashedAlone { task_run_id } => {
                TaskPlacementChangeNotice::CrashedAlone { run: *task_run_id }
            }
            TaskPlacementChange::BlockedEventLoop { task_run_id } => {
                TaskPlacementChangeNotice::BlockedEventLoop { run: *task_run_id }
            }
            TaskPlacementChange::Stuck { task_run_id } => {
                TaskPlacementChangeNotice::Stuck { run: *task_run_id }
            }
            TaskPlacementChange::PassedMemoryLimitAlone { task_run_id } => {
                TaskPlacementChangeNotice::PassedMemoryLimitAlone { run: *task_run_id }
            }
            TaskPlacementChange::SetAloneByOperator { reason } => {
                TaskPlacementChangeNotice::SetAloneByOperator {
                    reason: text("change.reason", reason)?,
                }
            }
            TaskPlacementChange::RanWithoutCrash => TaskPlacementChangeNotice::RanWithoutCrash,
            TaskPlacementChange::SharedAgainByOperator { reason } => {
                TaskPlacementChangeNotice::SharedAgainByOperator {
                    reason: text("change.reason", reason)?,
                }
            }
        },
        changed_at: source.changed_at,
    })
}

fn held_call_definition(
    definition: &HeldCallDefinition,
) -> Result<HeldCallDefinitionNotice, NoticeRefusal> {
    let field = "definition.name";
    Ok(match definition {
        HeldCallDefinition::Task { name: task } => HeldCallDefinitionNotice::Task {
            name: name(field, task)?,
        },
        HeldCallDefinition::Workflow {
            name: workflow,
            version,
        } => HeldCallDefinitionNotice::Workflow {
            name: name(field, workflow)?,
            version: small("definition.version", u32::from(*version))?,
        },
        HeldCallDefinition::WorkflowOfAnyVersion { name: workflow } => {
            HeldCallDefinitionNotice::WorkflowOfAnyVersion {
                name: name(field, workflow)?,
            }
        }
        HeldCallDefinition::NotRegistered { name: absent } => {
            HeldCallDefinitionNotice::NotRegistered {
                name: name(field, absent)?,
            }
        }
        HeldCallDefinition::NotNamed => HeldCallDefinitionNotice::NotNamed,
        HeldCallDefinition::NotReadable => HeldCallDefinitionNotice::NotReadable,
    })
}

fn held_call_refused(source: &HeldCallRefused) -> Result<FeedEventNotice, NoticeRefusal> {
    Ok(FeedEventNotice::HeldCallRefused {
        call: source.call,
        verb: source.verb,
        run: source.run,
        definition: held_call_definition(&source.definition)?,
        item: match source.item {
            None => OptionalItem::Absent,
            Some(item) => OptionalItem::Present {
                value: number("item", item)?,
            },
        },
        refusal: source.refusal,
        refused_at: source.refused_at,
    })
}
#[cfg(test)]
mod event_tests;
