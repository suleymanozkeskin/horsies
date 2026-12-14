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

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::feed_values::{
    CommandIssuerNotice, CommandNotice, DeclaredCodeText, FailureField, FailureNotice,
    FeedEventNotice, FireRefusalNotice, HookNotStartedNotice, HookNumberField, InboxItemNotice,
    IncidentModeNotice, IncidentSuspectsNotice, NameField, NoticeName, OptionalCount,
    OptionalExitKind, OptionalReason, OptionalStep, OptionalStepField, OriginNotice, ReasonText,
    RunField, RunRefField, RunRefNotice, SequenceField, SignalDeliveryNotice, SmallNumber,
    SmallNumberField, StateField, StepField, StepKindField, StepKindNotice, StepNumber,
    StepStateNotice, SuspectGroupList, SuspectGroupNotice, SuspectRunIds, TaskEndCauseNotice,
    TaskRunNotice, TimeField, WorkflowEndCauseNotice, WorkflowRunNotice, MAX_EVENT_HOOK,
};
use super::records::FeedNotice;
use super::schema::ListRefusal;
use crate::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use crate::catalog::WorkflowRunStateCode;
use crate::core::config::bounded::BoundedU32;
use crate::core::task::error::ErrorCodeText;
use crate::feed::event::{
    AttemptFailureCode, ChildProcessIncident, CommandFacts, CommandIssuerFacts, FeedEvent,
    FeedField, FireRefusalCode, InboxItemKind, IncidentExecutionMode, IncidentSuspects, RunOrigin,
    ScheduleFireRefused, SignalDelivery, SuspectGroup, TaskRunEndCause, TaskRunEvent,
    WakeUpEndFacts, WorkflowRunEndCause, WorkflowRunEvent,
};
use crate::worker::executor::protocol::BoundedText;
use crate::workflow_engine::hooks::model::HookNotStartedCause;

/// Why a feed event has no place on the handler wire.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum NoticeRefusal {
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
pub(crate) fn notice_of(event: &FeedEvent) -> Result<FeedNotice, NoticeRefusal> {
    let notice = match event {
        FeedEvent::TaskRun(task) => FeedEventNotice::TaskRun {
            event: task_run(task)?,
        },
        FeedEvent::WorkflowRun(workflow) => FeedEventNotice::WorkflowRun {
            event: workflow_run(workflow)?,
        },
        FeedEvent::ChildProcessIncident(incident) => incident_notice(incident)?,
        FeedEvent::ScheduleFireRefused(refused) => fire_refused(refused)?,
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

/// The number that counts from 1 for a stored index that counts from 0.
fn counted_from_one<const MIN: u32, const MAX: u32>(
    field: &'static str,
    stored: u32,
) -> Result<BoundedU32<MIN, MAX>, NoticeRefusal> {
    match stored.checked_add(1) {
        Some(counted) => number(field, counted),
        None => Err(NoticeRefusal::NumberOutOfBound {
            field,
            value: i64::from(stored),
        }),
    }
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

/// The wire field of a feed field: a known value is converted with
/// `convert`; the two reasons for a missing fact keep their names.
macro_rules! field_of {
    ($wire:ident, $feed:expr, $convert:expr) => {
        match $feed {
            FeedField::Known(value) => $wire::Known {
                value: ($convert)(value)?,
            },
            FeedField::NotPacked => $wire::NotPacked,
            FeedField::FactRowGone => $wire::DroppedByRetention,
        }
    };
}

fn name_field(field: &'static str, source: &FeedField<String>) -> Result<NameField, NoticeRefusal> {
    Ok(field_of!(NameField, source, |value: &String| name(
        field, value
    )))
}

fn time_field(source: &FeedField<DateTime<Utc>>) -> TimeField {
    match source {
        FeedField::Known(value) => TimeField::Known { value: *value },
        FeedField::NotPacked => TimeField::NotPacked,
        FeedField::FactRowGone => TimeField::DroppedByRetention,
    }
}

fn run_field(source: &FeedField<Uuid>) -> RunField {
    match source {
        FeedField::Known(value) => RunField::Known { value: *value },
        FeedField::NotPacked => RunField::NotPacked,
        FeedField::FactRowGone => RunField::DroppedByRetention,
    }
}

fn run_ref_field(source: &FeedField<crate::refusal::RunId>) -> RunRefField {
    match source {
        FeedField::Known(crate::refusal::RunId::Task(id)) => RunRefField::Known {
            value: RunRefNotice::Task { id: id.uuid() },
        },
        FeedField::Known(crate::refusal::RunId::Workflow(id)) => RunRefField::Known {
            value: RunRefNotice::Workflow { id: id.uuid() },
        },
        FeedField::NotPacked => RunRefField::NotPacked,
        FeedField::FactRowGone => RunRefField::DroppedByRetention,
    }
}

fn step_field(field: &'static str, source: &FeedField<u32>) -> Result<StepField, NoticeRefusal> {
    Ok(field_of!(StepField, source, |value: &u32| step(
        field, *value
    )))
}

fn step_kind_field(source: &FeedField<WorkflowStepKind>) -> StepKindField {
    match source {
        FeedField::Known(kind) => StepKindField::Known {
            value: step_kind_notice(*kind),
        },
        FeedField::NotPacked => StepKindField::NotPacked,
        FeedField::FactRowGone => StepKindField::DroppedByRetention,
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
        WorkflowStepState::Released => StepStateNotice::Released,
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

fn optional_step_field(
    field: &'static str,
    source: &FeedField<Option<u32>>,
) -> Result<OptionalStepField, NoticeRefusal> {
    Ok(field_of!(OptionalStepField, source, |value: &Option<
        u32,
    >| match value {
        None => Ok(OptionalStep::Absent),
        Some(number) => step(field, *number).map(|value| OptionalStep::Present { value }),
    }))
}

fn sequence_field(source: &FeedField<i64>) -> SequenceField {
    match source {
        FeedField::Known(value) => SequenceField::Known { value: *value },
        FeedField::NotPacked => SequenceField::NotPacked,
        FeedField::FactRowGone => SequenceField::DroppedByRetention,
    }
}

fn small_field(
    field: &'static str,
    source: &FeedField<u16>,
) -> Result<SmallNumberField, NoticeRefusal> {
    Ok(field_of!(SmallNumberField, source, |value: &u16| small(
        field,
        u32::from(*value)
    )))
}

/// A hook number: the store counts hooks from 0, the number from 1.
fn hook_field(
    field: &'static str,
    source: &FeedField<u16>,
) -> Result<HookNumberField, NoticeRefusal> {
    Ok(field_of!(HookNumberField, source, |value: &u16| {
        counted_from_one::<1, MAX_EVENT_HOOK>(field, u32::from(*value))
    }))
}

fn state_field(source: &FeedField<WorkflowRunStateCode>) -> StateField {
    match source {
        FeedField::Known(value) => StateField::Known { value: *value },
        FeedField::NotPacked => StateField::NotPacked,
        FeedField::FactRowGone => StateField::DroppedByRetention,
    }
}

fn origin(source: &RunOrigin) -> Result<OriginNotice, NoticeRefusal> {
    Ok(match source {
        RunOrigin::SentByCaller => OriginNotice::SentByCaller,
        RunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => OriginNotice::ScheduledFire {
            schedule: name_field("origin.schedule", schedule)?,
            fire_time: time_field(fire_time),
        },
        RunOrigin::SentByRun { run, step } => OriginNotice::SentByRun {
            run: run_ref_field(run),
            step: optional_step_field("origin.step", step)?,
        },
        RunOrigin::RerunOf { source } => OriginNotice::RerunOf {
            source: run_ref_field(source),
        },
        RunOrigin::EndHookOf { run, step } => OriginNotice::EndHookOf {
            run: run_field(run),
            step: optional_step_field("origin.step", step)?,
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
        WorkflowRunEndCause::Stored(cause) => WorkflowEndCauseNotice::Stored { cause: *cause },
    }
}

fn failure_field(source: &FeedField<AttemptFailureCode>) -> FailureField {
    match source {
        FeedField::Known(AttemptFailureCode::BuiltIn(code)) => FailureField::Known {
            value: FailureNotice::BuiltIn { code: *code },
        },
        FeedField::Known(AttemptFailureCode::DeclaredError(declared_error)) => {
            FailureField::Known {
                value: FailureNotice::DeclaredError {
                    code: declared(&declared_error.code),
                },
            }
        }
        FeedField::NotPacked => FailureField::NotPacked,
        FeedField::FactRowGone => FailureField::DroppedByRetention,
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
            code: failure_field(code),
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
            signal: name_field("signal", signal)?,
            delivery: signal_delivery(*delivery),
        }),
        WorkflowRunEvent::EndRequested {
            run,
            window_ends_at,
            reason,
        } => Ok(WorkflowRunNotice::EndRequested {
            run: *run,
            window_ends_at: time_field(window_ends_at),
            reason: reason_text("reason", reason)?,
        }),
        WorkflowRunEvent::SignalConsumed {
            run,
            signal,
            signal_seq,
            step: consumed_step,
        } => Ok(WorkflowRunNotice::SignalConsumed {
            run: *run,
            signal: name_field("signal", signal)?,
            signal_seq: sequence_field(signal_seq),
            step: step_field("step", consumed_step)?,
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
            state: state_field(state),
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
        } => end_hook_not_started(*run, step, hook, *cause),
        WorkflowRunEvent::StepRecorded {
            run,
            event_seq,
            step,
            kind,
            state,
        } => Ok(WorkflowRunNotice::StepRecorded {
            run: *run,
            event_seq: *event_seq,
            step: step_field("step", step)?,
            kind: step_kind_field(kind),
            state: step_state_notice(*state),
        }),
        WorkflowRunEvent::ChildStepReleased {
            run,
            event_seq,
            step,
            child,
        } => Ok(WorkflowRunNotice::ChildStepReleased {
            run: *run,
            event_seq: *event_seq,
            step: step_field("step", step)?,
            child: run_field(child),
        }),
        WorkflowRunEvent::SignalNotConsumedAtEnd {
            run,
            event_seq,
            signal,
        } => Ok(WorkflowRunNotice::SignalNotConsumedAtEnd {
            run: *run,
            event_seq: *event_seq,
            signal: name_field("signal", signal)?,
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
            version: small_field("version", version)?,
        }),
        WorkflowRunEvent::VersionMoveRefused {
            run,
            event_seq,
            version,
            detail,
        } => Ok(WorkflowRunNotice::VersionMoveRefused {
            run: *run,
            event_seq: *event_seq,
            version: small_field("version", version)?,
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
    step: &FeedField<Option<u32>>,
    hook: &FeedField<u16>,
    cause: HookNotStartedCause,
) -> Result<WorkflowRunNotice, NoticeRefusal> {
    Ok(WorkflowRunNotice::EndHookNotStarted {
        run,
        step: optional_step_field("step", step)?,
        hook: hook_field("hook", hook)?,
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
        },
        refused_at: source.refused_at,
        skipped_before: number("skipped_before", source.skipped_before)?,
    })
}
