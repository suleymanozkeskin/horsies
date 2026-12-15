//! How the answer of a repeat becomes the success value of the lost call, and how stored lost-call texts parse back.
//!
//! A call that may answer `OutcomeUnknown<S>` knows `S`. It gives the refusal map a [`Repair`] for it. `repeat` runs
//! the lost call again through the core and hands the answer of the first call to the repair.

use std::sync::Arc;

use horsies_core::operations::repeat::{
    FirstCall, LostCallUnreadable, Repeat, RepeatAnswer, RepeatedAnswer, RepeatedCall,
};
use horsies_core::operations::sends::task_send::SendItemOutcome;
use horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome;
use horsies_core::operations::wire::{WireOut, WriteWire};
use horsies_core::text_forms::TextFormError;

use crate::definitions::{HorsiesError, Value};
use crate::results::{
    CallName, InvalidCall, InvalidCallCode, OutcomeUnknown, RefusalSubject, RunId,
};
use crate::runs::{
    CommandApplied, EncodedValue, EndRequestRecorded, MaxOpenChanged, RefCodec, Repaired, Sent,
    Started, TaskRunId, TaskRunRef, VersionMoveRecorded, WorkflowRunId, WorkflowRunRef,
};
use crate::wire;

/// The conversion of the answer of a repeat to the success value `S`.
pub(crate) struct Repair<S>(RepairInner<S>);

enum RepairInner<S> {
    Closure(Arc<dyn Fn(RepeatedAnswer) -> S + Send + Sync>),
    Template {
        template: Arc<S>,
        apply: fn(&S, RepeatedAnswer) -> S,
    },
}

impl<S> Clone for Repair<S> {
    fn clone(&self) -> Self {
        match &self.0 {
            RepairInner::Closure(f) => Repair(RepairInner::Closure(Arc::clone(f))),
            RepairInner::Template { template, apply } => Repair(RepairInner::Template {
                template: Arc::clone(template),
                apply: *apply,
            }),
        }
    }
}

impl<S> Repair<S> {
    pub(crate) fn new(convert: impl Fn(RepeatedAnswer) -> S + Send + Sync + 'static) -> Repair<S> {
        Repair(RepairInner::Closure(Arc::new(convert)))
    }

    /// A repair that carries no `'static` bound on `S`: stores a template `S` and
    /// applies a plain function pointer.
    pub(crate) fn with_template(template: S, apply: fn(&S, RepeatedAnswer) -> S) -> Repair<S> {
        Repair(RepairInner::Template {
            template: Arc::new(template),
            apply,
        })
    }

    /// The repaired value of the answer of a repeat.
    pub(crate) fn repaired(&self, answer: RepeatAnswer) -> Repaired<S> {
        let value = match &self.0 {
            RepairInner::Closure(f) => (f)(answer.answer),
            RepairInner::Template { template, apply } => (apply)(template.as_ref(), answer.answer),
        };
        Repaired {
            answer: value,
            first_call_committed: matches!(answer.first_call, FirstCall::Committed),
        }
    }
}

fn unexpected(call: CallName, answer: &RepeatedAnswer) -> ! {
    crate::link::defect(
        format!("{call:?}"),
        format!("the repeat of the lost call answered another call: {answer:?}"),
    )
}

/// The send of one task item as the v9 answer.
pub(crate) fn sent_of<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
    outcome: &SendItemOutcome,
) -> Sent<TaskRunRef<In, T, E>> {
    let (id, replayed) = match outcome {
        SendItemOutcome::Sent { task_run_id, .. } => (*task_run_id, false),
        SendItemOutcome::Replayed { task_run_id, .. } => (*task_run_id, true),
    };
    Sent {
        run: TaskRunRef::of_parts(
            TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
            task_name.to_owned(),
            RefCodec::typed(),
        ),
        replayed,
    }
}

/// How the repeat of a lost task send becomes `Sent<TaskRunRef<..>>`.
pub(crate) fn sent_repair<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
) -> Repair<Sent<TaskRunRef<In, T, E>>> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::TaskSend(answer) => sent_of(task_name, &answer.item),
        other => unexpected(CallName::Send, &other),
    })
}

/// The start of one workflow item as the v9 answer.
pub(crate) fn started_of<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
    outcome: &StartWorkflowItemOutcome,
) -> Started<WorkflowRunRef<In, T, E>> {
    let (id, replayed) = match outcome {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => (*workflow_run_id, false),
        StartWorkflowItemOutcome::Replayed {
            workflow_run_id, ..
        } => (*workflow_run_id, true),
    };
    Started {
        run: WorkflowRunRef::of_parts(
            WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)),
            workflow_name.to_owned(),
            version,
            RefCodec::typed(),
        ),
        replayed,
    }
}

/// How the repeat of a lost workflow start becomes `Started<WorkflowRunRef<..>>`.
pub(crate) fn started_repair<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
) -> Repair<Started<WorkflowRunRef<In, T, E>>> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::WorkflowStart(answered) => {
            started_of(workflow_name, version, &answered.answer.item)
        }
        other => unexpected(CallName::Start, &other),
    })
}

pub(crate) fn task_rerun_of<In, T, E>(
    source: &TaskRunRef<In, T, E>,
    answer: horsies_core::operations::sends::task_send::TaskRerunAnswer,
) -> Sent<TaskRunRef<In, T, E>> {
    use horsies_core::operations::sends::task_send::TaskRerunAnswer;
    let (id, replayed) = match answer {
        TaskRerunAnswer::Enqueued {
            new_task_run_id, ..
        } => (new_task_run_id, false),
        TaskRerunAnswer::KeyReplayed {
            existing_task_run_id,
            ..
        } => (existing_task_run_id, true),
        TaskRerunAnswer::AlreadyApplied {
            new_task_run_id,
            replayed,
            ..
        } => (new_task_run_id, replayed),
        TaskRerunAnswer::Refused(refused) => crate::link::defect(
            "rerun".to_owned(),
            format!("task rerun returned a refused outcome inside an Ok answer: {refused:?}"),
        ),
    };
    Sent {
        run: TaskRunRef::of_parts(
            TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
            source.task_name().to_owned(),
            source.codec(),
        ),
        replayed,
    }
}

pub(crate) fn task_rerun_repair<In, T, E>(
    source: &TaskRunRef<In, T, E>,
) -> Repair<Sent<TaskRunRef<In, T, E>>> {
    let template = Sent {
        run: source.clone(),
        replayed: false,
    };
    Repair::with_template(template, |tmpl, answer| match answer {
        RepeatedAnswer::TaskRerun(ans) => task_rerun_of(&tmpl.run, ans),
        other => unexpected(CallName::Rerun, &other),
    })
}

pub(crate) fn workflow_rerun_of<In, T, E>(
    source: &WorkflowRunRef<In, T, E>,
    answer: &horsies_core::operations::sends::workflow_start::WorkflowRerunAnswer,
) -> Started<WorkflowRunRef<In, T, E>> {
    use horsies_core::operations::sends::workflow_start::WorkflowRerunAnswer;
    let (id, replayed) = match answer {
        WorkflowRerunAnswer::Started {
            workflow_run_id, ..
        } => (*workflow_run_id, false),
        WorkflowRerunAnswer::KeyReplayed {
            workflow_run_id, ..
        } => (*workflow_run_id, true),
        WorkflowRerunAnswer::AlreadyApplied {
            workflow_run_id,
            replayed,
        } => (*workflow_run_id, *replayed),
    };
    Started {
        run: WorkflowRunRef::of_parts(
            WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)),
            source.workflow_name().to_owned(),
            source.workflow_version(),
            source.codec(),
        ),
        replayed,
    }
}

pub(crate) fn workflow_rerun_repair<In, T, E>(
    source: &WorkflowRunRef<In, T, E>,
) -> Repair<Started<WorkflowRunRef<In, T, E>>> {
    let template = Started {
        run: source.clone(),
        replayed: false,
    };
    Repair::with_template(template, |tmpl, answer| match answer {
        RepeatedAnswer::WorkflowRerun(answered) => workflow_rerun_of(&tmpl.run, &answered.answer),
        other => unexpected(CallName::Rerun, &other),
    })
}

pub(crate) fn signal_repair<R: 'static>() -> Repair<crate::runs::SignalSent<R>> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::Signal(sent) => crate::convert::signal_sent_of(sent),
        other => unexpected(CallName::Signal, &other),
    })
}

pub(crate) fn signal_or_start_repair<In: Value, T: Value, E: HorsiesError, R: 'static>(
    workflow_name: &'static str,
    version: u16,
) -> Repair<crate::context::SignaledOrStarted<WorkflowRunRef<In, T, E>, crate::runs::SignalSent<R>>>
{
    Repair::new(move |answer| match answer {
        RepeatedAnswer::SignalOrStart(answered) => {
            crate::convert::signal_or_start_of(workflow_name, version, answered)
        }
        other => unexpected(CallName::SignalOrStart, &other),
    })
}

/// A command that answers `CommandApplied`.
pub(crate) fn applied(call: CallName) -> Repair<CommandApplied> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::CancelTaskRun(applied)
        | RepeatedAnswer::CancelWorkflowRun(applied)
        | RepeatedAnswer::PauseWorkflowRun(applied)
        | RepeatedAnswer::ResumeWorkflowRun(applied)
        | RepeatedAnswer::UnblockWorkflowRun(applied)
        | RepeatedAnswer::FailWorkflowRun(applied)
        | RepeatedAnswer::PauseQueue(applied)
        | RepeatedAnswer::ResumeQueue(applied)
        | RepeatedAnswer::ChangeSchedule(applied)
        | RepeatedAnswer::RemoveSchedule(applied)
        | RepeatedAnswer::PauseSchedule(applied)
        | RepeatedAnswer::ResumeSchedule(applied)
        | RepeatedAnswer::DrainWorker(applied) => crate::convert::command_applied_of(applied),
        other => unexpected(call, &other),
    })
}

pub(crate) fn end_request(call: CallName) -> Repair<EndRequestRecorded> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::RequestWorkflowEnd(recorded) => EndRequestRecorded {
            window_ends_at: recorded.window_ends_at,
            earlier_request_kept: recorded.earlier_request_kept,
        },
        other => unexpected(call, &other),
    })
}

pub(crate) fn version_move(call: CallName) -> Repair<VersionMoveRecorded> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::MoveWorkflowToVersion(recorded) => VersionMoveRecorded {
            version: recorded.version.get(),
        },
        other => unexpected(call, &other),
    })
}

pub(crate) fn max_open_changed(call: CallName) -> Repair<MaxOpenChanged> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::SetMaxOpen(changed) => MaxOpenChanged {
            max_open: changed.max_open.get(),
            holders_above: changed.holders_above,
        },
        other => unexpected(call, &other),
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// Parsing stored OutcomeUnknown text forms
// ---------------------------------------------------------------------------------------------------------------------

fn invalid_parse_text(error: &LostCallUnreadable) -> InvalidCall {
    let code = match error {
        LostCallUnreadable::TextForm(TextFormError::TooLarge { .. }) => {
            InvalidCallCode::TextSizeOutOfRange
        }
        LostCallUnreadable::TextForm(TextFormError::WrongKind { .. }) => {
            InvalidCallCode::TextOfAnotherKind
        }
        LostCallUnreadable::TextForm(TextFormError::NewerFormat { .. }) => {
            InvalidCallCode::TextFromNewerFormat
        }
        LostCallUnreadable::TextForm(TextFormError::Malformed { .. })
        | LostCallUnreadable::CommandRecord(_)
        | LostCallUnreadable::RequestNotBuilt { .. } => InvalidCallCode::TextFormMalformed,
    };
    wire::invalid_call(CallName::Parse, code, "text", error.to_string())
}

fn parse_repeat_text(text: &str) -> Result<Repeat, InvalidCall> {
    Repeat::of_text(text).map_err(|err| invalid_parse_text(&err))
}

fn new_runs_of(repeat: &Repeat) -> Vec<RunId> {
    repeat
        .new_runs()
        .into_iter()
        .map(crate::refusal_map::run_id_of)
        .collect()
}

fn parse_subject(call: CallName) -> RefusalSubject {
    RefusalSubject { call, target: None }
}

/// Parses any stored lost call text, leaving its repeat answer encoded as JSON.
pub(crate) fn parse_lost_call_encoded(
    text: &str,
) -> Result<OutcomeUnknown<EncodedValue>, InvalidCall> {
    let repeat = parse_repeat_text(text)?;
    let new_runs = new_runs_of(&repeat);
    let repair = Repair::new(|answer| {
        let mut out = WireOut::new();
        let meta = answer.write(&mut out);
        let json = serde_json::to_string(&meta).unwrap_or_default();
        let size_bytes = json.len() as u64;
        EncodedValue {
            text: json,
            size_bytes,
        }
    });
    Ok(OutcomeUnknown::<()>::of_lost_call(
        new_runs,
        parse_subject(CallName::Parse),
        "parsed lost call".to_owned(),
        text.to_owned(),
    )
    .repairable_by(Some(repair)))
}

/// Parses a stored lost task send text for `task_name`.
pub(crate) fn parse_lost_task_send<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
    text: &str,
) -> Result<OutcomeUnknown<Sent<TaskRunRef<In, T, E>>>, InvalidCall> {
    let repeat = parse_repeat_text(text)?;
    match repeat.call() {
        RepeatedCall::TaskSend(send) => {
            if send.task_name() != task_name {
                return Err(wire::invalid_call(
                    CallName::Parse,
                    InvalidCallCode::TextOfAnotherDefinition,
                    "text",
                    format!(
                        "lost call is for task `{}`, not `{task_name}`",
                        send.task_name()
                    ),
                ));
            }
        }
        _ => {
            return Err(wire::invalid_call(
                CallName::Parse,
                InvalidCallCode::TextOfAnotherKind,
                "text",
                "lost call text is not a single task send".to_owned(),
            ))
        }
    }
    let new_runs = new_runs_of(&repeat);
    Ok(OutcomeUnknown::<()>::of_lost_call(
        new_runs,
        parse_subject(CallName::Send),
        format!("parsed lost send of task `{task_name}`"),
        text.to_owned(),
    )
    .repairable_by(Some(sent_repair::<In, T, E>(task_name))))
}

/// Parses a stored lost workflow start text for `(workflow_name, version)`.
pub(crate) fn parse_lost_workflow_start<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<OutcomeUnknown<Started<WorkflowRunRef<In, T, E>>>, InvalidCall> {
    let repeat = parse_repeat_text(text)?;
    match repeat.call() {
        RepeatedCall::WorkflowStart(start) => {
            let version_matches = start
                .workflow_version()
                .is_none_or(|found| u16::try_from(found) == Ok(version));
            if start.workflow_name() != workflow_name || !version_matches {
                return Err(wire::invalid_call(
                    CallName::Parse,
                    InvalidCallCode::TextOfAnotherDefinition,
                    "text",
                    format!(
                        "lost call is for workflow `{}` version {:?}, not `{workflow_name}` version {version}",
                        start.workflow_name(),
                        start.workflow_version()
                    ),
                ));
            }
        }
        _ => {
            return Err(wire::invalid_call(
                CallName::Parse,
                InvalidCallCode::TextOfAnotherKind,
                "text",
                "lost call text is not a single workflow start".to_owned(),
            ))
        }
    }
    let new_runs = new_runs_of(&repeat);
    Ok(OutcomeUnknown::<()>::of_lost_call(
        new_runs,
        parse_subject(CallName::Start),
        format!("parsed lost start of workflow `{workflow_name}` version {version}"),
        text.to_owned(),
    )
    .repairable_by(Some(started_repair::<In, T, E>(workflow_name, version))))
}
