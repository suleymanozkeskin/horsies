//! Reads the stored text of a lost write back into its `Maybe…` (`parse_lost_send`, `parse_lost_start`,
//! `parse_lost_call`). The text is the core's text of the lost call; the run ids come from the core's record of it.

use horsies_core::operations::repeat::{LostCallUnreadable, Repeat, RepeatedCall};
use horsies_core::text_forms::TextFormError;

use crate::code_sets::{ParseInvalid, ParseLostInvalid};
use crate::definitions::{HorsiesError, Value};
use crate::outcomes::{
    EncodedTaskRunRef, LostCall, MaybeBatchSent, MaybeRerun, MaybeSent, MaybeSignaled, MaybeStarted,
};
use crate::reasons::RunId;
use crate::reasons::{CallName, InvalidCall, LostReply, ReasonSubject, RetryCondition};
use crate::runs::{DurableRunRef, EncodedValue, GraphRunRef, TaskRunId, TaskRunRef, WorkflowRunId};

fn code_of(error: &LostCallUnreadable) -> ParseLostInvalid {
    match error {
        // The code set of the parse calls has no size code: a text above the bound is not a text of ours.
        LostCallUnreadable::TextForm(TextFormError::TooLarge { .. })
        | LostCallUnreadable::TextForm(TextFormError::Malformed { .. })
        | LostCallUnreadable::CommandRecord(_)
        | LostCallUnreadable::RequestNotBuilt { .. } => ParseLostInvalid::TextFormMalformed,
        LostCallUnreadable::TextForm(TextFormError::WrongKind { .. }) => {
            ParseLostInvalid::TextOfAnotherKind
        }
        LostCallUnreadable::TextForm(TextFormError::NewerFormat { .. }) => {
            ParseLostInvalid::TextFromNewerFormat
        }
    }
}

fn invalid(code: ParseLostInvalid, detail: String) -> InvalidCall<ParseLostInvalid> {
    InvalidCall {
        code,
        field: "text".to_owned(),
        subject: ReasonSubject {
            call: CallName::Parse,
            target: None,
        },
        detail,
    }
}

fn read(text: &str) -> Result<Repeat, InvalidCall<ParseLostInvalid>> {
    Repeat::of_text(text).map_err(|error| invalid(code_of(&error), error.to_string()))
}

fn new_runs(repeat: &Repeat) -> Vec<RunId> {
    repeat
        .new_runs()
        .into_iter()
        .map(crate::refusal_map::run_id_of)
        .collect()
}

fn lost_reply(call: CallName, detail: String, text: &str) -> LostReply {
    LostReply::new(
        ReasonSubject { call, target: None },
        detail,
        RetryCondition::OnlyAsRepeat,
    )
    .with_lost_text(text.to_owned())
}

fn first_task_run(repeat: &Repeat) -> TaskRunId {
    match new_runs(repeat).into_iter().next() {
        Some(RunId::Task(id)) => id,
        _ => crate::link::defect(
            "parse_lost_send".to_owned(),
            "the lost send names no task run".to_owned(),
        ),
    }
}

fn task_runs(repeat: &Repeat) -> Vec<TaskRunId> {
    new_runs(repeat)
        .into_iter()
        .map(|run| match run {
            RunId::Task(id) => id,
            RunId::Workflow(id) => crate::link::defect(
                "parse_lost_call".to_owned(),
                format!("the lost task call names the workflow run {id}"),
            ),
        })
        .collect()
}

fn first_workflow_run(repeat: &Repeat) -> WorkflowRunId {
    match new_runs(repeat).into_iter().next() {
        Some(RunId::Workflow(id)) => id,
        _ => crate::link::defect(
            "parse_lost_start".to_owned(),
            "the lost start names no workflow run".to_owned(),
        ),
    }
}

/// Reads the text of a lost send of the task `task_name`.
pub(crate) fn parse_lost_task_send<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
    text: &str,
) -> Result<MaybeSent<TaskRunRef<In, T, E>>, InvalidCall<ParseLostInvalid>> {
    let repeat = read(text)?;
    match repeat.call() {
        RepeatedCall::TaskSend(send) if send.task_name() == task_name => Ok(MaybeSent {
            run: TaskRunRef::of_parts(first_task_run(&repeat), task_name.to_owned()),
            reason: lost_reply(
                CallName::Send,
                format!("parsed lost send of task `{task_name}`"),
                text,
            ),
        }),
        RepeatedCall::TaskSend(send) => Err(invalid(
            ParseLostInvalid::TextOfAnotherDefinition,
            format!(
                "lost call is for task `{}`, not `{task_name}`",
                send.task_name()
            ),
        )),
        _ => Err(invalid(
            ParseLostInvalid::TextOfAnotherKind,
            "lost call text is not a single task send".to_owned(),
        )),
    }
}

/// Reads the text of a lost start of the workflow `workflow_name` at `version`; `run_of` makes the ref of its form.
pub(crate) fn parse_lost_workflow_start<R>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
    run_of: impl FnOnce(WorkflowRunId) -> R,
) -> Result<MaybeStarted<R>, InvalidCall<ParseLostInvalid>> {
    let repeat = read(text)?;
    match repeat.call() {
        RepeatedCall::WorkflowStart(start) => {
            let version_matches = start
                .workflow_version()
                .is_none_or(|found| u16::try_from(found) == Ok(version));
            if start.workflow_name() != workflow_name || !version_matches {
                return Err(invalid(
                    ParseLostInvalid::TextOfAnotherDefinition,
                    format!(
                        "lost call is for workflow `{}` version {:?}, not `{workflow_name}` version {version}",
                        start.workflow_name(),
                        start.workflow_version()
                    ),
                ));
            }
            Ok(MaybeStarted {
                run: run_of(first_workflow_run(&repeat)),
                reason: lost_reply(
                    CallName::Start,
                    format!("parsed lost start of workflow `{workflow_name}` version {version}"),
                    text,
                ),
            })
        }
        _ => Err(invalid(
            ParseLostInvalid::TextOfAnotherKind,
            "lost call text is not a single workflow start".to_owned(),
        )),
    }
}

/// Reads the text of a lost durable-function start.
pub(crate) fn parse_lost_durable_start<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<MaybeStarted<DurableRunRef<In, T, E>>, InvalidCall<ParseLostInvalid>> {
    parse_lost_workflow_start(workflow_name, version, text, |id| {
        DurableRunRef::of_parts(id, workflow_name.to_owned(), version)
    })
}

/// Reads the text of a lost graph start.
pub(crate) fn parse_lost_graph_start<In: Value, T: Value>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<MaybeStarted<GraphRunRef<In, T>>, InvalidCall<ParseLostInvalid>> {
    parse_lost_workflow_start(workflow_name, version, text, |id| {
        GraphRunRef::of_parts(id, workflow_name.to_owned(), version)
    })
}

/// Reads the text of any lost call that `repeat` takes, with its values encoded.
pub(crate) fn parse_lost_encoded(text: &str) -> Result<LostCall, InvalidCall<ParseInvalid>> {
    let repeat = Repeat::of_text(text).map_err(|error| {
        let code = match code_of(&error) {
            ParseLostInvalid::TextFormMalformed => ParseInvalid::TextFormMalformed,
            ParseLostInvalid::TextOfAnotherKind => ParseInvalid::TextOfAnotherKind,
            ParseLostInvalid::TextFromNewerFormat => ParseInvalid::TextFromNewerFormat,
            ParseLostInvalid::TextOfAnotherDefinition => crate::link::defect(
                "parse_lost_call".to_owned(),
                "an unreadable text has no definition".to_owned(),
            ),
        };
        InvalidCall {
            code,
            field: "text".to_owned(),
            subject: ReasonSubject {
                call: CallName::Parse,
                target: None,
            },
            detail: error.to_string(),
        }
    })?;
    match repeat.call() {
        RepeatedCall::TaskSend(send) => Ok(LostCall::Send(MaybeSent {
            run: TaskRunRef::<EncodedValue, EncodedValue, crate::runs::EncodedError>::of_parts(
                first_task_run(&repeat),
                send.task_name().to_owned(),
            ),
            reason: lost_reply(CallName::Parse, "parsed lost call".to_owned(), text),
        })),
        RepeatedCall::TaskSendBatch(_) => Ok(LostCall::SendBatch(MaybeBatchSent {
            runs: task_runs(&repeat)
                .into_iter()
                .map(|id| EncodedTaskRunRef::of_parts(id, String::new()))
                .collect(),
            reason: lost_reply(CallName::Parse, "parsed lost call".to_owned(), text),
        })),
        RepeatedCall::TaskRerun(_) => Ok(LostCall::RerunTask(MaybeRerun {
            run: EncodedTaskRunRef::of_parts(first_task_run(&repeat), String::new()),
            reason: lost_reply(CallName::Parse, "parsed lost call".to_owned(), text),
        })),
        RepeatedCall::Signal(_) => Ok(LostCall::Signal(MaybeSignaled {
            run: first_workflow_run(&repeat),
            reason: lost_reply(CallName::Parse, "parsed lost call".to_owned(), text),
            reply: std::marker::PhantomData,
        })),
        // WAITS FOR CORE (the form of a lost workflow call): the text of a lost workflow start, start batch or rerun
        // names the workflow and its version but not whether it is a durable function or a graph, so the variant of
        // `LostCall` (`StartDurable` or `StartGraph`, ...) cannot be chosen from it. The typed `parse_lost_start` of
        // the definition names the form. A lost `signal_or_start` is no variant of `LostCall`.
        other => crate::link::defect(
            "parse_lost_call".to_owned(),
            format!(
                "the text of this lost call names no form of its workflow (waits for the core): {other:?}"
            ),
        ),
    }
}
