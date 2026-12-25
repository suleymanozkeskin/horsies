//! Reads the stored text of a lost write back into its `Maybe…` (`parse_lost_send`, `parse_lost_start`,
//! `parse_lost_call`). The text is the core's text of the lost call; the run ids come from the core's record of it.

use horsies_core::catalog::InvalidCallCode as CoreInvalidCallCode;
use horsies_core::definitions::WorkflowForm;
use horsies_core::operations::caller::RunDefinition;
use horsies_core::operations::repeat::{LostCallUnreadable, Repeat, RepeatedCall};
use horsies_core::text_forms::{LostCallRuns, runs_of_text};

use crate::code_sets::{ParseInvalid, ParseLostInvalid};
use crate::definitions::{HorsiesError, Value};
use crate::outcomes::{
    EncodedTaskRunRef, LostCall, MaybeBatchSent, MaybeBatchStarted, MaybeRerun, MaybeSent,
    MaybeSignaled, MaybeSignaledOrStarted, MaybeStarted,
};
use crate::reasons::RunId;
use crate::reasons::{
    CallName, CodeSet, InvalidCall, InvalidCallCode, LostReply, ReasonSubject, RetryCondition,
};
use crate::runs::{DurableRunRef, GraphRunRef, TaskRunId, TaskRunRef, WorkflowRunId};

/// The `InvalidCall` of a text that is no lost call that `repeat` can run, in the code set `C` of its parse call.
fn unreadable<C>(error: &LostCallUnreadable) -> InvalidCall<C>
where
    C: CodeSet + TryFrom<InvalidCallCode>,
{
    let code = match error {
        LostCallUnreadable::TextForm(refused) => refused.invalid_call_code(),
        LostCallUnreadable::CommandRecord(_) | LostCallUnreadable::RequestNotBuilt { .. } => {
            CoreInvalidCallCode::TextFormMalformed
        }
    };
    crate::link::refused_parse(code, error.to_string())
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
    Repeat::of_text(text).map_err(|error| unreadable(&error))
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
        Some(RunId::Workflow(_)) | None => crate::link::defect(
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
        Some(RunId::Task(_)) | None => crate::link::defect(
            "parse_lost_start".to_owned(),
            "the lost start names no workflow run".to_owned(),
        ),
    }
}

/// What the workflow runs of a lost call are runs of, as the core records it in the text.
struct RecordedWorkflow {
    name: String,
    version: u16,
    form: WorkflowForm,
}

fn recorded_workflow(text: &str) -> Result<RecordedWorkflow, InvalidCall<ParseLostInvalid>> {
    let malformed = |detail: String| invalid(ParseLostInvalid::TextFormMalformed, detail);
    match runs_of_text(text).map_err(|error| malformed(error.to_string()))? {
        LostCallRuns::Workflow {
            definition:
                RunDefinition::Workflow {
                    workflow_name,
                    version,
                    form,
                },
            ..
        } => Ok(RecordedWorkflow {
            name: workflow_name,
            version: u16::try_from(version)
                .map_err(|_| malformed(format!("the lost call records the version {version}")))?,
            form,
        }),
        other @ (LostCallRuns::Task { .. }
        | LostCallRuns::Workflow {
            definition:
                RunDefinition::Task { .. }
                | RunDefinition::SignalTarget
                | RunDefinition::TaskById
                | RunDefinition::WorkflowById { .. },
            ..
        }) => Err(malformed(format!(
            "the lost call records no workflow definition: {other:?}"
        ))),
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
        RepeatedCall::TaskSendBatch(_)
        | RepeatedCall::WorkflowStart(_)
        | RepeatedCall::WorkflowStartBatch(_)
        | RepeatedCall::Signal(_)
        | RepeatedCall::SignalOrStart(_)
        | RepeatedCall::TaskRerun(_)
        | RepeatedCall::WorkflowRerun(_)
        | RepeatedCall::CancelTaskRun(_)
        | RepeatedCall::CancelWorkflowRun(_)
        | RepeatedCall::PauseWorkflowRun(_)
        | RepeatedCall::ResumeWorkflowRun(_)
        | RepeatedCall::UnblockWorkflowRun(_)
        | RepeatedCall::FailWorkflowRun(_)
        | RepeatedCall::RequestWorkflowEnd(_)
        | RepeatedCall::MoveWorkflowToVersion(_)
        | RepeatedCall::CreateSchedule(_)
        | RepeatedCall::ChangeSchedule(_)
        | RepeatedCall::RemoveSchedule(_)
        | RepeatedCall::PauseSchedule(_)
        | RepeatedCall::ResumeSchedule(_)
        | RepeatedCall::FireSchedule(_)
        | RepeatedCall::PauseQueue(_)
        | RepeatedCall::ResumeQueue(_)
        | RepeatedCall::SetMaxOpen(_)
        | RepeatedCall::DrainWorker(_)
        | RepeatedCall::CommandWithoutRequest { .. } => Err(invalid(
            ParseLostInvalid::TextOfAnotherKind,
            "lost call text is not a single task send".to_owned(),
        )),
    }
}

/// Reads the text of a lost start of the workflow `workflow_name` at `version`; `run_of` makes the ref of its form.
pub(crate) fn parse_lost_workflow_start<R>(
    workflow_name: &'static str,
    version: u16,
    form: WorkflowForm,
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
            let recorded = recorded_workflow(text)?;
            if recorded.form != form {
                return Err(invalid(
                    ParseLostInvalid::TextOfAnotherDefinition,
                    format!(
                        "lost call is for the {:?} form of workflow `{workflow_name}`, not the {form:?} form",
                        recorded.form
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
        RepeatedCall::TaskSend(_)
        | RepeatedCall::TaskSendBatch(_)
        | RepeatedCall::WorkflowStartBatch(_)
        | RepeatedCall::Signal(_)
        | RepeatedCall::SignalOrStart(_)
        | RepeatedCall::TaskRerun(_)
        | RepeatedCall::WorkflowRerun(_)
        | RepeatedCall::CancelTaskRun(_)
        | RepeatedCall::CancelWorkflowRun(_)
        | RepeatedCall::PauseWorkflowRun(_)
        | RepeatedCall::ResumeWorkflowRun(_)
        | RepeatedCall::UnblockWorkflowRun(_)
        | RepeatedCall::FailWorkflowRun(_)
        | RepeatedCall::RequestWorkflowEnd(_)
        | RepeatedCall::MoveWorkflowToVersion(_)
        | RepeatedCall::CreateSchedule(_)
        | RepeatedCall::ChangeSchedule(_)
        | RepeatedCall::RemoveSchedule(_)
        | RepeatedCall::PauseSchedule(_)
        | RepeatedCall::ResumeSchedule(_)
        | RepeatedCall::FireSchedule(_)
        | RepeatedCall::PauseQueue(_)
        | RepeatedCall::ResumeQueue(_)
        | RepeatedCall::SetMaxOpen(_)
        | RepeatedCall::DrainWorker(_)
        | RepeatedCall::CommandWithoutRequest { .. } => Err(invalid(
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
    parse_lost_workflow_start(
        workflow_name,
        version,
        WorkflowForm::DurableFunction,
        text,
        |id| DurableRunRef::of_parts(id, workflow_name.to_owned(), version),
    )
}

/// Reads the text of a lost graph start.
pub(crate) fn parse_lost_graph_start<In: Value, T: Value>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<MaybeStarted<GraphRunRef<In, T>>, InvalidCall<ParseLostInvalid>> {
    parse_lost_workflow_start(workflow_name, version, WorkflowForm::Graph, text, |id| {
        GraphRunRef::of_parts(id, workflow_name.to_owned(), version)
    })
}

/// Reads the text of any lost call that `repeat` takes, with its values encoded.
pub(crate) fn parse_lost_encoded(text: &str) -> Result<LostCall, InvalidCall<ParseInvalid>> {
    let repeat = Repeat::of_text(text).map_err(|error| unreadable::<ParseInvalid>(&error))?;
    let found = runs_of_text(text).map_err(|error| InvalidCall {
        code: ParseInvalid::TextFormMalformed,
        field: "text".to_owned(),
        subject: ReasonSubject {
            call: CallName::Parse,
            target: None,
        },
        detail: error.to_string(),
    })?;
    let reason = || lost_reply(CallName::Parse, "parsed lost call".to_owned(), text);
    match (repeat.call(), found) {
        (RepeatedCall::TaskSend(_), LostCallRuns::Task { runs, task_name }) => {
            Ok(LostCall::Send(MaybeSent {
                run: EncodedTaskRunRef::of_parts(first_of(runs), task_name),
                reason: reason(),
            }))
        }
        (RepeatedCall::TaskSendBatch(_), LostCallRuns::Task { runs, task_name }) => {
            Ok(LostCall::SendBatch(MaybeBatchSent {
                runs: runs
                    .into_iter()
                    .map(|id| EncodedTaskRunRef::of_parts(task_run_of(id), task_name.clone()))
                    .collect(),
                reason: reason(),
            }))
        }
        (RepeatedCall::TaskRerun(_), LostCallRuns::Task { runs, task_name }) => {
            Ok(LostCall::RerunTask(MaybeRerun {
                run: EncodedTaskRunRef::of_parts(first_of(runs), task_name),
                reason: reason(),
            }))
        }
        (RepeatedCall::Signal(_), LostCallRuns::Workflow { runs, .. }) => {
            Ok(LostCall::Signal(MaybeSignaled {
                run: workflow_run_of(first_workflow_of(runs)),
                reason: reason(),
                reply: std::marker::PhantomData,
            }))
        }
        (
            RepeatedCall::WorkflowStart(_),
            LostCallRuns::Workflow {
                runs,
                definition:
                    RunDefinition::Workflow {
                        workflow_name,
                        version,
                        form,
                    },
            },
        ) => {
            let run = workflow_ref(first_workflow_of(runs), workflow_name, version, form)?;
            Ok(match run {
                WorkflowRef::Durable(run) => LostCall::StartDurable(MaybeStarted {
                    run,
                    reason: reason(),
                }),
                WorkflowRef::Graph(run) => LostCall::StartGraph(MaybeStarted {
                    run,
                    reason: reason(),
                }),
            })
        }
        (
            RepeatedCall::WorkflowStartBatch(_),
            LostCallRuns::Workflow {
                runs,
                definition:
                    RunDefinition::Workflow {
                        workflow_name,
                        version,
                        form,
                    },
            },
        ) => {
            let mut durable = Vec::new();
            let mut graph = Vec::new();
            for id in runs {
                match workflow_ref(id, workflow_name.clone(), version, form)? {
                    WorkflowRef::Durable(run) => durable.push(run),
                    WorkflowRef::Graph(run) => graph.push(run),
                }
            }
            Ok(match form {
                WorkflowForm::DurableFunction => LostCall::StartBatchDurable(MaybeBatchStarted {
                    runs: durable,
                    reason: reason(),
                }),
                WorkflowForm::Graph => LostCall::StartBatchGraph(MaybeBatchStarted {
                    runs: graph,
                    reason: reason(),
                }),
            })
        }
        (
            RepeatedCall::WorkflowRerun(_),
            LostCallRuns::Workflow {
                runs,
                definition:
                    RunDefinition::Workflow {
                        workflow_name,
                        version,
                        form,
                    },
            },
        ) => {
            let run = workflow_ref(first_workflow_of(runs), workflow_name, version, form)?;
            Ok(match run {
                WorkflowRef::Durable(run) => LostCall::RerunDurable(MaybeRerun {
                    run,
                    reason: reason(),
                }),
                WorkflowRef::Graph(run) => LostCall::RerunGraph(MaybeRerun {
                    run,
                    reason: reason(),
                }),
            })
        }
        (
            RepeatedCall::SignalOrStart(_),
            LostCallRuns::Workflow {
                runs,
                definition:
                    RunDefinition::Workflow {
                        workflow_name,
                        version,
                        form,
                    },
            },
        ) => {
            let run = workflow_ref(first_workflow_of(runs), workflow_name, version, form)?;
            Ok(match run {
                WorkflowRef::Durable(run) => {
                    LostCall::SignalOrStartDurable(MaybeSignaledOrStarted {
                        run,
                        reason: reason(),
                        reply: std::marker::PhantomData,
                    })
                }
                WorkflowRef::Graph(run) => LostCall::SignalOrStartGraph(MaybeSignaledOrStarted {
                    run,
                    reason: reason(),
                    reply: std::marker::PhantomData,
                }),
            })
        }
        (
            other @ (RepeatedCall::TaskSend(_)
            | RepeatedCall::TaskSendBatch(_)
            | RepeatedCall::WorkflowStart(_)
            | RepeatedCall::WorkflowStartBatch(_)
            | RepeatedCall::Signal(_)
            | RepeatedCall::SignalOrStart(_)
            | RepeatedCall::TaskRerun(_)
            | RepeatedCall::WorkflowRerun(_)
            | RepeatedCall::CancelTaskRun(_)
            | RepeatedCall::CancelWorkflowRun(_)
            | RepeatedCall::PauseWorkflowRun(_)
            | RepeatedCall::ResumeWorkflowRun(_)
            | RepeatedCall::UnblockWorkflowRun(_)
            | RepeatedCall::FailWorkflowRun(_)
            | RepeatedCall::RequestWorkflowEnd(_)
            | RepeatedCall::MoveWorkflowToVersion(_)
            | RepeatedCall::CreateSchedule(_)
            | RepeatedCall::ChangeSchedule(_)
            | RepeatedCall::RemoveSchedule(_)
            | RepeatedCall::PauseSchedule(_)
            | RepeatedCall::ResumeSchedule(_)
            | RepeatedCall::FireSchedule(_)
            | RepeatedCall::PauseQueue(_)
            | RepeatedCall::ResumeQueue(_)
            | RepeatedCall::SetMaxOpen(_)
            | RepeatedCall::DrainWorker(_)
            | RepeatedCall::CommandWithoutRequest { .. }),
            LostCallRuns::Task { .. } | LostCallRuns::Workflow { .. },
        ) => Err(InvalidCall {
            code: ParseInvalid::TextOfAnotherKind,
            field: "text".to_owned(),
            subject: ReasonSubject {
                call: CallName::Parse,
                target: None,
            },
            detail: format!("this lost call is not one that `repeat` takes: {other:?}"),
        }),
    }
}

enum WorkflowRef {
    Durable(crate::outcomes::EncodedDurableRunRef),
    Graph(crate::outcomes::EncodedGraphRunRef),
}

fn first_of(runs: Vec<horsies_core::refusal::TaskRunId>) -> TaskRunId {
    match runs.into_iter().next() {
        Some(id) => task_run_of(id),
        None => crate::link::defect(
            "parse_lost_call".to_owned(),
            "the lost call names no run".to_owned(),
        ),
    }
}

fn first_workflow_of(
    runs: Vec<horsies_core::refusal::WorkflowRunId>,
) -> horsies_core::refusal::WorkflowRunId {
    match runs.into_iter().next() {
        Some(id) => id,
        None => crate::link::defect(
            "parse_lost_call".to_owned(),
            "the lost call names no run".to_owned(),
        ),
    }
}

fn task_run_of(id: horsies_core::refusal::TaskRunId) -> TaskRunId {
    TaskRunId::of_core(id)
}

fn workflow_run_of(id: horsies_core::refusal::WorkflowRunId) -> WorkflowRunId {
    WorkflowRunId::of_core(id)
}

fn workflow_ref(
    id: horsies_core::refusal::WorkflowRunId,
    workflow_name: String,
    version: i16,
    form: WorkflowForm,
) -> Result<WorkflowRef, InvalidCall<ParseInvalid>> {
    let version = u16::try_from(version).map_err(|_| InvalidCall {
        code: ParseInvalid::TextFormMalformed,
        field: "text".to_owned(),
        subject: ReasonSubject {
            call: CallName::Parse,
            target: None,
        },
        detail: format!("the lost call records the version {version}"),
    })?;
    let run = workflow_run_of(id);
    Ok(match form {
        WorkflowForm::DurableFunction => {
            WorkflowRef::Durable(DurableRunRef::of_parts(run, workflow_name, version))
        }
        WorkflowForm::Graph => {
            WorkflowRef::Graph(GraphRunRef::of_parts(run, workflow_name, version))
        }
    })
}
