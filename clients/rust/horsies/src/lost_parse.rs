//! Reads the stored text of a lost write back into its `Maybe…` (`parse_lost_send`, `parse_lost_start`,
//! `parse_lost_call`). The text is the core's text of the lost call; the run ids come from the core's record of it.

use horsies_core::catalog::InvalidCallCode as CoreInvalidCallCode;
use horsies_core::definitions::WorkflowForm;
use horsies_core::operations::caller::RunDefinition;
use horsies_core::operations::repeat::{LostCallUnreadable, Repeat, RepeatedCall};
use horsies_core::text_forms::{LostCallKey, LostCallRuns, key_of_text, runs_of_text};

use crate::code_sets::{ParseInvalid, ParseLostInvalid};
use crate::definitions::{HorsiesError, Value};
use crate::outcomes::{
    EncodedTaskRunRef, LostCall, MaybeBatchSent, MaybeBatchStarted, MaybeKeyedBatchSent,
    MaybeKeyedBatchStarted, MaybeKeyedRerun, MaybeKeyedSent, MaybeKeyedSignaled, MaybeKeyedStarted,
    MaybeRerun, MaybeSent, MaybeSignaled, MaybeStarted,
};
use crate::reasons::RunId;
use crate::reasons::{
    CallName, CodeSet, InvalidCall, InvalidCallCode, LostReply, LostReplyRepair, ReasonSubject,
    RepairBySameCall,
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

/// The lost call of `text` and whether it had a key, in the code set `C` of its parse call.
fn read<C>(text: &str) -> Result<(Repeat, LostCallKey), InvalidCall<C>>
where
    C: CodeSet + TryFrom<InvalidCallCode>,
{
    let repeat = Repeat::of_text(text).map_err(|error| unreadable(&error))?;
    let key = key_of_text(text).map_err(|error| {
        crate::link::refused_parse(error.invalid_call_code(), error.to_string())
    })?;
    Ok((repeat, key))
}

/// The lost call of `text`, which a typed parse call reads only when its key is `wanted`.
fn read_of(text: &str, wanted: LostCallKey) -> Result<Repeat, InvalidCall<ParseLostInvalid>> {
    let (repeat, key) = read::<ParseLostInvalid>(text)?;
    match (key, wanted) {
        (LostCallKey::Keyed, LostCallKey::Keyed) | (LostCallKey::Unkeyed, LostCallKey::Unkeyed) => {
            Ok(repeat)
        }
        (LostCallKey::Keyed, LostCallKey::Unkeyed) => Err(invalid(
            ParseLostInvalid::TextOfAnotherKind,
            "the text is of a call with a key: a `parse_lost_keyed_…` call reads it".to_owned(),
        )),
        (LostCallKey::Unkeyed, LostCallKey::Keyed) => Err(invalid(
            ParseLostInvalid::TextOfAnotherKind,
            "the text is of a call with no key: a `parse_lost_…` call reads it".to_owned(),
        )),
    }
}

fn new_runs(repeat: &Repeat) -> Vec<RunId> {
    repeat
        .new_runs()
        .into_iter()
        .map(crate::refusal_map::run_id_of)
        .collect()
}

fn lost_reply<K: LostReplyRepair>(call: CallName, detail: String, text: &str) -> LostReply<K> {
    LostReply::new(ReasonSubject { call, target: None }, detail, K::RETRY)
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

/// Reads the text of a lost send of the task `task_name` with no key.
pub(crate) fn parse_lost_task_send<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
    text: &str,
) -> Result<MaybeSent<TaskRunRef<In, T, E>>, InvalidCall<ParseLostInvalid>> {
    Ok(MaybeSent {
        run: lost_task_run(task_name, text, LostCallKey::Unkeyed)?,
        reason: lost_reply(CallName::Send, lost_send_detail(task_name), text),
    })
}

/// Reads the text of a lost send of the task `task_name` with a key.
pub(crate) fn parse_lost_keyed_task_send<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
    text: &str,
) -> Result<MaybeKeyedSent<TaskRunRef<In, T, E>>, InvalidCall<ParseLostInvalid>> {
    Ok(MaybeKeyedSent {
        run: lost_task_run(task_name, text, LostCallKey::Keyed)?,
        reason: lost_reply(CallName::Send, lost_send_detail(task_name), text),
    })
}

fn lost_send_detail(task_name: &str) -> String {
    format!("parsed lost send of task `{task_name}`")
}

/// The run of the lost send of the task `task_name` that `text` holds.
fn lost_task_run<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
    text: &str,
    key: LostCallKey,
) -> Result<TaskRunRef<In, T, E>, InvalidCall<ParseLostInvalid>> {
    let repeat = read_of(text, key)?;
    match repeat.call() {
        RepeatedCall::TaskSend(send) if send.task_name() == task_name => Ok(TaskRunRef::of_parts(
            first_task_run(&repeat),
            task_name.to_owned(),
        )),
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

/// The run of the lost start of the workflow `workflow_name` at `version` in `form` that `text` holds.
fn lost_workflow_run(
    workflow_name: &'static str,
    version: u16,
    form: WorkflowForm,
    text: &str,
    key: LostCallKey,
) -> Result<WorkflowRunId, InvalidCall<ParseLostInvalid>> {
    let repeat = read_of(text, key)?;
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
            Ok(first_workflow_run(&repeat))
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

fn lost_start_detail(workflow_name: &str, version: u16) -> String {
    format!("parsed lost start of workflow `{workflow_name}` version {version}")
}

/// Reads the text of a lost durable-function start with no key.
pub(crate) fn parse_lost_durable_start<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<MaybeStarted<DurableRunRef<In, T, E>>, InvalidCall<ParseLostInvalid>> {
    let id = lost_workflow_run(
        workflow_name,
        version,
        WorkflowForm::DurableFunction,
        text,
        LostCallKey::Unkeyed,
    )?;
    Ok(MaybeStarted {
        run: DurableRunRef::of_parts(id, workflow_name.to_owned(), version),
        reason: lost_reply(
            CallName::Start,
            lost_start_detail(workflow_name, version),
            text,
        ),
    })
}

/// Reads the text of a lost durable-function start with a key.
pub(crate) fn parse_lost_keyed_durable_start<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<MaybeKeyedStarted<DurableRunRef<In, T, E>>, InvalidCall<ParseLostInvalid>> {
    let id = lost_workflow_run(
        workflow_name,
        version,
        WorkflowForm::DurableFunction,
        text,
        LostCallKey::Keyed,
    )?;
    Ok(MaybeKeyedStarted {
        run: DurableRunRef::of_parts(id, workflow_name.to_owned(), version),
        reason: lost_reply(
            CallName::Start,
            lost_start_detail(workflow_name, version),
            text,
        ),
    })
}

/// Reads the text of a lost graph start with no key.
pub(crate) fn parse_lost_graph_start<In: Value, T: Value>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<MaybeStarted<GraphRunRef<In, T>>, InvalidCall<ParseLostInvalid>> {
    let id = lost_workflow_run(
        workflow_name,
        version,
        WorkflowForm::Graph,
        text,
        LostCallKey::Unkeyed,
    )?;
    Ok(MaybeStarted {
        run: GraphRunRef::of_parts(id, workflow_name.to_owned(), version),
        reason: lost_reply(
            CallName::Start,
            lost_start_detail(workflow_name, version),
            text,
        ),
    })
}

/// Reads the text of a lost graph start with a key.
pub(crate) fn parse_lost_keyed_graph_start<In: Value, T: Value>(
    workflow_name: &'static str,
    version: u16,
    text: &str,
) -> Result<MaybeKeyedStarted<GraphRunRef<In, T>>, InvalidCall<ParseLostInvalid>> {
    let id = lost_workflow_run(
        workflow_name,
        version,
        WorkflowForm::Graph,
        text,
        LostCallKey::Keyed,
    )?;
    Ok(MaybeKeyedStarted {
        run: GraphRunRef::of_parts(id, workflow_name.to_owned(), version),
        reason: lost_reply(
            CallName::Start,
            lost_start_detail(workflow_name, version),
            text,
        ),
    })
}

/// Reads the text of any lost call that `repeat` takes, with its values encoded.
pub(crate) fn parse_lost_encoded(text: &str) -> Result<LostCall, InvalidCall<ParseInvalid>> {
    let (repeat, key) = read::<ParseInvalid>(text)?;
    let call = lost_call_of(&repeat, text)?;
    Ok(match key {
        LostCallKey::Unkeyed => call,
        LostCallKey::Keyed => with_key(
            call,
            lost_reply(CallName::Parse, PARSED_LOST_CALL.to_owned(), text),
        ),
    })
}

const PARSED_LOST_CALL: &str = "parsed lost call";

/// The variant of `call` for a call with a key, with the lost reply `reason`.
fn with_key(call: LostCall, reason: LostReply<RepairBySameCall>) -> LostCall {
    match call {
        LostCall::Send(MaybeSent { run, .. }) => {
            LostCall::KeyedSend(MaybeKeyedSent { run, reason })
        }
        LostCall::SendBatch(MaybeBatchSent { runs, .. }) => {
            LostCall::KeyedSendBatch(MaybeKeyedBatchSent { runs, reason })
        }
        LostCall::StartDurable(MaybeStarted { run, .. }) => {
            LostCall::KeyedStartDurable(MaybeKeyedStarted { run, reason })
        }
        LostCall::StartGraph(MaybeStarted { run, .. }) => {
            LostCall::KeyedStartGraph(MaybeKeyedStarted { run, reason })
        }
        LostCall::StartBatchDurable(MaybeBatchStarted { runs, .. }) => {
            LostCall::KeyedStartBatchDurable(MaybeKeyedBatchStarted { runs, reason })
        }
        LostCall::StartBatchGraph(MaybeBatchStarted { runs, .. }) => {
            LostCall::KeyedStartBatchGraph(MaybeKeyedBatchStarted { runs, reason })
        }
        LostCall::Signal(MaybeSignaled { run, reply, .. }) => {
            LostCall::KeyedSignal(MaybeKeyedSignaled { run, reason, reply })
        }
        LostCall::RerunTask(MaybeRerun { run, .. }) => {
            LostCall::KeyedRerunTask(MaybeKeyedRerun { run, reason })
        }
        LostCall::RerunDurable(MaybeRerun { run, .. }) => {
            LostCall::KeyedRerunDurable(MaybeKeyedRerun { run, reason })
        }
        LostCall::RerunGraph(MaybeRerun { run, .. }) => {
            LostCall::KeyedRerunGraph(MaybeKeyedRerun { run, reason })
        }
        keyed @ (LostCall::KeyedSend(_)
        | LostCall::KeyedSendBatch(_)
        | LostCall::KeyedStartDurable(_)
        | LostCall::KeyedStartGraph(_)
        | LostCall::KeyedStartBatchDurable(_)
        | LostCall::KeyedStartBatchGraph(_)
        | LostCall::KeyedSignal(_)
        | LostCall::KeyedRerunTask(_)
        | LostCall::KeyedRerunDurable(_)
        | LostCall::KeyedRerunGraph(_)) => keyed,
    }
}

/// The lost call `repeat` of `text` as a call with no key.
fn lost_call_of(repeat: &Repeat, text: &str) -> Result<LostCall, InvalidCall<ParseInvalid>> {
    let found = runs_of_text(text).map_err(|error| InvalidCall {
        code: ParseInvalid::TextFormMalformed,
        field: "text".to_owned(),
        subject: ReasonSubject {
            call: CallName::Parse,
            target: None,
        },
        detail: error.to_string(),
    })?;
    let reason = || lost_reply(CallName::Parse, PARSED_LOST_CALL.to_owned(), text);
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
        // The same call again repairs a lost `signal_or_start`, so it is no variant of `LostCall`.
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
