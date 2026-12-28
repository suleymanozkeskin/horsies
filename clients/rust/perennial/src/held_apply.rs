//! The answer of the apply of a held call: the flat outcome of its own verb.
//!
//! `held_answer` gives the applied outcome of the core (`AppliedCommandOutcome`) or the refusal that the apply stored.
//! Each verb reads only the applied outcomes of its own verb: another outcome is a defect of the core. A refusal is a
//! `Not…` fact of the verb, a key conflict of a keyed verb, or the Maybe `OutcomeUnknowable` (the record that could
//! tell was swept). The runs of an answer are the runs that the held call pre-assigned; each is made as the ref of
//! the call: of the definition of the template (the first run of the call), or, for a call read back by
//! `text.parse::<AnyHeldCall>()`, of the definition that the run itself has.

use std::future::Future;
use std::pin::Pin;

use perennial_core::definitions::WorkflowForm;
use perennial_core::operations::caller::{DeferredCallRecord, RunDefinition};
use perennial_core::operations::sends::keyed::AppliedCommandOutcome;
use uuid::Uuid;

use crate::code_sets::{
    HeldKeyedRerunReason, HeldNewRunReason, HeldRerunReason, HeldSignalOrStartReason,
    HeldSignalReason,
};
use crate::outcomes::EncodedWorkflowRunRef;
use crate::outcomes::*;
use crate::reasons::{OutcomeUnknowable, RunId};
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, RefusalForm, from_any};
use crate::runs::{DurableRunRef, GraphRunRef, TaskRunId, TaskRunRef, WorkflowRunId};

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What the core stored for the apply of a held call: its applied outcome, or the refusal of the apply.
pub enum AppliedOrRefused {
    Applied(AppliedCommandOutcome),
    Refused(AnyRefusal),
}

/// A run ref that a held call answers with.
pub trait HeldRun: Sized + Clone + Send + Sync + 'static {
    /// The ref of the run `id`: of the definition of `template`, or, with no template (a call read back by
    /// `text.parse::<AnyHeldCall>()`), of `definition`, the definition that the held call records for its runs. A workflow
    /// rerun answer carries `located_form`, the form of the located source run.
    fn made<'a>(
        template: Option<&'a Self>,
        definition: &'a RunDefinition,
        located_form: Option<WorkflowForm>,
        id: RunId,
    ) -> Boxed<'a, Self>;
}

/// The name of the task that a held call of task runs records.
fn task_name_of(definition: &RunDefinition, id: &RunId) -> String {
    match definition {
        RunDefinition::Task { task_name } => task_name.clone(),
        other @ (RunDefinition::Workflow { .. }
        | RunDefinition::SignalTarget
        | RunDefinition::TaskById
        | RunDefinition::WorkflowById { .. }) => crate::link::defect(
            "held_answer".to_owned(),
            format!("the held call of the task run {id} records the definition {other:?}"),
        ),
    }
}

/// The name, the version and the form of the workflow that a held call of workflow runs records.
fn workflow_of(definition: &RunDefinition, id: &RunId) -> (String, u16, WorkflowForm) {
    match definition {
        RunDefinition::Workflow {
            workflow_name,
            version,
            form,
        } => match u16::try_from(*version) {
            Ok(version) => (workflow_name.clone(), version, *form),
            Err(_) => crate::link::defect(
                "held_answer".to_owned(),
                format!("the held call of the run {id} records the version {version}"),
            ),
        },
        other @ (RunDefinition::Task { .. }
        | RunDefinition::SignalTarget
        | RunDefinition::TaskById
        | RunDefinition::WorkflowById { .. }) => crate::link::defect(
            "held_answer".to_owned(),
            format!("the held call of the workflow run {id} records the definition {other:?}"),
        ),
    }
}

fn workflow_run_id_of(id: &RunId) -> WorkflowRunId {
    match id {
        RunId::Workflow(workflow) => workflow.clone(),
        RunId::Task(_) => no_template("held_answer", id),
    }
}

fn no_template(call: &str, id: &RunId) -> ! {
    crate::link::defect(
        call.to_owned(),
        format!(
            "the held call of the run {id} was made with no template ref, and its type has no way to read one"
        ),
    )
}

impl<In: 'static, T: 'static, E: 'static> HeldRun for TaskRunRef<In, T, E> {
    fn made<'a>(
        template: Option<&'a Self>,
        definition: &'a RunDefinition,
        _located_form: Option<WorkflowForm>,
        id: RunId,
    ) -> Boxed<'a, Self> {
        Box::pin(async move {
            match (template, &id) {
                (Some(template), _) => template.with_run_id(&id),
                (None, RunId::Task(task)) => match definition {
                    RunDefinition::TaskById => TaskRunRef::of_id_any(task.clone()),
                    RunDefinition::Task { .. }
                    | RunDefinition::Workflow { .. }
                    | RunDefinition::SignalTarget
                    | RunDefinition::WorkflowById { .. } => {
                        TaskRunRef::of_parts(task.clone(), task_name_of(definition, &id))
                    }
                },
                (None, RunId::Workflow(_)) => no_template("held_answer", &id),
            }
        })
    }
}

/// The ref of a run of the form `wanted`, which the held call records for its runs, or the located form from the
/// core's applied answer.
fn recorded_workflow(
    definition: &RunDefinition,
    located_form: Option<WorkflowForm>,
    id: &RunId,
    wanted: WorkflowForm,
) -> (WorkflowRunId, Option<(String, u16)>) {
    let (name_version, recorded_form) = match definition {
        RunDefinition::WorkflowById { form } => (None, *form),
        other @ (RunDefinition::Task { .. }
        | RunDefinition::Workflow { .. }
        | RunDefinition::SignalTarget
        | RunDefinition::TaskById) => {
            let (name, version, form) = workflow_of(other, id);
            (Some((name, version)), form)
        }
    };
    let form = located_form.unwrap_or(recorded_form);
    if form != wanted {
        crate::link::defect(
            "held_answer".to_owned(),
            format!("the run {id} has the form {form:?}, not {wanted:?}"),
        );
    }
    (workflow_run_id_of(id), name_version)
}

impl<In: 'static, T: 'static, E: 'static> HeldRun for DurableRunRef<In, T, E> {
    fn made<'a>(
        template: Option<&'a Self>,
        definition: &'a RunDefinition,
        located_form: Option<WorkflowForm>,
        id: RunId,
    ) -> Boxed<'a, Self> {
        Box::pin(async move {
            match template {
                Some(template) => template.with_run_id(&id),
                None => match recorded_workflow(
                    definition,
                    located_form,
                    &id,
                    WorkflowForm::DurableFunction,
                ) {
                    (run, Some((name, version))) => DurableRunRef::of_parts(run, name, version),
                    (run, None) => DurableRunRef::of_id_any(run),
                },
            }
        })
    }
}

impl<In: 'static, T: 'static> HeldRun for GraphRunRef<In, T> {
    fn made<'a>(
        template: Option<&'a Self>,
        definition: &'a RunDefinition,
        located_form: Option<WorkflowForm>,
        id: RunId,
    ) -> Boxed<'a, Self> {
        Box::pin(async move {
            match template {
                Some(template) => template.with_run_id(&id),
                None => match recorded_workflow(definition, located_form, &id, WorkflowForm::Graph)
                {
                    (run, Some((name, version))) => GraphRunRef::of_parts(run, name, version),
                    (run, None) => GraphRunRef::of_id_any(run),
                },
            }
        })
    }
}

impl HeldRun for EncodedWorkflowRunRef {
    fn made<'a>(
        template: Option<&'a Self>,
        definition: &'a RunDefinition,
        located_form: Option<WorkflowForm>,
        id: RunId,
    ) -> Boxed<'a, Self> {
        Box::pin(async move {
            match template {
                Some(EncodedWorkflowRunRef::DurableFunction(template)) => {
                    EncodedWorkflowRunRef::DurableFunction(template.with_run_id(&id))
                }
                Some(EncodedWorkflowRunRef::Graph(template)) => {
                    EncodedWorkflowRunRef::Graph(template.with_run_id(&id))
                }
                None => match definition {
                    RunDefinition::WorkflowById { form } => {
                        let run = workflow_run_id_of(&id);
                        match located_form.unwrap_or(*form) {
                            WorkflowForm::DurableFunction => {
                                EncodedWorkflowRunRef::DurableFunction(DurableRunRef::of_id(run))
                            }
                            WorkflowForm::Graph => {
                                EncodedWorkflowRunRef::Graph(GraphRunRef::of_id(run))
                            }
                        }
                    }
                    other @ (RunDefinition::Task { .. }
                    | RunDefinition::Workflow { .. }
                    | RunDefinition::SignalTarget
                    | RunDefinition::TaskById) => {
                        let (name, version, form) = workflow_of(other, &id);
                        let form = located_form.unwrap_or(form);
                        let run = workflow_run_id_of(&id);
                        match form {
                            WorkflowForm::DurableFunction => {
                                EncodedWorkflowRunRef::DurableFunction(DurableRunRef::of_parts(
                                    run, name, version,
                                ))
                            }
                            WorkflowForm::Graph => EncodedWorkflowRunRef::Graph(
                                GraphRunRef::of_parts(run, name, version),
                            ),
                        }
                    }
                },
            }
        })
    }
}

fn task_id(id: Uuid) -> RunId {
    RunId::Task(TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
        id,
    )))
}

fn workflow_id(id: Uuid) -> RunId {
    RunId::Workflow(WorkflowRunId::of_core(
        perennial_core::refusal::WorkflowRunId::new(id),
    ))
}

fn unexpected(call: &str, applied: &AppliedCommandOutcome) -> ! {
    crate::link::defect(
        call.to_owned(),
        format!("the core gave the applied outcome {applied:?}, which no apply of this verb makes"),
    )
}

/// A refusal of the apply, split by what the verb does with it.
enum Failure<N> {
    Reason(N),
    KeyConflict(RunId),
    Unknowable(OutcomeUnknowable),
}

fn failure_of<N: FromAnyRefusal>(refusal: AnyRefusal) -> Failure<N> {
    match refusal.form() {
        RefusalForm::KeyConflict { existing } => Failure::KeyConflict(existing),
        RefusalForm::Reason(AnyRefusal::OutcomeUnknowable(unknowable)) => {
            Failure::Unknowable(unknowable)
        }
        other @ (RefusalForm::ScheduleNameTaken
        | RefusalForm::LostReplyRepeatable { .. }
        | RefusalForm::LostReplySameCall(_)
        | RefusalForm::LostReplyReadsTheState(_)
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => Failure::Reason(from_any(other.into())),
    }
}

fn no_key_conflict(call: &str) -> ! {
    crate::link::defect(
        call.to_owned(),
        "the apply of a call with no key answered a key conflict".to_owned(),
    )
}

/// The runs of a Maybe: the runs that the refusal names, else the runs that the held call pre-assigned.
fn unknowable_runs(unknowable: &OutcomeUnknowable, pre_assigned: &[RunId]) -> Vec<RunId> {
    match unknowable.run_ids.is_empty() {
        true => pre_assigned.to_vec(),
        false => unknowable.run_ids.clone(),
    }
}

async fn one<R: HeldRun>(
    template: Option<&R>,
    definition: &RunDefinition,
    ids: &[RunId],
    call: &str,
) -> R {
    match ids.first() {
        Some(id) => R::made(template, definition, None, id.clone()).await,
        None => crate::link::defect(
            call.to_owned(),
            "a Maybe answer of a held call has no run".to_owned(),
        ),
    }
}

async fn many<R: HeldRun>(
    template: Option<&R>,
    definition: &RunDefinition,
    ids: &[RunId],
) -> Vec<R> {
    let mut runs = Vec::with_capacity(ids.len());
    for id in ids {
        runs.push(R::made(template, definition, None, id.clone()).await);
    }
    runs
}

/// The context of one decode: where the runs come from.
pub(crate) struct Decode<'a, R> {
    pub(crate) template: Option<&'a R>,
    /// What every run of the held call is, as the core records it.
    pub(crate) definition: &'a RunDefinition,
    /// The runs that the held call pre-assigned, in call order.
    pub(crate) pre_assigned: &'a [RunId],
}

impl<R: HeldRun> Decode<'_, R> {
    async fn run(&self, id: RunId) -> R {
        R::made(self.template, self.definition, None, id).await
    }

    async fn run_with_form(&self, id: RunId, located_form: Option<WorkflowForm>) -> R {
        R::made(self.template, self.definition, located_form, id).await
    }

    pub(crate) async fn send(
        &self,
        applied: AppliedOrRefused,
    ) -> SendOutcome<R, HeldNewRunReason, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::TaskSent { task_run_id }) => {
                SendOutcome::Sent(Sent {
                    run: self.run(task_id(task_run_id)).await,
                })
            }
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<HeldNewRunReason>(refusal) {
                Failure::Reason(reason) => SendOutcome::NotSent(reason),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    SendOutcome::MaybeSent(MaybeSent {
                        run: one(self.template, self.definition, &ids, "held_answer").await,
                        reason: unknowable,
                    })
                }
                Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            },
        }
    }

    pub(crate) async fn send_keyed(
        &self,
        applied: AppliedOrRefused,
    ) -> KeyedSendOutcome<R, HeldNewRunReason, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::TaskSent { task_run_id }) => {
                KeyedSendOutcome::Sent(Sent {
                    run: self.run(task_id(task_run_id)).await,
                })
            }
            AppliedOrRefused::Applied(AppliedCommandOutcome::TaskKeyReplayed {
                task_run_id,
                ..
            }) => KeyedSendOutcome::AlreadySent(AlreadySent {
                run: self.run(task_id(task_run_id)).await,
            }),
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<HeldNewRunReason>(refusal) {
                Failure::Reason(reason) => KeyedSendOutcome::NotSent(reason),
                Failure::KeyConflict(existing) => KeyedSendOutcome::KeyConflict(KeyConflict {
                    run: self.run(existing).await,
                }),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    KeyedSendOutcome::MaybeKeyedSent(MaybeKeyedSent {
                        run: one(self.template, self.definition, &ids, "held_answer").await,
                        reason: unknowable,
                    })
                }
            },
        }
    }

    pub(crate) async fn send_batch<N: FromAnyRefusal>(
        &self,
        applied: AppliedOrRefused,
    ) -> BatchSendOutcome<R, N, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::TaskBatchApplied {
                items, ..
            }) => {
                let mut answers = Vec::with_capacity(items.len());
                for item in &items {
                    match item.replayed {
                        false => answers.push(Sent {
                            run: self.run(task_id(item.task_run_id)).await,
                        }),
                        true => crate::calls::replayed_without_a_key("held_answer"),
                    }
                }
                BatchSendOutcome::BatchSent(BatchSent { answers })
            }
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<N>(refusal) {
                Failure::Reason(reason) => BatchSendOutcome::NotSent(reason),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    BatchSendOutcome::MaybeBatchSent(MaybeBatchSent {
                        runs: many(self.template, self.definition, &ids).await,
                        reason: unknowable,
                    })
                }
                Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            },
        }
    }

    pub(crate) async fn send_batch_keyed<N: FromAnyRefusal>(
        &self,
        applied: AppliedOrRefused,
    ) -> KeyedBatchSendOutcome<R, N, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::TaskBatchApplied {
                items, ..
            }) => {
                let mut answers = Vec::with_capacity(items.len());
                for item in &items {
                    let run = self.run(task_id(item.task_run_id)).await;
                    answers.push(match item.replayed {
                        false => KeyedBatchItemSent::Sent(Sent { run }),
                        true => KeyedBatchItemSent::AlreadySent(AlreadySent { run }),
                    });
                }
                KeyedBatchSendOutcome::KeyedBatchSent(KeyedBatchSent { answers })
            }
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<N>(refusal) {
                Failure::Reason(reason) => KeyedBatchSendOutcome::NotSent(reason),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    KeyedBatchSendOutcome::MaybeKeyedBatchSent(MaybeKeyedBatchSent {
                        runs: many(self.template, self.definition, &ids).await,
                        reason: unknowable,
                    })
                }
                Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            },
        }
    }

    pub(crate) async fn start(
        &self,
        applied: AppliedOrRefused,
    ) -> StartOutcome<R, HeldNewRunReason, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::WorkflowStarted {
                workflow_run_id,
            }) => StartOutcome::Started(Started {
                run: self.run(workflow_id(workflow_run_id)).await,
            }),
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<HeldNewRunReason>(refusal) {
                Failure::Reason(reason) => StartOutcome::NotStarted(reason),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    StartOutcome::MaybeStarted(MaybeStarted {
                        run: one(self.template, self.definition, &ids, "held_answer").await,
                        reason: unknowable,
                    })
                }
                Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            },
        }
    }

    pub(crate) async fn start_keyed(
        &self,
        applied: AppliedOrRefused,
    ) -> KeyedStartOutcome<R, HeldNewRunReason, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::WorkflowStarted {
                workflow_run_id,
            }) => KeyedStartOutcome::Started(Started {
                run: self.run(workflow_id(workflow_run_id)).await,
            }),
            AppliedOrRefused::Applied(AppliedCommandOutcome::WorkflowKeyReplayed {
                workflow_run_id,
                ..
            }) => KeyedStartOutcome::AlreadyStarted(AlreadyStarted {
                run: self.run(workflow_id(workflow_run_id)).await,
            }),
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<HeldNewRunReason>(refusal) {
                Failure::Reason(reason) => KeyedStartOutcome::NotStarted(reason),
                Failure::KeyConflict(existing) => KeyedStartOutcome::KeyConflict(KeyConflict {
                    run: self.run(existing).await,
                }),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    KeyedStartOutcome::MaybeKeyedStarted(MaybeKeyedStarted {
                        run: one(self.template, self.definition, &ids, "held_answer").await,
                        reason: unknowable,
                    })
                }
            },
        }
    }

    pub(crate) async fn start_batch<N: FromAnyRefusal>(
        &self,
        applied: AppliedOrRefused,
    ) -> BatchStartOutcome<R, N, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::WorkflowBatchApplied {
                items,
                ..
            }) => {
                let mut answers = Vec::with_capacity(items.len());
                for item in &items {
                    match item.replayed {
                        false => answers.push(Started {
                            run: self.run(workflow_id(item.workflow_run_id)).await,
                        }),
                        true => crate::calls::replayed_without_a_key("held_answer"),
                    }
                }
                BatchStartOutcome::BatchStarted(BatchStarted { answers })
            }
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<N>(refusal) {
                Failure::Reason(reason) => BatchStartOutcome::NotStarted(reason),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    BatchStartOutcome::MaybeBatchStarted(MaybeBatchStarted {
                        runs: many(self.template, self.definition, &ids).await,
                        reason: unknowable,
                    })
                }
                Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            },
        }
    }

    pub(crate) async fn start_batch_keyed<N: FromAnyRefusal>(
        &self,
        applied: AppliedOrRefused,
    ) -> KeyedBatchStartOutcome<R, N, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::WorkflowBatchApplied {
                items,
                ..
            }) => {
                let mut answers = Vec::with_capacity(items.len());
                for item in &items {
                    let run = self.run(workflow_id(item.workflow_run_id)).await;
                    answers.push(match item.replayed {
                        false => KeyedBatchItemStarted::Started(Started { run }),
                        true => KeyedBatchItemStarted::AlreadyStarted(AlreadyStarted { run }),
                    });
                }
                KeyedBatchStartOutcome::KeyedBatchStarted(KeyedBatchStarted { answers })
            }
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => match failure_of::<N>(refusal) {
                Failure::Reason(reason) => KeyedBatchStartOutcome::NotStarted(reason),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    KeyedBatchStartOutcome::MaybeKeyedBatchStarted(MaybeKeyedBatchStarted {
                        runs: many(self.template, self.definition, &ids).await,
                        reason: unknowable,
                    })
                }
                Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            },
        }
    }

    /// The new run of an applied rerun, whether the key named an earlier rerun, and the located workflow form.
    fn rerun_of(
        applied: &AppliedCommandOutcome,
        keyed: bool,
    ) -> (RunId, bool, Option<WorkflowForm>) {
        match (applied, keyed) {
            (
                AppliedCommandOutcome::TaskRerunApplied {
                    new_task_run_id, ..
                },
                _,
            ) => (task_id(*new_task_run_id), false, None),
            (
                AppliedCommandOutcome::WorkflowRerunApplied {
                    workflow_run_id,
                    form,
                    ..
                },
                _,
            ) => (workflow_id(*workflow_run_id), false, Some(*form)),
            (AppliedCommandOutcome::TaskKeyReplayed { task_run_id, .. }, true) => {
                (task_id(*task_run_id), true, None)
            }
            (
                AppliedCommandOutcome::WorkflowRerunKeyReplayed {
                    workflow_run_id,
                    form,
                    ..
                },
                true,
            ) => (workflow_id(*workflow_run_id), true, Some(*form)),
            (
                other @ (AppliedCommandOutcome::TaskSent { .. }
                | AppliedCommandOutcome::TaskKeyReplayed { .. }
                | AppliedCommandOutcome::TaskBatchApplied { .. }
                | AppliedCommandOutcome::WorkflowStarted { .. }
                | AppliedCommandOutcome::WorkflowKeyReplayed { .. }
                | AppliedCommandOutcome::WorkflowRerunKeyReplayed { .. }
                | AppliedCommandOutcome::WorkflowBatchApplied { .. }
                | AppliedCommandOutcome::SignalSent { .. }
                | AppliedCommandOutcome::RunStartedWithSignal { .. }
                | AppliedCommandOutcome::SignaledOpenRun { .. }),
                _,
            ) => unexpected("held_answer", other),
        }
    }

    pub(crate) async fn rerun(
        &self,
        applied: AppliedOrRefused,
    ) -> RerunOutcome<R, HeldRerunReason, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(applied) => {
                let (id, _made_by_this_call, form) = Self::rerun_of(&applied, false);
                RerunOutcome::Rerun(Rerun {
                    run: self.run_with_form(id, form).await,
                })
            }
            AppliedOrRefused::Refused(refusal) => match failure_of::<HeldRerunReason>(refusal) {
                Failure::Reason(reason) => RerunOutcome::NotRerun(reason),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    RerunOutcome::MaybeRerun(MaybeRerun {
                        run: one(self.template, self.definition, &ids, "held_answer").await,
                        reason: unknowable,
                    })
                }
                Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            },
        }
    }

    pub(crate) async fn rerun_keyed(
        &self,
        applied: AppliedOrRefused,
    ) -> KeyedRerunOutcome<R, HeldKeyedRerunReason, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(applied) => {
                let (id, already_rerun, form) = Self::rerun_of(&applied, true);
                let run = self.run_with_form(id, form).await;
                match already_rerun {
                    false => KeyedRerunOutcome::Rerun(Rerun { run }),
                    true => KeyedRerunOutcome::AlreadyRerun(AlreadyRerun { run }),
                }
            }
            AppliedOrRefused::Refused(refusal) => match failure_of::<HeldKeyedRerunReason>(refusal)
            {
                Failure::Reason(reason) => KeyedRerunOutcome::NotRerun(reason),
                Failure::KeyConflict(existing) => KeyedRerunOutcome::KeyConflict(KeyConflict {
                    run: self.run(existing).await,
                }),
                Failure::Unknowable(unknowable) => {
                    let ids = unknowable_runs(&unknowable, self.pre_assigned);
                    KeyedRerunOutcome::MaybeKeyedRerun(MaybeKeyedRerun {
                        run: one(self.template, self.definition, &ids, "held_answer").await,
                        reason: unknowable,
                    })
                }
            },
        }
    }

    pub(crate) async fn signal_or_start<P>(
        &self,
        applied: AppliedOrRefused,
    ) -> SignalOrStartOutcome<R, P, HeldSignalOrStartReason, OutcomeUnknowable> {
        match applied {
            AppliedOrRefused::Applied(AppliedCommandOutcome::RunStartedWithSignal {
                run,
                delivery,
                buffered,
                dedup_digest,
                ..
            }) => {
                let delivery = crate::calls::signal_delivery_of(delivery);
                let sent = perennial_core::operations::reads::SentSignalRef {
                    receiver: run,
                    dedup_digest,
                };
                SignalOrStartOutcome::StartedWithSignal(StartedWithSignal {
                    run: self.run(workflow_id(run.workflow_run_id)).await,
                    sent: Signaled::of_core(
                        sent,
                        delivery,
                        Some(buffered),
                        perennial_core::operations::wire::families::sends::values::LocationRetentionWire::Forever,
                    ),
                })
            }
            AppliedOrRefused::Applied(AppliedCommandOutcome::SignaledOpenRun { run, answer }) => {
                SignalOrStartOutcome::SignaledOpenRun(SignaledOpenRun {
                    run: self.run(workflow_id(run.workflow_run_id)).await,
                    sent: crate::calls::signaled_of(answer),
                })
            }
            AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
            AppliedOrRefused::Refused(refusal) => {
                match failure_of::<HeldSignalOrStartReason>(refusal) {
                    Failure::Reason(reason) => SignalOrStartOutcome::NotSignaledOrStarted(reason),
                    Failure::KeyConflict(existing) => crate::link::defect(
                        "held_answer".to_owned(),
                        format!("a held signal_or_start got a key conflict with {existing:?}"),
                    ),
                    Failure::Unknowable(unknowable) => {
                        let ids = unknowable_runs(&unknowable, self.pre_assigned);
                        SignalOrStartOutcome::MaybeSignaledOrStarted(MaybeSignaledOrStarted {
                            run: one(self.template, self.definition, &ids, "held_answer").await,
                            reason: unknowable,
                            reply: std::marker::PhantomData,
                        })
                    }
                }
            }
        }
    }
}

/// The answer of the apply of a held signal.
pub(crate) fn signal<R>(
    applied: AppliedOrRefused,
    pre_assigned: &[RunId],
) -> SignalOutcome<R, HeldSignalReason, OutcomeUnknowable> {
    match applied {
        AppliedOrRefused::Applied(AppliedCommandOutcome::SignalSent { answer, .. }) => {
            SignalOutcome::Signaled(crate::calls::signaled_of(answer))
        }
        AppliedOrRefused::Applied(other) => unexpected("held_answer", &other),
        AppliedOrRefused::Refused(refusal) => match failure_of::<HeldSignalReason>(refusal) {
            Failure::Reason(reason) => SignalOutcome::NotSignaled(reason),
            Failure::KeyConflict(_) => no_key_conflict("held_answer"),
            Failure::Unknowable(unknowable) => {
                let ids = unknowable_runs(&unknowable, pre_assigned);
                match ids.first() {
                    Some(RunId::Workflow(run)) => SignalOutcome::MaybeSignaled(MaybeSignaled {
                        run_id: run.clone(),
                        reason: unknowable,
                        reply: std::marker::PhantomData,
                    }),
                    Some(RunId::Task(run)) => crate::link::defect(
                        "held_answer".to_owned(),
                        format!("a held signal names the task run {run}"),
                    ),
                    None => crate::link::defect(
                        "held_answer".to_owned(),
                        "a Maybe answer of a held signal has no run".to_owned(),
                    ),
                }
            }
        },
    }
}

/// The verb of a held call: its kind, and for the verbs that have both forms, whether it is keyed. The same 14 verbs
/// as the core's record of a held call, in the order of the core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeldVerb {
    TaskSend,
    TaskSendKeyed,
    TaskSendBatch,
    TaskSendBatchKeyed,
    TaskRerun,
    TaskRerunKeyed,
    WorkflowStart,
    WorkflowStartKeyed,
    WorkflowStartBatch,
    WorkflowStartBatchKeyed,
    WorkflowRerun,
    WorkflowRerunKeyed,
    Signal,
    SignalOrStart,
}

impl HeldVerb {
    /// The verb of a wire code of the core (`task_send_keyed`, ...).
    fn of_wire_code(code: &str) -> Option<HeldVerb> {
        match code {
            "task_send" => Some(HeldVerb::TaskSend),
            "task_send_keyed" => Some(HeldVerb::TaskSendKeyed),
            "task_send_batch" => Some(HeldVerb::TaskSendBatch),
            "task_send_batch_keyed" => Some(HeldVerb::TaskSendBatchKeyed),
            "task_rerun" => Some(HeldVerb::TaskRerun),
            "task_rerun_keyed" => Some(HeldVerb::TaskRerunKeyed),
            "workflow_start" => Some(HeldVerb::WorkflowStart),
            "workflow_start_keyed" => Some(HeldVerb::WorkflowStartKeyed),
            "workflow_start_batch" => Some(HeldVerb::WorkflowStartBatch),
            "workflow_start_batch_keyed" => Some(HeldVerb::WorkflowStartBatchKeyed),
            "workflow_rerun" => Some(HeldVerb::WorkflowRerun),
            "workflow_rerun_keyed" => Some(HeldVerb::WorkflowRerunKeyed),
            "signal" => Some(HeldVerb::Signal),
            "signal_or_start" => Some(HeldVerb::SignalOrStart),
            _ => None,
        }
    }

    /// Whether the run ids of the verb name task runs.
    fn names_task_runs(self) -> bool {
        match self {
            HeldVerb::TaskSend
            | HeldVerb::TaskSendKeyed
            | HeldVerb::TaskSendBatch
            | HeldVerb::TaskSendBatchKeyed
            | HeldVerb::TaskRerun
            | HeldVerb::TaskRerunKeyed => true,
            HeldVerb::WorkflowStart
            | HeldVerb::WorkflowStartKeyed
            | HeldVerb::WorkflowStartBatch
            | HeldVerb::WorkflowStartBatchKeyed
            | HeldVerb::WorkflowRerun
            | HeldVerb::WorkflowRerunKeyed
            | HeldVerb::Signal
            | HeldVerb::SignalOrStart => false,
        }
    }
}

/// What the client reads of a stored held call: its verb, its pre-assigned runs in call order, and the definition of
/// its runs.
pub(crate) struct HeldRecord {
    pub(crate) verb: HeldVerb,
    pub(crate) pre_assigned: Vec<RunId>,
    /// What every run of the call is.
    pub(crate) definition: RunDefinition,
}

/// Reads the verb and the runs of a record of the core.
// The core's `DeferredVerb` is not exported from `perennial_core`, so the client reads the verb from the wire code that
// the core writes for it (the closed list of the wire contract). A code outside the 14 is a defect of the core.
pub(crate) fn held_record_of(record: &DeferredCallRecord) -> HeldRecord {
    use perennial_core::operations::wire::write::{WireOut, WriteWire};
    let written = record.verb.write(&mut WireOut::new());
    let Some(code) = written.get("kind").and_then(serde_json::Value::as_str) else {
        crate::link::defect(
            "held_answer".to_owned(),
            format!("the core wrote the held verb {written}, which has no kind text"),
        )
    };
    let Some(verb) = HeldVerb::of_wire_code(code) else {
        crate::link::defect(
            "held_answer".to_owned(),
            format!("the core wrote the held verb {written}, which is none of the 14 verbs"),
        )
    };
    let make = if verb.names_task_runs() {
        task_id
    } else {
        workflow_id
    };
    HeldRecord {
        verb,
        pre_assigned: record
            .run_entries
            .iter()
            .map(|entry| make(entry.id()))
            .collect(),
        definition: record.definition.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code_sets::HeldBatchReason;
    use crate::reasons::{CallName, ReasonSubject};

    type Ref = TaskRunRef<(), (), ()>;

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn run_id(n: u128) -> RunId {
        task_id(id(n))
    }

    fn a_template() -> Ref {
        TaskRunRef::of_parts(
            TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(id(1))),
            "billing.charge".to_owned(),
        )
    }

    fn unknowable(ids: Vec<RunId>) -> AnyRefusal {
        AnyRefusal::OutcomeUnknowable(OutcomeUnknowable {
            run_ids: ids,
            subject: ReasonSubject {
                call: CallName::HeldAnswer,
                target: None,
            },
            detail: "the record was swept".to_owned(),
        })
    }

    fn a_definition() -> RunDefinition {
        RunDefinition::Task {
            task_name: "billing.charge".to_owned(),
        }
    }

    fn a_workflow_definition(form: WorkflowForm) -> RunDefinition {
        RunDefinition::Workflow {
            workflow_name: "billing.invoice".to_owned(),
            version: 3,
            form,
        }
    }

    fn workflow_run_id(n: u128) -> RunId {
        workflow_id(id(n))
    }

    #[tokio::test]
    async fn an_applied_send_makes_the_run_of_the_template_definition() {
        let template = a_template();
        let decode = Decode {
            template: Some(&template),
            definition: &a_definition(),
            pre_assigned: &[run_id(5)],
        };
        let applied =
            AppliedOrRefused::Applied(AppliedCommandOutcome::TaskSent { task_run_id: id(5) });
        match decode.send(applied).await {
            SendOutcome::Sent(sent) => {
                assert_eq!(sent.run.id().to_string(), run_id(5).to_string());
                assert_eq!(
                    sent.run.task_name(),
                    crate::RefFact::Known("billing.charge")
                );
            }
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_applied_keyed_send_is_sent_and_a_key_conflict_names_the_existing_run() {
        let template = a_template();
        let decode = Decode {
            template: Some(&template),
            definition: &a_definition(),
            pre_assigned: &[run_id(5)],
        };
        let applied =
            AppliedOrRefused::Applied(AppliedCommandOutcome::TaskSent { task_run_id: id(9) });
        match decode.send_keyed(applied).await {
            KeyedSendOutcome::Sent(sent) => {
                assert_eq!(sent.run.id().to_string(), run_id(9).to_string());
            }
            other => panic!("expected Sent, got {other:?}"),
        }
        let replayed = AppliedOrRefused::Applied(AppliedCommandOutcome::TaskKeyReplayed {
            task_run_id: id(8),
            end_kind: perennial_core::operations::sends::task_send::ReplayedRunEnd::NotEnded,
            kept_until: None,
        });
        match decode.send_keyed(replayed).await {
            KeyedSendOutcome::AlreadySent(already) => {
                assert_eq!(already.run.id().to_string(), run_id(8).to_string());
            }
            other => panic!("expected AlreadySent, got {other:?}"),
        }
        let conflict = AppliedOrRefused::Refused(AnyRefusal::KeyConflict {
            existing: run_id(7),
        });
        match decode.send_keyed(conflict).await {
            KeyedSendOutcome::KeyConflict(conflict) => {
                assert_eq!(conflict.run.id().to_string(), run_id(7).to_string());
            }
            other => panic!("expected KeyConflict, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_swept_record_is_the_maybe_with_the_runs_that_the_call_pre_assigned() {
        let template = a_template();
        let decode = Decode {
            template: Some(&template),
            definition: &a_definition(),
            pre_assigned: &[run_id(5), run_id(6)],
        };
        match decode
            .send_batch::<HeldBatchReason>(AppliedOrRefused::Refused(unknowable(Vec::new())))
            .await
        {
            BatchSendOutcome::MaybeBatchSent(maybe) => {
                let ids: Vec<String> = maybe.runs.iter().map(|run| run.id().to_string()).collect();
                assert_eq!(ids, vec![run_id(5).to_string(), run_id(6).to_string()]);
            }
            other => panic!("expected MaybeBatchSent, got {other:?}"),
        }
        match decode
            .send(AppliedOrRefused::Refused(unknowable(vec![run_id(8)])))
            .await
        {
            SendOutcome::MaybeSent(maybe) => {
                assert_eq!(maybe.run.id().to_string(), run_id(8).to_string());
            }
            other => panic!("expected MaybeSent, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_applied_outcome_of_another_verb_is_a_defect() {
        let wrong = AppliedOrRefused::Applied(AppliedCommandOutcome::WorkflowStarted {
            workflow_run_id: id(5),
        });
        let caught = tokio::spawn(async move {
            let template = a_template();
            Decode {
                template: Some(&template),
                definition: &a_definition(),
                pre_assigned: &[run_id(5)],
            }
            .send(wrong)
            .await
        })
        .await
        .expect_err("a defect");
        let defect = caught
            .into_panic()
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert!(
            defect.cause.contains("no apply of this verb"),
            "{}",
            defect.cause
        );
    }

    fn subject() -> ReasonSubject {
        ReasonSubject {
            call: CallName::HeldAnswer,
            target: None,
        }
    }

    /// The answer of a held rerun, and of a held send, for a refusal that the relay stored; the text of the defect
    /// when the client gives no answer.
    async fn answered_with(refusal: AnyRefusal, verb: &'static str) -> String {
        let answered = tokio::spawn(async move {
            let template = a_template();
            let decode = Decode {
                template: Some(&template),
                definition: &a_definition(),
                pre_assigned: &[run_id(5)],
            };
            let refused = AppliedOrRefused::Refused(refusal);
            match verb {
                "rerun" => {
                    let answer = decode.rerun(refused).await;
                    format!("{answer:?}")
                }
                _ => {
                    let answer = decode.send(refused).await;
                    format!("{answer:?}")
                }
            }
        });
        match answered.await {
            Ok(answer) => answer,
            Err(ended) => crate::panics::payload_text(ended.into_panic().as_ref()),
        }
    }

    #[tokio::test]
    async fn a_held_rerun_of_a_run_that_is_not_found_is_not_rerun() {
        let refusal = AnyRefusal::RunNotFound(crate::RunNotFound {
            subject: subject(),
            detail: "no run has the id of the source".to_owned(),
        });
        let answer = answered_with(refusal, "rerun").await;
        assert!(answer.starts_with("NotRerun("), "{answer}");
    }

    #[tokio::test]
    async fn a_held_send_whose_input_was_erased_is_not_sent() {
        let refusal = AnyRefusal::ValueErased(crate::ValueErased {
            subject: subject(),
            detail: "the key of the values is deleted".to_owned(),
        });
        let answer = answered_with(refusal, "send").await;
        assert!(answer.starts_with("NotSent("), "{answer}");
    }

    #[tokio::test]
    async fn a_task_run_read_back_with_no_template_has_the_recorded_task_name() {
        let made =
            <TaskRunRef<(), (), ()> as HeldRun>::made(None, &a_definition(), None, run_id(5)).await;
        assert_eq!(made.task_name(), crate::RefFact::Known("billing.charge"));
        assert_eq!(made.id().to_string(), run_id(5).to_string());
    }

    #[tokio::test]
    async fn a_durable_run_read_back_with_no_template_has_the_recorded_name_and_version() {
        let definition = a_workflow_definition(WorkflowForm::DurableFunction);
        let made = <DurableRunRef<(), (), ()> as HeldRun>::made(
            None,
            &definition,
            None,
            workflow_run_id(6),
        )
        .await;
        assert_eq!(
            made.workflow_name(),
            crate::RefFact::Known("billing.invoice")
        );
        assert_eq!(made.workflow_version(), crate::RefFact::Known(3));
    }

    #[tokio::test]
    async fn a_graph_run_read_back_with_no_template_has_the_recorded_name_and_version() {
        let definition = a_workflow_definition(WorkflowForm::Graph);
        let made =
            <GraphRunRef<(), ()> as HeldRun>::made(None, &definition, None, workflow_run_id(7))
                .await;
        assert_eq!(
            made.workflow_name(),
            crate::RefFact::Known("billing.invoice")
        );
        assert_eq!(made.workflow_version(), crate::RefFact::Known(3));
    }

    #[tokio::test]
    async fn an_encoded_workflow_run_takes_the_form_that_the_held_call_records() {
        for (form, is_graph) in [
            (WorkflowForm::Graph, true),
            (WorkflowForm::DurableFunction, false),
        ] {
            let definition = a_workflow_definition(form);
            let made = <EncodedWorkflowRunRef as HeldRun>::made(
                None,
                &definition,
                None,
                workflow_run_id(8),
            )
            .await;
            match made {
                EncodedWorkflowRunRef::Graph(graph) => {
                    assert!(is_graph);
                    assert_eq!(
                        graph.workflow_name(),
                        crate::RefFact::Known("billing.invoice")
                    );
                    assert_eq!(graph.workflow_version(), crate::RefFact::Known(3));
                }
                EncodedWorkflowRunRef::DurableFunction(durable) => {
                    assert!(!is_graph);
                    assert_eq!(
                        durable.workflow_name(),
                        crate::RefFact::Known("billing.invoice")
                    );
                    assert_eq!(durable.workflow_version(), crate::RefFact::Known(3));
                }
            }
        }
    }

    #[tokio::test]
    async fn a_graph_ref_of_a_held_call_that_records_a_durable_function_is_a_defect() {
        let caught = tokio::spawn(async move {
            let definition = a_workflow_definition(WorkflowForm::DurableFunction);
            <GraphRunRef<(), ()> as HeldRun>::made(None, &definition, None, workflow_run_id(9))
                .await
        })
        .await
        .expect_err("a defect");
        let defect = caught
            .into_panic()
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert!(defect.cause.contains("has the form"), "{}", defect.cause);
    }
}
