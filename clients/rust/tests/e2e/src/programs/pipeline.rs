//! Scenario CTL-01: a data pipeline of graphs, a child graph with a grandchild graph, and a child durable function.

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, RunDeadline, RunStop, StopRequestAnswer, Task, TaskRunRef,
    TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only,
};
use crate::selection::Mode;

pub const ISOLATED_PROCESSES: u32 = 8;
pub const STAGES: [&str; 4] = ["extract", "clean", "normalize", "load"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Published {
    pub label: String,
}

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            macro_rules! gated_stage {
                ($struct:ident, $name:literal, $stage:literal) => {
                    pub struct $struct;

                    #[perennial::task]
                    impl Task for $struct {
                        const NAME: &'static str = $name;
                        type Input = Label;
                        type Output = Done;
                        type Error = NoError;

                        fn spec() -> TaskSpec<Self> {
                            TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                        }

                        async fn run(
                            attempt: Attempt,
                            value: Label,
                        ) -> Result<Done, AttemptStop<NoError>> {
                            let stage = $stage;
                            start_only(stage, &value.label, &attempt).await;
                            let gate = gate_name(stage, &value.label);
                            match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                                Ok(StoppableGateAnswer::Open) => {}
                                Ok(StoppableGateAnswer::Stopped(_)) => {
                                    return Ok(Done {
                                        stage: stage.to_owned(),
                                        label: value.label,
                                    });
                                }
                                Ok(StoppableGateAnswer::TimedOut(closed)) => {
                                    panic!(
                                        "{stage} {}: the gate {} was never opened",
                                        value.label, closed.gate
                                    )
                                }
                                Err(error) => {
                                    panic!("{stage} {}: the gate: {error}", value.label)
                                }
                            }
                            apply(stage, &value.label, &attempt).await;
                            Ok(Done {
                                stage: stage.to_owned(),
                                label: value.label,
                            })
                        }
                    }
                };
            }

            gated_stage!(Extract, "ctl01_extract", "extract");
            gated_stage!(Clean, "ctl01_clean", "clean");
            gated_stage!(NormalizeTask, "ctl01_normalize_task", "normalize");
            gated_stage!(LoadStep, "ctl01_load_step", "load");

            async_effect_task!(
                Publish,
                name = "ctl01_publish",
                input = Label,
                output = Published,
                body = "publish",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Published { label: input.label },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct NormalizeGraph;

            #[perennial::workflow]
            impl Graph for NormalizeGraph {
                const NAME: &'static str = "ctl01_normalize";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Label {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
                    let node = g.task("normalize_task", NormalizeTask::node_call(value));
                    g.end(&node, AllOf::new().completed(&node))
                }
            }

            pub struct TransformGraph;

            #[perennial::workflow]
            impl Graph for TransformGraph {
                const NAME: &'static str = "ctl01_transform";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Label {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
                    let cleaned = g.task("clean", Clean::node_call(value.clone()));
                    let grandchild = g.child("normalize", NormalizeGraph::child_call(value));
                    g.end(
                        &cleaned,
                        AllOf::new().completed(&cleaned).completed(&grandchild),
                    )
                }
            }

            pub struct LoadDurable;

            #[perennial::workflow]
            impl DurableFunction for LoadDurable {
                const NAME: &'static str = "ctl01_load";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_step(LoadStep::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct PipelineGraph;

            #[perennial::workflow]
            impl Graph for PipelineGraph {
                const NAME: &'static str = "ctl01_pipeline";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Published;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Label {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Published> {
                    let extracted = g.task("extract", Extract::node_call(value.clone()));
                    let transformed =
                        g.child("transform", TransformGraph::child_call(value.clone()));
                    let loaded = g.child("load", LoadDurable::child_call(value.clone()));
                    let published = g.task_after(
                        "publish",
                        Publish::node_call(value),
                        AllOf::new().completed(&transformed).completed(&loaded),
                    );
                    g.end(
                        &published,
                        AllOf::new().completed(&extracted).completed(&published),
                    )
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Extract>()
                    .task::<Clean>()
                    .task::<NormalizeTask>()
                    .task::<LoadStep>()
                    .task::<Publish>()
                    .graph::<PipelineGraph>()
                    .graph::<TransformGraph>()
                    .graph::<NormalizeGraph>()
                    .durable_function::<LoadDurable>()
            }

            pub fn pipeline_call(input: Label) -> GraphCall<Label, Published> {
                PipelineGraph::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("CTL-01 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("ctl01-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn pipeline_call(
    mode: Mode,
    input: Label,
    deadline: Option<Duration>,
) -> GraphCall<Label, Published> {
    let call = match mode {
        Mode::Isolated => isolated::pipeline_call(input),
        Mode::SharedAsync => shared_async::pipeline_call(input),
        Mode::SharedThread => panic!("CTL-01 runs on async bodies (isolated and shared_async)"),
    };
    match deadline {
        Some(after) => call.deadline(RunDeadline::After(after)),
        None => call,
    }
}

pub type PipelineRef = GraphRunRef<Label, Published>;
pub type TransformRef = GraphRunRef<Label, Done>;
pub type NormalizeRef = GraphRunRef<Label, Done>;
pub type LoadRef = DurableRunRef<Label, Done, NoError>;
pub type LoadCall = DurableFunctionCall<Label, Done, NoError>;

pub fn pipeline_ref(id: perennial::WorkflowRunId) -> PipelineRef {
    isolated::PipelineGraph::ref_of(id)
}

pub fn transform_ref(id: perennial::WorkflowRunId) -> TransformRef {
    isolated::TransformGraph::ref_of(id)
}

pub fn normalize_ref(id: perennial::WorkflowRunId) -> NormalizeRef {
    isolated::NormalizeGraph::ref_of(id)
}

pub fn load_ref(id: perennial::WorkflowRunId) -> LoadRef {
    isolated::LoadDurable::ref_of(id)
}

pub fn extract_definition() -> perennial::DefinitionRef<TaskRunRef<Label, Done, NoError>> {
    isolated::Extract::definition()
}

pub fn clean_definition() -> perennial::DefinitionRef<TaskRunRef<Label, Done, NoError>> {
    isolated::Clean::definition()
}

pub fn normalize_task_definition() -> perennial::DefinitionRef<TaskRunRef<Label, Done, NoError>> {
    isolated::NormalizeTask::definition()
}

pub fn load_step_definition() -> perennial::DefinitionRef<TaskRunRef<Label, Done, NoError>> {
    isolated::LoadStep::definition()
}

pub fn publish_definition() -> perennial::DefinitionRef<TaskRunRef<Label, Published, NoError>> {
    isolated::Publish::definition()
}

pub fn transform_definition() -> perennial::DefinitionRef<TransformRef> {
    isolated::TransformGraph::definition()
}

pub fn normalize_definition() -> perennial::DefinitionRef<NormalizeRef> {
    isolated::NormalizeGraph::definition()
}

pub fn load_definition() -> perennial::DefinitionRef<LoadRef> {
    isolated::LoadDurable::definition()
}
