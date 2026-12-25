//! Scenario SIG-05: graceful shutdown of import jobs. End requests to durable parents with every kind of open child:
//! the window passes or the code accepts the request; a second request keeps the first window.

use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, ChildAtParentEnd, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, EndRequest, Execution, FirstOf1,
    FirstOf2, Graph, GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec, NoError, RunStop,
    Signal, StopRequestAnswer, Task, TaskSpec, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only,
};
use crate::selection::Mode;

pub const ACCEPT_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const ISOLATED_PROCESSES: u32 = 10;
pub const SEATS_PER_SHARED_PROCESS: u32 = 10;
pub const ROLES: [&str; 3] = ["cancel", "keep", "waited"];

pub const CHILD_STEP_CANCEL: u32 = 1;
pub const CHILD_STEP_KEEP: u32 = 2;
pub const CHILD_STEP_WAITED: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChildForm {
    Durable,
    Graph,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportIn {
    pub label: String,
    pub child_form: ChildForm,
    pub accepting: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Imported {
    pub label: String,
}

pub const NUDGE: Signal<Nudge, std::convert::Infallible> = Signal::new("sig05_nudge", 4);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nudge {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildSignalOut {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

pub fn child_label(job: &str, role: &str) -> String {
    format!("{job}:{role}")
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

            pub struct ChildStep;

            #[horsies::task]
            impl Task for ChildStep {
                const NAME: &'static str = "sig05_child_step";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    let label = value.label;
                    start_only("child", &label, &attempt).await;
                    let gate = gate_name("child", &label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: "child".to_owned(),
                                label,
                            });
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!("child {label}: the gate {} was never opened", closed.gate)
                        }
                        Err(error) => panic!("child {label}: the ledger failed: {error}"),
                    }
                    apply("child", &label, &attempt).await;
                    Ok(Done {
                        stage: "child".to_owned(),
                        label,
                    })
                }
            }

            async_effect_task!(
                Flush,
                name = "sig05_flush",
                input = Label,
                output = Done,
                body = "flush",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Done {
                    stage: "flush".to_owned(),
                    label: input.label
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct ChildGraph;

            #[horsies::workflow]
            impl Graph for ChildGraph {
                const NAME: &'static str = "sig05_child_graph";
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
                    let step = g.task("child", ChildStep::node_call(value));
                    g.end(&step, AllOf::new().completed(&step))
                }
            }

            pub struct ChildDurable;

            #[horsies::workflow]
            impl DurableFunction for ChildDurable {
                const NAME: &'static str = "sig05_child_durable";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_step(ChildStep::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct SignalChild;

            #[horsies::workflow]
            impl DurableFunction for SignalChild {
                const NAME: &'static str = "sig05_signal_child";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = ChildSignalOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(NUDGE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<ChildSignalOut, RunStop<NoError>> {
                    match ctx.wait_first((NUDGE.arrival(),), ACCEPT_WINDOW).await {
                        FirstOf1::First(received) => Ok(ChildSignalOut {
                            note: received.payload.note,
                        }),
                        FirstOf1::TimeReached(_) => {
                            panic!("{}: no signal came to the child", value.label)
                        }
                    }
                }
            }

            pub struct SignalParent;

            #[horsies::workflow]
            impl DurableFunction for SignalParent {
                const NAME: &'static str = "sig05_signal_parent";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = ChildSignalOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(NUDGE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<ChildSignalOut, RunStop<NoError>> {
                    let pending = ctx
                        .start_child(
                            SignalChild::child_call(value.clone()),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let note = match ctx.wait_first((NUDGE.arrival(),), ACCEPT_WINDOW).await {
                        FirstOf1::First(received) => received.payload.note,
                        FirstOf1::TimeReached(_) => {
                            panic!("{}: no signal came to the parent", value.label)
                        }
                    };
                    match ctx
                        .signal(
                            &pending.run,
                            NUDGE.with(Nudge {
                                note: format!("forwarded:{note}"),
                            }),
                        )
                        .await
                    {
                        Ok(_) => {}
                        Err(reason) => panic!("{}: signal child: {reason:?}", value.label),
                    }
                    let (child_outcome,) = ctx.wait_all((pending,)).await;
                    match child_outcome {
                        Ok(child) => Ok(child),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct ImportJob;

            #[horsies::workflow]
            impl DurableFunction for ImportJob {
                const NAME: &'static str = "sig05_import_job";
                const VERSION: u16 = 1;
                type Input = ImportIn;
                type Output = Imported;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: ImportIn,
                ) -> Result<Imported, RunStop<NoError>> {
                    let cancel_input = Label {
                        label: child_label(&value.label, "cancel"),
                    };
                    let keep_input = Label {
                        label: child_label(&value.label, "keep"),
                    };
                    let waited_input = Label {
                        label: child_label(&value.label, "waited"),
                    };
                    match value.child_form {
                        ChildForm::Durable => {
                            let _cancel = ctx
                                .start_child(
                                    ChildDurable::child_call(cancel_input),
                                    ChildAtParentEnd::Cancel,
                                )
                                .await;
                            let _keep = ctx
                                .start_child(
                                    ChildDurable::child_call(keep_input),
                                    ChildAtParentEnd::KeepRunning,
                                )
                                .await;
                            if value.accepting {
                                let waited = ctx
                                    .start_child(
                                        ChildDurable::child_call(waited_input),
                                        ChildAtParentEnd::Cancel,
                                    )
                                    .await;
                                match ctx
                                    .wait_first((EndRequest::arrival(), waited), ACCEPT_WINDOW)
                                    .await
                                {
                                    FirstOf2::First(requested) => {
                                        match ctx
                                            .run_step(Flush::step_call(Label {
                                                label: value.label.clone(),
                                            }))
                                            .await
                                        {
                                            Ok(_) => return Err(requested.end_run_cancelled()),
                                            Err(failure) => return Err(failure.into()),
                                        }
                                    }
                                    FirstOf2::Second(Ok(_)) => {
                                        return Ok(Imported { label: value.label });
                                    }
                                    FirstOf2::Second(Err(failure)) => return Err(failure.into()),
                                    FirstOf2::TimeReached(_) => panic!(
                                        "{}: neither an end request nor the child came",
                                        value.label
                                    ),
                                }
                            }
                            match ctx.run_child(ChildDurable::child_call(waited_input)).await {
                                Ok(_) => Ok(Imported { label: value.label }),
                                Err(failure) => Err(failure.into()),
                            }
                        }
                        ChildForm::Graph => {
                            let _cancel = ctx
                                .start_child(
                                    ChildGraph::child_call(cancel_input),
                                    ChildAtParentEnd::Cancel,
                                )
                                .await;
                            let _keep = ctx
                                .start_child(
                                    ChildGraph::child_call(keep_input),
                                    ChildAtParentEnd::KeepRunning,
                                )
                                .await;
                            match ctx.run_child(ChildGraph::child_call(waited_input)).await {
                                Ok(_) => Ok(Imported { label: value.label }),
                                Err(failure) => Err(failure.into()),
                            }
                        }
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<ChildStep>()
                    .task::<Flush>()
                    .durable_function::<ImportJob>()
                    .durable_function::<ChildDurable>()
                    .durable_function::<SignalChild>()
                    .durable_function::<SignalParent>()
                    .graph::<ChildGraph>()
            }

            pub fn import_call(
                input: ImportIn,
            ) -> DurableFunctionCall<ImportIn, Imported, NoError> {
                ImportJob::call(input)
            }

            pub fn child_graph_call(input: Label) -> GraphCall<Label, Done> {
                ChildGraph::call(input)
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
        Mode::SharedThread => panic!("SIG-05 runs on isolated and shared_async seats"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    let spec = || SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS_PER_SHARED_PROCESS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new(format!("sig05-{}", mode.name()))
        .isolated(horsies::IsolatedProcesses::new(ISOLATED_PROCESSES))
        .shared_async(horsies::SharedAsyncProcesses::new(spec()))
        .shared_thread(horsies::SharedThreadProcesses::new(spec()))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

use horsies::SharedProcessSpec;

pub fn import_call(
    mode: Mode,
    input: ImportIn,
) -> DurableFunctionCall<ImportIn, Imported, NoError> {
    match mode {
        Mode::Isolated => isolated::import_call(input),
        Mode::SharedAsync => shared_async::import_call(input),
        Mode::SharedThread => panic!("SIG-05 runs on isolated and shared_async seats"),
    }
}

pub type ImportRef = DurableRunRef<ImportIn, Imported, NoError>;
pub type ChildDurableRef = DurableRunRef<Label, Done, NoError>;
pub type ChildGraphRef = GraphRunRef<Label, Done>;

pub fn import_ref(id: horsies::WorkflowRunId) -> ImportRef {
    isolated::ImportJob::ref_of(id)
}

pub fn child_durable_ref(id: horsies::WorkflowRunId) -> ChildDurableRef {
    isolated::ChildDurable::ref_of(id)
}

pub fn child_graph_ref(id: horsies::WorkflowRunId) -> ChildGraphRef {
    isolated::ChildGraph::ref_of(id)
}

pub fn child_durable_definition() -> horsies::DefinitionRef<ChildDurableRef> {
    isolated::ChildDurable::definition()
}

pub fn signal_parent_call(
    mode: Mode,
    input: Label,
) -> DurableFunctionCall<Label, ChildSignalOut, NoError> {
    match mode {
        Mode::Isolated => isolated::SignalParent::call(input),
        Mode::SharedAsync => shared_async::SignalParent::call(input),
        Mode::SharedThread => panic!("SIG-05 runs on isolated and shared_async seats"),
    }
}

pub type SignalChildRef = DurableRunRef<Label, ChildSignalOut, NoError>;

pub fn signal_child_ref(id: horsies::WorkflowRunId) -> SignalChildRef {
    isolated::SignalChild::ref_of(id)
}

pub fn signal_child_definition() -> horsies::DefinitionRef<SignalChildRef> {
    isolated::SignalChild::definition()
}

pub fn child_graph_definition() -> horsies::DefinitionRef<ChildGraphRef> {
    isolated::ChildGraph::definition()
}
