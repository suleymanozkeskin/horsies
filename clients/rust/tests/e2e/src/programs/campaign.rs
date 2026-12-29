//! Scenario CMP-06: campaign launch.
//!
//! Durable `launch_campaign` starts four child workflow runs and returns. Each child holds in its first step or node at
//! the gate `wave:<label>`:
//! - `send_wave` (durable) and `wave_report` (graph) start with `KEEP_RUNNING` and a step end hook `record_child_end`;
//! - `audit_wave` (durable) and `audit_report` (graph) start with `CANCEL`.
//!
//! The step `announce` of the parent waits at the gate `announce:<campaign>`, so the harness sees every child stand at
//! its gate before the parent returns. The gated bodies end at the first stop request.

use perennial::{
    AllOf, Attempt, AttemptStop, ChildAtParentEnd, DefinitionRef, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, EndHook, Execution, Graph,
    GraphBuilder, GraphEnd, GraphRunRef, GraphSpec, NoError, RunStop, StepEnd, StepEndHookInput,
    StopRequestAnswer, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    sets::{DurableChildEndReason, GraphChildEndReason},
    wait_first,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, BodyAttempt, LedgerError, StoppableGateAnswer};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only,
};
use crate::selection::Mode;

pub const ISOLATED_PROCESSES: u32 = 8;
pub const CAMPAIGN_ID: &str = "c1";
pub const WAVE_LABELS: [&str; 4] = ["send", "report", "audit", "audit_report"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Campaign {
    pub campaign_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Launched {
    pub campaign_id: String,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookDone {
    pub hook: String,
}

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

/// The business key of one step end hook run: the step of the parent and the child that it released.
pub fn hook_key(step: u32, child: &str) -> String {
    format!("{step}|CHILD_KEPT_RUNNING|{child}")
}

fn ledger_defect(body: &str, key: &str, error: &LedgerError) -> ! {
    panic!("{body} {key}: the ledger failed: {error}")
}

async fn gated_body(
    stage: &str,
    attempt: Attempt,
    value: Label,
) -> Result<Done, AttemptStop<NoError>> {
    let key = value.label;
    let facts = BodyAttempt::of_attempt(&attempt);
    if let Err(error) = ledger::record_start(stage, &key, &facts).await {
        ledger_defect(stage, &key, &error);
    }
    let stop_requested = || matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
    match ledger::wait_gate_or_stop(&gate_name(stage, &key), stop_requested).await {
        Ok(StoppableGateAnswer::Open) => {}
        Ok(StoppableGateAnswer::Stopped(_)) => {
            return Ok(Done {
                stage: stage.to_owned(),
                label: key,
            });
        }
        Ok(StoppableGateAnswer::TimedOut(closed)) => {
            panic!("{stage} {key}: the gate {} was never opened", closed.gate)
        }
        Err(error) => ledger_defect(stage, &key, &error),
    }
    if let Err(error) = ledger::apply_effect(stage, &key, &facts).await {
        ledger_defect(stage, &key, &error);
    }
    Ok(Done {
        stage: stage.to_owned(),
        label: key,
    })
}

async fn run_hook<N: std::fmt::Debug>(
    attempt: Attempt,
    input: StepEndHookInput<Label, Done, NoError, N>,
) -> Result<HookDone, AttemptStop<NoError>> {
    let child = match input.end {
        StepEnd::ChildKeptRunning { child, .. } => child,
        other => panic!("cmp06_record_child_end: a step that was not released: {other:?}"),
    };
    let key = hook_key(input.step, &child.to_string());
    start_only("hook_record", &key, &attempt).await;
    apply("hook_record", &key, &attempt).await;
    Ok(HookDone { hook: key })
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct WaveStep;

            #[perennial::task]
            impl Task for WaveStep {
                const NAME: &'static str = "cmp06_wave_step";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    gated_body("wave", attempt, value).await
                }
            }

            pub struct WaveNode;

            #[perennial::task]
            impl Task for WaveNode {
                const NAME: &'static str = "cmp06_wave_node";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    gated_body("wave", attempt, value).await
                }
            }

            pub struct AnnounceStep;

            #[perennial::task]
            impl Task for AnnounceStep {
                const NAME: &'static str = "cmp06_announce";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    gated_body("announce", attempt, value).await
                }
            }

            pub struct SideStep;

            #[perennial::task]
            impl Task for SideStep {
                const NAME: &'static str = "cmp06_side";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    gated_body("side", attempt, value).await
                }
            }

            pub struct RaceA;

            #[perennial::task]
            impl Task for RaceA {
                const NAME: &'static str = "cmp06_race_a";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    gated_body("race_a", attempt, value).await
                }
            }

            pub struct RaceB;

            #[perennial::task]
            impl Task for RaceB {
                const NAME: &'static str = "cmp06_race_b";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    gated_body("race_b", attempt, value).await
                }
            }

            /// Starts two gated steps, waits for the first, and returns while the other stands at its gate.
            pub struct RaceReturn;

            #[perennial::workflow]
            impl DurableFunction for RaceReturn {
                const NAME: &'static str = "cmp06_race_return";
                const VERSION: u16 = 1;
                type Input = Campaign;
                type Output = Launched;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Campaign,
                ) -> Result<Launched, RunStop<NoError>> {
                    let label = Label {
                        label: value.campaign_id.clone(),
                    };
                    let first = ctx.start_step(RaceA::step_call(label.clone())).await;
                    let second = ctx.start_step(RaceB::step_call(label)).await;
                    wait_first!(ctx, until = WORKFLOW_DEADLINE, {
                        _race_a = first => {},
                        _race_b = second => {},
                        timeout => {},
                    });
                    Ok(Launched {
                        campaign_id: value.campaign_id,
                    })
                }
            }

            /// The hook task that the registered definitions hold; its input type is the durable child hook input.
            pub struct RecordChildEnd;

            #[perennial::task]
            impl Task for RecordChildEnd {
                const NAME: &'static str = "cmp06_record_child_end";
                type Input = StepEndHookInput<Label, Done, NoError, DurableChildEndReason>;
                type Output = HookDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: StepEndHookInput<Label, Done, NoError, DurableChildEndReason>,
                ) -> Result<HookDone, AttemptStop<NoError>> {
                    run_hook(attempt, value).await
                }
            }

            /// The same hook task under its graph child hook input, for the typed definition reference of a graph
            /// child's end hook. The definitions register only `RecordChildEnd`: a released hook carries no reason.
            pub struct RecordChildEndGraph;

            #[perennial::task]
            impl Task for RecordChildEndGraph {
                const NAME: &'static str = "cmp06_record_child_end";
                type Input = StepEndHookInput<Label, Done, NoError, GraphChildEndReason>;
                type Output = HookDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: StepEndHookInput<Label, Done, NoError, GraphChildEndReason>,
                ) -> Result<HookDone, AttemptStop<NoError>> {
                    run_hook(attempt, value).await
                }
            }

            pub struct SendWave;

            #[perennial::workflow]
            impl DurableFunction for SendWave {
                const NAME: &'static str = "cmp06_send_wave";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    Ok(ctx.run_step(WaveStep::step_call(value)).await?)
                }
            }

            pub struct AuditWave;

            #[perennial::workflow]
            impl DurableFunction for AuditWave {
                const NAME: &'static str = "cmp06_audit_wave";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    Ok(ctx.run_step(WaveStep::step_call(value)).await?)
                }
            }

            pub struct WaveReport;

            #[perennial::workflow]
            impl Graph for WaveReport {
                const NAME: &'static str = "cmp06_wave_report";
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
                    let wave = g.task("wave", WaveNode::node_call(value));
                    g.end(&wave, AllOf::new().completed(&wave))
                }
            }

            pub struct AuditReport;

            #[perennial::workflow]
            impl Graph for AuditReport {
                const NAME: &'static str = "cmp06_audit_report";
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
                    let wave = g.task("wave", WaveNode::node_call(value));
                    g.end(&wave, AllOf::new().completed(&wave))
                }
            }

            pub struct LaunchCampaign;

            #[perennial::workflow]
            impl DurableFunction for LaunchCampaign {
                const NAME: &'static str = "cmp06_launch_campaign";
                const VERSION: u16 = 1;
                type Input = Campaign;
                type Output = Launched;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Campaign,
                ) -> Result<Launched, RunStop<NoError>> {
                    let durable_hook =
                        EndHook::task::<HookDone, NoError>(RecordChildEnd::definition(), None);
                    let _send = ctx
                        .start_child_with_end_hooks(
                            SendWave::child_call(Label {
                                label: "send".to_owned(),
                            }),
                            ChildAtParentEnd::KeepRunning,
                            [durable_hook],
                        )
                        .await;
                    let graph_hook =
                        EndHook::task::<HookDone, NoError>(RecordChildEndGraph::definition(), None);
                    let _report = ctx
                        .start_child_with_end_hooks(
                            WaveReport::child_call(Label {
                                label: "report".to_owned(),
                            }),
                            ChildAtParentEnd::KeepRunning,
                            [graph_hook],
                        )
                        .await;
                    let _audit = ctx
                        .start_child(
                            AuditWave::child_call(Label {
                                label: "audit".to_owned(),
                            }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let _audit_report = ctx
                        .start_child(
                            AuditReport::child_call(Label {
                                label: "audit_report".to_owned(),
                            }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    // `side` is open when the body returns: nothing waits for it.
                    let _side = ctx
                        .start_step(SideStep::step_call(Label {
                            label: value.campaign_id.clone(),
                        }))
                        .await;
                    let _announced = ctx
                        .run_step(AnnounceStep::step_call(Label {
                            label: value.campaign_id.clone(),
                        }))
                        .await?;
                    Ok(Launched {
                        campaign_id: value.campaign_id,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<WaveStep>()
                    .task::<WaveNode>()
                    .task::<AnnounceStep>()
                    .task::<SideStep>()
                    .task::<RaceA>()
                    .task::<RaceB>()
                    .task::<RecordChildEnd>()
                    .durable_function::<RaceReturn>()
                    .durable_function::<LaunchCampaign>()
                    .durable_function::<SendWave>()
                    .durable_function::<AuditWave>()
                    .graph::<WaveReport>()
                    .graph::<AuditReport>()
            }

            pub fn launch_call(
                input: Campaign,
            ) -> DurableFunctionCall<Campaign, Launched, NoError> {
                LaunchCampaign::call(input)
            }

            pub fn send_definition() -> DefinitionRef<DurableRunRef<Label, Done, NoError>> {
                SendWave::definition()
            }

            pub fn audit_definition() -> DefinitionRef<DurableRunRef<Label, Done, NoError>> {
                AuditWave::definition()
            }

            pub fn report_definition() -> DefinitionRef<GraphRunRef<Label, Done>> {
                WaveReport::definition()
            }

            pub fn audit_report_definition() -> DefinitionRef<GraphRunRef<Label, Done>> {
                AuditReport::definition()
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
        Mode::SharedThread => panic!("CMP-06 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("cmp06-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn launch_call(
    mode: Mode,
    input: Campaign,
) -> DurableFunctionCall<Campaign, Launched, NoError> {
    match mode {
        Mode::Isolated => isolated::launch_call(input),
        Mode::SharedAsync => shared_async::launch_call(input),
        Mode::SharedThread => panic!("CMP-06 runs on async bodies (isolated and shared_async)"),
    }
}

pub type LaunchRef = DurableRunRef<Campaign, Launched, NoError>;
pub type WaveDurableRef = DurableRunRef<Label, Done, NoError>;
pub type WaveGraphRef = GraphRunRef<Label, Done>;

pub fn launch_ref(id: perennial::WorkflowRunId) -> LaunchRef {
    isolated::LaunchCampaign::ref_of(id)
}

pub fn send_ref(id: perennial::WorkflowRunId) -> WaveDurableRef {
    isolated::SendWave::ref_of(id)
}

pub fn audit_ref(id: perennial::WorkflowRunId) -> WaveDurableRef {
    isolated::AuditWave::ref_of(id)
}

pub fn report_ref(id: perennial::WorkflowRunId) -> WaveGraphRef {
    isolated::WaveReport::ref_of(id)
}

pub fn audit_report_ref(id: perennial::WorkflowRunId) -> WaveGraphRef {
    isolated::AuditReport::ref_of(id)
}

pub fn send_definition(mode: Mode) -> DefinitionRef<WaveDurableRef> {
    match mode {
        Mode::Isolated => isolated::send_definition(),
        Mode::SharedAsync => shared_async::send_definition(),
        Mode::SharedThread => panic!("CMP-06 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn audit_definition(mode: Mode) -> DefinitionRef<WaveDurableRef> {
    match mode {
        Mode::Isolated => isolated::audit_definition(),
        Mode::SharedAsync => shared_async::audit_definition(),
        Mode::SharedThread => panic!("CMP-06 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn report_definition(mode: Mode) -> DefinitionRef<WaveGraphRef> {
    match mode {
        Mode::Isolated => isolated::report_definition(),
        Mode::SharedAsync => shared_async::report_definition(),
        Mode::SharedThread => panic!("CMP-06 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn audit_report_definition(mode: Mode) -> DefinitionRef<WaveGraphRef> {
    match mode {
        Mode::Isolated => isolated::audit_report_definition(),
        Mode::SharedAsync => shared_async::audit_report_definition(),
        Mode::SharedThread => panic!("CMP-06 runs on async bodies (isolated and shared_async)"),
    }
}

pub type GatedTaskRef = TaskRunRef<Label, Done, NoError>;

pub fn race_call(mode: Mode, input: Campaign) -> DurableFunctionCall<Campaign, Launched, NoError> {
    match mode {
        Mode::Isolated => isolated::RaceReturn::call(input),
        Mode::SharedAsync => shared_async::RaceReturn::call(input),
        Mode::SharedThread => panic!("CMP-06 runs on async bodies (isolated and shared_async)"),
    }
}

/// The ref of a task run of `side`, on any seat kind: the name and the types are the same.
pub fn side_ref(id: perennial::TaskRunId) -> GatedTaskRef {
    isolated::SideStep::ref_of(id)
}

pub fn race_b_ref(id: perennial::TaskRunId) -> GatedTaskRef {
    isolated::RaceB::ref_of(id)
}
