//! Scenario ADP-24: the feature surface.
//!
//! Tasks:
//! - `surface_echo(Label)` answers `Done`.
//! - `surface_decline(Label)` returns the declared error `Declined`.
//! - `surface_pub_task(Label)` waits at the gate `surface_pub_task:<label>`, publishes the value `PUB` and answers `Done`.
//! - `surface_origin_task(OriginIn)` answers its text fields as `OriginOut`.
//! - `surface_commands(CommandIn)` issues `attempt.app()` commands and answers `CommandReport`.
//!
//! Workflows:
//! - `surface_graph(Label)` builds one task node with the origin and root origin that the builder reads (`origin()`,
//!   `root_origin()`).
//! - `surface_quick(Label)` answers `Done`.
//! - `surface_versioned(Label)` versions 1 and 2 wait for the signal `Go` and answer `Versioned` with the code version.
//! - `surface_quarantine(Label)` raises on every wake-up, so the run quarantines with `WORKFLOW_CODE_RAISED`.
//! - `surface_publisher(Label)` publishes `PUB` one, waits for the signal `Go`, publishes `PUB` two and answers `Done`.
//! - `surface_flow(Label)` uses the durable context calls: keyed sends, a state read of a task run, its own origins,
//!   `ChangeOf.end` of a task run and of a graph run, a task cancel and a fail of a workflow run.
//! - `surface_admin_flow(Label)` uses `ctx.move_to_version` and `ctx.unblock`.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, CancelScope, ChangeOf, CommandApplied,
    CommandOutcome, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec,
    KeyedSent, MatchKeyRequired, NoError, Once, Origin, PerennialError, PublishedValue,
    QuarantineId, RequestEndOutcome, RunStop, RunningSteps, Signal, StartOutcome, StepError, Task,
    TaskCall, TaskRunRef, TaskSpec, VersionMoveOutcome, Worker, WorkflowContext, WorkflowRunId,
    sets::TaskRunEndReason,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, mixed_worker, wait_at_gate,
};

pub const SIGNAL_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const END_REQUEST_WINDOW: Duration = Duration::from_secs(5);
pub const ISO_PROCESSES: u32 = 1;
pub const SHARED_SEATS: u32 = 8;

pub const GO: Signal<GoPayload, Infallible, MatchKeyRequired> =
    Signal::new("surface_go", 4).match_key_required();
pub const PUB: PublishedValue<String> = PublishedValue::new("surface_pub");

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoPayload {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowInput {
    pub label: String,
    pub fail_run_id: String,
    pub graph_run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminInput {
    pub label: String,
    pub quarantine_run_id: String,
    pub quarantine_id: String,
    pub move_run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Versioned {
    pub label: String,
    pub version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginIn {
    pub label: String,
    pub origin: String,
    pub root_origin: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginOut {
    pub label: String,
    pub origin: String,
    pub root_origin: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowOut {
    pub first_send: String,
    pub second_send: String,
    pub conflict_send: String,
    pub first_run_id: String,
    pub second_run_id: String,
    pub conflict_run_id: String,
    pub task_state: String,
    pub origin: String,
    pub root_origin: String,
    pub task_end: String,
    pub graph_end: String,
    pub cancel_result: String,
    pub cancelled_end: String,
    pub fail_result: String,
    pub fail_run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminOut {
    pub unblock_result: String,
    pub cancel_after_unblock: String,
    pub move_result: String,
    pub move_run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandIn {
    pub quarantine_run_id: String,
    pub quarantine_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandReport {
    pub cancel_task: String,
    pub cancel_workflow: String,
    pub pause: String,
    pub resume: String,
    pub unblock: String,
    pub fail: String,
    pub request_end: String,
    pub move_to_version: String,
    pub moved_run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum SurfaceDeclined {
    #[perennial(code = "SURFACE_DECLINED")]
    Declined { label: String },
}

pub fn pub_gate(label: &str) -> String {
    format!("surface_pub_task:{label}")
}

pub fn origin_text(origin: &Origin) -> String {
    match origin {
        Origin::SentByCaller => "SentByCaller()".to_owned(),
        Origin::ScheduledFire {
            schedule,
            fire_time,
        } => format!(
            "ScheduledFire(schedule={schedule}, fire_time={})",
            fire_time.to_rfc3339()
        ),
        Origin::SentByRun { run_id: run, step } => format!(
            "SentByRun(run={run}, step={})",
            step.map_or_else(|| "None".to_owned(), |number| format!("Some({number})"))
        ),
        Origin::RerunOf { source } => format!("RerunOf(source={source})"),
        Origin::EndHookOf { run_id: run, step } => format!(
            "EndHookOf(run={run}, step={})",
            step.map_or_else(|| "None".to_owned(), |number| format!("Some({number})"))
        ),
    }
}

fn command_text<N: std::fmt::Debug>(outcome: CommandOutcome<N>) -> String {
    match outcome {
        CommandOutcome::Applied { .. } => "Applied".to_owned(),
        CommandOutcome::AlreadyInTargetState => "AlreadyInTargetState".to_owned(),
        CommandOutcome::NotApplied(reason) => format!("NotApplied:{reason:?}"),
        CommandOutcome::MaybeApplied(_) => "MaybeApplied".to_owned(),
    }
}

fn recorded_command_text(outcome: Result<CommandApplied, impl std::fmt::Debug>) -> String {
    match outcome {
        Ok(CommandApplied::Applied { .. }) => "Applied".to_owned(),
        Ok(CommandApplied::AlreadyInTargetState) => "AlreadyInTargetState".to_owned(),
        Err(reason) => format!("NotApplied:{reason:?}"),
    }
}

pub struct SurfaceEcho;

#[perennial::task]
impl Task for SurfaceEcho {
    const NAME: &'static str = "surface_echo";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        if value.label.starts_with("batch-") {
            let gate = format!("surface_echo:{}", value.label);
            wait_at_gate("surface_echo", &value.label, &gate).await;
        }
        Ok(Done { label: value.label })
    }
}

pub struct SurfaceDecline;

#[perennial::task]
impl Task for SurfaceDecline {
    const NAME: &'static str = "surface_decline";
    type Input = Label;
    type Output = Done;
    type Error = SurfaceDeclined;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<SurfaceDeclined>> {
        Err(AttemptStop::Failed(SurfaceDeclined::Declined {
            label: value.label,
        }))
    }
}

pub struct SurfacePubTask;

#[perennial::task]
impl Task for SurfacePubTask {
    const NAME: &'static str = "surface_pub_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).publish(PUB)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        wait_at_gate("surface_pub_task", &value.label, &pub_gate(&value.label)).await;
        attempt.publish(PUB, value.label.clone()).await;
        Ok(Done { label: value.label })
    }
}

pub struct SurfaceOriginTask;

#[perennial::task]
impl Task for SurfaceOriginTask {
    const NAME: &'static str = "surface_origin_task";
    type Input = OriginIn;
    type Output = OriginOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: OriginIn) -> Result<OriginOut, AttemptStop<NoError>> {
        Ok(OriginOut {
            label: value.label,
            origin: value.origin,
            root_origin: value.root_origin,
        })
    }
}

pub struct SurfaceGraph;

#[perennial::workflow]
impl Graph for SurfaceGraph {
    const NAME: &'static str = "surface_graph";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = OriginOut;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            Label {
                label: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<OriginOut> {
        let node = g.task(
            "origin",
            SurfaceOriginTask::node_call(OriginIn {
                label: value.label,
                origin: origin_text(g.origin()),
                root_origin: origin_text(g.root_origin()),
            }),
        );
        g.end(&node, AllOf::new().completed(&node))
    }
}

pub struct SurfaceQuick;

#[perennial::workflow]
impl DurableFunction for SurfaceQuick {
    const NAME: &'static str = "surface_quick";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        Ok(Done { label: value.label })
    }
}

pub struct SurfaceVersioned1;

#[perennial::workflow]
impl DurableFunction for SurfaceVersioned1 {
    const NAME: &'static str = "surface_versioned";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Versioned;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(GO)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Versioned, RunStop<NoError>> {
        match ctx
            .wait(GO.arrival_matching(&value.label), SIGNAL_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(_) => Ok(Versioned {
                label: value.label,
                version: 1,
            }),
            BoundedWaitAnswer::TimeReached(_) => panic!("{}: no Go within the window", value.label),
        }
    }
}

pub struct SurfaceVersioned2;

#[perennial::workflow]
impl DurableFunction for SurfaceVersioned2 {
    const NAME: &'static str = "surface_versioned";
    const VERSION: u16 = 2;
    type Input = Label;
    type Output = Versioned;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(GO)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Versioned, RunStop<NoError>> {
        match ctx
            .wait(GO.arrival_matching(&value.label), SIGNAL_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(_) => Ok(Versioned {
                label: value.label,
                version: 2,
            }),
            BoundedWaitAnswer::TimeReached(_) => panic!("{}: no Go within the window", value.label),
        }
    }
}

pub struct SurfaceQuarantine;

#[perennial::workflow]
impl DurableFunction for SurfaceQuarantine {
    const NAME: &'static str = "surface_quarantine";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        panic!("surface_quarantine {}: deliberate fault", value.label);
    }
}

pub struct SurfacePublisher;

#[perennial::workflow]
impl DurableFunction for SurfacePublisher {
    const NAME: &'static str = "surface_publisher";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(GO)
            .publish(PUB)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        ctx.publish(PUB, "one".to_owned()).await;
        match ctx
            .wait(GO.arrival_matching(&value.label), SIGNAL_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(_) => {}
            BoundedWaitAnswer::TimeReached(_) => panic!("{}: no Go within the window", value.label),
        }
        ctx.publish(PUB, "two".to_owned()).await;
        Ok(Done { label: value.label })
    }
}

pub struct SurfaceFlow;

#[perennial::workflow]
impl DurableFunction for SurfaceFlow {
    const NAME: &'static str = "surface_flow";
    const VERSION: u16 = 1;
    type Input = FlowInput;
    type Output = FlowOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SurfaceEcho::definition())
            .other_target(SurfaceGraph::definition())
            .other_target(SurfaceVersioned1::definition())
            .other_target(SurfaceVersioned2::definition())
    }

    async fn run(ctx: WorkflowContext, value: FlowInput) -> Result<FlowOut, RunStop<NoError>> {
        let origin = origin_text(ctx.origin());
        let root_origin = origin_text(ctx.root_origin());
        let key = Once::forever(format!("surface-key-{}", value.label));
        let first = match ctx
            .send_keyed(
                SurfaceEcho::call(Label {
                    label: format!("{}:a", value.label),
                }),
                key.clone(),
            )
            .await
        {
            Ok(KeyedSent::Sent(sent)) => sent.run,
            other => panic!("first keyed send answered {other:?}"),
        };
        let second = match ctx
            .send_keyed(
                SurfaceEcho::call(Label {
                    label: format!("{}:a", value.label),
                }),
                key.clone(),
            )
            .await
        {
            Ok(KeyedSent::AlreadySent(already)) => already.run,
            other => panic!("replayed keyed send answered {other:?}"),
        };
        let conflict = match ctx
            .send_keyed(
                SurfaceEcho::call(Label {
                    label: format!("{}:b", value.label),
                }),
                key,
            )
            .await
        {
            Ok(KeyedSent::KeyConflict(conflict)) => conflict.run,
            other => panic!("conflicting keyed send answered {other:?}"),
        };
        let state = match ctx.state(&first).await {
            Ok(state) => format!("{}:{}", state.task_name, state.state),
            Err(reason) => panic!("ctx.state of a task run answered {reason:?}"),
        };
        let task_end = match ctx.wait(ChangeOf::end(&first), SIGNAL_WINDOW).await {
            BoundedWaitAnswer::Member(Ok(perennial::RunEndAnswer::Ended(Ok(Done { label })))) => {
                format!("Completed:{label}")
            }
            other => panic!("ChangeOf.end of a task run answered {other:?}"),
        };
        let parsed_graph: WorkflowRunId = value
            .graph_run_id
            .parse()
            .unwrap_or_else(|error| panic!("the graph target id did not parse: {error:?}"));
        let graph_run = SurfaceGraph::ref_of(parsed_graph);
        let graph_end = match ctx.wait(ChangeOf::end(&graph_run), SIGNAL_WINDOW).await {
            BoundedWaitAnswer::Member(Ok(perennial::RunEndAnswer::Ended(Ok(OriginOut {
                label,
                ..
            })))) => {
                format!("Completed:{label}")
            }
            other => panic!("ChangeOf.end of a graph run answered {other:?}"),
        };
        let slow = match ctx
            .send(
                SurfaceEcho::call(Label {
                    label: format!("{}:slow", value.label),
                })
                .delay(Duration::from_secs(300)),
            )
            .await
        {
            Ok(sent) => sent.run,
            Err(reason) => panic!("ctx.send of the slow task answered {reason:?}"),
        };
        let cancelled = match ctx
            .cancel(&slow, CancelScope::StopIfRunning, "surface: cancel")
            .await
        {
            Ok(CommandApplied::Applied { .. }) => "Applied".to_owned(),
            other => panic!("ctx.cancel of a task answered {other:?}"),
        };
        let cancelled_end = match ctx.wait(ChangeOf::end(&slow), SIGNAL_WINDOW).await {
            BoundedWaitAnswer::Member(Ok(perennial::RunEndAnswer::Ended(Err(
                StepError::NotCompleted(not_completed),
            )))) => match not_completed.reason {
                TaskRunEndReason::Cancelled(reason) => format!("Cancelled:{}", reason.code),
                other => panic!("end of the cancelled task answered {other:?}"),
            },
            other => panic!("ChangeOf.end of the cancelled task answered {other:?}"),
        };
        let parsed_fail: WorkflowRunId = value
            .fail_run_id
            .parse()
            .unwrap_or_else(|error| panic!("the fail target id did not parse: {error:?}"));
        let fail_run = SurfaceVersioned1::ref_of(parsed_fail);
        let fail_result = match ctx
            .fail(&fail_run, RunningSteps::StopRunningSteps, "surface: fail")
            .await
        {
            Ok(CommandApplied::Applied { .. }) => "Applied".to_owned(),
            other => panic!("ctx.fail answered {other:?}"),
        };
        Ok(FlowOut {
            first_send: format!("Sent:{}", first.id()),
            second_send: format!("Sent:{}", second.id()),
            conflict_send: format!("KeyConflict:{}", conflict.id()),
            first_run_id: first.id().to_string(),
            second_run_id: second.id().to_string(),
            conflict_run_id: conflict.id().to_string(),
            task_state: state,
            origin,
            root_origin,
            task_end,
            graph_end,
            cancel_result: cancelled,
            cancelled_end,
            fail_result,
            fail_run_id: fail_run.id().to_string(),
        })
    }
}

pub struct SurfaceAdminFlow;

#[perennial::workflow]
impl DurableFunction for SurfaceAdminFlow {
    const NAME: &'static str = "surface_admin_flow";
    const VERSION: u16 = 1;
    type Input = AdminInput;
    type Output = AdminOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SurfaceQuarantine::definition())
            .other_target(SurfaceVersioned1::definition())
            .other_target(SurfaceVersioned2::definition())
    }

    async fn run(ctx: WorkflowContext, value: AdminInput) -> Result<AdminOut, RunStop<NoError>> {
        let parsed_run: WorkflowRunId = value
            .quarantine_run_id
            .parse()
            .unwrap_or_else(|error| panic!("the quarantine target id did not parse: {error:?}"));
        let parsed_quarantine: QuarantineId = value
            .quarantine_id
            .parse()
            .unwrap_or_else(|error| panic!("the quarantine id did not parse: {error:?}"));
        let child = SurfaceQuarantine::ref_of(parsed_run);
        let unblocked = recorded_command_text(
            ctx.unblock(&child, &parsed_quarantine, "surface: unblock")
                .await,
        );
        if unblocked != "Applied" {
            panic!("ctx.unblock answered {unblocked}");
        }
        let cancel_text = recorded_command_text(
            ctx.cancel(
                &child,
                RunningSteps::LetRunningStepsFinish,
                "surface: end the child",
            )
            .await,
        );
        let parsed_move: WorkflowRunId = value
            .move_run_id
            .parse()
            .unwrap_or_else(|error| panic!("the move target id did not parse: {error:?}"));
        let move_run = SurfaceVersioned1::ref_of(parsed_move);
        match ctx.move_to_version(&move_run, 2, "surface: move").await {
            Ok(_moved) => {}
            Err(reason) => panic!("ctx.move_to_version answered {reason:?}"),
        }
        Ok(AdminOut {
            unblock_result: unblocked,
            cancel_after_unblock: cancel_text,
            move_result: "VersionMoveRecorded".to_owned(),
            move_run_id: move_run.id().to_string(),
        })
    }
}

pub struct SurfaceCommands;

#[perennial::task]
impl Task for SurfaceCommands {
    const NAME: &'static str = "surface_commands";
    type Input = CommandIn;
    type Output = CommandReport;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(
        attempt: Attempt,
        value: CommandIn,
    ) -> Result<CommandReport, AttemptStop<NoError>> {
        let app = attempt.app();
        let slow = match app
            .send(
                SurfaceEcho::call(Label {
                    label: format!("{}:slow", value.quarantine_run_id),
                })
                .delay(Duration::from_secs(300)),
            )
            .await
        {
            perennial::SendOutcome::Sent(sent) => sent.run,
            other => panic!("attempt.app.send answered {other:?}"),
        };
        let cancel_task = command_text(
            app.cancel(&slow, CancelScope::StopIfRunning, "surface")
                .await,
        );
        let cancel_run = match app
            .start(SurfaceVersioned1::call(Label {
                label: format!("{}:cancel", value.quarantine_run_id),
            }))
            .await
        {
            StartOutcome::Started(started) => started.run,
            other => panic!("attempt.app.start for the cancel target answered {other:?}"),
        };
        let cancel_workflow = command_text(
            app.cancel(&cancel_run, RunningSteps::StopRunningSteps, "surface")
                .await,
        );
        let pause_run = match app
            .start(SurfaceVersioned1::call(Label {
                label: format!("{}:pause", value.quarantine_run_id),
            }))
            .await
        {
            StartOutcome::Started(started) => started.run,
            other => panic!("attempt.app.start for the pause target answered {other:?}"),
        };
        let pause = command_text(app.pause(&pause_run, "surface: pause").await);
        let resume = command_text(app.resume(&pause_run, "surface: resume").await);
        let _cleanup = app
            .cancel(&pause_run, RunningSteps::LetRunningStepsFinish, "cleanup")
            .await;
        let fail_run = match app
            .start(SurfaceVersioned1::call(Label {
                label: format!("{}:fail", value.quarantine_run_id),
            }))
            .await
        {
            StartOutcome::Started(started) => started.run,
            other => panic!("attempt.app.start for the fail target answered {other:?}"),
        };
        let fail = command_text(
            app.fail(&fail_run, RunningSteps::StopRunningSteps, "surface: fail")
                .await,
        );
        let end_run = match app
            .start(SurfaceVersioned1::call(Label {
                label: format!("{}:end", value.quarantine_run_id),
            }))
            .await
        {
            StartOutcome::Started(started) => started.run,
            other => panic!("attempt.app.start for the end target answered {other:?}"),
        };
        let request_end = match app
            .request_end(&end_run, END_REQUEST_WINDOW, "surface: end")
            .await
        {
            RequestEndOutcome::EndRequestRecorded { .. } => "EndRequestRecorded".to_owned(),
            RequestEndOutcome::EarlierEndRequestKept { .. } => "EarlierEndRequestKept".to_owned(),
            RequestEndOutcome::NotApplied(reason) => format!("NotApplied:{reason:?}"),
            RequestEndOutcome::MaybeApplied(_) => "MaybeApplied".to_owned(),
        };
        let _cleanup = app
            .cancel(&end_run, RunningSteps::LetRunningStepsFinish, "cleanup")
            .await;
        let parsed_run: WorkflowRunId = value
            .quarantine_run_id
            .parse()
            .unwrap_or_else(|error| panic!("the quarantine run id did not parse: {error:?}"));
        let parsed_quarantine: QuarantineId = value
            .quarantine_id
            .parse()
            .unwrap_or_else(|error| panic!("the quarantine id did not parse: {error:?}"));
        let quarantine_ref = SurfaceQuarantine::ref_of(parsed_run);
        let unblock = command_text(
            app.unblock(&quarantine_ref, &parsed_quarantine, "surface: unblock")
                .await,
        );
        let move_run = match app
            .start(SurfaceVersioned1::call(Label {
                label: format!("{}:move", value.quarantine_run_id),
            }))
            .await
        {
            StartOutcome::Started(started) => started.run,
            other => panic!("attempt.app.start for the move target answered {other:?}"),
        };
        let move_to_version = match app.move_to_version(&move_run, 2, "surface: move").await {
            VersionMoveOutcome::VersionMoveRecorded(_) => "VersionMoveRecorded".to_owned(),
            VersionMoveOutcome::NotApplied(reason) => format!("NotApplied:{reason:?}"),
            VersionMoveOutcome::MaybeApplied(_) => "MaybeApplied".to_owned(),
        };
        Ok(CommandReport {
            cancel_task,
            cancel_workflow,
            pause,
            resume,
            unblock,
            fail,
            request_end,
            move_to_version,
            moved_run_id: move_run.id().to_string(),
        })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<SurfaceEcho>()
        .task::<SurfaceDecline>()
        .task::<SurfacePubTask>()
        .task::<SurfaceOriginTask>()
        .task::<SurfaceCommands>()
        .graph::<SurfaceGraph>()
        .durable_function::<SurfaceQuick>()
        .durable_function::<SurfaceVersioned1>()
        .durable_function::<SurfaceVersioned2>()
        .durable_function::<SurfaceQuarantine>()
        .durable_function::<SurfacePublisher>()
        .durable_function::<SurfaceFlow>()
        .durable_function::<SurfaceAdminFlow>()
}

pub fn worker() -> Worker {
    mixed_worker("surface-ops", ISO_PROCESSES)
}

pub fn echo_call(label: impl Into<String>) -> TaskCall<Label, Done, NoError> {
    SurfaceEcho::call(Label {
        label: label.into(),
    })
}

pub fn decline_call(label: impl Into<String>) -> TaskCall<Label, Done, SurfaceDeclined> {
    SurfaceDecline::call(Label {
        label: label.into(),
    })
}

pub fn pub_task_call(label: impl Into<String>) -> TaskCall<Label, Done, NoError> {
    SurfacePubTask::call(Label {
        label: label.into(),
    })
}

pub fn commands_call(input: CommandIn) -> TaskCall<CommandIn, CommandReport, NoError> {
    SurfaceCommands::call(input)
}

pub fn graph_call(label: impl Into<String>) -> GraphCall<Label, OriginOut> {
    SurfaceGraph::call(Label {
        label: label.into(),
    })
}

pub fn quick_call(label: impl Into<String>) -> DurableFunctionCall<Label, Done, NoError> {
    SurfaceQuick::call(Label {
        label: label.into(),
    })
}

pub fn versioned1_call(label: impl Into<String>) -> DurableFunctionCall<Label, Versioned, NoError> {
    SurfaceVersioned1::call(Label {
        label: label.into(),
    })
}

pub fn versioned2_call(label: impl Into<String>) -> DurableFunctionCall<Label, Versioned, NoError> {
    SurfaceVersioned2::call(Label {
        label: label.into(),
    })
}

pub fn quarantine_call(label: impl Into<String>) -> DurableFunctionCall<Label, Done, NoError> {
    SurfaceQuarantine::call(Label {
        label: label.into(),
    })
}

pub fn publisher_call(label: impl Into<String>) -> DurableFunctionCall<Label, Done, NoError> {
    SurfacePublisher::call(Label {
        label: label.into(),
    })
}

pub fn flow_call(input: FlowInput) -> DurableFunctionCall<FlowInput, FlowOut, NoError> {
    SurfaceFlow::call(input)
}

pub fn admin_flow_call(input: AdminInput) -> DurableFunctionCall<AdminInput, AdminOut, NoError> {
    SurfaceAdminFlow::call(input)
}

pub type EchoRef = TaskRunRef<Label, Done, NoError>;
pub type DeclineRef = TaskRunRef<Label, Done, SurfaceDeclined>;
pub type PubTaskRef = TaskRunRef<Label, Done, NoError>;
pub type CommandsRef = TaskRunRef<CommandIn, CommandReport, NoError>;
pub type GraphRef = GraphRunRef<Label, OriginOut>;
pub type QuickRef = DurableRunRef<Label, Done, NoError>;
pub type Versioned1Ref = DurableRunRef<Label, Versioned, NoError>;
pub type Versioned2Ref = DurableRunRef<Label, Versioned, NoError>;
pub type QuarantineRef = DurableRunRef<Label, Done, NoError>;
pub type PublisherRef = DurableRunRef<Label, Done, NoError>;
pub type FlowRef = DurableRunRef<FlowInput, FlowOut, NoError>;
pub type AdminRef = DurableRunRef<AdminInput, AdminOut, NoError>;

pub fn echo_ref(id: perennial::TaskRunId) -> EchoRef {
    SurfaceEcho::ref_of(id)
}

pub fn decline_ref(id: perennial::TaskRunId) -> DeclineRef {
    SurfaceDecline::ref_of(id)
}

pub fn pub_task_ref(id: perennial::TaskRunId) -> PubTaskRef {
    SurfacePubTask::ref_of(id)
}

pub fn commands_ref(id: perennial::TaskRunId) -> CommandsRef {
    SurfaceCommands::ref_of(id)
}

pub fn graph_ref(id: WorkflowRunId) -> GraphRef {
    SurfaceGraph::ref_of(id)
}

pub fn quick_ref(id: WorkflowRunId) -> QuickRef {
    SurfaceQuick::ref_of(id)
}

pub fn versioned1_ref(id: WorkflowRunId) -> Versioned1Ref {
    SurfaceVersioned1::ref_of(id)
}

pub fn versioned2_ref(id: WorkflowRunId) -> Versioned2Ref {
    SurfaceVersioned2::ref_of(id)
}

pub fn quarantine_ref(id: WorkflowRunId) -> QuarantineRef {
    SurfaceQuarantine::ref_of(id)
}

pub fn publisher_ref(id: WorkflowRunId) -> PublisherRef {
    SurfacePublisher::ref_of(id)
}

pub fn flow_ref(id: WorkflowRunId) -> FlowRef {
    SurfaceFlow::ref_of(id)
}

pub fn admin_flow_ref(id: WorkflowRunId) -> AdminRef {
    SurfaceAdminFlow::ref_of(id)
}
