//! Scenario HOK-01: order lifecycle notifications through end hooks.
//!
//! Graph `shipment` (nodes `label` and `dispatch`) has a run end hook task `notify_graph_end` (its first attempt
//! panics; retry on `UnhandledException`) and a node end hook task `notify_label` on `label` (it records its input and
//! panics: a hook failure). Durable function `order_flow` runs the step `charge` with a step end hook task
//! `notify_charge`, waits for a `Release` signal, and has two run end hooks: the durable function `audit_trail` and
//! the task `slow_hook`. `slow_hook` holds the one place of a `RunLimit(1, Refuse)` and stands at the gate `hook`
//! (retry on loss codes), so the end hook of a second order is refused.
//!
//! `order_flow` also starts the step `pack` (step end hook `notify_pack`); its body stands at a gate until a stop
//! request when `hold_pack` is set. Graph `late_graph` has one node with a first-attempt deadline on the queue
//! `hok01_late`, and graph `boom_graph` has one node whose body panics; each node has a node end hook.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, BuiltInCode, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, EndHook, Execution, Graph,
    GraphBuilder, GraphCall, GraphEnd, GraphRunEndHookInput, GraphRunRef, GraphSpec,
    MatchKeyRequired, NoError, PerennialError, Queue, Reason, Retry, RunEndHookInput, RunLimit,
    RunStop, Signal, StartBy, StepEnd, StepEndHookInput, StepError, StopRequestAnswer, Task,
    TaskRunRef, TaskSpec, WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const HOOK_GATE: &str = "hook";
pub const PACK_GATE: &str = "hok01_pack_gate";
pub const LATE_QUEUE_NAME: &str = "hok01_late";
pub const LATE_QUEUE: Queue = Queue::new(LATE_QUEUE_NAME, 50);
pub const LATE_START_BY: Duration = Duration::from_secs(1);

pub fn pack_gate(order_id: &str) -> String {
    format!("{PACK_GATE}:{order_id}")
}
pub const RELEASE_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const HOOK_PLACE: RunLimit = RunLimit::new("hok01_hook_place", 1, WhenFull::Refuse);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipIn {
    pub order_id: String,
    pub label_fails: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Labelled {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dispatched {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIn {
    pub order_id: String,
    /// The body of `pack` stands at its gate until the run asks it to stop.
    pub hold_pack: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChargeIn {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Charged {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditIn {
    pub order_id: String,
    pub end_kind: String,
    pub outcome_tag: String,
    pub cause: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Audited {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookDone {
    pub hook: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum LabelRefused {
    #[perennial(code = "LABEL_REFUSED")]
    LabelRefused { order_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Release {
    pub reason: String,
}

pub const RELEASE: Signal<Release, Infallible, MatchKeyRequired> =
    Signal::new("release", 2).match_key_required();

pub fn end_kind_text(kind: perennial::RunEndKind) -> &'static str {
    match kind {
        perennial::RunEndKind::Completed => "COMPLETED",
        perennial::RunEndKind::Failed => "FAILED",
        perennial::RunEndKind::Cancelled => "CANCELLED",
        perennial::RunEndKind::DeadlinePassed => "DEADLINE_PASSED",
    }
}

pub fn hook_key(
    run: &perennial::WorkflowRunId,
    order_id: &str,
    end_kind: &str,
    tag: &str,
) -> String {
    format!("{run}|{order_id}|{end_kind}|{tag}")
}

pub fn graph_outcome_tag(
    end: &Result<Dispatched, StepError<NoError, perennial::sets::GraphRunEndReason>>,
) -> &'static str {
    match end {
        Ok(_) => "completed",
        Err(StepError::Failed(never)) => match *never {},
        Err(StepError::NotCompleted(failure)) => match failure.reason {
            perennial::sets::GraphRunEndReason::EndJoinNotMet(_) => "join_not_met",
            perennial::sets::GraphRunEndReason::Cancelled(_) => "cancelled",
            perennial::sets::GraphRunEndReason::BuiltInFailure(_)
            | perennial::sets::GraphRunEndReason::FailedOutcomeReturned(_)
            | perennial::sets::GraphRunEndReason::DeadlinePassed(_) => "not_completed",
        },
    }
}

pub fn order_outcome_tag(
    end: &Result<Receipt, StepError<NoError, perennial::sets::DurableRunEndReason>>,
) -> &'static str {
    match end {
        Ok(_) => "completed",
        Err(StepError::Failed(never)) => match *never {},
        Err(StepError::NotCompleted(failure)) => match failure.reason {
            perennial::sets::DurableRunEndReason::Cancelled(_) => "cancelled",
            perennial::sets::DurableRunEndReason::DeadlinePassed(_) => "deadline_passed",
            perennial::sets::DurableRunEndReason::BuiltInFailure(_)
            | perennial::sets::DurableRunEndReason::FailedOutcomeReturned(_) => "not_completed",
        },
    }
}

/// The cause code of a run that did not complete, or its outcome tag for another end.
pub fn order_outcome_cause(
    end: &Result<Receipt, StepError<NoError, perennial::sets::DurableRunEndReason>>,
) -> String {
    match end {
        Err(StepError::NotCompleted(failure)) => Reason::code(&failure.reason).to_string(),
        Ok(_) | Err(StepError::Failed(_)) => order_outcome_tag(end).to_owned(),
    }
}

pub fn step_outcome_tag<T, E, N: Reason>(end: &StepEnd<T, E, N>, declared: &'static str) -> String {
    match end {
        StepEnd::ChildKeptRunning { .. } => "child_kept_running".to_owned(),
        StepEnd::Ended(Ok(_)) => "completed".to_owned(),
        StepEnd::Ended(Err(StepError::Failed(_))) => declared.to_owned(),
        StepEnd::Ended(Err(StepError::NotCompleted(failure))) => {
            let code = Reason::code(&failure.reason);
            if code == perennial::ReasonCode::CancelledByOperator
                || code == perennial::ReasonCode::CancelledByWorkflowEnding
            {
                "cancelled".to_owned()
            } else if code.to_string().starts_with("DEADLINE_PASSED") {
                "deadline_passed".to_owned()
            } else {
                code.to_string()
            }
        }
    }
}

pub fn step_end_kind_text(kind: perennial::StepEndKind) -> &'static str {
    match kind {
        perennial::StepEndKind::Completed => "COMPLETED",
        perennial::StepEndKind::Failed => "FAILED",
        perennial::StepEndKind::Cancelled => "CANCELLED",
        perennial::StepEndKind::DeadlinePassed => "DEADLINE_PASSED",
        perennial::StepEndKind::ChildKeptRunning => "CHILD_KEPT_RUNNING",
    }
}

/// A step end hook task that records the end of its subject: `<order id>|<end kind>|<outcome tag>`.
macro_rules! step_hook_task {
    ($execution:expr, $struct:ident, $name:literal, $input:ty, $output:ty, $effect:literal, $hook:literal) => {
        pub struct $struct;

        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = StepEndHookInput<$input, $output, NoError>;
            type Output = HookDone;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(
                attempt: Attempt,
                value: StepEndHookInput<$input, $output, NoError>,
            ) -> Result<HookDone, AttemptStop<NoError>> {
                start_only($effect, &value.input.order_id, &attempt).await;
                let kind = step_end_kind_text(value.end_kind());
                let tag = step_outcome_tag(&value.end, "unexpected");
                let key = format!("{}|{kind}|{tag}", value.input.order_id);
                apply($effect, &key, &attempt).await;
                Ok(HookDone {
                    hook: $hook.to_owned(),
                })
            }
        }
    };
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct LabelTask;
            #[perennial::task]
            impl Task for LabelTask {
                const NAME: &'static str = "hok01_label";
                type Input = ShipIn;
                type Output = Labelled;
                type Error = LabelRefused;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: ShipIn,
                ) -> Result<Labelled, AttemptStop<LabelRefused>> {
                    start_only("label", &value.order_id, &attempt).await;
                    if value.label_fails {
                        return Err(LabelRefused::LabelRefused {
                            order_id: value.order_id,
                        }
                        .into());
                    }
                    apply("label", &value.order_id, &attempt).await;
                    Ok(Labelled {
                        order_id: value.order_id,
                    })
                }
            }

            async_effect_task!(
                DispatchTask,
                name = "hok01_dispatch",
                input = ShipIn,
                output = Dispatched,
                body = "dispatch",
                key = |input: &ShipIn| input.order_id.clone(),
                result = |input: ShipIn| Dispatched {
                    order_id: input.order_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                ChargeTask,
                name = "hok01_charge",
                input = ChargeIn,
                output = Charged,
                body = "charge",
                key = |input: &ChargeIn| input.order_id.clone(),
                result = |input: ChargeIn| Charged {
                    order_id: input.order_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct PackTask;
            #[perennial::task]
            impl Task for PackTask {
                const NAME: &'static str = "hok01_pack";
                type Input = OrderIn;
                type Output = Charged;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: OrderIn,
                ) -> Result<Charged, AttemptStop<NoError>> {
                    start_only("pack", &value.order_id, &attempt).await;
                    if value.hold_pack {
                        let gate = pack_gate(&value.order_id);
                        let stopped = || {
                            matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
                        };
                        match ledger::wait_gate_or_stop(&gate, stopped).await {
                            Ok(StoppableGateAnswer::Stopped(_)) => {
                                return Ok(Charged {
                                    order_id: value.order_id,
                                });
                            }
                            other => panic!("pack {}: the gate answered {other:?}", value.order_id),
                        }
                    }
                    apply("pack", &value.order_id, &attempt).await;
                    Ok(Charged {
                        order_id: value.order_id,
                    })
                }
            }

            pub struct LateLabelTask;
            #[perennial::task]
            impl Task for LateLabelTask {
                const NAME: &'static str = "hok01_late_label";
                type Input = ShipIn;
                type Output = Labelled;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).queue(LATE_QUEUE)
                }

                async fn run(
                    attempt: Attempt,
                    value: ShipIn,
                ) -> Result<Labelled, AttemptStop<NoError>> {
                    start_only("late_label", &value.order_id, &attempt).await;
                    Ok(Labelled {
                        order_id: value.order_id,
                    })
                }
            }

            pub struct BoomLabelTask;
            #[perennial::task]
            impl Task for BoomLabelTask {
                const NAME: &'static str = "hok01_boom_label";
                type Input = ShipIn;
                type Output = Labelled;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: ShipIn,
                ) -> Result<Labelled, AttemptStop<NoError>> {
                    start_only("boom_label", &value.order_id, &attempt).await;
                    panic!("boom_label always fails");
                }
            }

            step_hook_task!(
                $execution,
                NotifyPack,
                "hok01_notify_pack",
                OrderIn,
                Charged,
                "pack_hook",
                "pack"
            );
            step_hook_task!(
                $execution,
                NotifyLate,
                "hok01_notify_late",
                ShipIn,
                Labelled,
                "late_hook",
                "late"
            );
            step_hook_task!(
                $execution,
                NotifyBoom,
                "hok01_notify_boom",
                ShipIn,
                Labelled,
                "boom_hook",
                "boom"
            );

            pub struct LateGraph;
            #[perennial::workflow]
            impl Graph for LateGraph {
                const NAME: &'static str = "hok01_late_graph";
                const VERSION: u16 = 1;
                type Input = ShipIn;
                type Output = Labelled;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ShipIn {
                            order_id: "check".to_owned(),
                            label_fails: false,
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: ShipIn) -> GraphEnd<Labelled> {
                    let late = g.task_with_end_hooks(
                        "late_label",
                        LateLabelTask::node_call(value)
                            .start_by(StartBy::FirstAttempt(LATE_START_BY)),
                        [EndHook::task(NotifyLate::definition(), None)],
                    );
                    g.end(&late, AllOf::new().completed(&late))
                }
            }

            pub struct BoomGraph;
            #[perennial::workflow]
            impl Graph for BoomGraph {
                const NAME: &'static str = "hok01_boom_graph";
                const VERSION: u16 = 1;
                type Input = ShipIn;
                type Output = Labelled;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ShipIn {
                            order_id: "check".to_owned(),
                            label_fails: false,
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: ShipIn) -> GraphEnd<Labelled> {
                    let boom = g.task_with_end_hooks(
                        "boom_label",
                        BoomLabelTask::node_call(value),
                        [EndHook::task(NotifyBoom::definition(), None)],
                    );
                    g.end(&boom, AllOf::new().completed(&boom))
                }
            }

            pub struct NotifyGraphEnd;
            #[perennial::task]
            impl Task for NotifyGraphEnd {
                const NAME: &'static str = "hok01_notify_graph_end";
                type Input = GraphRunEndHookInput<ShipIn, Dispatched>;
                type Output = HookDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(
                        Retry::<NoError>::fixed(2, RETRY_DELAY)
                            .on_built_in(&[BuiltInCode::UnhandledException]),
                    )
                }

                async fn run(
                    attempt: Attempt,
                    value: GraphRunEndHookInput<ShipIn, Dispatched>,
                ) -> Result<HookDone, AttemptStop<NoError>> {
                    start_only("graph_hook", &value.input.order_id, &attempt).await;
                    if attempt.number() == 1 {
                        panic!("the first attempt of the graph end hook fails");
                    }
                    let kind = end_kind_text(value.end_kind());
                    let tag = graph_outcome_tag(&value.end);
                    let key = hook_key(value.run.id(), &value.input.order_id, kind, tag);
                    apply("graph_hook", &key, &attempt).await;
                    Ok(HookDone {
                        hook: "graph_end".to_owned(),
                    })
                }
            }

            pub struct NotifyLabel;
            #[perennial::task]
            impl Task for NotifyLabel {
                const NAME: &'static str = "hok01_notify_label";
                type Input = StepEndHookInput<ShipIn, Labelled, LabelRefused>;
                type Output = HookDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: StepEndHookInput<ShipIn, Labelled, LabelRefused>,
                ) -> Result<HookDone, AttemptStop<NoError>> {
                    start_only("label_hook", &value.input.order_id, &attempt).await;
                    let kind = step_end_kind_text(value.end_kind());
                    let tag = step_outcome_tag(&value.end, "label_refused");
                    let key = format!(
                        "{}|{}|{}|{kind}|{tag}",
                        value.run_id, value.step, value.input.order_id
                    );
                    apply("label_hook", &key, &attempt).await;
                    panic!("the label hook always fails");
                }
            }

            pub struct NotifyCharge;
            #[perennial::task]
            impl Task for NotifyCharge {
                const NAME: &'static str = "hok01_notify_charge";
                type Input = StepEndHookInput<ChargeIn, Charged, NoError>;
                type Output = HookDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: StepEndHookInput<ChargeIn, Charged, NoError>,
                ) -> Result<HookDone, AttemptStop<NoError>> {
                    start_only("charge_hook", &value.input.order_id, &attempt).await;
                    let kind = step_end_kind_text(value.end_kind());
                    let tag = step_outcome_tag(&value.end, "unexpected");
                    let key = format!(
                        "{}|{}|{}|{kind}|{tag}",
                        value.run_id, value.step, value.input.order_id
                    );
                    apply("charge_hook", &key, &attempt).await;
                    Ok(HookDone {
                        hook: "charge".to_owned(),
                    })
                }
            }

            pub struct SlowHook;
            #[perennial::task]
            impl Task for SlowHook {
                const NAME: &'static str = "hok01_slow_hook";
                type Input = RunEndHookInput<OrderIn, Receipt, NoError>;
                type Output = HookDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                        .retry(Retry::<NoError>::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES))
                        .run_limit(HOOK_PLACE)
                }

                async fn run(
                    attempt: Attempt,
                    value: RunEndHookInput<OrderIn, Receipt, NoError>,
                ) -> Result<HookDone, AttemptStop<NoError>> {
                    start_only("slow_hook", &value.input.order_id, &attempt).await;
                    wait_at_gate("slow_hook", &value.input.order_id, HOOK_GATE).await;
                    let kind = end_kind_text(value.end_kind());
                    let tag = order_outcome_tag(&value.end);
                    let key = hook_key(value.run.id(), &value.input.order_id, kind, tag);
                    apply("slow_hook", &key, &attempt).await;
                    Ok(HookDone {
                        hook: "slow".to_owned(),
                    })
                }
            }

            pub struct AuditStep;
            #[perennial::task]
            impl Task for AuditStep {
                const NAME: &'static str = "hok01_audit_step";
                type Input = AuditIn;
                type Output = Audited;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: AuditIn,
                ) -> Result<Audited, AttemptStop<NoError>> {
                    start_only("audit", &value.order_id, &attempt).await;
                    let key = format!(
                        "{}:{}:{}:{}",
                        value.order_id, value.end_kind, value.outcome_tag, value.cause
                    );
                    apply("audit", &key, &attempt).await;
                    Ok(Audited {
                        order_id: value.order_id,
                    })
                }
            }

            pub struct AuditTrail;
            #[perennial::workflow]
            impl DurableFunction for AuditTrail {
                const NAME: &'static str = "hok01_audit_trail";
                const VERSION: u16 = 1;
                type Input = RunEndHookInput<OrderIn, Receipt, NoError>;
                type Output = Audited;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: RunEndHookInput<OrderIn, Receipt, NoError>,
                ) -> Result<Audited, RunStop<NoError>> {
                    let end_kind = end_kind_text(value.end_kind()).to_owned();
                    let audit = AuditIn {
                        outcome_tag: order_outcome_tag(&value.end).to_owned(),
                        cause: order_outcome_cause(&value.end),
                        order_id: value.input.order_id,
                        end_kind,
                    };
                    match ctx.run_step(AuditStep::step_call(audit)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct OrderFlow;
            #[perennial::workflow]
            impl DurableFunction for OrderFlow {
                const NAME: &'static str = "hok01_order_flow";
                const VERSION: u16 = 1;
                type Input = OrderIn;
                type Output = Receipt;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(RELEASE)
                        .other_target(ChargeTask::definition())
                        .other_target(PackTask::definition())
                        .end_hook(EndHook::workflow(AuditTrail::definition()))
                        .end_hook(EndHook::task(SlowHook::definition(), None))
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: OrderIn,
                ) -> Result<Receipt, RunStop<NoError>> {
                    let order_id = value.order_id.clone();
                    match ctx
                        .run_step_with_end_hooks(
                            ChargeTask::step_call(ChargeIn {
                                order_id: order_id.clone(),
                            }),
                            [EndHook::task(NotifyCharge::definition(), None)],
                        )
                        .await
                    {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    let _pack = ctx
                        .start_step_with_end_hooks(
                            PackTask::step_call(value),
                            [EndHook::task(NotifyPack::definition(), None)],
                        )
                        .await;
                    match ctx
                        .wait(RELEASE.arrival_matching(&order_id), RELEASE_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(_received) => Ok(Receipt { order_id }),
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("{order_id}: no Release within the bound")
                        }
                    }
                }
            }

            pub struct Shipment;
            #[perennial::workflow]
            impl Graph for Shipment {
                const NAME: &'static str = "hok01_shipment";
                const VERSION: u16 = 1;
                type Input = ShipIn;
                type Output = Dispatched;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ShipIn {
                            order_id: "check".to_owned(),
                            label_fails: false,
                        },
                    )
                    .check_input(ShipIn {
                        order_id: "check".to_owned(),
                        label_fails: true,
                    })
                    .end_hook(EndHook::task(NotifyGraphEnd::definition(), None))
                }

                fn build(g: &mut GraphBuilder, value: ShipIn) -> GraphEnd<Dispatched> {
                    let label = g.task_with_end_hooks(
                        "label",
                        LabelTask::node_call(value.clone()),
                        [EndHook::task(NotifyLabel::definition(), None)],
                    );
                    let dispatch = g.task_after(
                        "dispatch",
                        DispatchTask::node_call(value),
                        AllOf::new().completed(&label),
                    );
                    g.end(&dispatch, AllOf::new().completed(&dispatch))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<LabelTask>()
                    .task::<DispatchTask>()
                    .task::<ChargeTask>()
                    .task::<NotifyGraphEnd>()
                    .task::<NotifyLabel>()
                    .task::<NotifyCharge>()
                    .task::<SlowHook>()
                    .task::<AuditStep>()
                    .task::<PackTask>()
                    .task::<LateLabelTask>()
                    .task::<BoomLabelTask>()
                    .task::<NotifyPack>()
                    .task::<NotifyLate>()
                    .task::<NotifyBoom>()
                    .graph::<Shipment>()
                    .graph::<LateGraph>()
                    .graph::<BoomGraph>()
                    .durable_function::<OrderFlow>()
                    .durable_function::<AuditTrail>()
            }

            pub fn shipment_call(input: ShipIn) -> GraphCall<ShipIn, Dispatched> {
                Shipment::call(input)
            }
            pub fn late_graph_call(input: ShipIn) -> GraphCall<ShipIn, Labelled> {
                LateGraph::call(input)
            }
            pub fn boom_graph_call(input: ShipIn) -> GraphCall<ShipIn, Labelled> {
                BoomGraph::call(input)
            }
            pub fn order_flow_call(
                input: OrderIn,
            ) -> DurableFunctionCall<OrderIn, Receipt, NoError> {
                OrderFlow::call(input)
            }
            pub fn audit_trail_call(
                input: RunEndHookInput<OrderIn, Receipt, NoError>,
            ) -> DurableFunctionCall<RunEndHookInput<OrderIn, Receipt, NoError>, Audited, NoError>
            {
                AuditTrail::call(input)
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
        Mode::SharedThread => panic!("HOK-01 runs on isolated and shared_async"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker_seats(
        &format!("hok01-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}

pub fn shipment_call(mode: Mode, input: ShipIn) -> GraphCall<ShipIn, Dispatched> {
    match mode {
        Mode::Isolated => isolated::shipment_call(input),
        Mode::SharedAsync => shared_async::shipment_call(input),
        Mode::SharedThread => panic!("HOK-01 runs on isolated and shared_async"),
    }
}

pub fn late_graph_call(mode: Mode, input: ShipIn) -> GraphCall<ShipIn, Labelled> {
    match mode {
        Mode::Isolated => isolated::late_graph_call(input),
        Mode::SharedAsync => shared_async::late_graph_call(input),
        Mode::SharedThread => panic!("HOK-01 runs on isolated and shared_async"),
    }
}

pub fn boom_graph_call(mode: Mode, input: ShipIn) -> GraphCall<ShipIn, Labelled> {
    match mode {
        Mode::Isolated => isolated::boom_graph_call(input),
        Mode::SharedAsync => shared_async::boom_graph_call(input),
        Mode::SharedThread => panic!("HOK-01 runs on isolated and shared_async"),
    }
}

pub fn order_flow_call(
    mode: Mode,
    input: OrderIn,
) -> DurableFunctionCall<OrderIn, Receipt, NoError> {
    match mode {
        Mode::Isolated => isolated::order_flow_call(input),
        Mode::SharedAsync => shared_async::order_flow_call(input),
        Mode::SharedThread => panic!("HOK-01 runs on isolated and shared_async"),
    }
}

pub type ShipmentRef = GraphRunRef<ShipIn, Dispatched>;
pub type OrderFlowRef = DurableRunRef<OrderIn, Receipt, NoError>;
pub type AuditTrailRef =
    DurableRunRef<RunEndHookInput<OrderIn, Receipt, NoError>, Audited, NoError>;
pub type LabelTaskRef = TaskRunRef<ShipIn, Labelled, LabelRefused>;
pub type DispatchTaskRef = TaskRunRef<ShipIn, Dispatched, NoError>;
pub type ChargeTaskRef = TaskRunRef<ChargeIn, Charged, NoError>;
pub type NotifyGraphEndRef =
    TaskRunRef<GraphRunEndHookInput<ShipIn, Dispatched>, HookDone, NoError>;
pub type NotifyLabelRef =
    TaskRunRef<StepEndHookInput<ShipIn, Labelled, LabelRefused>, HookDone, NoError>;
pub type NotifyChargeRef =
    TaskRunRef<StepEndHookInput<ChargeIn, Charged, NoError>, HookDone, NoError>;
pub type SlowHookRef = TaskRunRef<RunEndHookInput<OrderIn, Receipt, NoError>, HookDone, NoError>;
pub type AuditStepRef = TaskRunRef<AuditIn, Audited, NoError>;

pub fn shipment_ref(id: perennial::WorkflowRunId) -> ShipmentRef {
    isolated::Shipment::ref_of(id)
}

pub fn order_flow_ref(id: perennial::WorkflowRunId) -> OrderFlowRef {
    isolated::OrderFlow::ref_of(id)
}

pub fn audit_trail_ref(id: perennial::WorkflowRunId) -> AuditTrailRef {
    isolated::AuditTrail::ref_of(id)
}

pub fn label_task_ref(id: perennial::TaskRunId) -> LabelTaskRef {
    isolated::LabelTask::ref_of(id)
}

pub fn dispatch_task_ref(id: perennial::TaskRunId) -> DispatchTaskRef {
    isolated::DispatchTask::ref_of(id)
}

pub fn charge_task_ref(id: perennial::TaskRunId) -> ChargeTaskRef {
    isolated::ChargeTask::ref_of(id)
}

pub fn notify_graph_end_ref(id: perennial::TaskRunId) -> NotifyGraphEndRef {
    isolated::NotifyGraphEnd::ref_of(id)
}

pub fn notify_label_ref(id: perennial::TaskRunId) -> NotifyLabelRef {
    isolated::NotifyLabel::ref_of(id)
}

pub type NotifyPackRef = TaskRunRef<StepEndHookInput<OrderIn, Charged, NoError>, HookDone, NoError>;
pub type NotifyShipRef = TaskRunRef<StepEndHookInput<ShipIn, Labelled, NoError>, HookDone, NoError>;

pub type LateLabelTaskRef = TaskRunRef<ShipIn, Labelled, NoError>;

pub fn late_label_task_ref(id: perennial::TaskRunId) -> LateLabelTaskRef {
    isolated::LateLabelTask::ref_of(id)
}

pub fn notify_pack_ref(id: perennial::TaskRunId) -> NotifyPackRef {
    isolated::NotifyPack::ref_of(id)
}

pub fn notify_late_ref(id: perennial::TaskRunId) -> NotifyShipRef {
    isolated::NotifyLate::ref_of(id)
}

pub fn notify_boom_ref(id: perennial::TaskRunId) -> NotifyShipRef {
    isolated::NotifyBoom::ref_of(id)
}

pub fn notify_charge_ref(id: perennial::TaskRunId) -> NotifyChargeRef {
    isolated::NotifyCharge::ref_of(id)
}

pub fn slow_hook_ref(id: perennial::TaskRunId) -> SlowHookRef {
    isolated::SlowHook::ref_of(id)
}

pub fn audit_step_ref(id: perennial::TaskRunId) -> AuditStepRef {
    isolated::AuditStep::ref_of(id)
}

pub fn label_task_definition() -> perennial::DefinitionRef<LabelTaskRef> {
    isolated::LabelTask::definition()
}

pub fn shipment_definition() -> perennial::DefinitionRef<ShipmentRef> {
    isolated::Shipment::definition()
}

pub fn order_flow_definition() -> perennial::DefinitionRef<OrderFlowRef> {
    isolated::OrderFlow::definition()
}

pub fn audit_trail_definition() -> perennial::DefinitionRef<AuditTrailRef> {
    isolated::AuditTrail::definition()
}

pub fn notify_graph_end_definition() -> perennial::DefinitionRef<NotifyGraphEndRef> {
    isolated::NotifyGraphEnd::definition()
}
