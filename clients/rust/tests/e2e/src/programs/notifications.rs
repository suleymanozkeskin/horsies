//! Scenario HOK-01: order lifecycle notifications through end hooks.
//!
//! Graph `shipment` (nodes `label` and `dispatch`) has a run end hook task `notify_graph_end` (its first attempt
//! panics; retry on `UnhandledException`) and a node end hook task `notify_label` on `label` (it records its input and
//! panics: a hook failure). Durable function `order_flow` runs the step `charge` with a step end hook task
//! `notify_charge`, waits for a `Release` signal, and has two run end hooks: the durable function `audit_trail` and
//! the task `slow_hook`. `slow_hook` holds the one place of a `RunLimit(1, Refuse)` and stands at the gate `hook`
//! (retry on loss codes), so the end hook of a second order is refused.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, BuiltInCode, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, EndHook, Execution, FirstOf1, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunEndHookInput, GraphRunRef, GraphSpec, HorsiesError, NoError,
    Reason, Retry, RunEndHookInput, RunLimit, RunStop, Signal, StepEnd, StepEndHookInput,
    StepError, Task, TaskRunRef, TaskSpec, WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const HOOK_GATE: &str = "hook";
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Audited {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookDone {
    pub hook: String,
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum LabelRefused {
    #[horsies(code = "LABEL_REFUSED")]
    LabelRefused { order_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Release {
    pub reason: String,
}

pub const RELEASE: Signal<Release, Infallible> = Signal::new("release", 2);

pub fn end_kind_text(kind: horsies::RunEndKind) -> &'static str {
    match kind {
        horsies::RunEndKind::Completed => "COMPLETED",
        horsies::RunEndKind::Failed => "FAILED",
        horsies::RunEndKind::Cancelled => "CANCELLED",
        horsies::RunEndKind::DeadlinePassed => "DEADLINE_PASSED",
    }
}

pub fn hook_key(run: &horsies::WorkflowRunId, order_id: &str, end_kind: &str, tag: &str) -> String {
    format!("{run}|{order_id}|{end_kind}|{tag}")
}

pub fn graph_outcome_tag(
    end: &Result<Dispatched, StepError<NoError, horsies::GraphRunEndReason>>,
) -> &'static str {
    match end {
        Ok(_) => "completed",
        Err(StepError::Failed(never)) => match *never {},
        Err(StepError::NotCompleted(failure)) => match failure.reason {
            horsies::GraphRunEndReason::EndJoinNotMet(_) => "join_not_met",
            horsies::GraphRunEndReason::Cancelled(_) => "cancelled",
            horsies::GraphRunEndReason::SystemFailure(_)
            | horsies::GraphRunEndReason::FailedOutcomeReturned(_)
            | horsies::GraphRunEndReason::DeadlinePassed(_) => "not_completed",
        },
    }
}

pub fn order_outcome_tag(
    end: &Result<Receipt, StepError<NoError, horsies::DurableRunEndReason>>,
) -> &'static str {
    match end {
        Ok(_) => "completed",
        Err(StepError::Failed(never)) => match *never {},
        Err(StepError::NotCompleted(failure)) => match failure.reason {
            horsies::DurableRunEndReason::Cancelled(_) => "cancelled",
            horsies::DurableRunEndReason::SystemFailure(_)
            | horsies::DurableRunEndReason::FailedOutcomeReturned(_)
            | horsies::DurableRunEndReason::DeadlinePassed(_) => "not_completed",
        },
    }
}

pub fn step_outcome_tag<T, E, N: Reason>(
    end: &StepEnd<T, E, N>,
    declared: &'static str,
) -> &'static str {
    match end {
        StepEnd::ChildReleased { .. } => "child_released",
        StepEnd::Ended(Ok(_)) => "completed",
        StepEnd::Ended(Err(StepError::Failed(_))) => declared,
        StepEnd::Ended(Err(StepError::NotCompleted(failure))) => {
            if Reason::code(&failure.reason) == horsies::ReasonCode::CancelledByOperator
                || Reason::code(&failure.reason) == horsies::ReasonCode::CancelledByWorkflowEnding
            {
                "cancelled"
            } else {
                "not_completed"
            }
        }
    }
}

pub fn step_end_kind_text(kind: horsies::StepEndKind) -> &'static str {
    match kind {
        horsies::StepEndKind::Completed => "COMPLETED",
        horsies::StepEndKind::Failed => "FAILED",
        horsies::StepEndKind::Cancelled => "CANCELLED",
        horsies::StepEndKind::DeadlinePassed => "DEADLINE_PASSED",
        horsies::StepEndKind::ChildReleased => "CHILD_RELEASED",
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct LabelTask;
            #[horsies::task]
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

            pub struct NotifyGraphEnd;
            #[horsies::task]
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
            #[horsies::task]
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
                        value.run, value.step, value.input.order_id
                    );
                    apply("label_hook", &key, &attempt).await;
                    panic!("the label hook always fails");
                }
            }

            pub struct NotifyCharge;
            #[horsies::task]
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
                        value.run, value.step, value.input.order_id
                    );
                    apply("charge_hook", &key, &attempt).await;
                    Ok(HookDone {
                        hook: "charge".to_owned(),
                    })
                }
            }

            pub struct SlowHook;
            #[horsies::task]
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
            #[horsies::task]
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
                    let key = format!("{}:{}", value.order_id, value.end_kind);
                    apply("audit", &key, &attempt).await;
                    Ok(Audited {
                        order_id: value.order_id,
                    })
                }
            }

            pub struct AuditTrail;
            #[horsies::workflow]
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
                        order_id: value.input.order_id,
                        end_kind,
                    };
                    match ctx.run_step(AuditStep::call(audit)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct OrderFlow;
            #[horsies::workflow]
            impl DurableFunction for OrderFlow {
                const NAME: &'static str = "hok01_order_flow";
                const VERSION: u16 = 1;
                type Input = OrderIn;
                type Output = Receipt;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(RELEASE)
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
                            ChargeTask::call(ChargeIn {
                                order_id: order_id.clone(),
                            }),
                            [EndHook::task(NotifyCharge::definition(), None)],
                        )
                        .await
                    {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match ctx
                        .wait_first((RELEASE.arrival_matching(&order_id),), RELEASE_WINDOW)
                        .await
                    {
                        FirstOf1::First(_received) => Ok(Receipt { order_id }),
                        FirstOf1::TimeReached(_) => {
                            panic!("{order_id}: no Release within the bound")
                        }
                    }
                }
            }

            pub struct Shipment;
            #[horsies::workflow]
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
                        LabelTask::call(value.clone()),
                        [EndHook::task(NotifyLabel::definition(), None)],
                    );
                    let dispatch = g.task_after(
                        "dispatch",
                        DispatchTask::call(value),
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
                    .graph::<Shipment>()
                    .durable_function::<OrderFlow>()
                    .durable_function::<AuditTrail>()
            }

            pub fn shipment_call(input: ShipIn) -> GraphCall<ShipIn, Dispatched> {
                Shipment::call(input)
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

pub fn shipment_ref(id: horsies::WorkflowRunId) -> ShipmentRef {
    isolated::Shipment::ref_of(id)
}

pub fn order_flow_ref(id: horsies::WorkflowRunId) -> OrderFlowRef {
    isolated::OrderFlow::ref_of(id)
}

pub fn audit_trail_ref(id: horsies::WorkflowRunId) -> AuditTrailRef {
    isolated::AuditTrail::ref_of(id)
}

pub fn label_task_ref(id: horsies::TaskRunId) -> LabelTaskRef {
    isolated::LabelTask::ref_of(id)
}

pub fn dispatch_task_ref(id: horsies::TaskRunId) -> DispatchTaskRef {
    isolated::DispatchTask::ref_of(id)
}

pub fn charge_task_ref(id: horsies::TaskRunId) -> ChargeTaskRef {
    isolated::ChargeTask::ref_of(id)
}

pub fn notify_graph_end_ref(id: horsies::TaskRunId) -> NotifyGraphEndRef {
    isolated::NotifyGraphEnd::ref_of(id)
}

pub fn notify_label_ref(id: horsies::TaskRunId) -> NotifyLabelRef {
    isolated::NotifyLabel::ref_of(id)
}

pub fn notify_charge_ref(id: horsies::TaskRunId) -> NotifyChargeRef {
    isolated::NotifyCharge::ref_of(id)
}

pub fn slow_hook_ref(id: horsies::TaskRunId) -> SlowHookRef {
    isolated::SlowHook::ref_of(id)
}

pub fn audit_step_ref(id: horsies::TaskRunId) -> AuditStepRef {
    isolated::AuditStep::ref_of(id)
}

pub fn label_task_definition() -> horsies::DefinitionRef<LabelTaskRef> {
    isolated::LabelTask::definition()
}

pub fn shipment_definition() -> horsies::DefinitionRef<ShipmentRef> {
    isolated::Shipment::definition()
}

pub fn order_flow_definition() -> horsies::DefinitionRef<OrderFlowRef> {
    isolated::OrderFlow::definition()
}

pub fn audit_trail_definition() -> horsies::DefinitionRef<AuditTrailRef> {
    isolated::AuditTrail::definition()
}

pub fn notify_graph_end_definition() -> horsies::DefinitionRef<NotifyGraphEndRef> {
    isolated::NotifyGraphEnd::definition()
}
