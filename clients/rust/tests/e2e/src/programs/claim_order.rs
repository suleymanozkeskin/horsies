//! Scenario QUE-01, the claim order of one queue: due times, ids, a retry, and a step whose input has the names of its
//! options.
//!
//! Every task runs on isolated seats, and the worker has one of them and claims nothing ahead. So a scenario holds the
//! seat, lets runs wait, frees the seat, and the body starts in the ledger give the claim order.
//!
//! - `hold` stands at the gate `claim_order_hold:<key>`.
//! - `ordered` completes at once.
//! - `ordered_retry` stands at the gate `claim_order_retry` on its first attempt, ends it with `TryLater`, and completes
//!   on its second attempt.
//! - `named_like_options` takes an input whose fields are named like the options of a step call, and gives them back.
//! - The durable function `call_with_options` runs `named_like_options` as a step with other values in the options of the
//!   same names. Its wake-ups run on a shared seat.
//!
//! `ordered`, `ordered_retry` and `named_like_options` record their starts under the body name `ordered`.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, IsolatedProcesses, NoError, PerennialError, Retry, RunStop, SharedAsyncProcesses,
    StartBy, Task, TaskCall, TaskRunId, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{MAX_DRAIN_TIME, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, RETRY_DELAY, WORKFLOW_DEADLINE, apply, effect_core,
    start_only, wait_at_gate,
};

pub const RETRY_GATE: &str = "claim_order_retry";

/// The priority of the step call: before every run of the default priority.
pub const OPTION_PRIORITY: u8 = 1;

/// The time that the step call gives its first attempt. It never passes: the three scenarios of this program take 37 s
/// together (Python client, 16 cores, three test processes at once).
pub const OPTION_START_BY: Duration = Duration::from_secs(10 * 60);

pub fn hold_gate(key: &str) -> String {
    format!("claim_order_hold:{key}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ordered {
    pub key: String,
}

/// An input whose fields have the names of the options of a step call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamedLikeOptions {
    pub key: String,
    pub priority: u32,
    pub start_by: String,
    pub end_hooks: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum TryLater {
    #[perennial(code = "CLAIM_ORDER_TRY_LATER")]
    TryLater { key: String },
}

pub struct HoldSeat;

#[perennial::task]
impl Task for HoldSeat {
    const NAME: &'static str = "claim_order_hold";
    type Input = OrderIn;
    type Output = Ordered;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: OrderIn) -> Result<Ordered, AttemptStop<NoError>> {
        let gate = hold_gate(&value.key);
        effect_core("hold", &value.key, &attempt, Some(&gate)).await;
        Ok(Ordered { key: value.key })
    }
}

pub struct CompleteAtOnce;

#[perennial::task]
impl Task for CompleteAtOnce {
    const NAME: &'static str = "claim_order_ordered";
    type Input = OrderIn;
    type Output = Ordered;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: OrderIn) -> Result<Ordered, AttemptStop<NoError>> {
        effect_core("ordered", &value.key, &attempt, None).await;
        Ok(Ordered { key: value.key })
    }
}

pub struct CompleteAtTheRetry;

#[perennial::task]
impl Task for CompleteAtTheRetry {
    const NAME: &'static str = "claim_order_ordered_retry";
    type Input = OrderIn;
    type Output = Ordered;
    type Error = TryLater;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
            .retry(Retry::fixed(2, RETRY_DELAY).on(TryLater::CLAIM_ORDER_TRY_LATER))
    }

    async fn run(attempt: Attempt, value: OrderIn) -> Result<Ordered, AttemptStop<TryLater>> {
        start_only("ordered", &value.key, &attempt).await;
        if attempt.number() == 1 {
            wait_at_gate("ordered", &value.key, RETRY_GATE).await;
            return Err(AttemptStop::Failed(TryLater::TryLater { key: value.key }));
        }
        apply("ordered", &value.key, &attempt).await;
        Ok(Ordered { key: value.key })
    }
}

pub struct GiveTheInputBack;

#[perennial::task]
impl Task for GiveTheInputBack {
    const NAME: &'static str = "claim_order_named_like_options";
    type Input = NamedLikeOptions;
    type Output = NamedLikeOptions;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
    }

    async fn run(
        attempt: Attempt,
        value: NamedLikeOptions,
    ) -> Result<NamedLikeOptions, AttemptStop<NoError>> {
        effect_core("ordered", &value.key, &attempt, None).await;
        Ok(value)
    }
}

pub struct CallWithOptions;

#[perennial::workflow]
impl DurableFunction for CallWithOptions {
    const NAME: &'static str = "claim_order_call_with_options";
    const VERSION: u16 = 1;
    type Input = NamedLikeOptions;
    type Output = NamedLikeOptions;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(
        ctx: WorkflowContext,
        value: NamedLikeOptions,
    ) -> Result<NamedLikeOptions, RunStop<NoError>> {
        let call = GiveTheInputBack::step_call(value)
            .priority(OPTION_PRIORITY)
            .start_by(StartBy::FirstAttempt(OPTION_START_BY));
        match ctx.run_step(call).await {
            Ok(echoed) => Ok(echoed),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<HoldSeat>()
        .task::<CompleteAtOnce>()
        .task::<CompleteAtTheRetry>()
        .task::<GiveTheInputBack>()
        .durable_function::<CallWithOptions>()
}

/// A worker with one task seat that claims nothing ahead, and one seat for the wake-ups.
pub fn worker() -> Worker {
    scenario_liveness(
        Worker::new("claim-order-one-task-seat")
            .isolated(IsolatedProcesses::new(1))
            .shared_async(SharedAsyncProcesses::new(shared_spec(1, 1, MAX_DRAIN_TIME)))
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
    )
}

pub fn hold_call(key: &str) -> TaskCall<OrderIn, Ordered, NoError> {
    HoldSeat::call(OrderIn {
        key: key.to_owned(),
    })
}

pub fn ordered_call(key: &str) -> TaskCall<OrderIn, Ordered, NoError> {
    CompleteAtOnce::call(OrderIn {
        key: key.to_owned(),
    })
}

pub fn ordered_retry_call(key: &str) -> TaskCall<OrderIn, Ordered, TryLater> {
    CompleteAtTheRetry::call(OrderIn {
        key: key.to_owned(),
    })
}

pub fn call_with_options_call(
    input: NamedLikeOptions,
) -> DurableFunctionCall<NamedLikeOptions, NamedLikeOptions, NoError> {
    CallWithOptions::call(input)
}

pub fn named_like_options_ref(
    id: TaskRunId,
) -> TaskRunRef<NamedLikeOptions, NamedLikeOptions, NoError> {
    GiveTheInputBack::ref_of(id)
}
