//! Scenario DUR-05: meter subscription.
//!
//! Durable `meter` version 1 (12 steps per segment) bills each `Usage` signal with the queued step `bill_usage`.
//! When a usage starts with under `ROLL_BELOW` steps left, version 1 runs the inline gated step `checkpoint` and rolls
//! over with `new_segment` into version 2, which records the steps left at its first line and bills the rest. The output
//! holds every recorded value of the steps left, in order. `greedy` records 8 values in a segment of 5 and is
//! quarantined `SEGMENT_FULL`. `steps_left_probe` reads `segment_steps_left()` across a sleep.

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, Execution, NoError, RunStop, Signal, Task, TaskSpec, Worker,
    WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    BODY_TIMEOUT, WORKFLOW_DEADLINE, mixed_worker, start_only, start_only_blocking, wait_at_gate,
    wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const TOTAL_USAGES: u32 = 20;
pub const V1_SEGMENT_STEPS: u32 = 12;
pub const ROLL_BELOW: u32 = 5;
pub const GREEDY_SEGMENT_STEPS: u32 = 5;
pub const RAISED_GREEDY_SEGMENT_STEPS: u32 = 10;
pub const GREEDY_STEPS: u32 = 8;
pub const DEFAULT_SEGMENT_STEPS: u32 = 1_000;
pub const PROBE_SLEEP: Duration = Duration::from_secs(2);
pub const ROLL_GATE: &str = "roll";
pub const USAGE_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const INLINE_GATED_TIMEOUT: Duration = Duration::from_secs(45);
pub const CHECKPOINT_TRIES: u32 = 2;
pub const ISOLATED_PROCESSES: u32 = 2;

pub const USAGE: Signal<Usage, Infallible> = Signal::new("dur05_usage", 32);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub usage_id: String,
    pub cents: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeterIn {
    pub customer: String,
    pub billed: u32,
    pub cents: i64,
    /// The recorded values of `segment_steps_left()` in the segments before this one, oldest first.
    pub steps_left: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeterOut {
    pub customer: String,
    pub usages: u32,
    pub cents: i64,
    /// The recorded values of `segment_steps_left()` in every segment, oldest first.
    pub steps_left: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BillIn {
    pub customer: String,
    pub usage_id: String,
    pub cents: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Billed {
    pub usage_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointIn {
    pub customer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointDone {
    pub customer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GreedyIn {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GreedyOut {
    pub steps: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeIn {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeOut {
    pub left_at_start: u32,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                BillUsage,
                name = "dur05_bill_usage",
                input = BillIn,
                output = Billed,
                body = "bill",
                key = |input: &BillIn| input.usage_id.clone(),
                result = |input: BillIn| Billed {
                    usage_id: input.usage_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct Checkpoint;

            #[perennial::task]
            impl Task for Checkpoint {
                const NAME: &'static str = "dur05_checkpoint";
                type Input = CheckpointIn;
                type Output = CheckpointDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: CheckpointIn,
                ) -> Result<CheckpointDone, AttemptStop<NoError>> {
                    start_only("checkpoint", &value.customer, &attempt).await;
                    wait_at_gate("checkpoint", &value.customer, ROLL_GATE).await;
                    Ok(CheckpointDone {
                        customer: value.customer,
                    })
                }
            }

            pub struct MeterV2;

            #[perennial::workflow]
            impl DurableFunction for MeterV2 {
                const NAME: &'static str = "dur05_meter";
                const VERSION: u16 = 2;
                type Input = MeterIn;
                type Output = MeterOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(USAGE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: MeterIn,
                ) -> Result<MeterOut, RunStop<NoError>> {
                    let mut billed = value.billed;
                    let mut cents = value.cents;
                    let mut steps_left = value.steps_left;
                    let left = ctx.segment_steps_left();
                    match ctx.record(move || left).await {
                        Ok(seen) => steps_left.push(seen),
                        Err(refused) => panic!("record refused: {refused:?}"),
                    }
                    while billed < TOTAL_USAGES {
                        match ctx.wait(USAGE.arrival(), USAGE_WINDOW).await {
                            BoundedWaitAnswer::Member(received) => {
                                let usage_id = received.payload.usage_id.clone();
                                let amount = received.payload.cents;
                                let done = ctx
                                    .run_step(BillUsage::step_call(BillIn {
                                        customer: value.customer.clone(),
                                        usage_id,
                                        cents: amount,
                                    }))
                                    .await;
                                match done {
                                    Ok(_) => {
                                        billed += 1;
                                        cents += amount;
                                    }
                                    Err(failure) => return Err(failure.into()),
                                }
                            }
                            BoundedWaitAnswer::TimeReached(_) => {
                                panic!("no usage came within the window")
                            }
                        }
                    }
                    Ok(MeterOut {
                        customer: value.customer,
                        usages: billed,
                        cents,
                        steps_left,
                    })
                }
            }

            pub struct MeterV1;

            #[perennial::workflow]
            impl DurableFunction for MeterV1 {
                const NAME: &'static str = "dur05_meter";
                const VERSION: u16 = 1;
                type Input = MeterIn;
                type Output = MeterOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(USAGE)
                        .max_steps_per_segment(V1_SEGMENT_STEPS)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: MeterIn,
                ) -> Result<MeterOut, RunStop<NoError>> {
                    let mut billed = value.billed;
                    let mut cents = value.cents;
                    let mut steps_left = value.steps_left;
                    while billed < TOTAL_USAGES {
                        let left = ctx.segment_steps_left();
                        let seen_left = match ctx.record(move || left).await {
                            Ok(seen) => seen,
                            Err(refused) => panic!("record refused: {refused:?}"),
                        };
                        steps_left.push(seen_left);
                        if seen_left < ROLL_BELOW {
                            let mut outcome = ctx
                                .run_inline_step(Checkpoint::inline_call(CheckpointIn {
                                    customer: value.customer.clone(),
                                }))
                                .await;
                            for _ in 0..CHECKPOINT_TRIES - 1 {
                                if outcome.is_ok() {
                                    break;
                                }
                                let retry =
                                    matches!(&outcome, Err(perennial::StepError::NotCompleted(_)));
                                if retry {
                                    outcome = ctx
                                        .run_inline_step(Checkpoint::inline_call(CheckpointIn {
                                            customer: value.customer.clone(),
                                        }))
                                        .await;
                                }
                            }
                            match outcome {
                                Ok(_) => {
                                    let roll = ctx.new_segment::<MeterV2>(MeterIn {
                                        customer: value.customer.clone(),
                                        billed,
                                        cents,
                                        steps_left,
                                    });
                                    match roll {
                                        Ok(segment) => return Err(segment.into()),
                                        Err(refused) => {
                                            panic!("new_segment refused: {refused:?}")
                                        }
                                    }
                                }
                                Err(perennial::StepError::NotCompleted(failure)) => {
                                    return Err(failure.into());
                                }
                                Err(perennial::StepError::Failed(never)) => match never {},
                            }
                        }
                        match ctx.wait(USAGE.arrival(), USAGE_WINDOW).await {
                            BoundedWaitAnswer::Member(received) => {
                                let usage_id = received.payload.usage_id.clone();
                                let amount = received.payload.cents;
                                let done = ctx
                                    .run_step(BillUsage::step_call(BillIn {
                                        customer: value.customer.clone(),
                                        usage_id,
                                        cents: amount,
                                    }))
                                    .await;
                                match done {
                                    Ok(_) => {
                                        billed += 1;
                                        cents += amount;
                                    }
                                    Err(failure) => return Err(failure.into()),
                                }
                            }
                            BoundedWaitAnswer::TimeReached(_) => {
                                panic!("no usage came within the window")
                            }
                        }
                    }
                    Ok(MeterOut {
                        customer: value.customer,
                        usages: billed,
                        cents,
                        steps_left,
                    })
                }
            }

            pub struct Greedy;

            #[perennial::workflow]
            impl DurableFunction for Greedy {
                const NAME: &'static str = "dur05_greedy";
                const VERSION: u16 = 1;
                type Input = GreedyIn;
                type Output = GreedyOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .max_steps_per_segment(GREEDY_SEGMENT_STEPS)
                }

                async fn run(
                    ctx: WorkflowContext,
                    _value: GreedyIn,
                ) -> Result<GreedyOut, RunStop<NoError>> {
                    for number in 0..GREEDY_STEPS {
                        let _ignored = ctx.record(move || number).await;
                    }
                    Ok(GreedyOut {
                        steps: GREEDY_STEPS,
                    })
                }
            }

            pub struct GreedyRaised;

            #[perennial::workflow]
            impl DurableFunction for GreedyRaised {
                const NAME: &'static str = "dur05_greedy";
                const VERSION: u16 = 1;
                type Input = GreedyIn;
                type Output = GreedyOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .max_steps_per_segment(RAISED_GREEDY_SEGMENT_STEPS)
                }

                async fn run(
                    ctx: WorkflowContext,
                    _value: GreedyIn,
                ) -> Result<GreedyOut, RunStop<NoError>> {
                    for number in 0..GREEDY_STEPS {
                        let _ignored = ctx.record(move || number).await;
                    }
                    Ok(GreedyOut {
                        steps: GREEDY_STEPS,
                    })
                }
            }

            pub struct StepsLeftProbe;

            #[perennial::workflow]
            impl DurableFunction for StepsLeftProbe {
                const NAME: &'static str = "dur05_steps_left_probe";
                const VERSION: u16 = 1;
                type Input = ProbeIn;
                type Output = ProbeOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    _value: ProbeIn,
                ) -> Result<ProbeOut, RunStop<NoError>> {
                    let left = ctx.segment_steps_left();
                    if left == DEFAULT_SEGMENT_STEPS {
                        ctx.sleep(PROBE_SLEEP).await;
                    } else {
                        let _now = ctx.now().await;
                    }
                    Ok(ProbeOut {
                        left_at_start: left,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<BillUsage>()
                    .task::<Checkpoint>()
                    .durable_function::<MeterV1>()
                    .durable_function::<MeterV2>()
                    .durable_function::<Greedy>()
                    .durable_function::<StepsLeftProbe>()
            }

            pub fn definitions_large() -> Definitions {
                Definitions::new()
                    .task::<BillUsage>()
                    .task::<Checkpoint>()
                    .durable_function::<MeterV1>()
                    .durable_function::<MeterV2>()
                    .durable_function::<GreedyRaised>()
                    .durable_function::<StepsLeftProbe>()
            }

            pub fn meter_v1_call(
                input: MeterIn,
            ) -> DurableFunctionCall<MeterIn, MeterOut, NoError> {
                MeterV1::call(input)
            }

            pub fn meter_v2_call(
                input: MeterIn,
            ) -> DurableFunctionCall<MeterIn, MeterOut, NoError> {
                MeterV2::call(input)
            }

            pub fn greedy_call(
                input: GreedyIn,
            ) -> DurableFunctionCall<GreedyIn, GreedyOut, NoError> {
                Greedy::call(input)
            }

            pub fn probe_call(input: ProbeIn) -> DurableFunctionCall<ProbeIn, ProbeOut, NoError> {
                StepsLeftProbe::call(input)
            }
        }
    };
}

async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    blocking_effect_task!(
        BillUsage,
        name = "dur05_bill_usage",
        input = BillIn,
        output = Billed,
        body = "bill",
        key = |input: &BillIn| input.usage_id.clone(),
        result = |input: BillIn| Billed {
            usage_id: input.usage_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct Checkpoint;

    #[perennial::task]
    impl BlockingTask for Checkpoint {
        const NAME: &'static str = "dur05_checkpoint";
        type Input = CheckpointIn;
        type Output = CheckpointDone;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: CheckpointIn,
        ) -> Result<CheckpointDone, AttemptStop<NoError>> {
            start_only_blocking("checkpoint", &value.customer, &attempt);
            wait_at_gate_blocking("checkpoint", &value.customer, ROLL_GATE);
            Ok(CheckpointDone {
                customer: value.customer,
            })
        }
    }

    pub struct MeterV2;

    #[perennial::workflow]
    impl BlockingDurableFunction for MeterV2 {
        const NAME: &'static str = "dur05_meter";
        const VERSION: u16 = 2;
        type Input = MeterIn;
        type Output = MeterOut;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(USAGE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: MeterIn,
        ) -> Result<MeterOut, RunStop<NoError>> {
            let mut billed = value.billed;
            let mut cents = value.cents;
            let mut steps_left = value.steps_left;
            let left = ctx.segment_steps_left();
            match ctx.record(move || left) {
                Ok(seen) => steps_left.push(seen),
                Err(refused) => panic!("record refused: {refused:?}"),
            }
            while billed < TOTAL_USAGES {
                match ctx.wait(USAGE.arrival(), USAGE_WINDOW) {
                    BoundedWaitAnswer::Member(received) => {
                        let usage_id = received.payload.usage_id.clone();
                        let amount = received.payload.cents;
                        match ctx.run_step(BillUsage::step_call(BillIn {
                            customer: value.customer.clone(),
                            usage_id,
                            cents: amount,
                        })) {
                            Ok(_) => {
                                billed += 1;
                                cents += amount;
                            }
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                    BoundedWaitAnswer::TimeReached(_) => panic!("no usage came within the window"),
                }
            }
            Ok(MeterOut {
                customer: value.customer,
                usages: billed,
                cents,
                steps_left,
            })
        }
    }

    pub struct MeterV1;

    #[perennial::workflow]
    impl BlockingDurableFunction for MeterV1 {
        const NAME: &'static str = "dur05_meter";
        const VERSION: u16 = 1;
        type Input = MeterIn;
        type Output = MeterOut;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .signal(USAGE)
                .max_steps_per_segment(V1_SEGMENT_STEPS)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: MeterIn,
        ) -> Result<MeterOut, RunStop<NoError>> {
            let mut billed = value.billed;
            let mut cents = value.cents;
            let mut steps_left = value.steps_left;
            while billed < TOTAL_USAGES {
                let left = ctx.segment_steps_left();
                let seen_left = match ctx.record(move || left) {
                    Ok(seen) => seen,
                    Err(refused) => panic!("record refused: {refused:?}"),
                };
                steps_left.push(seen_left);
                if seen_left < ROLL_BELOW {
                    let mut outcome = ctx.run_inline_step(Checkpoint::inline_call(CheckpointIn {
                        customer: value.customer.clone(),
                    }));
                    for _ in 0..CHECKPOINT_TRIES - 1 {
                        if outcome.is_ok() {
                            break;
                        }
                        let retry = matches!(&outcome, Err(perennial::StepError::NotCompleted(_)));
                        if retry {
                            outcome = ctx.run_inline_step(Checkpoint::inline_call(CheckpointIn {
                                customer: value.customer.clone(),
                            }));
                        }
                    }
                    match outcome {
                        Ok(_) => {
                            let roll = ctx.new_segment::<MeterV2>(MeterIn {
                                customer: value.customer.clone(),
                                billed,
                                cents,
                                steps_left,
                            });
                            match roll {
                                Ok(segment) => return Err(segment.into()),
                                Err(refused) => panic!("new_segment refused: {refused:?}"),
                            }
                        }
                        Err(perennial::StepError::NotCompleted(failure)) => {
                            return Err(failure.into());
                        }
                        Err(perennial::StepError::Failed(never)) => match never {},
                    }
                }
                match ctx.wait(USAGE.arrival(), USAGE_WINDOW) {
                    BoundedWaitAnswer::Member(received) => {
                        let usage_id = received.payload.usage_id.clone();
                        let amount = received.payload.cents;
                        match ctx.run_step(BillUsage::step_call(BillIn {
                            customer: value.customer.clone(),
                            usage_id,
                            cents: amount,
                        })) {
                            Ok(_) => {
                                billed += 1;
                                cents += amount;
                            }
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                    BoundedWaitAnswer::TimeReached(_) => panic!("no usage came within the window"),
                }
            }
            Ok(MeterOut {
                customer: value.customer,
                usages: billed,
                cents,
                steps_left,
            })
        }
    }

    pub struct Greedy;

    #[perennial::workflow]
    impl BlockingDurableFunction for Greedy {
        const NAME: &'static str = "dur05_greedy";
        const VERSION: u16 = 1;
        type Input = GreedyIn;
        type Output = GreedyOut;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .max_steps_per_segment(GREEDY_SEGMENT_STEPS)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            _value: GreedyIn,
        ) -> Result<GreedyOut, RunStop<NoError>> {
            for number in 0..GREEDY_STEPS {
                let _ignored = ctx.record(move || number);
            }
            Ok(GreedyOut {
                steps: GREEDY_STEPS,
            })
        }
    }

    pub struct GreedyRaised;

    #[perennial::workflow]
    impl BlockingDurableFunction for GreedyRaised {
        const NAME: &'static str = "dur05_greedy";
        const VERSION: u16 = 1;
        type Input = GreedyIn;
        type Output = GreedyOut;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .max_steps_per_segment(RAISED_GREEDY_SEGMENT_STEPS)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            _value: GreedyIn,
        ) -> Result<GreedyOut, RunStop<NoError>> {
            for number in 0..GREEDY_STEPS {
                let _ignored = ctx.record(move || number);
            }
            Ok(GreedyOut {
                steps: GREEDY_STEPS,
            })
        }
    }

    pub struct StepsLeftProbe;

    #[perennial::workflow]
    impl BlockingDurableFunction for StepsLeftProbe {
        const NAME: &'static str = "dur05_steps_left_probe";
        const VERSION: u16 = 1;
        type Input = ProbeIn;
        type Output = ProbeOut;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            _value: ProbeIn,
        ) -> Result<ProbeOut, RunStop<NoError>> {
            let left = ctx.segment_steps_left();
            if left == DEFAULT_SEGMENT_STEPS {
                ctx.sleep(PROBE_SLEEP);
            } else {
                let _now = ctx.now();
            }
            Ok(ProbeOut {
                left_at_start: left,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<BillUsage>()
            .blocking_task::<Checkpoint>()
            .blocking_durable_function::<MeterV1>()
            .blocking_durable_function::<MeterV2>()
            .blocking_durable_function::<Greedy>()
            .blocking_durable_function::<StepsLeftProbe>()
    }

    pub fn definitions_large() -> Definitions {
        Definitions::new()
            .blocking_task::<BillUsage>()
            .blocking_task::<Checkpoint>()
            .blocking_durable_function::<MeterV1>()
            .blocking_durable_function::<MeterV2>()
            .blocking_durable_function::<GreedyRaised>()
            .blocking_durable_function::<StepsLeftProbe>()
    }

    pub fn meter_v1_call(input: MeterIn) -> DurableFunctionCall<MeterIn, MeterOut, NoError> {
        MeterV1::call(input)
    }

    pub fn meter_v2_call(input: MeterIn) -> DurableFunctionCall<MeterIn, MeterOut, NoError> {
        MeterV2::call(input)
    }

    pub fn greedy_call(input: GreedyIn) -> DurableFunctionCall<GreedyIn, GreedyOut, NoError> {
        Greedy::call(input)
    }

    pub fn probe_call(input: ProbeIn) -> DurableFunctionCall<ProbeIn, ProbeOut, NoError> {
        StepsLeftProbe::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
        Mode::Isolated => panic!("DUR-05 runs on shared bodies (shared_async and shared_thread)"),
    }
}

pub fn definitions_large(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => shared_async::definitions_large(),
        Mode::SharedThread => shared_thread::definitions_large(),
        Mode::Isolated => panic!("DUR-05 runs on shared bodies (shared_async and shared_thread)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync | Mode::SharedThread => {
            mixed_worker(&format!("dur05-{}", mode.name()), ISOLATED_PROCESSES)
        }
        Mode::Isolated => panic!("DUR-05 runs on shared bodies (shared_async and shared_thread)"),
    }
}

pub fn meter_v1_call(
    mode: Mode,
    input: MeterIn,
) -> DurableFunctionCall<MeterIn, MeterOut, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::meter_v1_call(input),
        Mode::SharedThread => shared_thread::meter_v1_call(input),
        Mode::Isolated => panic!("DUR-05 runs on shared bodies (shared_async and shared_thread)"),
    }
}

pub fn greedy_call(
    mode: Mode,
    input: GreedyIn,
) -> DurableFunctionCall<GreedyIn, GreedyOut, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::greedy_call(input),
        Mode::SharedThread => shared_thread::greedy_call(input),
        Mode::Isolated => panic!("DUR-05 runs on shared bodies (shared_async and shared_thread)"),
    }
}

pub fn probe_call(mode: Mode, input: ProbeIn) -> DurableFunctionCall<ProbeIn, ProbeOut, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::probe_call(input),
        Mode::SharedThread => shared_thread::probe_call(input),
        Mode::Isolated => panic!("DUR-05 runs on shared bodies (shared_async and shared_thread)"),
    }
}

pub type MeterRef = perennial::DurableRunRef<MeterIn, MeterOut, NoError>;
pub type GreedyRef = perennial::DurableRunRef<GreedyIn, GreedyOut, NoError>;
pub type ProbeRef = perennial::DurableRunRef<ProbeIn, ProbeOut, NoError>;

pub fn meter_ref(id: perennial::WorkflowRunId) -> MeterRef {
    shared_async::MeterV1::ref_of(id)
}

pub fn greedy_ref(id: perennial::WorkflowRunId) -> GreedyRef {
    shared_async::Greedy::ref_of(id)
}

pub fn probe_ref(id: perennial::WorkflowRunId) -> ProbeRef {
    shared_async::StepsLeftProbe::ref_of(id)
}

pub fn meter_v2_ref(id: perennial::WorkflowRunId) -> MeterRef {
    shared_async::MeterV2::ref_of(id)
}
