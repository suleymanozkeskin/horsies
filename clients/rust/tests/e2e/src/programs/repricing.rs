//! Scenario DUR-03: bulk re-pricing.
//!
//! Durable function `reprice` starts one queued step `price_sku` per sku (40) under the run limit `dur03_pricing`
//! (4 open runs, `WhenFull::Wait`, counted per creating run), collects them with `wait_all_list`, then starts 5 `probe`
//! steps, waits with `wait_first` until 2 have completed and stops the other 3 with `stop_steps`.
//!
//! The first `GATED_SKUS` price bodies stand at the gate `price`; the probes of the first `PROBES_NEEDED` regions
//! complete at once, the others stand at the gate `probe_hold` (never opened: only a stop ends them).

use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, DefinitionRef, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, NoError, Retry, RunLimit, RunStop,
    StopRequestAnswer, Task, TaskRunId, TaskRunRef, TaskSpec, WhenFull, Worker, WorkflowContext,
    WorkflowRunId, wait_first,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, LedgerError, StoppableGateAnswer};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, apply_blocking,
    mixed_worker, start_only, start_only_blocking, wait_at_gate, wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const LIMIT_NAME: &str = "dur03_pricing";
pub const LIMIT_MAX_OPEN: u32 = 4;
pub const SKU_COUNT: u32 = 40;
pub const GATED_SKUS: u32 = 8;
pub const PRICE_GATE: &str = "price";
pub const PROBE_HOLD_GATE: &str = "probe_hold";
pub const PROBE_REGIONS: u32 = 5;
pub const PROBES_NEEDED: u32 = 2;
pub const WAIT_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const ISOLATED_PROCESSES: u32 = 4;

pub const LIMIT: RunLimit = RunLimit::new(LIMIT_NAME, LIMIT_MAX_OPEN, WhenFull::Wait);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceIn {
    pub sku: u32,
    pub gated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Price {
    pub sku: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeIn {
    pub region: u32,
    pub hold: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Probe {
    pub region: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepriceIn {
    pub skus: u32,
    pub gated: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Repriced {
    pub count: u32,
    pub probes: u32,
    pub stopped: u32,
}

fn price_retry() -> Retry<NoError> {
    Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn ledger_defect(body: &str, key: &str, error: &LedgerError) -> ! {
    panic!("{body} {key}: the ledger failed: {error}")
}

fn probe_stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn probe_stopped_blocking(attempt: &blocking::Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

/// The scenario holds these probes until the body stops them, so none of them ends first.
fn ended_while_held<T: std::fmt::Debug>(outcome: T) {
    panic!("a probe that the scenario holds ended before it was stopped: {outcome:?}")
}

fn assert_completed(
    outcome: Result<Probe, perennial::StepError<NoError, perennial::sets::StepEndReason>>,
    region: &str,
) {
    match outcome {
        Ok(_) => {}
        Err(_) => panic!("probe {region} ended before its region was met"),
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct PriceSku;

            #[perennial::task]
            impl Task for PriceSku {
                const NAME: &'static str = "dur03_price_sku";
                type Input = PriceIn;
                type Output = Price;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                        .retry(price_retry())
                        .run_limit(LIMIT.per_creating_run())
                }

                async fn run(
                    attempt: Attempt,
                    value: PriceIn,
                ) -> Result<Price, AttemptStop<NoError>> {
                    let key = value.sku.to_string();
                    start_only("price", &key, &attempt).await;
                    if value.gated {
                        wait_at_gate("price", &key, PRICE_GATE).await;
                    }
                    apply("price", &key, &attempt).await;
                    Ok(Price { sku: value.sku })
                }
            }

            pub struct ProbeTask;

            #[perennial::task]
            impl Task for ProbeTask {
                const NAME: &'static str = "dur03_probe";
                type Input = ProbeIn;
                type Output = Probe;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: ProbeIn,
                ) -> Result<Probe, AttemptStop<NoError>> {
                    let key = value.region.to_string();
                    start_only("probe", &key, &attempt).await;
                    if value.hold {
                        let stop_requested = || probe_stopped(&attempt);
                        match ledger::wait_gate_or_stop(PROBE_HOLD_GATE, stop_requested).await {
                            Ok(StoppableGateAnswer::Open) => {}
                            Ok(StoppableGateAnswer::Stopped(_)) => {
                                return Ok(Probe {
                                    region: value.region,
                                });
                            }
                            Ok(StoppableGateAnswer::TimedOut(closed)) => {
                                panic!("probe {key}: the gate {} was never opened", closed.gate)
                            }
                            Err(error) => ledger_defect("probe", &key, &error),
                        }
                    }
                    apply("probe", &key, &attempt).await;
                    Ok(Probe {
                        region: value.region,
                    })
                }
            }

            pub struct Reprice;

            #[perennial::workflow]
            impl DurableFunction for Reprice {
                const NAME: &'static str = "dur03_reprice";
                const VERSION: u16 = 1;
                type Input = RepriceIn;
                type Output = Repriced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: RepriceIn,
                ) -> Result<Repriced, RunStop<NoError>> {
                    let mut priced = Vec::new();
                    for sku in 0..value.skus {
                        priced.push(
                            ctx.start_step(PriceSku::step_call(PriceIn {
                                sku,
                                gated: sku < value.gated,
                            }))
                            .await,
                        );
                    }
                    for outcome in ctx.wait_all_list(priced).await {
                        let _price: Price = outcome?;
                    }
                    let p0 = ctx
                        .start_step(ProbeTask::step_call(ProbeIn {
                            region: 0,
                            hold: false,
                        }))
                        .await;
                    let p1 = ctx
                        .start_step(ProbeTask::step_call(ProbeIn {
                            region: 1,
                            hold: false,
                        }))
                        .await;
                    let p2 = ctx
                        .start_step(ProbeTask::step_call(ProbeIn {
                            region: 2,
                            hold: true,
                        }))
                        .await;
                    let p3 = ctx
                        .start_step(ProbeTask::step_call(ProbeIn {
                            region: 3,
                            hold: true,
                        }))
                        .await;
                    let p4 = ctx
                        .start_step(ProbeTask::step_call(ProbeIn {
                            region: 4,
                            hold: true,
                        }))
                        .await;
                    wait_first!(ctx, until = WAIT_WINDOW, {
                        probe_0 = p0.clone() => {
                            assert_completed(probe_0, "0");
                            wait_first!(ctx, until = WAIT_WINDOW, {
                                probe_1 = p1.clone() => assert_completed(probe_1, "1"),
                                held_2 = p2.clone() => ended_while_held(held_2),
                                held_3 = p3.clone() => ended_while_held(held_3),
                                held_4 = p4.clone() => ended_while_held(held_4),
                                timeout => panic!("no other probe ended"),
                            });
                        }
                        probe_1 = p1.clone() => {
                            assert_completed(probe_1, "1");
                            wait_first!(ctx, until = WAIT_WINDOW, {
                                probe_0 = p0.clone() => assert_completed(probe_0, "0"),
                                held_2 = p2.clone() => ended_while_held(held_2),
                                held_3 = p3.clone() => ended_while_held(held_3),
                                held_4 = p4.clone() => ended_while_held(held_4),
                                timeout => panic!("no other probe ended"),
                            });
                        }
                        held_2 = p2.clone() => ended_while_held(held_2),
                        held_3 = p3.clone() => ended_while_held(held_3),
                        held_4 = p4.clone() => ended_while_held(held_4),
                        timeout => panic!("no probe ended"),
                    });
                    let open_probes = vec![p2, p3, p4];
                    let stopped = u32::try_from(open_probes.len()).expect("the count fits u32");
                    ctx.stop_steps_list(open_probes).await;
                    Ok(Repriced {
                        count: value.skus,
                        probes: PROBES_NEEDED,
                        stopped,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<PriceSku>()
                    .task::<ProbeTask>()
                    .durable_function::<Reprice>()
            }

            pub fn reprice_call(
                input: RepriceIn,
            ) -> DurableFunctionCall<RepriceIn, Repriced, NoError> {
                Reprice::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same tasks and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct PriceSku;

    #[perennial::task]
    impl BlockingTask for PriceSku {
        const NAME: &'static str = "dur03_price_sku";
        type Input = PriceIn;
        type Output = Price;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
                .retry(price_retry())
                .run_limit(LIMIT.per_creating_run())
        }

        fn run(attempt: blocking::Attempt, value: PriceIn) -> Result<Price, AttemptStop<NoError>> {
            let key = value.sku.to_string();
            start_only_blocking("price", &key, &attempt);
            if value.gated {
                wait_at_gate_blocking("price", &key, PRICE_GATE);
            }
            apply_blocking("price", &key, &attempt);
            Ok(Price { sku: value.sku })
        }
    }

    pub struct ProbeTask;

    #[perennial::task]
    impl BlockingTask for ProbeTask {
        const NAME: &'static str = "dur03_probe";
        type Input = ProbeIn;
        type Output = Probe;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: ProbeIn) -> Result<Probe, AttemptStop<NoError>> {
            let key = value.region.to_string();
            start_only_blocking("probe", &key, &attempt);
            if value.hold {
                match ledger::wait_gate_or_stop_blocking(PROBE_HOLD_GATE, || {
                    probe_stopped_blocking(&attempt)
                }) {
                    Ok(StoppableGateAnswer::Open) => {}
                    Ok(StoppableGateAnswer::Stopped(_)) => {
                        return Ok(Probe {
                            region: value.region,
                        });
                    }
                    Ok(StoppableGateAnswer::TimedOut(closed)) => {
                        panic!("probe {key}: the gate {} was never opened", closed.gate)
                    }
                    Err(error) => ledger_defect("probe", &key, &error),
                }
            }
            apply_blocking("probe", &key, &attempt);
            Ok(Probe {
                region: value.region,
            })
        }
    }

    pub struct Reprice;

    #[perennial::workflow]
    impl BlockingDurableFunction for Reprice {
        const NAME: &'static str = "dur03_reprice";
        const VERSION: u16 = 1;
        type Input = RepriceIn;
        type Output = Repriced;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: RepriceIn,
        ) -> Result<Repriced, RunStop<NoError>> {
            let mut priced = Vec::new();
            for sku in 0..value.skus {
                priced.push(ctx.start_step(PriceSku::step_call(PriceIn {
                    sku,
                    gated: sku < value.gated,
                })));
            }
            for outcome in ctx.wait_all_list(priced) {
                let _price: Price = outcome?;
            }
            let p0 = ctx.start_step(ProbeTask::step_call(ProbeIn {
                region: 0,
                hold: false,
            }));
            let p1 = ctx.start_step(ProbeTask::step_call(ProbeIn {
                region: 1,
                hold: false,
            }));
            let p2 = ctx.start_step(ProbeTask::step_call(ProbeIn {
                region: 2,
                hold: true,
            }));
            let p3 = ctx.start_step(ProbeTask::step_call(ProbeIn {
                region: 3,
                hold: true,
            }));
            let p4 = ctx.start_step(ProbeTask::step_call(ProbeIn {
                region: 4,
                hold: true,
            }));
            blocking::wait_first!(ctx, until = WAIT_WINDOW, {
                probe_0 = p0.clone() => {
                    assert_completed(probe_0, "0");
                    blocking::wait_first!(ctx, until = WAIT_WINDOW, {
                        probe_1 = p1.clone() => assert_completed(probe_1, "1"),
                        held_2 = p2.clone() => ended_while_held(held_2),
                        held_3 = p3.clone() => ended_while_held(held_3),
                        held_4 = p4.clone() => ended_while_held(held_4),
                        timeout => panic!("no other probe ended"),
                    });
                }
                probe_1 = p1.clone() => {
                    assert_completed(probe_1, "1");
                    blocking::wait_first!(ctx, until = WAIT_WINDOW, {
                        probe_0 = p0.clone() => assert_completed(probe_0, "0"),
                        held_2 = p2.clone() => ended_while_held(held_2),
                        held_3 = p3.clone() => ended_while_held(held_3),
                        held_4 = p4.clone() => ended_while_held(held_4),
                        timeout => panic!("no other probe ended"),
                    });
                }
                held_2 = p2.clone() => ended_while_held(held_2),
                held_3 = p3.clone() => ended_while_held(held_3),
                held_4 = p4.clone() => ended_while_held(held_4),
                timeout => panic!("no probe ended"),
            });
            let open_probes = vec![p2, p3, p4];
            let stopped = u32::try_from(open_probes.len()).expect("the count fits u32");
            ctx.stop_steps_list(open_probes);
            Ok(Repriced {
                count: value.skus,
                probes: PROBES_NEEDED,
                stopped,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<PriceSku>()
            .blocking_task::<ProbeTask>()
            .blocking_durable_function::<Reprice>()
    }

    pub fn reprice_call(input: RepriceIn) -> DurableFunctionCall<RepriceIn, Repriced, NoError> {
        Reprice::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("dur03-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn reprice_call(
    mode: Mode,
    input: RepriceIn,
) -> DurableFunctionCall<RepriceIn, Repriced, NoError> {
    match mode {
        Mode::Isolated => isolated::reprice_call(input),
        Mode::SharedAsync => shared_async::reprice_call(input),
        Mode::SharedThread => shared_thread::reprice_call(input),
    }
}

pub type RepriceRef = DurableRunRef<RepriceIn, Repriced, NoError>;
pub type PriceTaskRef = TaskRunRef<PriceIn, Price, NoError>;
pub type ProbeTaskRef = TaskRunRef<ProbeIn, Probe, NoError>;

pub fn reprice_ref(id: WorkflowRunId) -> RepriceRef {
    isolated::Reprice::ref_of(id)
}

pub fn price_task_ref(id: TaskRunId) -> PriceTaskRef {
    isolated::PriceSku::ref_of(id)
}

pub fn probe_task_ref(id: TaskRunId) -> ProbeTaskRef {
    isolated::ProbeTask::ref_of(id)
}

pub fn price_definition() -> DefinitionRef<PriceTaskRef> {
    isolated::PriceSku::definition()
}

pub fn probe_definition() -> DefinitionRef<ProbeTaskRef> {
    isolated::ProbeTask::definition()
}
