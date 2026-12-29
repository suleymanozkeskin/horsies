//! Scenario QUE-01: shared infrastructure queues.
//!
//! Queues: `que01_urgent` (priority 1), `que01_reports` (priority 5), `que01_bulk` (priority 9, `Cap::AtMost(2)`);
//! the cluster cap is 3. The durable functions are blocking bodies on thread seats, the graph runs on the seat kind
//! that the tasks do not use, and the tasks are async bodies on the seat kind of the mode, so a worker with one seat
//! of that kind runs the steps one at a time while the wake-ups still have seats.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, Cap,
    ChildAtParentEnd, Cluster, Definitions, DurableFunctionCall, DurableRunRef, Execution, Graph,
    GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec, IsolatedProcesses, NoError, Queue,
    Reason, RunStop, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, StartBy,
    StepError, Task, TaskCall, TaskRunRef, TaskSpec, Worker, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE};
use crate::selection::{Build, Mode};

pub const BULK_CAP: u32 = 2;
pub const CLUSTER_CAP: u32 = 3;
pub const SWEEP_PRIORITIES: [u8; 6] = [4, 2, 6, 1, 5, 3];
pub const URGENT_STEPS: u32 = 3;
pub const REPORT_NODES: u32 = 2;
pub const CAPPED_FAN_STEPS: u32 = 4;
pub const CLUSTER_FAN_URGENT: u32 = 5;
pub const CLUSTER_FAN_BULK: u32 = 4;
pub const PAUSE_START_BY: Duration = Duration::from_secs(2);
pub const BLOCKER_GATE: &str = "que01_blocker";
pub const SINGLE_HOLD_GATE: &str = "que01_single_hold";
pub const FAN_GATE: &str = "que01_fan";
pub const CLUSTER_GATE: &str = "que01_cluster";
pub const MANY_ISOLATED: u32 = 10;
pub const MANY_SEATS: u32 = 10;
pub const THREAD_SEATS: u32 = 12;
pub const URGENT_QUEUE: &str = "que01_urgent";
pub const REPORTS_QUEUE: &str = "que01_reports";
pub const BULK_QUEUE: &str = "que01_bulk";

pub const URGENT: Queue = Queue::new(URGENT_QUEUE, 1);
pub const REPORTS: Queue = Queue::new(REPORTS_QUEUE, 5);
pub const BULK: Queue = Queue::new(BULK_QUEUE, 9).cap(Cap::AtMost(BULK_CAP));

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    pub key: String,
    pub gate: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stepped {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ran {
    pub label: String,
    pub detail: String,
}

pub fn describe_outcome<T, N: Reason>(outcome: &Result<T, StepError<NoError, N>>) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(never)) => match *never {},
        Err(StepError::NotCompleted(failure)) => Reason::code(&failure.reason).text().to_owned(),
    }
}

macro_rules! queued_task {
    (
        $struct:ident, name = $name:literal, body = $body:literal, gated = $gated:literal,
        spec = $spec:expr
    ) => {
        pub struct $struct;
        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = StepIn;
            type Output = Stepped;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                $spec
            }

            async fn run(attempt: Attempt, input: StepIn) -> Result<Stepped, AttemptStop<NoError>> {
                crate::programs::common::start_only($body, &input.key, &attempt).await;
                if $gated {
                    crate::programs::common::wait_at_gate($body, &input.key, &input.gate).await;
                }
                crate::programs::common::apply($body, &input.key, &attempt).await;
                Ok(Stepped { key: input.key })
            }
        }
    };
}

macro_rules! async_program {
    ($module:ident, $execution:expr, $graph_execution:expr) => {
        pub mod $module {
            use super::*;

            queued_task!(
                Blocker,
                name = "que01_blocker",
                body = "blocker",
                gated = true,
                spec = TaskSpec::new($execution, GATED_BODY_TIMEOUT)
            );
            queued_task!(
                UrgentStep,
                name = "que01_urgent_step",
                body = "urgent",
                gated = false,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).queue(URGENT)
            );
            queued_task!(
                ReportTask,
                name = "que01_report_task",
                body = "report",
                gated = false,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).queue(REPORTS)
            );
            queued_task!(
                BulkStep,
                name = "que01_bulk_step",
                body = "bulk",
                gated = false,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).queue(BULK)
            );
            queued_task!(
                HoldUrgent,
                name = "que01_hold_urgent",
                body = "hold_urgent",
                gated = true,
                spec = TaskSpec::new($execution, GATED_BODY_TIMEOUT).queue(URGENT)
            );
            queued_task!(
                HoldBulk,
                name = "que01_hold_bulk",
                body = "hold_bulk",
                gated = true,
                spec = TaskSpec::new($execution, GATED_BODY_TIMEOUT).queue(BULK)
            );

            pub struct ReportGraph;
            #[perennial::workflow]
            impl Graph for ReportGraph {
                const NAME: &'static str = "que01_report_graph";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Stepped;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $graph_execution,
                        WORKFLOW_DEADLINE,
                        RunIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: RunIn) -> GraphEnd<Stepped> {
                    let first = g.task(
                        "first",
                        ReportTask::node_call(StepIn {
                            key: format!("{}-1", value.label),
                            gate: String::new(),
                        }),
                    );
                    let second = g.task(
                        "second",
                        ReportTask::node_call(StepIn {
                            key: format!("{}-2", value.label),
                            gate: String::new(),
                        }),
                    );
                    g.end(&second, AllOf::new().completed(&first).completed(&second))
                }
            }

            pub struct Sweep;
            #[perennial::workflow]
            impl BlockingDurableFunction for Sweep {
                const NAME: &'static str = "que01_sweep";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Ran;
                type Error = NoError;

                fn spec() -> BlockingDurableFunctionSpec<Self> {
                    BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                }

                fn run(
                    ctx: blocking::WorkflowContext,
                    value: RunIn,
                ) -> Result<Ran, RunStop<NoError>> {
                    let steps = SWEEP_PRIORITIES
                        .iter()
                        .map(|priority| {
                            ctx.start_step(
                                BulkStep::step_call(StepIn {
                                    key: format!("p{priority}"),
                                    gate: String::new(),
                                })
                                .priority(*priority),
                            )
                        })
                        .collect();
                    let ends = ctx.wait_all_list(steps);
                    let detail = ends
                        .iter()
                        .map(describe_outcome)
                        .collect::<Vec<_>>()
                        .join(",");
                    Ok(Ran {
                        label: value.label,
                        detail,
                    })
                }
            }

            pub struct Rush;
            #[perennial::workflow]
            impl BlockingDurableFunction for Rush {
                const NAME: &'static str = "que01_rush";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Ran;
                type Error = NoError;

                fn spec() -> BlockingDurableFunctionSpec<Self> {
                    BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                        .other_target(ReportGraph::definition())
                }

                fn run(
                    ctx: blocking::WorkflowContext,
                    value: RunIn,
                ) -> Result<Ran, RunStop<NoError>> {
                    let mut urgent = Vec::new();
                    for n in 1..=URGENT_STEPS {
                        urgent.push(ctx.start_step(UrgentStep::step_call(StepIn {
                            key: format!("u{n}"),
                            gate: String::new(),
                        })));
                    }
                    let child = ctx.start_child(
                        ReportGraph::child_call(RunIn {
                            label: value.label.clone(),
                        }),
                        ChildAtParentEnd::Cancel,
                    );
                    let mut detail = Vec::new();
                    for pending in urgent {
                        let outcome = ctx.wait_all((pending,));
                        detail.push(describe_outcome(&outcome.0));
                    }
                    let child_outcome = ctx.wait_all((child,));
                    detail.push(describe_outcome(&child_outcome.0));
                    Ok(Ran {
                        label: value.label,
                        detail: detail.join(","),
                    })
                }
            }

            pub struct PauseWatch;
            #[perennial::workflow]
            impl BlockingDurableFunction for PauseWatch {
                const NAME: &'static str = "que01_pause_watch";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Ran;
                type Error = NoError;

                fn spec() -> BlockingDurableFunctionSpec<Self> {
                    BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                }

                fn run(
                    ctx: blocking::WorkflowContext,
                    value: RunIn,
                ) -> Result<Ran, RunStop<NoError>> {
                    let outcome = ctx.run_step(
                        BulkStep::step_call(StepIn {
                            key: "paused".to_owned(),
                            gate: String::new(),
                        })
                        .start_by(StartBy::FirstAttempt(PAUSE_START_BY)),
                    );
                    Ok(Ran {
                        label: value.label,
                        detail: describe_outcome(&outcome),
                    })
                }
            }

            pub struct CappedFan;
            #[perennial::workflow]
            impl BlockingDurableFunction for CappedFan {
                const NAME: &'static str = "que01_capped_fan";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Ran;
                type Error = NoError;

                fn spec() -> BlockingDurableFunctionSpec<Self> {
                    BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                        .queue(BULK)
                }

                fn run(
                    ctx: blocking::WorkflowContext,
                    value: RunIn,
                ) -> Result<Ran, RunStop<NoError>> {
                    let mut steps = Vec::new();
                    for n in 1..=CAPPED_FAN_STEPS {
                        steps.push(ctx.start_step(HoldBulk::step_call(StepIn {
                            key: format!("c{n}"),
                            gate: FAN_GATE.to_owned(),
                        })));
                    }
                    let ends = ctx.wait_all_list(steps);
                    let detail = ends
                        .iter()
                        .map(describe_outcome)
                        .collect::<Vec<_>>()
                        .join(",");
                    Ok(Ran {
                        label: value.label,
                        detail,
                    })
                }
            }

            pub struct ClusterFan;
            #[perennial::workflow]
            impl BlockingDurableFunction for ClusterFan {
                const NAME: &'static str = "que01_cluster_fan";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Ran;
                type Error = NoError;

                fn spec() -> BlockingDurableFunctionSpec<Self> {
                    BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                }

                fn run(
                    ctx: blocking::WorkflowContext,
                    value: RunIn,
                ) -> Result<Ran, RunStop<NoError>> {
                    let mut steps = Vec::new();
                    for n in 1..=CLUSTER_FAN_URGENT {
                        steps.push(ctx.start_step(HoldUrgent::step_call(StepIn {
                            key: format!("h{n}"),
                            gate: CLUSTER_GATE.to_owned(),
                        })));
                    }
                    for n in 1..=CLUSTER_FAN_BULK {
                        steps.push(ctx.start_step(HoldBulk::step_call(StepIn {
                            key: format!("b{n}"),
                            gate: CLUSTER_GATE.to_owned(),
                        })));
                    }
                    let ends = ctx.wait_all_list(steps);
                    let detail = ends
                        .iter()
                        .map(describe_outcome)
                        .collect::<Vec<_>>()
                        .join(",");
                    Ok(Ran {
                        label: value.label,
                        detail,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Blocker>()
                    .task::<UrgentStep>()
                    .task::<ReportTask>()
                    .task::<BulkStep>()
                    .task::<HoldUrgent>()
                    .task::<HoldBulk>()
                    .graph::<ReportGraph>()
                    .blocking_durable_function::<Sweep>()
                    .blocking_durable_function::<Rush>()
                    .blocking_durable_function::<PauseWatch>()
                    .blocking_durable_function::<CappedFan>()
                    .blocking_durable_function::<ClusterFan>()
                    .cluster(Cluster::new().cluster_cap(Cap::AtMost(CLUSTER_CAP)))
            }

            pub fn blocker_call(input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
                Blocker::call(input)
            }
            pub fn urgent_step_call(input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
                UrgentStep::call(input)
            }
            pub fn report_task_call(input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
                ReportTask::call(input)
            }
            pub fn bulk_step_call(input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
                BulkStep::call(input)
            }
            pub fn hold_urgent_call(input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
                HoldUrgent::call(input)
            }
            pub fn hold_bulk_call(input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
                HoldBulk::call(input)
            }
            pub fn report_graph_call(input: RunIn) -> GraphCall<RunIn, Stepped> {
                ReportGraph::call(input)
            }
            pub fn sweep_call(input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
                Sweep::call(input)
            }
            pub fn rush_call(input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
                Rush::call(input)
            }
            pub fn pause_watch_call(input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
                PauseWatch::call(input)
            }
            pub fn capped_fan_call(input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
                CappedFan::call(input)
            }
            pub fn cluster_fan_call(input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
                ClusterFan::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated, Execution::Shared);
async_program!(shared_async, Execution::Shared, Execution::Isolated);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn worker(mode: Mode, build: Build) -> Worker {
    let one_seat = match build {
        Build::QueOneSeat => true,
        Build::QueManySeat => false,
        _ => panic!("QUE-01 selects its worker profile with build que_one_seat or que_many_seat"),
    };
    if matches!(mode, Mode::SharedThread) {
        panic!("QUE-01 runs on isolated and shared_async tasks");
    }
    let task_seats = if one_seat { 1 } else { MANY_SEATS };
    let isolated_count = if one_seat { 1 } else { MANY_ISOLATED };
    Worker::new(format!(
        "que01-{}{}",
        if one_seat { "one-" } else { "" },
        mode.name()
    ))
    .isolated(IsolatedProcesses::new(isolated_count))
    .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: task_seats,
        max_drain_time: MAX_DRAIN_TIME,
    }))
    .shared_thread(SharedThreadProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: THREAD_SEATS,
        max_drain_time: MAX_DRAIN_TIME,
    }))
    .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
    .claim_lease(CLAIM_LEASE)
    .beat_interval(BEAT_INTERVAL)
    .self_stop_after(SELF_STOP_AFTER)
    .liveness_margin(LIVENESS_MARGIN)
    .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn blocker_call(mode: Mode, input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
    match mode {
        Mode::Isolated => isolated::blocker_call(input),
        Mode::SharedAsync => shared_async::blocker_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn hold_bulk_call(mode: Mode, input: StepIn) -> TaskCall<StepIn, Stepped, NoError> {
    match mode {
        Mode::Isolated => isolated::hold_bulk_call(input),
        Mode::SharedAsync => shared_async::hold_bulk_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn report_graph_call(mode: Mode, input: RunIn) -> GraphCall<RunIn, Stepped> {
    match mode {
        Mode::Isolated => isolated::report_graph_call(input),
        Mode::SharedAsync => shared_async::report_graph_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn sweep_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
    match mode {
        Mode::Isolated => isolated::sweep_call(input),
        Mode::SharedAsync => shared_async::sweep_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn rush_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
    match mode {
        Mode::Isolated => isolated::rush_call(input),
        Mode::SharedAsync => shared_async::rush_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn pause_watch_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
    match mode {
        Mode::Isolated => isolated::pause_watch_call(input),
        Mode::SharedAsync => shared_async::pause_watch_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn capped_fan_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
    match mode {
        Mode::Isolated => isolated::capped_fan_call(input),
        Mode::SharedAsync => shared_async::capped_fan_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub fn cluster_fan_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
    match mode {
        Mode::Isolated => isolated::cluster_fan_call(input),
        Mode::SharedAsync => shared_async::cluster_fan_call(input),
        Mode::SharedThread => panic!("QUE-01 runs on isolated and shared_async tasks"),
    }
}

pub type TaskRef = TaskRunRef<StepIn, Stepped, NoError>;
pub type RunRefAlias = DurableRunRef<RunIn, Ran, NoError>;
pub type ReportGraphRef = GraphRunRef<RunIn, Stepped>;

pub fn task_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated::Blocker::ref_of(id)
}

pub fn blocker_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated::Blocker::ref_of(id)
}

pub fn urgent_step_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated::UrgentStep::ref_of(id)
}

pub fn report_task_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated::ReportTask::ref_of(id)
}

pub fn bulk_step_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated::BulkStep::ref_of(id)
}

pub fn sweep_ref(id: perennial::WorkflowRunId) -> RunRefAlias {
    isolated::Sweep::ref_of(id)
}

pub fn rush_ref(id: perennial::WorkflowRunId) -> RunRefAlias {
    isolated::Rush::ref_of(id)
}

pub fn pause_watch_ref(id: perennial::WorkflowRunId) -> RunRefAlias {
    isolated::PauseWatch::ref_of(id)
}

pub fn capped_fan_ref(id: perennial::WorkflowRunId) -> RunRefAlias {
    isolated::CappedFan::ref_of(id)
}

pub fn cluster_fan_ref(id: perennial::WorkflowRunId) -> RunRefAlias {
    isolated::ClusterFan::ref_of(id)
}

pub fn report_graph_ref(id: perennial::WorkflowRunId) -> ReportGraphRef {
    isolated::ReportGraph::ref_of(id)
}

pub fn report_graph_definition() -> perennial::DefinitionRef<ReportGraphRef> {
    isolated::ReportGraph::definition()
}

pub fn bulk_step_definition() -> perennial::DefinitionRef<TaskRef> {
    isolated::BulkStep::definition()
}

pub fn urgent_step_definition() -> perennial::DefinitionRef<TaskRef> {
    isolated::UrgentStep::definition()
}

pub fn report_task_definition() -> perennial::DefinitionRef<TaskRef> {
    isolated::ReportTask::definition()
}

pub fn hold_bulk_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated::HoldBulk::ref_of(id)
}

pub fn hold_urgent_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated::HoldUrgent::ref_of(id)
}
