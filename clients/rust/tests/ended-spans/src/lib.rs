//! The app of the attempt-span tests: tasks in each execution mode that complete, fail or outlive their deadline, a
//! graph of three nodes across the modes, and a durable function that runs that graph as a child; and the worker that
//! serves them with an OTLP trace endpoint.

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Config, Database, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, IsolatedProcesses,
    NoError, PerennialError, RunStop, SharedAsyncProcesses, SharedProcessSpec, Task, TaskSpec,
    Telemetry, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

pub mod otlp;

/// The timeout of the tasks that outlive it. The worker kills the child of an isolated one [`CANCEL_GRACE`] after it, and
/// a shared child ends the attempt of a shared one in that time.
pub const TASK_TIMEOUT: Duration = Duration::from_secs(2);

/// The cancel grace of the tasks that outlive their timeout.
const CANCEL_GRACE: Duration = Duration::from_secs(1);

/// How long a body that outlives its timeout waits: far past [`TASK_TIMEOUT`].
const BODY_WAIT: Duration = Duration::from_secs(60);

/// The timeout of the tasks that complete or fail.
const COMPLETE_TIMEOUT: Duration = Duration::from_secs(30);

/// The deadline of the workflow runs.
const RUN_DEADLINE: Duration = Duration::from_secs(300);

pub struct HoldUntilTimeout;

#[perennial::task]
impl Task for HoldUntilTimeout {
    const NAME: &'static str = "span_hold_until_timeout";
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, TASK_TIMEOUT).cancel_grace(CANCEL_GRACE)
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        tokio::time::sleep(BODY_WAIT).await;
        Ok(())
    }
}

/// An isolated task that completes.
pub struct IsolatedValue;

#[perennial::task]
impl Task for IsolatedValue {
    const NAME: &'static str = "span_isolated_value";
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, COMPLETE_TIMEOUT)
    }

    async fn run(_attempt: Attempt, input: u32) -> Result<u32, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// A shared task that completes.
pub struct SharedValue;

#[perennial::task]
impl Task for SharedValue {
    const NAME: &'static str = "span_shared_value";
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, COMPLETE_TIMEOUT)
    }

    async fn run(_attempt: Attempt, input: u32) -> Result<u32, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// The declared failure of [`IsolatedRejects`].
#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum SpanError {
    #[perennial(code = "SPAN_REJECTED")]
    Rejected { why: String },
}

/// An isolated task that fails with a declared error.
pub struct IsolatedRejects;

#[perennial::task]
impl Task for IsolatedRejects {
    const NAME: &'static str = "span_isolated_rejects";
    type Input = u32;
    type Output = u32;
    type Error = SpanError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, COMPLETE_TIMEOUT)
    }

    async fn run(_attempt: Attempt, _input: u32) -> Result<u32, AttemptStop<SpanError>> {
        Err(AttemptStop::Failed(SpanError::Rejected {
            why: "declined".to_owned(),
        }))
    }
}

/// A shared task that outlives its timeout: its child ends the attempt at the deadline.
pub struct SharedHolds;

#[perennial::task]
impl Task for SharedHolds {
    const NAME: &'static str = "span_shared_holds";
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, TASK_TIMEOUT).cancel_grace(CANCEL_GRACE)
    }

    async fn run(_attempt: Attempt, input: u32) -> Result<u32, AttemptStop<NoError>> {
        tokio::time::sleep(BODY_WAIT).await;
        Ok(input)
    }
}

/// The names of the tasks of the nodes of [`SpanChain`], in the order of its nodes.
pub const CHAIN_NODE_TASKS: [&str; 3] = [SharedValue::NAME, IsolatedValue::NAME, SharedValue::NAME];

/// A graph of three nodes across the modes: a shared task, an isolated task, a shared task.
pub struct SpanChain;

#[perennial::workflow]
impl Graph for SpanChain {
    const NAME: &'static str = "span_chain";
    const VERSION: u16 = 1;
    type Input = u32;
    type Output = u32;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RUN_DEADLINE, 1).check_input(1)
    }

    fn build(g: &mut GraphBuilder, input: u32) -> GraphEnd<u32> {
        let first = g.task("first", SharedValue::node_call(input));
        let second = g.task_after(
            "second",
            IsolatedValue::node_call(input),
            AllOf::new().completed(&first),
        );
        let third = g.task_after(
            "third",
            SharedValue::node_call(input),
            AllOf::new().completed(&second),
        );
        g.end(&third, AllOf::new().completed(&third))
    }
}

/// A durable function that runs [`SpanChain`] as a child and returns its output.
pub struct GraphUnderDurable;

#[perennial::workflow]
impl DurableFunction for GraphUnderDurable {
    const NAME: &'static str = "span_graph_under_durable";
    const VERSION: u16 = 1;
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RUN_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
        match ctx.run_child(SpanChain::child_call(input)).await {
            Ok(value) => Ok(value),
            // The test compares the output with its input, so a child that did not complete fails it.
            Err(_refused) => Ok(u32::MAX),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<HoldUntilTimeout>()
        .task::<IsolatedValue>()
        .task::<SharedValue>()
        .task::<IsolatedRejects>()
        .task::<SharedHolds>()
        .graph::<SpanChain>()
        .durable_function::<GraphUnderDurable>()
}

/// The config of the worker: one isolated child and one shared child, spans exported to `otlp_trace_endpoint`.
pub fn worker_config(database_url: &str, otlp_trace_endpoint: &str) -> Config {
    let shared = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 4,
        max_drain_time: Duration::from_secs(5),
    });
    Config::new(Database::new(database_url))
        .worker(
            Worker::new("ended-spans")
                .isolated(IsolatedProcesses::new(1))
                .shared_async(shared)
                .workflows(WorkflowPolicy::new(3)),
        )
        .telemetry(Telemetry::new().otlp_trace_endpoint(otlp_trace_endpoint))
}
