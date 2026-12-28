//! The definitions, the runs and the connection of the recorded calls. The names are the names of the Python table
//! (`clients/python/tests/wire_answer_calls.py`), which made the record.

use std::convert::Infallible;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate as perennial;
use crate::*;

const DAY: Duration = Duration::from_secs(86_400);
pub(super) const TASK_UUID: &str = "0192f6b0-0000-7000-8000-0000000000a1";
pub(super) const WORKFLOW_UUID: &str = "0192f6b0-0000-7000-8000-0000000000b1";
pub(super) const PRICE: PublishedValue<i64> = PublishedValue::new("sample_price");
pub(super) const SIGNAL: Signal<Numbered, Infallible> = Signal::new("sample_signal", 4);
pub(super) const QUESTION: Signal<Numbered, i64> = Signal::new("sample_question", 4);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Numbered {
    pub(super) n: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
/// Its data has the form of the Python class `SampleError`, which made the record.
#[serde(untagged)]
pub(super) enum SampleFailure {
    #[perennial(code = "SAMPLE_ERROR")]
    SampleError { why: String },
}

pub(super) struct SampleTask;

#[perennial::task]
impl Task for SampleTask {
    const NAME: &'static str = "sample_task";
    type Input = i64;
    type Output = i64;
    type Error = SampleFailure;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<SampleFailure>> {
        Ok(input)
    }
}

pub(super) struct SampleFlow;

#[perennial::workflow]
impl DurableFunction for SampleFlow {
    const NAME: &'static str = "sample_flow";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = SampleFailure;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(7))
            .signal(SIGNAL)
            .signal(QUESTION)
    }
    async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<SampleFailure>> {
        Ok(input)
    }
}

pub(super) struct SampleGraph;

#[perennial::workflow]
impl Graph for SampleGraph {
    const NAME: &'static str = "sample_graph";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, 1)
            .retention(Retention::days(7))
            .signal(SIGNAL)
    }
    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<i64> {
        let node = g.task("node", SampleTask::node_call(input));
        g.end(&node, AllOf::new().completed(&node))
    }
}

pub(super) type TaskRun = TaskRunRef<i64, i64, SampleFailure>;
pub(super) type FlowRun = DurableRunRef<i64, i64, SampleFailure>;
pub(super) type GraphRun = GraphRunRef<i64, i64>;

pub(super) fn task_id() -> TaskRunId {
    let id = uuid::Uuid::parse_str(TASK_UUID).expect("a UUID");
    TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(id))
}

pub(super) fn workflow_id() -> WorkflowRunId {
    let id = uuid::Uuid::parse_str(WORKFLOW_UUID).expect("a UUID");
    WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(id))
}

pub(super) fn task_run() -> TaskRun {
    SampleTask::ref_of(task_id())
}

pub(super) fn flow_run() -> FlowRun {
    SampleFlow::ref_of(workflow_id())
}

pub(super) fn graph_run() -> GraphRun {
    SampleGraph::ref_of(workflow_id())
}

pub(super) fn key() -> Once {
    Once::keep("sample key", Duration::from_secs(60))
}

pub(super) fn schedule() -> Schedule {
    Schedule::new(
        "sample_schedule",
        SampleTask::call(1),
        SchedulePattern::daily(3, 0),
        chrono_tz::UTC,
        1,
    )
}

pub(super) struct SampleDatabaseStep;

impl DatabaseStepTask for SampleDatabaseStep {
    const NAME: &'static str = "sample_database_step";
    type Input = i64;
    type Output = i64;
    type Error = SampleFailure;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }
    async fn run(
        _tx: &mut CallerTransaction<'_>,
        input: i64,
    ) -> Result<i64, DatabaseStepStop<SampleFailure>> {
        Ok(input)
    }
}

const LIMIT: RunLimit = RunLimit::new("sample_limit", 1, WhenFull::Refuse);

pub(super) struct SampleLimitedTask;

#[perennial::task]
impl Task for SampleLimitedTask {
    const NAME: &'static str = "sample_limited_task";
    type Input = i64;
    type Output = i64;
    type Error = SampleFailure;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .retry(Retry::none())
            .retention(Retention::days(7))
            .run_limit(LIMIT)
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<SampleFailure>> {
        Ok(input)
    }
}

pub(super) struct SampleLimitedFlow;

#[perennial::workflow]
impl DurableFunction for SampleLimitedFlow {
    const NAME: &'static str = "sample_limited_flow";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = SampleFailure;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(7))
            .signal(SIGNAL)
            .run_limit(LIMIT)
    }
    async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<SampleFailure>> {
        Ok(input)
    }
}

/// The value codec of the record: the encoded bytes start with a prefix, and `erased` stands for an erased value.
pub(super) struct SampleCodec;

impl perennial_core::values::ValueCodec for SampleCodec {
    fn encode(&self, data: &[u8], _context: &perennial_core::values::CodecContext) -> Vec<u8> {
        [b"encoded ", data].concat()
    }

    fn decode(
        &self,
        data: &[u8],
        _context: &perennial_core::values::CodecContext,
    ) -> Option<Vec<u8>> {
        (data != b"erased").then(|| data.strip_prefix(b"encoded ").unwrap_or(data).to_vec())
    }
}

/// A connection of the caller that runs every statement and gives no row.
pub(super) struct EmptyConnection;

impl CallerConnection for EmptyConnection {
    async fn execute(
        &mut self,
        _statement: &str,
        _params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        Ok(0)
    }

    async fn query(
        &mut self,
        _statement: &str,
        _params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Ok(Vec::new())
    }
}

/// The client of the sample definitions. It opens no connection.
pub(super) fn sample_client() -> Client {
    let definitions = Definitions::new()
        .task::<SampleTask>()
        .task::<SampleLimitedTask>()
        .database_step_task::<SampleDatabaseStep>()
        .durable_function::<SampleFlow>()
        .durable_function::<SampleLimitedFlow>()
        .graph::<SampleGraph>();
    let config = Config::new(Database::new("postgresql://sample.invalid/sample")).app_database(
        AppDatabase::new(
            "orders",
            "postgresql://sample.invalid/orders",
            RelayWake::Poll(Duration::from_secs(1)),
        ),
    );
    Client::create(definitions, config).expect("the sample definitions pass the checks")
}
