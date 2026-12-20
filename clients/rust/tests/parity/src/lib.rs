//! The Rust side of the parity runs (`crossclient/parity/runner.py`) on v0.9.0.
//!
//! Defines the parity tasks (isolated, shared async, shared thread), graphs
//! (`parity_chain`, `parity_child`, `parity_parent`), code schedule
//! (`parity_slots`), worker profiles, and scenario runner.

use std::time::Duration;

use chrono_tz::Tz;
use horsies::{
    blocking, AllOf, Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Client, CommandOutcome,
    Config, Database, Definitions, Execution, Graph, GraphBuilder, GraphEnd, GraphNodeEndReason,
    GraphRunRef, GraphSpec, HorsiesError, InvalidConfig, IsolatedProcesses, KeyedSendOutcome,
    NoError, NodeOutcome, NodeOutcomeValue, OnStopRequest, Once, Queue, RerunOutcome, Retention,
    Retry, RunDeadline, RunningSteps, Schedule, SchedulePattern, Scheduler, SendOutcome,
    SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, StartOutcome,
    StopRequestAnswer, Task, TaskRunRef, TaskSpec, WaitError, Worker, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

/// The database of this side of the run.
pub const DATABASE_URL_ENV: &str = "HORSIES_PARITY_DATABASE_URL";

pub const ISOLATED: &str = "isolated-1";
pub const SHARED_ASYNC: &str = "shared-async-1x4";
pub const SHARED_THREAD: &str = "shared-thread-1x4";

const PARITY_QUEUE: Queue = Queue::new("default", 1);

/// How long a task that must time out sleeps: far past its 1 s deadline.
const PAST_THE_DEADLINE: Duration = Duration::from_secs(30);

/// How long a stopping worker waits for its tasks.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub const CHAIN_NAME: &str = "parity_chain";
pub const CHILD_NAME: &str = "parity_child";
pub const PARENT_NAME: &str = "parity_parent";

pub const SCHEDULE_NAME: &str = "parity_slots";
pub const SLOT_TASK_NAME: &str = "parity.add";
const SCHEDULE_INTERVAL: Duration = Duration::from_secs(60 * 60);
const SCHEDULE_MAX_CATCH_UP_RUNS: u32 = 2;
const SCHEDULE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The longest wait for the end of a rerun source.
const RESULT_WAIT: Duration = Duration::from_secs(30);

/// The codes of the parity tasks' own errors.
#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum ParityCode {
    #[horsies(code = "REFUSED")]
    Refused { detail: String },
    #[horsies(code = "TRANSIENT")]
    Transient { detail: String },
    #[horsies(code = "UPSTREAM_FAILED")]
    UpstreamFailed { detail: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddInput {
    pub a: i64,
    pub b: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValueInput {
    pub value: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoubleInput {
    pub upstream: NodeOutcomeValue<i64, NoError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoubleChildInput {
    pub upstream: NodeOutcomeValue<i64, NoError, GraphNodeEndReason>,
}

fn transient_retry() -> Retry<ParityCode> {
    Retry::fixed(3, Duration::from_secs(1))
        .on(ParityCode::TRANSIENT)
        .jitter_pct(10)
}

// ---- Isolated ----

pub struct Add;
impl Task for Add {
    const NAME: &'static str = "parity.add";
    type Input = AddInput;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .on_stop_request(OnStopRequest::KillAfterGrace)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: AddInput) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.a + input.b)
    }
}

pub struct Refuse;
impl Task for Refuse {
    const NAME: &'static str = "parity.refuse";
    type Input = ValueInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .on_stop_request(OnStopRequest::KillAfterGrace)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: ValueInput) -> Result<i64, AttemptStop<ParityCode>> {
        Err(ParityCode::Refused {
            detail: format!("refused {}", input.value),
        }
        .into())
    }
}

pub struct Transient;
impl Task for Transient {
    const NAME: &'static str = "parity.transient";
    type Input = ValueInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .on_stop_request(OnStopRequest::KillAfterGrace)
            .retry(transient_retry())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: ValueInput) -> Result<i64, AttemptStop<ParityCode>> {
        Err(ParityCode::Transient {
            detail: format!("transient {}", input.value),
        }
        .into())
    }
}

pub struct SleepPastDeadline;
impl BlockingTask for SleepPastDeadline {
    const NAME: &'static str = "parity.sleep_past_deadline";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(1))
            .queue(PARITY_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .on_stop_request(OnStopRequest::KillAfterGrace)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(PAST_THE_DEADLINE);
        Ok("late".to_owned())
    }
}

pub struct Double;
impl Task for Double {
    const NAME: &'static str = "parity.double";
    type Input = DoubleInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .on_stop_request(OnStopRequest::KillAfterGrace)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: DoubleInput) -> Result<i64, AttemptStop<ParityCode>> {
        match input.upstream.into_inner() {
            NodeOutcome::Completed(value) => Ok(value * 2),
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => Err(ParityCode::UpstreamFailed {
                detail: "the upstream failed".to_owned(),
            }
            .into()),
        }
    }
}

pub struct DoubleChild;
impl Task for DoubleChild {
    const NAME: &'static str = "parity.double_child";
    type Input = DoubleChildInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .on_stop_request(OnStopRequest::KillAfterGrace)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(
        _attempt: Attempt,
        input: DoubleChildInput,
    ) -> Result<i64, AttemptStop<ParityCode>> {
        match input.upstream.into_inner() {
            NodeOutcome::Completed(value) => Ok(value * 2),
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => Err(ParityCode::UpstreamFailed {
                detail: "the upstream child failed".to_owned(),
            }
            .into()),
        }
    }
}

// ---- Shared async ----

pub struct AddAsync;
impl Task for AddAsync {
    const NAME: &'static str = "parity.add_async";
    type Input = AddInput;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: AddInput) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.a + input.b)
    }
}

pub struct RefuseAsync;
impl Task for RefuseAsync {
    const NAME: &'static str = "parity.refuse_async";
    type Input = ValueInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: ValueInput) -> Result<i64, AttemptStop<ParityCode>> {
        Err(ParityCode::Refused {
            detail: format!("refused {}", input.value),
        }
        .into())
    }
}

pub struct TransientAsync;
impl Task for TransientAsync {
    const NAME: &'static str = "parity.transient_async";
    type Input = ValueInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .retry(transient_retry())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: ValueInput) -> Result<i64, AttemptStop<ParityCode>> {
        Err(ParityCode::Transient {
            detail: format!("transient {}", input.value),
        }
        .into())
    }
}

pub struct AsyncPastDeadline;
impl Task for AsyncPastDeadline {
    const NAME: &'static str = "parity.async_past_deadline";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(1))
            .queue(PARITY_QUEUE)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        let deadline = tokio::time::Instant::now() + PAST_THE_DEADLINE;
        while tokio::time::Instant::now() < deadline {
            if matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_)) {
                return Ok("late".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok("late".to_owned())
    }
}

// ---- Shared thread ----

pub struct AddThread;
impl BlockingTask for AddThread {
    const NAME: &'static str = "parity.add_thread";
    type Input = AddInput;
    type Output = i64;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, input: AddInput) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.a + input.b)
    }
}

pub struct RefuseThread;
impl BlockingTask for RefuseThread {
    const NAME: &'static str = "parity.refuse_thread";
    type Input = ValueInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, input: ValueInput) -> Result<i64, AttemptStop<ParityCode>> {
        Err(ParityCode::Refused {
            detail: format!("refused {}", input.value),
        }
        .into())
    }
}

pub struct TransientThread;
impl BlockingTask for TransientThread {
    const NAME: &'static str = "parity.transient_thread";
    type Input = ValueInput;
    type Output = i64;
    type Error = ParityCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PARITY_QUEUE)
            .retry(transient_retry())
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, input: ValueInput) -> Result<i64, AttemptStop<ParityCode>> {
        Err(ParityCode::Transient {
            detail: format!("transient {}", input.value),
        }
        .into())
    }
}

pub struct ThreadPastDeadline;
impl BlockingTask for ThreadPastDeadline {
    const NAME: &'static str = "parity.thread_past_deadline";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(1))
            .queue(PARITY_QUEUE)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(PAST_THE_DEADLINE);
        Ok("late".to_owned())
    }
}

// ---- Graphs ----

pub struct ParityChain;
#[horsies::workflow]
impl Graph for ParityChain {
    const NAME: &'static str = CHAIN_NAME;
    const VERSION: u16 = 1;
    type Input = ();
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Isolated, RunDeadline::NoDeadline, ())
            .queue(PARITY_QUEUE)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<i64> {
        let first = g.task("add", Add::call(AddInput { a: 2, b: 3 }));
        let second = g.task_after(
            "double",
            Double::call(DoubleInput {
                upstream: first.outcome(),
            }),
            AllOf::new().completed(&first),
        );
        g.end(&second, AllOf::new().completed(&second))
    }
}

pub struct ParityChild;
#[horsies::workflow]
impl Graph for ParityChild {
    const NAME: &'static str = CHILD_NAME;
    const VERSION: u16 = 1;
    type Input = ();
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Isolated, RunDeadline::NoDeadline, ())
            .queue(PARITY_QUEUE)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<i64> {
        let added = g.task("add", Add::call(AddInput { a: 2, b: 3 }));
        g.end(&added, AllOf::new().completed(&added))
    }
}

pub struct ParityParent;
#[horsies::workflow]
impl Graph for ParityParent {
    const NAME: &'static str = PARENT_NAME;
    const VERSION: u16 = 1;
    type Input = ();
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Isolated, RunDeadline::NoDeadline, ())
            .queue(PARITY_QUEUE)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<i64> {
        let child = g.child("child", ParityChild::call(()));
        let doubled = g.task_after(
            "double",
            DoubleChild::call(DoubleChildInput {
                upstream: child.outcome(),
            }),
            AllOf::new().completed(&child),
        );
        g.end(&doubled, AllOf::new().completed(&doubled))
    }
}

// ---- App definitions & builder ----

pub fn definitions() -> Definitions {
    let slots = Schedule::new(
        SCHEDULE_NAME,
        Add::call(AddInput { a: 2, b: 3 }),
        SchedulePattern::interval(SCHEDULE_INTERVAL),
        Tz::UTC,
        SCHEDULE_MAX_CATCH_UP_RUNS,
    );

    Definitions::new()
        .task::<Add>()
        .task::<Refuse>()
        .task::<Transient>()
        .blocking_task::<SleepPastDeadline>()
        .task::<Double>()
        .task::<DoubleChild>()
        .task::<AddAsync>()
        .task::<RefuseAsync>()
        .task::<TransientAsync>()
        .task::<AsyncPastDeadline>()
        .blocking_task::<AddThread>()
        .blocking_task::<RefuseThread>()
        .blocking_task::<TransientThread>()
        .blocking_task::<ThreadPastDeadline>()
        .graph::<ParityChain>()
        .graph::<ParityChild>()
        .graph::<ParityParent>()
        .schedule(slots)
}

fn worker_for_profile(profile: &str) -> Result<Worker, String> {
    let wf_policy = WorkflowPolicy::new(3);
    match profile {
        ISOLATED => Ok(Worker::new(ISOLATED)
            .isolated(IsolatedProcesses::new(1))
            .workflows(wf_policy)),
        SHARED_ASYNC => Ok(Worker::new(SHARED_ASYNC)
            .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
                count: 1,
                seats_per_process: 4,
                max_drain_time: DRAIN_TIMEOUT,
            }))
            .workflows(wf_policy)),
        SHARED_THREAD => Ok(Worker::new(SHARED_THREAD)
            .shared_thread(SharedThreadProcesses::new(SharedProcessSpec {
                count: 1,
                seats_per_process: 4,
                max_drain_time: DRAIN_TIMEOUT,
            }))
            .workflows(wf_policy)),
        other => Err(format!("unknown parity worker profile: {other}")),
    }
}

pub fn build_sender_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let config = Config::new(Database::new(database_url).pool_size(5));
    Client::create(definitions(), config)
}

pub fn build_worker_client(database_url: &str, profile: &str) -> Result<Client, String> {
    let worker = worker_for_profile(profile)?;
    let config = Config::new(Database::new(database_url).pool_size(5)).worker(worker);
    Client::create(definitions(), config).map_err(|e| e.to_string())
}

pub fn build_scheduler_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let config = Config::new(Database::new(database_url).pool_size(5))
        .worker(Worker::new("parity-scheduler").isolated(IsolatedProcesses::new(1)))
        .scheduler(Scheduler::new().check_interval(SCHEDULE_CHECK_INTERVAL));
    Client::create(definitions(), config)
}

// ---- Scenarios ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendSpec {
    pub task_name: &'static str,
    pub kwargs: &'static [(&'static str, i64)],
    pub idempotency_key: Option<&'static str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    Pause,
    Resume,
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowAction {
    pub kind: ActionKind,
    pub index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rerun {
    pub source: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Health {
    NotPinged,
    Pinged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStart {
    BeforeSends,
    AfterActions,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scenario {
    pub name: &'static str,
    pub profiles: &'static [&'static str],
    pub sends: &'static [SendSpec],
    pub workflows: &'static [&'static str],
    pub actions: &'static [WorkflowAction],
    pub worker_start: WorkerStart,
    pub reruns: &'static [Rerun],
    pub health: Health,
}

const fn send(task_name: &'static str, kwargs: &'static [(&'static str, i64)]) -> SendSpec {
    SendSpec {
        task_name,
        kwargs,
        idempotency_key: None,
    }
}

pub const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "isolated_outcomes",
        profiles: &[ISOLATED],
        sends: &[
            send("parity.add", &[("a", 2), ("b", 3)]),
            send("parity.refuse", &[("value", 7)]),
            send("parity.transient", &[("value", 1)]),
        ],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "shared_async_outcomes",
        profiles: &[SHARED_ASYNC],
        sends: &[
            send("parity.add_async", &[("a", 2), ("b", 3)]),
            send("parity.refuse_async", &[("value", 7)]),
            send("parity.transient_async", &[("value", 1)]),
        ],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "shared_thread_outcomes",
        profiles: &[SHARED_THREAD],
        sends: &[
            send("parity.add_thread", &[("a", 2), ("b", 3)]),
            send("parity.refuse_thread", &[("value", 7)]),
            send("parity.transient_thread", &[("value", 1)]),
        ],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "isolated_timeout",
        profiles: &[ISOLATED],
        sends: &[send("parity.sleep_past_deadline", &[])],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "shared_async_timeout_cancel_grace",
        profiles: &[SHARED_ASYNC],
        sends: &[send("parity.async_past_deadline", &[])],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "shared_thread_timeout",
        profiles: &[SHARED_THREAD],
        sends: &[send("parity.thread_past_deadline", &[])],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "idempotency_key",
        profiles: &[ISOLATED],
        sends: &[
            SendSpec {
                task_name: "parity.add",
                kwargs: &[("a", 1), ("b", 1)],
                idempotency_key: Some("parity-key"),
            },
            SendSpec {
                task_name: "parity.add",
                kwargs: &[("a", 1), ("b", 1)],
                idempotency_key: Some("parity-key"),
            },
        ],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "workflow_chain",
        profiles: &[ISOLATED],
        sends: &[],
        workflows: &[CHAIN_NAME],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "several_workers",
        profiles: &[SHARED_ASYNC, SHARED_THREAD],
        sends: &[
            send("parity.add_async", &[("a", 2), ("b", 3)]),
            send("parity.add_thread", &[("a", 2), ("b", 3)]),
        ],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "workflow_pause_resume_cancel",
        profiles: &[ISOLATED],
        sends: &[],
        workflows: &[CHAIN_NAME, CHAIN_NAME],
        actions: &[
            WorkflowAction {
                kind: ActionKind::Pause,
                index: 0,
            },
            WorkflowAction {
                kind: ActionKind::Resume,
                index: 0,
            },
            WorkflowAction {
                kind: ActionKind::Cancel,
                index: 1,
            },
        ],
        worker_start: WorkerStart::AfterActions,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "sub_workflow",
        profiles: &[ISOLATED],
        sends: &[],
        workflows: &[PARENT_NAME],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "schedule_slots",
        profiles: &[ISOLATED],
        sends: &[],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::NotPinged,
    },
    Scenario {
        name: "worker_health",
        profiles: &[ISOLATED, SHARED_ASYNC],
        sends: &[],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[],
        health: Health::Pinged,
    },
    Scenario {
        name: "rerun",
        profiles: &[ISOLATED],
        sends: &[send("parity.refuse", &[("value", 7)])],
        workflows: &[],
        actions: &[],
        worker_start: WorkerStart::BeforeSends,
        reruns: &[Rerun { source: 0 }],
        health: Health::NotPinged,
    },
];

pub fn scenario_named(name: &str) -> Option<&'static Scenario> {
    SCENARIOS.iter().find(|scenario| scenario.name == name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendRefused(pub String);

fn member(spec: &SendSpec, name: &str) -> Result<i64, SendRefused> {
    spec.kwargs
        .iter()
        .find(|(key, _)| *key == name)
        .map(|(_, value)| *value)
        .ok_or_else(|| SendRefused(format!("{} has no input {name}", spec.task_name)))
}

enum SentRun {
    Refuse(TaskRunRef<ValueInput, i64, ParityCode>),
    Other(String),
}

impl SentRun {
    fn id_text(&self) -> String {
        match self {
            SentRun::Refuse(r) => r.id().to_string(),
            SentRun::Other(id) => id.clone(),
        }
    }
}

async fn send_task_call<I, O, E>(
    client: &Client,
    spec: &SendSpec,
    call: horsies::TaskCall<I, O, E>,
) -> Result<TaskRunRef<I, O, E>, SendRefused>
where
    I: horsies::Value,
    O: horsies::Value,
    E: HorsiesError,
{
    match spec.idempotency_key {
        Some(key) => match client
            .send_keyed(call, Once::keep(key, Duration::from_secs(86_400)))
            .await
        {
            KeyedSendOutcome::Sent(sent) => Ok(sent.run),
            KeyedSendOutcome::KeyConflict(_) => Err(SendRefused(format!(
                "keyed send of {} refused: the key names a run of another request",
                spec.task_name
            ))),
            KeyedSendOutcome::NotSent(reason) => Err(SendRefused(format!(
                "keyed send of {} refused: {reason}",
                spec.task_name
            ))),
            KeyedSendOutcome::MaybeSent(_) => Err(SendRefused(format!(
                "keyed send of {} may have happened",
                spec.task_name
            ))),
        },
        None => match client.send(call).await {
            SendOutcome::Sent(sent) => Ok(sent.run),
            SendOutcome::NotSent(reason) => Err(SendRefused(format!(
                "send of {} refused: {reason}",
                spec.task_name
            ))),
            SendOutcome::MaybeSent(_) => Err(SendRefused(format!(
                "send of {} may have happened",
                spec.task_name
            ))),
        },
    }
}

async fn send_one(client: &Client, spec: &SendSpec) -> Result<SentRun, SendRefused> {
    match spec.task_name {
        "parity.add" => {
            let input = AddInput {
                a: member(spec, "a")?,
                b: member(spec, "b")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, Add::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.refuse" => {
            let input = ValueInput {
                value: member(spec, "value")?,
            };
            Ok(SentRun::Refuse(
                send_task_call(client, spec, Refuse::call(input)).await?,
            ))
        }
        "parity.transient" => {
            let input = ValueInput {
                value: member(spec, "value")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, Transient::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.sleep_past_deadline" => Ok(SentRun::Other(
            send_task_call(client, spec, SleepPastDeadline::call(()))
                .await?
                .id()
                .to_string(),
        )),
        "parity.add_async" => {
            let input = AddInput {
                a: member(spec, "a")?,
                b: member(spec, "b")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, AddAsync::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.refuse_async" => {
            let input = ValueInput {
                value: member(spec, "value")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, RefuseAsync::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.transient_async" => {
            let input = ValueInput {
                value: member(spec, "value")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, TransientAsync::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.async_past_deadline" => Ok(SentRun::Other(
            send_task_call(client, spec, AsyncPastDeadline::call(()))
                .await?
                .id()
                .to_string(),
        )),
        "parity.add_thread" => {
            let input = AddInput {
                a: member(spec, "a")?,
                b: member(spec, "b")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, AddThread::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.refuse_thread" => {
            let input = ValueInput {
                value: member(spec, "value")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, RefuseThread::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.transient_thread" => {
            let input = ValueInput {
                value: member(spec, "value")?,
            };
            Ok(SentRun::Other(
                send_task_call(client, spec, TransientThread::call(input))
                    .await?
                    .id()
                    .to_string(),
            ))
        }
        "parity.thread_past_deadline" => Ok(SentRun::Other(
            send_task_call(client, spec, ThreadPastDeadline::call(()))
                .await?
                .id()
                .to_string(),
        )),
        other => Err(SendRefused(format!("the parity app has no task {other}"))),
    }
}

async fn rerun_one(
    client: &Client,
    rerun: &Rerun,
    sent: &[SentRun],
) -> Result<SentRun, SendRefused> {
    let source = sent
        .get(rerun.source)
        .ok_or_else(|| SendRefused(format!("{rerun:?} names no earlier task line")))?;
    let SentRun::Refuse(run_ref) = source else {
        return Err(SendRefused(format!(
            "rerun source {} is not parity.refuse",
            rerun.source
        )));
    };
    match client.wait(run_ref, RESULT_WAIT).await {
        Err(WaitError::Failed(ParityCode::Refused { .. })) => {}
        other => {
            return Err(SendRefused(format!(
                "the rerun source {} did not end with REFUSED: {other:?}",
                run_ref.id()
            )))
        }
    }
    match client.rerun(run_ref, "parity rerun").await {
        RerunOutcome::Rerun(rerun) => Ok(SentRun::Refuse(rerun.run)),
        RerunOutcome::NotRerun(reason) => Err(SendRefused(format!(
            "the rerun of {} was refused: {reason}",
            run_ref.id()
        ))),
        RerunOutcome::MaybeRerun(_) => Err(SendRefused(format!(
            "the rerun of {} may have happened",
            run_ref.id()
        ))),
    }
}

async fn health_line(client: &Client) -> Result<String, SendRefused> {
    let _now = client
        .ops()
        .database_time()
        .await
        .map_err(|e| SendRefused(format!("database_time refused: {e}")))?;
    let report = client
        .ops()
        .health()
        .await
        .map_err(|e| SendRefused(format!("health refused: {e}")))?;
    Ok(serde_json::json!({
        "kind": "health",
        "index": 0,
        "workers": report.workers.len(),
    })
    .to_string())
}

async fn act(
    client: &Client,
    action: &WorkflowAction,
    runs: &[GraphRunRef<(), i64>],
) -> Result<(), SendRefused> {
    let run = runs
        .get(action.index)
        .ok_or_else(|| SendRefused(format!("{action:?} names no started workflow")))?;
    let outcome = match action.kind {
        ActionKind::Pause => client.pause(run, "parity pause").await,
        ActionKind::Resume => client.resume(run, "parity resume").await,
        ActionKind::Cancel => {
            client
                .cancel(run, RunningSteps::StopRunningSteps, "parity cancel")
                .await
        }
    };
    match outcome {
        CommandOutcome::Applied { .. } | CommandOutcome::AlreadyInTargetState => Ok(()),
        CommandOutcome::NotApplied(reason) => {
            Err(SendRefused(format!("{action:?} was refused: {reason}")))
        }
        CommandOutcome::MaybeApplied(_) => {
            Err(SendRefused(format!("{action:?} may have been applied")))
        }
    }
}

pub async fn run_sends(client: &Client, scenario: &Scenario) -> Result<Vec<String>, SendRefused> {
    let mut sent: Vec<SentRun> = Vec::with_capacity(scenario.sends.len() + scenario.reruns.len());
    for spec in scenario.sends {
        sent.push(send_one(client, spec).await?);
    }
    for rerun in scenario.reruns {
        sent.push(rerun_one(client, rerun, &sent).await?);
    }
    let mut lines = Vec::with_capacity(sent.len() + scenario.workflows.len() + 1);
    for (index, item) in sent.iter().enumerate() {
        lines.push(
            serde_json::json!({"kind": "task", "index": index, "id": item.id_text()}).to_string(),
        );
    }
    let mut runs: Vec<GraphRunRef<(), i64>> = Vec::with_capacity(scenario.workflows.len());
    for (index, workflow) in scenario.workflows.iter().enumerate() {
        let outcome = match *workflow {
            CHAIN_NAME => client.start(ParityChain::call(())).await,
            PARENT_NAME => client.start(ParityParent::call(())).await,
            other => {
                return Err(SendRefused(format!(
                    "the parity app has no workflow {other}"
                )))
            }
        };
        let started = match outcome {
            StartOutcome::Started(started) => started,
            StartOutcome::NotStarted(reason) => {
                return Err(SendRefused(format!(
                    "the start of {workflow} was refused: {reason}"
                )))
            }
            StartOutcome::MaybeStarted(_) => {
                return Err(SendRefused(format!(
                    "the start of {workflow} may have happened"
                )))
            }
        };
        lines.push(
            serde_json::json!({"kind": "workflow", "index": index, "id": started.run.id().to_string()})
                .to_string(),
        );
        runs.push(started.run);
    }
    for action in scenario.actions {
        act(client, action, &runs).await?;
    }
    match scenario.health {
        Health::Pinged => lines.push(health_line(client).await?),
        Health::NotPinged => {}
    }
    Ok(lines)
}
