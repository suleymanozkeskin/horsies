//! Live worker test of the calls that the body of an inline step makes on its app (`attempt.app()`) in an isolated
//! durable function: a real worker process with its child processes on real PostgreSQL. An isolated child has one
//! connection to the Perennial database. The wake-up holds no connection while the body of an inline step runs, so the
//! calls of the body find that one free. A call that finds it taken waits up to 30 seconds for it: the body gives each
//! call a shorter bound, and a call without an answer in that bound fails the test.
//!
//! The test program is also the worker and its children: it serves when `PERENNIAL_INLINE_STEP_APP_LIVE_URL` is set.

use std::time::{Duration, Instant};

use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionSpec, DurableRunRef, Execution, IsolatedProcesses, NoError, Origin, Retry,
    RunId, RunStop, SendOutcome, SharedAsyncProcesses, SharedProcessSpec, StartOutcome, Task,
    TaskRunId, TaskSpec, WaitAnswer, Worker, WorkflowContext, WorkflowPolicy,
};
use perennial_test_support::checks::Checks;
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

/// The database of the worker process and of its children. Not set: this process runs the test.
const URL_VARIABLE: &str = "PERENNIAL_INLINE_STEP_APP_LIVE_URL";
/// The bound of each wait of the test.
const WAIT: Duration = Duration::from_secs(60);
/// The bound of each call of the step: below the 30 seconds that a child waits for a connection of its pool.
const CALL_BOUND: Duration = Duration::from_secs(10);
const DAY: Duration = Duration::from_secs(86_400);

/// The task that the step sends. It runs in the one isolated child of the worker, so it stays open while the step runs
/// there.
struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "inline_app_live_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// What the body of the step saw of the run that it sent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct SentByStep {
    run: TaskRunId,
    /// The state of the run, as its text.
    state: String,
    /// Whether the origin of the run is the task run of the step.
    origin_is_the_step: bool,
}

/// The answer of the call `what`. Panics when it has none in [`CALL_BOUND`]: the call waits for a connection.
async fn answered<T>(what: &str, call: impl Future<Output = T>) -> T {
    match tokio::time::timeout(CALL_BOUND, call).await {
        Ok(answer) => answer,
        Err(_elapsed) => panic!("the {what} of the step has no answer after {CALL_BOUND:?}"),
    }
}

/// Sends [`Echo`] and reads the state of the new run.
struct SendAndRead;

#[perennial::task]
impl Task for SendAndRead {
    const NAME: &'static str = "inline_app_live_send_and_read";
    type Input = String;
    type Output = SentByStep;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(attempt: Attempt, input: String) -> Result<SentByStep, AttemptStop<NoError>> {
        let app = attempt.app();
        let sent = match answered("send", app.send(Echo::call(input))).await {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("the send of the step commits: {other:?}"),
        };
        let state = answered("state read", app.state(&sent))
            .await
            .expect("the state read of the step is answered");
        let step = Origin::SentByRun {
            run_id: RunId::Task(attempt.run_id().clone()),
            step: None,
        };
        Ok(SentByStep {
            run: sent.id().clone(),
            state: state.state.to_string(),
            origin_is_the_step: state.origin == step,
        })
    }
}

/// The isolated durable function that runs [`SendAndRead`] as an inline step.
struct InlineFlow;

#[perennial::workflow]
impl DurableFunction for InlineFlow {
    const NAME: &'static str = "inline_app_live_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = SentByStep;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, DAY)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<SentByStep, RunStop<NoError>> {
        Ok(ctx.run_inline_step(SendAndRead::inline_call(input)).await?)
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .task::<SendAndRead>()
        .durable_function::<InlineFlow>()
}

/// One isolated child for the wake-ups and for [`Echo`], and one shared child for the queued runs of [`SendAndRead`].
fn worker_config(url: String) -> Config {
    let shared = SharedProcessSpec {
        count: 1,
        seats_per_process: 1,
        max_drain_time: Duration::from_secs(10),
    };
    Config::new(Database::new(url)).worker(
        Worker::new("inline_step_app_live")
            .isolated(IsolatedProcesses::new(1))
            .shared_async(SharedAsyncProcesses::new(shared))
            .workflows(WorkflowPolicy::new(3)),
    )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a tokio runtime")
}

fn main() {
    match std::env::var(URL_VARIABLE) {
        Ok(url) => runtime().block_on(async {
            let client = Client::create(definitions(), worker_config(url)).expect("the client");
            let _ended = client.serve().await;
        }),
        Err(_not_a_worker) => {
            let mut asked = Checks::of_command_line();
            asked.run(
                "an_inline_step_of_an_isolated_function_sends_a_task_and_reads_its_state",
                || runtime().block_on(send_and_read_in_a_step()),
            );
            asked.finish();
        }
    }
}

/// The worker process of the test; it ends with the guard.
struct WorkerProcess(std::process::Child);

impl WorkerProcess {
    fn start(url: &str) -> WorkerProcess {
        let program = std::env::current_exe().expect("the path of the test program");
        WorkerProcess(
            std::process::Command::new(program)
                .env(URL_VARIABLE, url)
                .spawn()
                .expect("the worker process starts"),
        )
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        let _killed = self.0.kill();
        let _waited = self.0.wait();
    }
}

/// Starts a run of [`InlineFlow`]. The worker installs the schema and registers the definitions when it starts, so a
/// refused start is made again until then.
async fn started(client: &Client) -> Result<DurableRunRef<String, SentByStep, NoError>, String> {
    let since = Instant::now();
    let mut last = "no start was made".to_owned();
    while since.elapsed() < WAIT {
        match client.start(InlineFlow::call("x".to_owned())).await {
            StartOutcome::Started(started) => return Ok(started.run),
            StartOutcome::NotStarted(refused) => last = format!("{refused:?}"),
            StartOutcome::MaybeStarted(maybe) => return Err(format!("a lost reply: {maybe:?}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(format!("the start was refused for {WAIT:?}: {last}"))
}

async fn send_and_read_in_a_step() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let client = Client::create(
        definitions(),
        Config::new(Database::new(database.url().to_owned())),
    )
    .expect("the client");
    let _worker = WorkerProcess::start(database.url());

    let run = started(&client).await?;
    let sent = match client.wait(&run, WAIT).await {
        Ok(WaitAnswer::Completed(sent)) => sent,
        other => {
            return Err(format!(
                "the function whose step makes the calls: {other:?}"
            ));
        }
    };
    if !sent.state.starts_with("OPEN") || !sent.origin_is_the_step {
        return Err(format!(
            "what the step read of the run that it sent: {sent:?}"
        ));
    }
    let echoed = client.wait(&Echo::ref_of(sent.run), WAIT).await;
    client.close().await;
    match echoed {
        Ok(WaitAnswer::Completed(text)) if text == "x" => Ok(()),
        other => Err(format!("the run that the step sent: {other:?}")),
    }
}
