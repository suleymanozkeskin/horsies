//! Live worker test of the reruns that a database step makes in an isolated durable function: a real worker process
//! with its child processes on real PostgreSQL. An isolated child has one connection to the Perennial database, and the
//! step holds it. So the core reads the source of a rerun, a task run or a workflow run, on the connection of the step.
//!
//! The test program is also the worker and its children: it serves when `PERENNIAL_ISOLATED_STEP_LIVE_URL` is set.

use std::time::{Duration, Instant};

use perennial::{
    Attempt, AttemptStop, CallerTransaction, Client, Config, Database, DatabaseStepSpec,
    DatabaseStepStop, DatabaseStepTask, Definitions, DurableFunction, DurableFunctionSpec,
    Execution, IsolatedProcesses, NoError, PerennialError, Retry, RunStop, SendOutcome,
    StartOutcome, Task, TaskRunId, TaskRunRef, TaskSpec, WaitAnswer, WaitError, Worker,
    WorkflowContext, WorkflowPolicy, WorkflowRunId,
};
use perennial_test_support::checks::Checks;
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

/// The database of the worker process and of its children. Not set: this process runs the test.
const URL_VARIABLE: &str = "PERENNIAL_ISOLATED_STEP_LIVE_URL";
/// The bound of each wait of the test.
const WAIT: Duration = Duration::from_secs(60);
const DAY: Duration = Duration::from_secs(86_400);

/// The declared error of every run that the test reruns.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum Refused {
    #[perennial(code = "ISOLATED_STEP_REFUSED")]
    Always { input: String },
}

/// Fails with its input.
struct FailingTask;

#[perennial::task]
impl Task for FailingTask {
    const NAME: &'static str = "isolated_step_failing_task";
    type Input = String;
    type Output = String;
    type Error = Refused;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<Refused>> {
        Err(Refused::Always { input }.into())
    }
}

/// Fails with its input.
struct FailingFlow;

#[perennial::workflow]
impl DurableFunction for FailingFlow {
    const NAME: &'static str = "isolated_step_failing_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = Refused;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, DAY)
    }
    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<Refused>> {
        Err(Refused::Always { input }.into())
    }
}

/// A run of [`FailingTask`] and a run of [`FailingFlow`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct BothRuns {
    task: TaskRunId,
    workflow: WorkflowRunId,
}

/// Reruns the two runs of its input in its transaction, and gives the new runs.
struct RerunBoth;

impl DatabaseStepTask for RerunBoth {
    const NAME: &'static str = "isolated_step_rerun_both";
    type Input = BothRuns;
    type Output = BothRuns;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(20)).retry(Retry::none())
    }
    async fn run(
        tx: &mut CallerTransaction<'_>,
        sources: BothRuns,
    ) -> Result<BothRuns, DatabaseStepStop<NoError>> {
        let task = FailingTask::ref_of(sources.task);
        let workflow = FailingFlow::ref_of(sources.workflow);
        let task = tx
            .now()
            .rerun(&task, "again")
            .await
            .expect("the rerun of the task run");
        let workflow = tx
            .now()
            .rerun(&workflow, "again")
            .await
            .expect("the rerun of the workflow run");
        Ok(BothRuns {
            task: task.run.id().clone(),
            workflow: workflow.run.id().clone(),
        })
    }
}

/// The isolated durable function whose one step makes the reruns.
struct RerunFlow;

#[perennial::workflow]
impl DurableFunction for RerunFlow {
    const NAME: &'static str = "isolated_step_rerun_flow";
    const VERSION: u16 = 1;
    type Input = BothRuns;
    type Output = BothRuns;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, DAY)
    }
    async fn run(ctx: WorkflowContext, sources: BothRuns) -> Result<BothRuns, RunStop<NoError>> {
        Ok(ctx.run_database_step(RerunBoth::call(sources)).await?)
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<FailingTask>()
        .database_step_task::<RerunBoth>()
        .durable_function::<FailingFlow>()
        .durable_function::<RerunFlow>()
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
            let worker = Worker::new("isolated_step_live")
                .isolated(IsolatedProcesses::new(1))
                .workflows(WorkflowPolicy::new(3));
            let config = Config::new(Database::new(url)).worker(worker);
            let client = Client::create(definitions(), config).expect("the client");
            let _ended = client.serve().await;
        }),
        Err(_not_a_worker) => {
            let mut asked = Checks::of_command_line();
            asked.run(
                "a_step_of_an_isolated_function_reruns_a_task_run_and_a_workflow_run",
                || runtime().block_on(rerun_both_in_a_step()),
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

/// Sends a run of [`FailingTask`]. The worker installs the schema and registers the definitions when it starts, so a
/// refused send is made again until then.
async fn sent(client: &Client) -> Result<TaskRunRef<String, String, Refused>, String> {
    let started = Instant::now();
    let mut last = "no send was made".to_owned();
    while started.elapsed() < WAIT {
        match client.send(FailingTask::call("x".to_owned())).await {
            SendOutcome::Sent(sent) => return Ok(sent.run),
            SendOutcome::NotSent(refused) => last = format!("{refused:?}"),
            SendOutcome::MaybeSent(maybe) => return Err(format!("a lost reply: {maybe:?}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(format!("the send was refused for {WAIT:?}: {last}"))
}

/// Fails unless a wait answered that its run failed with [`Refused`] and the input `x`: the input of the source.
fn failed_with_x<T: std::fmt::Debug, N: std::fmt::Debug>(
    run: &str,
    answer: Result<T, WaitError<Refused, N>>,
) -> Result<(), String> {
    match answer {
        Err(WaitError::Failed(Refused::Always { input })) if input == "x" => Ok(()),
        other => Err(format!("{run}: {other:?}")),
    }
}

async fn rerun_both_in_a_step() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let client = Client::create(
        definitions(),
        Config::new(Database::new(database.url().to_owned())),
    )
    .expect("the client");
    let _worker = WorkerProcess::start(database.url());

    let task = sent(&client).await?;
    failed_with_x("the task run", client.wait(&task, WAIT).await)?;
    let workflow = match client.start(FailingFlow::call("x".to_owned())).await {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("the start of the failing function: {other:?}")),
    };
    failed_with_x("the workflow run", client.wait(&workflow, WAIT).await)?;
    let sources = BothRuns {
        task: task.id().clone(),
        workflow: workflow.id().clone(),
    };

    let reruns = match client.start(RerunFlow::call(sources.clone())).await {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("the start of the rerunning function: {other:?}")),
    };
    let new_runs = match client.wait(&reruns, WAIT).await {
        Ok(WaitAnswer::Completed(new_runs)) => new_runs,
        other => return Err(format!("the run whose step makes the reruns: {other:?}")),
    };
    if new_runs.task == sources.task || new_runs.workflow == sources.workflow {
        return Err(format!("a rerun gave its source: {new_runs:?}"));
    }
    let new_task = FailingTask::ref_of(new_runs.task);
    failed_with_x("the new task run", client.wait(&new_task, WAIT).await)?;
    let new_workflow = FailingFlow::ref_of(new_runs.workflow);
    let ended = client.wait(&new_workflow, WAIT).await;
    client.close().await;
    failed_with_x("the new workflow run", ended)
}
