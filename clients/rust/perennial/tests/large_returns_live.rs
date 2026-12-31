//! A body returned, and its value takes long to encode: the run keeps its end, and the runs beside it go on. The work
//! after a return belongs to Perennial. It must not hold back another run of the process, and no bound of the body may end
//! the run. A real worker process with its child processes runs on real PostgreSQL.
//!
//! The time of the encode does not come from the speed of the machine: each row takes [`ROW_TIME`] when it is written.
//!
//! The test program is also the worker and its children: it serves when `PERENNIAL_LARGE_RETURNS_URL` is set.

use std::time::{Duration, Instant};

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Client, Config, Database, Definitions,
    Execution, IsolatedProcesses, NoError, PerennialError, Retry, SendOutcome,
    SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, Task, TaskCall,
    TaskRunOpenCode, TaskRunRef, TaskRunState, TaskSpec, Value, WaitAnswer, WaitError, Worker,
    blocking, sets::TaskRunEndReason,
};
use perennial_test_support::checks::Checks;
use perennial_test_support::database::TestDatabase;
use serde::ser::SerializeStruct as _;
use serde::{Deserialize, Serialize, Serializer};

/// The database of the worker process and of its children. Not set: this process runs the test.
const URL_VARIABLE: &str = "PERENNIAL_LARGE_RETURNS_URL";
/// The bound of each wait of the test.
const WAIT: Duration = Duration::from_secs(90);
/// The time that the write of one row takes.
const ROW_TIME: Duration = Duration::from_millis(1);
/// At least 8 s of encode: a task that holds its thread for 5 s counts as blocked.
const ROWS_PAST_THE_BLOCK_LIMIT: u32 = 8_000;
/// At least 14 s: more than [`SHORT_TIMEOUT`] and the 10 s that a child has to show progress after a return.
const ROWS_PAST_EVERY_BOUND: u32 = 14_000;
const SHORT_TIMEOUT: Duration = Duration::from_secs(1);
const LONG_TIMEOUT: Duration = Duration::from_secs(120);
/// The small task is in flight for the whole encode.
const NEIGHBOUR_RUNS: Duration = Duration::from_secs(12);
const SMALL_LABEL: u32 = 1;
/// The rows of [`ROWS_PAST_THE_BLOCK_LIMIT`] then hold 32 MiB, above the default limit of a stored value (8 MiB).
const LABEL_PAST_THE_LIMIT: u32 = 4_096;

/// A row whose write takes [`ROW_TIME`].
#[derive(Debug, Clone, PartialEq, Deserialize)]
struct SlowRow {
    label: String,
}

impl Serialize for SlowRow {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        std::thread::sleep(ROW_TIME);
        let mut row = serializer.serialize_struct("SlowRow", 1)?;
        row.serialize_field("label", &self.label)?;
        row.end()
    }
}

/// `count` rows with a label of `label_bytes` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
struct Rows {
    count: u32,
    label_bytes: u32,
}

fn size(count: u32) -> usize {
    usize::try_from(count).expect("a count of the test is a size")
}

fn made(rows: Rows) -> Vec<SlowRow> {
    let row = SlowRow {
        label: "x".repeat(size(rows.label_bytes)),
    };
    vec![row; size(rows.count)]
}

struct SharedRows;

#[perennial::task]
impl Task for SharedRows {
    const NAME: &'static str = "large_returns_shared";
    type Input = Rows;
    type Output = Vec<SlowRow>;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, LONG_TIMEOUT).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, rows: Rows) -> Result<Vec<SlowRow>, AttemptStop<NoError>> {
        Ok(made(rows))
    }
}

struct ThreadRows;

#[perennial::task]
impl BlockingTask for ThreadRows {
    const NAME: &'static str = "large_returns_thread";
    type Input = Rows;
    type Output = Vec<SlowRow>;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, SHORT_TIMEOUT).retry(Retry::none())
    }
    fn run(_attempt: blocking::Attempt, rows: Rows) -> Result<Vec<SlowRow>, AttemptStop<NoError>> {
        Ok(made(rows))
    }
}

struct IsolatedRows;

#[perennial::task]
impl Task for IsolatedRows {
    const NAME: &'static str = "large_returns_isolated";
    type Input = Rows;
    type Output = Vec<SlowRow>;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, SHORT_TIMEOUT).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, rows: Rows) -> Result<Vec<SlowRow>, AttemptStop<NoError>> {
        Ok(made(rows))
    }
}

/// The small task: it waits, and returns the number of its attempt.
struct Neighbour;

#[perennial::task]
impl Task for Neighbour {
    const NAME: &'static str = "large_returns_neighbour";
    type Input = ();
    type Output = u32;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, LONG_TIMEOUT).retry(Retry::none())
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<u32, AttemptStop<NoError>> {
        tokio::time::sleep(NEIGHBOUR_RUNS).await;
        Ok(attempt.number())
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<SharedRows>()
        .blocking_task::<ThreadRows>()
        .task::<IsolatedRows>()
        .task::<Neighbour>()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a tokio runtime")
}

async fn serve(url: String) {
    let shared = |seats_per_process| SharedProcessSpec {
        count: 1,
        seats_per_process,
        max_drain_time: Duration::from_secs(5),
    };
    let worker = Worker::new("large_returns")
        .shared_async(SharedAsyncProcesses::new(shared(4)))
        .shared_thread(SharedThreadProcesses::new(shared(2)))
        .isolated(IsolatedProcesses::new(1));
    let config = Config::new(Database::new(url)).worker(worker);
    let client = Client::create(definitions(), config).expect("the client");
    let _ended = client.serve().await;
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

/// Sends `call`. The worker installs the schema and registers the definitions when it starts, so a refused send is made
/// again until then.
async fn sent<In: Value, T: Value, E: PerennialError>(
    client: &Client,
    call: impl Fn() -> TaskCall<In, T, E>,
) -> Result<TaskRunRef<In, T, E>, String> {
    let started = Instant::now();
    let mut last = "no send was made".to_owned();
    while started.elapsed() < WAIT {
        match client.send(call()).await {
            SendOutcome::Sent(sent) => return Ok(sent.run),
            SendOutcome::NotSent(refused) => last = format!("{refused:?}"),
            SendOutcome::MaybeSent(maybe) => return Err(format!("a lost reply: {maybe:?}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(format!("the send was refused for {WAIT:?}: {last}"))
}

async fn until_it_runs(client: &Client, run: &TaskRunRef<(), u32, NoError>) -> Result<(), String> {
    let started = Instant::now();
    while started.elapsed() < WAIT {
        let facts = client
            .state(run)
            .await
            .map_err(|cause| format!("{cause:?}"))?;
        match facts.state {
            TaskRunState::Open(open) if open.code == TaskRunOpenCode::Running => return Ok(()),
            TaskRunState::Open(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            TaskRunState::Ended(ended) => return Err(format!("the small task ended: {ended:?}")),
        }
    }
    Err(format!("the small task did not start within {WAIT:?}"))
}

/// How a run ended: the count of its rows, or its failure; and the count of its attempts.
async fn end_of(
    client: &Client,
    run: &TaskRunRef<Rows, Vec<SlowRow>, NoError>,
) -> Result<(String, usize), String> {
    let end = match client.wait(run, WAIT).await {
        Ok(WaitAnswer::Completed(rows)) => format!("{} rows", rows.len()),
        Err(WaitError::NotCompleted(ended)) => match ended.reason {
            TaskRunEndReason::BuiltInFailure(failure) => format!("{:?}", failure.code),
            other => format!("{other:?}"),
        },
        Ok(WaitAnswer::StillOpen(_)) => format!("no end within {WAIT:?}"),
        Err(other) => format!("{other:?}"),
    };
    let attempts = client
        .attempts(run)
        .await
        .map_err(|cause| format!("{cause:?}"))?;
    Ok((end, attempts.len()))
}

/// Compares the end of a run with `expected`, in one attempt.
fn one_attempt_with(expected: &str, found: &(String, usize)) -> Result<(), String> {
    match found.0 == expected && found.1 == 1 {
        true => Ok(()),
        false => Err(format!("expected {expected} in 1 attempt, found {found:?}")),
    }
}

/// The large run ends with `expected`, and the small task in the same child process completes in its first attempt.
async fn beside_the_small_task(
    client: &Client,
    label_bytes: u32,
    expected: &str,
) -> Result<(), String> {
    let small = sent(client, || Neighbour::call(())).await?;
    until_it_runs(client, &small).await?;
    let rows = Rows {
        count: ROWS_PAST_THE_BLOCK_LIMIT,
        label_bytes,
    };
    let large = sent(client, || SharedRows::call(rows)).await?;
    let (large_end, small_end) = tokio::join!(end_of(client, &large), client.wait(&small, WAIT));
    match small_end {
        Ok(WaitAnswer::Completed(1)) => {}
        other => return Err(format!("the small task: {other:?}")),
    }
    one_attempt_with(expected, &large_end?)
}

/// A return before the timeout completes, though its encode passes every bound of the body.
async fn past_every_bound(
    client: &Client,
    call: impl Fn(Rows) -> TaskCall<Rows, Vec<SlowRow>, NoError>,
) -> Result<(), String> {
    let rows = Rows {
        count: ROWS_PAST_EVERY_BOUND,
        label_bytes: SMALL_LABEL,
    };
    let run = sent(client, || call(rows)).await?;
    let found = end_of(client, &run).await?;
    one_attempt_with(&format!("{ROWS_PAST_EVERY_BOUND} rows"), &found)
}

#[derive(Clone, Copy)]
enum Case {
    Slow,
    AboveTheLimit,
    Isolated,
    Thread,
}

const CASES: [(&str, Case); 4] = [
    (
        "a_return_that_takes_long_to_encode_completes_and_so_does_the_small_task_beside_it",
        Case::Slow,
    ),
    (
        "a_return_above_the_value_limit_ends_result_too_large_and_the_small_task_completes",
        Case::AboveTheLimit,
    ),
    (
        "a_return_before_the_timeout_completes_in_an_isolated_child",
        Case::Isolated,
    ),
    (
        "a_return_before_the_timeout_completes_on_a_thread_seat",
        Case::Thread,
    ),
];

/// Runs each asked case on one database and one worker, and reports each result to `checks`.
async fn run_the_cases(asked: &[(&str, Case)], checks: &mut Checks) {
    let database = TestDatabase::create().await;
    let config = Config::new(Database::new(database.url().to_owned()));
    let client = Client::create(definitions(), config).expect("the client");
    let _worker = WorkerProcess::start(database.url());
    let completed = format!("{ROWS_PAST_THE_BLOCK_LIMIT} rows");
    let too_large = "ResultTooLarge";
    for &(name, case) in asked {
        let end = match case {
            Case::Slow => beside_the_small_task(&client, SMALL_LABEL, &completed).await,
            Case::AboveTheLimit => {
                beside_the_small_task(&client, LABEL_PAST_THE_LIMIT, too_large).await
            }
            Case::Isolated => past_every_bound(&client, IsolatedRows::call).await,
            Case::Thread => past_every_bound(&client, ThreadRows::call).await,
        };
        checks.report(name, end);
    }
    client.close().await;
}

fn main() {
    match std::env::var(URL_VARIABLE) {
        Ok(url) => runtime().block_on(serve(url)),
        Err(_not_a_worker) => {
            let mut checks = Checks::of_command_line();
            let asked: Vec<(&str, Case)> = CASES
                .into_iter()
                .filter(|(name, _case)| checks.wants(name))
                .collect();
            if !asked.is_empty() {
                runtime().block_on(run_the_cases(&asked, &mut checks));
            }
            checks.finish();
        }
    }
}
