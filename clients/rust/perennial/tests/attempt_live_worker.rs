//! Live worker tests of a task attempt: a real worker process with its child processes on real PostgreSQL. The test
//! program is also the worker and its children: it serves when `PERENNIAL_ATTEMPT_LIVE_URL` is set.
//!
//! - A body that bounds its own calls to Perennial by a timer goes on, and the other runs of its process go on.
//! - A chunk that the body writes after a write that it dropped is stored.
//! - The work that a body starts sees the stop request of its attempt.
//! - A send through `attempt.app` of an attempt that lost its claim writes nothing and answers the lost claim.
//! - The timeout of a run does not count the encode of its output: a body that returned in time completes its run.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, CancelScope, Client, Config, Database,
    Definitions, Execution, IsolatedProcesses, NoError, OutputWaitAnswer, PublishedValue, Retry,
    SendOutcome, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, StopRequestAnswer,
    Task, TaskCall, TaskRunRef, TaskSpec, Value, Worker, blocking, sets::NoWaitSendReason,
};
use perennial_test_support::checks::Checks;
use perennial_test_support::database::TestDatabase;

/// The database of the worker process and of its children. Not set: this process runs the tests.
const URL_VARIABLE: &str = "PERENNIAL_ATTEMPT_LIVE_URL";
/// The bound of each wait of a test.
const WAIT: Duration = Duration::from_secs(40);
const PROGRESS: PublishedValue<u32> = PublishedValue::new("progress");

/// Publishes with a short timer around each call, more times than an attempt has calls in flight.
struct PublishWithTimers;

#[perennial::task]
impl Task for PublishWithTimers {
    const NAME: &'static str = "attempt_live_publish_with_timers";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            .publish(PROGRESS)
            .retry(Retry::none())
    }
    async fn run(attempt: Attempt, marker: String) -> Result<String, AttemptStop<NoError>> {
        for step in 0..8 {
            let _bounded =
                tokio::time::timeout(Duration::from_millis(50), attempt.publish(PROGRESS, step))
                    .await;
        }
        written(&marker, "the body went on");
        Ok("published".to_owned())
    }
}

/// A run beside the others in the same child process.
struct Neighbour;

#[perennial::task]
impl Task for Neighbour {
    const NAME: &'static str = "attempt_live_neighbour";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(60)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, marker: String) -> Result<String, AttemptStop<NoError>> {
        written(&marker, "started");
        tokio::time::sleep(Duration::from_secs(4)).await;
        Ok("slept".to_owned())
    }
}

/// Drops an output write that waits for the database, and writes one more chunk after the database is free again.
struct WriteAfterDroppedWrite;

#[perennial::task]
impl Task for WriteAfterDroppedWrite {
    const NAME: &'static str = "attempt_live_write_after_dropped_write";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(60)).retry(Retry::none())
    }
    async fn run(attempt: Attempt, marker: String) -> Result<String, AttemptStop<NoError>> {
        let output = attempt.output();
        let dropped =
            tokio::time::timeout(Duration::from_millis(200), output.write(b"dropped")).await;
        written(&marker, "the write was dropped");
        // The test gives the lock back when it reads the marker.
        tokio::time::sleep(Duration::from_secs(1)).await;
        output.write(b"last").await;
        Ok(format!("dropped: {}", dropped.is_err()))
    }
}

/// The stop request that `attempt` answers within 3 s, as one word.
async fn stop_seen(attempt: &Attempt) -> &'static str {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        match attempt.stop_request() {
            StopRequestAnswer::StopRequested(_) => return "stop",
            StopRequestAnswer::NoStopRequest => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    "none"
}

/// As [`stop_seen`], on a thread.
fn stop_seen_on_a_thread(read: impl Fn() -> StopRequestAnswer) -> &'static str {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        match read() {
            StopRequestAnswer::StopRequested(_) => return "stop",
            StopRequestAnswer::NoStopRequest => std::thread::sleep(Duration::from_millis(20)),
        }
    }
    "none"
}

/// Reads the stop request in the body, in a task that the body spawned, and on a blocking thread that it started.
struct WatchStop;

#[perennial::task]
impl Task for WatchStop {
    const NAME: &'static str = "attempt_live_watch_stop";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            .cancel_grace(Duration::from_secs(20))
            .retry(Retry::none())
    }
    async fn run(attempt: Attempt, marker: String) -> Result<String, AttemptStop<NoError>> {
        let attempt = Arc::new(attempt);
        written(&marker, "started");
        loop {
            match attempt.stop_request() {
                StopRequestAnswer::StopRequested(_) => break,
                StopRequestAnswer::NoStopRequest => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        let of_task = Arc::clone(&attempt);
        let spawned = tokio::spawn(async move { stop_seen(&of_task).await });
        let of_thread = Arc::clone(&attempt);
        let on_thread =
            tokio::task::spawn_blocking(move || stop_seen_on_a_thread(|| of_thread.stop_request()));
        let spawned = spawned.await.unwrap_or("the spawned task panicked");
        let on_thread = on_thread.await.unwrap_or("the thread panicked");
        written(
            &marker,
            &format!("spawned task: {spawned}, thread: {on_thread}"),
        );
        Ok("stopped".to_owned())
    }
}

/// As [`WatchStop`], in a blocking body with a thread of its own.
struct BlockingWatchStop;

#[perennial::task]
impl BlockingTask for BlockingWatchStop {
    const NAME: &'static str = "attempt_live_blocking_watch_stop";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(60)).retry(Retry::none())
    }
    fn run(attempt: blocking::Attempt, marker: String) -> Result<String, AttemptStop<NoError>> {
        written(&marker, "started");
        while attempt.stop_request() == StopRequestAnswer::NoStopRequest {
            std::thread::sleep(Duration::from_millis(20));
        }
        let on_thread = std::thread::scope(|scope| {
            scope
                .spawn(|| stop_seen_on_a_thread(|| attempt.stop_request()))
                .join()
                .unwrap_or("the thread panicked")
        });
        written(&marker, &format!("thread: {on_thread}"));
        Ok("stopped".to_owned())
    }
}

/// An output whose encode takes longer than the timeout of the run that returns it.
#[derive(Debug)]
struct SlowToEncode;

/// The timeout of a run that returns [`SlowToEncode`].
const SHORT_TIMEOUT: Duration = Duration::from_secs(2);

impl serde::Serialize for SlowToEncode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        std::thread::sleep(SHORT_TIMEOUT + Duration::from_secs(1));
        serializer.serialize_str("encoded")
    }
}

impl<'de> serde::Deserialize<'de> for SlowToEncode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let _text = <String as serde::Deserialize>::deserialize(deserializer)?;
        Ok(SlowToEncode)
    }
}

/// Returns at once, on a shared async seat.
struct ReturnsOnAnAsyncSeat;

#[perennial::task]
impl Task for ReturnsOnAnAsyncSeat {
    const NAME: &'static str = "attempt_live_returns_on_an_async_seat";
    type Input = String;
    type Output = SlowToEncode;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHORT_TIMEOUT).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, _input: String) -> Result<SlowToEncode, AttemptStop<NoError>> {
        Ok(SlowToEncode)
    }
}

/// Returns at once, on a thread seat.
struct ReturnsOnAThreadSeat;

#[perennial::task]
impl BlockingTask for ReturnsOnAThreadSeat {
    const NAME: &'static str = "attempt_live_returns_on_a_thread_seat";
    type Input = String;
    type Output = SlowToEncode;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, SHORT_TIMEOUT).retry(Retry::none())
    }
    fn run(
        _attempt: blocking::Attempt,
        _input: String,
    ) -> Result<SlowToEncode, AttemptStop<NoError>> {
        Ok(SlowToEncode)
    }
}

/// Returns at once, in a child process of its own.
struct ReturnsInItsOwnProcess;

#[perennial::task]
impl Task for ReturnsInItsOwnProcess {
    const NAME: &'static str = "attempt_live_returns_in_its_own_process";
    type Input = String;
    type Output = SlowToEncode;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, SHORT_TIMEOUT).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, _input: String) -> Result<SlowToEncode, AttemptStop<NoError>> {
        Ok(SlowToEncode)
    }
}

/// Sends through `attempt.app` when the file `<marker>.send_now` exists, and writes what the send answered.
struct SendsWhenTold;

#[perennial::task]
impl Task for SendsWhenTold {
    const NAME: &'static str = "attempt_live_sends_when_told";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(60)).retry(Retry::none())
    }
    async fn run(attempt: Attempt, marker: String) -> Result<String, AttemptStop<NoError>> {
        written(&marker, "started");
        while !Path::new(&format!("{marker}.send_now")).exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let late = Neighbour::call(marker.clone()).delay(Duration::from_secs(3_600));
        let answered = match attempt.app().send(late).await {
            SendOutcome::NotSent(NoWaitSendReason::AttemptLostClaim(_lost)) => {
                "the attempt lost its claim".to_owned()
            }
            other => format!("{other:?}"),
        };
        written(&marker, &answered);
        Ok("sent".to_owned())
    }
}

/// Writes `text` into the file `path` in one step (a rename), so that a reader never sees a part of it.
fn written(path: &str, text: &str) {
    let part = format!("{path}.part");
    std::fs::write(&part, text).expect("the marker is written");
    std::fs::rename(&part, path).expect("the marker is in place");
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<PublishWithTimers>()
        .task::<Neighbour>()
        .task::<WriteAfterDroppedWrite>()
        .task::<WatchStop>()
        .blocking_task::<BlockingWatchStop>()
        .task::<ReturnsOnAnAsyncSeat>()
        .blocking_task::<ReturnsOnAThreadSeat>()
        .task::<ReturnsInItsOwnProcess>()
        .task::<SendsWhenTold>()
}

/// One process of each kind, so that the shared runs of a mode are neighbours.
fn worker_config(url: String) -> Config {
    let process = || SharedProcessSpec {
        count: 1,
        seats_per_process: 4,
        max_drain_time: Duration::from_secs(10),
    };
    Config::new(Database::new(url)).worker(
        Worker::new("attempt_live")
            .shared_async(SharedAsyncProcesses::new(process()))
            .shared_thread(SharedThreadProcesses::new(process()))
            .isolated(IsolatedProcesses::new(1)),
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
            type Check = (&'static str, fn() -> Result<(), String>);
            let checks: [Check; 6] = [
                (
                    "a_send_of_an_attempt_that_lost_its_claim_writes_nothing_and_answers_the_lost_claim",
                    || runtime().block_on(send_after_a_lost_claim()),
                ),
                (
                    "a_body_that_bounds_its_calls_by_a_timer_goes_on_and_so_do_its_neighbours",
                    || runtime().block_on(bounded_calls()),
                ),
                ("a_chunk_after_a_dropped_write_is_stored", || {
                    runtime().block_on(chunk_after_a_dropped_write())
                }),
                (
                    "a_task_and_a_thread_that_a_body_started_see_the_stop_request",
                    || runtime().block_on(stop_in_started_work()),
                ),
                (
                    "a_thread_that_a_blocking_body_started_sees_the_stop_request",
                    || runtime().block_on(stop_in_a_thread_of_a_blocking_body()),
                ),
                (
                    "a_body_that_returned_in_time_completes_when_its_output_encodes_past_the_timeout",
                    || runtime().block_on(encodes_past_the_timeout()),
                ),
            ];
            let mut asked = Checks::of_command_line();
            for (name, check) in checks {
                asked.run(name, check);
            }
            asked.finish();
        }
    }
}

/// The worker process of a test; it ends with the guard.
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

/// A folder for the markers of one test; it is removed with the guard.
struct Markers(PathBuf);

impl Markers {
    fn create(database: &TestDatabase) -> Markers {
        let name = database.url().rsplit('/').next().unwrap_or("markers");
        let name: String = name
            .chars()
            .take_while(|letter| letter.is_ascii_alphanumeric() || *letter == '_')
            .collect();
        let folder = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&folder).expect("the marker folder");
        Markers(folder)
    }
    fn path(&self, name: &str) -> String {
        self.0.join(name).display().to_string()
    }
}

impl Drop for Markers {
    fn drop(&mut self) {
        for entry in std::fs::read_dir(&self.0).into_iter().flatten().flatten() {
            let _removed = std::fs::remove_file(entry.path());
        }
        let _removed = std::fs::remove_dir(&self.0);
    }
}

/// Waits until the marker `path` has a text other than `not_yet`, and gives it.
async fn marker_text(path: &str, not_yet: &str) -> Result<String, String> {
    let started = Instant::now();
    while started.elapsed() < WAIT {
        match std::fs::read_to_string(Path::new(path)) {
            Ok(text) if text != not_yet => return Ok(text),
            Ok(_) | Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    Err(format!("no marker at {path} within {WAIT:?}"))
}

/// A client of `database` with no worker of its own.
fn client_of(database: &TestDatabase) -> Client {
    Client::create(
        definitions(),
        Config::new(Database::new(database.url().to_owned())),
    )
    .expect("the client")
}

/// Sends the call of `make`. The worker installs the schema and registers the tasks when it starts, so a refused send
/// is made again until then.
async fn sent<T: Value>(
    client: &Client,
    make: impl Fn() -> TaskCall<String, T, NoError>,
) -> Result<TaskRunRef<String, T, NoError>, String> {
    let started = Instant::now();
    let mut last = "no send was made".to_owned();
    while started.elapsed() < WAIT {
        match client.send(make()).await {
            SendOutcome::Sent(sent) => return Ok(sent.run),
            SendOutcome::NotSent(refused) => last = format!("{refused:?}"),
            SendOutcome::MaybeSent(maybe) => return Err(format!("a lost reply: {maybe:?}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(format!("the send was refused for {WAIT:?}: {last}"))
}

async fn bounded_calls() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let markers = Markers::create(&database);
    let client = client_of(&database);
    let _worker = WorkerProcess::start(database.url());

    let started = markers.path("neighbour");
    let neighbour = sent(&client, || Neighbour::call(started.clone())).await?;
    let _text = marker_text(&started, "").await?;

    let mut session = database.connect().await;
    let lock = session.transaction().await.expect("begin");
    lock.batch_execute(
        "LOCK TABLE perennial.perennial_task_run_published_values IN ACCESS EXCLUSIVE MODE",
    )
    .await
    .expect("the lock that makes each publish wait");
    let went_on = markers.path("publisher");
    let publisher = sent(&client, || PublishWithTimers::call(went_on.clone())).await?;
    let went_on = tokio::time::timeout(Duration::from_secs(5), marker_text(&went_on, "")).await;
    lock.rollback().await.expect("the lock is given back");

    let publisher = format!("{:?}", client.wait(&publisher, WAIT).await);
    let neighbour = format!("{:?}", client.wait(&neighbour, WAIT).await);
    client.close().await;
    match (went_on, publisher.as_str(), neighbour.as_str()) {
        (Ok(Ok(_text)), "Ok(Completed(\"published\"))", "Ok(Completed(\"slept\"))") => Ok(()),
        (went_on, publisher, neighbour) => Err(format!(
            "the body: {went_on:?}\n  its run: {publisher}\n  its neighbour: {neighbour}"
        )),
    }
}

async fn chunk_after_a_dropped_write() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let markers = Markers::create(&database);
    let client = client_of(&database);
    let _worker = WorkerProcess::start(database.url());
    // A body runs only when the boot of the worker is over. The boot makes partitions of the table that the lock below
    // takes, so an earlier lock would hold the boot.
    let started = markers.path("neighbour");
    let _neighbour = sent(&client, || Neighbour::call(started.clone())).await?;
    let _text = marker_text(&started, "").await?;

    let mut session = database.connect().await;
    let lock = session.transaction().await.expect("begin");
    lock.batch_execute("LOCK TABLE perennial.perennial_task_run_output IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("the lock that makes each output write wait");
    let marker = markers.path("dropped");
    let run = sent(&client, || WriteAfterDroppedWrite::call(marker.clone())).await?;
    let _text = marker_text(&marker, "").await?;
    lock.rollback().await.expect("the lock is given back");

    let end = format!("{:?}", client.wait(&run, WAIT).await);
    let chunks = match client.wait_output(&run, None, Duration::ZERO).await {
        Ok(OutputWaitAnswer::OutputRead { chunks, .. }) => chunks
            .iter()
            .map(|chunk| format!("{}:{}", chunk.number, String::from_utf8_lossy(&chunk.data)))
            .collect::<Vec<_>>()
            .join(" "),
        other => format!("{other:?}"),
    };
    client.close().await;
    match (end.as_str(), chunks.as_str()) {
        // The dropped write may be stored or not, and the lock lets it end after the next one. The next one is stored.
        (
            "Ok(Completed(\"dropped: true\"))",
            "1:last" | "1:dropped 2:last" | "1:last 2:dropped",
        ) => Ok(()),
        (end, chunks) => Err(format!("the run: {end}, its chunks: {chunks}")),
    }
}

async fn send_after_a_lost_claim() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let markers = Markers::create(&database);
    let client = client_of(&database);
    let _worker = WorkerProcess::start(database.url());
    let marker = markers.path("late");
    let _run = sent(&client, || SendsWhenTold::call(marker.clone())).await?;
    let _started = marker_text(&marker, "").await?;
    let session = database.connect().await;
    // State 3 is an entry whose attempt runs: another claim takes it.
    let taken = session
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET claim_generation = nextval('perennial.perennial_claim_generation') WHERE state = 3",
            &[],
        )
        .await
        .expect("give the entry another claim");
    written(&format!("{marker}.send_now"), "");
    let answered = marker_text(&marker, "started").await?;
    let entries: i64 = session
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue",
            &[],
        )
        .await
        .expect("count the entries")
        .get(0);
    client.close().await;
    match (taken, answered.as_str(), entries) {
        // The one entry is the one of the sender itself.
        (1, "the attempt lost its claim", 1) => Ok(()),
        other => Err(format!(
            "entries taken, answer, entries after it: {other:?}"
        )),
    }
}

async fn stop_in_started_work() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let markers = Markers::create(&database);
    let client = client_of(&database);
    let _worker = WorkerProcess::start(database.url());
    let marker = markers.path("stop");
    let run = sent(&client, || WatchStop::call(marker.clone())).await?;
    let _started = marker_text(&marker, "").await?;
    let _cancelled = client
        .cancel(&run, CancelScope::StopIfRunning, "stop")
        .await;
    let seen = marker_text(&marker, "started").await?;
    client.close().await;
    match seen.as_str() {
        "spawned task: stop, thread: stop" => Ok(()),
        other => Err(other.to_owned()),
    }
}

async fn stop_in_a_thread_of_a_blocking_body() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let markers = Markers::create(&database);
    let client = client_of(&database);
    let _worker = WorkerProcess::start(database.url());
    let marker = markers.path("stop");
    let run = sent(&client, || BlockingWatchStop::call(marker.clone())).await?;
    let _started = marker_text(&marker, "").await?;
    let _cancelled = client
        .cancel(&run, CancelScope::StopIfRunning, "stop")
        .await;
    let seen = marker_text(&marker, "started").await?;
    client.close().await;
    match seen.as_str() {
        "thread: stop" => Ok(()),
        other => Err(other.to_owned()),
    }
}

async fn encodes_past_the_timeout() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let client = client_of(&database);
    let _worker = WorkerProcess::start(database.url());
    let input = || "in time".to_owned();
    let on_async_seat = sent(&client, || ReturnsOnAnAsyncSeat::call(input())).await?;
    let on_thread_seat = sent(&client, || ReturnsOnAThreadSeat::call(input())).await?;
    let in_own_process = sent(&client, || ReturnsInItsOwnProcess::call(input())).await?;
    let ends = [
        (
            "async seat",
            format!("{:?}", client.wait(&on_async_seat, WAIT).await),
        ),
        (
            "thread seat",
            format!("{:?}", client.wait(&on_thread_seat, WAIT).await),
        ),
        (
            "own process",
            format!("{:?}", client.wait(&in_own_process, WAIT).await),
        ),
    ];
    client.close().await;
    let wrong: Vec<String> = ends
        .iter()
        .filter(|(_seat, end)| end != "Ok(Completed(SlowToEncode))")
        .map(|(seat, end)| format!("{seat}: {end}"))
        .collect();
    match wrong.is_empty() {
        true => Ok(()),
        false => Err(wrong.join("\n  ")),
    }
}
