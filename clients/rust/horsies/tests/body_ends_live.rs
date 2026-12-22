//! How a body ends, and what may start after it: the cases of `core/tests/fixtures/body_ends/cases.toml` against a live
//! worker with its child processes on real PostgreSQL. The test program is also the worker and its children: it serves
//! when `HORSIES_BODY_ENDS_URL` is set.
//!
//! The rule: a seat stays held until the body ended, or until its child process is gone. Each body writes lines into the
//! file of its case: at its start, every 50 ms while it runs, and at its end. The lines show whether a body started
//! beside an earlier one of the same run. Each shared child of the worker has one seat, so they also show whether two
//! bodies ran on one seat.
//!
//! A Rust body ends when its future finished, or when the drop of its future is over. A destructor is part of the drop,
//! so a body that goes on after its cancel is one whose destructor takes its time.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use horsies::{
    Attempt, AttemptEnd, AttemptFacts, AttemptStop, BlockingDurableFunction,
    BlockingDurableFunctionSpec, BlockingTask, BlockingTaskSpec, BuiltInCode, CallerConnection,
    CallerTransaction, CancelScope, Client, CommandOutcome, Config, Database, DatabaseStepSpec,
    DatabaseStepTask, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, IsolatedProcesses, NoError, PROCESS_LOSS_CODES, PageRequest, Retry,
    RunDeadline, RunId, RunStop, SendOutcome, SharedAsyncProcesses, SharedProcessSpec,
    SharedThreadProcesses, StartOutcome, StepFacts, StepRun, StopRequestAnswer, StopRequested,
    Task, TaskCall, TaskRunId, TaskRunRef, TaskSpec, WaitAnswer, WakeUpEndCode, Worker,
    WorkflowContext, WorkflowPolicy, WorkflowRunEvent, blocking,
};
use horsies_test_support::checks::Checks;
use horsies_test_support::database::TestDatabase;
use horsies_test_support::process::{StopEnd, TestProcess, process_exists};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

/// The database of a worker process and of its children. Not set: this process runs the tests.
const URL_VARIABLE: &str = "HORSIES_BODY_ENDS_URL";
/// Which worker the process is: the text of a [`Crew`].
const CREW_VARIABLE: &str = "HORSIES_BODY_ENDS_CREW";
/// The list of the cases, the same for each client.
const LIST: &str = "../../../core/tests/fixtures/body_ends/cases.toml";
/// The bound of each wait of a test.
const WAIT: Duration = Duration::from_secs(90);
/// The time between two lines of a body that runs.
const TICK: Duration = Duration::from_millis(50);
/// The timeout of the bodies whose case passes it: the smallest one.
const SHORT_TIMEOUT: Duration = Duration::from_secs(1);
/// The timeout of the other tasks.
const LONG_TIMEOUT: Duration = Duration::from_secs(60);
/// The time between the stop request of a body and its cancel.
const GRACE: Duration = Duration::from_secs(3);
/// How long a body goes on after its stop request or its cancel.
const GOES_ON: Duration = Duration::from_secs(3);
const WITHOUT_END: Duration = Duration::MAX;
/// How long a durable body sleeps when its case suspends it.
const SUSPEND: Duration = Duration::from_millis(300);
const WAKE_UP_TIME_LIMIT: Duration = Duration::from_secs(15);

// ---------------------------------------------------------------------------------------------------------------------
// The list of cases
// ---------------------------------------------------------------------------------------------------------------------

/// The body of a case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum BodyOf {
    SharedAsyncTask,
    SharedThreadTask,
    IsolatedTask,
    InlineStep,
    BlockingInlineStep,
    DatabaseStep,
    DurableBody,
    BlockingDurableBody,
}

/// What asks the body to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Stop {
    Nothing,
    Timeout,
    OperatorCancel,
    Suspend,
    WakeUpTimeLimit,
    WorkerDrain,
}

/// What the body does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Does {
    Returns,
    Raises,
    EndsItsProcess,
    StopsAtTheRequest,
    EndsAtTheCancel,
    GoesOnForATime,
    NeverEnds,
    BlocksItsLoop,
    LeavesWork,
    LeavesWorkThatEndsAtItsCancel,
}

/// What follows the first body of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Then {
    Nothing,
    Retry,
    NextWakeUp,
}

/// What becomes of the child process of the first body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ChildAfter {
    Stays,
    Replaced,
}

/// One case of the list.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    body: BodyOf,
    stop: Stop,
    does: Does,
    /// The code of the first attempt or of the first wake-up.
    end: String,
    then: Then,
    child: ChildAfter,
    /// Why the case needs a child with no other run in it.
    alone: Option<String>,
    /// The clients that do not have the case, each with the reason.
    #[serde(default)]
    not_in: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct List {
    #[serde(rename = "case")]
    cases: Vec<Case>,
}

/// The cases of the list that the Rust client has.
fn cases_of_rust() -> Vec<Case> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(LIST);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    let list: List =
        toml::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    list.cases
        .into_iter()
        .filter(|case| !case.not_in.contains_key("rust"))
        .collect()
}

// ---------------------------------------------------------------------------------------------------------------------
// The lines of the bodies, and the rule that they show
// ---------------------------------------------------------------------------------------------------------------------

/// One line of a body: `<case> <run> <number> <pid> <microseconds> <event>`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Line {
    case: String,
    run: String,
    /// The number of the attempt, or of the body of a run whose bodies have no number.
    number: u32,
    pid: u32,
    at: u64,
    event: Event,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    /// The first line. It names the processes of the earlier bodies of the case that wrote no last line and that exist.
    Start {
        still_there: Vec<u32>,
    },
    Runs,
    /// The last line.
    End,
}

/// The line that `text` holds. `None` for another text. Pure.
fn line_of(text: &str) -> Option<Line> {
    let mut words = text.split(' ');
    let case = words.next()?.to_owned();
    let run = words.next()?.to_owned();
    let number = words.next()?.parse().ok()?;
    let pid = words.next()?.parse().ok()?;
    let at = words.next()?.parse().ok()?;
    let event = match (words.next()?, words.next()) {
        ("START", None) => Event::Start {
            still_there: Vec::new(),
        },
        ("START", Some(pids)) => Event::Start {
            still_there: pids
                .split(',')
                .map(|pid| pid.parse().ok())
                .collect::<Option<Vec<u32>>>()?,
        },
        ("RUNS", None) => Event::Runs,
        ("END", None) => Event::End,
        _ => return None,
    };
    Some(Line {
        case,
        run,
        number,
        pid,
        at,
        event,
    })
}

/// The lines of the file `path`; none when no body wrote it yet.
fn lines_in(path: &Path) -> Vec<Line> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => panic!("read {}: {error}", path.display()),
    };
    text.lines()
        .map(|line| {
            line_of(line).unwrap_or_else(|| panic!("{}: not a line: {line}", path.display()))
        })
        .collect()
}

/// One body, as its lines show it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Body {
    case: String,
    run: String,
    number: u32,
    pid: u32,
    first: u64,
    last: u64,
    end: BodyEnd,
    /// The processes of the earlier bodies of the case that wrote no last line and that existed when this body started.
    still_there: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyEnd {
    /// The body wrote its last line.
    LastLine,
    /// It wrote none: it ends with its process.
    WithItsProcess,
}

impl Body {
    /// The body whose first line is `line`.
    fn of_first_line(line: &Line) -> Body {
        Body {
            case: line.case.clone(),
            run: line.run.clone(),
            number: line.number,
            pid: line.pid,
            first: line.at,
            last: line.at,
            end: BodyEnd::WithItsProcess,
            still_there: match &line.event {
                Event::Start { still_there } => still_there.clone(),
                Event::Runs | Event::End => Vec::new(),
            },
        }
    }

    fn wrote(&self, line: &Line) -> bool {
        self.run == line.run && self.number == line.number && self.pid == line.pid
    }
}

/// The bodies that wrote `lines`, in the order of their first lines. Pure.
fn bodies_of(lines: &[Line]) -> Vec<Body> {
    let mut bodies: Vec<Body> = Vec::new();
    for line in lines {
        match bodies.iter().position(|body| body.wrote(line)) {
            None => bodies.push(Body::of_first_line(line)),
            Some(at) => {
                bodies[at].last = line.at;
                if line.event == Event::End {
                    bodies[at].end = BodyEnd::LastLine;
                }
            }
        }
    }
    bodies
}

/// What breaks the rule in `bodies`: each body that started while an earlier one of its run, or of its process, still
/// ran. A child of the worker has one seat, so two runs in one process come one after the other. Pure.
fn bodies_beside_each_other(bodies: &[Body]) -> Vec<String> {
    let mut problems = Vec::new();
    for later in bodies {
        for earlier in bodies.iter().filter(|earlier| {
            earlier.first < later.first && (earlier.run == later.run || earlier.pid == later.pid)
        }) {
            let has_no_end = match earlier.end {
                BodyEnd::LastLine => false,
                BodyEnd::WithItsProcess => {
                    earlier.pid == later.pid || later.still_there.contains(&earlier.pid)
                }
            };
            if has_no_end || earlier.last > later.first {
                problems.push(format!(
                    "body {} of {} started in process {} while body {} of {} still ran in process {}",
                    later.number,
                    later.case,
                    later.pid,
                    earlier.number,
                    earlier.case,
                    earlier.pid,
                ));
            }
        }
    }
    problems
}

/// The time of a line: the microseconds since the Unix epoch.
fn now() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a time after the Unix epoch");
    u64::try_from(since.as_micros()).expect("the microseconds fit 64 bits")
}

/// Writes the lines of one body. The drop writes the last one, so it comes at a return, at a panic and at a cancel.
struct Lines {
    file: std::fs::File,
    /// The first four words of each line.
    body: String,
    number: u32,
    /// How long the body goes on in its destructor before its last line.
    at_the_drop: Duration,
}

impl Lines {
    /// The first line of the attempt `number` of the task run `run`.
    fn of_attempt(job: &Job, run: &TaskRunId, number: u32) -> Lines {
        Lines::start(job, &run.to_string(), number)
    }

    /// The first line of the next body of a run whose bodies get no number: the wake-ups of a durable run, and the
    /// attempts of a database step. A case has one run, so the case names it.
    fn of_next_body(job: &Job) -> Lines {
        let earlier = bodies_of(&lines_in(Path::new(&job.lines))).len();
        let number = u32::try_from(earlier).expect("a case has few bodies") + 1;
        Lines::start(job, &job.case, number)
    }

    fn start(job: &Job, run: &str, number: u32) -> Lines {
        let path = Path::new(&job.lines);
        let still_there: Vec<String> = bodies_of(&lines_in(path))
            .iter()
            .filter(|body| body.end == BodyEnd::WithItsProcess && process_exists(body.pid))
            .map(|body| body.pid.to_string())
            .collect();
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
        let mut lines = Lines {
            file,
            body: format!("{} {run} {number} {}", job.case, std::process::id()),
            number,
            at_the_drop: Duration::ZERO,
        };
        match still_there.is_empty() {
            true => lines.write("START"),
            false => lines.write(&format!("START {}", still_there.join(","))),
        }
        lines
    }

    /// Whether this is the first body of its run: the one that does what the case names.
    fn is_first(&self) -> bool {
        self.number == 1
    }

    /// Writes one line in one step, so that two processes never mix their lines.
    fn write(&mut self, event: &str) {
        let line = format!("{} {} {event}\n", self.body, now());
        let written = self.file.write_all(line.as_bytes());
        // A panic in the destructor of a body that unwinds would end the process.
        assert!(
            written.is_ok() || std::thread::panicking(),
            "a line is written: {written:?}"
        );
    }

    /// Makes the destructor of the body go on for `time`.
    fn go_on_at_the_drop(&mut self, time: Duration) {
        self.at_the_drop = time;
    }

    /// Goes on for `time`, with an await between two lines.
    async fn go_on_for(&mut self, time: Duration) {
        let started = Instant::now();
        while started.elapsed() < time {
            tokio::time::sleep(TICK).await;
            self.write("RUNS");
        }
    }

    /// Goes on for `time` on this thread.
    fn block_for(&mut self, time: Duration) {
        let started = Instant::now();
        while started.elapsed() < time {
            std::thread::sleep(TICK);
            self.write("RUNS");
        }
    }

    /// Goes on until `stop` gives a stop request.
    async fn until_a_stop(&mut self, stop: impl Fn() -> StopRequestAnswer) -> StopRequested {
        loop {
            match stop() {
                StopRequestAnswer::StopRequested(requested) => return requested,
                StopRequestAnswer::NoStopRequest => self.go_on_for(TICK).await,
            }
        }
    }

    /// As [`Self::until_a_stop`], on this thread.
    fn block_until_a_stop(&mut self, stop: impl Fn() -> StopRequestAnswer) -> StopRequested {
        loop {
            match stop() {
                StopRequestAnswer::StopRequested(requested) => return requested,
                StopRequestAnswer::NoStopRequest => self.block_for(TICK),
            }
        }
    }

    /// Goes on beside `call`, until the call answers.
    async fn beside<T>(&mut self, call: impl Future<Output = T>) -> T {
        tokio::pin!(call);
        loop {
            tokio::select! {
                biased;
                answer = &mut call => return answer,
                () = tokio::time::sleep(TICK) => self.write("RUNS"),
            }
        }
    }
}

impl Drop for Lines {
    fn drop(&mut self) {
        if !self.at_the_drop.is_zero() {
            wake_another_runtime_thread();
        }
        self.block_for(self.at_the_drop);
        self.write("END");
    }
}

/// Lets another thread of the runtime drive its timers. The thread that a destructor blocks can be the one that drives
/// them, and in a child with no other run the other threads sleep: the child would then see the time that its body needs
/// only after the destructor returned. The second of two new tasks wakes a thread.
fn wake_another_runtime_thread() {
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        for _ in 0..2 {
            let _detached = runtime.spawn(async {});
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The bodies
// ---------------------------------------------------------------------------------------------------------------------

/// The input of each run: what its first body does, and the file of its lines. A later body returns at once.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Job {
    case: String,
    stop: Stop,
    does: Does,
    lines: String,
}

/// A second attempt after each end that a case names.
fn second_attempt() -> Retry<NoError> {
    Retry::fixed(2, Duration::from_secs(1))
        .on_built_in(PROCESS_LOSS_CODES)
        .on_built_in(&[
            BuiltInCode::UnhandledException,
            BuiltInCode::TaskTimeout,
            BuiltInCode::TaskStuck,
            BuiltInCode::TaskBlockedEventLoop,
            BuiltInCode::AttemptCrashedItsChildProcess,
        ])
}

fn returned() -> String {
    "returned".to_owned()
}

/// The defect of a case that the list does not give to this client.
fn no_left_work(job: &Job) -> ! {
    panic!(
        "the case {} leaves work, and the client has no call that starts work of a run",
        job.case
    )
}

/// An attempt of an async body.
async fn play(attempt: &Attempt, job: &Job) -> Result<String, AttemptStop<NoError>> {
    let mut lines = Lines::of_attempt(job, attempt.run(), attempt.number());
    if !lines.is_first() {
        return Ok(returned());
    }
    match (job.does, job.stop) {
        (Does::Returns, _) => {}
        (Does::Raises, _) => panic!("the body raises"),
        (Does::EndsItsProcess, _) => std::process::exit(9),
        (Does::StopsAtTheRequest, _) => {
            let requested = lines.until_a_stop(|| attempt.stop_request()).await;
            return Err(requested.into());
        }
        (Does::EndsAtTheCancel, _) => lines.go_on_for(WITHOUT_END).await,
        // A drain cancels nothing: the body itself goes on.
        (Does::GoesOnForATime, Stop::WorkerDrain) => {
            let _ignored = lines.until_a_stop(|| attempt.stop_request()).await;
            lines.go_on_for(GOES_ON).await;
        }
        (Does::GoesOnForATime, _) => {
            lines.go_on_at_the_drop(GOES_ON);
            lines.go_on_for(WITHOUT_END).await;
        }
        (Does::NeverEnds, _) => {
            lines.go_on_at_the_drop(WITHOUT_END);
            lines.go_on_for(WITHOUT_END).await;
        }
        (Does::BlocksItsLoop, _) => lines.block_for(WITHOUT_END),
        (Does::LeavesWork | Does::LeavesWorkThatEndsAtItsCancel, _) => no_left_work(job),
    }
    Ok(returned())
}

/// An attempt of a blocking body. Nothing cancels a thread, so a body that goes on does that by itself.
fn play_blocking(attempt: &blocking::Attempt, job: &Job) -> Result<String, AttemptStop<NoError>> {
    let mut lines = Lines::of_attempt(job, attempt.run(), attempt.number());
    if !lines.is_first() {
        return Ok(returned());
    }
    match job.does {
        Does::Returns => {}
        Does::Raises => panic!("the body raises"),
        Does::EndsItsProcess => std::process::exit(9),
        Does::StopsAtTheRequest => {
            let requested = lines.block_until_a_stop(|| attempt.stop_request());
            return Err(requested.into());
        }
        Does::GoesOnForATime => {
            let _ignored = lines.block_until_a_stop(|| attempt.stop_request());
            lines.block_for(GOES_ON);
        }
        Does::EndsAtTheCancel | Does::NeverEnds | Does::BlocksItsLoop => {
            lines.block_for(WITHOUT_END);
        }
        Does::LeavesWork | Does::LeavesWorkThatEndsAtItsCancel => no_left_work(job),
    }
    Ok(returned())
}

/// A task on a seat of a shared async child.
struct AsyncTask;

#[horsies::task]
impl Task for AsyncTask {
    const NAME: &'static str = "body_ends_async_task";
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, LONG_TIMEOUT)
            .cancel_grace(GRACE)
            .retry(second_attempt())
    }
    async fn run(attempt: Attempt, job: Job) -> Result<String, AttemptStop<NoError>> {
        play(&attempt, &job).await
    }
}

/// [`AsyncTask`] for the cases whose first attempt passes its timeout.
struct ShortAsyncTask;

#[horsies::task]
impl Task for ShortAsyncTask {
    const NAME: &'static str = "body_ends_short_async_task";
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHORT_TIMEOUT)
            .cancel_grace(GRACE)
            .retry(second_attempt())
    }
    async fn run(attempt: Attempt, job: Job) -> Result<String, AttemptStop<NoError>> {
        play(&attempt, &job).await
    }
}

/// A task on a seat of a shared thread child.
struct ThreadTask;

#[horsies::task]
impl BlockingTask for ThreadTask {
    const NAME: &'static str = "body_ends_thread_task";
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, LONG_TIMEOUT).retry(second_attempt())
    }
    fn run(attempt: blocking::Attempt, job: Job) -> Result<String, AttemptStop<NoError>> {
        play_blocking(&attempt, &job)
    }
}

/// [`ThreadTask`] for the cases whose first attempt passes its timeout.
struct ShortThreadTask;

#[horsies::task]
impl BlockingTask for ShortThreadTask {
    const NAME: &'static str = "body_ends_short_thread_task";
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, SHORT_TIMEOUT).retry(second_attempt())
    }
    fn run(attempt: blocking::Attempt, job: Job) -> Result<String, AttemptStop<NoError>> {
        play_blocking(&attempt, &job)
    }
}

/// A task in a child process of its own.
struct IsolatedTask;

#[horsies::task]
impl Task for IsolatedTask {
    const NAME: &'static str = "body_ends_isolated_task";
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, LONG_TIMEOUT)
            .cancel_grace(GRACE)
            .retry(second_attempt())
    }
    async fn run(attempt: Attempt, job: Job) -> Result<String, AttemptStop<NoError>> {
        play(&attempt, &job).await
    }
}

/// [`IsolatedTask`] for the cases whose first attempt passes its timeout.
struct ShortIsolatedTask;

#[horsies::task]
impl Task for ShortIsolatedTask {
    const NAME: &'static str = "body_ends_short_isolated_task";
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, SHORT_TIMEOUT).retry(second_attempt())
    }
    async fn run(attempt: Attempt, job: Job) -> Result<String, AttemptStop<NoError>> {
        play(&attempt, &job).await
    }
}

/// Runs [`ShortAsyncTask`] as an inline step.
struct InlineStepFlow;

#[horsies::workflow]
impl DurableFunction for InlineStepFlow {
    const NAME: &'static str = "body_ends_inline_step_flow";
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, job: Job) -> Result<String, RunStop<NoError>> {
        Ok(ctx
            .run_inline_step(ShortAsyncTask::inline_call(job))
            .await?)
    }
}

/// Runs [`ShortThreadTask`] as an inline step, on a thread seat.
struct BlockingInlineStepFlow;

#[horsies::workflow]
impl BlockingDurableFunction for BlockingInlineStepFlow {
    const NAME: &'static str = "body_ends_blocking_inline_step_flow";
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    fn run(ctx: blocking::WorkflowContext, job: Job) -> Result<String, RunStop<NoError>> {
        Ok(ctx.run_inline_step(ShortThreadTask::inline_call(job))?)
    }
}

/// The table that a database step writes its number into, one row for each attempt that commits.
const MARKS: &str = "CREATE TABLE public.body_ends_marks (number int NOT NULL)";

/// A database step whose first attempt goes on after its timeout, in its own code. Then it sends a statement, which its
/// transaction does not take any more.
struct MarkingStep;

impl DatabaseStepTask for MarkingStep {
    const NAME: &'static str = "body_ends_marking_step";
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(SHORT_TIMEOUT).retry(second_attempt())
    }
    async fn run(tx: &mut CallerTransaction<'_>, job: Job) -> Result<String, NoError> {
        let mut lines = Lines::of_next_body(&job);
        if lines.is_first() {
            lines.go_on_for(SHORT_TIMEOUT + GOES_ON).await;
        }
        let number = lines.number.to_string();
        let marked = tx
            .connection()
            .execute(
                "INSERT INTO public.body_ends_marks VALUES ($1::int)",
                &[&number],
            )
            .await;
        Ok(format!("{marked:?}"))
    }
}

/// Runs [`MarkingStep`].
struct DatabaseStepFlow;

#[horsies::workflow]
impl DurableFunction for DatabaseStepFlow {
    const NAME: &'static str = "body_ends_database_step_flow";
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, job: Job) -> Result<String, RunStop<NoError>> {
        Ok(ctx.run_database_step(MarkingStep::call(job)).await?)
    }
}

/// The lines of a durable body that sleeps once. Its first body goes on in its destructor when the case says so.
fn lines_of_a_body_that_suspends(job: &Job) -> Lines {
    let mut lines = Lines::of_next_body(job);
    if lines.is_first() && job.does == Does::GoesOnForATime {
        lines.go_on_at_the_drop(GOES_ON);
    }
    lines
}

/// Suspends once, at a sleep.
struct Sleeper;

#[horsies::workflow]
impl DurableFunction for Sleeper {
    const NAME: &'static str = "body_ends_sleeper";
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, job: Job) -> Result<String, RunStop<NoError>> {
        let mut lines = lines_of_a_body_that_suspends(&job);
        lines.beside(ctx.sleep(SUSPEND)).await;
        Ok(returned())
    }
}

/// [`Sleeper`] with a blocking body. The suspend unwinds the body, and the unwind runs its destructors.
struct BlockingSleeper;

#[horsies::workflow]
impl BlockingDurableFunction for BlockingSleeper {
    const NAME: &'static str = "body_ends_blocking_sleeper";
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    fn run(ctx: blocking::WorkflowContext, job: Job) -> Result<String, RunStop<NoError>> {
        let _lines = lines_of_a_body_that_suspends(&job);
        ctx.sleep(SUSPEND);
        Ok(returned())
    }
}

/// The lines of a durable body whose first wake-up passes its time limit. The first body is in its own code for a time:
/// for ever when the case never ends, else until the inline step that comes next can be the one that the limit stops.
async fn lines_until_the_step(job: &Job) -> Lines {
    let mut lines = Lines::of_next_body(job);
    if lines.is_first() {
        let own_code = match job.does {
            Does::NeverEnds => WITHOUT_END,
            _ => WAKE_UP_TIME_LIMIT / 3,
        };
        lines.go_on_for(own_code).await;
        lines.go_on_at_the_drop(GOES_ON);
    }
    lines
}

/// An inline step whose first attempt waits until something stops it, in the case whose body goes on.
struct WaitsForTheLimit;

#[horsies::task]
impl Task for WaitsForTheLimit {
    const NAME: &'static str = "body_ends_waits_for_the_limit";
    type Input = Does;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        // Below the time limit of the wake-up, as the check asks, and above the time that the limit leaves.
        let timeout = WAKE_UP_TIME_LIMIT.saturating_sub(Duration::from_secs(1));
        TaskSpec::new(Execution::Shared, timeout).retry(Retry::none())
    }
    async fn run(attempt: Attempt, does: Does) -> Result<String, AttemptStop<NoError>> {
        if attempt.number() == 1 && does == Does::GoesOnForATime {
            std::future::pending::<()>().await;
        }
        Ok(returned())
    }
}

/// Passes the time limit of its first wake-up: in its own code, or in an inline step.
struct PassesItsTimeLimit;

#[horsies::workflow]
impl DurableFunction for PassesItsTimeLimit {
    const NAME: &'static str = "body_ends_passes_its_time_limit";
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, job: Job) -> Result<String, RunStop<NoError>> {
        let mut lines = lines_until_the_step(&job).await;
        let step = ctx.run_inline_step(WaitsForTheLimit::inline_call(job.does));
        let _stopped_or_returned = lines.beside(step).await;
        Ok(returned())
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<AsyncTask>()
        .task::<ShortAsyncTask>()
        .blocking_task::<ThreadTask>()
        .blocking_task::<ShortThreadTask>()
        .task::<IsolatedTask>()
        .task::<ShortIsolatedTask>()
        .task::<WaitsForTheLimit>()
        .database_step_task::<MarkingStep>()
        .durable_function::<InlineStepFlow>()
        .blocking_durable_function::<BlockingInlineStepFlow>()
        .durable_function::<DatabaseStepFlow>()
        .durable_function::<Sleeper>()
        .blocking_durable_function::<BlockingSleeper>()
        .durable_function::<PassesItsTimeLimit>()
}

// ---------------------------------------------------------------------------------------------------------------------
// The worker
// ---------------------------------------------------------------------------------------------------------------------

/// The child processes of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Crew {
    /// Enough children for the cases that run beside each other.
    ForAllCases,
    /// One child of each kind, for the case that stops its worker.
    ForOneCase,
}

impl Crew {
    const fn text(self) -> &'static str {
        match self {
            Self::ForAllCases => "all",
            Self::ForOneCase => "one",
        }
    }

    fn of_text(text: &str) -> Crew {
        match text {
            "all" => Self::ForAllCases,
            "one" => Self::ForOneCase,
            other => panic!("{CREW_VARIABLE} is {other}"),
        }
    }
}

/// The settings of a worker. Each shared child has one seat: a run is alone in its child, and the lines show whether a
/// seat was given away too early.
fn worker_config(url: String, crew: Crew) -> Config {
    let (shared_async, shared_thread, isolated) = match crew {
        Crew::ForAllCases => (8, 4, 4),
        Crew::ForOneCase => (1, 1, 1),
    };
    let of_one_seat = |count| SharedProcessSpec {
        count,
        seats_per_process: 1,
        max_drain_time: Duration::from_secs(10),
    };
    let policy = WorkflowPolicy::new(3)
        .wake_up_time_limit(WAKE_UP_TIME_LIMIT)
        .wake_up_time_slice(Duration::from_secs(5))
        .linger(Duration::from_secs(1));
    Config::new(Database::new(url)).worker(
        Worker::new("body_ends")
            .shared_async(SharedAsyncProcesses::new(of_one_seat(shared_async)))
            .shared_thread(SharedThreadProcesses::new(of_one_seat(shared_thread)))
            .isolated(IsolatedProcesses::new(isolated))
            .workflows(policy),
    )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a tokio runtime")
}

async fn serve(url: String) {
    let crew = std::env::var(CREW_VARIABLE).expect("the crew of the worker");
    let config = worker_config(url, Crew::of_text(&crew));
    let client = Client::create(definitions(), config).expect("the client of the worker");
    let ended = client.serve().await;
    assert!(ended.is_ok(), "the worker was not served: {ended:?}");
}

// ---------------------------------------------------------------------------------------------------------------------
// The runs of the cases
// ---------------------------------------------------------------------------------------------------------------------

/// The definition that a case runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Program {
    AsyncTask,
    ShortAsyncTask,
    ThreadTask,
    ShortThreadTask,
    IsolatedTask,
    ShortIsolatedTask,
    InlineStepFlow,
    BlockingInlineStepFlow,
    DatabaseStepFlow,
    Sleeper,
    BlockingSleeper,
    PassesItsTimeLimit,
}

/// The program of `case`. `Err`: the suite has none for it. Pure.
fn program_of(case: &Case) -> Result<Program, String> {
    if matches!(
        case.does,
        Does::LeavesWork | Does::LeavesWorkThatEndsAtItsCancel
    ) {
        return Err(format!("{}: no program leaves work", case.id));
    }
    match (case.body, case.stop) {
        (BodyOf::SharedAsyncTask, Stop::Nothing | Stop::OperatorCancel | Stop::WorkerDrain) => {
            Ok(Program::AsyncTask)
        }
        (BodyOf::SharedAsyncTask, Stop::Timeout) => Ok(Program::ShortAsyncTask),
        (BodyOf::SharedThreadTask, Stop::Nothing | Stop::OperatorCancel) => Ok(Program::ThreadTask),
        (BodyOf::SharedThreadTask, Stop::Timeout) => Ok(Program::ShortThreadTask),
        (BodyOf::IsolatedTask, Stop::Nothing | Stop::OperatorCancel) => Ok(Program::IsolatedTask),
        (BodyOf::IsolatedTask, Stop::Timeout) => Ok(Program::ShortIsolatedTask),
        (BodyOf::InlineStep, Stop::Timeout) => Ok(Program::InlineStepFlow),
        (BodyOf::BlockingInlineStep, Stop::Timeout) => Ok(Program::BlockingInlineStepFlow),
        (BodyOf::DatabaseStep, Stop::Timeout) => Ok(Program::DatabaseStepFlow),
        (BodyOf::DurableBody, Stop::Suspend) => Ok(Program::Sleeper),
        (BodyOf::DurableBody, Stop::WakeUpTimeLimit) => Ok(Program::PassesItsTimeLimit),
        (BodyOf::BlockingDurableBody, Stop::Suspend) => Ok(Program::BlockingSleeper),
        (body, stop) => Err(format!("{}: no program for {body:?} and {stop:?}", case.id)),
    }
}

/// The run of a case.
enum Run {
    Task(TaskRunRef<Job, String, NoError>),
    Durable(DurableRunRef<Job, String, NoError>),
}

/// Sends the call of `make`. The worker installs the schema and registers the definitions when it starts, so a refused
/// send is made again until then.
async fn sent(
    client: &Client,
    make: impl Fn() -> TaskCall<Job, String, NoError>,
) -> Result<Run, String> {
    let since = Instant::now();
    let mut last = "no send was made".to_owned();
    while since.elapsed() < WAIT {
        match client.send(make()).await {
            SendOutcome::Sent(sent) => return Ok(Run::Task(sent.run)),
            SendOutcome::NotSent(refused) => last = format!("{refused:?}"),
            SendOutcome::MaybeSent(maybe) => return Err(format!("a lost reply: {maybe:?}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(format!("the send was refused for {WAIT:?}: {last}"))
}

/// As [`sent`], for the start of a durable run.
async fn started(
    client: &Client,
    make: impl Fn() -> DurableFunctionCall<Job, String, NoError>,
) -> Result<Run, String> {
    let since = Instant::now();
    let mut last = "no start was made".to_owned();
    while since.elapsed() < WAIT {
        match client.start(make()).await {
            StartOutcome::Started(started) => return Ok(Run::Durable(started.run)),
            StartOutcome::NotStarted(refused) => last = format!("{refused:?}"),
            StartOutcome::MaybeStarted(maybe) => return Err(format!("a lost reply: {maybe:?}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(format!("the start was refused for {WAIT:?}: {last}"))
}

/// Sends or starts `program` with `job`.
async fn begun(client: &Client, program: Program, job: &Job) -> Result<Run, String> {
    let job = || job.clone();
    match program {
        Program::AsyncTask => sent(client, || AsyncTask::call(job())).await,
        Program::ShortAsyncTask => sent(client, || ShortAsyncTask::call(job())).await,
        Program::ThreadTask => sent(client, || ThreadTask::call(job())).await,
        Program::ShortThreadTask => sent(client, || ShortThreadTask::call(job())).await,
        Program::IsolatedTask => sent(client, || IsolatedTask::call(job())).await,
        Program::ShortIsolatedTask => sent(client, || ShortIsolatedTask::call(job())).await,
        Program::InlineStepFlow => started(client, || InlineStepFlow::call(job())).await,
        Program::BlockingInlineStepFlow => {
            started(client, || BlockingInlineStepFlow::call(job())).await
        }
        Program::DatabaseStepFlow => started(client, || DatabaseStepFlow::call(job())).await,
        Program::Sleeper => started(client, || Sleeper::call(job())).await,
        Program::BlockingSleeper => started(client, || BlockingSleeper::call(job())).await,
        Program::PassesItsTimeLimit => started(client, || PassesItsTimeLimit::call(job())).await,
    }
}

/// The code of an attempt, as the list names it. Pure.
fn end_of_attempt(attempt: &AttemptFacts) -> String {
    match attempt {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::Completed { .. } => "COMPLETED".to_owned(),
            AttemptEnd::Cancelled { .. } => "CANCELLED".to_owned(),
            AttemptEnd::Failed { error, .. } => error.code.clone(),
            AttemptEnd::EndedByHorsies { code, .. } => code.text().to_owned(),
        },
        AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_) => attempt.to_string(),
    }
}

/// The code of the end of a wake-up, as the list names it: `StuckChildKilled` is `STUCK_CHILD_KILLED`. Pure.
fn end_of_wake_up(code: WakeUpEndCode) -> String {
    let mut text = String::new();
    for letter in format!("{code:?}").chars() {
        if letter.is_ascii_uppercase() && !text.is_empty() {
            text.push('_');
        }
        text.push(letter.to_ascii_uppercase());
    }
    text
}

/// A worker process on a database of its own, a client of that database, and the folder of the lines.
struct Stage {
    client: Client,
    worker: TestProcess,
    lines: PathBuf,
    // The last field: the worker ends before its database goes.
    database: TestDatabase,
}

impl Stage {
    async fn start(crew: Crew) -> Stage {
        let database = TestDatabase::create().await;
        database
            .connect()
            .await
            .batch_execute(MARKS)
            .await
            .expect("the table of the marks");
        let lines = std::env::temp_dir().join(database.name());
        std::fs::create_dir_all(&lines).expect("the folder of the lines");
        let config = Config::new(Database::new(database.url().to_owned()));
        let client = Client::create(definitions(), config).expect("the client");
        let program = std::env::current_exe().expect("the path of the test program");
        let worker = TestProcess::spawn(
            "body_ends",
            &program,
            std::iter::empty::<&str>(),
            &[(URL_VARIABLE, database.url()), (CREW_VARIABLE, crew.text())],
        );
        Stage {
            client,
            worker,
            lines,
            database,
        }
    }

    fn file_of(&self, case: &Case) -> PathBuf {
        self.lines.join(format!("{}.lines", case.id))
    }

    fn bodies_of_case(&self, case: &Case) -> Vec<Body> {
        bodies_of(&lines_in(&self.file_of(case)))
    }

    /// The bodies of all cases, in the order of their first lines.
    fn all_bodies(&self) -> Vec<Body> {
        let mut bodies: Vec<Body> = std::fs::read_dir(&self.lines)
            .expect("the folder of the lines")
            .map(|entry| entry.expect("an entry of the folder").path())
            .flat_map(|path| bodies_of(&lines_in(&path)))
            .collect();
        bodies.sort_by_key(|body| body.first);
        bodies
    }

    /// Sends or starts the run of `case`.
    async fn begin(&self, case: &Case) -> Result<Run, String> {
        let job = Job {
            case: case.id.clone(),
            stop: case.stop,
            does: case.does,
            lines: self.file_of(case).display().to_string(),
        };
        begun(&self.client, program_of(case)?, &job).await
    }

    /// Waits until a body of `case` started.
    async fn first_body(&self, case: &Case) -> Result<(), String> {
        let since = Instant::now();
        while since.elapsed() < WAIT {
            if !self.bodies_of_case(case).is_empty() {
                return Ok(());
            }
            tokio::time::sleep(TICK).await;
        }
        Err(format!("no body started within {WAIT:?}"))
    }

    /// Cancels the task run of a case, as an operator does.
    async fn cancel(&self, run: &Run) -> Result<(), String> {
        let Run::Task(run) = run else {
            return Err("only a task run has a case that an operator cancels".to_owned());
        };
        let cancelled = self
            .client
            .cancel(run, CancelScope::StopIfRunning, "a case of the suite")
            .await;
        match cancelled {
            CommandOutcome::Applied { .. } => Ok(()),
            other => Err(format!("the cancel: {other:?}")),
        }
    }

    /// Waits for the end of `run`: `COMPLETED`, or the text of its reason.
    async fn end_of(&self, run: &Run) -> Result<String, String> {
        let answer = match run {
            Run::Task(run) => match self.client.wait(run, WAIT).await {
                Ok(WaitAnswer::Completed(_)) => Ok("COMPLETED".to_owned()),
                Ok(WaitAnswer::StillOpen(open)) => Err(format!("{open:?}")),
                Err(ended) => Ok(ended.to_string()),
            },
            Run::Durable(run) => match self.client.wait(run, WAIT).await {
                Ok(WaitAnswer::Completed(_)) => Ok("COMPLETED".to_owned()),
                Ok(WaitAnswer::StillOpen(open)) => Err(format!("{open:?}")),
                Err(ended) => Ok(ended.to_string()),
            },
        };
        answer.map_err(|open| format!("the run has no end after {WAIT:?}: {open}"))
    }

    /// The codes of the attempts of the task run `run`, in their order.
    async fn attempts<In, T, E>(&self, run: &TaskRunRef<In, T, E>) -> Result<Vec<String>, String> {
        match self.client.attempts(run).await {
            Ok(attempts) => Ok(attempts.iter().map(end_of_attempt).collect()),
            Err(refused) => Err(format!("the attempts: {refused:?}")),
        }
    }

    /// The codes of the attempts of the first step of `run` that made a task run.
    async fn step_attempts(
        &self,
        run: &DurableRunRef<Job, String, NoError>,
    ) -> Result<Vec<String>, String> {
        let steps = match self.client.steps(run, PageRequest::first(10)).await {
            Ok(page) => page.items,
            Err(refused) => return Err(format!("the steps: {refused:?}")),
        };
        for step in &steps {
            if let StepFacts::Ended(ended) = step
                && let StepRun::StepHasRun(made) = &ended.run
                && let RunId::Task(id) = &made.run
            {
                return self.attempts(&TaskRunRef::of_id(id.clone())).await;
            }
        }
        Err(format!("no step made a task run: {steps:?}"))
    }

    /// The codes of the ended wake-ups of `run`, in their order.
    async fn wake_ups(
        &self,
        run: &DurableRunRef<Job, String, NoError>,
    ) -> Result<Vec<String>, String> {
        match self.client.history(run, PageRequest::first(100)).await {
            Ok(page) => Ok(page
                .items
                .iter()
                .filter_map(|row| match &row.event {
                    WorkflowRunEvent::WakeUpEnded { ended_how, .. } => {
                        Some(end_of_wake_up(*ended_how))
                    }
                    _ => None,
                })
                .collect()),
            Err(refused) => Err(format!("the history: {refused:?}")),
        }
    }

    /// The codes of the bodies of `case`: of the attempts of its task or step, or of the wake-ups of its durable run.
    async fn codes(&self, case: &Case, run: &Run) -> Result<Vec<String>, String> {
        match (run, case.body) {
            (Run::Task(run), _) => self.attempts(run).await,
            (Run::Durable(run), BodyOf::DurableBody | BodyOf::BlockingDurableBody) => {
                self.wake_ups(run).await
            }
            (Run::Durable(run), _) => self.step_attempts(run).await,
        }
    }

    /// Follows the run of `case` to its end, and gives what is not as the list says.
    async fn follow(&self, case: &Case, run: &Run) -> Result<(), String> {
        if case.stop == Stop::OperatorCancel {
            self.first_body(case).await?;
            self.cancel(run).await?;
        }
        let end = self.end_of(run).await?;
        let codes = self.codes(case, run).await?;
        let bodies = self.bodies_of_case(case);
        let mut problems = wrong_ends(case, &end, &codes, bodies.len());
        problems.extend(bodies_beside_each_other(&bodies));
        problems.extend(self.wrong_child(case, &bodies).await);
        if case.body == BodyOf::DatabaseStep {
            problems.extend(self.wrong_marks().await);
        }
        self.result_of(&problems, &bodies)
    }

    /// What is wrong with the child process of the first body of `case`.
    async fn wrong_child(&self, case: &Case, bodies: &[Body]) -> Option<String> {
        let Some(first) = bodies.first() else {
            return Some("no body wrote a line".to_owned());
        };
        match case.child {
            // A child that served another body after this one stayed, whatever became of it then.
            ChildAfter::Stays => {
                let stayed = process_exists(first.pid)
                    || self
                        .all_bodies()
                        .iter()
                        .any(|body| body.pid == first.pid && body.first > first.last);
                (!stayed).then(|| format!("the child process {} is gone", first.pid))
            }
            ChildAfter::Replaced => {
                let since = Instant::now();
                while process_exists(first.pid) && since.elapsed() < WAIT {
                    tokio::time::sleep(TICK).await;
                }
                match (process_exists(first.pid), bodies.get(1)) {
                    (true, _) => Some(format!(
                        "the child process {} is still there after {WAIT:?}",
                        first.pid
                    )),
                    (false, Some(second)) if second.pid == first.pid => {
                        Some("the second body ran in the same process".to_owned())
                    }
                    (false, _) => None,
                }
            }
        }
    }

    /// What is wrong with the rows of the database step: only its second attempt commits one.
    async fn wrong_marks(&self) -> Option<String> {
        let rows = self
            .database
            .connect()
            .await
            .query("SELECT number FROM public.body_ends_marks", &[])
            .await
            .expect("the marks");
        let numbers: Vec<i32> = rows.iter().map(|row| row.get(0)).collect();
        (numbers != [2]).then(|| format!("the step committed the marks {numbers:?}"))
    }

    /// The result of a case with `problems`. The text of a failed one shows its bodies and the last lines of the worker.
    fn result_of(&self, problems: &[String], bodies: &[Body]) -> Result<(), String> {
        if problems.is_empty() {
            return Ok(());
        }
        let mut text = problems.join("\n  ");
        for body in bodies {
            let _written = write!(
                text,
                "\n  body {} in process {}: {} ms, {:?}",
                body.number,
                body.pid,
                body.last.saturating_sub(body.first) / 1_000,
                body.end
            );
        }
        let _written = write!(text, "\n{}", self.worker.report());
        Err(text)
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        for entry in std::fs::read_dir(&self.lines)
            .into_iter()
            .flatten()
            .flatten()
        {
            let _removed = std::fs::remove_file(entry.path());
        }
        let _removed = std::fs::remove_dir(&self.lines);
    }
}

/// What is wrong with the ends of a run of `case`: `end` is the end of the run, `codes` are the codes of its attempts or
/// wake-ups, and `bodies` is the count of its bodies. Pure.
fn wrong_ends(case: &Case, end: &str, codes: &[String], bodies: usize) -> Vec<String> {
    let mut problems = Vec::new();
    let as_the_list_says = match case.then {
        Then::Nothing => codes == [case.end.clone()] && bodies == 1,
        Then::Retry => codes == [case.end.clone(), "COMPLETED".to_owned()] && bodies == 2,
        Then::NextWakeUp => codes.first() == Some(&case.end) && bodies >= 2,
    };
    if !as_the_list_says {
        problems.push(format!(
            "the list says {} and then {:?}; {bodies} bodies ended with {codes:?}",
            case.end, case.then
        ));
    }
    let completes = case.end != "CANCELLED";
    if completes != (end == "COMPLETED") {
        problems.push(format!("the run ended {end}"));
    }
    problems
}

type CaseResult = (String, Result<(), String>);

/// Runs `cases` beside each other on one worker.
async fn on_one_worker(cases: Vec<Case>) -> Vec<CaseResult> {
    let stage = Arc::new(Stage::start(Crew::ForAllCases).await);
    let mut results = Vec::new();
    let mut running: JoinSet<CaseResult> = JoinSet::new();
    // The cases that need a child of their own come first: no child ran anything before.
    let (alone, others): (Vec<Case>, Vec<Case>) =
        cases.into_iter().partition(|case| case.alone.is_some());
    for case in alone.into_iter().chain(others) {
        let begun = match stage.begin(&case).await {
            Ok(run) if case.alone.is_some() => stage.first_body(&case).await.map(|()| run),
            begun => begun,
        };
        match begun {
            Ok(run) => {
                let stage = Arc::clone(&stage);
                let _task = running.spawn(async move {
                    let followed = stage.follow(&case, &run).await;
                    (case.id, followed)
                });
            }
            Err(cause) => results.push((case.id, Err(cause))),
        }
    }
    while let Some(joined) = running.join_next().await {
        results.push(joined.expect("the check of a case ends"));
    }
    let on_one_seat = bodies_beside_each_other(&stage.all_bodies());
    results.push((
        "no_body_starts_on_a_seat_beside_another_one".to_owned(),
        match on_one_seat.is_empty() {
            true => Ok(()),
            false => Err(on_one_seat.join("\n  ")),
        },
    ));
    results
}

/// Runs `case`, whose worker drains while the body runs.
async fn on_a_worker_that_drains(case: &Case) -> Result<(), String> {
    let mut stage = Stage::start(Crew::ForOneCase).await;
    let run = stage.begin(case).await?;
    stage.first_body(case).await?;
    let stopped = stage.worker.stop().await;
    let end = stage.end_of(&run).await?;
    let codes = stage.codes(case, &run).await?;
    let bodies = stage.bodies_of_case(case);
    let mut problems = wrong_ends(case, &end, &codes, bodies.len());
    if !matches!(stopped, StopEnd::Exited(status) if status.success()) {
        problems.push(format!("the worker ended with {stopped:?}"));
    }
    // The child ends with its worker, so it stayed when it did not cut the body.
    if bodies.first().map(|body| body.end) != Some(BodyEnd::LastLine) {
        problems.push("the body was cut".to_owned());
    }
    stage.result_of(&problems, &bodies)
}

/// Runs each case that the command line asks for.
async fn live(checks: &mut Checks) {
    let (draining, others): (Vec<Case>, Vec<Case>) = cases_of_rust()
        .into_iter()
        .filter(|case| checks.wants(&case.id))
        .partition(|case| case.stop == Stop::WorkerDrain);
    let drains = async {
        let mut results: Vec<CaseResult> = Vec::new();
        for case in draining {
            let result = on_a_worker_that_drains(&case).await;
            results.push((case.id, result));
        }
        results
    };
    let rest = async {
        match others.is_empty() {
            true => Vec::new(),
            false => on_one_worker(others).await,
        }
    };
    let (drains, rest) = tokio::join!(drains, rest);
    for (name, result) in drains.into_iter().chain(rest) {
        checks.report(&name, result);
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The checks with no worker
// ---------------------------------------------------------------------------------------------------------------------

/// Fails unless the lines `text` show `count` bodies that started beside another one.
fn has_problems(text: &str, count: usize) -> Result<(), String> {
    let lines: Vec<Line> = text
        .lines()
        .map(|line| line_of(line.trim()).unwrap_or_else(|| panic!("not a line: {line}")))
        .collect();
    let problems = bodies_beside_each_other(&bodies_of(&lines));
    match problems.len() == count {
        true => Ok(()),
        false => Err(format!("{count} problems were expected: {problems:?}")),
    }
}

fn bodies_one_after_the_other_are_no_problem() -> Result<(), String> {
    has_problems(
        "a r 1 10 1000 START
         a r 1 10 2000 RUNS
         a r 1 10 3000 END
         a r 2 11 3000 START
         a r 2 11 4000 END",
        0,
    )
}

fn a_body_that_starts_beside_an_earlier_one_of_its_run_is_a_problem() -> Result<(), String> {
    has_problems(
        "a r 1 10 1000 START
         a r 1 10 2000 RUNS
         a r 2 11 2500 START
         a r 1 10 3000 RUNS
         a r 1 10 3500 END
         a r 2 11 4000 END",
        1,
    )
}

fn a_body_with_no_last_line_ends_with_its_process() -> Result<(), String> {
    has_problems(
        "a r 1 10 1000 START
         a r 1 10 2000 RUNS
         a r 2 11 2500 START
         a r 2 11 4000 END",
        0,
    )
}

fn a_body_with_no_last_line_whose_process_still_exists_is_a_problem() -> Result<(), String> {
    has_problems(
        "a r 1 10 1000 START
         a r 1 10 2000 RUNS
         a r 2 11 2500 START 10
         a r 2 11 4000 END",
        1,
    )
}

fn two_runs_beside_each_other_in_one_process_are_a_problem() -> Result<(), String> {
    has_problems(
        "a r 1 10 1000 START
         b s 1 10 1500 START
         a r 1 10 2000 END
         b s 1 10 2500 END",
        1,
    )?;
    has_problems(
        "a r 1 10 1000 START
         b s 1 11 1500 START
         a r 1 10 2000 END
         b s 1 11 2500 END",
        0,
    )
}

fn every_case_of_the_list_that_rust_has_has_a_program() -> Result<(), String> {
    let missing: Vec<String> = cases_of_rust()
        .iter()
        .filter_map(|case| program_of(case).err())
        .collect();
    match missing.is_empty() {
        true => Ok(()),
        false => Err(missing.join("\n  ")),
    }
}

fn the_client_accepts_the_definitions_and_the_settings() -> Result<(), String> {
    let no_server = "postgres://postgres@127.0.0.1:1/none".to_owned();
    match Client::create(definitions(), worker_config(no_server, Crew::ForAllCases)) {
        Ok(_client) => Ok(()),
        Err(invalid) => Err(format!("{:?}", invalid.problems)),
    }
}

fn main() {
    if let Ok(url) = std::env::var(URL_VARIABLE) {
        return runtime().block_on(serve(url));
    }
    let with_no_worker: [(&str, fn() -> Result<(), String>); 7] = [
        (
            "bodies_one_after_the_other_are_no_problem",
            bodies_one_after_the_other_are_no_problem,
        ),
        (
            "a_body_that_starts_beside_an_earlier_one_of_its_run_is_a_problem",
            a_body_that_starts_beside_an_earlier_one_of_its_run_is_a_problem,
        ),
        (
            "a_body_with_no_last_line_ends_with_its_process",
            a_body_with_no_last_line_ends_with_its_process,
        ),
        (
            "a_body_with_no_last_line_whose_process_still_exists_is_a_problem",
            a_body_with_no_last_line_whose_process_still_exists_is_a_problem,
        ),
        (
            "two_runs_beside_each_other_in_one_process_are_a_problem",
            two_runs_beside_each_other_in_one_process_are_a_problem,
        ),
        (
            "every_case_of_the_list_that_rust_has_has_a_program",
            every_case_of_the_list_that_rust_has_has_a_program,
        ),
        (
            "the_client_accepts_the_definitions_and_the_settings",
            the_client_accepts_the_definitions_and_the_settings,
        ),
    ];
    let mut checks = Checks::of_command_line();
    for (name, check) in with_no_worker {
        checks.run(name, check);
    }
    runtime().block_on(live(&mut checks));
    checks.finish();
}
