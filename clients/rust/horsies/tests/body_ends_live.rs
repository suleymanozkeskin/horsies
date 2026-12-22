//! How a body ends, and what may start after it: the cases of `core/tests/fixtures/body_ends/cases.toml` against live
//! workers with their child processes on real PostgreSQL. The test program is also the worker and its children: it
//! serves when `HORSIES_BODY_ENDS_URL` is set.
//!
//! The rule: a seat stays held until the body ended, or until its child process is gone. Each body writes lines into
//! the file of its case: at its start, every 50 ms while it runs, when a stop comes to it, and at its end. Two checks
//! look for the fault:
//! - a body that starts beside an earlier one of its run, or in a process whose seats all hold a body;
//! - a line that a body writes after the recorded end of its attempt or of its wake-up.
//!
//! Two more checks look whether a case could show the fault at all: the body did what its case says, and another run
//! waited for its seat. For the second one, runs that only hold a seat for a second (the followers) wait for a seat of
//! each kind all the time. A run of a case goes before them, so a second body that starts too early gets the next free
//! seat.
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
    Attempt, AttemptEnd, AttemptFacts, AttemptStop, BatchSendOutcome, BlockingDurableFunction,
    BlockingDurableFunctionSpec, BlockingTask, BlockingTaskSpec, BuiltInCode, CallerConnection,
    CallerTransaction, CancelScope, Client, CommandOutcome, Config, Database, DatabaseStepSpec,
    DatabaseStepTask, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, IsolatedProcesses, NoError, PROCESS_LOSS_CODES, PageRequest, Retry,
    RunDeadline, RunId, RunStop, SendOutcome, SharedAsyncProcesses, SharedProcessSpec,
    SharedThreadProcesses, StartOutcome, StepFacts, StepRun, StopRequestAnswer, StopRequested,
    Task, TaskCall, TaskRunId, TaskRunRef, TaskSpec, Timestamp, WaitAnswer, WakeUpEndCode, Worker,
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
/// The bound of each wait for a run: that it is sent, that its first body starts, and that it ends.
const WAIT: Duration = Duration::from_secs(90);
/// The bound of each wait for what follows the end of a run. A child that the worker replaces drains in [`DRAIN`].
const SETTLES: Duration = Duration::from_secs(30);
/// The time that a child gets to end its runs when it takes no new ones.
const DRAIN: Duration = Duration::from_secs(10);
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
/// At least so long a body went on after its stop. It is longer than [`RETRY_DELAY`] and than [`SEAT_IS_TAKEN`]: a
/// retry or another run that waits for nothing starts in this time.
const WENT_ON: Duration = Duration::from_millis(2_500);
/// The longest time from what ends a body to its end.
const ENDS_SOON: Duration = Duration::from_secs(1);
/// The longest time from the end of a body to the next run on its seat, while other runs wait for that seat.
const SEAT_IS_TAKEN: Duration = Duration::from_secs(2);
const WITHOUT_END: Duration = Duration::MAX;
/// The delay of a retry: the shortest one.
const RETRY_DELAY: Duration = Duration::from_secs(1);
/// How long a durable body sleeps when its case suspends it.
const SUSPEND: Duration = Duration::from_millis(300);
const WAKE_UP_TIME_LIMIT: Duration = Duration::from_secs(15);
/// The time between two tries, or two looks, of a test.
const BETWEEN_TWO_LOOKS: Duration = Duration::from_millis(200);
/// How long a follower holds its seat.
const FOLLOWER_HOLDS: Duration = Duration::from_secs(1);
/// The followers of each seat. So they wait for about 50 s, and the longest case has its first body for about 20 s.
const FOLLOWERS_OF_A_SEAT: usize = 50;
/// The most runs of one batch.
const BATCH: usize = 1_000;
/// The priority of a follower: the last one.
const FOLLOWER_PRIORITY: u8 = 100;
/// The children of each kind beside those that the cases need. Followers use them, so a run that becomes due finds a
/// seat within [`FOLLOWER_HOLDS`] while each case holds one. More of them make that wait shorter.
const SPARE_CHILDREN: usize = 2;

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

/// The kinds of seats of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeatKind {
    SharedAsync,
    SharedThread,
    Isolated,
}

impl SeatKind {
    const ALL: [SeatKind; 3] = [Self::SharedAsync, Self::SharedThread, Self::Isolated];

    /// The seat that holds `body`. A step runs on the seat of its durable body. Pure.
    const fn of(body: BodyOf) -> SeatKind {
        match body {
            BodyOf::SharedAsyncTask
            | BodyOf::InlineStep
            | BodyOf::DatabaseStep
            | BodyOf::DurableBody => Self::SharedAsync,
            BodyOf::SharedThreadTask | BodyOf::BlockingInlineStep | BodyOf::BlockingDurableBody => {
                Self::SharedThread
            }
            BodyOf::IsolatedTask => Self::Isolated,
        }
    }

    const fn text(self) -> &'static str {
        match self {
            Self::SharedAsync => "shared_async",
            Self::SharedThread => "shared_thread",
            Self::Isolated => "isolated",
        }
    }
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
    /// The body read its stop request.
    Request,
    /// The host ends the body: a cancel drops it, or a suspend unwinds it.
    Cancel,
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
        ("REQUEST", None) => Event::Request,
        ("CANCEL", None) => Event::Cancel,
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
    // What comes after the last line break is a line that a body still writes.
    let whole = text.rfind('\n').map_or("", |at| &text[..at]);
    whole
        .lines()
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
    /// The stops that came to the body, in their order.
    stops: Vec<Stopped>,
    end: BodyEnd,
    /// The processes of the earlier bodies of the case that wrote no last line and that existed when this body started.
    still_there: Vec<u32>,
}

/// A stop that came to a body, and its time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stopped {
    /// The body read its stop request.
    Request(u64),
    /// Its host ended it.
    Cancel(u64),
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
    fn of_first_line(line: &Line, still_there: &[u32]) -> Body {
        Body {
            case: line.case.clone(),
            run: line.run.clone(),
            number: line.number,
            pid: line.pid,
            first: line.at,
            last: line.at,
            stops: Vec::new(),
            end: BodyEnd::WithItsProcess,
            still_there: still_there.to_vec(),
        }
    }

    fn wrote(&self, line: &Line) -> bool {
        self.run == line.run && self.number == line.number && self.pid == line.pid
    }

    /// Takes a later line of the body.
    fn add(&mut self, line: &Line) {
        self.last = line.at;
        match line.event {
            Event::Start { .. } | Event::Runs => {}
            Event::Request => self.stops.push(Stopped::Request(line.at)),
            Event::Cancel => self.stops.push(Stopped::Cancel(line.at)),
            Event::End => self.end = BodyEnd::LastLine,
        }
    }

    /// Whether this body still ran when the body `later` started. One with no last line runs as long as its process: it
    /// can be held where it writes nothing.
    fn still_ran_at_the_start_of(&self, later: &Body) -> bool {
        let has_no_end = match self.end {
            BodyEnd::LastLine => false,
            BodyEnd::WithItsProcess => {
                self.pid == later.pid || later.still_there.contains(&self.pid)
            }
        };
        has_no_end || self.last > later.first
    }
}

/// The bodies that wrote `lines`, in the order of their first lines. Each first line begins a body, also when an
/// earlier one has the same run, number and process. Pure.
fn bodies_of(lines: &[Line]) -> Vec<Body> {
    let mut bodies: Vec<Body> = Vec::new();
    for line in lines {
        if let Event::Start { still_there } = &line.event {
            bodies.push(Body::of_first_line(line, still_there));
            continue;
        }
        bodies
            .iter_mut()
            .rfind(|body| body.wrote(line))
            .unwrap_or_else(|| panic!("a body has no first line: {line:?}"))
            .add(line);
    }
    bodies
}

/// The bodies in the process of the body `at` of `bodies` that still ran when it started. Pure.
fn neighbours(bodies: &[Body], at: usize) -> Vec<&Body> {
    bodies[..at]
        .iter()
        .filter(|earlier| {
            earlier.pid == bodies[at].pid && earlier.still_ran_at_the_start_of(&bodies[at])
        })
        .collect()
}

/// What breaks the rule in `bodies`, which are in the order of their first lines: each body that started while an
/// earlier one of its run still ran, and each one that started in a process where as many bodies as it has `seats`
/// still ran. Pure.
fn bodies_beside_each_other(bodies: &[Body], seats: usize) -> Vec<String> {
    let mut problems = Vec::new();
    for (at, later) in bodies.iter().enumerate() {
        let mut beside: Vec<&Body> = bodies[..at]
            .iter()
            .filter(|earlier| earlier.run == later.run && earlier.still_ran_at_the_start_of(later))
            .collect();
        let in_the_process = neighbours(bodies, at);
        if in_the_process.len() >= seats {
            beside.extend(
                in_the_process
                    .into_iter()
                    .filter(|other| other.run != later.run),
            );
        }
        for earlier in beside {
            problems.push(format!(
                "body {} of {} started in process {} while body {} of {} still ran in process {}",
                later.number, later.case, later.pid, earlier.number, earlier.case, earlier.pid,
            ));
        }
    }
    problems
}

/// `time` in the unit of the lines.
fn micros(time: Duration) -> u64 {
    u64::try_from(time.as_micros()).expect("the microseconds fit 64 bits")
}

/// The time of a line: the microseconds since the Unix epoch.
fn now() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a time after the Unix epoch");
    micros(since)
}

/// Who ends a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndedBy {
    ItsCode,
    /// A cancel drops the body, or a suspend unwinds it.
    ItsHost,
}

/// Writes the lines of one body. The drop writes the last one, so it comes at a return, at a panic and at a cancel.
struct Lines {
    file: std::fs::File,
    /// The first four words of each line.
    body: String,
    number: u32,
    /// Its host, until the code of the body says that it ends ([`Lines::end_by_the_code`]).
    ended_by: EndedBy,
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
        let mut lines = Lines::open(path, &job.case, run, number);
        match still_there.is_empty() {
            true => lines.write("START"),
            false => lines.write(&format!("START {}", still_there.join(","))),
        }
        lines
    }

    /// The first line of the follower `run`, in the file `path`.
    fn of_follower(path: &str, run: &TaskRunId) -> Lines {
        let mut lines = Lines::open(Path::new(path), "a_follower", &run.to_string(), 1);
        lines.write("START");
        lines
    }

    /// Opens the file `path` for the lines of one body. Writes none.
    fn open(path: &Path, case: &str, run: &str, number: u32) -> Lines {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
        Lines {
            file,
            body: format!("{case} {run} {number} {}", std::process::id()),
            number,
            ended_by: EndedBy::ItsHost,
            at_the_drop: Duration::ZERO,
        }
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

    /// Says that the code of the body ends it now. Without this call its drop counts as a cancel.
    fn end_by_the_code(&mut self) {
        self.ended_by = EndedBy::ItsCode;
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
                StopRequestAnswer::StopRequested(requested) => {
                    self.write("REQUEST");
                    return requested;
                }
                StopRequestAnswer::NoStopRequest => self.go_on_for(TICK).await,
            }
        }
    }

    /// As [`Self::until_a_stop`], on this thread.
    fn block_until_a_stop(&mut self, stop: impl Fn() -> StopRequestAnswer) -> StopRequested {
        loop {
            match stop() {
                StopRequestAnswer::StopRequested(requested) => {
                    self.write("REQUEST");
                    return requested;
                }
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
        match self.ended_by {
            EndedBy::ItsCode => {}
            EndedBy::ItsHost => self.write("CANCEL"),
        }
        if !self.at_the_drop.is_zero() {
            wake_another_runtime_thread();
        }
        self.block_for(self.at_the_drop);
        self.write("END");
    }
}

/// Lets another thread of the runtime drive its timers. The thread that a destructor blocks can be the one that drives
/// them, and in a child with no other run the other threads sleep: the child would then see the time that its body
/// needs only after the destructor returned. The second of two new tasks wakes a thread.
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

/// A second attempt after each end that a case names. The policy allows one more, which no case reaches: the last
/// attempt of an isolated task takes a new child process, and the one that ends for it can be the child of another
/// case.
fn second_attempt() -> Retry<NoError> {
    Retry::fixed(3, RETRY_DELAY)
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
    let ended = match lines.is_first() {
        true => play_the_first(attempt, job, &mut lines).await,
        false => Ok(returned()),
    };
    lines.end_by_the_code();
    ended
}

/// The first attempt of an async body does what its case names.
async fn play_the_first(
    attempt: &Attempt,
    job: &Job,
    lines: &mut Lines,
) -> Result<String, AttemptStop<NoError>> {
    match (job.does, job.stop) {
        (Does::Returns, _) => {}
        (Does::Raises, _) => {
            lines.end_by_the_code();
            panic!("the body raises");
        }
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
    let ended = match lines.is_first() {
        true => play_the_first_blocking(attempt, job, &mut lines),
        false => Ok(returned()),
    };
    lines.end_by_the_code();
    ended
}

/// As [`play_the_first`], on this thread.
fn play_the_first_blocking(
    attempt: &blocking::Attempt,
    job: &Job,
    lines: &mut Lines,
) -> Result<String, AttemptStop<NoError>> {
    match job.does {
        Does::Returns => {}
        Does::Raises => {
            lines.end_by_the_code();
            panic!("the body raises");
        }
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
        lines.end_by_the_code();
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
        lines.end_by_the_code();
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
        let mut lines = lines_of_a_body_that_suspends(&job);
        ctx.sleep(SUSPEND);
        lines.end_by_the_code();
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
        // At the limit this call gives no answer, and the host drops the body.
        let _returned = lines.beside(step).await;
        lines.end_by_the_code();
        Ok(returned())
    }
}

/// Waits for a seat of a shared async child, and holds it for [`FOLLOWER_HOLDS`]. The input is the file of its lines.
struct AsyncFollower;

#[horsies::task]
impl Task for AsyncFollower {
    const NAME: &'static str = "body_ends_async_follower";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, LONG_TIMEOUT)
    }
    async fn run(attempt: Attempt, file: String) -> Result<String, AttemptStop<NoError>> {
        let mut lines = Lines::of_follower(&file, attempt.run());
        tokio::time::sleep(FOLLOWER_HOLDS).await;
        lines.end_by_the_code();
        Ok(returned())
    }
}

/// [`AsyncFollower`] for a seat of a shared thread child.
struct ThreadFollower;

#[horsies::task]
impl BlockingTask for ThreadFollower {
    const NAME: &'static str = "body_ends_thread_follower";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, LONG_TIMEOUT)
    }
    fn run(attempt: blocking::Attempt, file: String) -> Result<String, AttemptStop<NoError>> {
        let mut lines = Lines::of_follower(&file, attempt.run());
        std::thread::sleep(FOLLOWER_HOLDS);
        lines.end_by_the_code();
        Ok(returned())
    }
}

/// [`AsyncFollower`] for an isolated child.
struct IsolatedFollower;

#[horsies::task]
impl Task for IsolatedFollower {
    const NAME: &'static str = "body_ends_isolated_follower";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, LONG_TIMEOUT)
    }
    async fn run(attempt: Attempt, file: String) -> Result<String, AttemptStop<NoError>> {
        let mut lines = Lines::of_follower(&file, attempt.run());
        tokio::time::sleep(FOLLOWER_HOLDS).await;
        lines.end_by_the_code();
        Ok(returned())
    }
}

/// A call of the follower that waits for a seat of `kind`. It writes its lines into `file`.
fn follower(kind: SeatKind, file: &str) -> TaskCall<String, String, NoError> {
    let file = file.to_owned();
    let call = match kind {
        SeatKind::SharedAsync => AsyncFollower::call(file),
        SeatKind::SharedThread => ThreadFollower::call(file),
        SeatKind::Isolated => IsolatedFollower::call(file),
    };
    call.priority(FOLLOWER_PRIORITY)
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
        .task::<AsyncFollower>()
        .blocking_task::<ThreadFollower>()
        .task::<IsolatedFollower>()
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
    /// A child for each case that runs beside the others, and [`SPARE_CHILDREN`] of each kind. So a second body that
    /// starts too early finds a seat while the first one still runs.
    ForAllCases,
    /// One child of each kind, for the case that stops its worker.
    ForOneCase,
    /// One child of each kind. The shared ones have two seats.
    OfTwoSeats,
}

impl Crew {
    const fn text(self) -> &'static str {
        match self {
            Self::ForAllCases => "all",
            Self::ForOneCase => "one",
            Self::OfTwoSeats => "two_seats",
        }
    }

    fn of_text(text: &str) -> Crew {
        match text {
            "all" => Self::ForAllCases,
            "one" => Self::ForOneCase,
            "two_seats" => Self::OfTwoSeats,
            other => panic!("{CREW_VARIABLE} is {other}"),
        }
    }

    /// The seats of each shared child.
    const fn seats(self) -> usize {
        match self {
            Self::ForAllCases | Self::ForOneCase => 1,
            Self::OfTwoSeats => 2,
        }
    }

    /// The children with seats of `kind`.
    fn children(self, kind: SeatKind) -> usize {
        match self {
            Self::ForAllCases => {
                let of_the_kind = cases_of_rust()
                    .iter()
                    .filter(|case| SeatKind::of(case.body) == kind)
                    .count();
                of_the_kind + SPARE_CHILDREN
            }
            Self::ForOneCase | Self::OfTwoSeats => 1,
        }
    }

    /// The name of the check `name` on a worker with this crew.
    fn name_of(self, name: &str) -> String {
        match self {
            Self::ForAllCases | Self::ForOneCase => name.to_owned(),
            Self::OfTwoSeats => format!("{name}_in_a_child_with_two_seats"),
        }
    }
}

/// A count as the settings of a worker take it.
fn setting(count: usize) -> u32 {
    u32::try_from(count).expect("a worker has few children and seats")
}

/// The settings of a worker.
fn worker_config(url: String, crew: Crew) -> Config {
    let shared = |kind| SharedProcessSpec {
        count: setting(crew.children(kind)),
        seats_per_process: setting(crew.seats()),
        max_drain_time: DRAIN,
    };
    let shared_async = SharedAsyncProcesses::new(shared(SeatKind::SharedAsync));
    let shared_thread = SharedThreadProcesses::new(shared(SeatKind::SharedThread));
    let isolated = IsolatedProcesses::new(setting(crew.children(SeatKind::Isolated)));
    let policy = WorkflowPolicy::new(3)
        .wake_up_time_limit(WAKE_UP_TIME_LIMIT)
        .wake_up_time_slice(Duration::from_secs(5))
        .linger(Duration::from_secs(1));
    Config::new(Database::new(url)).worker(
        Worker::new("body_ends")
            .shared_async(shared_async.database_step_connections(1))
            .shared_thread(shared_thread)
            .isolated(isolated)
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
        tokio::time::sleep(BETWEEN_TWO_LOOKS).await;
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
        tokio::time::sleep(BETWEEN_TWO_LOOKS).await;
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

/// The recorded end of an attempt or of a wake-up.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedEnd {
    /// The code, as the list names it.
    code: String,
    /// The time, in the unit of the lines.
    at: u64,
}

impl RecordedEnd {
    fn new(code: String, at: Timestamp) -> RecordedEnd {
        let at = u64::try_from(at.timestamp_micros()).expect("a time after the Unix epoch");
        RecordedEnd { code, at }
    }
}

/// The recorded end of `attempt`. `Err`: it has none. Pure.
fn end_of_attempt(attempt: &AttemptFacts) -> Result<RecordedEnd, String> {
    let ended = match attempt {
        AttemptFacts::Ended(ended) => ended,
        AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_) => {
            return Err(format!("an attempt has no end: {attempt}"));
        }
    };
    let (code, at) = match &ended.end {
        AttemptEnd::Completed { ended_at } => ("COMPLETED".to_owned(), ended_at),
        AttemptEnd::Cancelled { ended_at, .. } => ("CANCELLED".to_owned(), ended_at),
        AttemptEnd::Failed { error, ended_at } => (error.code.clone(), ended_at),
        AttemptEnd::EndedByHorsies { code, ended_at, .. } => (code.text().to_owned(), ended_at),
    };
    Ok(RecordedEnd::new(code, *at))
}

/// The code of the end of a wake-up, as the list names it: `StuckChildKilled` is `STUCK_CHILD_KILLED`. Pure.
fn code_of_wake_up(code: WakeUpEndCode) -> String {
    let mut text = String::new();
    for letter in format!("{code:?}").chars() {
        if letter.is_ascii_uppercase() && !text.is_empty() {
            text.push('_');
        }
        text.push(letter.to_ascii_uppercase());
    }
    text
}

/// Waits until `is_so`. `Err`: `what` was not so within [`SETTLES`].
async fn until(what: &str, is_so: impl Fn() -> bool) -> Result<(), String> {
    let since = Instant::now();
    while !is_so() {
        if since.elapsed() >= SETTLES {
            return Err(format!("not within {SETTLES:?}: {what}"));
        }
        tokio::time::sleep(BETWEEN_TWO_LOOKS).await;
    }
    Ok(())
}

/// A worker process on a database of its own, a client of that database, and the folder of the lines.
struct Stage {
    crew: Crew,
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
            crew,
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

    fn file_of_followers(&self, kind: SeatKind) -> PathBuf {
        self.lines
            .join(format!("followers_of_{}.lines", kind.text()))
    }

    /// The followers that got a seat of `kind`.
    fn followers(&self, kind: SeatKind) -> Vec<Body> {
        bodies_of(&lines_in(&self.file_of_followers(kind)))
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

    /// Begins `cases` one after the other, and waits for the first body of each one that needs a new child.
    async fn begin_each(&self, cases: Vec<Case>) -> Vec<(Case, Result<Run, String>)> {
        let mut begun = Vec::new();
        for case in cases {
            let run = match self.begin(&case).await {
                Ok(run) if needs_a_new_child(&case) => {
                    self.first_body(&case).await.map(|_first| run)
                }
                run => run,
            };
            begun.push((case, run));
        }
        begun
    }

    /// Sends `count` followers for the seats of `kind`.
    async fn send_followers(&self, kind: SeatKind, count: usize) -> Result<(), String> {
        let file = self.file_of_followers(kind).display().to_string();
        let since = Instant::now();
        let mut last = "no send was made".to_owned();
        while since.elapsed() < WAIT {
            let calls: Vec<TaskCall<String, String, NoError>> =
                (0..count).map(|_number| follower(kind, &file)).collect();
            match self.client.send_batch(calls).await {
                BatchSendOutcome::BatchSent(_sent) => return Ok(()),
                BatchSendOutcome::NotSent(refused) => last = format!("{refused:?}"),
                BatchSendOutcome::MaybeBatchSent(maybe) => {
                    return Err(format!("a lost reply: {:?}", maybe.reason));
                }
            }
            tokio::time::sleep(BETWEEN_TWO_LOOKS).await;
        }
        Err(format!("the followers were refused for {WAIT:?}: {last}"))
    }

    /// Sends the followers of each seat of the worker. Gives the time from which all of them wait.
    async fn send_all_followers(&self) -> Result<u64, String> {
        for kind in SeatKind::ALL {
            let seats = self.crew.children(kind) * self.crew.seats();
            let count = BATCH.min(seats * FOLLOWERS_OF_A_SEAT);
            self.send_followers(kind, count).await?;
        }
        Ok(now())
    }

    /// Waits until a body of `case` started. Gives the first one, as its lines show it now.
    async fn first_body(&self, case: &Case) -> Result<Body, String> {
        let since = Instant::now();
        while since.elapsed() < WAIT {
            if let Some(first) = self.bodies_of_case(case).into_iter().next() {
                return Ok(first);
            }
            tokio::time::sleep(TICK).await;
        }
        Err(format!("no body started within {WAIT:?}"))
    }

    /// Waits until the first body of `case` is over: it wrote its last line, or its process is gone. Gives it with all
    /// its lines.
    async fn first_body_over(&self, case: &Case) -> Result<Body, String> {
        let pid = self.first_body(case).await?.pid;
        let is_over = || {
            !process_exists(pid)
                || self
                    .bodies_of_case(case)
                    .first()
                    .is_some_and(|first| first.end == BodyEnd::LastLine)
        };
        until("the first body is over", is_over).await?;
        self.first_body(case).await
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

    /// The ends of the attempts of the task run `run`, in their order.
    async fn attempts<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
    ) -> Result<Vec<RecordedEnd>, String> {
        match self.client.attempts(run).await {
            Ok(attempts) => attempts.iter().map(end_of_attempt).collect(),
            Err(refused) => Err(format!("the attempts: {refused:?}")),
        }
    }

    /// The ends of the attempts of the first step of `run` that made a task run.
    async fn step_attempts(
        &self,
        run: &DurableRunRef<Job, String, NoError>,
    ) -> Result<Vec<RecordedEnd>, String> {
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

    /// The ends of the wake-ups of `run`, in their order.
    async fn wake_ups(
        &self,
        run: &DurableRunRef<Job, String, NoError>,
    ) -> Result<Vec<RecordedEnd>, String> {
        match self.client.history(run, PageRequest::first(100)).await {
            Ok(page) => Ok(page
                .items
                .iter()
                .filter_map(|row| match &row.event {
                    WorkflowRunEvent::WakeUpEnded {
                        ended_how,
                        ended_at,
                        ..
                    } => Some(RecordedEnd::new(code_of_wake_up(*ended_how), *ended_at)),
                    _ => None,
                })
                .collect()),
            Err(refused) => Err(format!("the history: {refused:?}")),
        }
    }

    /// The recorded ends of the bodies of `case`: of the attempts of its task or step, or of the wake-ups of its
    /// durable run.
    async fn recorded_ends(&self, case: &Case, run: &Run) -> Result<Vec<RecordedEnd>, String> {
        match (run, case.body) {
            (Run::Task(run), _) => self.attempts(run).await,
            (Run::Durable(run), BodyOf::DurableBody | BodyOf::BlockingDurableBody) => {
                self.wake_ups(run).await
            }
            (Run::Durable(run), _) => self.step_attempts(run).await,
        }
    }

    /// Follows the run of `case` to its end, and gives what is not as the list says. The followers wait since
    /// `waiting_since`.
    async fn follow(&self, case: &Case, run: &Run, waiting_since: u64) -> Result<(), String> {
        if case.stop == Stop::OperatorCancel {
            let _first = self.first_body(case).await?;
            self.cancel(run).await?;
        }
        let end = self.end_of(run).await?;
        let ends = self.recorded_ends(case, run).await?;
        let first = self.first_body_over(case).await?;
        let child = self.wrong_child(case, &first).await;
        let seat = self.unasked_seat(case, &first, waiting_since).await;
        // Read last, so a line that came late counts.
        let bodies = self.bodies_of_case(case);
        let mut problems = wrong_ends(case, &end, &ends, bodies.len());
        problems.extend(wrong_lines(case, &bodies, &ends));
        problems.extend(child);
        problems.extend(seat);
        if case.body == BodyOf::DatabaseStep {
            problems.extend(self.wrong_marks().await);
        }
        self.result_of(&problems, &bodies)
    }

    /// The first body that started in the process of `first` after its last line.
    fn next_in_the_process_of(&self, first: &Body) -> Option<Body> {
        self.all_bodies()
            .into_iter()
            .find(|body| body.pid == first.pid && body.first > first.last)
    }

    /// What is wrong with the child process of `first`, the first body of `case`. Runs wait for each seat, so a child
    /// that stays gets the next one soon, and one that the worker replaces gets none.
    async fn wrong_child(&self, case: &Case, first: &Body) -> Option<String> {
        let pid = first.pid;
        match case.child {
            ChildAfter::Stays => {
                let taken_or_gone =
                    || self.next_in_the_process_of(first).is_some() || !process_exists(pid);
                if let Err(cause) = until("another run gets the seat", taken_or_gone).await {
                    return Some(cause);
                }
                match self.next_in_the_process_of(first) {
                    None => Some(format!("the child process {pid} is gone")),
                    Some(next) if next.first - first.last > micros(SEAT_IS_TAKEN) => {
                        let late = (next.first - first.last) / 1_000;
                        Some(format!("the next run got the seat only after {late} ms"))
                    }
                    Some(_next) => None,
                }
            }
            ChildAfter::Replaced => {
                if let Err(cause) = until("the child process ends", || !process_exists(pid)).await {
                    return Some(cause);
                }
                self.next_in_the_process_of(first).map(|next| {
                    format!(
                        "body {} of {} ran later in the child process {pid}",
                        next.number, next.case
                    )
                })
            }
        }
    }

    /// What is wrong when no run waited for the seat of `first`, the first body of `case`: then a seat that is free too
    /// early stays unseen. A follower waited when it was sent before the last line of the body and began after it.
    async fn unasked_seat(&self, case: &Case, first: &Body, waiting_since: u64) -> Option<String> {
        // The process of this body is gone at its last line, and its seat with it.
        if case.does == Does::EndsItsProcess {
            return None;
        }
        if waiting_since >= first.last {
            return Some("the followers came after the end of the body".to_owned());
        }
        let kind = SeatKind::of(case.body);
        let one_waited = || {
            self.followers(kind)
                .iter()
                .any(|follower| follower.first > first.last)
        };
        until("a follower that waited for the seat gets one", one_waited)
            .await
            .err()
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

    /// Stops the worker. Gives what is wrong with it: it has all its child processes before, it ends well, and none of
    /// them outlives it.
    async fn stop(&mut self) -> Vec<String> {
        let children: usize = SeatKind::ALL
            .iter()
            .map(|kind| self.crew.children(*kind))
            .sum();
        let mut problems = Vec::new();
        let has_them = || self.worker.child_pids().len() >= children;
        let complete = until(&format!("the worker has {children} children"), has_them).await;
        problems.extend(complete.err());
        let pids = self.worker.child_pids();
        let stopped = self.worker.stop().await;
        if !matches!(stopped, StopEnd::Exited(status) if status.success()) {
            problems.push(format!("the worker ended with {stopped:?}"));
        }
        let all_are_gone = || !pids.iter().any(|pid| process_exists(*pid));
        let gone = until("each child process ends with the worker", all_are_gone).await;
        problems.extend(gone.err());
        problems
    }

    /// The result of a case with `problems`. The text of a failed one shows its bodies and the last lines of the
    /// worker.
    fn result_of(&self, problems: &[String], bodies: &[Body]) -> Result<(), String> {
        if problems.is_empty() {
            return Ok(());
        }
        let mut text = problems.join("\n  ");
        for body in bodies {
            let _written = write!(
                text,
                "\n  body {} in process {}: {} ms from {}, {:?}, {:?}",
                body.number,
                body.pid,
                body.last.saturating_sub(body.first) / 1_000,
                body.first,
                body.stops,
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

/// What is wrong with the ends of a run of `case`: `end` is the end of the run, `ends` are the ends of its attempts or
/// wake-ups, and `bodies` is the count of its bodies. Pure.
fn wrong_ends(case: &Case, end: &str, ends: &[RecordedEnd], bodies: usize) -> Vec<String> {
    let mut problems = Vec::new();
    let codes: Vec<&str> = ends.iter().map(|one| one.code.as_str()).collect();
    let first = case.end.as_str();
    let as_the_list_says = match case.then {
        Then::Nothing => codes == [first] && bodies == 1,
        Then::Retry => codes == [first, "COMPLETED"] && bodies == 2,
        Then::NextWakeUp => codes.first() == Some(&first) && bodies >= 2,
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

/// What is wrong with the lines of `bodies`, the bodies of `case`. `ends` are their recorded ends. Pure.
fn wrong_lines(case: &Case, bodies: &[Body], ends: &[RecordedEnd]) -> Vec<String> {
    let mut problems = bodies_beside_each_other(bodies, 1);
    if let Some(first) = bodies.first() {
        problems.extend(wrong_row(case, first));
        problems.extend(ends.first().and_then(|end| late_lines(case, first, end)));
    }
    problems
}

/// What `first`, the first body of `case`, wrote after `end`, its recorded end. That end is written when the body
/// ended, or when its process is gone. Only the cancel of an operator ends a run at once. The test server runs on this
/// host, so both times come from one clock. Pure.
fn late_lines(case: &Case, first: &Body, end: &RecordedEnd) -> Option<String> {
    let is_late = case.stop != Stop::OperatorCancel && first.last > end.at;
    is_late.then(|| {
        let late = (first.last - end.at) / 1_000;
        format!(
            "the first body wrote lines until {late} ms after its recorded end {}",
            end.code
        )
    })
}

/// What `first`, the first body of `case`, did not do of what the case says. A body that ends early, or that another
/// stop ends, proves nothing about the rule. Pure.
fn wrong_row(case: &Case, first: &Body) -> Option<String> {
    let ended = first.end == BodyEnd::LastLine;
    let ended_soon_after = |at: &u64| ended && first.last.saturating_sub(*at) < micros(ENDS_SOON);
    let did_it = match case.does {
        Does::Returns | Does::Raises => ended && first.stops.is_empty(),
        Does::EndsItsProcess | Does::BlocksItsLoop => !ended && first.stops.is_empty(),
        Does::StopsAtTheRequest => {
            matches!(first.stops.as_slice(), [Stopped::Request(at)] if ended_soon_after(at))
        }
        Does::EndsAtTheCancel => {
            matches!(first.stops.as_slice(), [Stopped::Cancel(at)] if ended_soon_after(at))
        }
        Does::GoesOnForATime => went_on(case, first),
        Does::NeverEnds => !ended,
        // The client has no call that starts work of a run.
        Does::LeavesWork | Does::LeavesWorkThatEndsAtItsCancel => false,
    };
    (!did_it).then(|| {
        format!(
            "the case says {:?}; the first body wrote lines for {} ms, saw {:?} and ended {:?}",
            case.does,
            first.last.saturating_sub(first.first) / 1_000,
            first.stops,
            first.end
        )
    })
}

/// Whether `first`, the first body of `case`, went on after its last stop. One with no last line went on until its
/// process was gone. Pure.
fn went_on(case: &Case, first: &Body) -> bool {
    let stopped_at = match (first.stops.last(), case.body) {
        (Some(Stopped::Request(at) | Stopped::Cancel(at)), _) => *at,
        // Nothing tells the body of a database step that its timeout passed.
        (None, BodyOf::DatabaseStep) => first.first + micros(SHORT_TIMEOUT),
        (None, _) => return false,
    };
    match first.end {
        BodyEnd::LastLine => first.last.saturating_sub(stopped_at) >= micros(WENT_ON),
        BodyEnd::WithItsProcess => true,
    }
}

/// What is wrong with `bodies`, all bodies of a worker, in the order of their first lines: one started in a child with
/// no free seat, or no child ever used all its `seats`. Pure.
fn wrong_seats(bodies: &[Body], seats: usize) -> Vec<String> {
    let mut problems = bodies_beside_each_other(bodies, seats);
    let most = (0..bodies.len())
        .map(|at| neighbours(bodies, at).len() + 1)
        .max()
        .unwrap_or(0);
    if most < seats {
        problems.push(format!(
            "no child ran more than {most} bodies at once, and each shared one has {seats} seats"
        ));
    }
    problems
}

/// The result of a check that found `problems`. Pure.
fn verdict(problems: &[String]) -> Result<(), String> {
    match problems.is_empty() {
        true => Ok(()),
        false => Err(problems.join("\n  ")),
    }
}

/// Whether the first body of `case` must be the first one of its child: a child that ran something before and then ends
/// in a body gives another code. Pure.
fn needs_a_new_child(case: &Case) -> bool {
    case.does == Does::EndsItsProcess
}

type CaseResult = (String, Result<(), String>);

/// Runs `cases` beside each other on one worker with `crew`.
async fn on_one_worker(crew: Crew, cases: Vec<Case>) -> Vec<CaseResult> {
    let stage = Arc::new(Stage::start(crew).await);
    // No child ran anything before the first cases.
    let (first, others): (Vec<Case>, Vec<Case>) = cases.into_iter().partition(needs_a_new_child);
    let mut begun = stage.begin_each(first).await;
    let waiting_since = match stage.send_all_followers().await {
        Ok(since) => since,
        Err(cause) => return vec![(crew.name_of("runs_wait_for_each_seat"), Err(cause))],
    };
    begun.extend(stage.begin_each(others).await);
    let mut results: Vec<CaseResult> = Vec::new();
    let mut running: JoinSet<CaseResult> = JoinSet::new();
    for (case, run) in begun {
        let name = crew.name_of(&case.id);
        match run {
            Ok(run) => {
                let stage = Arc::clone(&stage);
                let _task = running.spawn(async move {
                    let followed = stage.follow(&case, &run, waiting_since).await;
                    (name, followed)
                });
            }
            Err(cause) => results.push((name, Err(cause))),
        }
    }
    while let Some(joined) = running.join_next().await {
        results.push(joined.expect("the check of a case ends"));
    }
    let mut stage = Arc::into_inner(stage).expect("the check of each case ended");
    results.push((
        crew.name_of("the_worker_keeps_its_children_and_ends_with_them"),
        verdict(&stage.stop().await),
    ));
    results.push((
        crew.name_of("no_body_starts_on_a_seat_beside_another_one"),
        verdict(&wrong_seats(&stage.all_bodies(), crew.seats())),
    ));
    results
}

/// Runs `case`, whose worker drains while the body runs. One more run waits for the seat, and the worker does not take
/// it.
async fn on_a_worker_that_drains(case: &Case) -> Result<(), String> {
    let mut stage = Stage::start(Crew::ForOneCase).await;
    let kind = SeatKind::of(case.body);
    let run = stage.begin(case).await?;
    let _first = stage.first_body(case).await?;
    stage.send_followers(kind, 1).await?;
    let mut problems = stage.stop().await;
    let end = stage.end_of(&run).await?;
    let ends = stage.recorded_ends(case, &run).await?;
    let bodies = stage.bodies_of_case(case);
    problems.extend(wrong_ends(case, &end, &ends, bodies.len()));
    problems.extend(wrong_lines(case, &bodies, &ends));
    // The child ends with its worker, so it stayed when it did not cut the body.
    if bodies.first().map(|body| body.end) != Some(BodyEnd::LastLine) {
        problems.push("the body was cut".to_owned());
    }
    if !stage.followers(kind).is_empty() {
        problems.push("the worker took another run while it drained".to_owned());
    }
    stage.result_of(&problems, &bodies)
}

/// The cases that run also in a child with two seats, one for each kind of shared child. The body goes on after its
/// stop, and the child serves on: a seat that is free too early gives the child a third body.
const BESIDE_A_NEIGHBOUR: [&str; 2] = [
    "inline_step_goes_on_after_its_timeout",
    "shared_thread_task_goes_on_after_the_cancel_of_an_operator",
];

/// The cases that the command line asks for on a worker with `crew`, of those that `belong` to it.
fn asked_for(checks: &Checks, crew: Crew, belong: impl Fn(&Case) -> bool) -> Vec<Case> {
    cases_of_rust()
        .into_iter()
        .filter(|case| belong(case) && checks.wants(&crew.name_of(&case.id)))
        .collect()
}

/// Runs each case that the command line asks for.
async fn live(checks: &mut Checks) {
    let draining = asked_for(checks, Crew::ForOneCase, |case| {
        case.stop == Stop::WorkerDrain
    });
    let others = asked_for(checks, Crew::ForAllCases, |case| {
        case.stop != Stop::WorkerDrain
    });
    let beside_a_neighbour = asked_for(checks, Crew::OfTwoSeats, |case| {
        BESIDE_A_NEIGHBOUR.contains(&case.id.as_str())
    });
    let drains = async {
        let mut results: Vec<CaseResult> = Vec::new();
        for case in draining {
            let result = on_a_worker_that_drains(&case).await;
            results.push((case.id, result));
        }
        results
    };
    let (drains, others, beside_a_neighbour) = tokio::join!(
        drains,
        when_any(Crew::ForAllCases, others),
        when_any(Crew::OfTwoSeats, beside_a_neighbour),
    );
    for (name, result) in drains.into_iter().chain(others).chain(beside_a_neighbour) {
        checks.report(&name, result);
    }
}

/// As [`on_one_worker`]. Starts no worker for no case.
async fn when_any(crew: Crew, cases: Vec<Case>) -> Vec<CaseResult> {
    match cases.is_empty() {
        true => Vec::new(),
        false => on_one_worker(crew, cases).await,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The checks with no worker
// ---------------------------------------------------------------------------------------------------------------------

/// The bodies that wrote the lines `text`.
fn bodies_in(text: &str) -> Vec<Body> {
    let lines: Vec<Line> = text
        .lines()
        .map(|line| line_of(line.trim()).unwrap_or_else(|| panic!("not a line: {line}")))
        .collect();
    bodies_of(&lines)
}

/// Fails unless the lines `text` show `count` bodies that started beside another one, in children with one seat.
fn has_problems(text: &str, count: usize) -> Result<(), String> {
    has(&bodies_beside_each_other(&bodies_in(text), 1), count)
}

/// Fails unless `problems` has `count` texts.
fn has(problems: &[String], count: usize) -> Result<(), String> {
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

fn a_second_first_line_begins_a_second_body() -> Result<(), String> {
    has_problems(
        "a r 1 10 1000 START
         a r 1 10 1500 START
         a r 1 10 2000 RUNS
         a r 1 10 2500 END",
        1,
    )
}

fn a_third_body_in_a_child_with_two_seats_is_a_problem() -> Result<(), String> {
    let two = "a r 1 10 1000 START
               b s 1 10 1500 START
               a r 1 10 3000 END
               b s 1 10 3500 END";
    has(&wrong_seats(&bodies_in(two), 2), 0)?;
    let three = "a r 1 10 1000 START
                 b s 1 10 1500 START
                 c t 1 10 2000 START
                 a r 1 10 3000 END
                 b s 1 10 3500 END
                 c t 1 10 4000 END";
    // It started beside two bodies.
    has(&wrong_seats(&bodies_in(three), 2), 2)
}

fn a_child_whose_seats_were_never_all_used_is_a_problem() -> Result<(), String> {
    let one = "a r 1 10 1000 START
               a r 1 10 3000 END";
    has(&wrong_seats(&bodies_in(one), 2), 1)
}

/// The case `id` of the list.
fn case_of(id: &str) -> Case {
    cases_of_rust()
        .into_iter()
        .find(|case| case.id == id)
        .unwrap_or_else(|| panic!("the list has no case {id} for this client"))
}

/// One body with the lines `text`, each one a time in milliseconds and an event: `0 START, 1000 REQUEST, 1050 END`.
fn body_with(text: &str) -> Body {
    let lines: Vec<String> = text
        .split(", ")
        .map(|line| {
            let (at, event) = line.split_once(' ').expect("a time and an event");
            format!("a r 1 10 {at}000 {event}")
        })
        .collect();
    let mut bodies = bodies_in(&lines.join("\n"));
    bodies.pop().expect("the lines of a body")
}

fn a_body_that_does_not_do_what_its_case_says_is_a_problem() -> Result<(), String> {
    let of = |id: &str, text: &str| -> Vec<String> {
        wrong_row(&case_of(id), &body_with(text))
            .into_iter()
            .collect()
    };
    let returns = "shared_async_task_returns";
    has(&of(returns, "0 START, 50 END"), 0)?;
    has(&of(returns, "0 START, 4000 CANCEL, 4050 END"), 1)?;
    let ends_its_process = "isolated_task_ends_its_process";
    has(&of(ends_its_process, "0 START"), 0)?;
    has(&of(ends_its_process, "0 START, 50 END"), 1)?;
    let stops_at_the_request = "inline_step_stops_at_the_request_of_its_timeout";
    has(
        &of(stops_at_the_request, "0 START, 1000 REQUEST, 1050 END"),
        0,
    )?;
    has(
        &of(stops_at_the_request, "0 START, 4000 CANCEL, 4050 END"),
        1,
    )?;
    let ends_at_the_cancel = "durable_body_ends_at_a_suspend";
    has(&of(ends_at_the_cancel, "0 START, 10 CANCEL, 11 END"), 0)?;
    has(&of(ends_at_the_cancel, "0 START, 10 END"), 1)?;
    let goes_on = "shared_async_task_goes_on_after_its_timeout";
    has(&of(goes_on, "0 START, 4000 CANCEL, 7000 END"), 0)?;
    has(&of(goes_on, "0 START, 4000 CANCEL, 4100 END"), 1)?;
    has(&of(goes_on, "0 START, 7000 END"), 1)?;
    // Its process was gone before it ended.
    has(&of(goes_on, "0 START, 4000 CANCEL, 4300 RUNS"), 0)?;
    // Nothing tells a database step that its timeout of 1 s passed.
    let database_step = "database_step_goes_on_after_its_timeout";
    has(&of(database_step, "0 START, 4000 END"), 0)?;
    has(&of(database_step, "0 START, 1000 END"), 1)?;
    let never_ends = "shared_async_task_never_ends_after_its_timeout";
    has(&of(never_ends, "0 START, 4000 CANCEL, 4300 RUNS"), 0)?;
    has(&of(never_ends, "0 START, 4000 CANCEL, 7000 END"), 1)
}

fn a_line_after_the_recorded_end_is_a_problem() -> Result<(), String> {
    let ends_at = |id: &str, at: u64| -> Vec<String> {
        let end = RecordedEnd {
            code: "COMPLETED".to_owned(),
            at,
        };
        late_lines(&case_of(id), &body_with("0 START, 50 END"), &end)
            .into_iter()
            .collect()
    };
    has(&ends_at("shared_async_task_returns", 50_000), 0)?;
    has(&ends_at("shared_async_task_returns", 49_999), 1)?;
    // The cancel of an operator ends the run at once, and the body later.
    let cancelled = "shared_async_task_stops_at_the_request_of_an_operator";
    has(&ends_at(cancelled, 10_000), 0)
}

fn every_case_of_the_list_that_rust_has_has_a_program() -> Result<(), String> {
    let cases = cases_of_rust();
    let missing: Vec<String> = cases
        .iter()
        .filter_map(|case| program_of(case).err())
        .collect();
    match cases.is_empty() {
        true => Err("the list has no case for this client".to_owned()),
        false => verdict(&missing),
    }
}

fn a_case_beside_a_neighbour_goes_on_in_a_child_that_stays() -> Result<(), String> {
    let others: Vec<String> = BESIDE_A_NEIGHBOUR
        .into_iter()
        .map(case_of)
        .filter(|case| {
            case.does != Does::GoesOnForATime
                || case.child != ChildAfter::Stays
                || case.alone.is_some()
        })
        .map(|case| case.id)
        .collect();
    verdict(&others)
}

fn the_client_accepts_the_definitions_and_the_settings() -> Result<(), String> {
    for crew in [Crew::ForAllCases, Crew::ForOneCase, Crew::OfTwoSeats] {
        let no_server = "postgres://postgres@127.0.0.1:1/none".to_owned();
        if let Err(invalid) = Client::create(definitions(), worker_config(no_server, crew)) {
            return Err(format!("{crew:?}: {:?}", invalid.problems));
        }
    }
    Ok(())
}

fn main() {
    if let Ok(url) = std::env::var(URL_VARIABLE) {
        return runtime().block_on(serve(url));
    }
    let with_no_worker: [(&str, fn() -> Result<(), String>); 13] = [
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
            "a_second_first_line_begins_a_second_body",
            a_second_first_line_begins_a_second_body,
        ),
        (
            "a_third_body_in_a_child_with_two_seats_is_a_problem",
            a_third_body_in_a_child_with_two_seats_is_a_problem,
        ),
        (
            "a_child_whose_seats_were_never_all_used_is_a_problem",
            a_child_whose_seats_were_never_all_used_is_a_problem,
        ),
        (
            "a_body_that_does_not_do_what_its_case_says_is_a_problem",
            a_body_that_does_not_do_what_its_case_says_is_a_problem,
        ),
        (
            "a_line_after_the_recorded_end_is_a_problem",
            a_line_after_the_recorded_end_is_a_problem,
        ),
        (
            "every_case_of_the_list_that_rust_has_has_a_program",
            every_case_of_the_list_that_rust_has_has_a_program,
        ),
        (
            "a_case_beside_a_neighbour_goes_on_in_a_child_that_stays",
            a_case_beside_a_neighbour_goes_on_in_a_child_that_stays,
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
