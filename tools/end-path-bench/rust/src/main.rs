//! The Rust app of the end-path lab bench (`tools/end-path-bench`).
//!
//! One worker of this binary runs one cell of the bench: one execution class
//! (`BENCH_MODE`: `async`, `thread` or `isolated`) and one set of returned
//! values (`BENCH_VALUES`). The child start hook builds `count` values of each
//! kind into a pool; a big task body takes its value out of the pool by its
//! slot, so it returns in O(1) with no copy. The child writes what it
//! measures to `$BENCH_OUT/child-<pid>.jsonl` (the line kinds of the Python
//! app: `ready`, `win`, `return`, `short`). The 10 ms ticker is a task on the
//! runtime of the child; its gap is the time between two ticks. The Rust end
//! path has no slices, so `slice_ms` is always 0.
//!
//! - `bench send <plan.json>` sends the tasks of a plan and writes their ids
//!   to `$BENCH_OUT/sent.json`.
//! - `bench worker --profile <mode>` runs the worker (JSON logs).
//! - `bench install` installs the schema of an empty database.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, TimeZone, Utc};
use perennial::blocking::Attempt as BlockingAttempt;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, ChildProcessStart, ChildStartFailure,
    Client, Config, Database, Definitions, Execution, FeedEvent, IsolatedProcesses, LogFormat,
    NoError, PerennialError, RunEndKind, SendOutcome, SharedAsyncProcesses, SharedProcessSpec,
    SharedThreadProcesses, StopRequestAnswer, Task, TaskCall, TaskRunEvent, TaskRunId, TaskSpec,
    Telemetry, Value, Worker,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};

const SEATS: u32 = 16;
const TICK: Duration = Duration::from_millis(10);
const WINDOW: Duration = Duration::from_millis(100);
const ISOLATED_SLEEP: Duration = Duration::from_millis(1_700);
const SHORT_SLEEP: Duration = Duration::from_secs(5);
const THREAD_SHORT_SLEEP: Duration = Duration::from_millis(1_100);
const KEEPER_POLL: Duration = Duration::from_millis(50);
const CLOCK_TICKS_PER_SECOND: f64 = 100.0;
const WORKER_NAME: &str = "end-path-bench";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    id: i64,
    name: String,
    score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RowAt {
    id: i64,
    name: String,
    at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Wrapper {
    at: DateTime<Utc>,
    rows: Vec<Row>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Tagged {
    Rows { rows: Vec<Row> },
    Empty {},
}

/// A derived struct of records: a type with the read-back.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Page {
    rows: Vec<Row>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BigInput {
    return_at: f64,
    slot: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeqInput {
    seq: i64,
}

#[derive(Debug, Deserialize)]
struct ValueSpec {
    kind: String,
    size: usize,
    count: usize,
}

#[derive(Debug, Deserialize)]
struct PlanItem {
    at: f64,
    task: String,
    args: HashMap<String, f64>,
    role: String,
}

type Pool<T> = Mutex<Vec<Option<T>>>;

#[derive(Default)]
struct Pools {
    str: Pool<String>,
    wide: Pool<String>,
    incomp: Pool<String>,
    rows: Pool<Vec<Row>>,
    rows_at: Pool<Vec<RowAt>>,
    wrapper: Pool<Wrapper>,
    tagged: Pool<Tagged>,
    ints: Pool<Vec<i64>>,
    page: Pool<Page>,
}

static POOLS: OnceLock<Pools> = OnceLock::new();
static PROBES: AtomicBool = AtomicBool::new(false);
static GAP_US: AtomicU64 = AtomicU64::new(0);
static RETURNED: AtomicBool = AtomicBool::new(false);

fn out_dir() -> String {
    std::env::var("BENCH_OUT").unwrap_or_else(|_| "/out".to_owned())
}

fn mode() -> String {
    std::env::var("BENCH_MODE").unwrap_or_else(|_| "async".to_owned())
}

fn now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

fn append(file: &str, line: &JsonValue) {
    let path = format!("{}/{file}", out_dir());
    let mut out = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap_or_else(|error| panic!("open {path}: {error}"));
    writeln!(out, "{line}").unwrap_or_else(|error| panic!("write {path}: {error}"));
}

fn write_child(line: &JsonValue) {
    append(&format!("child-{}.jsonl", std::process::id()), line);
}

fn memory_kb() -> (u64, u64) {
    let status = fs::read_to_string("/proc/self/status").expect("/proc/self/status");
    let field = |name: &str| {
        status
            .lines()
            .find(|line| line.starts_with(name))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|kb| kb.parse::<u64>().ok())
            .unwrap_or(0)
    };
    (field("VmRSS:"), field("VmHWM:"))
}

fn cpu_s() -> f64 {
    let stat = fs::read_to_string("/proc/self/stat").expect("/proc/self/stat");
    let after = stat.rsplit_once(')').map_or("", |(_, rest)| rest);
    let fields: Vec<&str> = after.split_whitespace().collect();
    let ticks = |index: usize| {
        fields
            .get(index)
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    (ticks(11) + ticks(12)) / CLOCK_TICKS_PER_SECOND
}

fn at_of(index: usize) -> DateTime<Utc> {
    let base = Utc
        .with_ymd_and_hms(2026, 12, 3, 12, 0, 0)
        .single()
        .expect("a valid time");
    base + chrono::Duration::seconds(i64::try_from(index).expect("a small index"))
}

fn rows_of(size: usize) -> Vec<Row> {
    (0..size)
        .map(|i| Row {
            id: i64::try_from(i).expect("a small id"),
            name: format!("n{i}"),
            score: i as f64 * 0.5,
        })
        .collect()
}

fn fill<T>(pool: &Pool<T>, count: usize, build: impl Fn() -> T) {
    let mut values = pool.lock().expect("pool lock");
    values.clear();
    values.extend((0..count).map(|_| Some(build())));
}

/// Deterministic incompressible ASCII text of `body_bytes` bytes (base64url alphabet, no JSON escapes).
fn incomp_text(body_bytes: usize) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state: u64 = 0x5EED_CAFE_1234_5678;
    let mut bytes = Vec::with_capacity(body_bytes);
    while bytes.len() < body_bytes {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        for shift in 0..8 {
            if bytes.len() == body_bytes {
                break;
            }
            bytes.push(ALPHABET[((z >> (shift * 8)) & 63) as usize]);
        }
    }
    String::from_utf8(bytes).expect("ASCII bytes")
}

/// The pools of `specs`, and the RSS in KiB that each kind added.
fn build_pools(specs: &[ValueSpec]) -> (Pools, serde_json::Map<String, JsonValue>) {
    let pools = Pools::default();
    let mut v_kb_by_kind = serde_json::Map::new();
    for spec in specs {
        let size = spec.size;
        let (kind_before, _) = memory_kb();
        match spec.kind.as_str() {
            "str" => fill(&pools.str, spec.count, || "x".repeat(size - 2)),
            "wide" => fill(&pools.wide, spec.count, || {
                let mut text = "x".repeat(size.saturating_sub(6));
                text.push('\u{1F680}');
                text
            }),
            "incomp" => fill(&pools.incomp, spec.count, || {
                incomp_text(size.saturating_sub(2))
            }),
            "rows" => fill(&pools.rows, spec.count, || rows_of(size)),
            "rows_at" => fill(&pools.rows_at, spec.count, || {
                (0..size)
                    .map(|i| RowAt {
                        id: i64::try_from(i).expect("a small id"),
                        name: format!("n{i}"),
                        at: at_of(i),
                    })
                    .collect()
            }),
            "wrapper" => fill(&pools.wrapper, spec.count, || Wrapper {
                at: at_of(0),
                rows: rows_of(size),
            }),
            "tagged" => fill(&pools.tagged, spec.count, || Tagged::Rows {
                rows: rows_of(size),
            }),
            "ints" => fill(&pools.ints, spec.count, || {
                (0..size)
                    .map(|i| i64::try_from(i % 1000).expect("small"))
                    .collect()
            }),
            "page" => fill(&pools.page, spec.count, || Page {
                rows: rows_of(size),
            }),
            other => panic!("unknown value kind {other}"),
        }
        let added = memory_kb().0.saturating_sub(kind_before);
        v_kb_by_kind.insert(spec.kind.clone(), json!(added));
    }
    (pools, v_kb_by_kind)
}

fn take<T>(pool: fn(&Pools) -> &Pool<T>, slot: u32) -> T {
    let pools = POOLS.get().expect("the start hook built the pools");
    let mut values = pool(pools).lock().expect("pool lock");
    values
        .get_mut(usize::try_from(slot).expect("a small slot"))
        .and_then(Option::take)
        .unwrap_or_else(|| {
            panic!("no value in slot {slot}: the plan asks for more values than BENCH_VALUES built")
        })
}

fn first_child_of_container() -> bool {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(format!("{}/values-built", out_dir()))
        .is_ok()
}

fn note_return(run: &TaskRunId, kind: &str) {
    let first = !RETURNED.swap(true, Ordering::SeqCst);
    if first {
        fs::write("/proc/self/clear_refs", "5").expect("reset the peak RSS");
    }
    write_child(&json!({
        "ev": "return", "t": now_s(), "task_id": run.to_string(), "kind": kind,
        "rss_kb": memory_kb().0, "cpu_s": cpu_s(), "first": first,
    }));
}

fn note_short(run: &TaskRunId) {
    write_child(&json!({"ev": "short", "t": now_s(), "task_id": run.to_string()}));
}

fn until(return_at: f64) -> Duration {
    Duration::from_secs_f64((return_at - now_s()).max(0.0))
}

async fn ticker() {
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    let mut last = Instant::now();
    loop {
        interval.tick().await;
        let now = Instant::now();
        let gap = u64::try_from(now.duration_since(last).as_micros()).unwrap_or(u64::MAX);
        GAP_US.fetch_max(gap, Ordering::Relaxed);
        last = now;
    }
}

fn window_writer() {
    loop {
        std::thread::sleep(WINDOW);
        let gap_us = GAP_US.swap(0, Ordering::Relaxed);
        let (rss, hwm) = memory_kb();
        write_child(&json!({
            "ev": "win", "t": now_s(), "gap_ms": gap_us as f64 / 1000.0, "slice_ms": 0.0,
            "slices": 0, "rss_kb": rss, "hwm_kb": hwm, "cpu_s": cpu_s(),
        }));
    }
}

/// Starts the 10 ms ticker on the child runtime and the window writer once,
/// at the first task body that the child runs.
fn ensure_probes() {
    if !PROBES.swap(true, Ordering::SeqCst) {
        tokio::spawn(ticker());
        std::thread::Builder::new()
            .name("bench-window".to_owned())
            .spawn(window_writer)
            .expect("start the window thread");
    }
}

fn start_child() -> Result<(), ChildStartFailure> {
    let (rss_before, _) = memory_kb();
    let started = Instant::now();
    let specs: Vec<ValueSpec> =
        serde_json::from_str(&std::env::var("BENCH_VALUES").unwrap_or_else(|_| "[]".to_owned()))
            .expect("BENCH_VALUES is a JSON list of value specs");
    let (pools, v_kb_by_kind) = if first_child_of_container() {
        build_pools(&specs)
    } else {
        (Pools::default(), serde_json::Map::new())
    };
    assert!(
        POOLS.set(pools).is_ok(),
        "the start hook runs once per child"
    );
    let (rss_after, _) = memory_kb();
    write_child(&json!({
        "ev": "ready", "t": now_s(), "pid": std::process::id(), "mode": mode(),
        "build_s": started.elapsed().as_secs_f64(), "v_kb": rss_after.saturating_sub(rss_before),
        "v_kb_by_kind": v_kb_by_kind,
    }));
    Ok(())
}

macro_rules! big_task_struct {
    ($async_struct:ident, $thread_struct:ident, $isolated_struct:ident, $kind:literal, $ty:ty, $pool:ident) => {
        pub struct $async_struct;

        #[perennial::task]
        impl Task for $async_struct {
            const NAME: &'static str = concat!("big_", $kind, "_async");
            type Input = BigInput;
            type Output = $ty;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            }

            async fn run(attempt: Attempt, input: BigInput) -> Result<$ty, AttemptStop<NoError>> {
                ensure_probes();
                tokio::time::sleep(until(input.return_at)).await;
                let value = take(|pools| &pools.$pool, input.slot);
                note_return(attempt.run_id(), $kind);
                Ok(value)
            }
        }

        pub struct $thread_struct;

        #[perennial::task]
        impl BlockingTask for $thread_struct {
            const NAME: &'static str = concat!("big_", $kind, "_thread");
            type Input = BigInput;
            type Output = $ty;
            type Error = NoError;

            fn spec() -> BlockingTaskSpec<Self> {
                BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(60))
            }

            fn run(attempt: BlockingAttempt, input: BigInput) -> Result<$ty, AttemptStop<NoError>> {
                ensure_probes();
                std::thread::sleep(until(input.return_at));
                let value = take(|pools| &pools.$pool, input.slot);
                note_return(attempt.run_id(), $kind);
                Ok(value)
            }
        }

        pub struct $isolated_struct;

        #[perennial::task]
        impl BlockingTask for $isolated_struct {
            const NAME: &'static str = concat!("big_", $kind, "_isolated");
            type Input = BigInput;
            type Output = $ty;
            type Error = NoError;

            fn spec() -> BlockingTaskSpec<Self> {
                BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(2))
            }

            fn run(attempt: BlockingAttempt, input: BigInput) -> Result<$ty, AttemptStop<NoError>> {
                ensure_probes();
                let _ = input.return_at;
                std::thread::sleep(ISOLATED_SLEEP);
                let value = take(|pools| &pools.$pool, input.slot);
                note_return(attempt.run_id(), $kind);
                Ok(value)
            }
        }
    };
}

big_task_struct!(
    BigStrAsync,
    BigStrThread,
    BigStrIsolated,
    "str",
    String,
    str
);
big_task_struct!(
    BigWideAsync,
    BigWideThread,
    BigWideIsolated,
    "wide",
    String,
    wide
);
big_task_struct!(
    BigIncompAsync,
    BigIncompThread,
    BigIncompIsolated,
    "incomp",
    String,
    incomp
);
big_task_struct!(
    BigRowsAsync,
    BigRowsThread,
    BigRowsIsolated,
    "rows",
    Vec<Row>,
    rows
);
big_task_struct!(
    BigRowsAtAsync,
    BigRowsAtThread,
    BigRowsAtIsolated,
    "rows_at",
    Vec<RowAt>,
    rows_at
);
big_task_struct!(
    BigWrapperAsync,
    BigWrapperThread,
    BigWrapperIsolated,
    "wrapper",
    Wrapper,
    wrapper
);
big_task_struct!(
    BigTaggedAsync,
    BigTaggedThread,
    BigTaggedIsolated,
    "tagged",
    Tagged,
    tagged
);
big_task_struct!(
    BigIntsAsync,
    BigIntsThread,
    BigIntsIsolated,
    "ints",
    Vec<i64>,
    ints
);
big_task_struct!(
    BigPageAsync,
    BigPageThread,
    BigPageIsolated,
    "page",
    Page,
    page
);

/// The input arm: a large text input; returns its length.
pub struct InStrAsync;

#[perennial::task]
impl Task for InStrAsync {
    const NAME: &'static str = "in_str_async";
    type Input = String;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
    }

    async fn run(attempt: Attempt, text: String) -> Result<i64, AttemptStop<NoError>> {
        ensure_probes();
        note_return(attempt.run_id(), "in_str");
        Ok(i64::try_from(text.len()).expect("a length fits an i64"))
    }
}

pub struct InStrThread;

#[perennial::task]
impl BlockingTask for InStrThread {
    const NAME: &'static str = "in_str_thread";
    type Input = String;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(60))
    }

    fn run(attempt: BlockingAttempt, text: String) -> Result<i64, AttemptStop<NoError>> {
        ensure_probes();
        note_return(attempt.run_id(), "in_str");
        Ok(i64::try_from(text.len()).expect("a length fits an i64"))
    }
}

pub struct InStrIsolated;

#[perennial::task]
impl BlockingTask for InStrIsolated {
    const NAME: &'static str = "in_str_isolated";
    type Input = String;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    fn run(attempt: BlockingAttempt, text: String) -> Result<i64, AttemptStop<NoError>> {
        ensure_probes();
        note_return(attempt.run_id(), "in_str");
        Ok(i64::try_from(text.len()).expect("a length fits an i64"))
    }
}

/// Sleeps past its deadline. The deadline fires the cancel signal, and the
/// body ends at once (a body that runs past the cancel grace needs a second
/// cancel, which closes the child).
pub struct ShortAsync;

#[perennial::task]
impl Task for ShortAsync {
    const NAME: &'static str = "short_async";
    type Input = SeqInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(1))
    }

    async fn run(attempt: Attempt, input: SeqInput) -> Result<i64, AttemptStop<NoError>> {
        ensure_probes();
        note_short(attempt.run_id());
        let started = Instant::now();
        while started.elapsed() < SHORT_SLEEP {
            match attempt.stop_request() {
                StopRequestAnswer::StopRequested(requested) => return Err(requested.into()),
                StopRequestAnswer::NoStopRequest => {}
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(input.seq)
    }
}

pub struct ShortThread;

#[perennial::task]
impl BlockingTask for ShortThread {
    const NAME: &'static str = "short_thread";
    type Input = SeqInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(1))
    }

    fn run(attempt: BlockingAttempt, input: SeqInput) -> Result<i64, AttemptStop<NoError>> {
        ensure_probes();
        note_short(attempt.run_id());
        std::thread::sleep(THREAD_SHORT_SLEEP);
        Ok(input.seq)
    }
}

/// Holds a run with time left in a shared thread child until the driver
/// writes `keeper-release`: a closed thread child whose runs are all past
/// their deadline is killed, and the keeper keeps that kill out of the cell.
pub struct KeeperThread;

#[perennial::task]
impl BlockingTask for KeeperThread {
    const NAME: &'static str = "keeper_thread";
    type Input = SeqInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(600))
    }

    fn run(_attempt: BlockingAttempt, input: SeqInput) -> Result<i64, AttemptStop<NoError>> {
        ensure_probes();
        let release = format!("{}/keeper-release", out_dir());
        while !std::path::Path::new(&release).exists() {
            std::thread::sleep(KEEPER_POLL);
        }
        Ok(input.seq)
    }
}

fn definitions() -> Definitions {
    let definitions = Definitions::new();
    match mode().as_str() {
        "thread" => definitions
            .blocking_task::<BigStrThread>()
            .blocking_task::<BigWideThread>()
            .blocking_task::<BigIncompThread>()
            .blocking_task::<BigRowsThread>()
            .blocking_task::<BigRowsAtThread>()
            .blocking_task::<BigWrapperThread>()
            .blocking_task::<BigTaggedThread>()
            .blocking_task::<BigIntsThread>()
            .blocking_task::<BigPageThread>()
            .blocking_task::<InStrThread>()
            .blocking_task::<ShortThread>()
            .blocking_task::<KeeperThread>(),
        "isolated" => definitions
            .blocking_task::<BigStrIsolated>()
            .blocking_task::<BigWideIsolated>()
            .blocking_task::<BigIncompIsolated>()
            .blocking_task::<BigRowsIsolated>()
            .blocking_task::<BigRowsAtIsolated>()
            .blocking_task::<BigWrapperIsolated>()
            .blocking_task::<BigTaggedIsolated>()
            .blocking_task::<BigIntsIsolated>()
            .blocking_task::<BigPageIsolated>()
            .blocking_task::<InStrIsolated>(),
        _ => definitions
            .task::<BigStrAsync>()
            .task::<BigWideAsync>()
            .task::<BigIncompAsync>()
            .task::<BigRowsAsync>()
            .task::<BigRowsAtAsync>()
            .task::<BigWrapperAsync>()
            .task::<BigTaggedAsync>()
            .task::<BigIntsAsync>()
            .task::<BigPageAsync>()
            .task::<InStrAsync>()
            .task::<ShortAsync>(),
    }
}

fn worker_settings() -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS,
        max_drain_time: Duration::from_secs(30),
    };
    let worker = Worker::new(WORKER_NAME);
    let worker = match mode().as_str() {
        "thread" => worker.shared_thread(SharedThreadProcesses::new(spec)),
        "isolated" => worker.isolated(IsolatedProcesses::new(1)),
        _ => worker.shared_async(SharedAsyncProcesses::new(spec)),
    };
    worker.child_process_start(ChildProcessStart::new(start_child, Duration::from_secs(10)))
}

fn build_app() -> Result<Client, String> {
    let url = std::env::var("BENCH_DB_URL")
        .unwrap_or_else(|_| "postgresql://postgres@end-path-bench-pg:5432/bench_rs".to_owned());
    let config = Config::new(Database::new(url))
        .worker(worker_settings())
        .telemetry(Telemetry::new().logs(LogFormat::Json));
    Client::create(definitions(), config).map_err(|error| error.to_string())
}

fn install_notice_handler(app: &Client) {
    app.ops().on_notice(|event: &FeedEvent| match event {
        FeedEvent::TaskRun(TaskRunEvent::Ended {
            run_id: run,
            end,
            cause,
        }) => {
            let decided = matches!(end, RunEndKind::DeadlinePassed | RunEndKind::Cancelled);
            let end_text = match decided {
                true => "DecidedByWorker".to_owned(),
                false => format!("{end:?} {cause:?}"),
            };
            append(
                "events.jsonl",
                &json!({
                    "ev": "ended", "task_id": run.to_string(), "at": now_s(),
                    "end": end_text,
                }),
            );
        }
        FeedEvent::ChildProcessIncident {
            execution,
            exit_kind,
            exit_value,
            ..
        } => {
            append(
                "events.jsonl",
                &json!({
                    "ev": "replaced", "at": now_s(),
                    "reason": format!("{execution:?} {exit_kind:?} {exit_value:?}"),
                }),
            );
        }
        _ => {}
    });
}

fn arg(item: &PlanItem, name: &str) -> f64 {
    item.args.get(name).copied().unwrap_or(0.0)
}

/// The text input of an `in_str_*` item: `size` bytes of JSON text.
fn input_text(item: &PlanItem) -> String {
    "x".repeat(arg(item, "size") as usize - 2)
}

async fn send_call<In: Value, T: Value, E: PerennialError>(
    app: &Client,
    call: TaskCall<In, T, E>,
) -> Result<String, String> {
    match app.send(call).await {
        SendOutcome::Sent(sent) => Ok(sent.run.id().to_string()),
        SendOutcome::NotSent(reason) => Err(format!("not sent: {reason:?}")),
        SendOutcome::MaybeSent(maybe) => Err(format!("maybe sent: {maybe:?}")),
    }
}

async fn send_one(app: &Client, item: &PlanItem) -> Result<String, String> {
    let return_at = arg(item, "return_at");
    let slot = arg(item, "slot") as u32;
    let seq = arg(item, "seq") as i64;
    let big = BigInput { return_at, slot };
    let short = SeqInput { seq };
    match item.task.as_str() {
        "big_str_async" => send_call(app, BigStrAsync::call(big)).await,
        "big_str_thread" => send_call(app, BigStrThread::call(big)).await,
        "big_str_isolated" => send_call(app, BigStrIsolated::call(big)).await,
        "big_wide_async" => send_call(app, BigWideAsync::call(big)).await,
        "big_wide_thread" => send_call(app, BigWideThread::call(big)).await,
        "big_wide_isolated" => send_call(app, BigWideIsolated::call(big)).await,
        "big_incomp_async" => send_call(app, BigIncompAsync::call(big)).await,
        "big_incomp_thread" => send_call(app, BigIncompThread::call(big)).await,
        "big_incomp_isolated" => send_call(app, BigIncompIsolated::call(big)).await,
        "big_rows_async" => send_call(app, BigRowsAsync::call(big)).await,
        "big_rows_thread" => send_call(app, BigRowsThread::call(big)).await,
        "big_rows_isolated" => send_call(app, BigRowsIsolated::call(big)).await,
        "big_rows_at_async" => send_call(app, BigRowsAtAsync::call(big)).await,
        "big_rows_at_thread" => send_call(app, BigRowsAtThread::call(big)).await,
        "big_rows_at_isolated" => send_call(app, BigRowsAtIsolated::call(big)).await,
        "big_wrapper_async" => send_call(app, BigWrapperAsync::call(big)).await,
        "big_wrapper_thread" => send_call(app, BigWrapperThread::call(big)).await,
        "big_wrapper_isolated" => send_call(app, BigWrapperIsolated::call(big)).await,
        "big_tagged_async" => send_call(app, BigTaggedAsync::call(big)).await,
        "big_tagged_thread" => send_call(app, BigTaggedThread::call(big)).await,
        "big_tagged_isolated" => send_call(app, BigTaggedIsolated::call(big)).await,
        "big_ints_async" => send_call(app, BigIntsAsync::call(big)).await,
        "big_ints_thread" => send_call(app, BigIntsThread::call(big)).await,
        "big_ints_isolated" => send_call(app, BigIntsIsolated::call(big)).await,
        "big_page_async" => send_call(app, BigPageAsync::call(big)).await,
        "big_page_thread" => send_call(app, BigPageThread::call(big)).await,
        "big_page_isolated" => send_call(app, BigPageIsolated::call(big)).await,
        "short_async" => send_call(app, ShortAsync::call(short)).await,
        "short_thread" => send_call(app, ShortThread::call(short)).await,
        "keeper_thread" => send_call(app, KeeperThread::call(short)).await,
        "in_str_async" => send_call(app, InStrAsync::call(input_text(item))).await,
        "in_str_thread" => send_call(app, InStrThread::call(input_text(item))).await,
        "in_str_isolated" => send_call(app, InStrIsolated::call(input_text(item))).await,
        other => Err(format!("unknown task {other}")),
    }
}

async fn send_plan(app: &Client, plan_path: &str) -> Result<(), String> {
    let text = fs::read_to_string(plan_path).map_err(|e| format!("read {plan_path}: {e}"))?;
    let plan: Vec<PlanItem> =
        serde_json::from_str(&text).map_err(|e| format!("parse {plan_path}: {e}"))?;
    let mut sent = Vec::new();
    for item in &plan {
        tokio::time::sleep(until(item.at)).await;
        let task_id = send_one(app, item)
            .await
            .map_err(|e| format!("send {}: {e}", item.task))?;
        sent.push(
            json!({"task_id": task_id, "role": item.role, "task": item.task, "sent_at": now_s()}),
        );
    }
    fs::write(
        format!("{}/sent.json", out_dir()),
        JsonValue::Array(sent).to_string(),
    )
    .map_err(|e| format!("write sent.json: {e}"))
}

/// Installs the schema of an empty database: spawns a worker process with a
/// temporary `BENCH_OUT` so it installs the migration chain on serve, waits
/// for registration, then drains it cleanly.
async fn install_schema() -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
    let install_out =
        std::env::temp_dir().join(format!("perennial-bench-install-{}", std::process::id()));
    fs::create_dir_all(&install_out).map_err(|e| format!("create temp dir: {e}"))?;
    let mut child = std::process::Command::new(exe)
        .args(["worker", "--profile", &mode()])
        .env("BENCH_OUT", &install_out)
        .env("BENCH_VALUES", "[]")
        .spawn()
        .map_err(|e| format!("spawn install worker: {e}"))?;

    let driver = build_app()?;
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut worker_id = None;
    while Instant::now() <= deadline {
        if let Ok(Some(status)) = child.try_wait() {
            driver.close().await;
            let _ = fs::remove_dir_all(&install_out);
            return Err(format!("install worker exited early with {status}"));
        }
        if let Ok(report) = driver.ops().health().await {
            if let Some(entry) = report.workers.first() {
                worker_id = Some(match entry {
                    perennial::WorkerEntry::Reported(facts) => facts.id.clone(),
                    perennial::WorkerEntry::WithoutSnapshot { id, .. } => id.clone(),
                });
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let Some(worker_id) = worker_id else {
        let _ = child.kill();
        let _ = child.wait();
        driver.close().await;
        let _ = fs::remove_dir_all(&install_out);
        return Err("the worker did not register within 60 s".to_owned());
    };
    let _ = driver
        .ops()
        .drain_worker(&worker_id, "schema installed")
        .await;
    driver.close().await;
    let status = child
        .wait()
        .map_err(|e| format!("wait install worker: {e}"))?;
    let _ = fs::remove_dir_all(&install_out);
    if !status.success() {
        return Err(format!("install worker exited with {status}"));
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let app = match build_app() {
        Ok(app) => app,
        Err(error) => {
            eprintln!("bench: build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    install_notice_handler(&app);
    let args: Vec<String> = std::env::args().skip(1).collect();
    let direct = match args.as_slice() {
        [command, plan_path] if command == "send" => Some(Ok((*plan_path).to_owned())),
        [command] if command == "install" => Some(Err(())),
        _ => None,
    };
    if let Some(action) = direct {
        let outcome = match action {
            Ok(plan_path) => send_plan(&app, &plan_path).await,
            Err(()) => install_schema().await,
        };
        app.close().await;
        return match outcome {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("bench: {error}");
                ExitCode::FAILURE
            }
        };
    }
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::FAILURE
        }
    }
}
