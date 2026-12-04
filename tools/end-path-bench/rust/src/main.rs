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

use std::collections::HashMap;
use std::convert::Infallible;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, TimeZone, Utc};
use horsies::events::{AttemptEnded, ChildReplaced, HandlerError};
use horsies::{
    blocking_task, task, AppConfig, Horsies, IsolatedChildren, KeyHorizon, OutageTolerance,
    SharedAsyncChildren, SharedThreadChildren, TaskError, TaskRuntime, WorkerProfile,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const SEATS: u32 = 16;
const TICK: Duration = Duration::from_millis(10);
const WINDOW: Duration = Duration::from_millis(100);
const ISOLATED_SLEEP: Duration = Duration::from_millis(1_700);
const SHORT_SLEEP: Duration = Duration::from_secs(5);
const THREAD_SHORT_SLEEP: Duration = Duration::from_millis(1_100);
const KEEPER_POLL: Duration = Duration::from_millis(50);
const CLOCK_TICKS_PER_SECOND: f64 = 100.0;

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
    rows: Pool<Vec<Row>>,
    rows_at: Pool<Vec<RowAt>>,
    wrapper: Pool<Wrapper>,
    tagged: Pool<Tagged>,
    ints: Pool<Vec<i64>>,
    page: Pool<Page>,
}

static POOLS: OnceLock<Pools> = OnceLock::new();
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

fn append(file: &str, line: &Value) {
    let path = format!("{}/{file}", out_dir());
    let mut out = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap_or_else(|error| panic!("open {path}: {error}"));
    writeln!(out, "{line}").unwrap_or_else(|error| panic!("write {path}: {error}"));
}

fn write_child(line: &Value) {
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
    let ticks = |index: usize| fields.get(index).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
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

/// The pools of `specs`, and the RSS in KiB that each kind added.
fn build_pools(specs: &[ValueSpec]) -> (Pools, serde_json::Map<String, Value>) {
    let pools = Pools::default();
    let mut v_kb_by_kind = serde_json::Map::new();
    for spec in specs {
        let size = spec.size;
        let (kind_before, _) = memory_kb();
        match spec.kind.as_str() {
            "str" => fill(&pools.str, spec.count, || "x".repeat(size - 2)),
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
            "tagged" => fill(&pools.tagged, spec.count, || Tagged::Rows { rows: rows_of(size) }),
            "ints" => fill(&pools.ints, spec.count, || {
                (0..size).map(|i| i64::try_from(i % 1000).expect("small")).collect()
            }),
            "page" => fill(&pools.page, spec.count, || Page { rows: rows_of(size) }),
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
        .unwrap_or_else(|| panic!("no value in slot {slot}: the plan asks for more values than BENCH_VALUES built"))
}

fn first_child_of_container() -> bool {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(format!("{}/values-built", out_dir()))
        .is_ok()
}

fn note_return(rt: &TaskRuntime, kind: &str) {
    let first = !RETURNED.swap(true, Ordering::SeqCst);
    if first {
        fs::write("/proc/self/clear_refs", "5").expect("reset the peak RSS");
    }
    let task_id = rt.task_id().map(|id| id.to_string()).unwrap_or_default();
    write_child(&json!({
        "ev": "return", "t": now_s(), "task_id": task_id, "kind": kind,
        "rss_kb": memory_kb().0, "cpu_s": cpu_s(), "first": first,
    }));
}

fn note_short(rt: &TaskRuntime) {
    let task_id = rt.task_id().map(|id| id.to_string()).unwrap_or_default();
    write_child(&json!({"ev": "short", "t": now_s(), "task_id": task_id}));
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

async fn start_child() -> Result<(), Infallible> {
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
    assert!(POOLS.set(pools).is_ok(), "the start hook runs once per child");
    let (rss_after, _) = memory_kb();
    write_child(&json!({
        "ev": "ready", "t": now_s(), "pid": std::process::id(), "mode": mode(),
        "build_s": started.elapsed().as_secs_f64(), "v_kb": rss_after.saturating_sub(rss_before),
        "v_kb_by_kind": v_kb_by_kind,
    }));
    tokio::spawn(ticker());
    std::thread::Builder::new()
        .name("bench-window".to_owned())
        .spawn(window_writer)
        .expect("start the window thread");
    Ok(())
}

macro_rules! big_tasks {
    ($kind:tt, $ty:ty, $pool:ident, $async_name:ident $async_lit:tt, $thread_name:ident $thread_lit:tt, $isolated_name:ident $isolated_lit:tt) => {
        #[task($async_lit, execution = shared_async, timeout_ms = 60_000)]
        pub async fn $async_name(rt: TaskRuntime, return_at: f64, slot: u32) -> Result<$ty, TaskError<Infallible>> {
            tokio::time::sleep(until(return_at)).await;
            let value = take(|pools| &pools.$pool, slot);
            note_return(&rt, $kind);
            Ok(value)
        }

        #[blocking_task($thread_lit, execution = shared_thread, timeout_ms = 60_000)]
        pub fn $thread_name(rt: TaskRuntime, return_at: f64, slot: u32) -> Result<$ty, TaskError<Infallible>> {
            std::thread::sleep(until(return_at));
            let value = take(|pools| &pools.$pool, slot);
            note_return(&rt, $kind);
            Ok(value)
        }

        #[blocking_task($isolated_lit, timeout_ms = 2_000)]
        pub fn $isolated_name(rt: TaskRuntime, return_at: f64, slot: u32) -> Result<$ty, TaskError<Infallible>> {
            let _ = return_at;
            std::thread::sleep(ISOLATED_SLEEP);
            let value = take(|pools| &pools.$pool, slot);
            note_return(&rt, $kind);
            Ok(value)
        }
    };
}

big_tasks!("str", String, str, big_str_async "big_str_async", big_str_thread "big_str_thread", big_str_isolated "big_str_isolated");
big_tasks!("rows", Vec<Row>, rows, big_rows_async "big_rows_async", big_rows_thread "big_rows_thread", big_rows_isolated "big_rows_isolated");
big_tasks!("rows_at", Vec<RowAt>, rows_at, big_rows_at_async "big_rows_at_async", big_rows_at_thread "big_rows_at_thread", big_rows_at_isolated "big_rows_at_isolated");
big_tasks!("wrapper", Wrapper, wrapper, big_wrapper_async "big_wrapper_async", big_wrapper_thread "big_wrapper_thread", big_wrapper_isolated "big_wrapper_isolated");
big_tasks!("tagged", Tagged, tagged, big_tagged_async "big_tagged_async", big_tagged_thread "big_tagged_thread", big_tagged_isolated "big_tagged_isolated");
big_tasks!("ints", Vec<i64>, ints, big_ints_async "big_ints_async", big_ints_thread "big_ints_thread", big_ints_isolated "big_ints_isolated");
big_tasks!("page", Page, page, big_page_async "big_page_async", big_page_thread "big_page_thread", big_page_isolated "big_page_isolated");

/// The input arm: a large text input; returns its length.
#[task("in_str_async", execution = shared_async, timeout_ms = 60_000)]
pub async fn in_str_async(rt: TaskRuntime, text: String) -> Result<i64, TaskError<Infallible>> {
    note_return(&rt, "in_str");
    Ok(i64::try_from(text.len()).expect("a length fits an i64"))
}

#[blocking_task("in_str_thread", execution = shared_thread, timeout_ms = 60_000)]
pub fn in_str_thread(rt: TaskRuntime, text: String) -> Result<i64, TaskError<Infallible>> {
    note_return(&rt, "in_str");
    Ok(i64::try_from(text.len()).expect("a length fits an i64"))
}

#[blocking_task("in_str_isolated", timeout_ms = 60_000)]
pub fn in_str_isolated(rt: TaskRuntime, text: String) -> Result<i64, TaskError<Infallible>> {
    note_return(&rt, "in_str");
    Ok(i64::try_from(text.len()).expect("a length fits an i64"))
}

/// Sleeps past its deadline. The deadline fires the cancel signal, and the
/// body ends at once (a body that runs past the cancel grace needs a second
/// cancel, which closes the child).
#[task("short_async", execution = shared_async, timeout_ms = 1_000)]
pub async fn short_async(rt: TaskRuntime, seq: i64) -> Result<i64, TaskError<Infallible>> {
    note_short(&rt);
    tokio::select! {
        () = tokio::time::sleep(SHORT_SLEEP) => {}
        () = rt.cancelled() => {}
    }
    Ok(seq)
}

#[blocking_task("short_thread", execution = shared_thread, timeout_ms = 1_000)]
pub fn short_thread(rt: TaskRuntime, seq: i64) -> Result<i64, TaskError<Infallible>> {
    note_short(&rt);
    std::thread::sleep(THREAD_SHORT_SLEEP);
    Ok(seq)
}

/// Holds a run with time left in a shared thread child until the driver
/// writes `keeper-release`: a closed thread child whose runs are all past
/// their deadline is killed, and the keeper keeps that kill out of the cell.
#[blocking_task("keeper_thread", execution = shared_thread, timeout_ms = 600_000)]
pub fn keeper_thread(seq: i64) -> Result<i64, TaskError<Infallible>> {
    let release = format!("{}/keeper-release", out_dir());
    while !std::path::Path::new(&release).exists() {
        std::thread::sleep(KEEPER_POLL);
    }
    Ok(seq)
}

macro_rules! all_big {
    ($apply:ident) => {
        $apply!(big_str_async, big_str_thread, big_str_isolated);
        $apply!(big_rows_async, big_rows_thread, big_rows_isolated);
        $apply!(big_rows_at_async, big_rows_at_thread, big_rows_at_isolated);
        $apply!(big_wrapper_async, big_wrapper_thread, big_wrapper_isolated);
        $apply!(big_tagged_async, big_tagged_thread, big_tagged_isolated);
        $apply!(big_ints_async, big_ints_thread, big_ints_isolated);
        $apply!(big_page_async, big_page_thread, big_page_isolated);
    };
}

fn build_app() -> Result<Horsies, String> {
    let url = std::env::var("BENCH_DB_URL")
        .unwrap_or_else(|_| "postgresql://postgres@end-path-bench-pg:5432/bench_rs".to_owned());
    let horizon = KeyHorizon::from_days(1).map_err(|e| e.to_string())?;
    let mut config = AppConfig::from_database_url(url, OutageTolerance::none(), horizon);
    config.worker_profiles = [
        ("async", WorkerProfile { shared_async: SharedAsyncChildren::new(1, SEATS).into(), ..WorkerProfile::default() }),
        ("thread", WorkerProfile { shared_thread: SharedThreadChildren::new(1, SEATS).into(), ..WorkerProfile::default() }),
        ("isolated", WorkerProfile { isolated: IsolatedChildren::new(1).into(), ..WorkerProfile::default() }),
    ]
    .into_iter()
    .map(|(name, profile)| (name.to_owned(), profile))
    .collect();
    let mut app = Horsies::new(config).map_err(|e| e.to_string())?;
    macro_rules! register {
        ($($name:ident),*) => { $( $name::register(&mut app).map_err(|e| e.to_string())?; )* };
    }
    all_big!(register);
    register!(short_async, short_thread, keeper_thread, in_str_async, in_str_thread, in_str_isolated);
    app.on_child_start(start_child);
    app.on_event::<AttemptEnded>("bench_ended", async |event: AttemptEnded| -> Result<(), HandlerError> {
        let end = format!("{:?}", event.end);
        append("events.jsonl", &json!({
            "ev": "ended", "task_id": event.task_id.to_string(),
            "at": event.at.timestamp_micros() as f64 / 1e6, "end": end.chars().take(300).collect::<String>(),
        }));
        Ok(())
    })
    .map_err(|e| e.to_string())?;
    app.on_event::<ChildReplaced>("bench_replaced", async |event: ChildReplaced| -> Result<(), HandlerError> {
        append("events.jsonl", &json!({
            "ev": "replaced", "at": event.at.timestamp_micros() as f64 / 1e6,
            "reason": format!("{:?}", event.reason), "pid": format!("{:?}", event.child_pid),
        }));
        Ok(())
    })
    .map_err(|e| e.to_string())?;
    Ok(app)
}

fn arg(item: &PlanItem, name: &str) -> f64 {
    item.args.get(name).copied().unwrap_or(0.0)
}

/// The text input of an `in_str_*` item: `size` bytes of JSON text.
fn input_text(item: &PlanItem) -> String {
    "x".repeat(arg(item, "size") as usize - 2)
}

async fn send_one(app: &Horsies, item: &PlanItem) -> Result<String, String> {
    let return_at = arg(item, "return_at");
    let slot = arg(item, "slot") as u32;
    let seq = arg(item, "seq") as i64;
    macro_rules! big_arm {
        ($($name:ident),*) => {
            $( if item.task == stringify!($name) {
                return $name::send(app, return_at, slot).await.map(|h| h.task_id().to_string()).map_err(|e| e.to_string());
            } )*
        };
    }
    all_big!(big_arm);
    match item.task.as_str() {
        "short_async" => short_async::send(app, seq).await.map(|h| h.task_id().to_string()).map_err(|e| e.to_string()),
        "short_thread" => short_thread::send(app, seq).await.map(|h| h.task_id().to_string()).map_err(|e| e.to_string()),
        "keeper_thread" => keeper_thread::send(app, seq).await.map(|h| h.task_id().to_string()).map_err(|e| e.to_string()),
        "in_str_async" => in_str_async::send(app, input_text(item)).await.map(|h| h.task_id().to_string()).map_err(|e| e.to_string()),
        "in_str_thread" => in_str_thread::send(app, input_text(item)).await.map(|h| h.task_id().to_string()).map_err(|e| e.to_string()),
        "in_str_isolated" => in_str_isolated::send(app, input_text(item)).await.map(|h| h.task_id().to_string()).map_err(|e| e.to_string()),
        other => Err(format!("unknown task {other}")),
    }
}

async fn send_plan(app: &Horsies, plan_path: &str) -> Result<(), String> {
    let text = fs::read_to_string(plan_path).map_err(|e| format!("read {plan_path}: {e}"))?;
    let plan: Vec<PlanItem> = serde_json::from_str(&text).map_err(|e| format!("parse {plan_path}: {e}"))?;
    app.install_schema().await.map_err(|e| format!("schema install: {e}"))?;
    let mut sent = Vec::new();
    for item in &plan {
        tokio::time::sleep(until(item.at)).await;
        let task_id = send_one(app, item).await.map_err(|e| format!("send {}: {e}", item.task))?;
        sent.push(json!({"task_id": task_id, "role": item.role, "task": item.task, "sent_at": now_s()}));
    }
    fs::write(format!("{}/sent.json", out_dir()), Value::Array(sent).to_string())
        .map_err(|e| format!("write sent.json: {e}"))
}

/// A command of the bench itself; any other arguments go to the worker CLI.
enum Command {
    Send(String),
    Install,
}

fn main() -> ExitCode {
    let app = match build_app() {
        Ok(app) => app,
        Err(error) => {
            eprintln!("bench: build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    let command = match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["send", plan_path] => Some(Command::Send((*plan_path).to_owned())),
        ["install"] => Some(Command::Install),
        _ => None,
    };
    let Some(command) = command else {
        return horsies::cli::run_with_log_format(app, horsies::cli::LogFormat::JsonLogs);
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime");
    let outcome = runtime.block_on(async {
        match command {
            Command::Send(plan_path) => send_plan(&app, &plan_path).await,
            Command::Install => app
                .install_schema()
                .await
                .map(|_| ())
                .map_err(|e| format!("schema install: {e}")),
        }
    });
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("bench: {error}");
            ExitCode::FAILURE
        }
    }
}
