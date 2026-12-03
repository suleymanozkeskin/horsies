//! Rust worker app and black-box control CLI for Fault Row L37.
//!
//! Mirrors the Python Tier 1 fault harness profiles (`fast`, `default-bounds`),
//! external fenced-store SQL protocol, and marker/gate protocol for L2
//! (SIGKILL during finalize), L3 (downstream `reset_peer` on claim/start
//! replies), and L5 (parent `SIGSTOP` with live children across `ISOLATED`,
//! `SHARED_ASYNC`, and `SHARED_THREAD`).

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use horsies::monitoring::{
    self, resolve_monitoring_window, AttemptClaimsInfo, AttemptFinalizingInfo, AttemptPhasesInfo,
    AttemptRecordedByInfo, TaskDetail, TaskDetailRead, TaskFilters, TaskListQuery,
    MAX_TASK_PAGE_LIMIT,
};
use horsies::rerun::{
    self, EnqueueRetention, RerunApplied, RerunCommand, RerunEnqueuePolicy, RerunInError,
};
use horsies::{
    blocking_task, task, AppConfig, AppDatabase, AppDatabases, AppTransaction, ByteSize,
    CallerTransaction, ChildPreload, CommandResult, CustomErrorCode, DeclaredAppDatabase, Horsies,
    IdempotencyKey, IsolatedChildren, KeyHorizon, OutageTolerance, RecoveryConfig, RetentionDays,
    RetryPolicy, SchemaMode, SessionDatabase, SharedAsyncChildren, SharedThreadChildren,
    SqlStateOf, SqlxCaller, TaskError, TaskFunction, TaskOutcome, TaskRuntime, TaskSendApplied,
    TaskSendInError, TaskSendOptions, TokioPostgresCaller, WaitLimit, WorkerProfile,
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use tokio::task::JoinSet;
use uuid::Uuid;

const DEFAULT_DB_URL: &str =
    "postgresql://horsies:horsies@postgres:5432/horsies_faults_rust?application_name=fault_rust_default";
const DEFAULT_SHARED_DIR: &str = "/fault-shared";
const GATE_POLL_MS: u64 = 20;
const HEALTHCHECK_WAIT_SLICE_S: u64 = 5;
const HEALTHCHECK_WAIT_MIN_MS: u64 = 500;
const HEALTHCHECK_POLL_MS: u64 = 250;
const GATED_SEND_WAIT_S: f64 = 30.0;
const TOKIO_PG_CONN_CLOSE_TIMEOUT_S: u64 = 5;
const APP_DB_NAME: &str = "core";
const WAIT_TASKS_POLL_MS: u64 = 100;
const WORKER_STATE_POLL_MS: u64 = 200;
/// Matches Python `faults/tier1/app/instance.py::L5_SHARED_TIMEOUT_MS` (600 s),
/// strictly exceeding the `default-bounds` L5 hold window (420 s).
pub const L5_SHARED_TIMEOUT_MS: u64 = 600_000;

#[derive(Debug, Clone, PartialEq, CustomErrorCode)]
pub enum FaultTaskCode {
    RuntimeMissing,
    ExternalStoreError,
    L48SeedFailure,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttemptOutcomePayload {
    pub task_id: String,
    pub attempt: u32,
    pub fencing_token: u32,
    pub fenced_committed: bool,
    pub case_id: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct NormalizedAttempt {
    pub attempt: i32,
    pub outcome: String,
    pub error_code: Option<String>,
    pub claims_count: u32,
    pub reclaim_delay_s: Option<f64>,
    pub finalizing_marked: bool,
    pub recorded_by_recovery: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct NormalizedTaskDetail {
    pub task_id: String,
    pub status: String,
    pub error_code: Option<String>,
    pub max_retries: i32,
    pub execution: Option<String>,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub attempts: Vec<NormalizedAttempt>,
}

fn shared_dir() -> PathBuf {
    PathBuf::from(std::env::var("FAULT_SHARED_DIR").unwrap_or_else(|_| DEFAULT_SHARED_DIR.to_owned()))
}

fn direct_db_url() -> String {
    std::env::var("FAULT_DIRECT_DB_URL")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("FAULT_DB_URL").ok().filter(|s| !s.is_empty()))
        .unwrap_or_else(|| DEFAULT_DB_URL.to_owned())
}

fn wall_epoch_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

fn hostname_str() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes into the buffer.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc == 0 {
        let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        String::from_utf8_lossy(&buf[..len]).into_owned()
    } else {
        "unknown".to_owned()
    }
}

fn current_ppid() -> u32 {
    // SAFETY: getppid has no preconditions and always succeeds on POSIX.
    let raw = unsafe { libc::getppid() };
    u32::try_from(raw).unwrap_or(0)
}

fn write_marker(run_id: &str, filename: &str, payload: &serde_json::Value) -> Result<(), String> {
    let dir = shared_dir().join(run_id);
    fs::create_dir_all(&dir).map_err(|e| format!("create_dir_all {}: {e}", dir.display()))?;
    let target = dir.join(filename);
    let tmp = dir.join(format!(".{filename}.{}.tmp", std::process::id()));
    let text = serde_json::to_string(payload).map_err(|e| format!("json encode: {e}"))?;
    fs::write(&tmp, text).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    fs::rename(&tmp, &target)
        .map_err(|e| format!("rename {} -> {}: {e}", tmp.display(), target.display()))
}

fn append_marker_jsonl(
    run_id: &str,
    filename: &str,
    payload: &serde_json::Value,
) -> Result<(), String> {
    let dir = shared_dir().join(run_id);
    fs::create_dir_all(&dir).map_err(|e| format!("create_dir_all {}: {e}", dir.display()))?;
    let target = dir.join(filename);
    let mut line = serde_json::to_string(payload).map_err(|e| format!("json encode: {e}"))?;
    line.push('\n');
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&target)
        .map_err(|e| format!("open {}: {e}", target.display()))?;
    file.write_all(line.as_bytes())
        .map_err(|e| format!("append {}: {e}", target.display()))
}

fn to_pg_i32(value: u32, field: &str) -> Result<i32, TaskError<FaultTaskCode>> {
    i32::try_from(value).map_err(|e| {
        TaskError::custom(
            FaultTaskCode::ExternalStoreError,
            format!("{field}={value} exceeds PostgreSQL INT4 range: {e}"),
        )
    })
}

fn wait_for_gate_sync(run_id: &str, gate_name: &str, timeout_s: f64) -> bool {
    let gate = shared_dir().join(run_id).join(gate_name);
    let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(0.0));
    while Instant::now() < deadline {
        if Path::new(&gate).exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(GATE_POLL_MS));
    }
    Path::new(&gate).exists()
}

async fn wait_for_gate_async(run_id: &str, gate_name: &str, timeout_s: f64) -> bool {
    let gate = shared_dir().join(run_id).join(gate_name);
    let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(0.0));
    while Instant::now() < deadline {
        if Path::new(&gate).exists() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(GATE_POLL_MS)).await;
    }
    Path::new(&gate).exists()
}

async fn connect_direct_pg() -> Result<tokio_postgres::Client, String> {
    let url = direct_db_url();
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .map_err(|e| format!("direct pg connect failed: {e}"))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

async fn acquire_external_fence_async(
    task_id: Uuid,
    attempt: i32,
    token: i32,
) -> Result<bool, String> {
    let client = connect_direct_pg().await?;
    let host = hostname_str();
    let rows = client
        .execute(
            "INSERT INTO fault_fenced_state (
                task_id, fencing_token, owner_attempt, owner_host,
                committed, committed_attempt, updated_at
             )
             VALUES ($1, $2, $3, $4, FALSE, NULL, NOW())
             ON CONFLICT (task_id) DO UPDATE SET
                fencing_token = EXCLUDED.fencing_token,
                owner_attempt = EXCLUDED.owner_attempt,
                owner_host = EXCLUDED.owner_host,
                updated_at = NOW()
             WHERE fault_fenced_state.fencing_token < EXCLUDED.fencing_token",
            &[&task_id, &token, &attempt, &host],
        )
        .await
        .map_err(|e| format!("acquire_external_fence failed: {e}"))?;
    Ok(rows == 1)
}

async fn commit_external_fenced_async(
    task_id: Uuid,
    attempt: i32,
    token: i32,
    case_id: &str,
) -> Result<bool, String> {
    let mut client = connect_direct_pg().await?;
    let host = hostname_str();
    let tx = client
        .transaction()
        .await
        .map_err(|e| format!("begin tx failed: {e}"))?;
    let updated = tx
        .execute(
            "UPDATE fault_fenced_state
             SET committed = TRUE,
                 committed_attempt = $1,
                 updated_at = NOW()
             WHERE task_id = $2
               AND fencing_token = $3
               AND committed = FALSE",
            &[&attempt, &task_id, &token],
        )
        .await
        .map_err(|e| format!("update fault_fenced_state failed: {e}"))?;
    let committed = if updated == 1 {
        tx.execute(
            "INSERT INTO fault_fenced_committed (
                task_id, attempt, fencing_token, case_id, worker_host, written_at
             )
             VALUES ($1, $2, $3, $4, $5, NOW())",
            &[&task_id, &attempt, &token, &case_id, &host],
        )
        .await
        .map_err(|e| format!("insert fault_fenced_committed failed: {e}"))?;
        true
    } else {
        tx.execute(
            "INSERT INTO fault_fenced_refusals (
                task_id, attempt, fencing_token, case_id, worker_host, refused_at
             )
             VALUES ($1, $2, $3, $4, $5, NOW())",
            &[&task_id, &attempt, &token, &case_id, &host],
        )
        .await
        .map_err(|e| format!("insert fault_fenced_refusals failed: {e}"))?;
        false
    };
    tx.commit()
        .await
        .map_err(|e| format!("commit tx failed: {e}"))?;
    Ok(committed)
}

async fn record_unfenced_write_async(
    task_id: Uuid,
    attempt: i32,
    case_id: &str,
    note: &str,
) -> Result<(), String> {
    let client = connect_direct_pg().await?;
    let host = hostname_str();
    client
        .execute(
            "INSERT INTO fault_unfenced_writes (
                task_id, attempt, case_id, note, worker_host, written_at
             )
             VALUES ($1, $2, $3, $4, $5, NOW())",
            &[&task_id, &attempt, &case_id, &note, &host],
        )
        .await
        .map_err(|e| format!("record_unfenced_write failed: {e}"))?;
    Ok(())
}

/// Run a short async DB helper from any blocking thread (including inside Tokio `spawn_blocking`
/// or a dedicated `SHARED_THREAD` OS thread) without nesting runtimes.
fn block_on_isolated_thread<F, T>(future: F) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    T: Send + 'static,
{
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("build helper runtime: {e}"))?;
        rt.block_on(future)
    })
    .join()
    .map_err(|_| "helper thread panicked".to_owned())?
}

fn read_runtime_facts(rt: &TaskRuntime) -> Result<(Uuid, u32, u32), TaskError<FaultTaskCode>> {
    let task_id = rt.task_id().map_err(|e| {
        TaskError::custom(FaultTaskCode::RuntimeMissing, format!("task_id: {e}"))
    })?;
    let attempt = rt.attempt().map_err(|e| {
        TaskError::custom(FaultTaskCode::RuntimeMissing, format!("attempt: {e}"))
    })?;
    let token = rt.fencing_token().map_err(|e| {
        TaskError::custom(FaultTaskCode::RuntimeMissing, format!("fencing_token: {e}"))
    })?;
    Ok((task_id, attempt.get(), token.value().get()))
}

fn l2_l5_retry_policy() -> RetryPolicy {
    RetryPolicy::fixed(vec![1], false).expect("fixed 1s retry policy is valid")
}

// ---------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------

#[task("fault_healthcheck")]
pub async fn fault_healthcheck() -> Result<String, TaskError<Infallible>> {
    Ok("ok".to_owned())
}

#[task("fault_echo")]
pub async fn fault_echo(label: String) -> Result<String, TaskError<Infallible>> {
    Ok(label)
}

#[allow(clippy::needless_pass_by_value)]
#[blocking_task("fault_l3_start_probe")]
pub fn fault_l3_start_probe(
    rt: TaskRuntime,
    run_id: String,
    label: String,
    sleep_ms: u64,
) -> Result<String, TaskError<FaultTaskCode>> {
    let (task_id, attempt, token) = read_runtime_facts(&rt)?;
    append_marker_jsonl(
        &run_id,
        &format!("body_{task_id}.jsonl"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "label": label,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ppid": current_ppid(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;
    if sleep_ms > 0 {
        std::thread::sleep(Duration::from_millis(sleep_ms));
    }
    Ok(label)
}

fn run_l2_body(
    rt: &TaskRuntime,
    run_id: &str,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    let (task_id, attempt, token) = read_runtime_facts(rt)?;
    let attempt_i32 = to_pg_i32(attempt, "attempt")?;
    let token_i32 = to_pg_i32(token, "fencing_token")?;

    block_on_isolated_thread(acquire_external_fence_async(task_id, attempt_i32, token_i32))
        .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_ready.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ppid": current_ppid(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    if attempt == 1 {
        let _ = wait_for_gate_sync(run_id, &format!("{case_id}_go_1"), hold_timeout_s);
    }

    let case_clone = case_id.clone();
    let committed = block_on_isolated_thread(async move {
        commit_external_fenced_async(task_id, attempt_i32, token_i32, &case_clone).await
    })
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let case_clone2 = case_id.clone();
    let note = format!("l2_attempt_{attempt}");
    block_on_isolated_thread(async move {
        record_unfenced_write_async(task_id, attempt_i32, &case_clone2, &note).await
    })
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_returning.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "attempt": attempt,
            "fencing_token": token,
            "fenced_committed": committed,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    Ok(AttemptOutcomePayload {
        task_id: task_id.to_string(),
        attempt,
        fencing_token: token,
        fenced_committed: committed,
        case_id,
    })
}

#[allow(clippy::needless_pass_by_value)]
#[blocking_task("fault_l2_finalize_once")]
pub fn fault_l2_finalize_once(
    rt: TaskRuntime,
    run_id: String,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    run_l2_body(&rt, &run_id, case_id, hold_timeout_s)
}

#[allow(clippy::needless_pass_by_value)]
#[blocking_task(
    "fault_l2_finalize_retryable",
    retry_policy = l2_l5_retry_policy(),
    retry_for = ["WORKER_CRASHED"]
)]
pub fn fault_l2_finalize_retryable(
    rt: TaskRuntime,
    run_id: String,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    run_l2_body(&rt, &run_id, case_id, hold_timeout_s)
}

fn run_l5_sync_body(
    rt: &TaskRuntime,
    run_id: &str,
    case_id: String,
    hold_timeout_s: f64,
    mode_tag: &str,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    let (task_id, attempt, token) = read_runtime_facts(rt)?;
    let attempt_i32 = to_pg_i32(attempt, "attempt")?;
    let token_i32 = to_pg_i32(token, "fencing_token")?;

    block_on_isolated_thread(acquire_external_fence_async(task_id, attempt_i32, token_i32))
        .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let thread = std::thread::current();
    let thread_name = thread.name().unwrap_or("unnamed").to_owned();
    let has_running_loop = tokio::runtime::Handle::try_current().is_ok();
    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_entered.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ppid": current_ppid(),
            "body_kind": "blocking",
            "has_running_loop": has_running_loop,
            "thread_name": thread_name,
            "mode_tag": mode_tag,
            "host": hostname_str(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let _ = wait_for_gate_sync(run_id, &format!("{case_id}_go_attempt_{attempt}"), hold_timeout_s);

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_resumed.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let l5_case = format!("l5:{case_id}");
    let l5_case_c = l5_case.clone();
    let committed = block_on_isolated_thread(async move {
        commit_external_fenced_async(task_id, attempt_i32, token_i32, &l5_case_c).await
    })
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let note = format!("zombie_attempt_{attempt}");
    block_on_isolated_thread(async move {
        record_unfenced_write_async(task_id, attempt_i32, &l5_case, &note).await
    })
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_finished.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "fenced_committed": committed,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    Ok(AttemptOutcomePayload {
        task_id: task_id.to_string(),
        attempt,
        fencing_token: token,
        fenced_committed: committed,
        case_id,
    })
}

#[allow(clippy::needless_pass_by_value)]
#[blocking_task(
    "fault_l5_zombie",
    retry_policy = l2_l5_retry_policy(),
    retry_for = ["WORKER_CRASHED"]
)]
pub fn fault_l5_zombie(
    rt: TaskRuntime,
    run_id: String,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    run_l5_sync_body(&rt, &run_id, case_id, hold_timeout_s, "ISOLATED")
}

#[allow(clippy::needless_pass_by_value)]
#[blocking_task("fault_l5_zombie_default_policy")]
pub fn fault_l5_zombie_default_policy(
    rt: TaskRuntime,
    run_id: String,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    run_l5_sync_body(&rt, &run_id, case_id, hold_timeout_s, "ISOLATED")
}

#[task(
    "fault_l5_zombie_shared_async",
    execution = shared_async,
    timeout_ms = 600_000,
    retry_policy = l2_l5_retry_policy(),
    retry_for = ["WORKER_CRASHED"]
)]
pub async fn fault_l5_zombie_shared_async(
    rt: TaskRuntime,
    run_id: String,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    let (task_id, attempt, token) = read_runtime_facts(&rt)?;
    let attempt_i32 = to_pg_i32(attempt, "attempt")?;
    let token_i32 = to_pg_i32(token, "fencing_token")?;

    acquire_external_fence_async(task_id, attempt_i32, token_i32)
        .await
        .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let thread_name = std::thread::current()
        .name()
        .unwrap_or("unnamed")
        .to_owned();
    let has_running_loop = tokio::runtime::Handle::try_current().is_ok();
    write_marker(
        &run_id,
        &format!("{case_id}_attempt_{attempt}_entered.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ppid": current_ppid(),
            "body_kind": "async",
            "has_running_loop": has_running_loop,
            "thread_name": thread_name,
            "mode_tag": "SHARED_ASYNC",
            "host": hostname_str(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let _ = wait_for_gate_async(&run_id, &format!("{case_id}_go_attempt_{attempt}"), hold_timeout_s)
        .await;

    write_marker(
        &run_id,
        &format!("{case_id}_attempt_{attempt}_resumed.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let l5_case = format!("l5:{case_id}");
    let committed = commit_external_fenced_async(task_id, attempt_i32, token_i32, &l5_case)
        .await
        .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    let note = format!("zombie_attempt_{attempt}");
    record_unfenced_write_async(task_id, attempt_i32, &l5_case, &note)
        .await
        .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    write_marker(
        &run_id,
        &format!("{case_id}_attempt_{attempt}_finished.json"),
        &serde_json::json!({
            "task_id": task_id.to_string(),
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "fenced_committed": committed,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| TaskError::custom(FaultTaskCode::ExternalStoreError, e))?;

    Ok(AttemptOutcomePayload {
        task_id: task_id.to_string(),
        attempt,
        fencing_token: token,
        fenced_committed: committed,
        case_id,
    })
}

#[allow(clippy::needless_pass_by_value)]
#[blocking_task(
    "fault_l5_zombie_shared_thread",
    execution = shared_thread,
    timeout_ms = 600_000,
    retry_policy = l2_l5_retry_policy(),
    retry_for = ["WORKER_CRASHED"]
)]
pub fn fault_l5_zombie_shared_thread(
    rt: TaskRuntime,
    run_id: String,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, TaskError<FaultTaskCode>> {
    run_l5_sync_body(&rt, &run_id, case_id, hold_timeout_s, "SHARED_THREAD")
}

#[allow(clippy::needless_pass_by_value)]
#[task("fault_l47_send_in_echo")]
pub async fn fault_l47_send_in_echo(label: String) -> Result<String, TaskError<Infallible>> {
    Ok(format!("l47_ok:{label}"))
}

#[allow(clippy::needless_pass_by_value)]
#[task("fault_l48_send_in_echo")]
pub async fn fault_l48_send_in_echo(label: String) -> Result<String, TaskError<Infallible>> {
    Ok(format!("l48_send_in_ok:{label}"))
}

#[allow(clippy::needless_pass_by_value)]
#[blocking_task("fault_l48_rerun_source")]
pub fn fault_l48_rerun_source(
    run_id: String,
    case_id: String,
    label: String,
) -> Result<String, TaskError<FaultTaskCode>> {
    let dir = shared_dir().join(&run_id);
    fs::create_dir_all(&dir).map_err(|e| {
        TaskError::custom(
            FaultTaskCode::ExternalStoreError,
            format!("create_dir_all {}: {e}", dir.display()),
        )
    })?;
    let marker = dir.join(format!("{case_id}_failed_once.marker"));
    match OpenOptions::new().write(true).create_new(true).open(&marker) {
        Ok(mut handle) => {
            let _ = handle.write_all(label.as_bytes());
            Err(TaskError::custom(
                FaultTaskCode::L48SeedFailure,
                format!("seed failure for {label}"),
            ))
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => Ok(format!("l48_rerun_ok:{label}")),
        Err(err) => Err(TaskError::custom(
            FaultTaskCode::ExternalStoreError,
            format!("open {}: {err}", marker.display()),
        )),
    }
}

// ---------------------------------------------------------------------------
// App builder matching faults/tier1/app/config.py profiles
// ---------------------------------------------------------------------------

fn with_connect_timeout(url: &str, seconds: Option<u32>) -> String {
    match seconds {
        Some(secs) if !url.contains("connect_timeout=") => {
            let sep = if url.contains('?') { '&' } else { '?' };
            format!("{url}{sep}connect_timeout={secs}")
        }
        _ => url.to_owned(),
    }
}

pub struct FaultApp {
    pub app: Horsies,
    pub core_db: DeclaredAppDatabase,
    pub healthcheck: TaskFunction<(), String, Infallible>,
    pub echo: TaskFunction<fault_echo::Input, String, Infallible>,
    pub l3_start_probe: TaskFunction<fault_l3_start_probe::Input, String, FaultTaskCode>,
    pub l2_once:
        TaskFunction<fault_l2_finalize_once::Input, AttemptOutcomePayload, FaultTaskCode>,
    pub l2_retryable:
        TaskFunction<fault_l2_finalize_retryable::Input, AttemptOutcomePayload, FaultTaskCode>,
    pub l5_iso_retry:
        TaskFunction<fault_l5_zombie::Input, AttemptOutcomePayload, FaultTaskCode>,
    pub l5_iso_default:
        TaskFunction<fault_l5_zombie_default_policy::Input, AttemptOutcomePayload, FaultTaskCode>,
    pub l5_shared_async:
        TaskFunction<fault_l5_zombie_shared_async::Input, AttemptOutcomePayload, FaultTaskCode>,
    pub l5_shared_thread:
        TaskFunction<fault_l5_zombie_shared_thread::Input, AttemptOutcomePayload, FaultTaskCode>,
    pub l47_send_in_echo: TaskFunction<fault_l47_send_in_echo::Input, String, Infallible>,
    pub l48_send_in_echo: TaskFunction<fault_l48_send_in_echo::Input, String, Infallible>,
    pub l48_rerun_source: TaskFunction<fault_l48_rerun_source::Input, String, FaultTaskCode>,
}

const WEB_POOL_TIMEOUT_FAST_S: u32 = 5;
const WEB_POOL_TIMEOUT_DEFAULT_S: u32 = 30;

fn resolve_pool_timeout_override(is_default_bounds: bool) -> Result<Option<u32>, String> {
    if let Ok(raw) = std::env::var("FAULT_POOL_TIMEOUT_S") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let parsed = trimmed
                .parse::<u32>()
                .map_err(|err| format!("bad FAULT_POOL_TIMEOUT_S {raw:?}: {err}"))?;
            return Ok(Some(parsed));
        }
    }
    if std::env::var("FAULT_WEB_MODE")
        .ok()
        .is_some_and(|v| v.trim() == "1")
    {
        return Ok(Some(if is_default_bounds {
            WEB_POOL_TIMEOUT_DEFAULT_S
        } else {
            WEB_POOL_TIMEOUT_FAST_S
        }));
    }
    Ok(None)
}

fn build_app_config(db_url_override: Option<&str>) -> Result<AppConfig, String> {
    let profile_raw = std::env::var("FAULT_PROFILE").unwrap_or_else(|_| "fast".to_owned());
    let is_default_bounds = profile_raw.trim().eq_ignore_ascii_case("default-bounds");
    let connect_timeout_s = if is_default_bounds { None } else { Some(1) };

    let raw_db_url = db_url_override
        .map(str::to_owned)
        .or_else(|| std::env::var("FAULT_DB_URL").ok().filter(|s| !s.is_empty()))
        .unwrap_or_else(|| DEFAULT_DB_URL.to_owned());
    let resolved_db_url = with_connect_timeout(&raw_db_url, connect_timeout_s);

    let raw_session_url = if db_url_override.is_some() {
        String::new()
    } else {
        std::env::var("FAULT_SESSION_DB_URL").unwrap_or_default()
    };
    let resolved_session_url = if raw_session_url.is_empty() {
        String::new()
    } else {
        with_connect_timeout(&raw_session_url, connect_timeout_s)
    };

    let tolerance = if is_default_bounds {
        OutageTolerance::tolerate(Duration::from_mins(1), ByteSize::from_mebibytes(256))
            .expect("default-bounds outage tolerance is valid")
    } else {
        OutageTolerance::tolerate(Duration::from_secs(8), ByteSize::from_mebibytes(32))
            .expect("fast outage tolerance is valid")
    };

    let key_horizon = KeyHorizon::from_days(1).expect("one day is a valid key horizon");
    let mut config = AppConfig::from_database_url(&resolved_db_url, tolerance, key_horizon);
    config.app_databases = AppDatabases::new([(APP_DB_NAME, AppDatabase::same_as_horsies_database())])
        .map_err(|e| format!("app_databases config failed: {e}"))?;
    if std::env::var("FAULT_RETAIN_RERUN_INPUT")
        .ok()
        .is_some_and(|v| v.trim() == "1")
    {
        config.database.retain_rerun_input_default = true;
    }
    config.database.pool_size = 5;
    config.database.max_overflow = 5;
    config.database.pool_pre_ping = true;
    if let Some(pool_timeout) = resolve_pool_timeout_override(is_default_bounds)? {
        config.database.pool_timeout_seconds = pool_timeout;
    }
    config.database.session_database =
        if !resolved_session_url.is_empty() && resolved_session_url != resolved_db_url {
            SessionDatabase::Separate {
                url: resolved_session_url,
            }
        } else {
            SessionDatabase::SameAsDatabaseUrl
        };

    let drain_timeout = if is_default_bounds {
        Duration::from_mins(5)
    } else {
        Duration::from_secs(10)
    };
    if !is_default_bounds {
        config.claim_lease_ms = Some(4_000);
        config.max_claim_renew_age_ms = 6_000;
        config.recovery = RecoveryConfig {
            runner_heartbeat_interval_ms: 1_000,
            claimer_heartbeat_interval_ms: 1_000,
            running_stale_threshold_ms: 50_000,
            finalizing_stale_threshold_ms: 30_000,
            claimed_stale_threshold_ms: 4_000,
            check_interval_ms: 1_000,
            crashed_worker_recovery_grace_ms: 1_000,
            worker_state_snapshot_interval_ms: 1_000,
            ..RecoveryConfig::default()
        };
        config.resilience.notify_poll_interval_ms = 1_000;
    }

    config.worker_profiles = BTreeMap::from([
        (
            "fault-worker".to_owned(),
            WorkerProfile {
                isolated: IsolatedChildren::new(4).into(),
                shared_async: SharedAsyncChildren::new(1, 4).into(),
                shared_thread: SharedThreadChildren::new(1, 4).into(),
                drain_timeout,
                preload: ChildPreload::NoPreload,
                ..WorkerProfile::default()
            },
        ),
        (
            "fault-reaper".to_owned(),
            WorkerProfile {
                isolated: IsolatedChildren::new(2).into(),
                shared_async: SharedAsyncChildren::new(1, 4).into(),
                shared_thread: SharedThreadChildren::new(1, 4).into(),
                drain_timeout,
                preload: ChildPreload::NoPreload,
                ..WorkerProfile::default()
            },
        ),
    ]);
    Ok(config)
}

pub fn build_observe_only_app(db_url_override: Option<&str>) -> Result<Horsies, String> {
    let config = build_app_config(db_url_override)?;
    Horsies::with_schema_mode(config, SchemaMode::ObserveOnly).map_err(|e| e.to_string())
}

pub fn build_app(db_url_override: Option<&str>) -> Result<FaultApp, String> {
    let config = build_app_config(db_url_override)?;

    let mut app = Horsies::new(config).map_err(|e| e.to_string())?;
    let core_db = app.app_database(APP_DB_NAME).map_err(|e| e.to_string())?;
    let healthcheck = fault_healthcheck::register(&mut app).map_err(|e| e.to_string())?;
    let echo = fault_echo::register(&mut app).map_err(|e| e.to_string())?;
    let l3_start_probe = fault_l3_start_probe::register(&mut app).map_err(|e| e.to_string())?;
    let l2_once = fault_l2_finalize_once::register(&mut app).map_err(|e| e.to_string())?;
    let l2_retryable = fault_l2_finalize_retryable::register(&mut app).map_err(|e| e.to_string())?;
    let l5_iso_retry = fault_l5_zombie::register(&mut app).map_err(|e| e.to_string())?;
    let l5_iso_default = fault_l5_zombie_default_policy::register(&mut app).map_err(|e| e.to_string())?;
    let l5_shared_async = fault_l5_zombie_shared_async::register(&mut app).map_err(|e| e.to_string())?;
    let l5_shared_thread = fault_l5_zombie_shared_thread::register(&mut app).map_err(|e| e.to_string())?;
    let l47_send_in_echo = fault_l47_send_in_echo::register(&mut app).map_err(|e| e.to_string())?;
    let l48_send_in_echo = fault_l48_send_in_echo::register(&mut app).map_err(|e| e.to_string())?;
    let l48_rerun_source = fault_l48_rerun_source::register(&mut app).map_err(|e| e.to_string())?;

    Ok(FaultApp {
        app,
        core_db,
        healthcheck,
        echo,
        l3_start_probe,
        l2_once,
        l2_retryable,
        l5_iso_retry,
        l5_iso_default,
        l5_shared_async,
        l5_shared_thread,
        l47_send_in_echo,
        l48_send_in_echo,
        l48_rerun_source,
    })
}

// ---------------------------------------------------------------------------
// Public monitoring normalization & control commands
// ---------------------------------------------------------------------------

#[must_use]
pub fn normalize_detail(detail: &TaskDetail) -> NormalizedTaskDetail {
    let attempts = detail
        .attempts
        .iter()
        .map(|a| {
            let (claims_count, reclaim_delay_s, finalizing_marked, recorded_by_recovery) =
                match a.phases {
                    AttemptPhasesInfo::NotCaptured => (0, None, false, false),
                    AttemptPhasesInfo::Captured {
                        claimed_at,
                        claims,
                        finalizing,
                        recorded_by,
                        ..
                    } => {
                        let (cc, delay) = match claims {
                            AttemptClaimsInfo::Counted {
                                count,
                                first_claimed_at,
                            } => {
                                let delta =
                                    (claimed_at - first_claimed_at).num_microseconds().unwrap_or(0)
                                        as f64
                                        / 1_000_000.0;
                                (count, Some((delta * 1000.0).round() / 1000.0))
                            }
                            AttemptClaimsInfo::NotCounted => (0, None),
                        };
                        let fin = matches!(finalizing, AttemptFinalizingInfo::Marked { .. });
                        let rec = matches!(recorded_by, AttemptRecordedByInfo::Recovery { .. });
                        (cc, delay, fin, rec)
                    }
                };
            NormalizedAttempt {
                attempt: a.attempt,
                outcome: a.outcome.clone(),
                error_code: a.error_code.clone(),
                claims_count,
                reclaim_delay_s,
                finalizing_marked,
                recorded_by_recovery,
            }
        })
        .collect();

    NormalizedTaskDetail {
        task_id: detail.task_row.task_id.to_string(),
        status: detail.task_row.status.clone(),
        error_code: detail.task_row.error_code.clone(),
        max_retries: detail.task_row.max_retries,
        execution: detail
            .task_row
            .execution
            .as_ref()
            .map(|e| e.as_str().to_owned()),
        started_at: detail.task_row.started_at.map(|t| t.to_rfc3339()),
        completed_at: detail.task_row.completed_at.map(|t| t.to_rfc3339()),
        attempts,
    }
}

fn is_terminal_status(status: &str) -> bool {
    matches!(status, "COMPLETED" | "FAILED" | "CANCELLED" | "EXPIRED")
}

async fn send_echo_parallel(
    echo: &TaskFunction<fault_echo::Input, String, Infallible>,
    prefix: &str,
    count: usize,
) -> Result<Vec<String>, String> {
    let mut set = JoinSet::new();
    for i in 0..count {
        let task_fn = echo.clone();
        let label = format!("{prefix}_{i}");
        set.spawn(async move {
            let handle = task_fn
                .send(fault_echo::Input { label })
                .await
                .map_err(|e| format!("send-echo failed: {e}"))?;
            Ok::<(usize, String), String>((i, handle.task_id().to_string()))
        });
    }
    let mut ordered = vec![String::new(); count];
    while let Some(joined) = set.join_next().await {
        let (idx, tid) = joined.map_err(|e| format!("send-echo task panicked: {e}"))??;
        ordered[idx] = tid;
    }
    Ok(ordered)
}

async fn send_l3_start_parallel(
    probe: &TaskFunction<fault_l3_start_probe::Input, String, FaultTaskCode>,
    run_id: &str,
    prefix: &str,
    count: usize,
    sleep_ms: u64,
) -> Result<Vec<String>, String> {
    let mut set = JoinSet::new();
    for i in 0..count {
        let task_fn = probe.clone();
        let run_id_owned = run_id.to_owned();
        let label = format!("{prefix}_{i}");
        set.spawn(async move {
            let handle = task_fn
                .send(fault_l3_start_probe::Input {
                    run_id: run_id_owned,
                    label,
                    sleep_ms,
                })
                .await
                .map_err(|e| format!("send-l3-start failed: {e}"))?;
            Ok::<(usize, String), String>((i, handle.task_id().to_string()))
        });
    }
    let mut ordered = vec![String::new(); count];
    while let Some(joined) = set.join_next().await {
        let (idx, tid) = joined.map_err(|e| format!("send-l3-start task panicked: {e}"))??;
        ordered[idx] = tid;
    }
    Ok(ordered)
}

// ---------------------------------------------------------------------------
// Caller-transaction rows (L47, L48): one caller transaction per ctl run
// ---------------------------------------------------------------------------

/// The SQLSTATE class of a lost connection.
const CONNECTION_SQLSTATE_CLASS: &str = "08";
/// The SQLSTATEs of a server shutdown (admin, crash, cannot connect now): the
/// connection ends with it.
const SERVER_SHUTDOWN_SQLSTATES: [&str; 3] = ["57P01", "57P02", "57P03"];
/// The argument text of an absent order key, marker, gate or gate wait.
const ABSENT_ARG: &str = "-";
/// The pages that `list-task-ids` reads at most; one more page fails closed.
const LIST_TASK_IDS_MAX_PAGES: usize = 50;
/// The rerun policy of every client's caller-transaction rows: a 30-day
/// retention class, the input kept, a 24-hour reservation window.
const RERUN_RETENTION_DAYS: i64 = 30;
const RERUN_RESERVATION_HOURS: i64 = 24;

const INSERT_ORDER_SQL: &str = "INSERT INTO fault_send_in_orders (order_key) VALUES ($1)";
const INSERT_ORDER_IF_ABSENT_SQL: &str =
    "INSERT INTO fault_send_in_orders (order_key) VALUES ($1) ON CONFLICT (order_key) DO NOTHING";

/// The step of a caller transaction in which an error came.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum TxPhase {
    Connect,
    Begin,
    Insert,
    SendIn,
    Commit,
}

/// What an error of a caller transaction is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum TxErrorKind {
    /// The caller's connection is lost or never opened (SQLSTATE class `08`, a
    /// server shutdown, or the driver reports it gone), or the app's handle
    /// could not connect.
    Connection,
    /// The server refused a statement with a SQLSTATE outside class `08`, or
    /// with no valid SQLSTATE.
    Sql,
    /// horsies refused the command: any other error of the send.
    Refused,
    /// The driver failed with no server reply and no lost connection.
    Driver,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct TxPhaseError {
    phase: TxPhase,
    kind: TxErrorKind,
    /// The SQLSTATE of the server reply; `None` when the driver gave none.
    sqlstate: Option<String>,
    detail: String,
}

/// The outcome of one caller transaction, as the ctl writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum TxOutcome {
    /// Connect, `BEGIN` or the order insert failed; nothing was sent.
    NotOpened {
        error: TxPhaseError,
    },
    /// The send returned an error; the transaction was dropped (rolled back).
    SendNotQueued {
        error: TxPhaseError,
    },
    /// The commit gate was not released within the wait; rolled back.
    GateNotReleased {
        command_id: String,
    },
    Committed {
        command_id: String,
    },
    CommitFailed {
        command_id: String,
        error: TxPhaseError,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxDriver {
    Sqlx,
    TokioPostgres,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SendInKind {
    L47,
    L48SendIn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnConflict {
    Fail,
    DoNothing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum OrderInsert {
    Skip,
    Insert {
        order_key: String,
        on_conflict: OnConflict,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TxGate {
    /// Commit at once after the send.
    Ungated,
    /// Write `ready_marker` after the send, then commit only after
    /// `commit_gate` appears, within `wait`.
    Gated {
        run_id: String,
        ready_marker: String,
        commit_gate: String,
        wait: Duration,
    },
}

enum TxAction {
    SendIn {
        kind: SendInKind,
        idempotency_key: IdempotencyKey,
        label: String,
    },
    RerunIn {
        command: RerunCommand,
        policy: RerunEnqueuePolicy,
    },
}

struct TxRequest {
    driver: TxDriver,
    db_url: String,
    order: OrderInsert,
    gate: TxGate,
    action: TxAction,
}

enum GateStep {
    Released,
    NotReleased,
}

/// What a command id reads, as the ctl writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CommandRead {
    NotParsed,
    NotRecorded,
    Pending,
    TaskEnqueued {
        task_id: String,
    },
    TaskKeyReplayed {
        task_id: String,
    },
    RerunEnqueued {
        task_id: String,
        source_task_id: String,
        rerun_root_task_id: String,
    },
    RerunKeyReplayed {
        task_id: String,
    },
    Refused {
        detail: String,
    },
}

/// What a result read gives, as the ctl writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ResultRead {
    Succeeded { value: String },
    Failed { error_code: String },
    ReadError { detail: String },
}

fn with_application_name(url: &str, app_name: &str) -> String {
    let (base, query) = url.split_once('?').unwrap_or((url, ""));
    let mut parts: Vec<String> = query
        .split('&')
        .filter(|p| !p.is_empty() && !p.starts_with("application_name="))
        .map(str::to_owned)
        .collect();
    parts.push(format!("application_name={app_name}"));
    format!("{base}?{}", parts.join("&"))
}

fn parse_tx_driver(raw: &str) -> Result<TxDriver, String> {
    match raw {
        "sqlx" => Ok(TxDriver::Sqlx),
        "tokio-postgres" => Ok(TxDriver::TokioPostgres),
        other => Err(format!("unsupported rust caller driver {other:?}")),
    }
}

fn parse_send_in_kind(raw: &str) -> Result<SendInKind, String> {
    match raw {
        "l47" => Ok(SendInKind::L47),
        "l48_send_in" => Ok(SendInKind::L48SendIn),
        other => Err(format!("unknown send-in task kind {other:?}")),
    }
}

fn parse_order_insert(order_key: &str, on_conflict_raw: &str) -> Result<OrderInsert, String> {
    let on_conflict = match on_conflict_raw {
        "false" => OnConflict::Fail,
        "true" => OnConflict::DoNothing,
        other => return Err(format!("bad on_conflict_do_nothing {other:?}")),
    };
    match order_key {
        ABSENT_ARG => Ok(OrderInsert::Skip),
        key => Ok(OrderInsert::Insert {
            order_key: key.to_owned(),
            on_conflict,
        }),
    }
}

/// The gate of a ctl run: the marker, the gate and the wait are all absent
/// (`-`) or all given; the wait is a positive number of seconds.
fn parse_tx_gate(run_id: &str, marker: &str, gate: &str, wait_raw: &str) -> Result<TxGate, String> {
    match (marker, gate, wait_raw) {
        (ABSENT_ARG, ABSENT_ARG, ABSENT_ARG) => Ok(TxGate::Ungated),
        (ABSENT_ARG, _, _) | (_, ABSENT_ARG, _) | (_, _, ABSENT_ARG) => Err(format!(
            "ready marker {marker:?}, commit gate {gate:?} and gate wait {wait_raw:?} must be all given or all {ABSENT_ARG:?}"
        )),
        (_, _, _) => {
            let wait_s: f64 = wait_raw
                .parse()
                .map_err(|e| format!("bad gate wait {wait_raw:?}: {e}"))?;
            let wait = Duration::try_from_secs_f64(wait_s)
                .ok()
                .filter(|wait| !wait.is_zero())
                .ok_or_else(|| format!("gate wait {wait_raw:?} must be a positive number of seconds"))?;
            Ok(TxGate::Gated {
                run_id: run_id.to_owned(),
                ready_marker: marker.to_owned(),
                commit_gate: gate.to_owned(),
                wait,
            })
        }
    }
}

fn idempotency_key_arg(raw: &str) -> Result<IdempotencyKey, String> {
    IdempotencyKey::new(raw).map_err(|e| format!("bad idempotency_key {raw:?}: {e}"))
}

fn rerun_policy() -> Result<RerunEnqueuePolicy, String> {
    let days = RetentionDays::parse_period(chrono::Duration::days(RERUN_RETENTION_DAYS))
        .map_err(|e| format!("rerun retention of {RERUN_RETENTION_DAYS} days refused: {e}"))?;
    RerunEnqueuePolicy::new(
        EnqueueRetention::Period(days),
        true,
        chrono::Duration::hours(RERUN_RESERVATION_HOURS),
    )
    .map_err(|e| format!("RerunEnqueuePolicy::new failed: {e}"))
}

/// The kind and SQLSTATE text of a driver error, read by the product
/// adapter's own SQLSTATE rule (`CallerTransaction::sql_state`). Pure.
fn kind_of_sql_state(state: SqlStateOf) -> (TxErrorKind, Option<String>) {
    match state {
        SqlStateOf::Database(code) => {
            let lost = code.class() == CONNECTION_SQLSTATE_CLASS
                || SERVER_SHUTDOWN_SQLSTATES.contains(&code.as_str());
            let kind = if lost {
                TxErrorKind::Connection
            } else {
                TxErrorKind::Sql
            };
            (kind, Some(code.to_string()))
        }
        SqlStateOf::DatabaseCodeAbsent | SqlStateOf::DatabaseCodeMalformed => {
            (TxErrorKind::Sql, None)
        }
        SqlStateOf::ConnectionLost => (TxErrorKind::Connection, None),
        SqlStateOf::NotADatabaseError => (TxErrorKind::Driver, None),
    }
}

fn phase_error(phase: TxPhase, state: SqlStateOf, detail: String) -> TxPhaseError {
    let (kind, sqlstate) = kind_of_sql_state(state);
    TxPhaseError {
        phase,
        kind,
        sqlstate,
        detail,
    }
}

/// A failed connect: no connection exists, so every cause is a connection
/// error.
fn connect_error(detail: String) -> TxPhaseError {
    TxPhaseError {
        phase: TxPhase::Connect,
        kind: TxErrorKind::Connection,
        sqlstate: None,
        detail,
    }
}

fn sqlx_sql_state(error: &sqlx::Error) -> SqlStateOf {
    <SqlxCaller<'_, '_> as CallerTransaction>::sql_state(error)
}

fn tokio_pg_sql_state(error: &tokio_postgres::Error) -> SqlStateOf {
    <TokioPostgresCaller<'_, '_> as CallerTransaction>::sql_state(error)
}

/// The kind of a failed send in the caller's transaction: a failed statement
/// by its SQLSTATE, a handle that could not connect as a connection error,
/// every other error as a refusal of horsies. Pure.
fn send_in_error_kind<D, I>(error: &TaskSendInError<D, I>) -> (TxErrorKind, Option<String>) {
    match error {
        TaskSendInError::StatementFailed { sql_state, .. } => kind_of_sql_state(*sql_state),
        TaskSendInError::HandleConnectFailed(_) => (TxErrorKind::Connection, None),
        TaskSendInError::Suppressed
        | TaskSendInError::AsyncContext
        | TaskSendInError::ValidationFailed { .. }
        | TaskSendInError::PayloadTooLarge { .. }
        | TaskSendInError::AppDatabaseNotDeclared(_)
        | TaskSendInError::TransactionNotUsable { .. }
        | TaskSendInError::ReleaseLineNewer { .. }
        | TaskSendInError::ReleaseLineSuperseded { .. }
        | TaskSendInError::ReleaseLineNotYetAdvanced { .. }
        | TaskSendInError::ReleaseLineMigrationFailed { .. }
        | TaskSendInError::TransactionOnOtherDatabase { .. }
        | TaskSendInError::Refused { .. }
        | TaskSendInError::HorsiesSchemaMissing { .. }
        | TaskSendInError::ReleaseLineNotRead { .. }
        | TaskSendInError::RowRefused { .. } => (TxErrorKind::Refused, None),
    }
}

/// The kind of a failed rerun in the caller's transaction, by the rule of
/// [`send_in_error_kind`]. Pure.
fn rerun_in_error_kind<D, I>(error: &RerunInError<D, I>) -> (TxErrorKind, Option<String>) {
    match error {
        RerunInError::StatementFailed { sql_state, .. } => kind_of_sql_state(*sql_state),
        RerunInError::HandleConnectFailed(_) => (TxErrorKind::Connection, None),
        RerunInError::AsyncContext
        | RerunInError::AppDatabaseNotDeclared(_)
        | RerunInError::TransactionNotUsable { .. }
        | RerunInError::ValidationFailed { .. }
        | RerunInError::ReleaseLineNewer { .. }
        | RerunInError::ReleaseLineSuperseded { .. }
        | RerunInError::ReleaseLineNotYetAdvanced { .. }
        | RerunInError::ReleaseLineMigrationFailed { .. }
        | RerunInError::TransactionOnOtherDatabase { .. }
        | RerunInError::Refused { .. }
        | RerunInError::ClientFamilyMismatch { .. }
        | RerunInError::UnknownStoredFamily(_)
        | RerunInError::IdempotencyKeyRefused(_)
        | RerunInError::RetryCodeNotDeclared { .. }
        | RerunInError::TaskNotRegistered { .. }
        | RerunInError::HorsiesSchemaMissing { .. }
        | RerunInError::ReleaseLineNotRead { .. }
        | RerunInError::RowRefused { .. } => (TxErrorKind::Refused, None),
    }
}

fn send_phase_error(
    (kind, sqlstate): (TxErrorKind, Option<String>),
    detail: String,
) -> TxPhaseError {
    TxPhaseError {
        phase: TxPhase::SendIn,
        kind,
        sqlstate,
        detail,
    }
}

/// Run the send of `action` on `app_tx`: the command id text, or the typed
/// error of the send.
async fn run_tx_action<C: CallerTransaction>(
    built: &FaultApp,
    app_tx: &mut AppTransaction<'_, C>,
    action: &TxAction,
) -> Result<String, TxPhaseError> {
    match action {
        TxAction::SendIn {
            kind: SendInKind::L47,
            idempotency_key,
            label,
        } => built
            .l47_send_in_echo
            .send_in_with_options(
                app_tx,
                TaskSendOptions::new().idempotency_key(idempotency_key.clone()),
                fault_l47_send_in_echo::Input {
                    label: label.clone(),
                },
            )
            .await
            .map(|queued| queued.command_id().to_string())
            .map_err(|error| send_phase_error(send_in_error_kind(&error), format!("{error}"))),
        TxAction::SendIn {
            kind: SendInKind::L48SendIn,
            idempotency_key,
            label,
        } => built
            .l48_send_in_echo
            .send_in_with_options(
                app_tx,
                TaskSendOptions::new().idempotency_key(idempotency_key.clone()),
                fault_l48_send_in_echo::Input {
                    label: label.clone(),
                },
            )
            .await
            .map(|queued| queued.command_id().to_string())
            .map_err(|error| send_phase_error(send_in_error_kind(&error), format!("{error}"))),
        TxAction::RerunIn { command, policy } => {
            rerun::rerun_task_in(&built.app, app_tx, command, policy)
                .await
                .map(|queued| queued.command_id().to_string())
                .map_err(|error| send_phase_error(rerun_in_error_kind(&error), format!("{error}")))
        }
    }
}

/// After a queued send: write the ready marker and wait for the commit gate.
///
/// Errors: the marker could not be written (a ctl I/O failure).
async fn hold_at_gate(gate: &TxGate, command_id: &str) -> Result<GateStep, String> {
    match gate {
        TxGate::Ungated => Ok(GateStep::Released),
        TxGate::Gated {
            run_id,
            ready_marker,
            commit_gate,
            wait,
        } => {
            write_marker(
                run_id,
                ready_marker,
                &serde_json::json!({ "command_id": command_id }),
            )?;
            let released = wait_for_gate_async(run_id, commit_gate, wait.as_secs_f64()).await;
            Ok(if released {
                GateStep::Released
            } else {
                GateStep::NotReleased
            })
        }
    }
}

fn insert_order_sql(on_conflict: OnConflict) -> &'static str {
    match on_conflict {
        OnConflict::Fail => INSERT_ORDER_SQL,
        OnConflict::DoNothing => INSERT_ORDER_IF_ABSENT_SQL,
    }
}

/// One caller transaction on a sqlx pool of one connection. Every phase
/// error becomes a [`TxOutcome`]; dropping an open transaction rolls it back.
///
/// Errors: the ready marker could not be written.
async fn run_sqlx_tx(built: &FaultApp, request: &TxRequest) -> Result<TxOutcome, String> {
    let pool = match PgPoolOptions::new()
        .max_connections(1)
        .connect(&request.db_url)
        .await
    {
        Ok(pool) => pool,
        Err(error) => {
            return Ok(TxOutcome::NotOpened {
                error: connect_error(format!("{error}")),
            })
        }
    };
    let outcome = run_sqlx_tx_on(built, &pool, request).await;
    pool.close().await;
    outcome
}

async fn run_sqlx_tx_on(
    built: &FaultApp,
    pool: &sqlx::PgPool,
    request: &TxRequest,
) -> Result<TxOutcome, String> {
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            return Ok(TxOutcome::NotOpened {
                error: phase_error(TxPhase::Begin, sqlx_sql_state(&error), format!("{error}")),
            })
        }
    };
    if let OrderInsert::Insert {
        order_key,
        on_conflict,
    } = &request.order
    {
        if let Err(error) = sqlx::query(insert_order_sql(*on_conflict))
            .bind(order_key.as_str())
            .execute(&mut *tx)
            .await
        {
            return Ok(TxOutcome::NotOpened {
                error: phase_error(TxPhase::Insert, sqlx_sql_state(&error), format!("{error}")),
            });
        }
    }
    let sent = {
        let mut caller = SqlxCaller::new(&mut tx);
        let mut app_tx = AppTransaction::new(&mut caller, &built.core_db);
        run_tx_action(built, &mut app_tx, &request.action).await
    };
    let command_id = match sent {
        Ok(command_id) => command_id,
        Err(error) => return Ok(TxOutcome::SendNotQueued { error }),
    };
    match hold_at_gate(&request.gate, &command_id).await? {
        GateStep::Released => {}
        GateStep::NotReleased => return Ok(TxOutcome::GateNotReleased { command_id }),
    }
    Ok(match tx.commit().await {
        Ok(()) => TxOutcome::Committed { command_id },
        Err(error) => TxOutcome::CommitFailed {
            command_id,
            error: phase_error(TxPhase::Commit, sqlx_sql_state(&error), format!("{error}")),
        },
    })
}

/// One caller transaction on one tokio-postgres connection, by the rules of
/// [`run_sqlx_tx`].
///
/// Errors: the ready marker could not be written.
async fn run_tokio_pg_tx(built: &FaultApp, request: &TxRequest) -> Result<TxOutcome, String> {
    let (mut client, connection) =
        match tokio_postgres::connect(&request.db_url, tokio_postgres::NoTls).await {
            Ok(pair) => pair,
            Err(error) => {
                return Ok(TxOutcome::NotOpened {
                    error: connect_error(format!("{error}")),
                })
            }
        };
    let connection_task = tokio::spawn(connection);
    let outcome = run_tokio_pg_tx_on(built, &mut client, request).await;
    drop(client);
    // The connection task ends once the client is gone; its own result (a
    // reset socket after the fault) is not part of the outcome. The wait is
    // bounded; the process exits after the outcome either way.
    let _ = tokio::time::timeout(
        Duration::from_secs(TOKIO_PG_CONN_CLOSE_TIMEOUT_S),
        connection_task,
    )
    .await;
    outcome
}

async fn run_tokio_pg_tx_on(
    built: &FaultApp,
    client: &mut tokio_postgres::Client,
    request: &TxRequest,
) -> Result<TxOutcome, String> {
    let mut tx = match client.transaction().await {
        Ok(tx) => tx,
        Err(error) => {
            return Ok(TxOutcome::NotOpened {
                error: phase_error(
                    TxPhase::Begin,
                    tokio_pg_sql_state(&error),
                    format!("{error}"),
                ),
            })
        }
    };
    if let OrderInsert::Insert {
        order_key,
        on_conflict,
    } = &request.order
    {
        if let Err(error) = tx
            .execute(insert_order_sql(*on_conflict), &[order_key])
            .await
        {
            return Ok(TxOutcome::NotOpened {
                error: phase_error(
                    TxPhase::Insert,
                    tokio_pg_sql_state(&error),
                    format!("{error}"),
                ),
            });
        }
    }
    let sent = {
        let mut caller = TokioPostgresCaller::new(&mut tx);
        let mut app_tx = AppTransaction::new(&mut caller, &built.core_db);
        run_tx_action(built, &mut app_tx, &request.action).await
    };
    let command_id = match sent {
        Ok(command_id) => command_id,
        Err(error) => return Ok(TxOutcome::SendNotQueued { error }),
    };
    match hold_at_gate(&request.gate, &command_id).await? {
        GateStep::Released => {}
        GateStep::NotReleased => return Ok(TxOutcome::GateNotReleased { command_id }),
    }
    Ok(match tx.commit().await {
        Ok(()) => TxOutcome::Committed { command_id },
        Err(error) => TxOutcome::CommitFailed {
            command_id,
            error: phase_error(
                TxPhase::Commit,
                tokio_pg_sql_state(&error),
                format!("{error}"),
            ),
        },
    })
}

async fn run_caller_tx(built: &FaultApp, request: &TxRequest) -> Result<serde_json::Value, String> {
    let outcome = match request.driver {
        TxDriver::Sqlx => run_sqlx_tx(built, request).await?,
        TxDriver::TokioPostgres => run_tokio_pg_tx(built, request).await?,
    };
    serde_json::to_value(&outcome).map_err(|e| format!("json encode: {e}"))
}

/// `send-in-tx <driver> <db_url> <app_name> <task_kind> <order_key|->
/// <on_conflict_do_nothing> <idempotency_key> <label> <run_id>
/// <ready_marker|-> <commit_gate|-> <gate_wait_s|->`.
fn parse_send_in_tx(args: &[String]) -> Result<TxRequest, String> {
    let [driver, db_url, app_name, task_kind, order_key, on_conflict, idem_key, label, run_id, marker, gate, wait] =
        args
    else {
        return Err(format!("send-in-tx takes 12 arguments, got {}", args.len()));
    };
    Ok(TxRequest {
        driver: parse_tx_driver(driver)?,
        db_url: with_application_name(db_url, app_name),
        order: parse_order_insert(order_key, on_conflict)?,
        gate: parse_tx_gate(run_id, marker, gate, wait)?,
        action: TxAction::SendIn {
            kind: parse_send_in_kind(task_kind)?,
            idempotency_key: idempotency_key_arg(idem_key)?,
            label: label.clone(),
        },
    })
}

/// `rerun-in-tx <driver> <db_url> <app_name> <source_task_id> <order_key|->
/// <on_conflict_do_nothing> <idempotency_key> <run_id> <ready_marker|->
/// <commit_gate|-> <gate_wait_s|->`.
fn parse_rerun_in_tx(args: &[String]) -> Result<TxRequest, String> {
    let [driver, db_url, app_name, source_raw, order_key, on_conflict, idem_key, run_id, marker, gate, wait] =
        args
    else {
        return Err(format!(
            "rerun-in-tx takes 11 arguments, got {}",
            args.len()
        ));
    };
    let source_task_id = Uuid::parse_str(source_raw)
        .map_err(|e| format!("bad source_task_id {source_raw:?}: {e}"))?;
    Ok(TxRequest {
        driver: parse_tx_driver(driver)?,
        db_url: with_application_name(db_url, app_name),
        order: parse_order_insert(order_key, on_conflict)?,
        gate: parse_tx_gate(run_id, marker, gate, wait)?,
        action: TxAction::RerunIn {
            command: RerunCommand::new(source_task_id, None, Some(idem_key.clone())),
            policy: rerun_policy()?,
        },
    })
}

fn send_command_read(
    res: &CommandResult<TaskSendApplied<String, Infallible>, horsies::TaskSendRefused>,
) -> CommandRead {
    match res {
        CommandResult::NotRecorded => CommandRead::NotRecorded,
        CommandResult::Pending => CommandRead::Pending,
        CommandResult::Applied(TaskSendApplied::Enqueued(handle)) => CommandRead::TaskEnqueued {
            task_id: handle.task_id().to_string(),
        },
        CommandResult::Applied(TaskSendApplied::KeyReplayed(handle)) => {
            CommandRead::TaskKeyReplayed {
                task_id: handle.task_id().to_string(),
            }
        }
        CommandResult::Refused(refusal) => CommandRead::Refused {
            detail: format!("{refusal:?}"),
        },
    }
}

fn rerun_command_read(res: &CommandResult<RerunApplied, rerun::RerunRefused>) -> CommandRead {
    match res {
        CommandResult::NotRecorded => CommandRead::NotRecorded,
        CommandResult::Pending => CommandRead::Pending,
        CommandResult::Applied(RerunApplied::Enqueued {
            new_task_id,
            source_task_id,
            rerun_root_task_id,
        }) => CommandRead::RerunEnqueued {
            task_id: new_task_id.to_string(),
            source_task_id: source_task_id.to_string(),
            rerun_root_task_id: rerun_root_task_id.to_string(),
        },
        CommandResult::Applied(RerunApplied::KeyReplayed { existing_task_id }) => {
            CommandRead::RerunKeyReplayed {
                task_id: existing_task_id.to_string(),
            }
        }
        CommandResult::Refused(refusal) => CommandRead::Refused {
            detail: format!("{refusal:?}"),
        },
    }
}

async fn read_command(
    built: &FaultApp,
    cmd_kind: &str,
    cmd_text: &str,
) -> Result<CommandRead, String> {
    match cmd_kind {
        "l47" => match built.l47_send_in_echo.parse_command_id(cmd_text) {
            Ok(parsed) => built
                .app
                .command_result(&parsed)
                .await
                .map(|res| send_command_read(&res))
                .map_err(|e| format!("command_result(l47) failed: {e}")),
            Err(_) => Ok(CommandRead::NotParsed),
        },
        "l48_send_in" => match built.l48_send_in_echo.parse_command_id(cmd_text) {
            Ok(parsed) => built
                .app
                .command_result(&parsed)
                .await
                .map(|res| send_command_read(&res))
                .map_err(|e| format!("command_result(l48_send_in) failed: {e}")),
            Err(_) => Ok(CommandRead::NotParsed),
        },
        "l48_rerun" => match rerun::parse_rerun_command_id(cmd_text) {
            Ok(parsed) => built
                .app
                .command_result(&parsed)
                .await
                .map(|res| rerun_command_read(&res))
                .map_err(|e| format!("command_result(l48_rerun) failed: {e}")),
            Err(_) => Ok(CommandRead::NotParsed),
        },
        other => Err(format!("unknown cmd_kind {other:?}")),
    }
}

fn result_read<E: CustomErrorCode>(
    res: &Result<TaskOutcome<String, E>, horsies::ReadError>,
) -> ResultRead {
    match res {
        Ok(TaskOutcome::Succeeded(value)) => ResultRead::Succeeded {
            value: value.clone(),
        },
        Ok(TaskOutcome::Failed(error)) => ResultRead::Failed {
            error_code: error.code().as_str().to_owned(),
        },
        Err(error) => ResultRead::ReadError {
            detail: format!("{error}"),
        },
    }
}

async fn read_task_result(
    built: &FaultApp,
    task_kind: &str,
    raw_id: &str,
    wait_ms_raw: &str,
) -> Result<ResultRead, String> {
    let tid = Uuid::parse_str(raw_id).map_err(|e| format!("bad uuid {raw_id:?}: {e}"))?;
    let wait_ms: u64 = wait_ms_raw
        .parse()
        .map_err(|e| format!("bad wait_ms {wait_ms_raw:?}: {e}"))?;
    let limit = WaitLimit::Within(Duration::from_millis(wait_ms));
    match task_kind {
        "l47" | "l48_send_in" => Ok(result_read(
            &built.app.get_result::<String, Infallible>(tid, limit).await,
        )),
        "l48_rerun" => Ok(result_read(
            &built
                .app
                .get_result::<String, FaultTaskCode>(tid, limit)
                .await,
        )),
        other => Err(format!("unknown task_kind {other:?}")),
    }
}

/// The ids of every task named `task_name` in the default monitoring window,
/// page by page, at most [`LIST_TASK_IDS_MAX_PAGES`] pages.
///
/// Errors: a monitoring read failed, or the pages ran out before the list ended.
async fn list_task_ids(built: &FaultApp, task_name: &str) -> Result<Vec<String>, String> {
    let window = resolve_monitoring_window(None, None, None)
        .map_err(|e| format!("resolve_monitoring_window failed: {e}"))?;
    let filters = TaskFilters {
        task_names: vec![task_name.to_owned()],
        ..TaskFilters::default()
    };
    let mut ids: Vec<String> = Vec::new();
    let mut offset: i64 = 0;
    for _ in 0..LIST_TASK_IDS_MAX_PAGES {
        let query = TaskListQuery::new(window)
            .with_filters(filters.clone())
            .with_pagination(offset, MAX_TASK_PAGE_LIMIT)
            .map_err(|e| format!("list-task-ids pagination failed: {e}"))?;
        let page = monitoring::list_tasks(&built.app, &query)
            .await
            .map_err(|e| format!("list_tasks failed: {e}"))?;
        ids.extend(page.rows.iter().map(|row| row.task_id.to_string()));
        let read = i64::try_from(page.rows.len())
            .map_err(|e| format!("list-task-ids page length: {e}"))?;
        offset += read;
        if read == 0 || offset >= page.total {
            return Ok(ids);
        }
    }
    Err(format!(
        "list-task-ids {task_name:?}: more than {LIST_TASK_IDS_MAX_PAGES} pages of {MAX_TASK_PAGE_LIMIT}"
    ))
}
pub async fn run_ctl(built: &FaultApp, args: &[String]) -> Result<serde_json::Value, String> {
    match args {
        [cmd, timeout_raw] if cmd == "healthcheck" => {
            let timeout_s: f64 = timeout_raw
                .parse()
                .map_err(|e| format!("bad timeout_s {timeout_raw:?}: {e}"))?;
            let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(1.0));
            let mut last_err = String::new();
            while Instant::now() < deadline {
                match built.healthcheck.send(()).await {
                    Ok(handle) => {
                        let rem = deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_secs(HEALTHCHECK_WAIT_SLICE_S));
                        let limit =
                            WaitLimit::Within(rem.max(Duration::from_millis(HEALTHCHECK_WAIT_MIN_MS)));
                        match handle.get(limit).await {
                            Ok(TaskOutcome::Succeeded(_)) => {
                                return Ok(serde_json::json!({
                                    "task_id": handle.task_id().to_string()
                                }));
                            }
                            other => {
                                last_err = format!("{other:?}");
                            }
                        }
                    }
                    Err(e) => {
                        last_err = format!("{e}");
                    }
                }
                tokio::time::sleep(Duration::from_millis(HEALTHCHECK_POLL_MS)).await;
            }
            Err(format!("healthcheck timed out: {last_err}"))
        }
        [cmd, prefix, count_raw] if cmd == "send-echo" => {
            let count: usize = count_raw
                .parse()
                .map_err(|e| format!("bad count {count_raw:?}: {e}"))?;
            let ids = send_echo_parallel(&built.echo, prefix, count).await?;
            Ok(serde_json::json!({ "task_ids": ids }))
        }
        [cmd, run_id, ready_name, gate_name, prefix, count_raw] if cmd == "send-echo-gated" => {
            let count: usize = count_raw
                .parse()
                .map_err(|e| format!("bad count {count_raw:?}: {e}"))?;
            let _ = built
                .app
                .install_schema()
                .await
                .map_err(|e| format!("install_schema failed: {e}"))?;
            write_marker(run_id, ready_name, &serde_json::json!({ "ready": true }))?;
            if !wait_for_gate_async(run_id, gate_name, GATED_SEND_WAIT_S).await {
                return Err(format!("send-echo-gated timed out waiting for gate {gate_name:?}"));
            }
            let ids = send_echo_parallel(&built.echo, prefix, count).await?;
            Ok(serde_json::json!({ "task_ids": ids }))
        }
        [cmd, run_id, prefix, count_raw, sleep_raw] if cmd == "send-l3-start" => {
            let count: usize = count_raw
                .parse()
                .map_err(|e| format!("bad count {count_raw:?}: {e}"))?;
            let sleep_ms: u64 = sleep_raw
                .parse()
                .map_err(|e| format!("bad sleep_ms {sleep_raw:?}: {e}"))?;
            let ids =
                send_l3_start_parallel(&built.l3_start_probe, run_id, prefix, count, sleep_ms)
                    .await?;
            Ok(serde_json::json!({ "task_ids": ids }))
        }
        [cmd, run_id, ready_name, gate_name, prefix, count_raw, sleep_raw]
            if cmd == "send-l3-start-gated" =>
        {
            let count: usize = count_raw
                .parse()
                .map_err(|e| format!("bad count {count_raw:?}: {e}"))?;
            let sleep_ms: u64 = sleep_raw
                .parse()
                .map_err(|e| format!("bad sleep_ms {sleep_raw:?}: {e}"))?;
            let _ = built
                .app
                .install_schema()
                .await
                .map_err(|e| format!("install_schema failed: {e}"))?;
            write_marker(run_id, ready_name, &serde_json::json!({ "ready": true }))?;
            if !wait_for_gate_async(run_id, gate_name, GATED_SEND_WAIT_S).await {
                return Err(format!(
                    "send-l3-start-gated timed out waiting for gate {gate_name:?}"
                ));
            }
            let ids =
                send_l3_start_parallel(&built.l3_start_probe, run_id, prefix, count, sleep_ms)
                    .await?;
            Ok(serde_json::json!({ "task_ids": ids }))
        }
        [cmd, run_id, case_id, retryable_raw, hold_raw] if cmd == "send-l2" => {
            let retryable: bool = retryable_raw
                .parse()
                .map_err(|e| format!("bad retryable {retryable_raw:?}: {e}"))?;
            let hold_timeout_s: f64 = hold_raw
                .parse()
                .map_err(|e| format!("bad hold_timeout_s {hold_raw:?}: {e}"))?;
            let tid = if retryable {
                built
                    .l2_retryable
                    .send(fault_l2_finalize_retryable::Input {
                        run_id: run_id.clone(),
                        case_id: case_id.clone(),
                        hold_timeout_s,
                    })
                    .await
                    .map_err(|e| format!("send-l2 retryable failed: {e}"))?
                    .task_id()
            } else {
                built
                    .l2_once
                    .send(fault_l2_finalize_once::Input {
                        run_id: run_id.clone(),
                        case_id: case_id.clone(),
                        hold_timeout_s,
                    })
                    .await
                    .map_err(|e| format!("send-l2 once failed: {e}"))?
                    .task_id()
            };
            Ok(serde_json::json!({ "task_id": tid.to_string() }))
        }
        [cmd, run_id, case_id, mode, retryable_raw, hold_raw] if cmd == "send-l5" => {
            let retryable: bool = retryable_raw
                .parse()
                .map_err(|e| format!("bad retryable {retryable_raw:?}: {e}"))?;
            let hold_timeout_s: f64 = hold_raw
                .parse()
                .map_err(|e| format!("bad hold_timeout_s {hold_raw:?}: {e}"))?;
            let tid = match (mode.as_str(), retryable) {
                ("ISOLATED", true) => built
                    .l5_iso_retry
                    .send(fault_l5_zombie::Input {
                        run_id: run_id.clone(),
                        case_id: case_id.clone(),
                        hold_timeout_s,
                    })
                    .await
                    .map_err(|e| format!("send-l5 iso retry failed: {e}"))?
                    .task_id(),
                ("ISOLATED", false) => built
                    .l5_iso_default
                    .send(fault_l5_zombie_default_policy::Input {
                        run_id: run_id.clone(),
                        case_id: case_id.clone(),
                        hold_timeout_s,
                    })
                    .await
                    .map_err(|e| format!("send-l5 iso default failed: {e}"))?
                    .task_id(),
                ("SHARED_ASYNC", true) => built
                    .l5_shared_async
                    .send(fault_l5_zombie_shared_async::Input {
                        run_id: run_id.clone(),
                        case_id: case_id.clone(),
                        hold_timeout_s,
                    })
                    .await
                    .map_err(|e| format!("send-l5 shared_async failed: {e}"))?
                    .task_id(),
                ("SHARED_THREAD", true) => built
                    .l5_shared_thread
                    .send(fault_l5_zombie_shared_thread::Input {
                        run_id: run_id.clone(),
                        case_id: case_id.clone(),
                        hold_timeout_s,
                    })
                    .await
                    .map_err(|e| format!("send-l5 shared_thread failed: {e}"))?
                    .task_id(),
                _ => {
                    return Err(format!("unsupported send-l5 mode={mode} retryable={retryable}"));
                }
            };
            Ok(serde_json::json!({ "task_id": tid.to_string() }))
        }
        [cmd, rest @ ..] if cmd == "task-details" => {
            let mut out = Vec::with_capacity(rest.len());
            for raw_id in rest {
                let tid = Uuid::parse_str(raw_id)
                    .map_err(|e| format!("bad uuid {raw_id:?}: {e}"))?;
                let read = monitoring::get_task_detail(&built.app, tid)
                    .await
                    .map_err(|e| format!("get_task_detail({tid}) failed: {e}"))?;
                match read {
                    TaskDetailRead::Found(detail) => {
                        out.push(serde_json::to_value(normalize_detail(&detail))
                            .map_err(|e| format!("json encode: {e}"))?);
                    }
                    TaskDetailRead::NotFound(_) => {
                        out.push(serde_json::Value::Null);
                    }
                }
            }
            Ok(serde_json::Value::Array(out))
        }
        [cmd, timeout_raw, rest @ ..] if cmd == "wait-tasks" => {
            let timeout_s: f64 = timeout_raw
                .parse()
                .map_err(|e| format!("bad timeout_s {timeout_raw:?}: {e}"))?;
            let mut uuids = Vec::with_capacity(rest.len());
            for raw_id in rest {
                uuids.push(
                    Uuid::parse_str(raw_id).map_err(|e| format!("bad uuid {raw_id:?}: {e}"))?,
                );
            }
            let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(1.0));
            let mut settled: BTreeMap<Uuid, NormalizedTaskDetail> = BTreeMap::new();
            while settled.len() < uuids.len() && Instant::now() < deadline {
                for &tid in &uuids {
                    if settled.contains_key(&tid) {
                        continue;
                    }
                    if let Ok(TaskDetailRead::Found(detail)) =
                        monitoring::get_task_detail(&built.app, tid).await
                    {
                        if is_terminal_status(&detail.task_row.status) {
                            settled.insert(tid, normalize_detail(&detail));
                        }
                    }
                }
                if settled.len() < uuids.len() {
                    tokio::time::sleep(Duration::from_millis(WAIT_TASKS_POLL_MS)).await;
                }
            }
            if settled.len() < uuids.len() {
                return Err(format!(
                    "wait-tasks timed out after {timeout_s}s: {}/{} terminal",
                    settled.len(),
                    uuids.len()
                ));
            }
            let ordered: Vec<NormalizedTaskDetail> = uuids
                .iter()
                .filter_map(|tid| settled.get(tid).cloned())
                .collect();
            serde_json::to_value(ordered).map_err(|e| format!("json encode: {e}"))
        }
        [cmd, hostname, since_raw, timeout_raw] if cmd == "wait-worker-state" => {
            let since_epoch_s: f64 = since_raw
                .parse()
                .map_err(|e| format!("bad since_epoch_s {since_raw:?}: {e}"))?;
            let timeout_s: f64 = timeout_raw
                .parse()
                .map_err(|e| format!("bad timeout_s {timeout_raw:?}: {e}"))?;
            let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(1.0));
            let mut last_err = String::new();
            while Instant::now() < deadline {
                match built.app.list_worker_states().await {
                    Ok(states) => {
                        for state in states {
                            let snap_s = state.snapshot_at.timestamp() as f64
                                + (f64::from(state.snapshot_at.timestamp_subsec_nanos()) / 1e9);
                            if state.hostname == *hostname && snap_s >= since_epoch_s {
                                return Ok(serde_json::json!({
                                    "worker_id": state.worker_id,
                                    "hostname": state.hostname,
                                }));
                            }
                        }
                    }
                    Err(e) => {
                        last_err = format!("{e}");
                    }
                }
                tokio::time::sleep(Duration::from_millis(WORKER_STATE_POLL_MS)).await;
            }
            Err(format!(
                "worker state for hostname={hostname:?} not published within {timeout_s}s: {last_err}"
            ))
        }
        [cmd, task_name] if cmd == "list-task-ids" => {
            let ids = list_task_ids(built, task_name).await?;
            Ok(serde_json::json!({ "task_ids": ids }))
        }
        [cmd, run_id, case_id, label] if cmd == "send-l48-rerun-source" => {
            let handle = built
                .l48_rerun_source
                .send(fault_l48_rerun_source::Input {
                    run_id: run_id.clone(),
                    case_id: case_id.clone(),
                    label: label.clone(),
                })
                .await
                .map_err(|e| format!("send-l48-rerun-source failed: {e}"))?;
            Ok(serde_json::json!({ "task_id": handle.task_id().to_string() }))
        }
        [cmd, task_kind, idem_key, label] if cmd == "send-echo-keyed" => {
            let opts = TaskSendOptions::new().idempotency_key(
                IdempotencyKey::new(idem_key)
                    .map_err(|e| format!("bad idempotency_key {idem_key:?}: {e}"))?,
            );
            let tid = match task_kind.as_str() {
                "l47" => built
                    .l47_send_in_echo
                    .send_with_options(opts, fault_l47_send_in_echo::Input { label: label.clone() })
                    .await
                    .map_err(|e| format!("send-echo-keyed l47 failed: {e}"))?
                    .task_id(),
                "l48_send_in" => built
                    .l48_send_in_echo
                    .send_with_options(opts, fault_l48_send_in_echo::Input { label: label.clone() })
                    .await
                    .map_err(|e| format!("send-echo-keyed l48_send_in failed: {e}"))?
                    .task_id(),
                other => return Err(format!("unknown task_kind {other:?}")),
            };
            Ok(serde_json::json!({ "task_id": tid.to_string() }))
        }
        [cmd, task_kind, raw_id, wait_ms_raw] if cmd == "task-result" => {
            let read = read_task_result(built, task_kind, raw_id, wait_ms_raw).await?;
            serde_json::to_value(&read).map_err(|e| format!("json encode: {e}"))
        }
        [cmd, cmd_kind, cmd_text] if cmd == "command-result" => {
            let read = read_command(built, cmd_kind, cmd_text).await?;
            serde_json::to_value(&read).map_err(|e| format!("json encode: {e}"))
        }
        [cmd, rest @ ..] if cmd == "send-in-tx" => run_caller_tx(built, &parse_send_in_tx(rest)?).await,
        [cmd, rest @ ..] if cmd == "rerun-in-tx" => {
            run_caller_tx(built, &parse_rerun_in_tx(rest)?).await
        }
        _ => Err(format!("unknown ctl args: {args:?}")),
    }
}

#[cfg(test)]
mod caller_tx_tests {
    use super::*;

    fn database_state(code: &str) -> SqlStateOf {
        SqlStateOf::Database(horsies::SqlStateCode::parse(code).expect("valid SQLSTATE"))
    }

    fn statement_failed(state: SqlStateOf) -> TaskSendInError<std::io::Error, String> {
        TaskSendInError::StatementFailed {
            database: horsies::AppDatabaseName::parse(APP_DB_NAME).expect("valid name"),
            sql_state: state,
            driver_error: std::io::Error::from(ErrorKind::ConnectionReset),
        }
    }

    #[test]
    fn kind_of_sql_state_names_each_state() {
        assert_eq!(
            kind_of_sql_state(database_state("08006")),
            (TxErrorKind::Connection, Some("08006".to_owned()))
        );
        assert_eq!(
            kind_of_sql_state(database_state("23505")),
            (TxErrorKind::Sql, Some("23505".to_owned()))
        );
        assert_eq!(
            kind_of_sql_state(database_state("57P01")),
            (TxErrorKind::Connection, Some("57P01".to_owned()))
        );
        assert_eq!(
            kind_of_sql_state(database_state("57014")),
            (TxErrorKind::Sql, Some("57014".to_owned()))
        );
        assert_eq!(
            kind_of_sql_state(SqlStateOf::DatabaseCodeAbsent),
            (TxErrorKind::Sql, None)
        );
        assert_eq!(
            kind_of_sql_state(SqlStateOf::DatabaseCodeMalformed),
            (TxErrorKind::Sql, None)
        );
        assert_eq!(
            kind_of_sql_state(SqlStateOf::ConnectionLost),
            (TxErrorKind::Connection, None)
        );
        assert_eq!(
            kind_of_sql_state(SqlStateOf::NotADatabaseError),
            (TxErrorKind::Driver, None)
        );
    }

    #[test]
    fn sqlx_errors_follow_the_adapter_rule() {
        let reset = sqlx::Error::Io(std::io::Error::from(ErrorKind::ConnectionReset));
        assert_eq!(
            kind_of_sql_state(sqlx_sql_state(&reset)).0,
            TxErrorKind::Connection
        );
        let protocol = sqlx::Error::Protocol("unexpected message".to_owned());
        assert_eq!(
            kind_of_sql_state(sqlx_sql_state(&protocol)).0,
            TxErrorKind::Driver
        );
        assert_eq!(
            kind_of_sql_state(sqlx_sql_state(&sqlx::Error::PoolTimedOut)).0,
            TxErrorKind::Driver
        );
        assert_eq!(
            kind_of_sql_state(sqlx_sql_state(&sqlx::Error::PoolClosed)).0,
            TxErrorKind::Driver
        );
    }

    #[test]
    fn tokio_postgres_error_without_code_or_closed_connection_is_a_driver_error() {
        // `__private_api_timeout` is doc-hidden; it exists in the `=0.7.18` pin.
        let timeout = tokio_postgres::Error::__private_api_timeout();
        assert_eq!(
            kind_of_sql_state(tokio_pg_sql_state(&timeout)).0,
            TxErrorKind::Driver
        );
    }

    #[test]
    fn send_in_errors_classify_by_statement_state_and_refusal() {
        assert_eq!(
            send_in_error_kind(&statement_failed(SqlStateOf::ConnectionLost)),
            (TxErrorKind::Connection, None)
        );
        assert_eq!(
            send_in_error_kind(&statement_failed(database_state("08003"))),
            (TxErrorKind::Connection, Some("08003".to_owned()))
        );
        assert_eq!(
            send_in_error_kind(&statement_failed(database_state("42P01"))),
            (TxErrorKind::Sql, Some("42P01".to_owned()))
        );
        assert_eq!(
            send_in_error_kind(&TaskSendInError::<std::io::Error, String>::Suppressed),
            (TxErrorKind::Refused, None)
        );
    }

    #[test]
    fn rerun_in_errors_classify_by_statement_state_and_refusal() {
        let failed = RerunInError::<std::io::Error, String>::StatementFailed {
            database: horsies::AppDatabaseName::parse(APP_DB_NAME).expect("valid name"),
            sql_state: SqlStateOf::ConnectionLost,
            driver_error: std::io::Error::from(ErrorKind::BrokenPipe),
        };
        assert_eq!(
            rerun_in_error_kind(&failed),
            (TxErrorKind::Connection, None)
        );
        assert_eq!(
            rerun_in_error_kind(&RerunInError::<std::io::Error, String>::AsyncContext),
            (TxErrorKind::Refused, None)
        );
    }

    #[test]
    fn gate_arguments_are_all_absent_or_all_given() {
        assert_eq!(parse_tx_gate("r", "-", "-", "-"), Ok(TxGate::Ungated));
        assert_eq!(
            parse_tx_gate("r", "open.json", "go", "45"),
            Ok(TxGate::Gated {
                run_id: "r".to_owned(),
                ready_marker: "open.json".to_owned(),
                commit_gate: "go".to_owned(),
                wait: Duration::from_secs(45),
            })
        );
        assert!(parse_tx_gate("r", "open.json", "-", "45").is_err());
        assert!(parse_tx_gate("r", "-", "go", "-").is_err());
        assert!(parse_tx_gate("r", "open.json", "go", "-").is_err());
        assert!(parse_tx_gate("r", "open.json", "go", "0").is_err());
        assert!(parse_tx_gate("r", "open.json", "go", "-3").is_err());
        assert!(parse_tx_gate("r", "open.json", "go", "soon").is_err());
    }

    #[test]
    fn order_arguments_parse_to_skip_or_insert() {
        assert_eq!(parse_order_insert("-", "false"), Ok(OrderInsert::Skip));
        assert_eq!(
            parse_order_insert("k1", "true"),
            Ok(OrderInsert::Insert {
                order_key: "k1".to_owned(),
                on_conflict: OnConflict::DoNothing,
            })
        );
        assert_eq!(
            parse_order_insert("k1", "false"),
            Ok(OrderInsert::Insert {
                order_key: "k1".to_owned(),
                on_conflict: OnConflict::Fail,
            })
        );
        assert!(parse_order_insert("k1", "maybe").is_err());
        assert!(parse_tx_driver("diesel").is_err());
        assert!(parse_send_in_kind("l49").is_err());
    }

    #[test]
    fn send_in_tx_takes_exactly_twelve_arguments() {
        let short: Vec<String> = ["sqlx", "postgresql://h/db"].map(str::to_owned).to_vec();
        assert!(parse_send_in_tx(&short).is_err());
        let full: Vec<String> = [
            "sqlx",
            "postgresql://h/db?application_name=old",
            "fault_app",
            "l47",
            "order-1",
            "false",
            "key-1",
            "label-1",
            "run-1",
            "-",
            "-",
            "-",
        ]
        .map(str::to_owned)
        .to_vec();
        let request = parse_send_in_tx(&full).expect("valid arguments");
        assert_eq!(request.driver, TxDriver::Sqlx);
        assert_eq!(
            request.db_url,
            "postgresql://h/db?application_name=fault_app"
        );
        assert_eq!(request.gate, TxGate::Ungated);
    }

    #[test]
    fn outcome_json_has_the_shape_the_harness_parses() {
        let commit_failed = TxOutcome::CommitFailed {
            command_id: "c1".to_owned(),
            error: TxPhaseError {
                phase: TxPhase::Commit,
                kind: TxErrorKind::Connection,
                sqlstate: None,
                detail: "reset".to_owned(),
            },
        };
        assert_eq!(
            serde_json::to_value(&commit_failed).expect("encodes"),
            serde_json::json!({
                "outcome": "commit_failed",
                "command_id": "c1",
                "error": {"phase": "commit", "kind": "connection", "sqlstate": null, "detail": "reset"},
            })
        );
        let not_opened = TxOutcome::NotOpened {
            error: TxPhaseError {
                phase: TxPhase::Insert,
                kind: TxErrorKind::Sql,
                sqlstate: Some("23505".to_owned()),
                detail: "duplicate".to_owned(),
            },
        };
        assert_eq!(
            serde_json::to_value(&not_opened).expect("encodes"),
            serde_json::json!({
                "outcome": "not_opened",
                "error": {"phase": "insert", "kind": "sql", "sqlstate": "23505", "detail": "duplicate"},
            })
        );
        assert_eq!(
            serde_json::to_value(TxOutcome::Committed {
                command_id: "c2".to_owned()
            })
            .expect("encodes"),
            serde_json::json!({"outcome": "committed", "command_id": "c2"})
        );
        assert_eq!(
            serde_json::to_value(TxOutcome::GateNotReleased {
                command_id: "c3".to_owned()
            })
            .expect("encodes"),
            serde_json::json!({"outcome": "gate_not_released", "command_id": "c3"})
        );
        assert_eq!(
            serde_json::to_value(CommandRead::NotParsed).expect("encodes"),
            serde_json::json!({"kind": "not_parsed"})
        );
        assert_eq!(
            serde_json::to_value(CommandRead::RerunEnqueued {
                task_id: "t".to_owned(),
                source_task_id: "s".to_owned(),
                rerun_root_task_id: "r".to_owned(),
            })
            .expect("encodes"),
            serde_json::json!({
                "kind": "rerun_enqueued",
                "task_id": "t",
                "source_task_id": "s",
                "rerun_root_task_id": "r",
            })
        );
        assert_eq!(
            serde_json::to_value(ResultRead::Failed {
                error_code: "E".to_owned()
            })
            .expect("encodes"),
            serde_json::json!({"kind": "failed", "error_code": "E"})
        );
    }

    #[test]
    fn rerun_policy_is_thirty_days_kept_input_one_day_reservation() {
        let policy = rerun_policy().expect("valid policy");
        let expected = RerunEnqueuePolicy::new(
            EnqueueRetention::Period(
                RetentionDays::parse_period(chrono::Duration::days(30)).expect("30 days"),
            ),
            true,
            chrono::Duration::hours(24),
        )
        .expect("valid policy");
        assert_eq!(policy, expected);
    }
}
