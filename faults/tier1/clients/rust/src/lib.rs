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
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use horsies::monitoring::{
    self, AttemptClaimsInfo, AttemptFinalizingInfo, AttemptPhasesInfo, AttemptRecordedByInfo,
    TaskDetail, TaskDetailRead,
};
use horsies::{
    blocking_task, task, AppConfig, ByteSize, ChildPreload, CustomErrorCode, Horsies,
    IsolatedChildren, KeyHorizon, OutageTolerance, RecoveryConfig, RetryPolicy, SchemaMode,
    SessionDatabase, SharedAsyncChildren, SharedThreadChildren, TaskError, TaskFunction,
    TaskOutcome, TaskRuntime, WaitLimit, WorkerProfile,
};
use serde::{Deserialize, Serialize};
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
const WAIT_TASKS_POLL_MS: u64 = 100;
const WORKER_STATE_POLL_MS: u64 = 200;
/// Matches Python `faults/tier1/app/instance.py::L5_SHARED_TIMEOUT_MS` (600 s),
/// strictly exceeding the `default-bounds` L5 hold window (420 s).
pub const L5_SHARED_TIMEOUT_MS: u64 = 600_000;

#[derive(Debug, Clone, PartialEq, CustomErrorCode)]
pub enum FaultTaskCode {
    RuntimeMissing,
    ExternalStoreError,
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
    let healthcheck = fault_healthcheck::register(&mut app).map_err(|e| e.to_string())?;
    let echo = fault_echo::register(&mut app).map_err(|e| e.to_string())?;
    let l3_start_probe = fault_l3_start_probe::register(&mut app).map_err(|e| e.to_string())?;
    let l2_once = fault_l2_finalize_once::register(&mut app).map_err(|e| e.to_string())?;
    let l2_retryable = fault_l2_finalize_retryable::register(&mut app).map_err(|e| e.to_string())?;
    let l5_iso_retry = fault_l5_zombie::register(&mut app).map_err(|e| e.to_string())?;
    let l5_iso_default = fault_l5_zombie_default_policy::register(&mut app).map_err(|e| e.to_string())?;
    let l5_shared_async = fault_l5_zombie_shared_async::register(&mut app).map_err(|e| e.to_string())?;
    let l5_shared_thread = fault_l5_zombie_shared_thread::register(&mut app).map_err(|e| e.to_string())?;

    Ok(FaultApp {
        app,
        healthcheck,
        echo,
        l3_start_probe,
        l2_once,
        l2_retryable,
        l5_iso_retry,
        l5_iso_default,
        l5_shared_async,
        l5_shared_thread,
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
        _ => Err(format!("unknown ctl args: {args:?}")),
    }
}
