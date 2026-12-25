//! Rust worker app and control CLI for the Tier 1 fault harness (L15, L37, L47, L48).

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use horsies::blocking::Attempt as BlockingAttempt;
use horsies::{
    AnyHeldCall, Attempt, AttemptEnd, AttemptFacts, AttemptStop, BlockingTask, BuiltInCode, Client,
    CommandOutcome, Config, Database, Definitions, EndedBy, Execution, HeldAnswer, HorsiesError,
    InvalidConfig, IsolatedProcesses, KeyedSendOutcome, KeyedSent, NoError, Once, Origin,
    OutboxTransaction, Reason, ReasonCode, Retry, RunEndKind, RunId, SendHeld, SendOutcome,
    SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, Task, TaskRunFacts, TaskRunId,
    TaskRunRef, TaskRunState, TaskRunStateCode, TaskSpec, Telemetry, WaitAnswer, WaitError, Worker,
};
use horsies_core::text_forms::{TaskRunIdText, TextFormError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tokio_postgres::NoTls;
use uuid::Uuid;

const DEFAULT_DB_URL: &str = "postgresql://horsies:horsies@postgres:5432/horsies_faults_rust?application_name=fault_rust_default";
const DEFAULT_SHARED_DIR: &str = "/fault-shared";
const GATE_POLL_MS: u64 = 20;
const HEALTHCHECK_WAIT_SLICE_S: u64 = 5;
const HEALTHCHECK_WAIT_MIN_MS: u64 = 500;
const HEALTHCHECK_POLL_MS: u64 = 250;
const GATED_SEND_WAIT_S: f64 = 30.0;
const TOKIO_PG_CONN_CLOSE_TIMEOUT_S: u64 = 5;
const WAIT_TASKS_POLL_MS: u64 = 100;
const WORKER_STATE_POLL_MS: u64 = 200;
const RERUN_KEEP_S: u64 = 24 * 3_600;
/// Matches Python faults/tier1/app/instance.py::L5_SHARED_TIMEOUT_MS (600 s).
pub const L5_SHARED_TIMEOUT_MS: u64 = 600_000;

#[derive(Debug, Clone, Serialize, Deserialize, HorsiesError)]
pub enum FaultError {
    #[horsies(code = "EXTERNAL_STORE_ERROR")]
    ExternalStoreError { message: String },
    #[horsies(code = "L48_SEED_FAILURE")]
    L48SeedFailure { message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttemptOutcomePayload {
    pub task_id: String,
    pub attempt: u32,
    pub fencing_token: u64,
    pub fenced_committed: bool,
    pub case_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmptyInput {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LabelInput {
    pub label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct L3StartProbeInput {
    pub run_id: String,
    pub label: String,
    pub sleep_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct L2L5Input {
    pub run_id: String,
    pub case_id: String,
    pub hold_timeout_s: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerunSourceInput {
    pub run_id: String,
    pub case_id: String,
    pub label: String,
}

fn shared_dir() -> PathBuf {
    PathBuf::from(
        std::env::var("FAULT_SHARED_DIR").unwrap_or_else(|_| DEFAULT_SHARED_DIR.to_owned()),
    )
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

fn task_id_uuid(id: &TaskRunId) -> String {
    match TaskRunIdText::parse(&id.to_string()) {
        Ok(parsed) => parsed.0.to_string(),
        Err(_) => id.to_string(),
    }
}

fn task_run_id_from_raw(raw: &str) -> Result<TaskRunId, String> {
    let uuid = Uuid::parse_str(raw).map_err(|e| format!("bad task id {raw:?}: {e}"))?;
    let text = TaskRunIdText(uuid)
        .to_text()
        .map_err(|e: TextFormError| format!("task id text: {e}"))?;
    text.parse::<TaskRunId>()
        .map_err(|e| format!("task id parse: {e}"))
}

fn write_marker(run_id: &str, filename: &str, payload: &Value) -> Result<(), String> {
    let dir = shared_dir().join(run_id);
    fs::create_dir_all(&dir).map_err(|e| format!("create_dir_all {}: {e}", dir.display()))?;
    let target = dir.join(filename);
    let tmp = dir.join(format!(".{filename}.{}.tmp", std::process::id()));
    let text = serde_json::to_string(payload).map_err(|e| format!("json encode: {e}"))?;
    fs::write(&tmp, text).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    fs::rename(&tmp, &target)
        .map_err(|e| format!("rename {} -> {}: {e}", tmp.display(), target.display()))
}

fn append_marker_jsonl(run_id: &str, filename: &str, payload: &Value) -> Result<(), String> {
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
    let (client, connection) = tokio_postgres::connect(&url, NoTls)
        .await
        .map_err(|e| format!("direct pg connect failed: {e}"))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

async fn acquire_external_fence(task_id: String, attempt: i32, token: i32) -> Result<bool, String> {
    let client = connect_direct_pg().await?;
    let id = Uuid::parse_str(&task_id).map_err(|e| format!("task id {task_id:?}: {e}"))?;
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
            &[&id, &token, &attempt, &host],
        )
        .await
        .map_err(|e| format!("acquire_external_fence failed: {e}"))?;
    Ok(rows == 1)
}

async fn commit_external_fenced(
    task_id: &str,
    attempt: i32,
    token: i32,
    case_id: &str,
) -> Result<bool, String> {
    let mut client = connect_direct_pg().await?;
    let id = Uuid::parse_str(task_id).map_err(|e| format!("task id {task_id:?}: {e}"))?;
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
            &[&attempt, &id, &token],
        )
        .await
        .map_err(|e| format!("update fault_fenced_state failed: {e}"))?;
    let committed = if updated == 1 {
        tx.execute(
            "INSERT INTO fault_fenced_committed (
                task_id, attempt, fencing_token, case_id, worker_host, written_at
             )
             VALUES ($1, $2, $3, $4, $5, NOW())",
            &[&id, &attempt, &token, &case_id, &host],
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
            &[&id, &attempt, &token, &case_id, &host],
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

async fn record_unfenced_write(
    task_id: &str,
    attempt: i32,
    case_id: &str,
    note: &str,
) -> Result<(), String> {
    let client = connect_direct_pg().await?;
    let id = Uuid::parse_str(task_id).map_err(|e| format!("task id {task_id:?}: {e}"))?;
    let host = hostname_str();
    client
        .execute(
            "INSERT INTO fault_unfenced_writes (
                task_id, attempt, case_id, note, worker_host, written_at
             )
             VALUES ($1, $2, $3, $4, $5, NOW())",
            &[&id, &attempt, &case_id, &note, &host],
        )
        .await
        .map_err(|e| format!("record_unfenced_write failed: {e}"))?;
    Ok(())
}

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

fn to_i32(value: u64, field: &str) -> Result<i32, FaultError> {
    i32::try_from(value).map_err(|e| FaultError::ExternalStoreError {
        message: format!("{field}={value} exceeds PostgreSQL INT4 range: {e}"),
    })
}

fn l2_l5_retry() -> Retry<FaultError> {
    Retry::fixed(2, Duration::from_secs(1)).on_built_in(&[BuiltInCode::AttemptLostWithWorker])
}

// ---------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------

pub struct FaultHealthcheck;

#[horsies::task]
impl Task for FaultHealthcheck {
    const NAME: &'static str = "fault_healthcheck";
    type Input = EmptyInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    async fn run(_attempt: Attempt, _input: EmptyInput) -> Result<String, AttemptStop<NoError>> {
        Ok("ok".to_owned())
    }
}

pub struct FaultEcho;

#[horsies::task]
impl Task for FaultEcho {
    const NAME: &'static str = "fault_echo";
    type Input = LabelInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    async fn run(_attempt: Attempt, input: LabelInput) -> Result<String, AttemptStop<NoError>> {
        Ok(input.label)
    }
}

pub struct FaultL3StartProbe;

#[horsies::task]
impl horsies::BlockingTask for FaultL3StartProbe {
    const NAME: &'static str = "fault_l3_start_probe";
    type Input = L3StartProbeInput;
    type Output = String;
    type Error = FaultError;

    fn spec() -> horsies::BlockingTaskSpec<Self> {
        horsies::BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    fn run(
        attempt: BlockingAttempt,
        input: L3StartProbeInput,
    ) -> Result<String, AttemptStop<FaultError>> {
        let task_id = task_id_uuid(attempt.run());
        append_marker_jsonl(
            &input.run_id,
            &format!("body_{task_id}.jsonl"),
            &json!({
                "task_id": task_id,
                "label": input.label,
                "attempt": attempt.number(),
                "fencing_token": attempt.fencing_token(),
                "pid": std::process::id(),
                "ppid": current_ppid(),
                "ts_wall": wall_epoch_s(),
            }),
        )
        .map_err(|e| FaultError::ExternalStoreError { message: e })?;
        if input.sleep_ms > 0 {
            std::thread::sleep(Duration::from_millis(input.sleep_ms));
        }
        Ok(input.label)
    }
}

fn run_l2_body_sync(
    rt: &BlockingAttempt,
    run_id: &str,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, FaultError> {
    let task_id = task_id_uuid(rt.run());
    let attempt = rt.number();
    let token = rt.fencing_token();
    let attempt_i32 = to_i32(u64::from(attempt), "attempt")?;
    let token_i32 = to_i32(token, "fencing_token")?;

    block_on_isolated_thread(acquire_external_fence(
        task_id.clone(),
        attempt_i32,
        token_i32,
    ))
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_ready.json"),
        &json!({
            "task_id": task_id,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ppid": current_ppid(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    if attempt == 1 {
        let _ = wait_for_gate_sync(run_id, &format!("{case_id}_go_1"), hold_timeout_s);
    }

    let case_id_c = case_id.clone();
    let task_id_c = task_id.clone();
    let committed = block_on_isolated_thread(async move {
        commit_external_fenced(&task_id_c, attempt_i32, token_i32, &case_id_c).await
    })
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let case_id_c2 = case_id.clone();
    let task_id_c2 = task_id.clone();
    let note = format!("l2_attempt_{attempt}");
    block_on_isolated_thread(async move {
        record_unfenced_write(&task_id_c2, attempt_i32, &case_id_c2, &note).await
    })
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_returning.json"),
        &json!({
            "task_id": task_id,
            "attempt": attempt,
            "fencing_token": token,
            "fenced_committed": committed,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    Ok(AttemptOutcomePayload {
        task_id,
        attempt,
        fencing_token: token,
        fenced_committed: committed,
        case_id,
    })
}

pub struct FaultL2FinalizeOnce;

#[horsies::task]
impl horsies::BlockingTask for FaultL2FinalizeOnce {
    const NAME: &'static str = "fault_l2_finalize_once";
    type Input = L2L5Input;
    type Output = AttemptOutcomePayload;
    type Error = FaultError;

    fn spec() -> horsies::BlockingTaskSpec<Self> {
        horsies::BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    fn run(
        attempt: BlockingAttempt,
        input: L2L5Input,
    ) -> Result<AttemptOutcomePayload, AttemptStop<FaultError>> {
        run_l2_body_sync(&attempt, &input.run_id, input.case_id, input.hold_timeout_s)
            .map_err(Into::into)
    }
}

pub struct FaultL2FinalizeRetryable;

#[horsies::task]
impl horsies::BlockingTask for FaultL2FinalizeRetryable {
    const NAME: &'static str = "fault_l2_finalize_retryable";
    type Input = L2L5Input;
    type Output = AttemptOutcomePayload;
    type Error = FaultError;

    fn spec() -> horsies::BlockingTaskSpec<Self> {
        horsies::BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .retry(l2_l5_retry())
    }

    fn run(
        attempt: BlockingAttempt,
        input: L2L5Input,
    ) -> Result<AttemptOutcomePayload, AttemptStop<FaultError>> {
        run_l2_body_sync(&attempt, &input.run_id, input.case_id, input.hold_timeout_s)
            .map_err(Into::into)
    }
}

fn run_l5_sync_body(
    rt: &BlockingAttempt,
    run_id: &str,
    case_id: String,
    hold_timeout_s: f64,
    mode_tag: &str,
) -> Result<AttemptOutcomePayload, FaultError> {
    let task_id = task_id_uuid(rt.run());
    let attempt = rt.number();
    let token = rt.fencing_token();
    let attempt_i32 = to_i32(u64::from(attempt), "attempt")?;
    let token_i32 = to_i32(token, "fencing_token")?;

    block_on_isolated_thread(acquire_external_fence(
        task_id.clone(),
        attempt_i32,
        token_i32,
    ))
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let thread_name = std::thread::current()
        .name()
        .unwrap_or("unnamed")
        .to_owned();
    let has_running_loop = tokio::runtime::Handle::try_current().is_ok();
    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_entered.json"),
        &json!({
            "task_id": task_id,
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
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let _ = wait_for_gate_sync(
        run_id,
        &format!("{case_id}_go_attempt_{attempt}"),
        hold_timeout_s,
    );

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_resumed.json"),
        &json!({
            "task_id": task_id,
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let l5_case = format!("l5:{case_id}");
    let l5_case_c = l5_case.clone();
    let task_id_c = task_id.clone();
    let committed = block_on_isolated_thread(async move {
        commit_external_fenced(&task_id_c, attempt_i32, token_i32, &l5_case_c).await
    })
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let task_id_c2 = task_id.clone();
    let note = format!("zombie_attempt_{attempt}");
    block_on_isolated_thread(async move {
        record_unfenced_write(&task_id_c2, attempt_i32, &l5_case, &note).await
    })
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_finished.json"),
        &json!({
            "task_id": task_id,
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "fenced_committed": committed,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    Ok(AttemptOutcomePayload {
        task_id,
        attempt,
        fencing_token: token,
        fenced_committed: committed,
        case_id,
    })
}

pub struct FaultL5Zombie;

#[horsies::task]
impl horsies::BlockingTask for FaultL5Zombie {
    const NAME: &'static str = "fault_l5_zombie";
    type Input = L2L5Input;
    type Output = AttemptOutcomePayload;
    type Error = FaultError;

    fn spec() -> horsies::BlockingTaskSpec<Self> {
        horsies::BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .retry(l2_l5_retry())
    }

    fn run(
        attempt: BlockingAttempt,
        input: L2L5Input,
    ) -> Result<AttemptOutcomePayload, AttemptStop<FaultError>> {
        run_l5_sync_body(
            &attempt,
            &input.run_id,
            input.case_id,
            input.hold_timeout_s,
            "ISOLATED",
        )
        .map_err(Into::into)
    }
}

pub struct FaultL5ZombieDefaultPolicy;

#[horsies::task]
impl horsies::BlockingTask for FaultL5ZombieDefaultPolicy {
    const NAME: &'static str = "fault_l5_zombie_default_policy";
    type Input = L2L5Input;
    type Output = AttemptOutcomePayload;
    type Error = FaultError;

    fn spec() -> horsies::BlockingTaskSpec<Self> {
        horsies::BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    fn run(
        attempt: BlockingAttempt,
        input: L2L5Input,
    ) -> Result<AttemptOutcomePayload, AttemptStop<FaultError>> {
        run_l5_sync_body(
            &attempt,
            &input.run_id,
            input.case_id,
            input.hold_timeout_s,
            "ISOLATED",
        )
        .map_err(Into::into)
    }
}

async fn run_l5_async_body(
    rt: &Attempt,
    run_id: &str,
    case_id: String,
    hold_timeout_s: f64,
) -> Result<AttemptOutcomePayload, FaultError> {
    let task_id = task_id_uuid(rt.run());
    let attempt = rt.number();
    let token = rt.fencing_token();
    let attempt_i32 = to_i32(u64::from(attempt), "attempt")?;
    let token_i32 = to_i32(token, "fencing_token")?;

    acquire_external_fence(task_id.clone(), attempt_i32, token_i32)
        .await
        .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let thread_name = std::thread::current()
        .name()
        .unwrap_or("unnamed")
        .to_owned();
    let has_running_loop = tokio::runtime::Handle::try_current().is_ok();
    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_entered.json"),
        &json!({
            "task_id": task_id,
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
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let _ = wait_for_gate_async(
        run_id,
        &format!("{case_id}_go_attempt_{attempt}"),
        hold_timeout_s,
    )
    .await;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_resumed.json"),
        &json!({
            "task_id": task_id,
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let l5_case = format!("l5:{case_id}");
    let committed = commit_external_fenced(&task_id, attempt_i32, token_i32, &l5_case)
        .await
        .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    let note = format!("zombie_attempt_{attempt}");
    record_unfenced_write(&task_id, attempt_i32, &l5_case, &note)
        .await
        .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    write_marker(
        run_id,
        &format!("{case_id}_attempt_{attempt}_finished.json"),
        &json!({
            "task_id": task_id,
            "case_id": case_id,
            "attempt": attempt,
            "fencing_token": token,
            "fenced_committed": committed,
            "pid": std::process::id(),
            "ts_wall": wall_epoch_s(),
        }),
    )
    .map_err(|e| FaultError::ExternalStoreError { message: e })?;

    Ok(AttemptOutcomePayload {
        task_id,
        attempt,
        fencing_token: token,
        fenced_committed: committed,
        case_id,
    })
}

pub struct FaultL5ZombieSharedAsync;

#[horsies::task]
impl Task for FaultL5ZombieSharedAsync {
    const NAME: &'static str = "fault_l5_zombie_shared_async";
    type Input = L2L5Input;
    type Output = AttemptOutcomePayload;
    type Error = FaultError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(
            Execution::Shared,
            Duration::from_millis(L5_SHARED_TIMEOUT_MS),
        )
        .retry(l2_l5_retry())
    }

    async fn run(
        attempt: Attempt,
        input: L2L5Input,
    ) -> Result<AttemptOutcomePayload, AttemptStop<FaultError>> {
        run_l5_async_body(&attempt, &input.run_id, input.case_id, input.hold_timeout_s)
            .await
            .map_err(Into::into)
    }
}

pub struct FaultL5ZombieSharedThread;

#[horsies::task]
impl horsies::BlockingTask for FaultL5ZombieSharedThread {
    const NAME: &'static str = "fault_l5_zombie_shared_thread";
    type Input = L2L5Input;
    type Output = AttemptOutcomePayload;
    type Error = FaultError;

    fn spec() -> horsies::BlockingTaskSpec<Self> {
        horsies::BlockingTaskSpec::new(
            Execution::Shared,
            Duration::from_millis(L5_SHARED_TIMEOUT_MS),
        )
        .retry(l2_l5_retry())
    }

    fn run(
        attempt: BlockingAttempt,
        input: L2L5Input,
    ) -> Result<AttemptOutcomePayload, AttemptStop<FaultError>> {
        run_l5_sync_body(
            &attempt,
            &input.run_id,
            input.case_id,
            input.hold_timeout_s,
            "SHARED_THREAD",
        )
        .map_err(Into::into)
    }
}

pub struct FaultL47SendInEcho;

#[horsies::task]
impl Task for FaultL47SendInEcho {
    const NAME: &'static str = "fault_l47_send_in_echo";
    type Input = LabelInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    async fn run(_attempt: Attempt, input: LabelInput) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("l47_ok:{}", input.label))
    }
}

pub struct FaultL48SendInEcho;

#[horsies::task]
impl Task for FaultL48SendInEcho {
    const NAME: &'static str = "fault_l48_send_in_echo";
    type Input = LabelInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    async fn run(_attempt: Attempt, input: LabelInput) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("l48_send_in_ok:{}", input.label))
    }
}

pub struct FaultL48RerunSource;

#[horsies::task]
impl Task for FaultL48RerunSource {
    const NAME: &'static str = "fault_l48_rerun_source";
    type Input = RerunSourceInput;
    type Output = String;
    type Error = FaultError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60))
    }

    async fn run(
        _attempt: Attempt,
        input: RerunSourceInput,
    ) -> Result<String, AttemptStop<FaultError>> {
        let dir = shared_dir().join(&input.run_id);
        fs::create_dir_all(&dir).map_err(|e| FaultError::ExternalStoreError {
            message: format!("create_dir_all {}: {e}", dir.display()),
        })?;
        let marker = dir.join(format!("{}_failed_once.marker", input.case_id));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&marker)
        {
            Ok(mut handle) => {
                let _ = handle.write_all(input.label.as_bytes());
                Err(FaultError::L48SeedFailure {
                    message: format!("seed failure for {}", input.label),
                }
                .into())
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                Ok(format!("l48_rerun_ok:{}", input.label))
            }
            Err(err) => Err(FaultError::ExternalStoreError {
                message: format!("open {}: {err}", marker.display()),
            }
            .into()),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<FaultHealthcheck>()
        .task::<FaultEcho>()
        .blocking_task::<FaultL3StartProbe>()
        .blocking_task::<FaultL2FinalizeOnce>()
        .blocking_task::<FaultL2FinalizeRetryable>()
        .blocking_task::<FaultL5Zombie>()
        .blocking_task::<FaultL5ZombieDefaultPolicy>()
        .task::<FaultL5ZombieSharedAsync>()
        .blocking_task::<FaultL5ZombieSharedThread>()
        .task::<FaultL47SendInEcho>()
        .task::<FaultL48SendInEcho>()
        .task::<FaultL48RerunSource>()
}

// ---------------------------------------------------------------------------
// Configuration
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
        return Ok(Some(if is_default_bounds { 30 } else { 5 }));
    }
    Ok(None)
}

fn build_config(
    db_url_override: Option<&str>,
    worker_profile: Option<&str>,
) -> Result<Config, String> {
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

    let mut database = Database::new(resolved_db_url.clone()).pool_size(5);
    if !resolved_session_url.is_empty() && resolved_session_url != resolved_db_url {
        database = database.pooler_session_url(resolved_session_url);
    }
    if let Some(timeout) = resolve_pool_timeout_override(is_default_bounds)? {
        database = database.acquire_timeout(Duration::from_secs(u64::from(timeout)));
    }

    let mut config = Config::new(database);
    if let Ok(raw_metrics) = std::env::var("FAULT_METRICS_PORT") {
        if let Ok(port) = raw_metrics.trim().parse::<u16>() {
            config = config.telemetry(Telemetry::new().metrics_port(port));
        }
    }

    if let Some(profile) = worker_profile {
        let drain = if is_default_bounds {
            Duration::from_secs(300)
        } else {
            Duration::from_secs(10)
        };
        let reaper = profile == "fault-reaper";
        let isolated = if reaper { 2 } else { 4 };

        let async_spec = SharedProcessSpec {
            count: 1,
            seats_per_process: 4,
            max_drain_time: drain,
        };
        let thread_spec = SharedProcessSpec {
            count: 1,
            seats_per_process: 4,
            max_drain_time: drain,
        };
        let mut worker = Worker::new(profile)
            .isolated(IsolatedProcesses::new(isolated))
            .shared_async(SharedAsyncProcesses::new(async_spec))
            .shared_thread(SharedThreadProcesses::new(thread_spec))
            .beat_interval(if is_default_bounds {
                Duration::from_millis(30_000)
            } else {
                Duration::from_millis(1_000)
            })
            .self_stop_after(if is_default_bounds {
                Duration::from_millis(150_000)
            } else {
                Duration::from_millis(25_000)
            })
            .liveness_margin(if is_default_bounds {
                Duration::from_millis(10_000)
            } else {
                Duration::from_millis(1_000)
            })
            .shutdown_wait_limit(drain);
        if !is_default_bounds {
            worker = worker.claim_lease(Duration::from_millis(4_000));
        }
        config = config.worker(worker);
    }
    Ok(config)
}

pub fn build_client(
    db_url_override: Option<&str>,
    worker_profile: Option<&str>,
) -> Result<Client, String> {
    let config = build_config(db_url_override, worker_profile)?;
    Client::create(definitions(), config).map_err(|invalid: InvalidConfig| {
        let problems: Vec<String> = invalid
            .problems
            .iter()
            .map(|p| format!("{:?} {}: {}", p.code, p.subject, p.detail))
            .collect();
        if problems.is_empty() {
            invalid.to_string()
        } else {
            problems.join("; ")
        }
    })
}

// ---------------------------------------------------------------------------
// Monitoring normalization and control commands
// ---------------------------------------------------------------------------

fn task_meta(name: &str) -> (u32, &'static str) {
    match name {
        "fault_l2_finalize_retryable" | "fault_l5_zombie" => (1, "ISOLATED"),
        "fault_l5_zombie_shared_async" => (1, "SHARED_ASYNC"),
        "fault_l5_zombie_shared_thread" => (1, "SHARED_THREAD"),
        "fault_healthcheck"
        | "fault_echo"
        | "fault_l3_start_probe"
        | "fault_l2_finalize_once"
        | "fault_l5_zombie_default_policy"
        | "fault_l47_send_in_echo"
        | "fault_l48_send_in_echo"
        | "fault_l48_rerun_source" => (0, "ISOLATED"),
        _ => (0, "ISOLATED"),
    }
}

fn task_status_text(status: &TaskRunState) -> &'static str {
    match status {
        TaskRunState::Open(open) => match open.code {
            horsies::TaskRunOpenCode::Waiting | horsies::TaskRunOpenCode::WaitsForWorkflowRun => {
                "PENDING"
            }
            horsies::TaskRunOpenCode::Claimed => "CLAIMED",
            horsies::TaskRunOpenCode::Running | horsies::TaskRunOpenCode::Cancelling => "RUNNING",
        },
        TaskRunState::Ended(ended) => match ended.end {
            RunEndKind::Completed => "COMPLETED",
            RunEndKind::Failed => "FAILED",
            RunEndKind::Cancelled => "CANCELLED",
            RunEndKind::DeadlinePassed => "EXPIRED",
        },
    }
}

fn attempt_outcome(fact: &AttemptFacts) -> &'static str {
    match fact {
        AttemptFacts::Open(open) => {
            if open.began_at.is_some() {
                "RUNNING"
            } else {
                "CLAIMED"
            }
        }
        AttemptFacts::ReleasedAtDrain(_) => "RELEASED_AT_DRAIN",
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::Completed { .. } => "COMPLETED",
            AttemptEnd::Failed { .. } => "FAILED",
            AttemptEnd::EndedByHorsies { .. } => "WORKER_FAILURE",
            AttemptEnd::Cancelled { .. } => "CANCELLED",
        },
    }
}

fn attempt_error_code(fact: &AttemptFacts) -> Option<String> {
    let ended = match fact {
        AttemptFacts::Ended(ended) => ended,
        _ => return None,
    };
    match &ended.end {
        AttemptEnd::Completed { .. } => None,
        AttemptEnd::Failed { error, .. } => Some(error.code.clone()),
        AttemptEnd::EndedByHorsies { code, .. } => Some(code.text().to_owned()),
        AttemptEnd::Cancelled { cause, .. } => Some(ReasonCode::from(*cause).text().to_owned()),
    }
}

fn attempt_recorded_by_recovery(fact: &AttemptFacts) -> bool {
    match fact {
        AttemptFacts::Ended(ended) => matches!(
            &ended.end,
            AttemptEnd::EndedByHorsies {
                ended_by: EndedBy::Recovery,
                ..
            }
        ),
        _ => false,
    }
}

fn attempt_began_at(fact: &AttemptFacts) -> Option<chrono::DateTime<chrono::Utc>> {
    fact.began_at()
}

fn attempt_ended_at(fact: &AttemptFacts) -> Option<chrono::DateTime<chrono::Utc>> {
    match fact {
        AttemptFacts::Ended(ended) => Some(match &ended.end {
            AttemptEnd::Completed { ended_at }
            | AttemptEnd::Failed { ended_at, .. }
            | AttemptEnd::EndedByHorsies { ended_at, .. }
            | AttemptEnd::Cancelled { ended_at, .. } => *ended_at,
        }),
        AttemptFacts::ReleasedAtDrain(released) => Some(released.released_at),
        AttemptFacts::Open(_) => None,
    }
}

fn normalize_attempt(fact: &AttemptFacts) -> Value {
    json!({
        "attempt": fact.number(),
        "outcome": attempt_outcome(fact),
        "error_code": attempt_error_code(fact),
        "claims_count": fact.claims(),
        "reclaim_delay_s": 0.0,
        "finalizing_marked": false,
        "recorded_by_recovery": attempt_recorded_by_recovery(fact),
        "worker_id": fact.worker().to_string(),
        "started_at": attempt_began_at(fact).map(|t| t.to_rfc3339()),
        "finished_at": attempt_ended_at(fact).map(|t| t.to_rfc3339()),
        "claimed_at": fact.claimed_at().to_rfc3339(),
    })
}

fn normalize_detail(raw_id: &str, state: &TaskRunFacts, attempts: &[AttemptFacts]) -> Value {
    let status = task_status_text(&state.state);
    let normalized_attempts: Vec<Value> = attempts.iter().map(normalize_attempt).collect();
    let starts: Vec<_> = attempts.iter().filter_map(attempt_began_at).collect();
    let ends: Vec<_> = attempts.iter().filter_map(attempt_ended_at).collect();
    let started_at = starts.iter().min().copied();
    let last_end = ends.iter().max().copied();
    let error_code = attempts.iter().rev().find_map(attempt_error_code);
    let (max_retries, execution) = task_meta(&state.task_name);
    json!({
        "task_id": raw_id,
        "status": status,
        "error_code": error_code,
        "max_retries": max_retries,
        "execution": execution,
        "started_at": started_at.map(|t| t.to_rfc3339()),
        "completed_at": if status == "COMPLETED" { last_end.map(|t| t.to_rfc3339()) } else { None },
        "attempts": normalized_attempts,
    })
}

async fn read_task_detail(client: &Client, raw_id: &str) -> Result<Option<Value>, String> {
    let id = task_run_id_from_raw(raw_id)?;
    let ref_id = TaskRunRef::of_id(id);
    let state = match client.state(&ref_id).await {
        Ok(state) => state,
        Err(_) => return Ok(None),
    };
    let attempts = match client.attempts(&ref_id).await {
        Ok(attempts) => attempts,
        Err(_) => return Ok(None),
    };
    Ok(Some(normalize_detail(raw_id, &state, &attempts)))
}

fn parse_finite(raw: &str, label: &str) -> Result<f64, String> {
    let value: f64 = raw
        .parse()
        .map_err(|e| format!("bad {label} {raw:?}: {e}"))?;
    if !value.is_finite() {
        return Err(format!("bad {label} {raw:?}"));
    }
    Ok(value)
}

fn parse_count(raw: &str) -> Result<usize, String> {
    raw.parse::<usize>()
        .map_err(|e| format!("bad count {raw:?}: {e}"))
}

async fn send_echo(client: &Client, prefix: &str, count: usize) -> Result<Vec<String>, String> {
    let mut ids = Vec::with_capacity(count);
    for i in 0..count {
        let sent = client
            .send(FaultEcho::call(LabelInput {
                label: format!("{prefix}_{i}"),
            }))
            .await;
        match sent {
            SendOutcome::Sent(sent) => ids.push(task_id_uuid(sent.run.id())),
            other => return Err(format!("send-echo failed: {other:?}")),
        }
    }
    Ok(ids)
}

async fn send_l3_start(
    client: &Client,
    run_id: &str,
    prefix: &str,
    count: usize,
    sleep_ms: u64,
) -> Result<Vec<String>, String> {
    let mut ids = Vec::with_capacity(count);
    for i in 0..count {
        let sent = client
            .send(FaultL3StartProbe::call(L3StartProbeInput {
                run_id: run_id.to_owned(),
                label: format!("{prefix}_{i}"),
                sleep_ms,
            }))
            .await;
        match sent {
            SendOutcome::Sent(sent) => ids.push(task_id_uuid(sent.run.id())),
            other => return Err(format!("send-l3-start failed: {other:?}")),
        }
    }
    Ok(ids)
}

async fn ping_database(client: &Client) -> Result<(), String> {
    client
        .ops()
        .database_time()
        .await
        .map(|_| ())
        .map_err(|e| format!("pingDatabase failed: {e:?}"))
}

async fn wait_tasks_json(
    client: &Client,
    timeout_s: f64,
    task_ids: &[String],
) -> Result<Value, String> {
    let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(1.0));
    let mut settled: Vec<Option<Value>> = vec![None; task_ids.len()];
    let mut remaining = task_ids.len();
    while remaining > 0 && Instant::now() < deadline {
        for (idx, task_id) in task_ids.iter().enumerate() {
            if settled[idx].is_some() {
                continue;
            }
            if let Ok(Some(detail)) = read_task_detail(client, task_id).await {
                let status = detail.get("status").and_then(Value::as_str).unwrap_or("");
                if matches!(status, "COMPLETED" | "FAILED" | "CANCELLED" | "EXPIRED") {
                    settled[idx] = Some(detail);
                    remaining -= 1;
                }
            }
        }
        if remaining > 0 {
            tokio::time::sleep(Duration::from_millis(WAIT_TASKS_POLL_MS)).await;
        }
    }
    if remaining > 0 {
        return Err(format!(
            "wait-tasks timed out after {timeout_s}s: {}/{} terminal",
            task_ids.len() - remaining,
            task_ids.len()
        ));
    }
    Ok(Value::Array(
        settled
            .into_iter()
            .map(|v| v.unwrap_or(Value::Null))
            .collect(),
    ))
}

async fn wait_worker_state(
    client: &Client,
    hostname: &str,
    since_epoch_s: f64,
    timeout_s: f64,
) -> Result<Value, String> {
    let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(1.0));
    let mut last_err = String::new();
    while Instant::now() < deadline {
        match client.ops().health().await {
            Ok(report) => {
                for entry in &report.workers {
                    match entry {
                        horsies::WorkerEntry::Reported(facts) => {
                            let snap_s = facts.snapshot_at.timestamp() as f64
                                + f64::from(facts.snapshot_at.timestamp_subsec_nanos()) / 1e9;
                            if facts.hostname == hostname && snap_s >= since_epoch_s {
                                return Ok(json!({
                                    "worker_id": facts.id.to_string(),
                                    "hostname": facts.hostname,
                                }));
                            }
                        }
                        _ => {}
                    }
                }
            }
            Err(err) => last_err = format!("{err:?}"),
        }
        tokio::time::sleep(Duration::from_millis(WORKER_STATE_POLL_MS)).await;
    }
    Err(format!(
        "worker state for hostname={hostname:?} not published within {timeout_s}s: {last_err}"
    ))
}

async fn list_task_ids(task_name: &str) -> Result<Vec<String>, String> {
    let (client, connection) = tokio_postgres::connect(&direct_db_url(), NoTls)
        .await
        .map_err(|e| format!("list-task-ids connect failed: {e}"))?;
    let connection_task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let rows = client
        .query(
            "SELECT t.id::text AS task_run_id
             FROM horsies.horsies_task_runs t
             JOIN horsies.horsies_task_names n ON n.task_name_id = t.task_name_id
             WHERE n.name = $1
             UNION
             SELECT e.task_run_id::text AS task_run_id
             FROM horsies.horsies_task_run_ends e
             JOIN horsies.horsies_task_names n ON n.task_name_id = e.task_name_id
             WHERE n.name = $1
             ORDER BY task_run_id",
            &[&task_name],
        )
        .await
        .map_err(|e| format!("list-task-ids query failed: {e}"))?;
    drop(client);
    let _ = tokio::time::timeout(
        Duration::from_secs(TOKIO_PG_CONN_CLOSE_TIMEOUT_S),
        connection_task,
    )
    .await;
    Ok(rows
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .collect())
}

async fn read_task_result(
    client: &Client,
    task_kind: &str,
    raw_id: &str,
    wait_raw: &str,
) -> Result<Value, String> {
    let id = task_run_id_from_raw(raw_id)?;
    let wait_ms: u64 = wait_raw
        .parse()
        .map_err(|e| format!("bad wait_ms {wait_raw:?}: {e}"))?;
    if wait_ms == 0 {
        return Err(format!(
            "wait_ms {wait_raw:?} must be a positive whole number"
        ));
    }
    let max_wait = Duration::from_millis(wait_ms);
    match task_kind {
        "l47" => {
            let run = FaultL47SendInEcho::ref_of(id);
            Ok(match client.wait(&run, max_wait).await {
                Ok(WaitAnswer::Completed(value)) => json!({"kind": "succeeded", "value": value}),
                Ok(WaitAnswer::StillOpen(open)) => {
                    json!({"kind": "read_error", "detail": format!("still open: {open:?}")})
                }
                Err(WaitError::Failed(error)) => {
                    json!({"kind": "failed", "error_code": error.code()})
                }
                Err(WaitError::NotCompleted(failure)) => {
                    json!({"kind": "read_error", "detail": format!("{failure:?}")})
                }
                Err(WaitError::NotRead(reason)) => {
                    json!({"kind": "read_error", "detail": format!("{reason:?}")})
                }
            })
        }
        "l48_send_in" => {
            let run = FaultL48SendInEcho::ref_of(id);
            Ok(match client.wait(&run, max_wait).await {
                Ok(WaitAnswer::Completed(value)) => json!({"kind": "succeeded", "value": value}),
                Ok(WaitAnswer::StillOpen(open)) => {
                    json!({"kind": "read_error", "detail": format!("still open: {open:?}")})
                }
                Err(WaitError::Failed(error)) => {
                    json!({"kind": "failed", "error_code": error.code()})
                }
                Err(WaitError::NotCompleted(failure)) => {
                    json!({"kind": "read_error", "detail": format!("{failure:?}")})
                }
                Err(WaitError::NotRead(reason)) => {
                    json!({"kind": "read_error", "detail": format!("{reason:?}")})
                }
            })
        }
        "l48_rerun" => {
            let run = FaultL48RerunSource::ref_of(id);
            Ok(match client.wait(&run, max_wait).await {
                Ok(WaitAnswer::Completed(value)) => json!({"kind": "succeeded", "value": value}),
                Ok(WaitAnswer::StillOpen(open)) => {
                    json!({"kind": "read_error", "detail": format!("still open: {open:?}")})
                }
                Err(WaitError::Failed(error)) => {
                    json!({"kind": "failed", "error_code": error.code()})
                }
                Err(WaitError::NotCompleted(failure)) => {
                    json!({"kind": "read_error", "detail": format!("{failure:?}")})
                }
                Err(WaitError::NotRead(reason)) => {
                    json!({"kind": "read_error", "detail": format!("{reason:?}")})
                }
            })
        }
        other => Err(format!("unknown task_kind {other:?}")),
    }
}

fn command_json(
    kind: &str,
    task_id: Option<String>,
    source_task_id: Option<String>,
    rerun_root_task_id: Option<String>,
    detail: Option<String>,
) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("kind".to_owned(), Value::String(kind.to_owned()));
    if let Some(task_id) = task_id {
        map.insert("task_id".to_owned(), Value::String(task_id));
    }
    if let Some(source) = source_task_id {
        map.insert("source_task_id".to_owned(), Value::String(source));
    }
    if let Some(root) = rerun_root_task_id {
        map.insert("rerun_root_task_id".to_owned(), Value::String(root));
    }
    if let Some(detail) = detail {
        map.insert("detail".to_owned(), Value::String(detail));
    }
    Value::Object(map)
}

async fn read_command(
    client: &Client,
    cmd_kind: &str,
    cmd_text: &str,
    wait_applied: bool,
) -> Result<Value, String> {
    if !matches!(cmd_kind, "l47" | "l48_send_in" | "l48_rerun") {
        return Err(format!("unknown cmd_kind {cmd_kind:?}"));
    }
    let parsed = match cmd_text.parse::<AnyHeldCall>() {
        Ok(parsed) => parsed,
        Err(_) => return Ok(command_json("not_parsed", None, None, None, None)),
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut retry = false;
        match &parsed {
            AnyHeldCall::SendKeyed(call) => match client.held_answer(call).await {
                Ok(HeldAnswer::CallNotCommittedYet) => {
                    if wait_applied && tokio::time::Instant::now() < deadline {
                        retry = true;
                    } else {
                        return Ok(command_json("not_recorded", None, None, None, None));
                    }
                }
                Ok(HeldAnswer::CallNotYetApplied) => {
                    if wait_applied && tokio::time::Instant::now() < deadline {
                        retry = true;
                    } else {
                        return Ok(command_json("pending", None, None, None, None));
                    }
                }
                Ok(HeldAnswer::CallNotCommitted) => {
                    return Ok(command_json("not_recorded", None, None, None, None));
                }
                Ok(HeldAnswer::Resolved(KeyedSendOutcome::Sent(sent))) => {
                    return Ok(command_json(
                        "task_enqueued",
                        Some(task_id_uuid(sent.run.id())),
                        None,
                        None,
                        None,
                    ));
                }
                Ok(HeldAnswer::Resolved(KeyedSendOutcome::AlreadySent(sent))) => {
                    return Ok(command_json(
                        "task_key_replayed",
                        Some(task_id_uuid(sent.run.id())),
                        None,
                        None,
                        None,
                    ));
                }
                Ok(HeldAnswer::Resolved(other)) => {
                    return Ok(command_json(
                        "refused",
                        None,
                        None,
                        None,
                        Some(format!("{other:?}")),
                    ));
                }
                Err(reason) => {
                    return Ok(command_json(
                        "refused",
                        None,
                        None,
                        None,
                        Some(format!("{reason:?}")),
                    ));
                }
            },
            AnyHeldCall::RerunKeyedTask(call) => match client.held_answer(call).await {
                Ok(HeldAnswer::CallNotCommittedYet) => {
                    if wait_applied && tokio::time::Instant::now() < deadline {
                        retry = true;
                    } else {
                        return Ok(command_json("not_recorded", None, None, None, None));
                    }
                }
                Ok(HeldAnswer::CallNotYetApplied) => {
                    if wait_applied && tokio::time::Instant::now() < deadline {
                        retry = true;
                    } else {
                        return Ok(command_json("pending", None, None, None, None));
                    }
                }
                Ok(HeldAnswer::CallNotCommitted) => {
                    return Ok(command_json("not_recorded", None, None, None, None));
                }
                Ok(HeldAnswer::Resolved(horsies::KeyedRerunOutcome::Rerun(rerun))) => {
                    let tid = task_id_uuid(rerun.run.id());
                    return Ok(command_json(
                        "rerun_enqueued",
                        Some(tid.clone()),
                        Some(String::new()),
                        Some(tid),
                        None,
                    ));
                }
                Ok(HeldAnswer::Resolved(horsies::KeyedRerunOutcome::AlreadyRerun(rerun))) => {
                    let tid = task_id_uuid(rerun.run.id());
                    return Ok(command_json(
                        "rerun_key_replayed",
                        Some(tid.clone()),
                        Some(String::new()),
                        Some(tid),
                        None,
                    ));
                }
                Ok(HeldAnswer::Resolved(other)) => {
                    return Ok(command_json(
                        "refused",
                        None,
                        None,
                        None,
                        Some(format!("{other:?}")),
                    ));
                }
                Err(reason) => {
                    return Ok(command_json(
                        "refused",
                        None,
                        None,
                        None,
                        Some(format!("{reason:?}")),
                    ));
                }
            },
            _ => return Ok(command_json("not_parsed", None, None, None, None)),
        }
        if retry {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        return Ok(command_json("pending", None, None, None, None));
    }
}

// ---------------------------------------------------------------------------
// Caller transactions (L47, L48)
// ---------------------------------------------------------------------------

const ABSENT_ARG: &str = "-";
const INSERT_ORDER_SQL: &str = "INSERT INTO fault_send_in_orders (order_key) VALUES ($1)";
const INSERT_ORDER_IF_ABSENT_SQL: &str =
    "INSERT INTO fault_send_in_orders (order_key) VALUES ($1) ON CONFLICT (order_key) DO NOTHING";

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum TxPhase {
    Connect,
    Begin,
    Insert,
    SendIn,
    Commit,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum TxErrorKind {
    Connection,
    Sql,
    Refused,
    Driver,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
struct TxPhaseError {
    phase: TxPhase,
    kind: TxErrorKind,
    sqlstate: Option<String>,
    detail: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum TxOutcome {
    NotOpened {
        error: TxPhaseError,
    },
    SendNotQueued {
        error: TxPhaseError,
    },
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
    Ungated,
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
        idempotency_key: String,
        label: String,
    },
    RerunIn {
        source_task_id: String,
        idempotency_key: String,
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

fn parse_tx_gate(run_id: &str, marker: &str, gate: &str, wait_raw: &str) -> Result<TxGate, String> {
    match (marker, gate, wait_raw) {
        (ABSENT_ARG, ABSENT_ARG, ABSENT_ARG) => Ok(TxGate::Ungated),
        (ABSENT_ARG, _, _) | (_, ABSENT_ARG, _) | (_, _, ABSENT_ARG) => Err(format!(
            "ready marker {marker:?}, commit gate {gate:?} and gate wait {wait_raw:?} must be all given or all {ABSENT_ARG:?}"
        )),
        (_, _, _) => {
            let wait_s = parse_finite(wait_raw, "gate_wait_s")?;
            let wait = Duration::try_from_secs_f64(wait_s)
                .ok()
                .filter(|wait| !wait.is_zero())
                .ok_or_else(|| {
                    format!("gate wait {wait_raw:?} must be a positive number of seconds")
                })?;
            Ok(TxGate::Gated {
                run_id: run_id.to_owned(),
                ready_marker: marker.to_owned(),
                commit_gate: gate.to_owned(),
                wait,
            })
        }
    }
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

fn parse_send_in_tx(args: &[String]) -> Result<TxRequest, String> {
    let [
        driver,
        db_url,
        app_name,
        task_kind,
        order_key,
        on_conflict,
        idem_key,
        label,
        run_id,
        marker,
        gate,
        wait,
    ] = args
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
            idempotency_key: idem_key.clone(),
            label: label.clone(),
        },
    })
}

fn parse_rerun_in_tx(args: &[String]) -> Result<TxRequest, String> {
    let [
        driver,
        db_url,
        app_name,
        source_raw,
        order_key,
        on_conflict,
        idem_key,
        run_id,
        marker,
        gate,
        wait,
    ] = args
    else {
        return Err(format!(
            "rerun-in-tx takes 11 arguments, got {}",
            args.len()
        ));
    };
    task_run_id_from_raw(source_raw)?;
    Ok(TxRequest {
        driver: parse_tx_driver(driver)?,
        db_url: with_application_name(db_url, app_name),
        order: parse_order_insert(order_key, on_conflict)?,
        gate: parse_tx_gate(run_id, marker, gate, wait)?,
        action: TxAction::RerunIn {
            source_task_id: source_raw.clone(),
            idempotency_key: idem_key.clone(),
        },
    })
}

fn insert_order_sql(on_conflict: OnConflict) -> &'static str {
    match on_conflict {
        OnConflict::Fail => INSERT_ORDER_SQL,
        OnConflict::DoNothing => INSERT_ORDER_IF_ABSENT_SQL,
    }
}

fn looks_connection(detail: &str) -> bool {
    let d = detail.to_ascii_lowercase();
    [
        "connection",
        "reset",
        "broken pipe",
        "closed",
        "unexpected eof",
        "eof",
        "socket",
        "timed out",
    ]
    .iter()
    .any(|needle| d.contains(needle))
}

fn kind_for(sqlstate: Option<&str>, detail: &str) -> TxErrorKind {
    match sqlstate {
        Some(code) if code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03") => {
            TxErrorKind::Connection
        }
        Some(_) => TxErrorKind::Sql,
        None if looks_connection(detail) => TxErrorKind::Connection,
        None => TxErrorKind::Driver,
    }
}

fn phase_error(phase: TxPhase, sqlstate: Option<String>, detail: String) -> TxPhaseError {
    let kind = kind_for(sqlstate.as_deref(), &detail);
    TxPhaseError {
        phase,
        kind,
        sqlstate,
        detail,
    }
}

fn connect_error(detail: String) -> TxPhaseError {
    TxPhaseError {
        phase: TxPhase::Connect,
        kind: TxErrorKind::Connection,
        sqlstate: None,
        detail,
    }
}

fn reason_phase_error(reason: &impl Reason) -> TxPhaseError {
    let code = Reason::code(reason).text();
    let kind = if code == "CALLER_TRANSACTION_FAILED" {
        TxErrorKind::Connection
    } else {
        TxErrorKind::Refused
    };
    TxPhaseError {
        phase: TxPhase::SendIn,
        kind,
        sqlstate: None,
        detail: match Reason::detail(reason) {
            Some(detail) => format!("{code}: {detail}"),
            None => code.to_owned(),
        },
    }
}

fn sqlx_sqlstate(error: &sqlx::Error) -> Option<String> {
    match error {
        sqlx::Error::Database(db) => db.code().map(|c| c.into_owned()),
        sqlx::Error::Io(_) => Some("08006".to_owned()),
        _ => None,
    }
}

fn sqlx_phase_error(phase: TxPhase, error: &sqlx::Error) -> TxPhaseError {
    phase_error(phase, sqlx_sqlstate(error), format!("{error}"))
}

fn tokio_pg_sqlstate(error: &tokio_postgres::Error) -> Option<String> {
    error.code().map(|c| c.code().to_owned())
}

fn tokio_pg_phase_error(phase: TxPhase, error: &tokio_postgres::Error) -> TxPhaseError {
    phase_error(phase, tokio_pg_sqlstate(error), format!("{error}"))
}

async fn hold_at_gate(gate: &TxGate, command_id: &str) -> Result<GateStep, String> {
    match gate {
        TxGate::Ungated => Ok(GateStep::Released),
        TxGate::Gated {
            run_id,
            ready_marker,
            commit_gate,
            wait,
        } => {
            write_marker(run_id, ready_marker, &json!({ "command_id": command_id }))?;
            let released = wait_for_gate_async(run_id, commit_gate, wait.as_secs_f64()).await;
            Ok(if released {
                GateStep::Released
            } else {
                GateStep::NotReleased
            })
        }
    }
}

async fn run_tx_action<C: horsies::CallerConnection>(
    client: &Client,
    caller: &mut horsies::CallerTransaction<'_, C>,
    action: &TxAction,
) -> Result<String, TxPhaseError> {
    match action {
        TxAction::SendIn {
            kind,
            idempotency_key,
            label,
        } => {
            let key = Once::keep(idempotency_key.clone(), Duration::from_secs(RERUN_KEEP_S));
            match kind {
                SendInKind::L47 => caller
                    .after_commit()
                    .send_keyed(
                        FaultL47SendInEcho::call(LabelInput {
                            label: label.clone(),
                        }),
                        key,
                    )
                    .await
                    .map(|held| held.call.to_string())
                    .map_err(|reason| reason_phase_error(&reason)),
                SendInKind::L48SendIn => caller
                    .after_commit()
                    .send_keyed(
                        FaultL48SendInEcho::call(LabelInput {
                            label: label.clone(),
                        }),
                        key,
                    )
                    .await
                    .map(|held| held.call.to_string())
                    .map_err(|reason| reason_phase_error(&reason)),
            }
        }
        TxAction::RerunIn {
            source_task_id,
            idempotency_key,
        } => {
            let source_id =
                task_run_id_from_raw(source_task_id).map_err(|detail| TxPhaseError {
                    phase: TxPhase::SendIn,
                    kind: TxErrorKind::Refused,
                    sqlstate: None,
                    detail,
                })?;
            let source_ref = FaultL48RerunSource::ref_of(source_id);
            let _ = client;
            caller
                .after_commit()
                .rerun_keyed(
                    &source_ref,
                    Once::keep(idempotency_key.clone(), Duration::from_secs(RERUN_KEEP_S)),
                    "l48 fault rerun",
                )
                .await
                .map(|held| held.call.to_string())
                .map_err(|reason| reason_phase_error(&reason))
        }
    }
}

async fn run_sqlx_tx(client: &Client, request: &TxRequest) -> Result<TxOutcome, String> {
    let pool = match PgPoolOptions::new()
        .max_connections(1)
        .connect(&request.db_url)
        .await
    {
        Ok(pool) => pool,
        Err(error) => {
            return Ok(TxOutcome::NotOpened {
                error: connect_error(format!("{error}")),
            });
        }
    };
    let outcome = run_sqlx_tx_on(client, &pool, request).await;
    pool.close().await;
    outcome
}

async fn run_sqlx_tx_on(
    client: &Client,
    pool: &sqlx::PgPool,
    request: &TxRequest,
) -> Result<TxOutcome, String> {
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            return Ok(TxOutcome::NotOpened {
                error: sqlx_phase_error(TxPhase::Begin, &error),
            });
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
                error: sqlx_phase_error(TxPhase::Insert, &error),
            });
        }
    }
    let sent = {
        let mut caller = client.transaction(&mut tx);
        run_tx_action(client, &mut caller, &request.action).await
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
            error: sqlx_phase_error(TxPhase::Commit, &error),
        },
    })
}

async fn run_tokio_pg_tx(client: &Client, request: &TxRequest) -> Result<TxOutcome, String> {
    let (mut pg_client, connection) = match tokio_postgres::connect(&request.db_url, NoTls).await {
        Ok(pair) => pair,
        Err(error) => {
            return Ok(TxOutcome::NotOpened {
                error: connect_error(format!("{error}")),
            });
        }
    };
    let connection_task = tokio::spawn(connection);
    let outcome = run_tokio_pg_tx_on(client, &mut pg_client, request).await;
    drop(pg_client);
    let _ = tokio::time::timeout(
        Duration::from_secs(TOKIO_PG_CONN_CLOSE_TIMEOUT_S),
        connection_task,
    )
    .await;
    outcome
}

async fn run_tokio_pg_tx_on(
    client: &Client,
    pg_client: &mut tokio_postgres::Client,
    request: &TxRequest,
) -> Result<TxOutcome, String> {
    let mut tx = match pg_client.transaction().await {
        Ok(tx) => tx,
        Err(error) => {
            return Ok(TxOutcome::NotOpened {
                error: tokio_pg_phase_error(TxPhase::Begin, &error),
            });
        }
    };
    if let OrderInsert::Insert {
        order_key,
        on_conflict,
    } = &request.order
    {
        if let Err(error) = tx
            .execute(insert_order_sql(*on_conflict), &[&order_key.as_str()])
            .await
        {
            return Ok(TxOutcome::NotOpened {
                error: tokio_pg_phase_error(TxPhase::Insert, &error),
            });
        }
    }
    let sent = {
        let mut caller = client.transaction(&mut tx);
        run_tx_action(client, &mut caller, &request.action).await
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
            error: tokio_pg_phase_error(TxPhase::Commit, &error),
        },
    })
}

async fn run_caller_tx(client: &Client, request: &TxRequest) -> Result<Value, String> {
    let outcome = match request.driver {
        TxDriver::Sqlx => run_sqlx_tx(client, request).await?,
        TxDriver::TokioPostgres => run_tokio_pg_tx(client, request).await?,
    };
    serde_json::to_value(&outcome).map_err(|e| format!("json encode: {e}"))
}

pub async fn run_ctl(client: &Client, args: &[String]) -> Result<Value, String> {
    match args {
        [cmd, timeout_raw] if cmd == "healthcheck" => {
            let timeout_s = parse_finite(timeout_raw, "timeout_s")?;
            let deadline = Instant::now() + Duration::from_secs_f64(timeout_s.max(1.0));
            let mut last_err = String::new();
            while Instant::now() < deadline {
                match client.send(FaultHealthcheck::call(EmptyInput {})).await {
                    SendOutcome::Sent(sent) => {
                        let rem = deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_secs(HEALTHCHECK_WAIT_SLICE_S))
                            .max(Duration::from_millis(HEALTHCHECK_WAIT_MIN_MS));
                        match client.wait(&sent.run, rem).await {
                            Ok(WaitAnswer::Completed(_)) => {
                                return Ok(json!({
                                    "task_id": task_id_uuid(sent.run.id())
                                }));
                            }
                            other => last_err = format!("{other:?}"),
                        }
                    }
                    other => last_err = format!("{other:?}"),
                }
                tokio::time::sleep(Duration::from_millis(HEALTHCHECK_POLL_MS)).await;
            }
            Err(format!("healthcheck timed out: {last_err}"))
        }
        [cmd, prefix, count_raw] if cmd == "send-echo" => {
            let count = parse_count(count_raw)?;
            Ok(json!({ "task_ids": send_echo(client, prefix, count).await? }))
        }
        [cmd, run_id, ready_name, gate_name, prefix, count_raw] if cmd == "send-echo-gated" => {
            let count = parse_count(count_raw)?;
            ping_database(client).await?;
            write_marker(run_id, ready_name, &json!({ "ready": true }))?;
            if !wait_for_gate_async(run_id, gate_name, GATED_SEND_WAIT_S).await {
                return Err(format!(
                    "send-echo-gated timed out waiting for gate {gate_name:?}"
                ));
            }
            Ok(json!({ "task_ids": send_echo(client, prefix, count).await? }))
        }
        [cmd, run_id, prefix, count_raw, sleep_raw] if cmd == "send-l3-start" => {
            let count = parse_count(count_raw)?;
            let sleep_ms: u64 = sleep_raw
                .parse()
                .map_err(|e| format!("bad sleep_ms {sleep_raw:?}: {e}"))?;
            Ok(json!({
                "task_ids": send_l3_start(client, run_id, prefix, count, sleep_ms).await?
            }))
        }
        [
            cmd,
            run_id,
            ready_name,
            gate_name,
            prefix,
            count_raw,
            sleep_raw,
        ] if cmd == "send-l3-start-gated" => {
            let count = parse_count(count_raw)?;
            let sleep_ms: u64 = sleep_raw
                .parse()
                .map_err(|e| format!("bad sleep_ms {sleep_raw:?}: {e}"))?;
            ping_database(client).await?;
            write_marker(run_id, ready_name, &json!({ "ready": true }))?;
            if !wait_for_gate_async(run_id, gate_name, GATED_SEND_WAIT_S).await {
                return Err(format!(
                    "send-l3-start-gated timed out waiting for gate {gate_name:?}"
                ));
            }
            Ok(json!({
                "task_ids": send_l3_start(client, run_id, prefix, count, sleep_ms).await?
            }))
        }
        [cmd, run_id, case_id, retryable_raw, hold_raw] if cmd == "send-l2" => {
            let retryable = retryable_raw == "true";
            let hold_timeout_s = parse_finite(hold_raw, "hold_timeout_s")?;
            let payload = L2L5Input {
                run_id: run_id.clone(),
                case_id: case_id.clone(),
                hold_timeout_s,
            };
            let task_id = if retryable {
                match client.send(FaultL2FinalizeRetryable::call(payload)).await {
                    SendOutcome::Sent(sent) => task_id_uuid(sent.run.id()),
                    other => return Err(format!("send-l2 retryable failed: {other:?}")),
                }
            } else {
                match client.send(FaultL2FinalizeOnce::call(payload)).await {
                    SendOutcome::Sent(sent) => task_id_uuid(sent.run.id()),
                    other => return Err(format!("send-l2 once failed: {other:?}")),
                }
            };
            Ok(json!({ "task_id": task_id }))
        }
        [cmd, run_id, case_id, mode, retryable_raw, hold_raw] if cmd == "send-l5" => {
            let retryable = retryable_raw == "true";
            let hold_timeout_s = parse_finite(hold_raw, "hold_timeout_s")?;
            let payload = L2L5Input {
                run_id: run_id.clone(),
                case_id: case_id.clone(),
                hold_timeout_s,
            };
            let task_id = match (mode.as_str(), retryable) {
                ("ISOLATED", true) => match client.send(FaultL5Zombie::call(payload)).await {
                    SendOutcome::Sent(sent) => task_id_uuid(sent.run.id()),
                    other => return Err(format!("send-l5 iso retry failed: {other:?}")),
                },
                ("ISOLATED", false) => {
                    match client.send(FaultL5ZombieDefaultPolicy::call(payload)).await {
                        SendOutcome::Sent(sent) => task_id_uuid(sent.run.id()),
                        other => return Err(format!("send-l5 iso default failed: {other:?}")),
                    }
                }
                ("SHARED_ASYNC", true) => {
                    match client.send(FaultL5ZombieSharedAsync::call(payload)).await {
                        SendOutcome::Sent(sent) => task_id_uuid(sent.run.id()),
                        other => return Err(format!("send-l5 shared_async failed: {other:?}")),
                    }
                }
                ("SHARED_THREAD", true) => {
                    match client.send(FaultL5ZombieSharedThread::call(payload)).await {
                        SendOutcome::Sent(sent) => task_id_uuid(sent.run.id()),
                        other => return Err(format!("send-l5 shared_thread failed: {other:?}")),
                    }
                }
                _ => {
                    return Err(format!(
                        "unsupported send-l5 mode={mode} retryable={retryable}"
                    ));
                }
            };
            Ok(json!({ "task_id": task_id }))
        }
        [cmd, rest @ ..] if cmd == "task-details" => {
            let mut out = Vec::with_capacity(rest.len());
            for raw_id in rest {
                out.push(match read_task_detail(client, raw_id).await? {
                    Some(detail) => detail,
                    None => Value::Null,
                });
            }
            Ok(Value::Array(out))
        }
        [cmd, timeout_raw, rest @ ..] if cmd == "wait-tasks" => {
            let timeout_s = parse_finite(timeout_raw, "timeout_s")?;
            for raw_id in rest {
                task_run_id_from_raw(raw_id)?;
            }
            wait_tasks_json(client, timeout_s, rest).await
        }
        [cmd, hostname, since_raw, timeout_raw] if cmd == "wait-worker-state" => {
            let since_epoch_s = parse_finite(since_raw, "since_epoch_s")?;
            let timeout_s = parse_finite(timeout_raw, "timeout_s")?;
            wait_worker_state(client, hostname, since_epoch_s, timeout_s).await
        }
        [cmd, task_name] if cmd == "list-task-ids" => {
            Ok(json!({ "task_ids": list_task_ids(task_name).await? }))
        }
        [cmd, run_id, case_id, label] if cmd == "send-l48-rerun-source" => {
            let sent = client
                .send(FaultL48RerunSource::call(RerunSourceInput {
                    run_id: run_id.clone(),
                    case_id: case_id.clone(),
                    label: label.clone(),
                }))
                .await;
            match sent {
                SendOutcome::Sent(sent) => Ok(json!({ "task_id": task_id_uuid(sent.run.id()) })),
                other => Err(format!("send-l48-rerun-source failed: {other:?}")),
            }
        }
        [cmd, task_kind, idem_key, label] if cmd == "send-echo-keyed" => {
            let key = Once::keep(idem_key.clone(), Duration::from_secs(RERUN_KEEP_S));
            let outcome = match task_kind.as_str() {
                "l47" => {
                    client
                        .send_keyed(
                            FaultL47SendInEcho::call(LabelInput {
                                label: label.clone(),
                            }),
                            key,
                        )
                        .await
                }
                "l48_send_in" => {
                    client
                        .send_keyed(
                            FaultL48SendInEcho::call(LabelInput {
                                label: label.clone(),
                            }),
                            key,
                        )
                        .await
                }
                other => return Err(format!("unknown task_kind {other:?}")),
            };
            match outcome {
                KeyedSendOutcome::Sent(sent) => {
                    Ok(json!({ "task_id": task_id_uuid(sent.run.id()) }))
                }
                KeyedSendOutcome::AlreadySent(already) => {
                    Ok(json!({ "task_id": task_id_uuid(already.run.id()) }))
                }
                KeyedSendOutcome::KeyConflict(conflict) => Ok(json!({
                    "task_id": task_id_uuid(conflict.run.id())
                })),
                KeyedSendOutcome::NotSent(reason) => {
                    Err(format!("send-echo-keyed refused: {reason:?}"))
                }
                KeyedSendOutcome::MaybeSent(maybe) => {
                    Err(format!("send-echo-keyed uncertain: {}", maybe.reason))
                }
            }
        }
        [cmd, task_kind, raw_id, wait_ms_raw] if cmd == "task-result" => {
            read_task_result(client, task_kind, raw_id, wait_ms_raw).await
        }
        [cmd, cmd_kind, cmd_text] if cmd == "command-result" => {
            read_command(client, cmd_kind, cmd_text, false).await
        }
        [cmd, cmd_kind, cmd_text, wait_raw] if cmd == "command-result" => {
            if wait_raw != "wait" {
                return Err(format!("unknown command-result flag {wait_raw:?}"));
            }
            read_command(client, cmd_kind, cmd_text, true).await
        }
        [cmd, rest @ ..] if cmd == "send-in-tx" => {
            let request = parse_send_in_tx(rest)?;
            run_caller_tx(client, &request).await
        }
        [cmd, rest @ ..] if cmd == "rerun-in-tx" => {
            let request = parse_rerun_in_tx(rest)?;
            run_caller_tx(client, &request).await
        }
        _ => Err(format!("unknown ctl args: {args:?}")),
    }
}
