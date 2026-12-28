//! Shared reads of the worker-entry and caller-transaction scenarios (WRK-01, WRK-02, TXN-01, TXN-02).
//!
//! The process-fact table records what each task body saw of its own process: pid and parent pid. The Rust client has
//! no interpreter options, so the Python fields `dev_mode` and `warnoptions` have no Rust counterpart.

use std::collections::BTreeSet;

use perennial::{
    Client, HeldAnswer, HeldCall, PerennialError, Reason, ReasonCode, RunRef, TaskRunRef,
    WaitAnswer, WaitError, sets::TaskRunEndReason,
};
use sysinfo::{Pid, ProcessesToUpdate, System};

use crate::harness::wait_until;
use crate::ledger::{self, LedgerError};
use crate::liveness::STEP_BOUND;

/// One row per task-body start of WRK-01.
pub const PROCESS_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS e2e_process_facts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL,
    pid integer NOT NULL,
    ppid integer NOT NULL
);
";

/// What one task body saw of its own process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessFact {
    pub body: String,
    pub key: String,
    pub pid: u32,
    pub ppid: u32,
}

fn url_of_process() -> Result<String, LedgerError> {
    match std::env::var(ledger::DATABASE_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => Ok(url),
        Ok(_) | Err(_) => Err(LedgerError::UrlMissing),
    }
}

fn unsigned(value: i32, subject: &str) -> Result<u32, LedgerError> {
    u32::try_from(value).map_err(|cause| LedgerError::NumberOutOfRange {
        subject: subject.to_owned(),
        cause: cause.to_string(),
    })
}

/// Create the process-fact table in the scenario database.
pub async fn install_process_table(url: &str) -> Result<(), LedgerError> {
    let client = ledger::connect(url).await?;
    client
        .batch_execute(PROCESS_SCHEMA)
        .await
        .map_err(|cause| LedgerError::Statement {
            subject: "create the process-fact table".to_owned(),
            cause: cause.to_string(),
        })
}

/// Record the process facts of this async body.
pub async fn record_process_async(body: &str, key: &str) -> Result<(), LedgerError> {
    let url = url_of_process()?;
    let client = ledger::connect(&url).await?;
    let pid = i32::try_from(std::process::id()).map_err(|cause| LedgerError::NumberOutOfRange {
        subject: "record a process fact".to_owned(),
        cause: cause.to_string(),
    })?;
    let ppid = i32::try_from(std::os::unix::process::parent_id()).map_err(|cause| {
        LedgerError::NumberOutOfRange {
            subject: "record a process fact".to_owned(),
            cause: cause.to_string(),
        }
    })?;
    let _rows = client
        .execute(
            "INSERT INTO e2e_process_facts (body, key, pid, ppid) VALUES ($1, $2, $3, $4)",
            &[&body, &key, &pid, &ppid],
        )
        .await
        .map_err(|cause| LedgerError::Statement {
            subject: "record a process fact".to_owned(),
            cause: cause.to_string(),
        })?;
    Ok(())
}

/// [`record_process_async`] for a body whose attempt fails when the record cannot be written.
pub async fn record_process_checked_async(body: &str, key: &str) {
    if let Err(error) = record_process_async(body, key).await {
        panic!("{body} {key}: the process-fact table failed: {error}");
    }
}

/// Record the process facts of this blocking body on a thread of its own with a runtime of its own.
pub fn record_process_blocking(body: &str, key: &str) -> Result<(), LedgerError> {
    let (body, key) = (body.to_owned(), key.to_owned());
    let handle = std::thread::Builder::new()
        .name("e2e-process-fact".to_owned())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|cause| LedgerError::Thread {
                    cause: format!("the runtime did not start: {cause}"),
                })?;
            runtime.block_on(record_process_async(&body, &key))
        })
        .map_err(|cause| LedgerError::Thread {
            cause: format!("the thread did not start: {cause}"),
        })?;
    match handle.join() {
        Ok(answer) => answer,
        Err(_) => Err(LedgerError::Thread {
            cause: "the thread panicked".to_owned(),
        }),
    }
}

/// [`record_process_blocking`] for a body whose attempt fails when the record cannot be written.
pub fn record_process_checked_blocking(body: &str, key: &str) {
    if let Err(error) = record_process_blocking(body, key) {
        panic!("{body} {key}: the process-fact table failed: {error}");
    }
}

/// Every recorded process fact, oldest first; those of `body` when it is given.
pub async fn process_facts(url: &str, body: Option<&str>) -> Result<Vec<ProcessFact>, LedgerError> {
    let client = ledger::connect(url).await?;
    let rows = client
        .query(
            "SELECT body, key, pid, ppid FROM e2e_process_facts \
             WHERE $1::text IS NULL OR body = $1::text ORDER BY id",
            &[&body],
        )
        .await
        .map_err(|cause| LedgerError::Statement {
            subject: "read the process facts".to_owned(),
            cause: cause.to_string(),
        })?;
    let subject = "a process fact";
    rows.iter()
        .map(|row| {
            Ok(ProcessFact {
                body: row.get(0),
                key: row.get(1),
                pid: unsigned(row.get(2), subject)?,
                ppid: unsigned(row.get(3), subject)?,
            })
        })
        .collect()
}

/// The pids of the direct child processes of `worker_pid` now.
pub fn direct_child_pids(worker_pid: u32) -> BTreeSet<u32> {
    let mut system = System::new().expect("the process table");
    let _updated = system.refresh_processes(ProcessesToUpdate::All, true);
    let parent = Pid::from_u32(worker_pid);
    system
        .processes()
        .iter()
        .filter(|(_, process)| process.parent() == Some(parent) && process.thread_kind().is_none())
        .map(|(pid, _)| Pid::as_u32(*pid))
        .collect()
}

/// The answer of a held call once `matches` accepts it (before that: not committed yet, not applied yet).
pub async fn answer_of<D: HeldCall>(
    app: &Client,
    call: &D,
    matches: impl Fn(&HeldAnswer<D::ApplyOutcome>) -> bool,
    what: &str,
) -> HeldAnswer<D::ApplyOutcome> {
    let read = async || match app.held_answer(call).await {
        Ok(answer) if matches(&answer) => Some(answer),
        Ok(_answer) => None,
        Err(reason) => panic!("{what}: the answer could not be read: {reason}"),
    };
    wait_until(read, STEP_BOUND, what).await
}

/// The held call of a rolled back transaction reads `CallNotCommitted` (its caller transaction is aborted).
pub async fn assert_call_not_committed<D: HeldCall>(app: &Client, call: &D, subject: &str)
where
    D::ApplyOutcome: std::fmt::Debug,
{
    match app.held_answer(call).await {
        Ok(HeldAnswer::CallNotCommitted) => {}
        Ok(other) => panic!("{subject}: not CallNotCommitted: {other:?}"),
        Err(reason) => panic!("{subject}: held_answer failed: {reason}"),
    }
}

/// The held call of the outbox batch reads `CallNotYetApplied` while the relay holds its row.
pub async fn assert_call_not_yet_applied<D: HeldCall>(app: &Client, call: &D, subject: &str)
where
    D::ApplyOutcome: std::fmt::Debug,
{
    match app.held_answer(call).await {
        Ok(HeldAnswer::CallNotYetApplied) => {}
        Ok(other) => panic!("{subject}: not CallNotYetApplied: {other:?}"),
        Err(reason) => panic!("{subject}: held_answer failed: {reason}"),
    }
}

/// The run does not exist: a fresh state read is not `Found` (`RunNotFound` or, with today's id window open,
/// `RunNotFoundMayStillCommit`).
pub async fn assert_no_run<R: RunRef>(app: &Client, run: &R, subject: &str) {
    match app.state(run).await {
        Ok(_) => panic!("{subject}: a run exists after the rollback"),
        Err(reason) => assert!(
            matches!(
                reason.code(),
                ReasonCode::RunNotFound | ReasonCode::RunNotFoundMayStillCommit
            ),
            "{subject}: {reason}"
        ),
    }
}

/// Wait for a task run to end within `bound`; a run that stays open fails with its state.
pub async fn wait_for_task_end<In, T, E>(
    app: &Client,
    run: &TaskRunRef<In, T, E>,
    bound: std::time::Duration,
) -> Result<T, WaitError<E, TaskRunEndReason>>
where
    In: serde::de::DeserializeOwned + 'static,
    T: serde::de::DeserializeOwned + 'static,
    E: PerennialError + 'static,
{
    match app.wait(run, bound).await {
        Ok(WaitAnswer::Completed(value)) => Ok(value),
        Ok(WaitAnswer::StillOpen(_)) => panic!(
            "task run {} did not end within {} s",
            run.id(),
            bound.as_secs()
        ),
        Err(failure) => Err(failure),
    }
}
