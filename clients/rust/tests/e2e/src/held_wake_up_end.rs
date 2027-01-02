//! A hold on the end of a wake-up: a test transaction locks a row that the end needs, so the end stands still before it
//! writes.
//!
//! `perennial_release_wake_up` (core/store/baseline/0005_workflow_functions.sql) ends a wake-up that did not end its run. It
//! locks the row of the run, then takes the lock of the run, then locks the queue entry of the wake-up. The end of a
//! task run that is a step takes the lock of the run as a shared lock before it writes. So the row that a test holds
//! decides the order of a step end and the end of the wake-up:
//!
//! - [`HeldRow::WakeUpEntry`]: the end of the wake-up has the lock of the run, and a step end waits for it.
//! - [`HeldRow::Run`]: the end of the wake-up waits before the lock of the run, and a step end commits.
//!
//! [`waiting_statement`] names the end of the wake-up by the function that its statement calls. [`waiting_step_end`]
//! names the end of a step by the lock that it asks for: the statement that takes this lock has no text of its own,
//! because the pass over passed deadlines sends the same one (core/store/src/broker/terminalization.rs and
//! expiry_and_orphans.rs). Nothing here changes a row.

use std::time::Duration;

use perennial::WorkflowRunId;
use perennial_core::text_forms::WorkflowRunIdText;

use crate::harness::wait_until;
use crate::ledger;

/// The SQL function that ends a wake-up whose run goes on.
pub const WAKE_UP_END: &str = "perennial_release_wake_up";

/// The state of a queue entry that a worker holds (`perennial_wake_up_queue.state` in core/store/baseline/0001_schema.sql).
const ENTRY_CLAIMED: i16 = 2;

/// The row that the test transaction locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldRow {
    WakeUpEntry,
    Run,
}

impl HeldRow {
    fn lock_statement(self) -> &'static str {
        match self {
            HeldRow::WakeUpEntry => {
                "SELECT 1 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE"
            }
            // The weakest row lock that a `FOR UPDATE` waits for: a plain read and an update of the row go on.
            HeldRow::Run => {
                "SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = $1 FOR KEY SHARE"
            }
        }
    }
}

/// An open test transaction that holds one row of a run. A hold that drops with a failed scenario ends its session, and
/// the server gives the row back.
#[derive(Debug)]
pub struct Hold {
    connection: tokio_postgres::Client,
    backend_pid: i32,
    held: HeldEnd,
}

/// What a hold held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldEnd {
    pub row: HeldRow,
    /// The claim generation of the wake-up that had the queue entry during the hold.
    pub generation: u64,
}

impl Hold {
    /// The backend of the test transaction.
    pub fn backend_pid(&self) -> i32 {
        self.backend_pid
    }

    /// End the test transaction: the statement that waits for the row goes on. Gives what the hold held.
    pub async fn release(self) -> HeldEnd {
        self.connection
            .batch_execute("COMMIT")
            .await
            .expect("the hold ends");
        self.held
    }
}

fn uuid_of(run: &WorkflowRunId) -> uuid::Uuid {
    match WorkflowRunIdText::parse(&run.to_string()) {
        Ok(parsed) => parsed.0,
        Err(cause) => panic!("the id {run} does not parse: {cause:?}"),
    }
}

/// Hold `row` of `run`. A run whose queue entry no wake-up has fails: the end that the test wants to hold has committed
/// already.
pub async fn hold(url: &str, run: &WorkflowRunId, row: HeldRow) -> Hold {
    let connection = ledger::connect(url)
        .await
        .expect("connect the scenario database");
    // The scenario database ends a session that idles in a transaction (tests/program-support/src/database.rs); this
    // session does so on purpose.
    connection
        .batch_execute("BEGIN; SET LOCAL idle_in_transaction_session_timeout = '0'")
        .await
        .expect("the hold begins");
    let id = uuid_of(run);
    let _locked = connection
        .query(row.lock_statement(), &[&id])
        .await
        .expect("the hold locks its row");
    let entry = connection
        .query_opt(
            "SELECT claim_generation, pg_backend_pid() FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = $2",
            &[&id, &ENTRY_CLAIMED],
        )
        .await
        .expect("read the queue entry of the run");
    let Some(entry) = entry else {
        panic!("{run}: no wake-up has the queue entry, so there is no end of a wake-up to hold");
    };
    let generation: i64 = entry.get(0);
    Hold {
        backend_pid: entry.get(1),
        held: HeldEnd {
            row,
            generation: u64::try_from(generation).expect("a claim generation is not negative"),
        },
        connection,
    }
}

/// The backends whose statement calls the SQL function `function` and waits for the backend `behind` alone.
pub async fn statements_waiting(url: &str, function: &str, behind: i32) -> Vec<i32> {
    let connection = ledger::connect(url)
        .await
        .expect("connect the scenario database");
    connection
        .query(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND state = 'active' \
             AND wait_event_type = 'Lock' AND position($1 IN query) > 0 \
             AND pg_blocking_pids(pid) = ARRAY[$2::integer] ORDER BY pid",
            &[&function, &behind],
        )
        .await
        .expect("read the waiting statements")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Wait until one statement that calls `function` waits for the backend `behind`; gives its backend.
pub async fn waiting_statement(url: &str, function: &str, behind: i32, bound: Duration) -> i32 {
    let read = async || {
        let waiting = statements_waiting(url, function, behind).await;
        assert!(
            waiting.len() <= 1,
            "{} statements of {function} wait for backend {behind}: {waiting:?}",
            waiting.len()
        );
        waiting.first().copied()
    };
    wait_until(
        read,
        bound,
        &format!("a statement of {function} that waits for backend {behind}"),
    )
    .await
}

/// The backends that ask, as a shared lock, for the advisory lock of the backend `behind`, and wait for that backend
/// alone.
pub async fn step_ends_waiting(url: &str, behind: i32) -> Vec<i32> {
    let connection = ledger::connect(url)
        .await
        .expect("connect the scenario database");
    connection
        .query(
            "SELECT asked.pid FROM pg_locks had \
             JOIN pg_locks asked USING (locktype, database, classid, objid, objsubid) \
             WHERE had.pid = $1::integer AND had.locktype = 'advisory' AND had.mode = 'ExclusiveLock' AND had.granted \
             AND asked.mode = 'ShareLock' AND NOT asked.granted \
             AND pg_blocking_pids(asked.pid) = ARRAY[$1::integer] ORDER BY asked.pid",
            &[&behind],
        )
        .await
        .expect("read the requests for the lock of the run")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Wait until the end of a step stands at the lock of its run, which the wake-up end of the backend `behind` has; gives
/// its backend.
///
/// The end of a wake-up takes one advisory lock, the lock of its run. Signals, and the pass over passed deadlines, ask for
/// it as a shared lock too; so the caller sends no signal meanwhile, and no task run of the run has a deadline.
pub async fn waiting_step_end(url: &str, behind: i32, bound: Duration) -> i32 {
    let read = async || {
        let waiting = step_ends_waiting(url, behind).await;
        assert!(
            waiting.len() <= 1,
            "{} backends ask for the lock of backend {behind}: {waiting:?}",
            waiting.len()
        );
        waiting.first().copied()
    };
    wait_until(
        read,
        bound,
        &format!("a step end at the lock of the run that backend {behind} has"),
    )
    .await
}
