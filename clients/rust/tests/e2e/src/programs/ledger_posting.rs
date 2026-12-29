//! Scenario DUR-02: ledger posting through inline steps and database steps, with a worker killed inside an inline
//! step without retry, inside an inline step that retries a loss, and inside an open database-step transaction.
//!
//! Durable function `book_transfer` books one transfer through the database step `transfer`: it inserts the debit row,
//! waits at the gate `transfer:<id>` with the transaction open, and inserts the credit row before or after the gate
//! (`credit`). A connection that breaks at the gate meets the next statement of the body, or only the write of the step's end.
//!
//! Durable function `seal_entry` writes the process of its wake-up to the ledger and then runs the inline step `seal`
//! (retried on the loss codes; waits at the gate `seal`), in each wake-up again: the rows show the process of both.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask,
    BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask, BlockingTaskSpec,
    CallerTransaction, DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask, Definitions,
    DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution,
    IsolatedProcesses, NoError, RunStop, SharedAsyncProcesses, SharedProcessSpec,
    SharedThreadProcesses, StepError, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy, sets::StepEndReason,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, BodyAttempt, GateAnswer, LedgerError};
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, apply_blocking, start_only,
    start_only_blocking, wait_at_gate, wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const LINGER: Duration = Duration::from_secs(3);
pub const LONG_RETRY_DELAY: Duration = Duration::from_secs(5);
pub const INLINE_TIMEOUT: Duration = Duration::from_secs(30);
pub const INLINE_GATED_TIMEOUT: Duration = Duration::from_secs(45);
pub const DB_STEP_TIMEOUT: Duration = Duration::from_secs(45);
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const DATABASE_STEP_CONNECTIONS: u32 = 2;

pub const GATE_SIGN: &str = "inline_a";
pub const GATE_STAMP: &str = "inline_b";
pub const GATE_POST_ENTRY: &str = "db";
pub const POST_ENTRY_OPEN: &str = "post_entry_open";
pub const GATE_SEAL: &str = "seal";
/// The ledger body that `seal_entry` records right before it runs `seal`: its pid is the process of the wake-up. (The
/// write is the test's instrument: the durable function of an app does no I/O.)
pub const SEAL_WAKE_UP: &str = "seal_wake_up";
/// The ledger body that `transfer` records when its transaction holds its first row and waits at the gate.
pub const TRANSFER_OPEN: &str = "transfer_open";

pub fn transfer_gate(transfer_id: &str) -> String {
    format!("transfer:{transfer_id}")
}

pub const ROWS_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS e2e_ledger_rows (
    entry text NOT NULL,
    kind text NOT NULL,
    attempt integer NOT NULL
);
CREATE TABLE IF NOT EXISTS e2e_db_step_starts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL
);
";
pub const INSERT_ROW: &str =
    "INSERT INTO e2e_ledger_rows (entry, kind, attempt) VALUES ($1, $2, $3::int)";
const START_ROW: &str = "INSERT INTO e2e_db_step_starts (body, key) VALUES ($1, $2)";
const COUNT_STARTS: &str = "SELECT count(*) FROM e2e_db_step_starts WHERE body = $1 AND key = $2";

// --- Harness side and body side of the two scenario tables.

async fn pg(url: &str) -> tokio_postgres::Client {
    match ledger::connect(url).await {
        Ok(client) => client,
        Err(error) => panic!("connect to the scenario database: {error}"),
    }
}

pub async fn install_rows(url: &str) {
    let client = pg(url).await;
    if let Err(error) = client.batch_execute(ROWS_SCHEMA).await {
        panic!("install the posting tables: {error}");
    }
}

pub async fn ledger_rows(url: &str) -> Vec<(String, String, i32)> {
    let client = pg(url).await;
    let rows = match client
        .query(
            "SELECT entry, kind, attempt FROM e2e_ledger_rows ORDER BY kind, attempt",
            &[],
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => panic!("read e2e_ledger_rows: {error}"),
    };
    rows.iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

pub async fn db_step_starts(url: &str) -> BTreeMap<String, i64> {
    let client = pg(url).await;
    let rows = match client
        .query(
            "SELECT body, count(*) FROM e2e_db_step_starts GROUP BY body",
            &[],
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => panic!("read e2e_db_step_starts: {error}"),
    };
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

/// The wake-up generation that each ended attempt of a step's task run recorded, by attempt number, from the rows of the
/// attempts: no public read gives it. `task_run` is the UUID of the task run.
pub async fn attempt_generations(url: &str, task_run: &str) -> BTreeMap<i32, i64> {
    let client = pg(url).await;
    let rows = match client
        .query(
            "SELECT attempt::int, claim_generation::bigint FROM perennial.perennial_task_run_superseded_attempts \
             WHERE task_run_id = $1::text::uuid \
             UNION ALL \
             SELECT final_attempt::int, claim_generation::bigint FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1::text::uuid",
            &[&task_run],
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => panic!("read the attempts of {task_run}: {error}"),
    };
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

/// The backend pid of the session whose open step transaction wrote `e2e_ledger_rows`.
pub async fn step_session(url: &str) -> i32 {
    let client = pg(url).await;
    let rows = match client
        .query(
            "SELECT l.pid FROM pg_locks l JOIN pg_class c ON c.oid = l.relation \
             WHERE l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
             AND c.relname = 'e2e_ledger_rows' AND l.mode = 'RowExclusiveLock' AND l.granted",
            &[],
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => panic!("find the session of the step transaction: {error}"),
    };
    let pids: Vec<i32> = rows.iter().map(|row| row.get(0)).collect();
    match pids[..] {
        [pid] => pid,
        _ => panic!("one open step transaction was expected: {pids:?}"),
    }
}

pub async fn record_db_step_start_async(body: &str, key: &str) -> i32 {
    let url = match std::env::var("DATABASE_URL") {
        Ok(url) if !url.is_empty() => url,
        _ => panic!("DATABASE_URL is not set"),
    };
    let client = pg(&url).await;
    if let Err(error) = client.execute(START_ROW, &[&body, &key]).await {
        panic!("record the start of {body}: {error}");
    }
    let row = match client.query_one(COUNT_STARTS, &[&body, &key]).await {
        Ok(row) => row,
        Err(error) => panic!("count the starts of {body}: {error}"),
    };
    let count: i64 = row.get(0);
    i32::try_from(count).expect("the start count fits i32")
}

pub fn record_db_step_start_blocking(body: &str, key: &str) -> i32 {
    let body = body.to_owned();
    let key = key.to_owned();
    match std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the runtime of a database step starts");
        runtime.block_on(record_db_step_start_async(&body, &key))
    })
    .join()
    {
        Ok(count) => count,
        Err(_) => panic!("the thread that records the database step start panicked"),
    }
}

fn open_facts(number: i32) -> BodyAttempt {
    BodyAttempt {
        operation_key: "database-step".to_owned(),
        attempt: u32::try_from(number).expect("the start number fits u32"),
        fencing_token: 0,
    }
}

/// The ledger facts of a wake-up: a durable body is not an attempt.
fn wake_up_facts() -> BodyAttempt {
    BodyAttempt {
        operation_key: "wake-up".to_owned(),
        attempt: 0,
        fencing_token: 0,
    }
}

fn record_seal_wake_up(entry_id: &str) {
    if let Err(error) = ledger::record_start_blocking(SEAL_WAKE_UP, entry_id, &wake_up_facts()) {
        panic!("seal_entry {entry_id}: the ledger failed: {error}");
    }
}

/// Insert one row of a transfer in the transaction of its step.
async fn insert_transfer_row(
    tx: &mut CallerTransaction<'_>,
    transfer_id: &str,
    kind: &str,
    number: i32,
) {
    let attempt = number.to_string();
    if let Err(error) = tx
        .connection()
        .execute(
            INSERT_ROW,
            &[transfer_id.into(), kind.into(), attempt.as_str().into()],
        )
        .await
    {
        panic!("transfer {transfer_id}: insert the {kind} row: {error:?}");
    }
}

/// [`insert_transfer_row`] for a blocking body.
fn insert_transfer_row_blocking(
    tx: &mut blocking::CallerTransaction<'_>,
    transfer_id: &str,
    kind: &str,
    number: i32,
) {
    let attempt = number.to_string();
    if let Err(error) = tx.connection().execute(
        INSERT_ROW,
        &[transfer_id.into(), kind.into(), attempt.as_str().into()],
    ) {
        panic!("transfer {transfer_id}: insert the {kind} row: {error:?}");
    }
}

/// The record that the step body `transfer` stands with its transaction open.
fn check_transfer_open(transfer_id: &str, recorded: Result<(), LedgerError>) {
    if let Err(error) = recorded {
        panic!("transfer {transfer_id}: the ledger failed: {error}");
    }
}

/// The answer of the gate of `transfer`: a gate that stays closed fails the body.
fn check_transfer_gate(transfer_id: &str, answer: Result<GateAnswer, LedgerError>) {
    match answer {
        Ok(GateAnswer::Open) => {}
        Ok(GateAnswer::TimedOut(closed)) => {
            panic!(
                "transfer {transfer_id}: the gate {} was never opened",
                closed.gate
            )
        }
        Err(error) => panic!("transfer {transfer_id}: the ledger failed: {error}"),
    }
}

// --- Values.

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostingRef {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fee {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FxQuote {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitsChecked {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Signed {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamped {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryPosted {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryFlaked {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotifyIn {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Notified {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileIn {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reconciled {
    pub entry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sealed {
    pub entry_id: String,
}

/// When `transfer` writes its credit row, seen from its gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreditRow {
    BeforeTheGate,
    AfterTheGate,
}

impl CreditRow {
    pub const ALL: [CreditRow; 2] = [CreditRow::BeforeTheGate, CreditRow::AfterTheGate];

    /// The id of the transfer that writes its credit row then.
    pub fn transfer_id(self) -> &'static str {
        match self {
            CreditRow::BeforeTheGate => "before_the_gate",
            CreditRow::AfterTheGate => "after_the_gate",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferIn {
    pub transfer_id: String,
    pub credit: CreditRow,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transferred {
    pub transfer_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Posted {
    pub entry_id: String,
    pub fee: String,
    pub fx: String,
    pub limits: String,
    pub sign: String,
    pub stamp: String,
    pub entry: String,
    pub reject: String,
    pub flaky: String,
    pub bad: String,
}

#[derive(Debug, Clone, PartialEq, Eq, perennial::PerennialError, Serialize, Deserialize)]
pub enum FeeServiceBusy {
    #[perennial(code = "FEE_SERVICE_BUSY")]
    FeeServiceBusy { entry_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, perennial::PerennialError, Serialize, Deserialize)]
pub enum FxQuoteBusy {
    #[perennial(code = "FX_QUOTE_BUSY")]
    FxQuoteBusy { entry_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, perennial::PerennialError, Serialize, Deserialize)]
pub enum EntryRejected {
    #[perennial(code = "ENTRY_REJECTED")]
    EntryRejected { entry_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, perennial::PerennialError, Serialize, Deserialize)]
pub enum FlakyEntry {
    #[perennial(code = "FLAKY_ENTRY")]
    FlakyEntry { entry_id: String },
}

fn fee_retry() -> perennial::Retry<FeeServiceBusy> {
    perennial::Retry::fixed(3, RETRY_DELAY).on(FeeServiceBusy::FEE_SERVICE_BUSY)
}

fn fx_retry() -> perennial::Retry<FxQuoteBusy> {
    perennial::Retry::fixed(2, LONG_RETRY_DELAY).on(FxQuoteBusy::FX_QUOTE_BUSY)
}

fn limits_retry() -> perennial::Retry<FeeServiceBusy> {
    perennial::Retry::fixed(2, RETRY_DELAY).on(FeeServiceBusy::FEE_SERVICE_BUSY)
}

fn stamp_retry() -> perennial::Retry<NoError> {
    perennial::Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn flaky_retry() -> perennial::Retry<FlakyEntry> {
    perennial::Retry::fixed(2, RETRY_DELAY).on(FlakyEntry::FLAKY_ENTRY)
}

pub fn describe<T, E: perennial::PerennialError>(
    outcome: &Result<T, StepError<E, StepEndReason>>,
    type_name: &str,
) -> String {
    match outcome {
        Ok(_) => format!("COMPLETED {type_name}"),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            StepEndReason::BuiltInFailure(reason) => reason.code.text().to_owned(),
            StepEndReason::FailedOutcomeReturned(reason) => {
                perennial::Reason::code(reason).text().to_owned()
            }
            StepEndReason::Cancelled(reason) => reason.code.text().to_owned(),
            StepEndReason::DeadlinePassed(reason) => reason.code.text().to_owned(),
        },
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct ComputeFee;

            #[perennial::task]
            impl Task for ComputeFee {
                const NAME: &'static str = "dur02_compute_fee";
                type Input = PostingRef;
                type Output = Fee;
                type Error = FeeServiceBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_TIMEOUT).retry(fee_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: PostingRef,
                ) -> Result<Fee, AttemptStop<FeeServiceBusy>> {
                    start_only("compute_fee", &value.entry_id, &attempt).await;
                    if attempt.number() < 3 {
                        return Err(FeeServiceBusy::FeeServiceBusy {
                            entry_id: value.entry_id,
                        }
                        .into());
                    }
                    apply("fee", &value.entry_id, &attempt).await;
                    Ok(Fee {
                        entry_id: value.entry_id,
                    })
                }
            }

            pub struct QuoteFx;

            #[perennial::task]
            impl Task for QuoteFx {
                const NAME: &'static str = "dur02_quote_fx";
                type Input = PostingRef;
                type Output = FxQuote;
                type Error = FxQuoteBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_TIMEOUT).retry(fx_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: PostingRef,
                ) -> Result<FxQuote, AttemptStop<FxQuoteBusy>> {
                    start_only("quote_fx", &value.entry_id, &attempt).await;
                    if attempt.number() < 2 {
                        return Err(FxQuoteBusy::FxQuoteBusy {
                            entry_id: value.entry_id,
                        }
                        .into());
                    }
                    apply("fx", &value.entry_id, &attempt).await;
                    Ok(FxQuote {
                        entry_id: value.entry_id,
                    })
                }
            }

            pub struct CheckLimits;

            #[perennial::task]
            impl Task for CheckLimits {
                const NAME: &'static str = "dur02_check_limits";
                type Input = PostingRef;
                type Output = LimitsChecked;
                type Error = FeeServiceBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_TIMEOUT).retry(limits_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: PostingRef,
                ) -> Result<LimitsChecked, AttemptStop<FeeServiceBusy>> {
                    start_only("check_limits", &value.entry_id, &attempt).await;
                    Err(FeeServiceBusy::FeeServiceBusy {
                        entry_id: value.entry_id,
                    }
                    .into())
                }
            }

            pub struct Sign;

            #[perennial::task]
            impl Task for Sign {
                const NAME: &'static str = "dur02_sign";
                type Input = PostingRef;
                type Output = Signed;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: PostingRef,
                ) -> Result<Signed, AttemptStop<NoError>> {
                    start_only("sign", &value.entry_id, &attempt).await;
                    wait_at_gate("sign", &value.entry_id, GATE_SIGN).await;
                    apply("sign", &value.entry_id, &attempt).await;
                    Ok(Signed {
                        entry_id: value.entry_id,
                    })
                }
            }

            pub struct Stamp;

            #[perennial::task]
            impl Task for Stamp {
                const NAME: &'static str = "dur02_stamp";
                type Input = PostingRef;
                type Output = Stamped;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT).retry(stamp_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: PostingRef,
                ) -> Result<Stamped, AttemptStop<NoError>> {
                    start_only("stamp", &value.entry_id, &attempt).await;
                    wait_at_gate("stamp", &value.entry_id, GATE_STAMP).await;
                    apply("stamp", &value.entry_id, &attempt).await;
                    Ok(Stamped {
                        entry_id: value.entry_id,
                    })
                }
            }

            async_effect_task!(
                Notify,
                name = "dur02_notify",
                input = NotifyIn,
                output = Notified,
                body = "notify",
                key = |input: &NotifyIn| input.entry_id.clone(),
                result = |input: NotifyIn| Notified {
                    entry_id: input.entry_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                ReconcileStep,
                name = "dur02_reconcile_step",
                input = ReconcileIn,
                output = Reconciled,
                body = "reconcile",
                key = |input: &ReconcileIn| input.entry_id.clone(),
                result = |input: ReconcileIn| Reconciled {
                    entry_id: input.entry_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct PostEntry;

            impl DatabaseStepTask for PostEntry {
                const NAME: &'static str = "dur02_post_entry";
                type Input = PostingRef;
                type Output = EntryPosted;
                type Error = NoError;

                fn spec() -> DatabaseStepSpec<Self> {
                    DatabaseStepSpec::new(DB_STEP_TIMEOUT)
                }

                async fn run(
                    tx: &mut CallerTransaction<'_>,
                    value: PostingRef,
                ) -> Result<EntryPosted, DatabaseStepStop<NoError>> {
                    let number = record_db_step_start_async("post_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "post";
                    if let Err(error) = tx
                        .connection()
                        .execute(
                            INSERT_ROW,
                            &[entry.into(), kind.into(), attempt_text.as_str().into()],
                        )
                        .await
                    {
                        panic!("post_entry insert: {error:?}");
                    }
                    match tx
                        .now()
                        .send(Notify::call(NotifyIn {
                            entry_id: value.entry_id.clone(),
                        }))
                        .await
                    {
                        Ok(_) => {}
                        Err(reason) => panic!("post_entry send: {reason:?}"),
                    }
                    match tx
                        .now()
                        .start(Reconcile::call(ReconcileIn {
                            entry_id: value.entry_id.clone(),
                        }))
                        .await
                    {
                        Ok(_) => {}
                        Err(reason) => panic!("post_entry start: {reason:?}"),
                    }
                    if let Err(error) =
                        ledger::record_start(POST_ENTRY_OPEN, &value.entry_id, &open_facts(number))
                            .await
                    {
                        panic!("post_entry open start: {error}");
                    }
                    match ledger::wait_gate(GATE_POST_ENTRY).await {
                        Ok(ledger::GateAnswer::Open) => {}
                        Ok(ledger::GateAnswer::TimedOut(closed)) => {
                            panic!("post_entry: the gate {} was never opened", closed.gate)
                        }
                        Err(error) => panic!("post_entry gate: {error}"),
                    }
                    Ok(EntryPosted {
                        entry_id: value.entry_id,
                    })
                }
            }

            pub struct RejectEntry;

            impl DatabaseStepTask for RejectEntry {
                const NAME: &'static str = "dur02_reject_entry";
                type Input = PostingRef;
                type Output = EntryPosted;
                type Error = EntryRejected;

                fn spec() -> DatabaseStepSpec<Self> {
                    DatabaseStepSpec::new(DB_STEP_TIMEOUT)
                }

                async fn run(
                    tx: &mut CallerTransaction<'_>,
                    value: PostingRef,
                ) -> Result<EntryPosted, DatabaseStepStop<EntryRejected>> {
                    let number = record_db_step_start_async("reject_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "reject";
                    if let Err(error) = tx
                        .connection()
                        .execute(
                            INSERT_ROW,
                            &[entry.into(), kind.into(), attempt_text.as_str().into()],
                        )
                        .await
                    {
                        panic!("reject_entry insert: {error:?}");
                    }
                    Err(EntryRejected::EntryRejected {
                        entry_id: value.entry_id,
                    }
                    .into())
                }
            }

            pub struct FlakyEntryTask;

            impl DatabaseStepTask for FlakyEntryTask {
                const NAME: &'static str = "dur02_flaky_entry";
                type Input = PostingRef;
                type Output = EntryFlaked;
                type Error = FlakyEntry;

                fn spec() -> DatabaseStepSpec<Self> {
                    DatabaseStepSpec::new(DB_STEP_TIMEOUT).retry(flaky_retry())
                }

                async fn run(
                    tx: &mut CallerTransaction<'_>,
                    value: PostingRef,
                ) -> Result<EntryFlaked, DatabaseStepStop<FlakyEntry>> {
                    let number = record_db_step_start_async("flaky_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "flaky";
                    if let Err(error) = tx
                        .connection()
                        .execute(
                            INSERT_ROW,
                            &[entry.into(), kind.into(), attempt_text.as_str().into()],
                        )
                        .await
                    {
                        panic!("flaky_entry insert: {error:?}");
                    }
                    if number == 1 {
                        return Err(FlakyEntry::FlakyEntry {
                            entry_id: value.entry_id,
                        }
                        .into());
                    }
                    Ok(EntryFlaked {
                        entry_id: value.entry_id,
                    })
                }
            }

            pub struct BadEntry;

            impl DatabaseStepTask for BadEntry {
                const NAME: &'static str = "dur02_bad_entry";
                type Input = PostingRef;
                type Output = EntryPosted;
                type Error = NoError;

                fn spec() -> DatabaseStepSpec<Self> {
                    DatabaseStepSpec::new(DB_STEP_TIMEOUT)
                }

                async fn run(
                    tx: &mut CallerTransaction<'_>,
                    value: PostingRef,
                ) -> Result<EntryPosted, DatabaseStepStop<NoError>> {
                    let number = record_db_step_start_async("bad_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "bad";
                    if let Err(error) = tx
                        .connection()
                        .execute(
                            INSERT_ROW,
                            &[entry.into(), kind.into(), attempt_text.as_str().into()],
                        )
                        .await
                    {
                        panic!("bad_entry insert: {error:?}");
                    }
                    panic!("bad_entry raises on purpose");
                }
            }

            pub struct Seal;

            #[perennial::task]
            impl Task for Seal {
                const NAME: &'static str = "dur02_seal";
                type Input = PostingRef;
                type Output = Sealed;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT).retry(stamp_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: PostingRef,
                ) -> Result<Sealed, AttemptStop<NoError>> {
                    start_only("seal", &value.entry_id, &attempt).await;
                    wait_at_gate("seal", &value.entry_id, GATE_SEAL).await;
                    Ok(Sealed {
                        entry_id: value.entry_id,
                    })
                }
            }

            pub struct SealEntry;

            #[perennial::workflow]
            impl DurableFunction for SealEntry {
                const NAME: &'static str = "dur02_seal_entry";
                const VERSION: u16 = 1;
                type Input = PostingRef;
                type Output = Sealed;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: PostingRef,
                ) -> Result<Sealed, RunStop<NoError>> {
                    record_seal_wake_up(&value.entry_id);
                    match ctx.run_inline_step(Seal::inline_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct Transfer;

            impl DatabaseStepTask for Transfer {
                const NAME: &'static str = "dur02_transfer";
                type Input = TransferIn;
                type Output = Transferred;
                type Error = NoError;

                fn spec() -> DatabaseStepSpec<Self> {
                    DatabaseStepSpec::new(DB_STEP_TIMEOUT)
                }

                async fn run(
                    tx: &mut CallerTransaction<'_>,
                    value: TransferIn,
                ) -> Result<Transferred, DatabaseStepStop<NoError>> {
                    let id = value.transfer_id;
                    let number = record_db_step_start_async("transfer", &id).await;
                    insert_transfer_row(tx, &id, "debit", number).await;
                    if value.credit == CreditRow::BeforeTheGate {
                        insert_transfer_row(tx, &id, "credit", number).await;
                    }
                    check_transfer_open(
                        &id,
                        ledger::record_start(TRANSFER_OPEN, &id, &open_facts(number)).await,
                    );
                    check_transfer_gate(&id, ledger::wait_gate(&transfer_gate(&id)).await);
                    if value.credit == CreditRow::AfterTheGate {
                        insert_transfer_row(tx, &id, "credit", number).await;
                    }
                    Ok(Transferred { transfer_id: id })
                }
            }

            pub struct BookTransfer;

            #[perennial::workflow]
            impl DurableFunction for BookTransfer {
                const NAME: &'static str = "dur02_book_transfer";
                const VERSION: u16 = 1;
                type Input = TransferIn;
                type Output = Transferred;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: TransferIn,
                ) -> Result<Transferred, RunStop<NoError>> {
                    match ctx.run_database_step(Transfer::call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct Reconcile;

            #[perennial::workflow]
            impl DurableFunction for Reconcile {
                const NAME: &'static str = "dur02_reconcile";
                const VERSION: u16 = 1;
                type Input = ReconcileIn;
                type Output = Reconciled;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: ReconcileIn,
                ) -> Result<Reconciled, RunStop<NoError>> {
                    match ctx.run_step(ReconcileStep::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct PostLedger;

            #[perennial::workflow]
            impl DurableFunction for PostLedger {
                const NAME: &'static str = "dur02_post_ledger";
                const VERSION: u16 = 1;
                type Input = PostingRef;
                type Output = Posted;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: PostingRef,
                ) -> Result<Posted, RunStop<NoError>> {
                    let fee = ctx
                        .run_inline_step(ComputeFee::inline_call(value.clone()))
                        .await;
                    let fx = ctx
                        .run_inline_step(QuoteFx::inline_call(value.clone()))
                        .await;
                    let limits = ctx
                        .run_inline_step(CheckLimits::inline_call(value.clone()))
                        .await;
                    let signed = ctx.run_inline_step(Sign::inline_call(value.clone())).await;
                    let stamped = ctx.run_inline_step(Stamp::inline_call(value.clone())).await;
                    let entry = ctx.run_database_step(PostEntry::call(value.clone())).await;
                    let rejected = ctx
                        .run_database_step(RejectEntry::call(value.clone()))
                        .await;
                    let flaky = ctx
                        .run_database_step(FlakyEntryTask::call(value.clone()))
                        .await;
                    let bad = ctx.run_database_step(BadEntry::call(value.clone())).await;
                    Ok(Posted {
                        entry_id: value.entry_id,
                        fee: describe(&fee, "Fee"),
                        fx: describe(&fx, "FxQuote"),
                        limits: describe(&limits, "LimitsChecked"),
                        sign: describe(&signed, "Signed"),
                        stamp: describe(&stamped, "Stamped"),
                        entry: describe(&entry, "EntryPosted"),
                        reject: describe(&rejected, "EntryPosted"),
                        flaky: describe(&flaky, "EntryFlaked"),
                        bad: describe(&bad, "EntryPosted"),
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<ComputeFee>()
                    .task::<QuoteFx>()
                    .task::<CheckLimits>()
                    .task::<Sign>()
                    .task::<Stamp>()
                    .task::<Notify>()
                    .task::<ReconcileStep>()
                    .database_step_task::<PostEntry>()
                    .database_step_task::<RejectEntry>()
                    .database_step_task::<FlakyEntryTask>()
                    .database_step_task::<BadEntry>()
                    .task::<Seal>()
                    .database_step_task::<Transfer>()
                    .durable_function::<PostLedger>()
                    .durable_function::<Reconcile>()
                    .durable_function::<SealEntry>()
                    .durable_function::<BookTransfer>()
            }

            pub fn post_ledger_call(
                input: PostingRef,
            ) -> DurableFunctionCall<PostingRef, Posted, NoError> {
                PostLedger::call(input)
            }

            pub fn reconcile_call(
                input: ReconcileIn,
            ) -> DurableFunctionCall<ReconcileIn, Reconciled, NoError> {
                Reconcile::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    pub struct ComputeFee;

    #[perennial::task]
    impl BlockingTask for ComputeFee {
        const NAME: &'static str = "dur02_compute_fee";
        type Input = PostingRef;
        type Output = Fee;
        type Error = FeeServiceBusy;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_TIMEOUT).retry(fee_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            value: PostingRef,
        ) -> Result<Fee, AttemptStop<FeeServiceBusy>> {
            start_only_blocking("compute_fee", &value.entry_id, &attempt);
            if attempt.number() < 3 {
                return Err(FeeServiceBusy::FeeServiceBusy {
                    entry_id: value.entry_id,
                }
                .into());
            }
            apply_blocking("fee", &value.entry_id, &attempt);
            Ok(Fee {
                entry_id: value.entry_id,
            })
        }
    }

    pub struct QuoteFx;

    #[perennial::task]
    impl BlockingTask for QuoteFx {
        const NAME: &'static str = "dur02_quote_fx";
        type Input = PostingRef;
        type Output = FxQuote;
        type Error = FxQuoteBusy;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_TIMEOUT).retry(fx_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            value: PostingRef,
        ) -> Result<FxQuote, AttemptStop<FxQuoteBusy>> {
            start_only_blocking("quote_fx", &value.entry_id, &attempt);
            if attempt.number() < 2 {
                return Err(FxQuoteBusy::FxQuoteBusy {
                    entry_id: value.entry_id,
                }
                .into());
            }
            apply_blocking("fx", &value.entry_id, &attempt);
            Ok(FxQuote {
                entry_id: value.entry_id,
            })
        }
    }

    pub struct CheckLimits;

    #[perennial::task]
    impl BlockingTask for CheckLimits {
        const NAME: &'static str = "dur02_check_limits";
        type Input = PostingRef;
        type Output = LimitsChecked;
        type Error = FeeServiceBusy;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_TIMEOUT).retry(limits_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            value: PostingRef,
        ) -> Result<LimitsChecked, AttemptStop<FeeServiceBusy>> {
            start_only_blocking("check_limits", &value.entry_id, &attempt);
            Err(FeeServiceBusy::FeeServiceBusy {
                entry_id: value.entry_id,
            }
            .into())
        }
    }

    pub struct Sign;

    #[perennial::task]
    impl BlockingTask for Sign {
        const NAME: &'static str = "dur02_sign";
        type Input = PostingRef;
        type Output = Signed;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: PostingRef,
        ) -> Result<Signed, AttemptStop<NoError>> {
            start_only_blocking("sign", &value.entry_id, &attempt);
            wait_at_gate_blocking("sign", &value.entry_id, GATE_SIGN);
            apply_blocking("sign", &value.entry_id, &attempt);
            Ok(Signed {
                entry_id: value.entry_id,
            })
        }
    }

    pub struct Stamp;

    #[perennial::task]
    impl BlockingTask for Stamp {
        const NAME: &'static str = "dur02_stamp";
        type Input = PostingRef;
        type Output = Stamped;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT).retry(stamp_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            value: PostingRef,
        ) -> Result<Stamped, AttemptStop<NoError>> {
            start_only_blocking("stamp", &value.entry_id, &attempt);
            wait_at_gate_blocking("stamp", &value.entry_id, GATE_STAMP);
            apply_blocking("stamp", &value.entry_id, &attempt);
            Ok(Stamped {
                entry_id: value.entry_id,
            })
        }
    }

    blocking_effect_task!(
        Notify,
        name = "dur02_notify",
        input = NotifyIn,
        output = Notified,
        body = "notify",
        key = |input: &NotifyIn| input.entry_id.clone(),
        result = |input: NotifyIn| Notified {
            entry_id: input.entry_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    blocking_effect_task!(
        ReconcileStep,
        name = "dur02_reconcile_step",
        input = ReconcileIn,
        output = Reconciled,
        body = "reconcile",
        key = |input: &ReconcileIn| input.entry_id.clone(),
        result = |input: ReconcileIn| Reconciled {
            entry_id: input.entry_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct PostEntry;

    impl BlockingDatabaseStepTask for PostEntry {
        const NAME: &'static str = "dur02_post_entry";
        type Input = PostingRef;
        type Output = EntryPosted;
        type Error = NoError;

        fn spec() -> BlockingDatabaseStepSpec<Self> {
            BlockingDatabaseStepSpec::new(DB_STEP_TIMEOUT)
        }

        fn run(
            tx: &mut blocking::CallerTransaction<'_>,
            value: PostingRef,
        ) -> Result<EntryPosted, DatabaseStepStop<NoError>> {
            let number = record_db_step_start_blocking("post_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "post";
            if let Err(error) = tx.connection().execute(
                INSERT_ROW,
                &[entry.into(), kind.into(), attempt_text.as_str().into()],
            ) {
                panic!("post_entry insert: {error:?}");
            }
            match tx.now().send(Notify::call(NotifyIn {
                entry_id: value.entry_id.clone(),
            })) {
                Ok(_) => {}
                Err(reason) => panic!("post_entry send: {reason:?}"),
            }
            match tx.now().start(Reconcile::call(ReconcileIn {
                entry_id: value.entry_id.clone(),
            })) {
                Ok(_) => {}
                Err(reason) => panic!("post_entry start: {reason:?}"),
            }
            if let Err(error) =
                ledger::record_start_blocking(POST_ENTRY_OPEN, &value.entry_id, &open_facts(number))
            {
                panic!("post_entry open start: {error}");
            }
            match ledger::wait_gate_blocking(GATE_POST_ENTRY) {
                Ok(ledger::GateAnswer::Open) => {}
                Ok(ledger::GateAnswer::TimedOut(closed)) => {
                    panic!("post_entry: the gate {} was never opened", closed.gate)
                }
                Err(error) => panic!("post_entry gate: {error}"),
            }
            Ok(EntryPosted {
                entry_id: value.entry_id,
            })
        }
    }

    pub struct RejectEntry;

    impl BlockingDatabaseStepTask for RejectEntry {
        const NAME: &'static str = "dur02_reject_entry";
        type Input = PostingRef;
        type Output = EntryPosted;
        type Error = EntryRejected;

        fn spec() -> BlockingDatabaseStepSpec<Self> {
            BlockingDatabaseStepSpec::new(DB_STEP_TIMEOUT)
        }

        fn run(
            tx: &mut blocking::CallerTransaction<'_>,
            value: PostingRef,
        ) -> Result<EntryPosted, DatabaseStepStop<EntryRejected>> {
            let number = record_db_step_start_blocking("reject_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "reject";
            if let Err(error) = tx.connection().execute(
                INSERT_ROW,
                &[entry.into(), kind.into(), attempt_text.as_str().into()],
            ) {
                panic!("reject_entry insert: {error:?}");
            }
            Err(EntryRejected::EntryRejected {
                entry_id: value.entry_id,
            }
            .into())
        }
    }

    pub struct FlakyEntryTask;

    impl BlockingDatabaseStepTask for FlakyEntryTask {
        const NAME: &'static str = "dur02_flaky_entry";
        type Input = PostingRef;
        type Output = EntryFlaked;
        type Error = FlakyEntry;

        fn spec() -> BlockingDatabaseStepSpec<Self> {
            BlockingDatabaseStepSpec::new(DB_STEP_TIMEOUT).retry(flaky_retry())
        }

        fn run(
            tx: &mut blocking::CallerTransaction<'_>,
            value: PostingRef,
        ) -> Result<EntryFlaked, DatabaseStepStop<FlakyEntry>> {
            let number = record_db_step_start_blocking("flaky_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "flaky";
            if let Err(error) = tx.connection().execute(
                INSERT_ROW,
                &[entry.into(), kind.into(), attempt_text.as_str().into()],
            ) {
                panic!("flaky_entry insert: {error:?}");
            }
            if number == 1 {
                return Err(FlakyEntry::FlakyEntry {
                    entry_id: value.entry_id,
                }
                .into());
            }
            Ok(EntryFlaked {
                entry_id: value.entry_id,
            })
        }
    }

    pub struct BadEntry;

    impl BlockingDatabaseStepTask for BadEntry {
        const NAME: &'static str = "dur02_bad_entry";
        type Input = PostingRef;
        type Output = EntryPosted;
        type Error = NoError;

        fn spec() -> BlockingDatabaseStepSpec<Self> {
            BlockingDatabaseStepSpec::new(DB_STEP_TIMEOUT)
        }

        fn run(
            tx: &mut blocking::CallerTransaction<'_>,
            value: PostingRef,
        ) -> Result<EntryPosted, DatabaseStepStop<NoError>> {
            let number = record_db_step_start_blocking("bad_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "bad";
            if let Err(error) = tx.connection().execute(
                INSERT_ROW,
                &[entry.into(), kind.into(), attempt_text.as_str().into()],
            ) {
                panic!("bad_entry insert: {error:?}");
            }
            panic!("bad_entry raises on purpose");
        }
    }

    pub struct Seal;

    #[perennial::task]
    impl BlockingTask for Seal {
        const NAME: &'static str = "dur02_seal";
        type Input = PostingRef;
        type Output = Sealed;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT).retry(stamp_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            value: PostingRef,
        ) -> Result<Sealed, AttemptStop<NoError>> {
            start_only_blocking("seal", &value.entry_id, &attempt);
            wait_at_gate_blocking("seal", &value.entry_id, GATE_SEAL);
            Ok(Sealed {
                entry_id: value.entry_id,
            })
        }
    }

    pub struct SealEntry;

    #[perennial::workflow]
    impl BlockingDurableFunction for SealEntry {
        const NAME: &'static str = "dur02_seal_entry";
        const VERSION: u16 = 1;
        type Input = PostingRef;
        type Output = Sealed;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: PostingRef,
        ) -> Result<Sealed, RunStop<NoError>> {
            record_seal_wake_up(&value.entry_id);
            match ctx.run_inline_step(Seal::inline_call(value)) {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Transfer;

    impl BlockingDatabaseStepTask for Transfer {
        const NAME: &'static str = "dur02_transfer";
        type Input = TransferIn;
        type Output = Transferred;
        type Error = NoError;

        fn spec() -> BlockingDatabaseStepSpec<Self> {
            BlockingDatabaseStepSpec::new(DB_STEP_TIMEOUT)
        }

        fn run(
            tx: &mut blocking::CallerTransaction<'_>,
            value: TransferIn,
        ) -> Result<Transferred, DatabaseStepStop<NoError>> {
            let id = value.transfer_id;
            let number = record_db_step_start_blocking("transfer", &id);
            insert_transfer_row_blocking(tx, &id, "debit", number);
            if value.credit == CreditRow::BeforeTheGate {
                insert_transfer_row_blocking(tx, &id, "credit", number);
            }
            check_transfer_open(
                &id,
                ledger::record_start_blocking(TRANSFER_OPEN, &id, &open_facts(number)),
            );
            check_transfer_gate(&id, ledger::wait_gate_blocking(&transfer_gate(&id)));
            if value.credit == CreditRow::AfterTheGate {
                insert_transfer_row_blocking(tx, &id, "credit", number);
            }
            Ok(Transferred { transfer_id: id })
        }
    }

    pub struct BookTransfer;

    #[perennial::workflow]
    impl BlockingDurableFunction for BookTransfer {
        const NAME: &'static str = "dur02_book_transfer";
        const VERSION: u16 = 1;
        type Input = TransferIn;
        type Output = Transferred;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: TransferIn,
        ) -> Result<Transferred, RunStop<NoError>> {
            match ctx.run_database_step(Transfer::call(value)) {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Reconcile;

    #[perennial::workflow]
    impl BlockingDurableFunction for Reconcile {
        const NAME: &'static str = "dur02_reconcile";
        const VERSION: u16 = 1;
        type Input = ReconcileIn;
        type Output = Reconciled;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: ReconcileIn,
        ) -> Result<Reconciled, RunStop<NoError>> {
            match ctx.run_step(ReconcileStep::step_call(value)) {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct PostLedger;

    #[perennial::workflow]
    impl BlockingDurableFunction for PostLedger {
        const NAME: &'static str = "dur02_post_ledger";
        const VERSION: u16 = 1;
        type Input = PostingRef;
        type Output = Posted;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: PostingRef,
        ) -> Result<Posted, RunStop<NoError>> {
            let fee = ctx.run_inline_step(ComputeFee::inline_call(value.clone()));
            let fx = ctx.run_inline_step(QuoteFx::inline_call(value.clone()));
            let limits = ctx.run_inline_step(CheckLimits::inline_call(value.clone()));
            let signed = ctx.run_inline_step(Sign::inline_call(value.clone()));
            let stamped = ctx.run_inline_step(Stamp::inline_call(value.clone()));
            let entry = ctx.run_database_step(PostEntry::call(value.clone()));
            let rejected = ctx.run_database_step(RejectEntry::call(value.clone()));
            let flaky = ctx.run_database_step(FlakyEntryTask::call(value.clone()));
            let bad = ctx.run_database_step(BadEntry::call(value.clone()));
            Ok(Posted {
                entry_id: value.entry_id,
                fee: describe(&fee, "Fee"),
                fx: describe(&fx, "FxQuote"),
                limits: describe(&limits, "LimitsChecked"),
                sign: describe(&signed, "Signed"),
                stamp: describe(&stamped, "Stamped"),
                entry: describe(&entry, "EntryPosted"),
                reject: describe(&rejected, "EntryPosted"),
                flaky: describe(&flaky, "EntryFlaked"),
                bad: describe(&bad, "EntryPosted"),
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<ComputeFee>()
            .blocking_task::<QuoteFx>()
            .blocking_task::<CheckLimits>()
            .blocking_task::<Sign>()
            .blocking_task::<Stamp>()
            .blocking_task::<Notify>()
            .blocking_task::<ReconcileStep>()
            .blocking_database_step_task::<PostEntry>()
            .blocking_database_step_task::<RejectEntry>()
            .blocking_database_step_task::<FlakyEntryTask>()
            .blocking_database_step_task::<BadEntry>()
            .blocking_task::<Seal>()
            .blocking_database_step_task::<Transfer>()
            .blocking_durable_function::<PostLedger>()
            .blocking_durable_function::<Reconcile>()
            .blocking_durable_function::<SealEntry>()
            .blocking_durable_function::<BookTransfer>()
    }

    pub fn post_ledger_call(input: PostingRef) -> DurableFunctionCall<PostingRef, Posted, NoError> {
        PostLedger::call(input)
    }

    pub fn reconcile_call(
        input: ReconcileIn,
    ) -> DurableFunctionCall<ReconcileIn, Reconciled, NoError> {
        Reconcile::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    let spec = || SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS_PER_SHARED_PROCESS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new(format!("dur02-{}", mode.name()))
        .isolated(IsolatedProcesses::new(ISOLATED_PROCESSES))
        .shared_async(
            SharedAsyncProcesses::new(spec()).database_step_connections(DATABASE_STEP_CONNECTIONS),
        )
        .shared_thread(
            SharedThreadProcesses::new(spec()).database_step_connections(DATABASE_STEP_CONNECTIONS),
        )
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT).linger(LINGER))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn post_ledger_call(
    mode: Mode,
    input: PostingRef,
) -> DurableFunctionCall<PostingRef, Posted, NoError> {
    match mode {
        Mode::Isolated => isolated::post_ledger_call(input),
        Mode::SharedAsync => shared_async::post_ledger_call(input),
        Mode::SharedThread => shared_thread::post_ledger_call(input),
    }
}

pub fn seal_entry_call(
    mode: Mode,
    input: PostingRef,
) -> DurableFunctionCall<PostingRef, Sealed, NoError> {
    match mode {
        Mode::Isolated => isolated::SealEntry::call(input),
        Mode::SharedAsync => shared_async::SealEntry::call(input),
        Mode::SharedThread => shared_thread::SealEntry::call(input),
    }
}

pub fn book_transfer_call(
    mode: Mode,
    input: TransferIn,
) -> DurableFunctionCall<TransferIn, Transferred, NoError> {
    match mode {
        Mode::Isolated => isolated::BookTransfer::call(input),
        Mode::SharedAsync => shared_async::BookTransfer::call(input),
        Mode::SharedThread => shared_thread::BookTransfer::call(input),
    }
}

pub fn seal_ref(id: perennial::TaskRunId) -> TaskRunRef<PostingRef, Sealed, NoError> {
    isolated::Seal::ref_of(id)
}

pub fn transfer_ref(id: perennial::TaskRunId) -> TaskRunRef<TransferIn, Transferred, NoError> {
    task_ref_of("dur02_transfer", &id)
}

pub type PostLedgerRef = DurableRunRef<PostingRef, Posted, NoError>;
pub type ReconcileRef = DurableRunRef<ReconcileIn, Reconciled, NoError>;

pub fn post_ledger_ref(id: perennial::WorkflowRunId) -> PostLedgerRef {
    isolated::PostLedger::ref_of(id)
}

pub fn reconcile_ref(id: perennial::WorkflowRunId) -> ReconcileRef {
    isolated::Reconcile::ref_of(id)
}

pub fn check_limits_definition()
-> perennial::DefinitionRef<TaskRunRef<PostingRef, LimitsChecked, FeeServiceBusy>> {
    isolated::CheckLimits::definition()
}

pub fn compute_fee_definition()
-> perennial::DefinitionRef<TaskRunRef<PostingRef, Fee, FeeServiceBusy>> {
    isolated::ComputeFee::definition()
}

pub fn quote_fx_definition()
-> perennial::DefinitionRef<TaskRunRef<PostingRef, FxQuote, FxQuoteBusy>> {
    isolated::QuoteFx::definition()
}

pub fn sign_definition() -> perennial::DefinitionRef<TaskRunRef<PostingRef, Signed, NoError>> {
    isolated::Sign::definition()
}

pub fn stamp_definition() -> perennial::DefinitionRef<TaskRunRef<PostingRef, Stamped, NoError>> {
    isolated::Stamp::definition()
}

pub fn post_entry_definition()
-> perennial::DefinitionRef<TaskRunRef<PostingRef, EntryPosted, NoError>> {
    isolated::PostEntry::definition()
}

pub fn reject_entry_definition()
-> perennial::DefinitionRef<TaskRunRef<PostingRef, EntryPosted, EntryRejected>> {
    isolated::RejectEntry::definition()
}

pub fn flaky_entry_definition()
-> perennial::DefinitionRef<TaskRunRef<PostingRef, EntryFlaked, FlakyEntry>> {
    isolated::FlakyEntryTask::definition()
}

pub fn bad_entry_definition()
-> perennial::DefinitionRef<TaskRunRef<PostingRef, EntryPosted, NoError>> {
    isolated::BadEntry::definition()
}

pub fn reconcile_definition() -> perennial::DefinitionRef<ReconcileRef> {
    isolated::Reconcile::definition()
}

pub fn compute_fee_ref(id: perennial::TaskRunId) -> TaskRunRef<PostingRef, Fee, FeeServiceBusy> {
    isolated::ComputeFee::ref_of(id)
}

pub fn quote_fx_ref(id: perennial::TaskRunId) -> TaskRunRef<PostingRef, FxQuote, FxQuoteBusy> {
    isolated::QuoteFx::ref_of(id)
}

pub fn check_limits_ref(
    id: perennial::TaskRunId,
) -> TaskRunRef<PostingRef, LimitsChecked, FeeServiceBusy> {
    isolated::CheckLimits::ref_of(id)
}

pub fn sign_ref(id: perennial::TaskRunId) -> TaskRunRef<PostingRef, Signed, NoError> {
    isolated::Sign::ref_of(id)
}

pub fn stamp_ref(id: perennial::TaskRunId) -> TaskRunRef<PostingRef, Stamped, NoError> {
    isolated::Stamp::ref_of(id)
}

fn task_ref_of<In, T, E>(name: &str, id: &perennial::TaskRunId) -> TaskRunRef<In, T, E> {
    let wire = serde_json::json!({
        "id": id.to_string(),
        "task_name": name,
    });
    serde_json::from_value(wire).expect("a task run ref")
}

pub fn post_entry_ref(id: perennial::TaskRunId) -> TaskRunRef<PostingRef, EntryPosted, NoError> {
    task_ref_of("dur02_post_entry", &id)
}

pub fn reject_entry_ref(
    id: perennial::TaskRunId,
) -> TaskRunRef<PostingRef, EntryPosted, EntryRejected> {
    task_ref_of("dur02_reject_entry", &id)
}

pub fn flaky_entry_ref(
    id: perennial::TaskRunId,
) -> TaskRunRef<PostingRef, EntryFlaked, FlakyEntry> {
    task_ref_of("dur02_flaky_entry", &id)
}

pub fn bad_entry_ref(id: perennial::TaskRunId) -> TaskRunRef<PostingRef, EntryPosted, NoError> {
    task_ref_of("dur02_bad_entry", &id)
}
