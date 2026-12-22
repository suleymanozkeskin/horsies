//! Scenario DUR-02: ledger posting through inline steps and database steps, with a worker killed inside an inline
//! step without retry, inside an inline step that retries a loss, and inside an open database-step transaction.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies::blocking;
use horsies::{
    Attempt, AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask,
    BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask, BlockingTaskSpec,
    CallerTransaction, DatabaseStepSpec, DatabaseStepTask, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, IsolatedProcesses, NoError,
    RunStop, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, StepEndReason,
    StepError, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, BodyAttempt};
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

#[derive(Debug, Clone, PartialEq, Eq, horsies::HorsiesError, Serialize, Deserialize)]
pub enum FeeServiceBusy {
    #[horsies(code = "FEE_SERVICE_BUSY")]
    FeeServiceBusy { entry_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, horsies::HorsiesError, Serialize, Deserialize)]
pub enum FxQuoteBusy {
    #[horsies(code = "FX_QUOTE_BUSY")]
    FxQuoteBusy { entry_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, horsies::HorsiesError, Serialize, Deserialize)]
pub enum EntryRejected {
    #[horsies(code = "ENTRY_REJECTED")]
    EntryRejected { entry_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, horsies::HorsiesError, Serialize, Deserialize)]
pub enum FlakyEntry {
    #[horsies(code = "FLAKY_ENTRY")]
    FlakyEntry { entry_id: String },
}

fn fee_retry() -> horsies::Retry<FeeServiceBusy> {
    horsies::Retry::fixed(3, RETRY_DELAY).on(FeeServiceBusy::FEE_SERVICE_BUSY)
}

fn fx_retry() -> horsies::Retry<FxQuoteBusy> {
    horsies::Retry::fixed(2, LONG_RETRY_DELAY).on(FxQuoteBusy::FX_QUOTE_BUSY)
}

fn limits_retry() -> horsies::Retry<FeeServiceBusy> {
    horsies::Retry::fixed(2, RETRY_DELAY).on(FeeServiceBusy::FEE_SERVICE_BUSY)
}

fn stamp_retry() -> horsies::Retry<NoError> {
    horsies::Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn flaky_retry() -> horsies::Retry<FlakyEntry> {
    horsies::Retry::fixed(2, RETRY_DELAY).on(FlakyEntry::FLAKY_ENTRY)
}

pub fn describe<T, E: horsies::HorsiesError>(
    outcome: &Result<T, StepError<E, StepEndReason>>,
    type_name: &str,
) -> String {
    match outcome {
        Ok(_) => format!("COMPLETED {type_name}"),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            StepEndReason::SystemFailure(reason) => reason.code.text().to_owned(),
            StepEndReason::FailedOutcomeReturned(reason) => {
                horsies::Reason::code(reason).text().to_owned()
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
            use horsies::CallerConnection;

            pub struct ComputeFee;

            #[horsies::task]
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

            #[horsies::task]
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

            #[horsies::task]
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

            #[horsies::task]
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

            #[horsies::task]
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
                ) -> Result<EntryPosted, NoError> {
                    let number = record_db_step_start_async("post_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "post";
                    if let Err(error) = tx
                        .connection()
                        .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
                        .await
                    {
                        panic!("post_entry insert: {error:?}");
                    }
                    match tx
                        .send(Notify::call(NotifyIn {
                            entry_id: value.entry_id.clone(),
                        }))
                        .await
                    {
                        Ok(_) => {}
                        Err(reason) => panic!("post_entry send: {reason:?}"),
                    }
                    match tx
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
                ) -> Result<EntryPosted, EntryRejected> {
                    let number = record_db_step_start_async("reject_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "reject";
                    if let Err(error) = tx
                        .connection()
                        .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
                        .await
                    {
                        panic!("reject_entry insert: {error:?}");
                    }
                    Err(EntryRejected::EntryRejected {
                        entry_id: value.entry_id,
                    })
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
                ) -> Result<EntryFlaked, FlakyEntry> {
                    let number = record_db_step_start_async("flaky_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "flaky";
                    if let Err(error) = tx
                        .connection()
                        .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
                        .await
                    {
                        panic!("flaky_entry insert: {error:?}");
                    }
                    if number == 1 {
                        return Err(FlakyEntry::FlakyEntry {
                            entry_id: value.entry_id,
                        });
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
                ) -> Result<EntryPosted, NoError> {
                    let number = record_db_step_start_async("bad_entry", &value.entry_id).await;
                    let attempt_text = number.to_string();
                    let entry = value.entry_id.as_str();
                    let kind = "bad";
                    if let Err(error) = tx
                        .connection()
                        .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
                        .await
                    {
                        panic!("bad_entry insert: {error:?}");
                    }
                    panic!("bad_entry raises on purpose");
                }
            }

            pub struct Reconcile;

            #[horsies::workflow]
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
                    match ctx.run_step(ReconcileStep::call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct PostLedger;

            #[horsies::workflow]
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
                    .durable_function::<PostLedger>()
                    .durable_function::<Reconcile>()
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
    use horsies::blocking::CallerConnection;

    pub struct ComputeFee;

    #[horsies::task]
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

    #[horsies::task]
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

    #[horsies::task]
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

    #[horsies::task]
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

    #[horsies::task]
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
        ) -> Result<EntryPosted, NoError> {
            let number = record_db_step_start_blocking("post_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "post";
            if let Err(error) = tx
                .connection()
                .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
            {
                panic!("post_entry insert: {error:?}");
            }
            match tx.send(Notify::call(NotifyIn {
                entry_id: value.entry_id.clone(),
            })) {
                Ok(_) => {}
                Err(reason) => panic!("post_entry send: {reason:?}"),
            }
            match tx.start(Reconcile::call(ReconcileIn {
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
        ) -> Result<EntryPosted, EntryRejected> {
            let number = record_db_step_start_blocking("reject_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "reject";
            if let Err(error) = tx
                .connection()
                .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
            {
                panic!("reject_entry insert: {error:?}");
            }
            Err(EntryRejected::EntryRejected {
                entry_id: value.entry_id,
            })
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
        ) -> Result<EntryFlaked, FlakyEntry> {
            let number = record_db_step_start_blocking("flaky_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "flaky";
            if let Err(error) = tx
                .connection()
                .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
            {
                panic!("flaky_entry insert: {error:?}");
            }
            if number == 1 {
                return Err(FlakyEntry::FlakyEntry {
                    entry_id: value.entry_id,
                });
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
        ) -> Result<EntryPosted, NoError> {
            let number = record_db_step_start_blocking("bad_entry", &value.entry_id);
            let attempt_text = number.to_string();
            let entry = value.entry_id.as_str();
            let kind = "bad";
            if let Err(error) = tx
                .connection()
                .execute(INSERT_ROW, &[entry, kind, attempt_text.as_str()])
            {
                panic!("bad_entry insert: {error:?}");
            }
            panic!("bad_entry raises on purpose");
        }
    }

    pub struct Reconcile;

    #[horsies::workflow]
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
            match ctx.run_step(ReconcileStep::call(value)) {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct PostLedger;

    #[horsies::workflow]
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
            .blocking_durable_function::<PostLedger>()
            .blocking_durable_function::<Reconcile>()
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

pub type PostLedgerRef = DurableRunRef<PostingRef, Posted, NoError>;
pub type ReconcileRef = DurableRunRef<ReconcileIn, Reconciled, NoError>;

pub fn post_ledger_ref(id: horsies::WorkflowRunId) -> PostLedgerRef {
    isolated::PostLedger::ref_of(id)
}

pub fn reconcile_ref(id: horsies::WorkflowRunId) -> ReconcileRef {
    isolated::Reconcile::ref_of(id)
}

pub fn check_limits_definition()
-> horsies::DefinitionRef<TaskRunRef<PostingRef, LimitsChecked, FeeServiceBusy>> {
    isolated::CheckLimits::definition()
}

pub fn compute_fee_definition()
-> horsies::DefinitionRef<TaskRunRef<PostingRef, Fee, FeeServiceBusy>> {
    isolated::ComputeFee::definition()
}

pub fn quote_fx_definition() -> horsies::DefinitionRef<TaskRunRef<PostingRef, FxQuote, FxQuoteBusy>>
{
    isolated::QuoteFx::definition()
}

pub fn sign_definition() -> horsies::DefinitionRef<TaskRunRef<PostingRef, Signed, NoError>> {
    isolated::Sign::definition()
}

pub fn stamp_definition() -> horsies::DefinitionRef<TaskRunRef<PostingRef, Stamped, NoError>> {
    isolated::Stamp::definition()
}

pub fn post_entry_definition()
-> horsies::DefinitionRef<TaskRunRef<PostingRef, EntryPosted, NoError>> {
    isolated::PostEntry::definition()
}

pub fn reject_entry_definition()
-> horsies::DefinitionRef<TaskRunRef<PostingRef, EntryPosted, EntryRejected>> {
    isolated::RejectEntry::definition()
}

pub fn flaky_entry_definition()
-> horsies::DefinitionRef<TaskRunRef<PostingRef, EntryFlaked, FlakyEntry>> {
    isolated::FlakyEntryTask::definition()
}

pub fn bad_entry_definition() -> horsies::DefinitionRef<TaskRunRef<PostingRef, EntryPosted, NoError>>
{
    isolated::BadEntry::definition()
}

pub fn reconcile_definition() -> horsies::DefinitionRef<ReconcileRef> {
    isolated::Reconcile::definition()
}

pub fn compute_fee_ref(id: horsies::TaskRunId) -> TaskRunRef<PostingRef, Fee, FeeServiceBusy> {
    isolated::ComputeFee::ref_of(id)
}

pub fn quote_fx_ref(id: horsies::TaskRunId) -> TaskRunRef<PostingRef, FxQuote, FxQuoteBusy> {
    isolated::QuoteFx::ref_of(id)
}

pub fn check_limits_ref(
    id: horsies::TaskRunId,
) -> TaskRunRef<PostingRef, LimitsChecked, FeeServiceBusy> {
    isolated::CheckLimits::ref_of(id)
}

pub fn sign_ref(id: horsies::TaskRunId) -> TaskRunRef<PostingRef, Signed, NoError> {
    isolated::Sign::ref_of(id)
}

pub fn stamp_ref(id: horsies::TaskRunId) -> TaskRunRef<PostingRef, Stamped, NoError> {
    isolated::Stamp::ref_of(id)
}

fn task_ref_of<In, T, E>(name: &str, id: &horsies::TaskRunId) -> TaskRunRef<In, T, E> {
    let wire = serde_json::json!({
        "id": id.to_string(),
        "name": name,
    });
    serde_json::from_value(wire).expect("a task run ref")
}

pub fn post_entry_ref(id: horsies::TaskRunId) -> TaskRunRef<PostingRef, EntryPosted, NoError> {
    task_ref_of("dur02_post_entry", &id)
}

pub fn reject_entry_ref(
    id: horsies::TaskRunId,
) -> TaskRunRef<PostingRef, EntryPosted, EntryRejected> {
    task_ref_of("dur02_reject_entry", &id)
}

pub fn flaky_entry_ref(id: horsies::TaskRunId) -> TaskRunRef<PostingRef, EntryFlaked, FlakyEntry> {
    task_ref_of("dur02_flaky_entry", &id)
}

pub fn bad_entry_ref(id: horsies::TaskRunId) -> TaskRunRef<PostingRef, EntryPosted, NoError> {
    task_ref_of("dur02_bad_entry", &id)
}
