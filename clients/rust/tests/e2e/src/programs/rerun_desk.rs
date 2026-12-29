//! Scenario TXN-03: the payout desk, a keyed task rerun through the outbox relay of an app database.
//!
//! The task `pay_out(PayoutIn)` refuses with its declared error `PayoutRefused` on its first start for a payout ref and
//! pays on every later start (the ledger counts the starts). Each body writes the text of its origin into the ledger
//! effect `origin`, so the scenario reads how the relay made the run.
//!
//! The worker reads the app database URL from `PERENNIAL_APP_DATABASE_URL`; its relay of the `payouts` app database polls
//! every 200 ms.

use std::time::Duration;

use perennial::{
    AppDatabase, Attempt, AttemptStop, Client, Config, Database, Definitions, Execution,
    InvalidConfig, PerennialError, RelayWake, SharedAsyncProcesses, SharedProcessSpec, Task,
    TaskCall, TaskRunRef, TaskSpec, Worker, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::ledger;
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{BODY_TIMEOUT, apply, start_only};
use crate::selection::{Mode, Selection};

pub const PAYOUTS_DATABASE: &str = "payouts";
pub const APP_DATABASE_URL_VARIABLE: &str = "PERENNIAL_APP_DATABASE_URL";
/// The poll interval of the relay of the `payouts` app database.
pub const POLL_EVERY: Duration = Duration::from_millis(200);
/// The number of starts of one payout ref that end in `PayoutRefused`: the source run refuses, every later run pays.
pub const REFUSED_STARTS: usize = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PayoutIn {
    pub reference: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Paid {
    pub reference: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum PayoutRefused {
    #[perennial(code = "PAYOUT_REFUSED")]
    PayoutRefused { reference: String },
}

async fn starts_before(reference: &str) -> usize {
    let url = std::env::var(ledger::DATABASE_URL_VARIABLE).unwrap_or_else(|_| {
        panic!(
            "{} is not set in this process",
            ledger::DATABASE_URL_VARIABLE
        )
    });
    ledger::body_starts(&url, Some("pay_out"))
        .await
        .unwrap_or_else(|error| panic!("read the body starts of pay_out: {error}"))
        .iter()
        .filter(|start| start.key == reference)
        .count()
}

pub struct PayOut;
#[perennial::task]
impl Task for PayOut {
    const NAME: &'static str = "txn03_pay_out";
    type Input = PayoutIn;
    type Output = Paid;
    type Error = PayoutRefused;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: PayoutIn) -> Result<Paid, AttemptStop<PayoutRefused>> {
        let before = starts_before(&value.reference).await;
        start_only("pay_out", &value.reference, &attempt).await;
        let origin = format!("{}:{}:{:?}", value.reference, before, attempt.origin());
        apply("origin", &origin, &attempt).await;
        if before < REFUSED_STARTS {
            return Err(PayoutRefused::PayoutRefused {
                reference: value.reference,
            }
            .into());
        }
        apply("payout", &value.reference, &attempt).await;
        Ok(Paid {
            reference: value.reference,
        })
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => Definitions::new().task::<PayOut>(),
        Mode::Isolated | Mode::SharedThread => panic!("TXN-03 runs on shared async seats"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => {
            let spec = SharedProcessSpec {
                count: 1,
                seats_per_process: 4,
                max_drain_time: MAX_DRAIN_TIME,
            };
            Worker::new("txn03-poll")
                .shared_async(SharedAsyncProcesses::new(spec))
                .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
                .claim_lease(CLAIM_LEASE)
                .beat_interval(BEAT_INTERVAL)
                .self_stop_after(SELF_STOP_AFTER)
                .liveness_margin(LIVENESS_MARGIN)
                .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
        }
        Mode::Isolated | Mode::SharedThread => panic!("TXN-03 runs on shared async seats"),
    }
}

/// The `payouts` app database when its URL is in `PERENNIAL_APP_DATABASE_URL`.
pub fn app_databases_of_env() -> Vec<AppDatabase> {
    match std::env::var(APP_DATABASE_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => {
            vec![AppDatabase::new(
                PAYOUTS_DATABASE,
                url,
                RelayWake::Poll(POLL_EVERY),
            )]
        }
        Ok(_) | Err(_) => Vec::new(),
    }
}

/// The client of a worker process for `selection`: the worker profile and the app database of the environment.
pub fn create_worker_client(
    selection: Selection,
    database_url: &str,
) -> Result<Client, InvalidConfig> {
    let mut config = Config::new(Database::new(database_url)).worker(worker(selection.mode));
    for database in app_databases_of_env() {
        config = config.app_database(database);
    }
    Client::create(definitions(selection.mode), config)
}

/// A producer client with the `payouts` app database and a poll relay wake of 200 ms.
pub fn producer_with_app_database(
    mode: Mode,
    database_url: &str,
    app_url: &str,
) -> Result<Client, InvalidConfig> {
    let config = Config::new(Database::new(database_url)).app_database(AppDatabase::new(
        PAYOUTS_DATABASE,
        app_url,
        RelayWake::Poll(POLL_EVERY),
    ));
    Client::create(definitions(mode), config)
}

pub fn pay_out_call(input: PayoutIn) -> TaskCall<PayoutIn, Paid, PayoutRefused> {
    PayOut::call(input)
}

pub type PayOutRef = TaskRunRef<PayoutIn, Paid, PayoutRefused>;
