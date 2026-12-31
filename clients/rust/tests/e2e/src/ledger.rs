//! The ledger of a scenario: what task bodies did, written by the bodies into the scenario database.
//!
//! Bodies run in worker child processes. They record each start (with the attempt, the fencing token and the pid of
//! their process), apply effects under a business key, and wait at named gates that the harness opens. Durable bodies
//! do no I/O, so only task bodies (steps, nodes, hooks) use the ledger. The harness reads the ledger to check the
//! invariants and to place faults: a body that waits at a gate is inside a known step, and its pid is known.
//!
//! Tables (in the scenario database, beside the Perennial schema):
//! - `e2e_body_starts`: one row per body start.
//! - `e2e_effects`: one row per business key; the first apply wins.
//! - `e2e_effect_repeats`: every later apply of a key that already exists, with the operation key that made it.
//! - `e2e_gates`: one row per opened gate.
//!
//! A body of an async task calls the async functions. A body of a blocking task calls the `_blocking` functions: each
//! runs its async twin on a thread of its own, so it never blocks and never meets the runtime of the seat.
//!
//! A body finds the scenario database with [`url_of_process`]: in a worker process it is in the environment; a test
//! that runs the bodies on the test runtime in its own process names it with [`use_database_in_this_process`].

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::{PoisonError, RwLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_postgres::NoTls;

/// The variable that names the scenario database in a worker process (set by the harness).
pub const DATABASE_URL_VARIABLE: &str = "DATABASE_URL";

/// Where the bodies of this process find the scenario database.
enum BodyDatabase {
    /// In the environment, [`DATABASE_URL_VARIABLE`]: a worker process that the harness started.
    Environment,
    /// Named by the test that runs the bodies on the test runtime in its own process. Such a test does not set the
    /// environment: a change of the environment while other threads of the process run is a data race.
    Named(String),
}

/// The scenario database of the bodies of this process. A test changes it only between two scenarios.
static BODY_DATABASE: RwLock<BodyDatabase> = RwLock::new(BodyDatabase::Environment);

/// Name `url` as the scenario database of the bodies that run in this process, in the place of the environment: for a
/// test that runs them on the test runtime. A later call replaces it.
pub fn use_database_in_this_process(url: &str) {
    *BODY_DATABASE
        .write()
        .unwrap_or_else(PoisonError::into_inner) = BodyDatabase::Named(url.to_owned());
}

/// Time between two reads of a gate. Short against every step time of the scenarios (seconds).
pub const GATE_POLL: Duration = Duration::from_millis(100);

/// The longest wait of a body at a gate. It is longer than any scenario; a body that reaches it reports an error, so a
/// harness that forgot a gate fails visibly instead of hanging.
pub const GATE_BOUND: Duration = Duration::from_secs(300);

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS e2e_body_starts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    pid integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS e2e_effect_fences (
    operation_key text PRIMARY KEY,
    fence bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS e2e_effects (
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (effect, key)
);
CREATE TABLE IF NOT EXISTS e2e_effect_repeats (
    id bigserial PRIMARY KEY,
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS e2e_effect_refusals (
    id bigserial PRIMARY KEY,
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    refused_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS e2e_gates (
    gate text PRIMARY KEY,
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
";

/// Why a ledger call failed. Each variant names the subject and the cause; a body that meets one fails its attempt.
#[derive(Debug)]
pub enum LedgerError {
    /// A body process has no `DATABASE_URL`: the harness sets it, so the process was not started by the harness.
    UrlMissing,
    /// The scenario database did not accept a connection.
    Connect { cause: String },
    /// A statement failed.
    Statement { subject: String, cause: String },
    /// A stored number is outside the range of its Rust type.
    NumberOutOfRange { subject: String, cause: String },
    /// The thread of a blocking call did not give an answer.
    Thread { cause: String },
}

impl fmt::Display for LedgerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LedgerError::UrlMissing => write!(
                formatter,
                "{DATABASE_URL_VARIABLE} is not set in this process (the harness sets it)"
            ),
            LedgerError::Connect { cause } => {
                write!(formatter, "connect to the scenario database: {cause}")
            }
            LedgerError::Statement { subject, cause } => write!(formatter, "{subject}: {cause}"),
            LedgerError::NumberOutOfRange { subject, cause } => {
                write!(formatter, "{subject}: {cause}")
            }
            LedgerError::Thread { cause } => {
                write!(formatter, "the thread of a blocking ledger call: {cause}")
            }
        }
    }
}

impl std::error::Error for LedgerError {}

fn statement_error(subject: &str, cause: impl fmt::Display) -> LedgerError {
    LedgerError::Statement {
        subject: subject.to_owned(),
        cause: cause.to_string(),
    }
}

fn number_error(subject: &str, cause: impl fmt::Display) -> LedgerError {
    LedgerError::NumberOutOfRange {
        subject: subject.to_owned(),
        cause: cause.to_string(),
    }
}

/// One start of a body, as the body recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyStart {
    pub body: String,
    pub key: String,
    pub operation_key: String,
    pub attempt: u32,
    pub fencing_token: u64,
    pub pid: u32,
    pub started_at: DateTime<Utc>,
}

/// A stale attempt whose write the fence refused: its token was not above the fence of its operation key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub effect: String,
    pub key: String,
    pub operation_key: String,
    pub attempt: u32,
    pub fencing_token: u64,
}

/// The first apply of a business key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Effect {
    pub effect: String,
    pub key: String,
    pub operation_key: String,
    pub attempt: u32,
    pub fencing_token: u64,
}

/// A later apply of a business key that the ledger already holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Repeat {
    pub effect: String,
    pub key: String,
    pub operation_key: String,
    pub attempt: u32,
}

/// A body waited [`GATE_BOUND`] at a gate that the harness never opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateTimedOut {
    pub gate: String,
}

/// The body was asked to stop (a stop request of its attempt) while it waited at `gate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateStopped {
    pub gate: String,
}

/// What a wait at a gate that a stop request can end found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoppableGateAnswer {
    Open,
    TimedOut(GateTimedOut),
    Stopped(GateStopped),
}

/// The facts of the attempt that a body records with each ledger write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyAttempt {
    pub operation_key: String,
    pub attempt: u32,
    pub fencing_token: u64,
}

impl BodyAttempt {
    /// The facts of the attempt of an async body.
    pub fn of_attempt(attempt: &perennial::Attempt) -> BodyAttempt {
        BodyAttempt {
            operation_key: attempt.operation_key().to_owned(),
            attempt: attempt.number(),
            fencing_token: attempt.fencing_token(),
        }
    }

    /// The facts of the attempt of a blocking body.
    pub fn of_blocking_attempt(attempt: &perennial::blocking::Attempt) -> BodyAttempt {
        BodyAttempt {
            operation_key: attempt.operation_key().to_owned(),
            attempt: attempt.number(),
            fencing_token: attempt.fencing_token(),
        }
    }

    fn attempt_column(&self, subject: &str) -> Result<i32, LedgerError> {
        i32::try_from(self.attempt).map_err(|cause| number_error(subject, cause))
    }

    fn token_column(&self, subject: &str) -> Result<i64, LedgerError> {
        i64::try_from(self.fencing_token).map_err(|cause| number_error(subject, cause))
    }
}

/// The scenario database of the bodies of this process: the one that [`use_database_in_this_process`] named, else the
/// one of the environment.
///
/// Errors: [`LedgerError::UrlMissing`] when neither names one.
pub fn url_of_process() -> Result<String, LedgerError> {
    match &*BODY_DATABASE.read().unwrap_or_else(PoisonError::into_inner) {
        BodyDatabase::Named(url) => Ok(url.clone()),
        BodyDatabase::Environment => match std::env::var(DATABASE_URL_VARIABLE) {
            Ok(url) if !url.is_empty() => Ok(url),
            Ok(_) | Err(_) => Err(LedgerError::UrlMissing),
        },
    }
}

/// A connection that ends when it drops: its driver task ends with the client.
pub async fn connect(url: &str) -> Result<tokio_postgres::Client, LedgerError> {
    let (client, connection) =
        tokio_postgres::connect(url, NoTls)
            .await
            .map_err(|cause| LedgerError::Connect {
                cause: cause.to_string(),
            })?;
    let _driver = tokio::spawn(async move {
        // The driver ends when the client drops; its own error shows in the statement that was running.
        let _ended = connection.await;
    });
    Ok(client)
}

// --- Harness side

/// Create the ledger tables in the scenario database.
pub async fn install(url: &str) -> Result<(), LedgerError> {
    let client = connect(url).await?;
    client
        .batch_execute(SCHEMA)
        .await
        .map_err(|cause| statement_error("create the ledger tables", cause))
}

pub async fn open_gate(url: &str, gate: &str) -> Result<(), LedgerError> {
    let client = connect(url).await?;
    let _rows = client
        .execute(
            "INSERT INTO e2e_gates (gate) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&gate],
        )
        .await
        .map_err(|cause| statement_error("open a gate", cause))?;
    Ok(())
}

fn unsigned(value: i32, subject: &str) -> Result<u32, LedgerError> {
    u32::try_from(value).map_err(|cause| number_error(subject, cause))
}

fn unsigned_token(value: i64, subject: &str) -> Result<u64, LedgerError> {
    u64::try_from(value).map_err(|cause| number_error(subject, cause))
}

/// Every body start, oldest first; those of `body` when it is given.
pub async fn body_starts(url: &str, body: Option<&str>) -> Result<Vec<BodyStart>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT body, key, operation_key, attempt, fencing_token, pid, started_at FROM e2e_body_starts \
             WHERE $1::text IS NULL OR body = $1::text ORDER BY id",
            &[&body],
        )
        .await
        .map_err(|cause| statement_error("read the body starts", cause))?;
    let subject = "a body start of the ledger";
    rows.iter()
        .map(|row| {
            Ok(BodyStart {
                body: row.get(0),
                key: row.get(1),
                operation_key: row.get(2),
                attempt: unsigned(row.get(3), subject)?,
                fencing_token: unsigned_token(row.get(4), subject)?,
                pid: unsigned(row.get(5), subject)?,
                started_at: row.get(6),
            })
        })
        .collect()
}

/// Every first apply of a key, in the order of effect and key.
pub async fn effects(url: &str) -> Result<Vec<Effect>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query("SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effects ORDER BY effect, key", &[])
        .await
        .map_err(|cause| statement_error("read the effects", cause))?;
    let subject = "an effect of the ledger";
    rows.iter()
        .map(|row| {
            Ok(Effect {
                effect: row.get(0),
                key: row.get(1),
                operation_key: row.get(2),
                attempt: unsigned(row.get(3), subject)?,
                fencing_token: unsigned_token(row.get(4), subject)?,
            })
        })
        .collect()
}

/// Every later apply of a key, oldest first.
pub async fn repeats(url: &str) -> Result<Vec<Repeat>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT effect, key, operation_key, attempt FROM e2e_effect_repeats ORDER BY id",
            &[],
        )
        .await
        .map_err(|cause| statement_error("read the repeats", cause))?;
    let subject = "a repeat of the ledger";
    rows.iter()
        .map(|row| {
            Ok(Repeat {
                effect: row.get(0),
                key: row.get(1),
                operation_key: row.get(2),
                attempt: unsigned(row.get(3), subject)?,
            })
        })
        .collect()
}

/// Every write of a stale attempt that the fence refused, oldest first.
pub async fn refusals(url: &str) -> Result<Vec<Refusal>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effect_refusals ORDER BY id",
            &[],
        )
        .await
        .map_err(|cause| statement_error("read the refusals", cause))?;
    let subject = "a refusal of the ledger";
    rows.iter()
        .map(|row| {
            Ok(Refusal {
                effect: row.get(0),
                key: row.get(1),
                operation_key: row.get(2),
                attempt: unsigned(row.get(3), subject)?,
                fencing_token: unsigned_token(row.get(4), subject)?,
            })
        })
        .collect()
}

/// The database time of each start of `body`, by business key, oldest first (for order checks).
pub async fn start_times(
    url: &str,
    body: &str,
) -> Result<BTreeMap<String, Vec<DateTime<Utc>>>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT key, started_at FROM e2e_body_starts WHERE body = $1 ORDER BY id",
            &[&body],
        )
        .await
        .map_err(|cause| statement_error("read the start times", cause))?;
    let mut times: BTreeMap<String, Vec<DateTime<Utc>>> = BTreeMap::new();
    for row in &rows {
        times.entry(row.get(0)).or_default().push(row.get(1));
    }
    Ok(times)
}

/// The database time at which each key of `effect` was first applied (for order checks).
pub async fn effect_times(
    url: &str,
    effect: &str,
) -> Result<BTreeMap<String, DateTime<Utc>>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT key, applied_at FROM e2e_effects WHERE effect = $1",
            &[&effect],
        )
        .await
        .map_err(|cause| statement_error("read the effect times", cause))?;
    Ok(rows
        .iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, DateTime<Utc>>(1)))
        .collect())
}

// --- Body side, async form

/// Record one start of the body `body` for the business key `key`.
pub async fn record_start(body: &str, key: &str, facts: &BodyAttempt) -> Result<(), LedgerError> {
    record_start_at(&url_of_process()?, body, key, facts).await
}

/// [`record_start`] on the database at `url`.
pub async fn record_start_at(
    url: &str,
    body: &str,
    key: &str,
    facts: &BodyAttempt,
) -> Result<(), LedgerError> {
    let subject = "record a body start";
    let (attempt, token) = (facts.attempt_column(subject)?, facts.token_column(subject)?);
    let pid = i32::try_from(std::process::id()).map_err(|cause| number_error(subject, cause))?;
    let client = connect(url).await?;
    let _rows = client
        .execute(
            "INSERT INTO e2e_body_starts (body, key, operation_key, attempt, fencing_token, pid) VALUES ($1, $2, $3, $4, $5, $6)",
            &[&body, &key, &facts.operation_key, &attempt, &token, &pid],
        )
        .await
        .map_err(|cause| statement_error(subject, cause))?;
    Ok(())
}

/// Apply the effect `effect` of the business key `key` once. Take the fence of the operation key with the attempt's
/// token first: a token below the fence is a stale write, refused and kept as a refusal. A later apply by an attempt
/// that holds the fence is kept as a repeat.
pub async fn apply_effect(effect: &str, key: &str, facts: &BodyAttempt) -> Result<(), LedgerError> {
    apply_effect_at(&url_of_process()?, effect, key, facts).await
}

/// [`apply_effect`] on the database at `url`.
pub async fn apply_effect_at(
    url: &str,
    effect: &str,
    key: &str,
    facts: &BodyAttempt,
) -> Result<(), LedgerError> {
    let subject = "apply an effect";
    let (attempt, token) = (facts.attempt_column(subject)?, facts.token_column(subject)?);
    let mut client = connect(url).await?;
    let transaction = client
        .transaction()
        .await
        .map_err(|cause| statement_error("begin the effect transaction", cause))?;
    let fence = transaction
        .query_opt(
            "INSERT INTO e2e_effect_fences (operation_key, fence) VALUES ($1, $2) \
             ON CONFLICT (operation_key) DO UPDATE SET fence = EXCLUDED.fence \
             WHERE e2e_effect_fences.fence <= EXCLUDED.fence RETURNING fence",
            &[&facts.operation_key, &token],
        )
        .await
        .map_err(|cause| statement_error("take the effect fence", cause))?;
    if fence.is_none() {
        let _rows = transaction
            .execute(
                "INSERT INTO e2e_effect_refusals (effect, key, operation_key, attempt, fencing_token) VALUES ($1, $2, $3, $4, $5)",
                &[&effect, &key, &facts.operation_key, &attempt, &token],
            )
            .await
            .map_err(|cause| statement_error("keep a refused effect", cause))?;
    } else {
        let first = transaction
            .query_opt(
                "INSERT INTO e2e_effects (effect, key, operation_key, attempt, fencing_token) VALUES ($1, $2, $3, $4, $5) \
                 ON CONFLICT (effect, key) DO NOTHING RETURNING effect",
                &[&effect, &key, &facts.operation_key, &attempt, &token],
            )
            .await
            .map_err(|cause| statement_error(subject, cause))?;
        if first.is_none() {
            let _rows = transaction
                .execute(
                    "INSERT INTO e2e_effect_repeats (effect, key, operation_key, attempt, fencing_token) VALUES ($1, $2, $3, $4, $5)",
                    &[&effect, &key, &facts.operation_key, &attempt, &token],
                )
                .await
                .map_err(|cause| statement_error("keep a repeated effect", cause))?;
        }
    }
    transaction
        .commit()
        .await
        .map_err(|cause| statement_error("commit the effect transaction", cause))?;
    Ok(())
}

async fn gate_is_open(client: &tokio_postgres::Client, gate: &str) -> Result<bool, LedgerError> {
    let row = client
        .query_opt("SELECT 1 FROM e2e_gates WHERE gate = $1", &[&gate])
        .await
        .map_err(|cause| statement_error("read a gate", cause))?;
    Ok(row.is_some())
}

/// What a wait at a gate found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateAnswer {
    Open,
    TimedOut(GateTimedOut),
}

/// Wait until the harness opens `gate`; [`GateAnswer::TimedOut`] after [`GATE_BOUND`].
pub async fn wait_gate(gate: &str) -> Result<GateAnswer, LedgerError> {
    wait_gate_at(&url_of_process()?, gate, GATE_BOUND).await
}

/// [`wait_gate`] on the database at `url`, with the bound `bound`.
pub async fn wait_gate_at(
    url: &str,
    gate: &str,
    bound: Duration,
) -> Result<GateAnswer, LedgerError> {
    let deadline = Instant::now() + bound;
    let client = connect(url).await?;
    while Instant::now() < deadline {
        if gate_is_open(&client, gate).await? {
            return Ok(GateAnswer::Open);
        }
        tokio::time::sleep(GATE_POLL).await;
    }
    Ok(GateAnswer::TimedOut(GateTimedOut {
        gate: gate.to_owned(),
    }))
}

/// Like [`wait_gate`], and ends as soon as `stop_requested()` is true: a body that ends at the first stop request, as
/// a thread body must (a thread seat cannot be cancelled).
pub async fn wait_gate_or_stop(
    gate: &str,
    stop_requested: impl Fn() -> bool,
) -> Result<StoppableGateAnswer, LedgerError> {
    wait_gate_or_stop_at(&url_of_process()?, gate, GATE_BOUND, stop_requested).await
}

/// [`wait_gate_or_stop`] on the database at `url`, with the bound `bound`.
pub async fn wait_gate_or_stop_at(
    url: &str,
    gate: &str,
    bound: Duration,
    stop_requested: impl Fn() -> bool,
) -> Result<StoppableGateAnswer, LedgerError> {
    let deadline = Instant::now() + bound;
    let client = connect(url).await?;
    while Instant::now() < deadline {
        if gate_is_open(&client, gate).await? {
            return Ok(StoppableGateAnswer::Open);
        }
        if stop_requested() {
            return Ok(StoppableGateAnswer::Stopped(GateStopped {
                gate: gate.to_owned(),
            }));
        }
        tokio::time::sleep(GATE_POLL).await;
    }
    Ok(StoppableGateAnswer::TimedOut(GateTimedOut {
        gate: gate.to_owned(),
    }))
}

// --- Body side, blocking form (blocking bodies)

/// Run `work` on a thread of its own with a runtime of its own, and wait for its answer.
fn on_own_thread<T, Work>(work: Work) -> Result<T, LedgerError>
where
    T: Send + 'static,
    Work: Future<Output = Result<T, LedgerError>> + Send + 'static,
{
    let handle = std::thread::Builder::new()
        .name("e2e-ledger".to_owned())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|cause| LedgerError::Thread {
                    cause: format!("the runtime did not start: {cause}"),
                })?;
            runtime.block_on(work)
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

pub fn record_start_blocking(
    body: &str,
    key: &str,
    facts: &BodyAttempt,
) -> Result<(), LedgerError> {
    let (body, key, facts) = (body.to_owned(), key.to_owned(), facts.clone());
    on_own_thread(async move { record_start(&body, &key, &facts).await })
}

pub fn apply_effect_blocking(
    effect: &str,
    key: &str,
    facts: &BodyAttempt,
) -> Result<(), LedgerError> {
    let (effect, key, facts) = (effect.to_owned(), key.to_owned(), facts.clone());
    on_own_thread(async move { apply_effect(&effect, &key, &facts).await })
}

/// The database clock now, as a body reads it from the database of its worker.
pub fn database_time_blocking() -> Result<DateTime<Utc>, LedgerError> {
    let url = url_of_process()?;
    on_own_thread(async move {
        let client = connect(&url).await?;
        let row = client
            .query_one("SELECT clock_timestamp()", &[])
            .await
            .map_err(|cause| statement_error("read the database clock", cause))?;
        Ok(row.get(0))
    })
}

pub fn wait_gate_blocking(gate: &str) -> Result<GateAnswer, LedgerError> {
    let gate = gate.to_owned();
    on_own_thread(async move { wait_gate(&gate).await })
}

/// [`wait_gate_or_stop`] for a blocking body. The body runs on a blocking thread of its seat, so the wait runs on a
/// current-thread runtime of its own and reads the stop request between gate polls.
pub fn wait_gate_or_stop_blocking(
    gate: &str,
    stop_requested: impl Fn() -> bool,
) -> Result<StoppableGateAnswer, LedgerError> {
    let url = url_of_process()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|cause| LedgerError::Thread {
            cause: format!("the runtime did not start: {cause}"),
        })?;
    runtime.block_on(wait_gate_or_stop_at(&url, gate, GATE_BOUND, stop_requested))
}
