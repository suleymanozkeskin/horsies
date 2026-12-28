//! The generated-program ledger: body starts (with run id and input digest), effects, repeats and db rows.

use std::future::Future;
use std::time::Duration;

use tokio_postgres::NoTls;

use crate::ledger::LedgerError;

pub const DATABASE_URL_VARIABLE: &str = "DATABASE_URL";
pub const DB_ROWS_TABLE: &str = "public.e2e_db_rows";
pub const DB_ROWS_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS public.e2e_db_rows (id bigserial PRIMARY KEY, key text NOT NULL)";
pub const DB_ROW_INSERT: &str = "INSERT INTO public.e2e_db_rows (key) VALUES ($1)";

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS e2e_body_starts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    pid integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    task_run_id text,
    input_digest text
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
CREATE TABLE IF NOT EXISTS e2e_gates (
    gate text PRIMARY KEY,
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyStart {
    pub body: String,
    pub key: String,
    pub operation_key: String,
    pub attempt: i32,
    pub task_run_id: Option<String>,
    pub input_digest: Option<String>,
    pub pid: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Effect {
    pub effect: String,
    pub key: String,
    pub operation_key: String,
    pub attempt: i32,
}

pub fn url() -> Result<String, LedgerError> {
    match std::env::var(DATABASE_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => Ok(url),
        _ => Err(LedgerError::UrlMissing),
    }
}

pub async fn connect(url: &str) -> Result<tokio_postgres::Client, LedgerError> {
    let (client, connection) =
        tokio_postgres::connect(url, NoTls)
            .await
            .map_err(|cause| LedgerError::Connect {
                cause: cause.to_string(),
            })?;
    let _driver = tokio::spawn(async move {
        let _ended = connection.await;
    });
    Ok(client)
}

fn statement_error(subject: &str, cause: impl std::fmt::Display) -> LedgerError {
    LedgerError::Statement {
        subject: subject.to_owned(),
        cause: cause.to_string(),
    }
}

pub async fn install(url: &str) -> Result<(), LedgerError> {
    let client = connect(url).await?;
    client
        .batch_execute(SCHEMA)
        .await
        .map_err(|cause| statement_error("create the ledger tables", cause))?;
    client
        .batch_execute(DB_ROWS_SCHEMA)
        .await
        .map_err(|cause| statement_error("create the db rows table", cause))?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct AttemptFacts {
    pub operation_key: String,
    pub attempt: i32,
    pub fencing_token: i64,
}

impl AttemptFacts {
    pub fn of_attempt(attempt: &perennial::Attempt) -> AttemptFacts {
        AttemptFacts {
            operation_key: attempt.operation_key().to_owned(),
            attempt: i32::try_from(attempt.number()).unwrap_or(i32::MAX),
            fencing_token: i64::try_from(attempt.fencing_token()).unwrap_or(i64::MAX),
        }
    }

    pub fn of_blocking_attempt(attempt: &perennial::blocking::Attempt) -> AttemptFacts {
        AttemptFacts {
            operation_key: attempt.operation_key().to_owned(),
            attempt: i32::try_from(attempt.number()).unwrap_or(i32::MAX),
            fencing_token: i64::try_from(attempt.fencing_token()).unwrap_or(i64::MAX),
        }
    }
}

pub const DB_STEP_FACTS: AttemptFacts = AttemptFacts {
    operation_key: String::new(),
    attempt: 0,
    fencing_token: 0,
};

pub async fn record_start(
    body: &str,
    key: &str,
    facts: &AttemptFacts,
    task_run_id: Option<&str>,
    input_digest: Option<&str>,
) -> Result<(), LedgerError> {
    let url = url()?;
    let client = connect(&url).await?;
    let pid = i32::try_from(std::process::id()).unwrap_or(i32::MAX);
    let operation_key = if body == "dbstep" {
        "dbstep"
    } else {
        &facts.operation_key
    };
    let _rows = client
        .execute(
            "INSERT INTO e2e_body_starts (body, key, operation_key, attempt, fencing_token, pid, task_run_id, input_digest) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            &[
                &body,
                &key,
                &operation_key,
                &facts.attempt,
                &facts.fencing_token,
                &pid,
                &task_run_id,
                &input_digest,
            ],
        )
        .await
        .map_err(|cause| statement_error("record a body start", cause))?;
    Ok(())
}

pub async fn record_counted_start(body: &str, key: &str) -> Result<i64, LedgerError> {
    let url = url()?;
    let client = connect(&url).await?;
    let pid = i32::try_from(std::process::id()).unwrap_or(i32::MAX);
    let _rows = client
        .execute(
            "INSERT INTO e2e_body_starts (body, key, operation_key, attempt, fencing_token, pid, task_run_id, input_digest) VALUES ($1,$2,'dbstep',0,0,$3,NULL,NULL)",
            &[&body, &key, &pid],
        )
        .await
        .map_err(|cause| statement_error("record a database step start", cause))?;
    let row = client
        .query_one(
            "SELECT count(*) FROM e2e_body_starts WHERE body = $1 AND key = $2",
            &[&body, &key],
        )
        .await
        .map_err(|cause| statement_error("count the starts", cause))?;
    Ok(row.get::<_, i64>(0))
}

pub async fn apply_effect(
    effect: &str,
    key: &str,
    facts: &AttemptFacts,
) -> Result<(), LedgerError> {
    let url = url()?;
    let client = connect(&url).await?;
    let first = client
        .query_opt(
            "INSERT INTO e2e_effects (effect, key, operation_key, attempt, fencing_token) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (effect, key) DO NOTHING RETURNING effect",
            &[&effect, &key, &facts.operation_key, &facts.attempt, &facts.fencing_token],
        )
        .await
        .map_err(|cause| statement_error("apply an effect", cause))?;
    if first.is_none() {
        let _rows = client
            .execute(
                "INSERT INTO e2e_effect_repeats (effect, key, operation_key, attempt, fencing_token) VALUES ($1,$2,$3,$4,$5)",
                &[&effect, &key, &facts.operation_key, &facts.attempt, &facts.fencing_token],
            )
            .await
            .map_err(|cause| statement_error("keep a repeated effect", cause))?;
    }
    Ok(())
}

fn on_own_thread<T, Work>(work: Work) -> Result<T, LedgerError>
where
    T: Send + 'static,
    Work: Future<Output = Result<T, LedgerError>> + Send + 'static,
{
    let handle = std::thread::Builder::new()
        .name("genrs-ledger".to_owned())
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
    facts: &AttemptFacts,
    task_run_id: Option<String>,
    input_digest: Option<String>,
) -> Result<(), LedgerError> {
    let body = body.to_owned();
    let key = key.to_owned();
    let facts = facts.clone();
    on_own_thread(async move {
        record_start(
            &body,
            &key,
            &facts,
            task_run_id.as_deref(),
            input_digest.as_deref(),
        )
        .await
    })
}

pub fn record_counted_start_blocking(body: &str, key: &str) -> Result<i64, LedgerError> {
    let body = body.to_owned();
    let key = key.to_owned();
    on_own_thread(async move { record_counted_start(&body, &key).await })
}

pub fn apply_effect_blocking(
    effect: &str,
    key: &str,
    facts: &AttemptFacts,
) -> Result<(), LedgerError> {
    let effect = effect.to_owned();
    let key = key.to_owned();
    let facts = facts.clone();
    on_own_thread(async move { apply_effect(&effect, &key, &facts).await })
}

pub async fn detailed_body_starts(url: &str) -> Result<Vec<BodyStart>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT body, key, operation_key, attempt, task_run_id, input_digest, pid FROM e2e_body_starts ORDER BY id",
            &[],
        )
        .await
        .map_err(|cause| statement_error("read the body starts", cause))?;
    Ok(rows
        .iter()
        .map(|row| BodyStart {
            body: row.get(0),
            key: row.get(1),
            operation_key: row.get(2),
            attempt: row.get(3),
            task_run_id: row.get(4),
            input_digest: row.get(5),
            pid: row.get(6),
        })
        .collect())
}

pub async fn effects(url: &str) -> Result<Vec<Effect>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT effect, key, operation_key, attempt FROM e2e_effects ORDER BY effect, key",
            &[],
        )
        .await
        .map_err(|cause| statement_error("read the effects", cause))?;
    Ok(rows
        .iter()
        .map(|row| Effect {
            effect: row.get(0),
            key: row.get(1),
            operation_key: row.get(2),
            attempt: row.get(3),
        })
        .collect())
}

pub async fn repeats(url: &str) -> Result<Vec<Effect>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            "SELECT effect, key, operation_key, attempt FROM e2e_effect_repeats ORDER BY id",
            &[],
        )
        .await
        .map_err(|cause| statement_error("read the repeats", cause))?;
    Ok(rows
        .iter()
        .map(|row| Effect {
            effect: row.get(0),
            key: row.get(1),
            operation_key: row.get(2),
            attempt: row.get(3),
        })
        .collect())
}

pub async fn db_rows(url: &str) -> Result<Vec<(String, i64)>, LedgerError> {
    let client = connect(url).await?;
    let rows = client
        .query(
            &format!("SELECT key, count(*) FROM {DB_ROWS_TABLE} GROUP BY key ORDER BY key"),
            &[],
        )
        .await
        .map_err(|cause| statement_error("read the db rows", cause))?;
    Ok(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
}

pub const GATE_BOUND: Duration = Duration::from_secs(300);
pub const GATE_POLL: Duration = Duration::from_millis(100);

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

pub async fn wait_gate(gate: &str, bound: Duration) -> Result<bool, LedgerError> {
    let url = url()?;
    let client = connect(&url).await?;
    let deadline = std::time::Instant::now() + bound;
    while std::time::Instant::now() < deadline {
        let row = client
            .query_opt("SELECT 1 FROM e2e_gates WHERE gate = $1", &[&gate])
            .await
            .map_err(|cause| statement_error("read a gate", cause))?;
        if row.is_some() {
            return Ok(true);
        }
        tokio::time::sleep(GATE_POLL).await;
    }
    Ok(false)
}

pub fn wait_gate_blocking(gate: &str, bound: Duration) -> Result<bool, LedgerError> {
    let gate = gate.to_owned();
    on_own_thread(async move { wait_gate(&gate, bound).await })
}
