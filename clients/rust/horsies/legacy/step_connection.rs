//! The connection of a database step body.
//!
//! A database step body runs inside the transaction of its step, which the core owns ([`DatabaseStepTx`]). The body
//! holds a [`StepConnection`]: its statements and its caller-transaction calls cross a channel to the service loop
//! ([`serve_step`]), which runs each one on the step's transaction. A send, a start or a signal of the body commits
//! or rolls back with the step.

use std::future::Future;
use std::pin::Pin;

use horsies_core::db::{ParameterType, RefusalCause, Row, StatementFailure, ToSql};
use horsies_core::host::{transaction_control_word, DatabaseStepTx};
use horsies_core::operations::wire::operation::WireCallerOperation;
use horsies_core::refusal::Refusal;
use tokio::sync::{mpsc, oneshot};

use crate::app::{CallerConnection, CallerStatementError};

/// The name that the statement log gives a statement of a step body.
const STEP_STATEMENT_LOG_NAME: &str = "rust_database_step_statement";

/// The SQLSTATE of a statement whose connection was lost or whose send did not happen (class 08, connection exception).
const CONNECTION_FAILURE_SQLSTATE: &str = "08006";

/// The SQLSTATE of a statement that the server cancelled at its time bound (`query_canceled`).
const QUERY_CANCELED_SQLSTATE: &str = "57014";

/// The SQLSTATE of a statement that waited too long for a lock (`lock_not_available`).
const LOCK_NOT_AVAILABLE_SQLSTATE: &str = "55P03";

/// A job for the service loop: one call on the step's transaction.
pub trait StepJob: Send {
    /// Runs the job on `tx`. A failure of the statement that is not a refusal by the server (a lost connection or a
    /// statement that was not sent) is kept in `unrefused_failure` if the slot is empty.
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a;
}

/// The sending side of the service loop of one database step.
#[derive(Clone)]
pub struct StepRequests {
    sender: mpsc::UnboundedSender<Box<dyn StepJob>>,
}

/// The receiving side of the service loop of one database step.
pub(crate) struct StepJobs {
    receiver: mpsc::UnboundedReceiver<Box<dyn StepJob>>,
}

/// The channel between the body of a database step and its service loop.
pub(crate) fn step_channel() -> (StepRequests, StepJobs) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (StepRequests { sender }, StepJobs { receiver })
}

impl StepRequests {
    fn send_job(&self, job: Box<dyn StepJob>) {
        if self.sender.send(job).is_err() {
            crate::link::defect(
                "database step connection".to_owned(),
                "the database step has ended: its connection is used after its body returned"
                    .to_owned(),
            );
        }
    }

    /// Runs the caller operation `O` on the step's transaction.
    pub(crate) async fn run_caller<O>(&self, request: O::Request) -> Result<O::Answer, Refusal>
    where
        O: WireCallerOperation + 'static,
        O::Request: 'static,
        O::Answer: Send + 'static,
    {
        let (reply, answer) = oneshot::channel();
        self.send_job(Box::new(CallerJob::<O> { request, reply }));
        self.await_reply(answer).await
    }

    async fn await_reply<R>(&self, answer: oneshot::Receiver<R>) -> R {
        match answer.await {
            Ok(reply) => reply,
            Err(_) => crate::link::defect(
                "database step connection".to_owned(),
                "the service loop of the database step dropped a request".to_owned(),
            ),
        }
    }

    async fn execute(&self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError> {
        let (reply, answer) = oneshot::channel();
        self.send_job(Box::new(ExecuteJob {
            sql: statement.to_owned(),
            params: params.iter().map(|text| (*text).to_owned()).collect(),
            reply,
        }));
        self.await_reply(answer).await
    }

    async fn query(
        &self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        let (reply, answer) = oneshot::channel();
        self.send_job(Box::new(QueryJob {
            sql: statement.to_owned(),
            params: params.iter().map(|text| (*text).to_owned()).collect(),
            reply,
        }));
        self.await_reply(answer).await
    }
}

struct CallerJob<O: WireCallerOperation> {
    request: O::Request,
    reply: oneshot::Sender<Result<O::Answer, Refusal>>,
}

impl<O> StepJob for CallerJob<O>
where
    O: WireCallerOperation + 'static,
    O::Request: 'static,
    O::Answer: Send + 'static,
{
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        _unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a,
    {
        Box::pin(async move {
            let CallerJob { request, reply } = *self;
            let result = crate::link::with_v9_defects(tx.run_caller::<O>(request)).await;
            // A dropped receiver means the body stopped waiting; the answer has no reader.
            let _ = reply.send(result);
        })
    }
}

struct ExecuteJob {
    sql: String,
    params: Vec<String>,
    reply: oneshot::Sender<Result<u64, CallerStatementError>>,
}

impl StepJob for ExecuteJob {
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a,
    {
        Box::pin(async move {
            let ExecuteJob { sql, params, reply } = *self;
            let answer = match refused_statement(&sql) {
                Some(refused) => Err(refused),
                None => {
                    let types = vec![ParameterType::Text; params.len()];
                    let values: Vec<&(dyn ToSql + Sync)> = params
                        .iter()
                        .map(|text| text as &(dyn ToSql + Sync))
                        .collect();
                    match tx
                        .execute_count_sql(STEP_STATEMENT_LOG_NAME, &sql, &types, &values)
                        .await
                    {
                        Ok(count) => Ok(count),
                        Err(failure) => Err(statement_error_of(failure, unrefused_failure)),
                    }
                }
            };
            // A dropped receiver means the body stopped waiting; the answer has no reader.
            let _ = reply.send(answer);
        })
    }
}

struct QueryJob {
    sql: String,
    params: Vec<String>,
    reply: oneshot::Sender<Result<Vec<Vec<Option<String>>>, CallerStatementError>>,
}

impl StepJob for QueryJob {
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a,
    {
        Box::pin(async move {
            let QueryJob { sql, params, reply } = *self;
            let answer = match refused_statement(&sql) {
                Some(refused) => Err(refused),
                None => {
                    let types = vec![ParameterType::Text; params.len()];
                    let values: Vec<&(dyn ToSql + Sync)> = params
                        .iter()
                        .map(|text| text as &(dyn ToSql + Sync))
                        .collect();
                    match tx
                        .query_sql(STEP_STATEMENT_LOG_NAME, &sql, &types, &values)
                        .await
                    {
                        Ok(rows) => cells_of(&rows),
                        Err(failure) => Err(statement_error_of(failure, unrefused_failure)),
                    }
                }
            };
            // A dropped receiver means the body stopped waiting; the answer has no reader.
            let _ = reply.send(answer);
        })
    }
}

/// The refusal of a statement that controls the transaction (`COMMIT`, `ROLLBACK`, `SAVEPOINT`, ...): the step's end
/// owns the transaction and its savepoint. `None` for any other statement. The refusal is no database error.
fn refused_statement(sql: &str) -> Option<CallerStatementError> {
    transaction_control_word(sql).map(|word| CallerStatementError {
        sqlstate: String::new(),
        message: format!(
            "a database step statement does not control the transaction: it starts with {word}"
        ),
    })
}

/// The statement error of a failed statement. A failure that decides how the core ends the attempt goes to
/// `unrefused_failure` if that slot is empty: a lost connection, a statement that was not sent, and a refusal at a
/// time bound (`query_canceled`, `lock_not_available`). Any other refusal is the body's own to handle.
fn statement_error_of(
    failure: StatementFailure,
    unrefused_failure: &mut Option<StatementFailure>,
) -> CallerStatementError {
    let message = failure.to_string();
    let (sqlstate, decides_attempt_end) = match &failure {
        StatementFailure::StatementRefused { cause, .. } => {
            let code = cause.server_error().code().code().to_owned();
            let at_time_bound = matches!(cause, RefusalCause::CancelledAfterBound { .. })
                || code == QUERY_CANCELED_SQLSTATE
                || code == LOCK_NOT_AVAILABLE_SQLSTATE;
            (code, at_time_bound)
        }
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => {
            (CONNECTION_FAILURE_SQLSTATE.to_owned(), true)
        }
    };
    if decides_attempt_end && unrefused_failure.is_none() {
        *unrefused_failure = Some(failure);
    }
    CallerStatementError { sqlstate, message }
}

/// The text of every cell of `rows`, in column order (`None` for SQL NULL). The column types of the caller
/// statements (bool, int2, int4, int8, text, bytea, uuid, timestamptz and their arrays) read as the text form that
/// the caller statements parse; any other column reads as `text` or is refused.
fn cells_of(rows: &[Row]) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
    rows.iter().map(cells_of_row).collect()
}

fn cells_of_row(row: &Row) -> Result<Vec<Option<String>>, CallerStatementError> {
    (0..row.len()).map(|index| cell_of(row, index)).collect()
}

fn cell_of(row: &Row, index: usize) -> Result<Option<String>, CallerStatementError> {
    use crate::calls_caller::{format_pg_array_text_elem, hex_encode};
    use chrono::{DateTime, Utc};
    use uuid::Uuid;

    let type_name = row.columns()[index].type_().name().to_owned();
    let unreadable = |cause: &dyn std::fmt::Display| {
        CallerStatementError {
        sqlstate: String::new(),
        message: format!(
            "column {index} of type {type_name} cannot be read as text by the database step connection: {cause}"
        ),
    }
    };
    let array = |items: Vec<String>| format!("{{{}}}", items.join(","));
    let text = match type_name.as_str() {
        "bool" => row
            .try_get::<_, Option<bool>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|value| if value { "true" } else { "false" }.to_owned()),
        "int2" => row
            .try_get::<_, Option<i16>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|value| value.to_string()),
        "int4" => row
            .try_get::<_, Option<i32>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|value| value.to_string()),
        "int8" => row
            .try_get::<_, Option<i64>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|value| value.to_string()),
        "bytea" => row
            .try_get::<_, Option<Vec<u8>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|bytes| format!("\\x{}", hex_encode(&bytes))),
        "uuid" => row
            .try_get::<_, Option<Uuid>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|id| id.hyphenated().to_string()),
        "timestamptz" => row
            .try_get::<_, Option<DateTime<Utc>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|instant| instant.to_rfc3339()),
        "_int2" => row
            .try_get::<_, Option<Vec<i16>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|items| array(items.iter().map(i16::to_string).collect())),
        "_int4" => row
            .try_get::<_, Option<Vec<i32>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|items| array(items.iter().map(i32::to_string).collect())),
        "_int8" => row
            .try_get::<_, Option<Vec<i64>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|items| array(items.iter().map(i64::to_string).collect())),
        "_text" | "_varchar" => row
            .try_get::<_, Option<Vec<String>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|items| {
                array(
                    items
                        .iter()
                        .map(|item| format_pg_array_text_elem(item))
                        .collect(),
                )
            }),
        "_bytea" => row
            .try_get::<_, Option<Vec<Vec<u8>>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|items| {
                array(
                    items
                        .iter()
                        .map(|bytes| {
                            format_pg_array_text_elem(&format!("\\x{}", hex_encode(bytes)))
                        })
                        .collect(),
                )
            }),
        "_uuid" => row
            .try_get::<_, Option<Vec<Uuid>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|items| array(items.iter().map(|id| id.hyphenated().to_string()).collect())),
        "_timestamptz" => row
            .try_get::<_, Option<Vec<DateTime<Utc>>>>(index)
            .map_err(|cause| unreadable(&cause))?
            .map(|items| {
                array(
                    items
                        .iter()
                        .map(|instant| format_pg_array_text_elem(&instant.to_rfc3339()))
                        .collect(),
                )
            }),
        _ => row
            .try_get::<_, Option<String>>(index)
            .map_err(|cause| unreadable(&cause))?,
    };
    Ok(text)
}

/// Runs `body` while it serves the calls that `body` makes through its [`StepConnection`] on `tx`.
///
/// Returns the output of `body` and the first failure of a statement that the server did not refuse (a lost
/// connection or a statement that was not sent), if any: the core ends the attempt by that failure's cause.
pub(crate) async fn serve_step<F: Future>(
    tx: &mut DatabaseStepTx<'_, '_>,
    mut jobs: StepJobs,
    body: F,
) -> (F::Output, Option<StatementFailure>) {
    let mut unrefused_failure: Option<StatementFailure> = None;
    let mut body = std::pin::pin!(body);
    let output = loop {
        tokio::select! {
            biased;
            output = &mut body => break output,
            job = jobs.receiver.recv() => match job {
                Some(job) => job.run(tx, &mut unrefused_failure).await,
                None => break body.await,
            },
        }
    };
    (output, unrefused_failure)
}

/// The connection of a database step body: its statements and its caller-transaction calls run on the transaction of
/// the step, which commits or rolls back with the step.
///
/// A statement takes its parameters as text. A statement that compares a parameter with a column of another type
/// casts the parameter (`$1::integer`). The core refuses a statement that controls the transaction (`COMMIT`,
/// `ROLLBACK`, `SAVEPOINT`, and the like): the end of the step owns the transaction.
pub struct StepConnection {
    requests: StepRequests,
}

impl std::fmt::Debug for StepConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StepConnection")
    }
}

impl StepConnection {
    pub(crate) fn of_requests(requests: StepRequests) -> StepConnection {
        StepConnection { requests }
    }

    pub(crate) fn requests(&self) -> &StepRequests {
        &self.requests
    }
}

impl CallerConnection for StepConnection {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        self.requests.execute(statement, params).await
    }

    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        self.requests.query(statement, params).await
    }
}
