//! A session lock: one dedicated connection that holds a session-level
//! advisory lock for as long as its session lives.
//!
//! - [`LockSession::open`] connects with a [`ConnectPlan`] and runs the lock
//!   statement ([`LockStatement`]): a statement that tries the lock with
//!   `pg_try_advisory_lock` (no wait) and answers one row, which the
//!   statement decodes into its own answer type (for example: this session
//!   holds the lock, another session holds it, or the lock was not tried).
//!   An answer arrives only after the statement's transaction committed.
//!   Nothing unlocks the lock: the server releases it when the session
//!   ends.
//! - [`LockSession::probe`] confirms that the session still lives
//!   (`SELECT 1`); [`LockSession::take`] runs the lock statement again;
//!   `LockSession::query_within` runs one more statement of the caller (a
//!   probe that reads, or a last write before the session ends).
//! - Each statement ends within [`SESSION_LOCK_STATEMENT_BOUND`], the
//!   listener's statement bound.
//! - [`LockSession::ended`] resolves when the connection ends.
//! - Dropping a [`LockSession`] closes its connection, so the server ends
//!   the session and releases the lock.

use std::time::Duration;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row};

use super::connect::{open_connection, ConnectPlan};
use super::failure::{sqlstate_transience, ConnectError, DriverErrorText, Transience};
use super::listener::{LISTENER_STATEMENT_BOUND, RECONNECT_BACKOFF_FIRST, RECONNECT_BACKOFF_LIMIT};

/// The bound of one statement of a lock session: the listener's statement
/// bound.
pub const SESSION_LOCK_STATEMENT_BOUND: Duration = LISTENER_STATEMENT_BOUND;

/// The first wait before a lock session is opened again after its
/// connection was lost: the listener's first reconnect wait.
pub const SESSION_LOCK_RECONNECT_FIRST: Duration = RECONNECT_BACKOFF_FIRST;

/// The longest wait between two openings of a lock session: the listener's
/// longest reconnect wait.
pub const SESSION_LOCK_RECONNECT_LIMIT: Duration = RECONNECT_BACKOFF_LIMIT;

/// The probe of a lock session.
const PROBE_SQL: &str = "SELECT 1";

/// The lock statement of a lock session: its text, its parameters, and the
/// decode of its one row into the answer of the caller's type.
pub trait LockStatement: Send + Sync + 'static {
    /// What one run of the statement answered.
    type Answer: Copy + Send + std::fmt::Debug;

    /// The text of the statement. It tries the lock with
    /// `pg_try_advisory_lock` (no wait) and answers one row.
    fn sql(&self) -> &'static str;

    /// The parameters of the statement, in order.
    fn parameters(&self) -> Vec<&(dyn ToSql + Sync)>;

    /// The answer of the statement's one row. Pure.
    ///
    /// Errors: the row breaks the statement's answer contract; the text
    /// names the cause.
    fn decode(&self, row: &Row) -> Result<Self::Answer, String>;
}

/// How the connection of a lock session ended.
#[derive(Debug, thiserror::Error)]
pub enum SessionEnd {
    /// The server or the network closed the connection.
    #[error("the connection closed")]
    Closed,
    /// The connection failed.
    #[error("the connection failed: {}", DriverErrorText(.0))]
    Failed(tokio_postgres::Error),
}

/// A statement of a lock session failed. A session whose statement failed
/// may still hold its lock; the caller drops it to release the lock.
#[derive(Debug, thiserror::Error)]
pub enum SessionLockFailure {
    /// The connection could not be opened. No lock is held.
    #[error("{0}")]
    Connect(ConnectError),
    /// The server refused the statement, or the connection failed during it.
    #[error("the {statement} statement failed: {}", DriverErrorText(.error))]
    Statement {
        statement: &'static str,
        error: tokio_postgres::Error,
    },
    /// The statement did not end within its bound.
    #[error("the {statement} statement did not end within {bound:?}")]
    TimedOut {
        statement: &'static str,
        bound: Duration,
    },
    /// The lock statement answered no row of its answer contract.
    #[error("the lock statement answered outside its contract: {0}")]
    Answer(String),
}

impl SessionLockFailure {
    /// Whether a later attempt may succeed. A server refusal follows its
    /// SQLSTATE class; a failed connection or a statement past its bound may
    /// clear; an answer outside the statement's contract does not.
    pub fn transience(&self) -> Transience {
        match self {
            Self::Connect(error) => error.transience(),
            Self::Statement { error, .. } => match error.as_db_error() {
                Some(server_error) => sqlstate_transience(server_error.code()),
                None => Transience::Transient,
            },
            Self::TimedOut { .. } => Transience::Transient,
            Self::Answer(_) => Transience::Permanent,
        }
    }
}

/// Whether the end of the connection was reported.
enum EndWatch {
    Waiting(oneshot::Receiver<SessionEnd>),
    Reported,
}

/// One dedicated connection that holds, or waits for, one session advisory
/// lock, taken by the lock statement `S`.
pub struct LockSession<S: LockStatement> {
    client: Client,
    driver: JoinHandle<()>,
    ended: EndWatch,
    statement: S,
}

impl<S: LockStatement> LockSession<S> {
    /// Opens one connection with `plan` and runs `statement`.
    ///
    /// The driver of the connection runs as a task of the current runtime.
    ///
    /// Errors: [`SessionLockFailure`]. The connection of a failed lock
    /// statement is closed; it may have taken the lock before it failed, and
    /// the server releases it when the session ends.
    pub async fn open(
        plan: &ConnectPlan,
        statement: S,
    ) -> Result<(LockSession<S>, S::Answer), SessionLockFailure> {
        let (client, connection) = open_connection(plan)
            .await
            .map_err(SessionLockFailure::Connect)?;
        let (ended_sender, ended) = oneshot::channel();
        let driver = tokio::spawn(async move {
            let end = match connection.await {
                Ok(()) => SessionEnd::Closed,
                Err(error) => SessionEnd::Failed(error),
            };
            // The receiver is gone when the session was dropped.
            let _delivered = ended_sender.send(end);
        });
        let session = LockSession {
            client,
            driver,
            ended: EndWatch::Waiting(ended),
            statement,
        };
        let take = session.take().await?;
        Ok((session, take))
    }

    /// Runs the lock statement again.
    ///
    /// Errors: [`SessionLockFailure::Statement`],
    /// [`SessionLockFailure::TimedOut`], [`SessionLockFailure::Answer`].
    pub async fn take(&self) -> Result<S::Answer, SessionLockFailure> {
        let statement = "lock";
        let parameters = self.statement.parameters();
        let answer = tokio::time::timeout(
            SESSION_LOCK_STATEMENT_BOUND,
            self.client.query_one(self.statement.sql(), &parameters),
        )
        .await;
        let row = match answer {
            Err(_elapsed) => {
                return Err(SessionLockFailure::TimedOut {
                    statement,
                    bound: SESSION_LOCK_STATEMENT_BOUND,
                })
            }
            Ok(Err(error)) => return Err(SessionLockFailure::Statement { statement, error }),
            Ok(Ok(row)) => row,
        };
        self.statement
            .decode(&row)
            .map_err(SessionLockFailure::Answer)
    }

    /// Confirms that the session lives: one `SELECT 1`.
    ///
    /// Errors: [`SessionLockFailure::Statement`],
    /// [`SessionLockFailure::TimedOut`].
    pub async fn probe(&self) -> Result<(), SessionLockFailure> {
        let statement = "probe";
        match tokio::time::timeout(
            SESSION_LOCK_STATEMENT_BOUND,
            self.client.batch_execute(PROBE_SQL),
        )
        .await
        {
            Err(_elapsed) => Err(SessionLockFailure::TimedOut {
                statement,
                bound: SESSION_LOCK_STATEMENT_BOUND,
            }),
            Ok(Err(error)) => Err(SessionLockFailure::Statement { statement, error }),
            Ok(Ok(())) => Ok(()),
        }
    }

    /// Runs one more statement on the session, `sql` with `parameters`,
    /// within `bound`, and returns its rows. `statement` names it in a
    /// failure. The lock statement of the session does not change.
    ///
    /// Errors: [`SessionLockFailure::Statement`],
    /// [`SessionLockFailure::TimedOut`].
    pub(crate) async fn query_within(
        &self,
        statement: &'static str,
        sql: &'static str,
        parameters: &[&(dyn ToSql + Sync)],
        bound: Duration,
    ) -> Result<Vec<Row>, SessionLockFailure> {
        match tokio::time::timeout(bound, self.client.query(sql, parameters)).await {
            Err(_elapsed) => Err(SessionLockFailure::TimedOut { statement, bound }),
            Ok(Err(error)) => Err(SessionLockFailure::Statement { statement, error }),
            Ok(Ok(rows)) => Ok(rows),
        }
    }

    /// Resolves once, when the connection ends. A call after that never
    /// resolves: the connection does not end twice, and every later
    /// statement of the session fails.
    pub async fn ended(&mut self) -> SessionEnd {
        let receiver = match &mut self.ended {
            EndWatch::Waiting(receiver) => receiver,
            EndWatch::Reported => return std::future::pending().await,
        };
        let end = match receiver.await {
            Ok(end) => end,
            // The driver task ended without a report: it was aborted or it
            // panicked. Either way the connection is gone.
            Err(_dropped) => SessionEnd::Closed,
        };
        self.ended = EndWatch::Reported;
        end
    }
}

impl<S: LockStatement> Drop for LockSession<S> {
    fn drop(&mut self) {
        // Ending the driver closes the socket; the server ends the session
        // and releases its lock.
        self.driver.abort();
    }
}
