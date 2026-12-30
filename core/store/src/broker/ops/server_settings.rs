//! The settings of the server of the Perennial database that a worker depends on,
//! and what an idle transaction timeout means for a worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, column, one_row, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{CorePool, CoreSettings, SessionSetup, TypedStatement};
use perennial_core_model::check_words::inputs::WakeUpTimeLimit;

/// The isolation level, the bound of an idle transaction and the limit of a statement are `reset_val`, the value of a
/// new session: the pool sets another current value on the sessions that it keeps.
static SERVER_SETTINGS: TypedStatement = TypedStatement::new(
    "check_live_server_settings",
    "SELECT (SELECT setting FROM pg_settings WHERE name = 'synchronous_standby_names') \
                AS standby_names, \
            (SELECT reset_val::bigint FROM pg_settings \
              WHERE name = 'idle_in_transaction_session_timeout') AS idle_timeout_ms, \
            (SELECT reset_val::bigint FROM pg_settings WHERE name = 'statement_timeout') \
                AS statement_timeout_ms, \
            (SELECT setting FROM pg_settings WHERE name = 'synchronous_commit') \
                AS synchronous_commit, \
            (SELECT reset_val FROM pg_settings WHERE name = 'default_transaction_isolation') \
                AS default_isolation",
    &[],
);

/// The `synchronous_commit` setting of the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SynchronousCommit {
    Off,
    Local,
    RemoteWrite,
    On,
    RemoteApply,
}

/// The isolation level of a new transaction that names none:
/// `default_transaction_isolation` for a new session of this role in this database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultIsolation {
    ReadCommitted,
    Other(IsolationNotReadCommitted),
}

/// An isolation level that is not READ COMMITTED.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationNotReadCommitted {
    ReadUncommitted,
    RepeatableRead,
    Serializable,
}

impl IsolationNotReadCommitted {
    /// The level in the words of the server setting.
    pub const fn setting_text(self) -> &'static str {
        match self {
            IsolationNotReadCommitted::ReadUncommitted => "read uncommitted",
            IsolationNotReadCommitted::RepeatableRead => "repeatable read",
            IsolationNotReadCommitted::Serializable => "serializable",
        }
    }
}

/// The settings of the server that the live check judges, as the server
/// reports them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerSettings {
    /// `synchronous_standby_names`; empty or blank: no synchronous standby.
    pub standby_names: String,
    /// `synchronous_commit`.
    pub synchronous_commit: SynchronousCommit,
    /// `default_transaction_isolation` of a new session.
    pub default_isolation: DefaultIsolation,
    /// `idle_in_transaction_session_timeout`; zero: off.
    pub idle_timeout: Duration,
    pub statement_limit: StatementLimit,
    /// The planner settings and the search path of the session that the check used.
    pub core_settings: CoreSettings,
}

/// What ends a statement that runs alone, when its caller waits no more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementLimit {
    /// The core sets a limit when it opens a connection.
    SetForEachSession,
    /// The sessions belong to a transaction pooler, and `statement_timeout` of the
    /// server ends the statement.
    OfTheServer(Duration),
    /// The sessions belong to a transaction pooler, and `statement_timeout` of the
    /// server is off.
    Off,
}

impl StatementLimit {
    /// The limit on a connection with `setup`, where the server has `of_the_server`
    /// (zero: off). Pure.
    pub fn of(setup: &SessionSetup, of_the_server: Duration) -> Self {
        match setup {
            SessionSetup::Ran(_) => Self::SetForEachSession,
            SessionSetup::SharedSession(_) if of_the_server.is_zero() => Self::Off,
            SessionSetup::SharedSession(_) => Self::OfTheServer(of_the_server),
        }
    }
}

/// The `synchronous_commit` of the text that the server reports.
///
/// Errors: the text is no value of the setting.
fn parse_synchronous_commit(text: &str) -> Result<SynchronousCommit, ContractBreach> {
    match text {
        "off" => Ok(SynchronousCommit::Off),
        "local" => Ok(SynchronousCommit::Local),
        "remote_write" => Ok(SynchronousCommit::RemoteWrite),
        "on" => Ok(SynchronousCommit::On),
        "remote_apply" => Ok(SynchronousCommit::RemoteApply),
        other => Err(ContractBreach::does_not_decode(
            "the server setting synchronous_commit",
            format!("{other:?} is no value of it"),
        )),
    }
}

/// The level of the text that the server reports for `default_transaction_isolation`.
///
/// Errors: the text is no value of the setting.
fn parse_default_isolation(text: &str) -> Result<DefaultIsolation, ContractBreach> {
    match text {
        "read committed" => Ok(DefaultIsolation::ReadCommitted),
        "read uncommitted" => Ok(DefaultIsolation::Other(
            IsolationNotReadCommitted::ReadUncommitted,
        )),
        "repeatable read" => Ok(DefaultIsolation::Other(
            IsolationNotReadCommitted::RepeatableRead,
        )),
        "serializable" => Ok(DefaultIsolation::Other(
            IsolationNotReadCommitted::Serializable,
        )),
        other => Err(ContractBreach::does_not_decode(
            "the server setting default_transaction_isolation",
            format!("{other:?} is no value of it"),
        )),
    }
}

/// Reads the settings of the server of the Perennial database.
///
/// Errors: [`BrokerError`] for a failed read or a row outside the statement.
pub async fn read_server_settings(
    pool: &CorePool,
    log: StatementLog,
) -> Result<ServerSettings, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SERVER_SETTINGS, deadline).await?;
    let rows = read_on(&mut conn, log, &SERVER_SETTINGS.bind().finish(), deadline).await?;
    let row = one_row(rows, &SERVER_SETTINGS)?;
    let idle_ms: i64 = column(&row, &SERVER_SETTINGS, "idle_timeout_ms")?;
    let statement_ms: i64 = column(&row, &SERVER_SETTINGS, "statement_timeout_ms")?;
    Ok(ServerSettings {
        standby_names: column(&row, &SERVER_SETTINGS, "standby_names")?,
        synchronous_commit: parse_synchronous_commit(&column::<String>(
            &row,
            &SERVER_SETTINGS,
            "synchronous_commit",
        )?)?,
        default_isolation: parse_default_isolation(&column::<String>(
            &row,
            &SERVER_SETTINGS,
            "default_isolation",
        )?)?,
        idle_timeout: Duration::from_millis(idle_ms.unsigned_abs()),
        statement_limit: StatementLimit::of(
            conn.session_setup(),
            Duration::from_millis(statement_ms.unsigned_abs()),
        ),
        core_settings: conn.session_setup().core_settings(),
    })
}

/// Why `idle_in_transaction_session_timeout` does not protect a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleTimeoutFinding {
    /// The server does not end idle transactions.
    Off,
    /// The server ends idle transactions only at the wake-up time limit or later.
    NotBelowWakeUpTimeLimit {
        idle_timeout: Duration,
        wake_up_time_limit: Duration,
    },
}

impl IdleTimeoutFinding {
    /// The finding of a timeout that is off (zero) or not below the wake-up time
    /// limit; none for a value that a worker can run with. Pure.
    pub fn of(idle_timeout: Duration, wake_up_time_limit: WakeUpTimeLimit) -> Option<Self> {
        match (idle_timeout.is_zero(), wake_up_time_limit) {
            (true, _) => Some(Self::Off),
            (false, WakeUpTimeLimit::OfWorker(limit)) if idle_timeout >= limit => {
                Some(Self::NotBelowWakeUpTimeLimit {
                    idle_timeout,
                    wake_up_time_limit: limit,
                })
            }
            (false, WakeUpTimeLimit::OfWorker(_) | WakeUpTimeLimit::NoWorker) => None,
        }
    }
}
