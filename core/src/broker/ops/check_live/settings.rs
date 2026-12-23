//! The checks of the live check that read the settings of the server of the
//! horsies database: synchronous replication, the idle transaction timeout and
//! the autovacuum naptime.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::{
    live_problems_of, LiveFinding, LiveSites, SynchronousCommit, SynchronousReplicationGap,
    WakeUpTimeLimit,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, column, one_row, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::check::CheckProblem;
use crate::db::{CorePool, TypedStatement};

/// The longest autovacuum naptime that the live check accepts.
pub const AUTOVACUUM_NAPTIME_LIMIT: Duration = Duration::from_secs(1);

static SERVER_SETTINGS: TypedStatement = TypedStatement::new(
    "check_live_server_settings",
    "SELECT (SELECT setting FROM pg_settings WHERE name = 'synchronous_standby_names') \
                AS standby_names, \
            (SELECT setting::bigint FROM pg_settings \
              WHERE name = 'idle_in_transaction_session_timeout') AS idle_timeout_ms, \
            (SELECT setting::bigint FROM pg_settings WHERE name = 'autovacuum_naptime') \
                AS naptime_seconds, \
            (SELECT setting FROM pg_settings WHERE name = 'synchronous_commit') \
                AS synchronous_commit",
    &[],
);

/// The settings of the server that the live check judges, as the server
/// reports them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ServerSettings {
    /// `synchronous_standby_names`; empty or blank: no synchronous standby.
    pub standby_names: String,
    /// `synchronous_commit`.
    pub synchronous_commit: SynchronousCommit,
    /// `idle_in_transaction_session_timeout`; zero: off.
    pub idle_timeout: Duration,
    /// `autovacuum_naptime`.
    pub naptime: Duration,
}

/// Why a commit does not wait for a synchronous standby, or none when it
/// does. Pure.
fn replication_gap(settings: &ServerSettings) -> Option<SynchronousReplicationGap> {
    match (
        settings.standby_names.trim().is_empty(),
        settings.synchronous_commit,
    ) {
        (true, _) => Some(SynchronousReplicationGap::NoStandbyNames),
        (false, commit @ (SynchronousCommit::Off | SynchronousCommit::Local)) => {
            Some(SynchronousReplicationGap::CommitDoesNotWait { commit })
        }
        (
            false,
            SynchronousCommit::RemoteWrite | SynchronousCommit::On | SynchronousCommit::RemoteApply,
        ) => None,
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

/// The finding of an `idle_in_transaction_session_timeout` that is off (zero)
/// or not below the wake-up time limit; none for a value that a worker can run
/// with. Pure.
fn idle_timeout_finding(
    idle_timeout: Duration,
    wake_up_time_limit: WakeUpTimeLimit,
) -> Option<LiveFinding> {
    match (idle_timeout.is_zero(), wake_up_time_limit) {
        (true, _) => Some(LiveFinding::IdleTransactionTimeoutOff),
        (false, WakeUpTimeLimit::OfWorker(limit)) if idle_timeout >= limit => {
            Some(LiveFinding::IdleTransactionTimeoutNotBelowWakeUpTimeLimit {
                idle_timeout,
                wake_up_time_limit: limit,
            })
        }
        (false, WakeUpTimeLimit::OfWorker(_) | WakeUpTimeLimit::NoWorker) => None,
    }
}

/// The problem of `idle_in_transaction_session_timeout` that the live check
/// gives for the server of `pool`, for the start of a worker. Reads only.
///
/// Errors: [`BrokerError`] for a failed read or a row outside the statement.
pub(crate) async fn idle_timeout_problem(
    pool: &CorePool,
    log: StatementLog,
    wake_up_time_limit: WakeUpTimeLimit,
) -> Result<Option<CheckProblem>, BrokerError> {
    let settings = read_server_settings(pool, log).await?;
    Ok(
        idle_timeout_finding(settings.idle_timeout, wake_up_time_limit)
            .map(|finding| live_problems_of(&finding, &LiveSites::empty())),
    )
}

/// The findings that `settings` give, in the order: synchronous replication,
/// idle timeout off, idle timeout not below the wake-up time limit, naptime.
/// Pure.
pub(super) fn findings_of_settings(
    settings: &ServerSettings,
    wake_up_time_limit: WakeUpTimeLimit,
) -> Vec<LiveFinding> {
    let mut findings = Vec::new();
    findings.extend(
        replication_gap(settings).map(|cause| LiveFinding::SynchronousReplicationOff { cause }),
    );
    findings.extend(idle_timeout_finding(
        settings.idle_timeout,
        wake_up_time_limit,
    ));
    if settings.naptime > AUTOVACUUM_NAPTIME_LIMIT {
        findings.push(LiveFinding::AutovacuumNaptimeAboveOneSecond {
            naptime: settings.naptime,
        });
    }
    findings
}

/// Reads the settings of the server of the horsies database.
///
/// Errors: [`BrokerError`] for a failed read or a row outside the statement.
pub(super) async fn read_server_settings(
    pool: &CorePool,
    log: StatementLog,
) -> Result<ServerSettings, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SERVER_SETTINGS, deadline).await?;
    let rows = query_on(&mut conn, log, &SERVER_SETTINGS.bind().finish(), deadline).await?;
    let row = one_row(rows, &SERVER_SETTINGS)?;
    let idle_ms: i64 = column(&row, &SERVER_SETTINGS, "idle_timeout_ms")?;
    let naptime_s: i64 = column(&row, &SERVER_SETTINGS, "naptime_seconds")?;
    Ok(ServerSettings {
        standby_names: column(&row, &SERVER_SETTINGS, "standby_names")?,
        synchronous_commit: parse_synchronous_commit(&column::<String>(
            &row,
            &SERVER_SETTINGS,
            "synchronous_commit",
        )?)?,
        idle_timeout: Duration::from_millis(idle_ms.unsigned_abs()),
        naptime: Duration::from_secs(naptime_s.unsigned_abs()),
    })
}

/// The findings of the server settings.
pub(super) async fn setting_findings(
    pool: &CorePool,
    log: StatementLog,
    wake_up_time_limit: WakeUpTimeLimit,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let settings = read_server_settings(pool, log).await?;
    Ok(findings_of_settings(&settings, wake_up_time_limit))
}
