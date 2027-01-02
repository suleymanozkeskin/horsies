//! The checks of the live check that read the settings of the server of the
//! Perennial database: synchronous replication, the default isolation level, the
//! idle transaction timeout, the planner settings behind a transaction pooler and the
//! compression of the stored values.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{LiveFinding, SynchronousReplicationGap};
use perennial_core_db::db::{CorePool, CoreSettings};
use perennial_core_model::check_words::inputs::WakeUpTimeLimit;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::ops::server_settings::{read_server_settings, ServerSettings};
use perennial_core_store::broker::ops::server_settings::{DefaultIsolation, SynchronousCommit};
use perennial_core_store::broker::ops::server_settings::{IdleTimeoutFinding, StatementLimit};
use perennial_core_store::broker::ops::value_compression::{
    read_value_compression, ValueCompression,
};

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

/// The finding of a default isolation level that is not READ COMMITTED. Pure.
fn isolation_finding(default_isolation: DefaultIsolation) -> Option<LiveFinding> {
    match default_isolation {
        DefaultIsolation::ReadCommitted => None,
        DefaultIsolation::Other(level) => {
            Some(LiveFinding::ServerDefaultIsolationNotReadCommitted { level })
        }
    }
}

/// The finding of value columns that use pglz. Pure.
pub(super) fn compression_finding(compression: ValueCompression) -> Option<LiveFinding> {
    match compression {
        ValueCompression::Lz4 => None,
        ValueCompression::Pglz(cause) => Some(LiveFinding::ValueCompressionWithoutLz4 { cause }),
    }
}

/// The finding of a server that ends no statement whose caller waits no more. Pure.
fn statement_limit_finding(limit: StatementLimit) -> Option<LiveFinding> {
    match limit {
        StatementLimit::Off => Some(LiveFinding::StatementTimeoutOff),
        StatementLimit::SetForEachSession | StatementLimit::OfTheServer(_) => None,
    }
}

/// The finding of a pooled session without the planner settings of the core. Pure.
fn planner_settings_finding(settings: &CoreSettings) -> Option<LiveFinding> {
    match settings.lacking_for_the_planner() {
        [] => None,
        lacking => Some(LiveFinding::PooledSessionLacksPlannerSettings {
            lacking: lacking.to_vec(),
        }),
    }
}

impl From<IdleTimeoutFinding> for LiveFinding {
    fn from(finding: IdleTimeoutFinding) -> Self {
        match finding {
            IdleTimeoutFinding::Off => Self::IdleTransactionTimeoutOff,
            IdleTimeoutFinding::NotBelowWakeUpTimeLimit {
                idle_timeout,
                wake_up_time_limit,
            } => Self::IdleTransactionTimeoutNotBelowWakeUpTimeLimit {
                idle_timeout,
                wake_up_time_limit,
            },
        }
    }
}

/// The findings that `settings` give, in the order: synchronous replication,
/// default isolation level, idle timeout off, idle timeout not below the wake-up time limit,
/// statement timeout off, planner settings of a pooled session. Pure.
pub(super) fn findings_of_settings(
    settings: &ServerSettings,
    wake_up_time_limit: WakeUpTimeLimit,
) -> Vec<LiveFinding> {
    let mut findings = Vec::new();
    findings.extend(
        replication_gap(settings).map(|cause| LiveFinding::SynchronousReplicationOff { cause }),
    );
    findings.extend(isolation_finding(settings.default_isolation));
    findings.extend(
        IdleTimeoutFinding::of(settings.idle_timeout, wake_up_time_limit).map(LiveFinding::from),
    );
    findings.extend(statement_limit_finding(settings.statement_limit));
    findings.extend(planner_settings_finding(&settings.core_settings));
    findings
}

/// The findings of the server settings.
pub(super) async fn setting_findings(
    pool: &CorePool,
    log: StatementLog,
    wake_up_time_limit: WakeUpTimeLimit,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let settings = read_server_settings(pool, log).await?;
    let mut findings = findings_of_settings(&settings, wake_up_time_limit);
    findings.extend(compression_finding(
        read_value_compression(pool, log).await?,
    ));
    Ok(findings)
}
