//! A worker's relay of the outboxes of the app's separate app databases.
//!
//! - Each separate app database that the app declares has one relay pool of
//!   `APP_OUTBOX_RELAY_CONNECTIONS` (1) connection on each worker
//!   ([`AppOutboxPools`]); an entry on the horsies database has none. The
//!   worker owns the pools and closes them when it shuts down.
//! - Each reaper pass of a worker relays every separate app database in name
//!   order, one bounded pass each (`RELAY_BATCH` rows), after the held
//!   commands of the horsies database. The failure of one database's pass is
//!   that database's outcome: it stops neither the other databases nor the
//!   reaper pass.
//! - Every failure is logged with its subject (the database, the command id
//!   and the step) and its cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;

use super::{relay_app_outbox, RelayError, RelayFailure, RelayPassReport};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::{app_outbox_relay_pool, PoolSettingsError};
use crate::core::config::app_databases::{AppDatabaseName, AppDatabases};
use crate::core::value_codec::ValueCodec;
use crate::core::PostgresConfig;
use crate::db::{ConnectionEnvironment, CorePool, LoopWork};

/// The relay pools of a worker: one for each separate app database that the
/// app declares, in name order. At most `MAX_APP_DATABASES` (the declared
/// set's bound).
pub struct AppOutboxPools {
    pools: Vec<AppOutboxPool>,
}

/// The relay pool of one separate app database.
struct AppOutboxPool {
    database: AppDatabaseName,
    pool: CorePool,
}

/// The relay pool settings of a separate app database were refused before
/// any connection opened. The same settings are refused again.
#[derive(Debug, thiserror::Error)]
#[error("the relay pool of app database {database} is refused: {cause}")]
pub struct AppOutboxPoolRefused {
    pub database: AppDatabaseName,
    pub cause: PoolSettingsError,
}

impl AppOutboxPools {
    /// No separate app database: the relay reads no outbox.
    pub fn none() -> Self {
        Self { pools: Vec::new() }
    }

    /// One relay pool for each separate app database of `app_databases`, in
    /// name order ([`app_outbox_relay_pool`] with the worker's `config`,
    /// `loops` and `environment`). Connects to nothing.
    ///
    /// Errors: [`AppOutboxPoolRefused`] for the first entry whose pool
    /// settings are refused; no pool is kept.
    pub(crate) fn open(
        app_databases: &AppDatabases,
        config: &PostgresConfig,
        loops: LoopWork,
        environment: &ConnectionEnvironment,
    ) -> Result<Self, AppOutboxPoolRefused> {
        let mut pools = Vec::new();
        for (database, url) in app_databases.separate_entries() {
            let pool = app_outbox_relay_pool(url, config, loops, environment).map_err(|cause| {
                AppOutboxPoolRefused {
                    database: database.clone(),
                    cause,
                }
            })?;
            pools.push(AppOutboxPool {
                database: database.clone(),
                pool,
            });
        }
        Ok(Self { pools })
    }

    /// The names of the databases that have a relay pool, in name order.
    pub fn databases(&self) -> impl Iterator<Item = &AppDatabaseName> {
        self.pools.iter().map(|entry| &entry.database)
    }

    /// Closes every pool: each later checkout fails with `PoolClosed`.
    /// Checked-out connections end when their guards drop.
    pub fn close(&self) {
        for entry in &self.pools {
            entry.pool.close();
        }
    }
}

/// The relay pass of one separate app database.
#[derive(Debug)]
pub struct AppDatabaseRelayReport {
    pub database: AppDatabaseName,
    pub outcome: AppDatabaseRelayOutcome,
}

/// How the relay pass of one separate app database ended.
#[derive(Debug)]
pub enum AppDatabaseRelayOutcome {
    /// The pass read its batch and relayed its rows: the counts, and the
    /// commands that failed (each stays in the outbox).
    Relayed(RelayPassReport),
    /// The read of the outbox batch failed (the database is unreachable, the
    /// outbox table is missing, the pool is closed): every row stays in the
    /// outbox for the next pass.
    BatchReadFailed(RelayError),
}

/// One bounded relay pass over each separate app database of `pools`, in
/// name order, each with up to `batch_limit` rows (at most `RELAY_BATCH`).
/// `codec`: the app's value codec, for the values of held signals. Logs each
/// failure.
///
/// Never fails as a whole: each database's failure is its own outcome.
pub(crate) async fn relay_app_databases(
    horsies_pool: &CorePool,
    pools: &AppOutboxPools,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    batch_limit: usize,
) -> Vec<AppDatabaseRelayReport> {
    let mut reports = Vec::with_capacity(pools.pools.len());
    for entry in &pools.pools {
        let relayed =
            relay_app_outbox(horsies_pool, &entry.pool, log, None, codec, batch_limit).await;
        let source = RelaySource::AppDatabase(&entry.database);
        let outcome = match relayed {
            Ok(report) => {
                log_relay_failures(source, &report);
                AppDatabaseRelayOutcome::Relayed(report)
            }
            Err(error) => {
                log_batch_read_failure(source, &error);
                AppDatabaseRelayOutcome::BatchReadFailed(error)
            }
        };
        reports.push(AppDatabaseRelayReport {
            database: entry.database.clone(),
            outcome,
        });
    }
    reports
}

/// Where a relay pass reads its commands.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RelaySource<'a> {
    /// The held commands of the horsies database.
    HorsiesDatabase,
    /// The outbox of a separate app database.
    AppDatabase(&'a AppDatabaseName),
}

impl fmt::Display for RelaySource<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HorsiesDatabase => formatter.write_str("the horsies database"),
            Self::AppDatabase(database) => write!(formatter, "app database {database}"),
        }
    }
}

/// Logs the failures of one relay pass over `source`: an error line for
/// each command that failed with an error that retrying does not clear, and
/// a warning for the retryable failure that stopped the pass.
pub(crate) fn log_relay_failures(source: RelaySource<'_>, report: &RelayPassReport) {
    for failure in &report.failed {
        log_failed_command(source, failure);
    }
    if let Some(failure) = &report.stopped_by_retryable_failure {
        let RelayFailure {
            command_id,
            step,
            cause,
        } = failure;
        let left = step.what_is_left();
        tracing::warn!(
            %command_id,
            %source,
            error = %cause,
            "the relay of caller command {command_id} from {source} stopped at its {step} on a \
             retryable failure: {cause}; {left}; the pass ends here"
        );
    }
}

fn log_failed_command(source: RelaySource<'_>, failure: &RelayFailure) {
    let RelayFailure {
        command_id,
        step,
        cause,
    } = failure;
    let left = step.what_is_left();
    tracing::error!(
        %command_id,
        %source,
        error = %cause,
        "the relay of caller command {command_id} from {source} failed at its {step}: {cause}; \
         {left}; the pass goes on with the next command"
    );
}

fn log_batch_read_failure(source: RelaySource<'_>, error: &RelayError) {
    match error.is_retryable() {
        true => tracing::warn!(
            %source,
            error = %error,
            "the relay could not read the outbox of {source}: {error}; its rows stay in the \
             outbox for the next pass"
        ),
        false => tracing::error!(
            %source,
            error = %error,
            "the relay could not read the outbox of {source}: {error}; its rows stay in the \
             outbox for the next pass"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::config::app_databases::AppDatabaseLocation;

    #[test]
    fn a_relay_pool_opens_for_each_separate_app_database_and_none_for_the_horsies_database() {
        let declared = AppDatabases::new([
            ("main", AppDatabaseLocation::SameAsHorsiesDatabase),
            (
                "orders",
                AppDatabaseLocation::separate("postgresql://app@127.0.0.1:1/orders"),
            ),
            (
                "billing",
                AppDatabaseLocation::separate("postgresql://app@127.0.0.1:1/billing"),
            ),
        ])
        .expect("app databases");
        let pools = AppOutboxPools::open(
            &declared,
            &PostgresConfig::from_database_url("postgresql://horsies@127.0.0.1:1/horsies"),
            LoopWork::NoLoops,
            &ConnectionEnvironment::isolated(),
        )
        .expect("relay pools");
        let names: Vec<&str> = pools.databases().map(AppDatabaseName::as_str).collect();
        assert_eq!(names, ["billing", "orders"]);
        assert_eq!(AppOutboxPools::none().databases().count(), 0);
    }

    #[test]
    fn a_refused_url_names_its_app_database() {
        let declared = AppDatabases::new([(
            "orders",
            AppDatabaseLocation::separate("mysql://app@127.0.0.1:1/orders"),
        )])
        .expect("app databases");
        let refused = AppOutboxPools::open(
            &declared,
            &PostgresConfig::from_database_url("postgresql://horsies@127.0.0.1:1/horsies"),
            LoopWork::NoLoops,
            &ConnectionEnvironment::isolated(),
        );
        assert!(
            matches!(
                &refused,
                Err(AppOutboxPoolRefused {
                    database,
                    cause: PoolSettingsError::Url {
                        role: crate::db::PoolRole::AppOutboxRelay,
                        ..
                    },
                }) if database.as_str() == "orders"
            ),
            "{:?}",
            refused.err()
        );
    }
}
