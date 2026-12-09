//! The connections that one worker opens to each separate app database for
//! its relay, and whether they fit that database's server.
//!
//! One worker opens, to each separate app database:
//! - its relay pool: [`APP_OUTBOX_RELAY_CONNECTIONS`] (1) connection;
//! - when the relay listens ([`RelayWake::ListenOnDatabaseUrl`],
//!   [`RelayWake::ListenOnSessionUrl`]), one LISTEN connection
//!   ([`RELAY_LISTEN_CONNECTIONS`]); a polling relay opens none.
//!
//! The count of each app database is compared with the usable slots of the
//! server of that database (read through its relay pool), as the worker's
//! own count is compared with the server of the horsies database. Two app
//! databases whose relays listen on one URL share one process listener, so
//! the count is an upper bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{read_connection_limit_on, ConnectionLimitUnreadable, ServerConnectionLimit};
use crate::broker::core_rows::StatementLog;
use crate::core::config::app_databases::{AppDatabaseName, AppDatabases, RelayWake};
use crate::core::defaults::APP_OUTBOX_RELAY_CONNECTIONS;
use crate::db::CorePool;

/// The LISTEN connections of the relay of one app database whose relay
/// listens: one subscription on the process listener of its URL.
pub const RELAY_LISTEN_CONNECTIONS: u32 = 1;

/// The connections that one worker opens to one separate app database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppDatabaseRelayConnections {
    pub database: AppDatabaseName,
    /// The relay pool: [`APP_OUTBOX_RELAY_CONNECTIONS`].
    pub relay_pool: u32,
    /// [`RELAY_LISTEN_CONNECTIONS`] when the relay listens, else 0.
    pub listener: u32,
}

impl AppDatabaseRelayConnections {
    /// The connections of `relay_wake`'s relay. Pure.
    pub fn of(database: AppDatabaseName, relay_wake: &RelayWake) -> Self {
        let listener = match relay_wake {
            RelayWake::ListenOnDatabaseUrl | RelayWake::ListenOnSessionUrl { .. } => {
                RELAY_LISTEN_CONNECTIONS
            }
            RelayWake::Poll { .. } => 0,
        };
        Self {
            database,
            relay_pool: APP_OUTBOX_RELAY_CONNECTIONS,
            listener,
        }
    }

    pub fn total(&self) -> u64 {
        u64::from(self.relay_pool) + u64::from(self.listener)
    }

    /// The term-by-term formula, as the worker's own formula. Pure.
    pub fn formula(&self) -> String {
        format!(
            "relay pool {} + relay LISTEN {} = {}",
            self.relay_pool,
            self.listener,
            self.total()
        )
    }
}

/// The relay connections of one worker to each separate app database of
/// `app_databases`, in name order. An entry on the horsies database opens
/// none. Pure.
pub fn app_database_relay_connections(
    app_databases: &AppDatabases,
) -> Vec<AppDatabaseRelayConnections> {
    app_databases
        .separate_entries()
        .map(|(database, declared)| {
            AppDatabaseRelayConnections::of(database.clone(), declared.relay_wake())
        })
        .collect()
}

/// The relay connections of one app database against the usable slots of
/// its server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppDatabaseRelayFit {
    Fits {
        need: AppDatabaseRelayConnections,
        limit: ServerConnectionLimit,
    },
    ExceedsServer {
        need: AppDatabaseRelayConnections,
        limit: ServerConnectionLimit,
    },
}

/// Compares `need` with `limit.usable()`. Pure.
pub fn compare_app_database_relay(
    need: AppDatabaseRelayConnections,
    limit: ServerConnectionLimit,
) -> AppDatabaseRelayFit {
    match need.total() > u64::from(limit.usable()) {
        true => AppDatabaseRelayFit::ExceedsServer { need, limit },
        false => AppDatabaseRelayFit::Fits { need, limit },
    }
}

/// Reads the connection limit of the server of an app database through its
/// `relay_pool` ([`read_connection_limit_on`]) and compares `need` with it.
/// Writes nothing.
///
/// Errors: [`ConnectionLimitUnreadable`].
pub async fn app_database_relay_fit_on(
    need: AppDatabaseRelayConnections,
    relay_pool: &CorePool,
    log: StatementLog,
) -> Result<AppDatabaseRelayFit, ConnectionLimitUnreadable> {
    let limit = read_connection_limit_on(relay_pool, log).await?;
    Ok(compare_app_database_relay(need, limit))
}

/// Logs the relay connection fit of one app database at a worker's start:
/// info when it fits, a warning when it exceeds the server or the limit
/// could not be read. A warning does not stop the worker, as the horsies
/// database's own count does not.
pub fn log_app_database_relay_fit(
    database: &AppDatabaseName,
    fit: &Result<AppDatabaseRelayFit, ConnectionLimitUnreadable>,
) {
    match fit {
        Ok(AppDatabaseRelayFit::Fits { need, limit }) => tracing::info!(
            database = %database,
            "app database {database}: one worker opens up to {} connections for its relay ({}), \
             of {} usable on its server",
            need.total(),
            need.formula(),
            limit.usable()
        ),
        Ok(AppDatabaseRelayFit::ExceedsServer { need, limit }) => tracing::warn!(
            database = %database,
            "app database {database}: one worker opens up to {} connections for its relay ({}); \
             its server has {} usable slots (max_connections {} - reserved {})",
            need.total(),
            need.formula(),
            limit.usable(),
            limit.max_connections(),
            limit.reserved()
        ),
        Err(cause) => tracing::warn!(
            database = %database,
            error = %cause,
            "app database {database}: the server connection limit could not be read ({cause}); \
             the relay connections were not compared with it"
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::core::config::app_databases::{
        AppDatabaseLocation, OutboxSchema, RelayPollEvery, SeparateAppDatabase,
    };
    use crate::worker::connection_fit::server_connection_limit;

    fn separate(wake: RelayWake) -> AppDatabaseLocation {
        AppDatabaseLocation::Separate(SeparateAppDatabase::new(
            "postgresql://app@127.0.0.1:1/app",
            OutboxSchema::public(),
            wake,
        ))
    }

    /// Per app database: the relay pool of one connection, plus one LISTEN
    /// connection for each listening relay; none for the horsies database.
    #[test]
    fn each_app_database_counts_its_relay_pool_and_the_listen_connection_of_a_listening_relay() {
        let declared = AppDatabases::new([
            ("main", AppDatabaseLocation::SameAsHorsiesDatabase),
            ("direct", separate(RelayWake::ListenOnDatabaseUrl)),
            (
                "pooled",
                separate(RelayWake::ListenOnSessionUrl {
                    session_url: "postgresql://app@127.0.0.1:1/app".to_owned(),
                }),
            ),
            (
                "polled",
                separate(RelayWake::Poll {
                    every: RelayPollEvery::parse(Duration::from_secs(1)).expect("interval"),
                }),
            ),
        ])
        .expect("app databases");
        let counts: Vec<(String, u32, u32, u64)> = app_database_relay_connections(&declared)
            .into_iter()
            .map(|need| {
                let total = need.total();
                (
                    need.database.as_str().to_owned(),
                    need.relay_pool,
                    need.listener,
                    total,
                )
            })
            .collect();
        assert_eq!(
            counts,
            [
                ("direct".to_owned(), 1, 1, 2),
                ("polled".to_owned(), 1, 0, 1),
                ("pooled".to_owned(), 1, 1, 2),
            ]
        );
        assert!(app_database_relay_connections(&AppDatabases::none()).is_empty());
    }

    #[test]
    fn a_relay_count_above_the_usable_slots_of_its_server_exceeds_it() {
        let need = AppDatabaseRelayConnections::of(
            AppDatabaseName::parse("orders").expect("name"),
            &RelayWake::ListenOnDatabaseUrl,
        );
        assert_eq!(need.formula(), "relay pool 1 + relay LISTEN 1 = 2");
        let at = server_connection_limit(5, 3, 0).expect("limit");
        assert!(matches!(
            compare_app_database_relay(need.clone(), at),
            AppDatabaseRelayFit::Fits { .. }
        ));
        let below = server_connection_limit(4, 3, 0).expect("limit");
        assert!(matches!(
            compare_app_database_relay(need, below),
            AppDatabaseRelayFit::ExceedsServer { .. }
        ));
    }
}
