//! The connections that one worker opens to each separate app database for
//! its relay.
//!
//! One worker opens, to each separate app database:
//! - its relay pool: [`APP_OUTBOX_RELAY_CONNECTIONS`] (1) connection;
//! - when the relay listens ([`RelayWake::ListenOnDatabaseUrl`],
//!   [`RelayWake::ListenOnSessionUrl`]), one LISTEN connection
//!   ([`RELAY_LISTEN_CONNECTIONS`]); a polling relay opens none.
//!
//! The counts are compared per server (the `servers` module): with the
//! worker's own connections on the server of the Perennial database, and with
//! the other app databases on the same server. Two app databases whose
//! relays listen on one URL share one process listener, so the count is an
//! upper bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::config::app_databases::{AppDatabaseName, AppDatabases, RelayWake};
use perennial_core_model::core::defaults::APP_OUTBOX_RELAY_CONNECTIONS;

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

#[cfg(any(test, feature = "test-support"))]
/// The relay connections of one worker to each separate app database of
/// `app_databases`, in name order. An entry on the Perennial database opens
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_model::core::config::app_databases::{
        AppDatabaseLocation, OutboxSchema, RelayPollEvery, SeparateAppDatabase,
    };

    fn separate(wake: RelayWake) -> AppDatabaseLocation {
        AppDatabaseLocation::Separate(SeparateAppDatabase::new(
            "postgresql://app@127.0.0.1:1/app",
            OutboxSchema::public(),
            wake,
        ))
    }

    /// Per app database: the relay pool of one connection, plus one LISTEN
    /// connection for each listening relay; none for the Perennial database.
    #[test]
    fn each_app_database_counts_its_relay_pool_and_the_listen_connection_of_a_listening_relay() {
        let declared = AppDatabases::new([
            ("main", AppDatabaseLocation::SameAsEngineDatabase),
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
}
