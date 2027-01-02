//! The connections that one worker opens to each PostgreSQL server, grouped
//! by server: a connection limit (`max_connections`) belongs to a server, not
//! to a database.
//!
//! - The server of the Perennial database holds the worker's own connections
//!   ([`WorkerConnectionNeed`]) and the relay connections of every app
//!   database on that server.
//! - Every other server holds the relay connections of the app databases on
//!   it, together.
//!
//! A server is known by the hosts and ports of the URLs that reach it
//! ([`ServerAddress`]), as the connection settings name them: two URLs with
//! the same hosts and ports reach one server, whatever their database, user
//! or parameters. One server named two ways (a host name and its address)
//! reads as two servers, so its count is split.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use super::app_database_relays::AppDatabaseRelayConnections;
use super::{
    read_connection_limit_on, ConnectionLimitUnreadable, ServerConnectionLimit,
    WorkerConnectionNeed,
};
use perennial_core_db::db::{parse_connection_url, ConnectionEnvironment, CorePool, UrlError};
use perennial_core_store::broker::core_rows::StatementLog;

/// The server that a connection URL reaches: each of its hosts (a host name,
/// an address, or a Unix socket directory) with its port, each once, in
/// order. Only [`ServerAddress::of_url`] builds it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ServerAddress {
    endpoints: BTreeSet<(String, u16)>,
}

impl ServerAddress {
    /// The server of `url`, read with `environment` as a connection reads it.
    /// Pure: no file, no network.
    ///
    /// Errors: the URL does not parse ([`UrlError`]).
    pub fn of_url(url: &str, environment: &ConnectionEnvironment) -> Result<Self, UrlError> {
        let settings = parse_connection_url(url, environment)?;
        let endpoints = settings
            .endpoints()
            .iter()
            .map(|endpoint| (endpoint.host.as_str().to_owned(), endpoint.port))
            .collect();
        Ok(Self { endpoints })
    }
}

impl fmt::Display for ServerAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut separator = "";
        for (host, port) in &self.endpoints {
            write!(formatter, "{separator}{host}:{port}")?;
            separator = ", ";
        }
        Ok(())
    }
}

/// What the worker itself opens to a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerOnServer {
    /// The server of the Perennial database: the worker's own connections.
    PerennialDatabase(WorkerConnectionNeed),
    /// A server of app databases only: the worker opens only their relay
    /// connections to it.
    AppDatabasesOnly,
}

/// The connections that one worker opens to one server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConnectionCount {
    pub server: ServerAddress,
    pub worker: WorkerOnServer,
    /// The relay connections of each app database on this server, in name
    /// order.
    pub relays: Vec<AppDatabaseRelayConnections>,
}

impl ServerConnectionCount {
    pub fn total(&self) -> u64 {
        let own = match &self.worker {
            WorkerOnServer::PerennialDatabase(need) => need.total(),
            WorkerOnServer::AppDatabasesOnly => 0,
        };
        own + self
            .relays
            .iter()
            .map(AppDatabaseRelayConnections::total)
            .sum::<u64>()
    }

    /// The term-by-term formula: the worker's own connections, then each app
    /// database's relay. Pure.
    pub fn formula(&self) -> String {
        let own = match &self.worker {
            WorkerOnServer::PerennialDatabase(need) => Some(format!(
                "the worker's own {} ({})",
                need.total(),
                need.formula()
            )),
            WorkerOnServer::AppDatabasesOnly => None,
        };
        let relays = self.relays.iter().map(|relay| {
            format!(
                "app database {} {} ({})",
                relay.database,
                relay.total(),
                relay.formula()
            )
        });
        let terms: Vec<String> = own.into_iter().chain(relays).collect();
        format!("{} = {}", terms.join(" + "), self.total())
    }
}

/// Groups the connections of one worker by server: the server of the
/// Perennial database first (`perennial`, with the worker's own connections),
/// then every other server that a relay connects to, in address order. Each
/// relay in `relays` (in name order) joins the group of its server. Pure.
pub fn connections_by_server(
    perennial: (ServerAddress, WorkerConnectionNeed),
    relays: Vec<(ServerAddress, AppDatabaseRelayConnections)>,
) -> Vec<ServerConnectionCount> {
    let (perennial_server, worker_own) = perennial;
    let mut perennial_count = ServerConnectionCount {
        server: perennial_server,
        worker: WorkerOnServer::PerennialDatabase(worker_own),
        relays: Vec::new(),
    };
    let mut others: BTreeMap<ServerAddress, Vec<AppDatabaseRelayConnections>> = BTreeMap::new();
    for (server, relay) in relays {
        match server == perennial_count.server {
            true => perennial_count.relays.push(relay),
            false => others.entry(server).or_default().push(relay),
        }
    }
    let other_counts = others
        .into_iter()
        .map(|(server, relays)| ServerConnectionCount {
            server,
            worker: WorkerOnServer::AppDatabasesOnly,
            relays,
        });
    std::iter::once(perennial_count)
        .chain(other_counts)
        .collect()
}

/// The connections of one worker on one server against the server's usable
/// slots.
#[derive(Debug)]
pub enum ServerConnectionFit {
    Fits {
        count: ServerConnectionCount,
        limit: ServerConnectionLimit,
    },
    ExceedsServer {
        count: ServerConnectionCount,
        limit: ServerConnectionLimit,
    },
    /// The server's connection limit could not be read: nothing was
    /// compared.
    LimitUnreadable {
        count: ServerConnectionCount,
        cause: ConnectionLimitUnreadable,
    },
}

/// Compares `count` with `limit.usable()`. Pure.
pub fn compare_server_connections(
    count: ServerConnectionCount,
    limit: ServerConnectionLimit,
) -> ServerConnectionFit {
    match count.total() > u64::from(limit.usable()) {
        true => ServerConnectionFit::ExceedsServer { count, limit },
        false => ServerConnectionFit::Fits { count, limit },
    }
}

/// Reads the connection limit of the server of `count` through `pool` (a
/// pool on that server; [`read_connection_limit_on`]) and compares `count`
/// with it. Writes nothing.
pub async fn server_connection_fit_on(
    count: ServerConnectionCount,
    pool: &CorePool,
    log: StatementLog,
) -> ServerConnectionFit {
    match read_connection_limit_on(pool, log).await {
        Ok(limit) => compare_server_connections(count, limit),
        Err(cause) => ServerConnectionFit::LimitUnreadable { count, cause },
    }
}

/// Logs the fit of one server at a worker's start: info when it fits, a
/// warning when it exceeds the server or the limit could not be read. A
/// warning does not stop the worker, as the worker's own count does not.
pub fn log_server_connection_fit(fit: &ServerConnectionFit) {
    match fit {
        ServerConnectionFit::Fits { count, limit } => tracing::info!(
            server = %count.server,
            "server {}: one worker opens up to {} connections to it ({}), of {} usable",
            count.server,
            count.total(),
            count.formula(),
            limit.usable()
        ),
        ServerConnectionFit::ExceedsServer { count, limit } => tracing::warn!(
            server = %count.server,
            "server {}: one worker opens up to {} connections to it ({}); the server has {} \
             usable slots (max_connections {} - reserved {})",
            count.server,
            count.total(),
            count.formula(),
            limit.usable(),
            limit.max_connections(),
            limit.reserved()
        ),
        ServerConnectionFit::LimitUnreadable { count, cause } => tracing::warn!(
            server = %count.server,
            error = %cause,
            "server {}: the connection limit could not be read ({cause}); the {} connections \
             of one worker to it ({}) were not compared with it",
            count.server,
            count.total(),
            count.formula()
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::worker::connection_fit::{server_connection_limit, SessionPoolTerm};
    use perennial_core_model::core::config::app_databases::{
        AppDatabaseName, RelayPollEvery, RelayWake,
    };

    fn server(url: &str) -> ServerAddress {
        ServerAddress::of_url(url, &ConnectionEnvironment::isolated()).expect("url")
    }

    fn listening(name: &str) -> AppDatabaseRelayConnections {
        let database = AppDatabaseName::parse(name).expect("name");
        AppDatabaseRelayConnections::of(database, &RelayWake::ListenOnDatabaseUrl)
    }

    fn polled(name: &str) -> AppDatabaseRelayConnections {
        let every = RelayPollEvery::parse(Duration::from_secs(1)).expect("interval");
        let database = AppDatabaseName::parse(name).expect("name");
        AppDatabaseRelayConnections::of(database, &RelayWake::Poll { every })
    }

    /// A worker of 5 connections: parent pool 3, listener 1, beat 1.
    fn worker_own() -> WorkerConnectionNeed {
        WorkerConnectionNeed {
            parent_pool: 3,
            session_pool: SessionPoolTerm::SharedWithWorkerPool,
            listener: 1,
            worker_beat: 1,
            child_pools: Vec::new(),
        }
    }

    #[test]
    fn urls_with_the_same_hosts_and_ports_reach_one_server_whatever_their_database() {
        let perennial = server("postgresql://perennial@db.internal:5432/perennial");
        assert_eq!(
            perennial,
            server("postgresql://app:secret@db.internal:5432/orders?application_name=relay")
        );
        assert_eq!(
            server("postgresql://u@a:5432,b:5433/x"),
            server("postgresql://u@b:5433,a:5432/y")
        );
        assert_ne!(
            perennial,
            server("postgresql://perennial@db.internal:5433/perennial")
        );
        assert_ne!(
            perennial,
            server("postgresql://perennial@other.internal:5432/perennial")
        );
        assert_eq!(perennial.to_string(), "db.internal:5432");
    }

    #[test]
    fn an_app_database_on_the_perennial_server_is_counted_with_the_workers_own_connections() {
        let perennial = server("postgresql://perennial@db:5432/perennial");
        let counts = connections_by_server(
            (perennial.clone(), worker_own()),
            vec![
                (
                    server("postgresql://app@db2:5432/billing"),
                    polled("billing"),
                ),
                (
                    server("postgresql://app@db:5432/orders"),
                    listening("orders"),
                ),
            ],
        );
        let totals: Vec<(String, u64)> = counts
            .iter()
            .map(|count| (count.server.to_string(), count.total()))
            .collect();
        assert_eq!(
            totals,
            [("db:5432".to_owned(), 7), ("db2:5432".to_owned(), 1)]
        );
        let [on_perennial, _] = counts.as_slice() else {
            panic!("two servers expected");
        };
        assert_eq!(
            on_perennial.worker,
            WorkerOnServer::PerennialDatabase(worker_own())
        );
        assert_eq!(
            on_perennial.formula(),
            "the worker's own 5 (parent pool max_size 3 + listener 1 + worker beat 1 = 5) + \
             app database orders 2 (relay pool 1 + relay LISTEN 1 = 2) = 7"
        );
        let usable_six = server_connection_limit(6, 0, 0).expect("limit");
        assert!(matches!(
            compare_server_connections(on_perennial.clone(), usable_six),
            ServerConnectionFit::ExceedsServer { .. }
        ));
    }

    #[test]
    fn app_databases_on_one_server_are_counted_together() {
        let perennial = server("postgresql://perennial@db:5432/perennial");
        let counts = connections_by_server(
            (perennial, worker_own()),
            vec![
                (
                    server("postgresql://app@db2:5432/billing"),
                    listening("billing"),
                ),
                (server("postgresql://app@db2:5432/orders"), polled("orders")),
            ],
        );
        let [on_perennial, on_db2] = counts.as_slice() else {
            panic!("two servers expected");
        };
        assert!(on_perennial.relays.is_empty());
        assert_eq!(on_perennial.total(), 5);
        assert_eq!(on_db2.worker, WorkerOnServer::AppDatabasesOnly);
        assert_eq!(on_db2.total(), 3);
        let usable_two = server_connection_limit(2, 0, 0).expect("limit");
        assert!(
            matches!(
                compare_server_connections(on_db2.clone(), usable_two),
                ServerConnectionFit::ExceedsServer { .. }
            ),
            "2 + 1 relay connections exceed 2 slots, although each database alone fits"
        );
        let usable_three = server_connection_limit(3, 0, 0).expect("limit");
        assert!(matches!(
            compare_server_connections(on_db2.clone(), usable_three),
            ServerConnectionFit::Fits { .. }
        ));
    }
}
