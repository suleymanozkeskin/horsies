//! The databases of a walk: the template that the pair's setup wrote, and
//! one fresh copy of it per order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;

use perennial_core_store::test_support::{
    close_sessions_of, connect, copy_database, drop_database_now, server_url, with_database,
};

/// The `idle_in_transaction_session_timeout` of the sessions of a copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IdleTransactionTimeout {
    /// The server's value: the shared test server has 0, no timeout.
    ServerValue,
    /// A timeout that the copy sets for its sessions (`ALTER DATABASE ...
    /// SET`): the product's precondition on a server.
    SetOnCopy(Duration),
}

/// The database that a pair's setup wrote, with no session left: each order
/// copies it.
#[derive(Debug)]
pub(super) struct WalkTemplate {
    name: String,
}

impl WalkTemplate {
    /// Ends every session of the database `name`, which a pair's setup
    /// wrote, so that each order can copy it.
    pub(super) async fn seal(name: &str) -> Self {
        close_sessions_of(name).await;
        Self {
            name: name.to_owned(),
        }
    }

    /// A fresh copy for one order, whose later sessions get `timeout`.
    pub(super) async fn copy(&self, timeout: IdleTransactionTimeout) -> OrderDatabase {
        let name = copy_database(&self.name).await;
        let url = with_database(&server_url(), &name);
        let observer = connect(&url).await;
        match timeout {
            IdleTransactionTimeout::ServerValue => {}
            IdleTransactionTimeout::SetOnCopy(timeout) => {
                let sql = format!(
                    "ALTER DATABASE \"{name}\" SET idle_in_transaction_session_timeout = '{}ms'",
                    timeout.as_millis()
                );
                observer
                    .batch_execute(&sql)
                    .await
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
            }
        }
        OrderDatabase {
            name,
            url,
            observer,
        }
    }
}

/// The copy of one order.
pub(super) struct OrderDatabase {
    name: String,
    url: String,
    observer: Client,
}

impl OrderDatabase {
    pub(super) fn url(&self) -> &str {
        &self.url
    }

    /// A connection outside every session: the explorer's reads of the lock
    /// waits and the pair's checks.
    pub(super) fn observer(&self) -> &Client {
        &self.observer
    }

    /// Drops the copy with its sessions.
    pub(super) async fn drop(self) {
        let Self { name, observer, .. } = self;
        drop(observer);
        drop_database_now(&name).await;
    }
}
