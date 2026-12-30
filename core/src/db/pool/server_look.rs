//! Which server a pool reaches: the start of the server of a connection, and the look
//! at the server that a new connection to the same URL reaches now.
//!
//! After a failover the URL of a pool can lead to another server while a connection to
//! the old one stays open: the old server is frozen, and its kernel still answers. A
//! commit that waits there would keep its place in the pool, and the pool could not
//! reach the new server ([`super::kept_commits`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::ClientWrapper;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tokio_postgres::SimpleQueryMessage;

use super::{drive_connection, LOG_TARGET};
use crate::db::connect::{open_connection, ConnectPlan};
use crate::db::notice::ConnectionNotices;

/// The read of [`ServerSeen`]: one row with the column `server_start`, `NULL` on a server
/// in recovery.
pub(super) const READ_SERVER_START_SQL: &str = "SELECT CASE WHEN NOT pg_is_in_recovery() \
     THEN (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint END AS server_start";

/// The start of a PostgreSQL server, in microseconds of the Unix epoch. Two servers have
/// two starts, and a server that started again is another one: no session of before lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ServerStart(i64);

/// The server behind a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ServerSeen {
    Primary(ServerStart),
    /// The read met a server in recovery. A pooler that sends reads to a replica gives
    /// one, and it says nothing about the server that a commit waits on.
    Standby,
}

impl ServerSeen {
    /// The server whose read gave `micros`. Pure.
    pub(super) fn of_read(micros: Option<i64>) -> Self {
        micros.map_or(Self::Standby, |micros| Self::Primary(ServerStart(micros)))
    }

    /// The server in the last row of `answer`, whose last statement was
    /// [`READ_SERVER_START_SQL`].
    ///
    /// # Panics
    ///
    /// When the server gave no such row: a `SELECT` with no `FROM` gives one.
    pub(super) fn of_script(answer: &[SimpleQueryMessage]) -> Self {
        let row = answer
            .iter()
            .rev()
            .find_map(|message| {
                if let SimpleQueryMessage::Row(row) = message {
                    Some(row)
                } else {
                    None
                }
            })
            .expect("the read of the server start gives one row");
        Self::of_read(row.get("server_start").map(|text| {
            text.parse()
                .expect("the start of a server is a bigint in its text form")
        }))
    }
}

/// The server that a look reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reached {
    Primary(ServerStart),
    /// No connection opened, or it gave no answer in time, or it met a standby.
    NoPrimary,
}

/// The last look of a pool.
#[derive(Clone, Copy, Debug)]
enum LastLook {
    NotYet,
    Began { at: Instant, reached: Reached },
}

/// The looks of one pool. They share one connection at a time, outside the pool: its
/// places can all wait for an answer.
pub(super) struct ServerLook {
    connect: Arc<ConnectPlan>,
    last: Mutex<LastLook>,
    /// The looks so far, for the tests that pin one look for commits that wait together.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) looks: std::sync::atomic::AtomicU64,
}

impl ServerLook {
    pub(super) fn new(connect: Arc<ConnectPlan>) -> Self {
        Self {
            connect,
            last: Mutex::new(LastLook::NotYet),
            #[cfg(any(test, feature = "test-support"))]
            looks: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// The server that the URL of the pool leads to, from a look that began at
    /// `not_before` or later. Callers that ask at the same time share one look.
    pub(super) async fn reached_since(&self, not_before: Instant) -> Reached {
        let mut last = self.last.lock().await;
        match *last {
            LastLook::Began { at, reached } if at >= not_before => return reached,
            LastLook::Began { .. } | LastLook::NotYet => {}
        }
        let at = Instant::now();
        let reached = self.look().await;
        *last = LastLook::Began { at, reached };
        reached
    }

    /// Opens one connection, reads the start of its server and closes it.
    async fn look(&self) -> Reached {
        #[cfg(any(test, feature = "test-support"))]
        self.looks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (client, driver) = match open_connection(&self.connect).await {
            Ok(opened) => opened,
            Err(error) => {
                tracing::debug!(
                    target: LOG_TARGET,
                    "a look at the server of a pool reached none: {error}",
                );
                return Reached::NoPrimary;
            }
        };
        let driver = tokio::spawn(drive_connection(driver, ConnectionNotices::new()));
        // Its drop ends the driver, also when the server does not answer.
        let client = ClientWrapper::new(client, driver);
        let read = client.query_typed_one(READ_SERVER_START_SQL, &[]);
        let start = match tokio::time::timeout(self.connect.attempt_bound(), read).await {
            Ok(Ok(row)) => row.try_get("server_start"),
            Ok(Err(error)) => Err(error),
            Err(_elapsed) => return Reached::NoPrimary,
        };
        match start.map(ServerSeen::of_read) {
            Ok(ServerSeen::Primary(start)) => Reached::Primary(start),
            Ok(ServerSeen::Standby) => Reached::NoPrimary,
            Err(error) => {
                tracing::debug!(
                    target: LOG_TARGET,
                    "a look at the server of a pool read no start: {error}",
                );
                Reached::NoPrimary
            }
        }
    }
}

/// How long a commit waits before each look at the server of its pool. It is the time
/// that a cancelled statement had to end, so a place is free about as soon after a
/// failover as when the core cancelled a commit.
pub(super) const LOOK_INTERVAL: Duration = crate::db::deadline::WORST_END_AFTER_DEADLINE;
