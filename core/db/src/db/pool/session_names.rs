//! Whether the statement names of a pool still mean its own statements.
//!
//! The driver counts the names of its statements in each process (`s0`, `s1`), so one name
//! stands for different texts in different processes. That is right on a session of its
//! own. A transaction pooler gives a connection another server session at each transaction:
//! there a name can be missing (`26000`), taken (`42P05`), or the name of a statement of
//! another client, which the server then runs with no error.
//!
//! A refusal that only such a session gives ([`says_that_a_name_is_lost`]) therefore puts the
//! whole pool in doubt. Every connection that opened before it is closed at its next use, and
//! no checkout passes until a new check shows that a session of the URL keeps its state: a
//! `LISTEN` on one connection gets the `NOTIFY` of another one. A pooler in transaction mode
//! never delivers it. A connection that opens during the doubt runs nothing before that check:
//! a checkout that waited for its place asks again when it has a connection.
//!
//! The doubt starts at a refusal, so it cannot undo a wrong statement that ran before it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::ClientWrapper;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{ToSql, Type};

use super::{drive_connection, PoolRole, LOG_TARGET};
use crate::db::connect::{open_connection, ConnectPlan};
use crate::db::failure::{CheckoutFailure, SessionCheckUnfinished};
use crate::db::listener::{ChannelName, Listener, PayloadFilter, WakeEvent};
use crate::db::notice::ConnectionNotices;

/// The prefix of the channel of each session check; a 32-digit hex id follows it.
pub const SESSION_CHECK_CHANNEL_PREFIX: &str = "perennial_check_";

/// The longest that a session check waits for its `NOTIFY`.
pub const SESSION_CAPABILITY_TIMEOUT: Duration = Duration::from_secs(2);

/// Whether the refusal `code` of a statement that ran by its name says that the name is not
/// the one that this connection prepared: it does not exist (`26000`), another statement has
/// it (`42P05`), or a statement with other parameters has it (`08P01`: the server refuses
/// the `Bind`). Pure.
pub(super) fn says_that_a_name_is_lost(code: &SqlState) -> bool {
    [
        SqlState::INVALID_SQL_STATEMENT_NAME,
        SqlState::DUPLICATE_PSTATEMENT,
        SqlState::PROTOCOL_VIOLATION,
    ]
    .contains(code)
}

/// What the last check found.
enum LastCheck {
    /// No check ran since the pool was made, or the last one passed.
    NothingFound,
    /// The check that began at `began` got no `NOTIFY`.
    NotDelivered { began: Instant },
    /// The check that began at `began` could not end.
    Unfinished {
        began: Instant,
        cause: Arc<SessionCheckUnfinished>,
    },
}

/// The state of the names of one pool, or of the pools of one process on one URL. The first
/// connections of a process are checked by its connect, so a new pool is not in doubt.
pub(super) struct SessionNames {
    /// Rises by one at each doubt. A connection keeps the value of its opening.
    epoch: AtomicU64,
    /// The epoch that is not in doubt.
    checked: AtomicU64,
    last: Mutex<LastCheck>,
}

impl SessionNames {
    pub fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            checked: AtomicU64::new(0),
            last: Mutex::new(LastCheck::NothingFound),
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Puts the pool in doubt, for a name that a connection of `epoch` lost. A connection of
    /// an earlier epoch says nothing about the sessions of now.
    fn doubt(&self, epoch: u64) {
        let raised =
            self.epoch
                .compare_exchange(epoch, epoch + 1, Ordering::AcqRel, Ordering::Acquire);
        if raised.is_ok() {
            tracing::warn!(
                target: LOG_TARGET,
                "a server session lost a prepared statement of its connection; the pool closes \
                 its connections and checks that its URL keeps a session",
            );
        }
    }

    /// Whether a connection lost a name and no check has passed since.
    pub fn in_doubt(&self) -> bool {
        self.checked.load(Ordering::Acquire) != self.epoch()
    }

    /// Returns at once for a pool that is not in doubt. Else one check runs for all callers
    /// that asked before it began; a call that asks later runs the next one.
    ///
    /// The caller bounds the time. A check that is cut leaves the pool in doubt.
    ///
    /// Errors: [`CheckoutFailure::UrlKeepsNoSession`],
    /// [`CheckoutFailure::SessionCheckUnfinished`]. The pool stays in doubt.
    pub async fn settle_doubt(
        &self,
        connect: &Arc<ConnectPlan>,
        role: PoolRole,
    ) -> Result<(), CheckoutFailure> {
        if !self.in_doubt() {
            return Ok(());
        }
        let asked = Instant::now();
        let mut last = self.last.lock().await;
        let epoch = self.epoch();
        if self.checked.load(Ordering::Acquire) == epoch {
            return Ok(());
        }
        let began = match &*last {
            LastCheck::NotDelivered { began } | LastCheck::Unfinished { began, .. }
                if *began >= asked =>
            {
                return Err(failure_of(&last, connect, role));
            }
            LastCheck::NothingFound
            | LastCheck::NotDelivered { .. }
            | LastCheck::Unfinished { .. } => Instant::now(),
        };
        *last = match check_session(connect).await {
            Ok(Delivered::Yes) => {
                self.checked.store(epoch, Ordering::Release);
                *last = LastCheck::NothingFound;
                return Ok(());
            }
            Ok(Delivered::No) => LastCheck::NotDelivered { began },
            Err(cause) => LastCheck::Unfinished {
                began,
                cause: Arc::new(cause),
            },
        };
        Err(failure_of(&last, connect, role))
    }
}

/// The failure of a checkout after the check `last`.
///
/// Panics for a check that found nothing: such a checkout does not fail.
fn failure_of(last: &LastCheck, connect: &ConnectPlan, role: PoolRole) -> CheckoutFailure {
    match last {
        LastCheck::NotDelivered { .. } => CheckoutFailure::UrlKeepsNoSession {
            masked_url: connect.masked_url().clone(),
            waited: SESSION_CAPABILITY_TIMEOUT,
        },
        LastCheck::Unfinished { cause, .. } => CheckoutFailure::SessionCheckUnfinished {
            role,
            cause: Arc::clone(cause),
        },
        LastCheck::NothingFound => unreachable!("a check that passed fails no checkout"),
    }
}

/// The names of one connection: the state of its pool, and the epoch of its opening.
pub(super) struct NamesOfConnection {
    names: Arc<SessionNames>,
    epoch: u64,
}

impl NamesOfConnection {
    /// The names of a connection that opens now. Make it before the connection opens: a doubt
    /// that comes during the opening then concerns this connection too.
    pub fn of_new_connection(names: &Arc<SessionNames>) -> Self {
        Self {
            names: Arc::clone(names),
            epoch: names.epoch(),
        }
    }

    /// Whether no check has passed for the sessions of this connection: a connection of the
    /// pool lost a name after this one opened, or it opened after the loss and before a check
    /// passed. No statement may run by its name then.
    pub fn are_unchecked(&self) -> bool {
        // `checked` first: a doubt between the two reads is seen in the second one.
        self.names.checked.load(Ordering::Acquire) != self.epoch || self.names.epoch() != self.epoch
    }

    /// Puts the pool of this connection in doubt.
    pub fn doubt(&self) {
        self.names.doubt(self.epoch);
    }
}

/// Whether the `NOTIFY` of a check arrived.
enum Delivered {
    Yes,
    No,
}

/// Whether a session of the URL of `connect` keeps its state. It opens two connections of its
/// own, outside the pool, and closes them. Writes nothing.
async fn check_session(connect: &Arc<ConnectPlan>) -> Result<Delivered, SessionCheckUnfinished> {
    let token = uuid::Uuid::new_v4().simple().to_string();
    let channel_name = format!("{SESSION_CHECK_CHANNEL_PREFIX}{token}");
    let channel = ChannelName::parse(&channel_name)
        .unwrap_or_else(|refused| unreachable!("the channel {channel_name:?} fits: {refused}"));
    let listener = Listener::start(Arc::clone(connect));
    let subscription = listener
        .subscribe_wake(channel, PayloadFilter::Payload(token.clone()))
        .await
        .map_err(SessionCheckUnfinished::Listen)?;
    notify(connect, &channel_name, &token).await?;
    let woken = tokio::time::timeout(SESSION_CAPABILITY_TIMEOUT, subscription.recv()).await;
    drop(subscription);
    let _closed = listener.close().await;
    match woken {
        Ok(WakeEvent::Notified) => Ok(Delivered::Yes),
        Ok(WakeEvent::Gap | WakeEvent::Stopped) => Err(SessionCheckUnfinished::ListenerInterrupted),
        Err(_elapsed) => Ok(Delivered::No),
    }
}

/// Sends the `NOTIFY` of a check on a connection of its own, with no statement name.
async fn notify(
    connect: &Arc<ConnectPlan>,
    channel: &str,
    token: &str,
) -> Result<(), SessionCheckUnfinished> {
    let (client, driver) = open_connection(connect)
        .await
        .map_err(SessionCheckUnfinished::Connect)?;
    let driver = tokio::spawn(drive_connection(driver, ConnectionNotices::new()));
    // Its drop ends the driver.
    let client = ClientWrapper::new(client, driver);
    let bound = connect.attempt_bound();
    let values: [(&(dyn ToSql + Sync), Type); 2] = [(&channel, Type::TEXT), (&token, Type::TEXT)];
    let sent = client.query_typed("SELECT pg_notify($1, $2)", &values);
    match tokio::time::timeout(bound, sent).await {
        Ok(Ok(_rows)) => Ok(()),
        Ok(Err(error)) => Err(SessionCheckUnfinished::Notify(error)),
        Err(_elapsed) => Err(SessionCheckUnfinished::NotifyTimedOut { bound }),
    }
}
