//! The connections of a pool whose commit has no answer yet.
//!
//! A commit can wait for a synchronous standby. A cancel request would end that
//! wait, and PostgreSQL then shows a commit that no standby has: a failover
//! takes it back after others have read it. So the core never cancels a commit.
//! The caller gets its answer at the deadline, and the connection waits here for
//! the answer of the server.
//!
//! The connection keeps its place in the pool for that time. A closed connection
//! would give its place back while its server session still waits, and the pool
//! would open one more: the sessions of the server would grow for as long as the
//! standby is away. Kept, there are at most as many as the pool has places.
//!
//! The wait has no bound of its own: it ends with the answer, with the loss of
//! the connection, or with the close or the drop of the pool. It also ends when
//! the URL of the pool leads to another server: a failover moved it, and the old
//! server is frozen with its connections open. The connection closes then and gives
//! its place back, so the pool reaches the new server. Its session is one of the old
//! server, so the sessions of each server stay within the places of the pool.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use deadpool::managed::Object;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::server_look::{Reached, ServerLook, ServerSeen, LOOK_INTERVAL};
use super::{
    close_out_of_pool, ConnectionHome, ConnectionState, CoreConnection, CoreManager, GatePermit,
    Place, PoolRole, LOG_TARGET,
};
use crate::db::connect::ConnectPlan;
use crate::process_runtime::spawn_on_process_runtime;

/// The statement that a kept connection sends behind its commit. PostgreSQL
/// answers in order, so its answer says that the commit has ended. It also ends
/// the transaction of a commit command that the server refused, and does nothing
/// when no transaction is open.
const AFTER_THE_COMMIT_SQL: &str = "ROLLBACK";

/// What ends the waits of one pool besides their answers.
pub(super) struct WaitEnds {
    /// The close or the drop of the pool.
    closing: CancellationToken,
    server: ServerLook,
    look_interval: Duration,
}

impl WaitEnds {
    /// Ends when the URL of the pool leads to another primary than the one of `object`.
    /// It never ends for a connection that did not learn its primary.
    async fn moved_from(&self, object: &CoreConnection) {
        let ServerSeen::Primary(own) = object.server else {
            return std::future::pending().await;
        };
        loop {
            let began = Instant::now();
            tokio::time::sleep(self.look_interval).await;
            match self.server.reached_since(began).await {
                Reached::Primary(server) if server != own => return,
                Reached::Primary(_) | Reached::NoPrimary => {}
            }
        }
    }
}

/// The waits of one pool. They end with this value.
pub(super) struct KeptCommits {
    ends: Arc<WaitEnds>,
}

impl KeptCommits {
    pub(super) fn new(connect: Arc<ConnectPlan>) -> Self {
        Self::with_look_interval(connect, LOOK_INTERVAL)
    }

    /// As [`Self::new`], with another time between two looks at the server.
    pub(super) fn with_look_interval(connect: Arc<ConnectPlan>, look_interval: Duration) -> Self {
        Self {
            ends: Arc::new(WaitEnds {
                closing: CancellationToken::new(),
                server: ServerLook::new(connect),
                look_interval,
            }),
        }
    }

    /// What a wait of this pool watches.
    pub(super) fn ends(&self) -> Arc<WaitEnds> {
        Arc::clone(&self.ends)
    }

    /// Ends each wait: its connection closes.
    pub(super) fn end(&self) {
        self.ends.closing.cancel();
    }
}

impl Drop for KeptCommits {
    fn drop(&mut self) {
        self.end();
    }
}

/// Where a connection goes after the answer to its commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AfterTheAnswer {
    BackToPool,
    /// It carried a payload above the limit, or a cancel request of another
    /// task can still reach it.
    OutOfPool,
}

/// A connection that waits for the answer to its commit, with its place in the
/// pool and its permit of the reserve gate. A drop closes the connection: its
/// commit has no answer then, so no checkout may get it.
struct WaitingCommit {
    object: Option<Object<CoreManager>>,
    /// Released after the connection left (fields drop in order).
    _permit: GatePermit,
    /// The place of a pool that grows by need. It is freed after the connection left too: with a
    /// place that is free earlier the pool opens a connection more at once, although its line moves.
    _place: Place,
}

impl WaitingCommit {
    /// Waits for the answer to the commit, and ends a transaction that the
    /// server left open.
    ///
    /// Errors: the connection was lost, or the server refused the statement.
    async fn answered(&self) -> Result<(), tokio_postgres::Error> {
        self.connection()
            .client
            .batch_execute(AFTER_THE_COMMIT_SQL)
            .await
    }

    fn connection(&self) -> &CoreConnection {
        let Some(object) = &self.object else {
            unreachable!("a waiting connection leaves only at the end of its wait");
        };
        object
    }

    /// Gives the connection back to its pool.
    fn give_back(mut self) {
        if let Some(mut object) = self.object.take() {
            object.state = ConnectionState::ReturnedAt(Instant::now());
        }
    }
}

impl Drop for WaitingCommit {
    fn drop(&mut self) {
        if let Some(object) = self.object.take() {
            close_out_of_pool(object);
        }
    }
}

/// Keeps `object`, whose commit has no answer, until the server answers, and
/// then lets it go as `after` says. Returns at once: the wait runs in a task on
/// the runtime of the connection. Without such a runtime the connection closes.
pub(super) fn keep_until_answered(
    object: Object<CoreManager>,
    permit: GatePermit,
    place: Place,
    after: AfterTheAnswer,
    ends: Arc<WaitEnds>,
    home: ConnectionHome,
    role: PoolRole,
) {
    let waiting = WaitingCommit {
        object: Some(object),
        _permit: permit,
        _place: place,
    };
    tracing::warn!(
        target: LOG_TARGET,
        role = %role,
        "a commit on the {role} pool has no answer yet and is not cancelled; its connection \
         waits for the answer and keeps its place in the pool",
    );
    start_wait(wait_for_answer(waiting, after, ends, role), home);
}

/// Starts `wait` on the runtime of the connections of `home`. A `wait` that no
/// runtime takes is dropped, which closes its connection.
fn start_wait(wait: impl Future<Output = ()> + Send + 'static, home: ConnectionHome) {
    match home {
        ConnectionHome::ProcessRuntime => {
            if let Err(refusal) = spawn_on_process_runtime(wait) {
                tracing::warn!(
                    target: LOG_TARGET,
                    "a connection with an open commit closed: the runtime of the process is \
                     not available ({refusal})",
                );
            }
        }
        ConnectionHome::CheckoutRuntime => match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let _detached = runtime.spawn(wait);
            }
            Err(_no_runtime) => tracing::warn!(
                target: LOG_TARGET,
                "a connection with an open commit closed: it was dropped outside a runtime",
            ),
        },
    }
}

async fn wait_for_answer(
    waiting: WaitingCommit,
    after: AfterTheAnswer,
    ends: Arc<WaitEnds>,
    role: PoolRole,
) {
    let answered = tokio::select! {
        biased;
        () = ends.closing.cancelled() => return,
        answered = waiting.answered() => answered,
        () = ends.moved_from(waiting.connection()) => {
            tracing::warn!(
                target: LOG_TARGET,
                role = %role,
                "the URL of the {role} pool leads to another server now; a connection whose \
                 commit has no answer from the old server closes and gives its place back",
            );
            return;
        }
    };
    match (answered, after) {
        (Ok(()), AfterTheAnswer::BackToPool) => {
            tracing::info!(
                target: LOG_TARGET,
                role = %role,
                "the server answered a commit on the {role} pool after its deadline",
            );
            waiting.give_back();
        }
        (Ok(()), AfterTheAnswer::OutOfPool) => {}
        (Err(error), AfterTheAnswer::BackToPool | AfterTheAnswer::OutOfPool) => tracing::warn!(
            target: LOG_TARGET,
            role = %role,
            "a connection of the {role} pool was lost while its commit had no answer: {error}",
        ),
    }
}
