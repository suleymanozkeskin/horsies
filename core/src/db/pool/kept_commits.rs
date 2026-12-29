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
//! the connection, or with the close or the drop of the pool.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;

use deadpool::managed::Object;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    close_out_of_pool, ConnectionHome, ConnectionState, CoreManager, GatePermit, PoolRole,
    LOG_TARGET,
};
use crate::process_runtime::spawn_on_process_runtime;

/// The statement that a kept connection sends behind its commit. PostgreSQL
/// answers in order, so its answer says that the commit has ended. It also ends
/// the transaction of a commit command that the server refused, and does nothing
/// when no transaction is open.
const AFTER_THE_COMMIT_SQL: &str = "ROLLBACK";

/// The end of the waits of one pool: its close or its drop.
#[derive(Default)]
pub(super) struct KeptCommits {
    closing: CancellationToken,
}

impl KeptCommits {
    /// What a wait of this pool watches to end with the pool.
    pub(super) fn closing(&self) -> CancellationToken {
        self.closing.clone()
    }

    /// Ends each wait: its connection closes.
    pub(super) fn end(&self) {
        self.closing.cancel();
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
}

impl WaitingCommit {
    /// Waits for the answer to the commit, and ends a transaction that the
    /// server left open.
    ///
    /// Errors: the connection was lost, or the server refused the statement.
    async fn answered(&self) -> Result<(), tokio_postgres::Error> {
        let Some(object) = &self.object else {
            unreachable!("a waiting connection leaves only at the end of its wait");
        };
        object.client.batch_execute(AFTER_THE_COMMIT_SQL).await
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
    after: AfterTheAnswer,
    closing: CancellationToken,
    home: ConnectionHome,
    role: PoolRole,
) {
    let waiting = WaitingCommit {
        object: Some(object),
        _permit: permit,
    };
    tracing::warn!(
        target: LOG_TARGET,
        role = %role,
        "a commit on the {role} pool has no answer yet and is not cancelled; its connection \
         waits for the answer and keeps its place in the pool",
    );
    start_wait(wait_for_answer(waiting, after, closing, role), home);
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
    closing: CancellationToken,
    role: PoolRole,
) {
    let answered = tokio::select! {
        biased;
        () = closing.cancelled() => return,
        answered = waiting.answered() => answered,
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
