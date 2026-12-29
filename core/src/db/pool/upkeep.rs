//! The upkeep of a pool between its checkouts: one task for each pool that has any.
//!
//! - It opens the connections that the pool keeps open ([`KeptOpen`]).
//! - It closes the connections that waited in the pool longer than its bound
//!   ([`IdleClose`]), and leaves the pool at least the kept ones. A pool that grew by need then
//!   waits again before it grows ([`super::Growth`]).
//!
//! A close pass and a checkout take the same lock of the pool for a connection: the pass
//! takes it out, or the checkout does, never both. A checked-out connection is not in the pool,
//! so no pass sees it. The pool hands the newest returned connection out first, so the
//! connections that no checkout needs wait at the old end, where a pass begins.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use deadpool::managed::{Object, Pool, PoolError, Timeouts, WeakPool};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::{
    checkout_timeouts, ConnectionHome, ConnectionState, CoreConnection, CoreManager, KeptOpen,
    Places, PoolPlan, PoolRole, KEPT_OPEN_CHECK_INTERVAL, LOG_TARGET,
};
use crate::core::width::usize_of_u32;
use crate::db::failure::ConnectError;
use crate::process_runtime::spawn_on_process_runtime;

/// When a pool closes a connection that no checkout took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdleClose {
    /// An idle connection stays open.
    Never,
    /// A connection that waited this long since its return (or since it opened, when no
    /// checkout had it) is closed, down to [`KeptOpen`].
    After(Duration),
}

/// The shortest time between two close passes. Engine tuning: a shorter one closes a connection
/// nearer to its bound and wakes the process more often. A connection stays open at most this
/// much longer; no checkout depends on it.
const CLOSE_PASS_INTERVAL: Duration = Duration::from_secs(1);

/// The upkeep task of a pool. Its drop ends the task.
pub(super) enum Upkeep {
    /// The pool keeps no connection open and closes none, or its task did not start.
    NoTask,
    Runs(AbortHandle),
}

impl Upkeep {
    /// Starts the upkeep of `plan` on the process runtime, as the connections of the pool. When
    /// that runtime cannot be used, no connection can open either: each checkout names the
    /// refusal, and this logs it.
    ///
    /// # Panics
    ///
    /// For a pool on the runtime of its checkouts whose plan asks for upkeep: a defect of its
    /// builder ([`super::CorePool::on_checkout_runtime`]). That runtime does not run when the
    /// pool is built.
    pub(super) fn start(
        pool: &Pool<CoreManager>,
        places: &Arc<Places>,
        plan: &PoolPlan,
        home: ConnectionHome,
    ) -> Self {
        let kept_open = plan.sizing.kept_open();
        match (kept_open, plan.idle_close, home) {
            (KeptOpen::NoConnections, IdleClose::Never, _) => return Self::NoTask,
            (_, _, ConnectionHome::ProcessRuntime) => {}
            (kept_open, idle_close, ConnectionHome::CheckoutRuntime) => panic!(
                "the {} pool has upkeep ({kept_open:?}, idle close {idle_close:?}) on the runtime \
                 of its checkouts, which does not run when the pool is built",
                plan.role,
            ),
        }
        let work = UpkeepWork {
            kept_open,
            idle_close: plan.idle_close,
            places: Arc::clone(places),
            timeouts: checkout_timeouts(plan.checkout_wait),
            role: plan.role,
        };
        match spawn_on_process_runtime(work.run(pool.weak())) {
            Ok(task) => Self::Runs(task.abort_handle()),
            Err(refusal) => {
                tracing::warn!(
                    target: LOG_TARGET,
                    role = %plan.role,
                    %refusal,
                    "the pool has no upkeep: the process runtime cannot be used",
                );
                Self::NoTask
            }
        }
    }
}

impl Drop for Upkeep {
    fn drop(&mut self) {
        match self {
            Self::NoTask => {}
            Self::Runs(task) => task.abort(),
        }
    }
}

/// What the upkeep of one pool does.
struct UpkeepWork {
    kept_open: KeptOpen,
    idle_close: IdleClose,
    places: Arc<Places>,
    timeouts: Timeouts,
    role: PoolRole,
}

impl UpkeepWork {
    /// Runs the upkeep until the pool is closed or dropped.
    async fn run(self, pool: WeakPool<CoreManager>) {
        let mut close_pass_at = match self.idle_close {
            IdleClose::Never => None,
            IdleClose::After(bound) => Some(Instant::now() + bound.max(CLOSE_PASS_INTERVAL)),
        };
        loop {
            let Some(strong) = pool.upgrade() else {
                return;
            };
            if strong.is_closed() {
                return;
            }
            if let KeptOpen::Connections(kept) = self.kept_open {
                if self.open_kept(&strong, kept).await == PoolState::Closed {
                    return;
                }
            }
            if let (IdleClose::After(bound), Some(due)) = (self.idle_close, close_pass_at) {
                let now = Instant::now();
                if due <= now {
                    let pass = close_idle(&strong, self.kept_open, bound, now);
                    self.places.settle(strong.status().size);
                    self.log(&pass);
                    close_pass_at = Some(now + pass.next_after.max(CLOSE_PASS_INTERVAL));
                }
            }
            drop(strong);
            match (self.kept_open, close_pass_at) {
                (KeptOpen::Connections(_), _) => {
                    tokio::time::sleep(KEPT_OPEN_CHECK_INTERVAL).await;
                }
                (KeptOpen::NoConnections, Some(due)) => tokio::time::sleep_until(due).await,
                (KeptOpen::NoConnections, None) => return,
            }
        }
    }

    /// Opens the missing ones of the `kept` connections. A connection that fails to open is
    /// logged and tried again at the next check.
    async fn open_kept(&self, pool: &Pool<CoreManager>, kept: NonZeroU32) -> PoolState {
        match open_missing(pool, kept, &self.timeouts).await {
            Ok(()) => PoolState::Open,
            Err(PoolError::Closed) => PoolState::Closed,
            Err(error) => {
                tracing::debug!(
                    target: LOG_TARGET,
                    role = %self.role,
                    error = %error,
                    "a connection the pool keeps open did not open: {error}; it is tried again",
                );
                PoolState::Open
            }
        }
    }

    fn log(&self, pass: &ClosePass) {
        if pass.closed > 0 {
            tracing::debug!(
                target: LOG_TARGET,
                role = %self.role,
                closed = pass.closed,
                "the {} pool closed {} idle connections",
                self.role,
                pass.closed,
            );
        }
    }
}

/// Whether the pool still serves checkouts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PoolState {
    Open,
    Closed,
}

/// What one close pass did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ClosePass {
    /// The connections that it closed.
    pub(super) closed: usize,
    /// How long after the pass the next waiting connection reaches the bound. A connection that
    /// returns after the pass reaches it no sooner than one bound later.
    pub(super) next_after: Duration,
}

/// Closes the connections of `pool` that waited `bound` or longer at `now`, the longest wait
/// first, and leaves the pool at least the connections of `kept_open`. The connections end after
/// the lock of the pool is free. One walk over the waiting connections.
///
/// A connection that another task discards during the pass can take the pool below the kept count:
/// the upkeep of the pool opens it again at its next check.
pub(super) fn close_idle(
    pool: &Pool<CoreManager>,
    kept_open: KeptOpen,
    bound: Duration,
    now: Instant,
) -> ClosePass {
    let kept = match kept_open {
        KeptOpen::NoConnections => 0,
        KeptOpen::Connections(kept) => usize_of_u32(kept.get()),
    };
    let mut closable = pool.status().size.saturating_sub(kept);
    let mut next_after = bound;
    let pass = pool.retain(|connection, _metrics| {
        let waited = now.saturating_duration_since(waiting_since(connection));
        if waited < bound {
            next_after = next_after.min(bound - waited);
            return true;
        }
        if closable == 0 {
            return true;
        }
        closable -= 1;
        false
    });
    let closed = pass.removed.len();
    for connection in pass.removed {
        connection.driver.abort();
        drop(connection);
    }
    ClosePass { closed, next_after }
}

/// When the wait of a pooled connection began. Pure.
fn waiting_since(connection: &CoreConnection) -> Instant {
    match connection.state {
        ConnectionState::OpenedAt(at) | ConnectionState::ReturnedAt(at) => at,
    }
}

/// Opens connections until `pool` holds `kept` of them. A new connection opens only when no
/// pooled one is free, so the held free ones are taken first; every connection taken here goes
/// back to the pool at the end. At most `kept` checkouts.
///
/// Errors: the first [`PoolError`] of a checkout; the connections taken so far go back to the pool.
async fn open_missing(
    pool: &Pool<CoreManager>,
    kept: NonZeroU32,
    timeouts: &Timeouts,
) -> Result<(), PoolError<ConnectError>> {
    let kept = usize_of_u32(kept.get());
    if pool.status().size >= kept {
        return Ok(());
    }
    let mut held: Vec<Object<CoreManager>> = Vec::with_capacity(kept);
    while pool.status().size < kept && held.len() < kept {
        held.push(pool.timeout_get(timeouts).await?);
    }
    drop(held);
    Ok(())
}

#[cfg(test)]
mod tests;
