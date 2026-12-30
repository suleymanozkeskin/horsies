//! The interleaving explorer: it runs two or three production paths, each in
//! a session of its own, and walks the orders of their statements.
//!
//! - Each statement that a session's path sends through a
//!   [`perennial_core_db::db::PooledConnection`] stops at the session's step gate
//!   ([`perennial_core_db::db::step_gate`]). The explorer releases one statement at a
//!   time, then waits until every session is at a gate, has ended, or waits
//!   for a lock (an ungranted lock in `pg_locks`).
//! - When no session is at a gate and every running session waits for a
//!   lock, the explorer reads the wait-for graph of the sessions
//!   (`pg_blocking_pids`): a cycle is a finding, seen before the server's
//!   deadlock timeout breaks it.
//! - Each order runs on a fresh copy of the pair's database (the template that
//!   the pair's setup made) and ends with the pair's checks.
//! - The walk is depth-first over the explorer's choices, with a preemption
//!   bound and an optional freeze move (`walk`); the report says whether the
//!   walk ran every order.
//!
//! What the explorer does not see: statements that bypass the pooled
//! connection (a worker registration's raw client, the listener, the pool's
//! pings), statements of a task that the path spawns without passing the
//! gate on, and the statements inside one server function call (a step is
//! one client statement).
//!
//! A new pair (see `pairs`):
//! 1. A setup that writes the pair's starting state into a test database
//!    and keeps the plain values that the sessions need (ids, fences, begun
//!    wake-ups), never a pool or a connection.
//! 2. A [`Pair`]: each session opens its own pools on the URL that it gets
//!    and runs one production path; the checks read the order's database.
//! 3. `pairs::walk_plan` (bounds, timeout, order limit, end), then
//!    `database::WalkTemplate::seal` on the setup's database, then
//!    `walk_pair::walk_pair`; the test asserts on the report.
//! 4. The test returns at once when it does not run in the process of the
//!    walks (`pairs::OWN_PROCESS`): a span sink that another test installs
//!    changes the statements of a path.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;
use tokio_postgres::Client;

use perennial_core_db::db::step_gate::SessionIndex;

mod database;
mod order;
mod pairs;
mod report;
mod walk;
mod walk_pair;

use order::SessionEnd;

/// One statement that an order released, in release order: the session and
/// the static name of the statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Release {
    pub(super) session: SessionIndex,
    pub(super) statement: &'static str,
}

/// One pair (or triple) of production paths that the explorer walks. The
/// pair's setup made the template database before the walk; each session
/// path runs on a fresh copy of it.
trait Pair: Send + Sync + 'static {
    /// What one session's path returned.
    type Outcome: std::fmt::Debug + Send + 'static;

    /// The names of the sessions, in session order.
    fn session_names(&self) -> &'static [&'static str];

    /// The path of `session` on the database at `url`: it opens its own
    /// pools on `url` and runs the production path once.
    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Self::Outcome>;

    /// The checks after an order that ran every session: one text per failed
    /// check, with its subject and its cause. `observer` is a connection to
    /// the order's database; `releases` are the statements the order
    /// released, in release order.
    fn check<'a>(
        &'a self,
        observer: &'a Client,
        ends: &'a [SessionEnd<Self::Outcome>],
        releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>>;
}
