//! The two values that let a statement run without a deadline.
//!
//! [`crate::db::PooledConnection::run_schema_change`] is the only run of the
//! core that has no deadline: a migration text or an index build can run for
//! as long as the table is large. It takes a [`SchemaChange`] and an
//! [`InstallLockHeld`]. Both have private fields and a constructor that is
//! visible only inside [`crate::broker::migrations`], so no other code can
//! build one.

use std::time::Duration;

use crate::db::{SqlScript, WorkDeadline};

/// A statement text of the embedded migration chain or of an exact-index
/// step. Built by the installer only.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SchemaChange<'a> {
    script: &'a SqlScript,
}

impl<'a> SchemaChange<'a> {
    pub(super) fn of(script: &'a SqlScript) -> SchemaChange<'a> {
        SchemaChange { script }
    }

    pub(crate) fn script(&self) -> &'a SqlScript {
        self.script
    }
}

/// Proof that this session holds the schema install lock. Built by the
/// install lock acquire only; its release consumes it.
///
/// It is also the only source of a deadline after a run with no deadline:
/// a schema change can outlast any deadline built before it, so the step of
/// the install that follows it starts a new unit of caller work
/// ([`InstallLockHeld::step_deadline`]).
#[derive(Debug)]
pub(crate) struct InstallLockHeld {
    caller_work_bound: Duration,
}

impl InstallLockHeld {
    /// The proof of a lock taken on a connection of a pool whose
    /// `pool_timeout_seconds` is `caller_work_bound`.
    pub(super) fn acquired(caller_work_bound: Duration) -> InstallLockHeld {
        InstallLockHeld { caller_work_bound }
    }

    /// The deadline of the next step of the install under the lock, from
    /// now: one unit of caller work. Reads the monotonic clock.
    pub(super) fn step_deadline(&self) -> WorkDeadline {
        WorkDeadline::caller_work(self.caller_work_bound)
    }

    /// The `pool_timeout_seconds` of the pool whose connection holds the
    /// lock: the bound of one unit of caller work of the installer.
    pub(super) fn caller_work_bound(&self) -> Duration {
        self.caller_work_bound
    }
}
