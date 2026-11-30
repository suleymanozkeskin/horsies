//! The two values that let a statement run without a deadline.
//!
//! [`crate::db::PooledConnection::run_schema_change`] is the only run of the
//! core that has no deadline: a migration text or an index build can run for
//! as long as the table is large. It takes a [`SchemaChange`] and an
//! [`InstallLockHeld`]. Both have private fields and a constructor that is
//! visible only inside [`crate::broker::migrations`], so no other code can
//! build one.

use crate::db::SqlScript;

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
#[derive(Debug)]
pub(crate) struct InstallLockHeld {
    _private: (),
}

impl InstallLockHeld {
    pub(super) fn acquired() -> InstallLockHeld {
        InstallLockHeld { _private: () }
    }
}
