//! The notice slot of a pooled connection.
//!
//! - A commit waits for synchronous replication when the server names a
//!   synchronous standby. A cancel request during that wait ends the wait,
//!   and the server answers the statement with success after a `WARNING`:
//!   the transaction committed on the primary and may not be on a standby.
//! - The driver task of each pooled connection reads every notice
//!   ([`ConnectionNotices::record`]) before it forwards the next backend
//!   message. The server sends the warning before the reply of the same
//!   statement, so the mark exists when the reply reaches the client.
//! - The client clears the slot before it sends a statement and reads it
//!   after the reply. A connection runs one statement at a time, so a mark
//!   belongs to the statement that is read. A statement with a follower
//!   (`PooledConnection::query_with_follower`) is read after both, so the
//!   commit of a follower must wait for no standby: then a mark belongs to
//!   the statement. A read can write WAL (it prunes a page), and a
//!   `pg_notify` gives its transaction an id at the commit; such a commit
//!   waits. So a follower sets `synchronous_commit` off for its own
//!   transaction.
//! - The slot is one fixed-size value per connection. Other notices are
//!   logged at debug level and not kept.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio_postgres::error::{DbError, Severity};

const LOG_TARGET: &str = "perennial.db";

/// The PostgreSQL function that waits for synchronous replication at
/// commit. Each of its warnings means that the wait ended before a standby
/// confirmed the commit, and the transaction committed on the primary. The
/// server sends the function name in the notice's routine field, which is
/// not translated by `lc_messages`. The warning of a cancel request has no
/// SQLSTATE of its own (`01000`), so the routine identifies it.
pub(crate) const SYNC_REPLICATION_WAIT_ROUTINE: &str = "SyncRepWaitForLSN";

/// What the server warned about the statement in flight on one connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoticeSlot {
    /// No warning that changes the meaning of the reply.
    NoWarning,
    /// The server cancelled the wait for synchronous replication: the
    /// statement committed on the primary and may not be on a standby.
    ReplicationWaitCancelled,
}

/// What one notice means for the slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoticeKind {
    /// A warning of the synchronous replication wait.
    ReplicationWaitCancelled,
    /// Any other notice: logged, not kept.
    Other,
}

/// The kind of a notice with the untranslated `severity` and the `routine`
/// field of the server. Pure.
pub(crate) fn notice_kind(severity: Option<Severity>, routine: Option<&str>) -> NoticeKind {
    match (severity, routine) {
        (Some(Severity::Warning), Some(SYNC_REPLICATION_WAIT_ROUTINE)) => {
            NoticeKind::ReplicationWaitCancelled
        }
        (
            Some(
                Severity::Warning
                | Severity::Panic
                | Severity::Fatal
                | Severity::Error
                | Severity::Notice
                | Severity::Debug
                | Severity::Info
                | Severity::Log,
            )
            | None,
            _,
        ) => NoticeKind::Other,
    }
}

/// The notice slot of one connection, shared by its driver task (the writer)
/// and its pooled connection (the reader). Release/Acquire ordering on the
/// atomic flag orders the driver's write before the client's read: the reply
/// passes through the driver after the write.
#[derive(Clone, Debug)]
pub(crate) struct ConnectionNotices {
    replication_wait_cancelled: Arc<AtomicBool>,
}

impl ConnectionNotices {
    /// An empty slot.
    pub(crate) fn new() -> ConnectionNotices {
        ConnectionNotices {
            replication_wait_cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Empties the slot. The client runs it before it sends a statement.
    pub(crate) fn clear(&self) {
        self.write(NoticeSlot::NoWarning);
    }

    /// The slot as the last statement left it. The client reads it after the
    /// reply.
    pub(crate) fn read(&self) -> NoticeSlot {
        if self.replication_wait_cancelled.load(Ordering::Acquire) {
            NoticeSlot::ReplicationWaitCancelled
        } else {
            NoticeSlot::NoWarning
        }
    }

    /// Keeps the mark of `notice` when it is a replication-wait warning, and
    /// logs any other notice at debug level. The driver task runs it before
    /// it polls the connection again.
    pub(crate) fn record(&self, notice: &DbError) {
        match notice_kind(notice.parsed_severity(), notice.routine()) {
            NoticeKind::ReplicationWaitCancelled => {
                self.write(NoticeSlot::ReplicationWaitCancelled);
            }
            NoticeKind::Other => {
                tracing::debug!(
                    target: LOG_TARGET,
                    severity = notice.severity(),
                    sqlstate = notice.code().code(),
                    "a database notice: {}",
                    notice.message(),
                );
            }
        }
    }

    /// Writes `value` into the slot atomically without taking a mutex.
    fn write(&self, value: NoticeSlot) {
        let cancelled = match value {
            NoticeSlot::NoWarning => false,
            NoticeSlot::ReplicationWaitCancelled => true,
        };
        self.replication_wait_cancelled
            .store(cancelled, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_warning_of_the_replication_wait_is_kept() {
        assert_eq!(
            notice_kind(Some(Severity::Warning), Some(SYNC_REPLICATION_WAIT_ROUTINE)),
            NoticeKind::ReplicationWaitCancelled,
        );
    }

    #[test]
    fn connection_notices_clear_and_read_are_lock_free_and_zero_alloc() {
        let notices = ConnectionNotices::new();
        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        for _ in 0..100 {
            notices.clear();
            assert_eq!(notices.read(), NoticeSlot::NoWarning);
            notices.write(NoticeSlot::ReplicationWaitCancelled);
            assert_eq!(notices.read(), NoticeSlot::ReplicationWaitCancelled);
        }
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(after - before, 0);
        // Guard against regressing back to Arc<Mutex<NoticeSlot>> (larger than AtomicBool).
        assert_eq!(
            std::mem::size_of_val(&*notices.replication_wait_cancelled),
            std::mem::size_of::<AtomicBool>(),
        );
    }

    #[test]
    fn every_other_notice_is_not_kept() {
        for (severity, routine) in [
            (Some(Severity::Warning), Some("exec_stmt_raise")),
            (Some(Severity::Warning), None),
            (Some(Severity::Notice), Some(SYNC_REPLICATION_WAIT_ROUTINE)),
            (Some(Severity::Info), Some(SYNC_REPLICATION_WAIT_ROUTINE)),
            (None, Some(SYNC_REPLICATION_WAIT_ROUTINE)),
        ] {
            assert_eq!(
                notice_kind(severity, routine),
                NoticeKind::Other,
                "{severity:?} {routine:?}",
            );
        }
    }

    #[test]
    fn a_new_slot_holds_no_warning() {
        assert_eq!(ConnectionNotices::new().read(), NoticeSlot::NoWarning);
    }

    /// The driver's copy and the connection's copy are one slot: a mark
    /// written by the driver is read by the connection, and clearing it
    /// before the next statement empties it for both.
    #[test]
    fn a_mark_is_read_after_the_reply_and_cleared_before_the_next_statement() {
        let connection = ConnectionNotices::new();
        let driver = connection.clone();
        driver.write(NoticeSlot::ReplicationWaitCancelled);
        assert_eq!(connection.read(), NoticeSlot::ReplicationWaitCancelled);
        connection.clear();
        assert_eq!(connection.read(), NoticeSlot::NoWarning);
        assert_eq!(driver.read(), NoticeSlot::NoWarning);
    }
}
