//! Where a held call was written, and what the caller's transaction owes for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::DeferredCallRecord;
use crate::core::history::rerun::caller::{CallerTransactionId, OwedAtCommit};
use crate::core::history::rerun::CallerCommit;

/// Where a held call was written, and the record that `call_answer` reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldCallAnswer {
    /// Held in `perennial_caller_commands` on the Perennial database. The relay
    /// applies it after the caller commits; `caller_transaction_xid` is the id
    /// of the caller's transaction, for the commit watch.
    SameDatabase {
        call: DeferredCallRecord,
        caller_transaction_xid: i64,
    },
    /// Deferred into the outbox of a separate app database.
    AppOutbox { call: DeferredCallRecord },
}

impl HeldCallAnswer {
    /// The answer with what the caller's transaction owes at its commit: the
    /// relay notice of a row held on the Perennial database (under the id of
    /// the caller's transaction that the answer carries), nothing for an
    /// outbox row of a separate app database. Pure.
    pub(crate) fn with_owed_notices(self) -> CallerCommit<HeldCallAnswer> {
        let owed = match &self {
            Self::SameDatabase {
                caller_transaction_xid,
                ..
            } => OwedAtCommit::Notices(CallerTransactionId::from_i64(*caller_transaction_xid)),
            Self::AppOutbox { .. } => OwedAtCommit::Nothing,
        };
        CallerCommit::new(self, owed)
    }
}
