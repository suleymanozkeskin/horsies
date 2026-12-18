//! The answer of a held workflow call in the caller's transaction, and the
//! failure of its write.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::{DeferredCallRecord, HeldWriteError};
use crate::core::history::rerun::caller::{CallerTransactionId, OwedAtCommit};
use crate::core::history::rerun::CallerCommit;
use crate::operations::CallName;
use crate::operations::LostReplyRepair;
use crate::operations::{CallSite, StatementAccess};
use crate::refusal::{Failure, RefusalOf};

/// Where a held call was written, and the record that `call_answer` reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldCallAnswer {
    /// Held in `horsies_caller_commands` on the horsies database. The relay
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
    /// relay notice of a row held on the horsies database (under the id of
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

/// The site of the statements on the caller's transaction.
pub(crate) fn transaction_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::CallerTransaction,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The failure of the held write `error`, at the site `site` of the
/// statements on the caller's transaction.
pub(crate) fn held_failure(error: HeldWriteError, site: &CallSite) -> Failure {
    match error {
        HeldWriteError::Start(start) => start.failure(site),
        HeldWriteError::Command(command) => command.failure(site),
        HeldWriteError::Statement(statement) => statement.failure(site),
    }
}
