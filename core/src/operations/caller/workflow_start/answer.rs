//! The answers of the workflow calls in the caller's transaction: a start that
//! is written there, and a call that is held; and the failure of each write.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::outbox::{DeferredCallRecord, HeldWriteError};
use crate::core::history::rerun::caller::{CallerTransactionId, OwedAtCommit};
use crate::core::history::rerun::CallerCommit;
use crate::operations::CallName;
use crate::operations::LostReplyRepair;
use crate::operations::{CallSite, StatementAccess};
use crate::refusal::{Failure, RefusalOf};
use crate::workflow_engine::start_statement::inline::InlineStartError;
use crate::workflow_engine::start_statement::StartLimitDisposition;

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

/// One run that a start wrote in the caller's transaction. It exists when, and
/// only when, that transaction commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrittenStart {
    pub workflow_run_id: Uuid,
    pub due_at: DateTime<Utc>,
    pub limit: StartLimitDisposition,
}

/// What a start in the caller's transaction answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerStartAnswer {
    /// Unkeyed, on the Perennial database: the run is written in the caller's
    /// transaction. `notice_routes`: the route notices that the commit makes
    /// due.
    Written {
        start: WrittenStart,
        notice_routes: Vec<i32>,
    },
    /// Keyed, or on a separate app database: applied after the commit.
    Held(HeldCallAnswer),
}

/// What a start batch in the caller's transaction answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerStartBatchAnswer {
    /// Every item unkeyed, on the Perennial database: the runs are written in the
    /// caller's transaction, in item order.
    Written {
        starts: Vec<WrittenStart>,
        notice_routes: Vec<i32>,
    },
    /// Keyed, or on a separate app database: applied after the commit.
    Held(HeldCallAnswer),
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

/// The failure of the inline write `error`, at the site `site` of the
/// statements on the caller's transaction.
pub(crate) fn inline_failure(error: InlineStartError, site: &CallSite) -> Failure {
    match error {
        InlineStartError::Start(start) => start.failure(site),
        InlineStartError::Statement(statement) => statement.failure(site),
    }
}
