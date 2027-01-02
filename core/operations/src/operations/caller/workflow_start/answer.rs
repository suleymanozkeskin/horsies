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

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::CallName;
use crate::operations::LostReplyRepair;
use crate::operations::{CallSite, StatementAccess};
use perennial_core_model::refusal::Failure;
pub use perennial_core_store::broker::caller_transaction::held_call::HeldCallAnswer;
use perennial_core_store::broker::outbox::HeldWriteError;
use perennial_core_store::workflow_engine::start_statement::inline::InlineStartError;
use perennial_core_store::workflow_engine::start_statement::StartLimitDisposition;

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
