//! The rerun of a terminal task in a transaction that the caller owns, as a
//! command of the `_in` family (migration 1021).
//!
//! - The command id ([`CommandId`], a UUIDv7) is the id of the new task.
//! - The core builds two statements; the caller's driver runs them in the
//!   caller's transaction ([`crate::CallerTransaction`]). Nothing commits
//!   inside the call.
//!   1. [`RerunInRead`]: `horsies_rerun_in_read`, the write fence, the
//!      installation check and the source read.
//!   2. [`RerunInWrite`], decided from the read's row
//!      ([`RerunInRead::decide`]): `horsies_rerun_in` (the new task of an
//!      eligible source) or `horsies_rerun_in_refusal` (the recorded refusal
//!      of the source).
//! - Every answer of a statement is a row, so a refusal leaves the caller's
//!   transaction usable. A refusal that the statements know returns at the
//!   call ([`RerunInError::Refused`]); its answer is recorded, so the answer
//!   of the command ([`rerun_command_result`]) gives the same refusal after
//!   the caller's commit.
//! - A driver error of a statement is classified as a send's
//!   ([`crate::PostgresBroker::caller_statement_failure`]).
//!
//! The catalogs of this module ([`RerunInError`] with [`RerunInErrorCode`],
//! [`RerunApplied`], [`RerunRefused`]) are defined once here for every
//! client.

use std::fmt;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::client_family::{ClientFamily, RecordedFamily, UnknownStoredFamily};
use crate::broker::installation::InstallationId;
use crate::broker::release_line::{
    LineStage, ReleaseLine, ReleaseLineMigrationFailed, RELEASE_LINE,
};
use crate::broker::BrokerRefusalCause;
use crate::core::config::app_databases::{AppDatabaseName, AppDatabaseNotDeclared};
use crate::core::history::identity::keys::IdempotencyKeyError;
use crate::core::history::identity::uuid7::Uuid7Error;
use crate::core::history::reads::detail::TaskAbsenceReason;
use crate::core::task::send_in::{
    newer_line, not_yet_advanced_answer, statement_retry, CallerStatementFailure,
    CallerTransactionAfter, CommandId, CommandReadError, CommandResult, FoundInstallation,
    LineAdvanceSeen, LineFailureColumns, LineReadFailure, NotYetAdvancedAnswer, SendInHandleError,
    SendInRetry, TransactionNotUsableReason,
};
use crate::db::{ParameterType, Transience, TypedStatement};

use super::caller::{
    caller_transaction, CallerColumn, CallerCommit, CallerRow, CallerStatement, CallerType,
    OwedAtCommit, SqlStateCode, SqlStateOf, StatementValue, CALLER_TRANSACTION_COLUMN,
};
use super::operations::{NotEligibleReason, RegisteredTaskCodes, RerunCommand, RerunEnqueuePolicy};
use super::steps::{decide_rerun_source, RerunRefusal, SourceDecision, RERUN_READ_COLUMNS};

#[cfg(test)]
mod tests;

/// The applied answer of a rerun in the caller's transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RerunApplied {
    /// The rerun created the task `new_task_id` (the command id), a rerun of
    /// `source_task_id` in the chain rooted at `rerun_root_task_id`.
    Enqueued {
        new_task_id: Uuid,
        source_task_id: Uuid,
        rerun_root_task_id: Uuid,
    },
    /// The idempotency key holds the task `existing_task_id` with the same
    /// rerun command; the rerun created no task.
    KeyReplayed { existing_task_id: Uuid },
}

/// The most bytes of the detail of a refusal ([`RefusalDetail`]): the
/// bound of `horsies_command_answers.answer_detail` (the CHECK
/// `horsies_command_answers_answer_shape`).
pub const REFUSAL_DETAIL_MAX_BYTES: usize = 1024;

/// The mark at the end of a detail that [`RefusalDetail::of`] shortened.
const REFUSAL_DETAIL_TRUNCATION_MARK: &str = " [truncated]";

/// The detail of a refusal of the source that does not decode
/// ([`RerunRefused::SourceCorrupt`], [`RerunRefused::InputCorrupt`]): a text
/// with no control character, at most [`REFUSAL_DETAIL_MAX_BYTES`] bytes.
/// Only [`RefusalDetail::of`] and the read of a recorded answer build it.
/// Frozen.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RefusalDetail(String);

impl RefusalDetail {
    /// The detail of `text`: each control character written as `\u{..}`
    /// (a NUL can never reach the column), then cut at a character boundary
    /// and marked with ` [truncated]` when it is longer than
    /// [`REFUSAL_DETAIL_MAX_BYTES`]. Pure.
    pub fn of(text: &str) -> Self {
        let mut escaped = String::with_capacity(text.len());
        for character in text.chars() {
            match character.is_control() {
                true => escaped.push_str(&format!("\\u{{{:04x}}}", u32::from(character))),
                false => escaped.push(character),
            }
        }
        if escaped.len() <= REFUSAL_DETAIL_MAX_BYTES {
            return Self(escaped);
        }
        let mut end = REFUSAL_DETAIL_MAX_BYTES - REFUSAL_DETAIL_TRUNCATION_MARK.len();
        while !escaped.is_char_boundary(end) {
            end -= 1;
        }
        escaped.truncate(end);
        escaped.push_str(REFUSAL_DETAIL_TRUNCATION_MARK);
        Self(escaped)
    }

    /// The detail of a recorded answer, or `None` when the stored text
    /// breaks the rule of [`RefusalDetail::of`] (a control character, or
    /// more than [`REFUSAL_DETAIL_MAX_BYTES`] bytes). Pure.
    fn of_recorded(text: &str) -> Option<Self> {
        match text.len() <= REFUSAL_DETAIL_MAX_BYTES && !text.chars().any(char::is_control) {
            true => Some(Self(text.to_owned())),
            false => None,
        }
    }

    /// The text of the detail.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RefusalDetail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Why the source of a rerun stores no input envelope: the stored
/// disposition of its history row (the CHECK
/// `horsies_task_history_rerun_input_shape`), other than `INLINE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum InputDisposition {
    /// The input was over the bound of a retained input.
    OverBound,
    /// The retention policy of the send declined to keep the input.
    DeclinedByPolicy,
    /// The task can never be rerun, so its input was not kept.
    NeverEligible,
}

impl InputDisposition {
    /// The stored text of the disposition.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OverBound => "OVER_BOUND",
            Self::DeclinedByPolicy => "DECLINED_BY_POLICY",
            Self::NeverEligible => "NEVER_ELIGIBLE",
        }
    }

    /// The disposition of its stored text, or `None` for any other text
    /// (`INLINE` included). Pure.
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "OVER_BOUND" => Some(Self::OverBound),
            "DECLINED_BY_POLICY" => Some(Self::DeclinedByPolicy),
            "NEVER_ELIGIBLE" => Some(Self::NeverEligible),
            _ => None,
        }
    }
}

/// The refused answer of a rerun in the caller's transaction. The rerun
/// created no task and claimed no key. Each refusal names the source task
/// of the rerun (`source_task_id`). Each refusal but
/// [`RerunRefused::RetentionClassNotRegistered`] is recorded as the answer
/// of the command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RerunRefused {
    /// The source is live; its own lifecycle owns its retry.
    SourceLive { source_task_id: Uuid },
    /// No live or history record has the source; `reason` says whether
    /// retention can explain the absence.
    SourceAbsent {
        source_task_id: Uuid,
        reason: TaskAbsenceReason,
    },
    /// The history row of the source does not decode; `detail` names why.
    SourceCorrupt {
        source_task_id: Uuid,
        detail: RefusalDetail,
    },
    /// The source cannot be rerun.
    NotEligible {
        source_task_id: Uuid,
        reason: NotEligibleReason,
    },
    /// The source stores no input envelope; `disposition` is its stored
    /// reason.
    InputUnavailable {
        source_task_id: Uuid,
        disposition: InputDisposition,
    },
    /// The stored envelope, its input or its options fail their checks.
    InputCorrupt {
        source_task_id: Uuid,
        detail: RefusalDetail,
    },
    /// The idempotency key holds the task `owner_task_id` with another
    /// command (the source's own included: its fingerprint differs from its
    /// rerun's by lineage).
    KeyConflict {
        source_task_id: Uuid,
        owner_task_id: Uuid,
    },
    /// The database has no retention class `class_key` in the snapshot of the
    /// statement. Nothing is recorded, so the command id reads
    /// [`CommandResult::NotRecorded`]; a new transaction can rerun once the
    /// class is registered.
    RetentionClassNotRegistered {
        source_task_id: Uuid,
        class_key: String,
    },
}

impl fmt::Display for RerunRefused {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SourceLive { source_task_id } => {
                write!(formatter, "the source task {source_task_id} is live")
            }
            Self::SourceAbsent {
                source_task_id,
                reason,
            } => write!(
                formatter,
                "the source task {source_task_id} is absent ({})",
                reason.as_str()
            ),
            Self::SourceCorrupt {
                source_task_id,
                detail,
            } => write!(
                formatter,
                "the source task {source_task_id} does not decode: {detail}"
            ),
            Self::NotEligible {
                source_task_id,
                reason,
            } => write!(
                formatter,
                "the source task {source_task_id} cannot be rerun ({})",
                reason.as_str()
            ),
            Self::InputUnavailable {
                source_task_id,
                disposition,
            } => write!(
                formatter,
                "the source task {source_task_id} stores no input ({})",
                disposition.as_str()
            ),
            Self::InputCorrupt {
                source_task_id,
                detail,
            } => write!(
                formatter,
                "the stored input of the source task {source_task_id} does not decode: {detail}"
            ),
            Self::KeyConflict {
                source_task_id,
                owner_task_id,
            } => write!(
                formatter,
                "the idempotency key of the rerun of {source_task_id} holds task {owner_task_id} \
                 with another command"
            ),
            Self::RetentionClassNotRegistered {
                source_task_id,
                class_key,
            } => write!(
                formatter,
                "the database has no retention class {class_key:?} for the rerun of \
                 {source_task_id}: register the class first"
            ),
        }
    }
}

impl RerunRefused {
    /// The source task of the rerun that this refusal answers.
    pub fn source_task_id(&self) -> Uuid {
        match self {
            Self::SourceLive { source_task_id }
            | Self::SourceAbsent { source_task_id, .. }
            | Self::SourceCorrupt { source_task_id, .. }
            | Self::NotEligible { source_task_id, .. }
            | Self::InputUnavailable { source_task_id, .. }
            | Self::InputCorrupt { source_task_id, .. }
            | Self::KeyConflict { source_task_id, .. }
            | Self::RetentionClassNotRegistered { source_task_id, .. } => *source_task_id,
        }
    }

    /// The refusal of the source `source_task_id` of a rerun that the read
    /// decided. A stored disposition outside [`InputDisposition`] is a
    /// corrupt source. Pure.
    fn of_source(refusal: RerunRefusal, source_task_id: Uuid) -> Self {
        match refusal {
            RerunRefusal::SourceLive { .. } => Self::SourceLive { source_task_id },
            RerunRefusal::SourceAbsent { reason, .. } => Self::SourceAbsent {
                source_task_id,
                reason,
            },
            RerunRefusal::SourceCorrupt { detail, .. } => Self::SourceCorrupt {
                source_task_id,
                detail: RefusalDetail::of(&detail),
            },
            RerunRefusal::NotEligible { reason, .. } => Self::NotEligible {
                source_task_id,
                reason,
            },
            RerunRefusal::InputUnavailable { disposition, .. } => {
                match InputDisposition::parse(&disposition) {
                    Some(disposition) => Self::InputUnavailable {
                        source_task_id,
                        disposition,
                    },
                    None => Self::SourceCorrupt {
                        source_task_id,
                        detail: RefusalDetail::of(&format!(
                            "the stored input disposition {disposition:?} is not OVER_BOUND, \
                             DECLINED_BY_POLICY or NEVER_ELIGIBLE"
                        )),
                    },
                }
            }
            RerunRefusal::InputCorrupt { detail, .. } => Self::InputCorrupt {
                source_task_id,
                detail: RefusalDetail::of(&detail),
            },
        }
    }

    /// The answer and the detail of a refusal of the source, as
    /// `horsies_rerun_in_refusal` records them. Pure.
    ///
    /// # Panics
    ///
    /// For a key conflict or an unregistered class: the statement of the new
    /// task answers those, never the refusal statement. A defect of the
    /// caller.
    fn recorded_answer(&self) -> (&'static str, Option<String>) {
        match self {
            Self::SourceLive { .. } => ("SOURCE_LIVE", None),
            Self::SourceAbsent { reason, .. } => {
                ("SOURCE_ABSENT", Some(reason.as_str().to_owned()))
            }
            Self::SourceCorrupt { detail, .. } => {
                ("SOURCE_CORRUPT", Some(detail.as_str().to_owned()))
            }
            Self::NotEligible { reason, .. } => ("NOT_ELIGIBLE", Some(reason.as_str().to_owned())),
            Self::InputUnavailable { disposition, .. } => {
                ("INPUT_UNAVAILABLE", Some(disposition.as_str().to_owned()))
            }
            Self::InputCorrupt { detail, .. } => {
                ("INPUT_CORRUPT", Some(detail.as_str().to_owned()))
            }
            Self::KeyConflict { .. } | Self::RetentionClassNotRegistered { .. } => panic!(
                "the refusal {self:?} is not a refusal of the source: the refusal statement never \
                 records it"
            ),
        }
    }

    /// The state of the caller's transaction after this refusal at the call.
    /// Pure.
    pub fn transaction_after(&self) -> CallerTransactionAfter {
        match self {
            Self::RetentionClassNotRegistered { .. } => {
                CallerTransactionAfter::UsableNothingWritten
            }
            Self::SourceLive { .. }
            | Self::SourceAbsent { .. }
            | Self::SourceCorrupt { .. }
            | Self::NotEligible { .. }
            | Self::InputUnavailable { .. }
            | Self::InputCorrupt { .. }
            | Self::KeyConflict { .. } => CallerTransactionAfter::UsableAnswerWritten,
        }
    }

    /// Whether a rerun of the same source can succeed when it is tried again:
    /// a new rerun call, a new command id. The recorded answer of this
    /// command never changes. Pure.
    pub fn retry(&self) -> SendInRetry {
        match self {
            Self::SourceLive { .. } => SendInRetry::WhenCauseClears,
            Self::RetentionClassNotRegistered { .. } => SendInRetry::InNewTransaction,
            Self::SourceAbsent { .. }
            | Self::SourceCorrupt { .. }
            | Self::NotEligible { .. }
            | Self::InputUnavailable { .. }
            | Self::InputCorrupt { .. }
            | Self::KeyConflict { .. } => SendInRetry::Never,
        }
    }
}

/// The code of each class of a failed rerun in the caller's transaction. The
/// members that a send in the caller's transaction also has keep the text of
/// its `TaskSendInErrorCode` member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum RerunInErrorCode {
    /// The blocking form ran on a thread that runs an event loop or a tokio
    /// runtime.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// A check before any statement refused the rerun: the command id
    /// could not be minted. The text of the send's member of the same
    /// failure.
    ValidationFailed,
    /// The app declares no app database of the given name.
    AppDatabaseNotDeclared,
    /// The caller's connection cannot hold the statements.
    TransactionNotUsable,
    /// The app's own handle could not give what the rerun needs.
    HandleConnectFailed,
    /// The database admits a newer release line than this build's.
    ReleaseLineNewer,
    /// An advance away from this build's release line runs.
    ReleaseLineSuperseded,
    /// The database does not admit this build's release line yet.
    ReleaseLineNotYetAdvanced,
    /// An advance from a line below this build's release line stopped: the
    /// stored line records a migration of the advance that failed for good.
    ReleaseLineMigrationFailed,
    /// The statements ran on a horsies database of another installation.
    TransactionOnOtherDatabase,
    /// The statements refused the rerun: a refusal of the source, a key
    /// conflict, or a retention class that is not registered.
    Refused,
    /// The database was installed by another client family, or records none.
    ClientFamilyMismatch,
    /// The family row of the database holds a value that is not a client
    /// family.
    UnknownStoredFamily,
    /// The idempotency key of the rerun is not valid.
    IdempotencyKeyRefused,
    /// The stored retry list of the source names a custom code that the task
    /// does not declare.
    RetryCodeNotDeclared,
    /// The stored retry list of the source names a custom code of a task that
    /// the app does not register.
    TaskNotRegistered,
    /// The database of the caller's transaction has no reachable horsies
    /// schema.
    HorsiesSchemaMissing,
    /// A statement met a missing function or table, and the read of the
    /// stored release line failed.
    ReleaseLineNotRead,
    /// The caller's driver failed a statement.
    StatementFailed,
    /// A row does not fit its statement.
    RowRefused,
}

/// Why a rerun in the caller's transaction did not return `Queued`. `E` is
/// the error type of the caller's driver; `I` is the type of the command id
/// that a refusal carries (a client gives its own typed id through
/// [`RerunInError::map_command_id`]). Each variant states the caller's
/// transaction after it ([`RerunInError::transaction_after`]) and its retry
/// rule ([`RerunInError::retry`]).
#[derive(Debug, thiserror::Error)]
pub enum RerunInError<E, I = CommandId> {
    /// The blocking form ran on a thread that runs an event loop, and it
    /// needs the app's handle.
    #[error("the blocking rerun ran on a thread that runs an event loop; use the async form")]
    AsyncContext,
    /// The app declares no app database of the given name.
    #[error(transparent)]
    AppDatabaseNotDeclared(AppDatabaseNotDeclared),
    /// The caller's connection cannot hold the statements.
    #[error("the transaction of app database {database} cannot hold the rerun: {}", .reason.as_str())]
    TransactionNotUsable {
        database: AppDatabaseName,
        reason: TransactionNotUsableReason,
    },
    /// The app's own handle could not give the client family check and the
    /// installation id.
    #[error("the app's handle could not connect: {0}")]
    HandleConnectFailed(SendInHandleError),
    /// A check before any statement refused the rerun: the command id could
    /// not be minted (the clock of the id source is outside the UUIDv7
    /// range). The send in the caller's transaction gives the same variant
    /// for the same failure.
    #[error("the rerun was refused before any statement: {message}")]
    ValidationFailed {
        message: String,
        cause: BrokerRefusalCause,
    },
    /// The database admits a newer release line than this build's (`own_line`).
    #[error(
        "the database admits {stored}; this build of release line {own_line} cannot write there"
    )]
    ReleaseLineNewer {
        stored: LineStage,
        own_line: ReleaseLine,
        seen: LineAdvanceSeen,
    },
    /// An advance away from this build's release line (`own_line`) runs:
    /// `to_line` is the line of the advance.
    #[error(
        "an advance from release line {own_line} to {to_line} migrates; this build cannot write \
         there"
    )]
    ReleaseLineSuperseded {
        own_line: ReleaseLine,
        to_line: ReleaseLine,
        seen: LineAdvanceSeen,
    },
    /// The database does not admit this build's line yet.
    #[error("the database ({stored}) does not admit release line {own_line} yet")]
    ReleaseLineNotYetAdvanced {
        stored: LineStage,
        own_line: ReleaseLine,
    },
    /// An advance from a line below this build's line migrates, and the
    /// stored line records a migration of the advance that failed for good
    /// (`failed`). The statement wrote nothing. The same rerun is refused
    /// again until an operator fixes the cause and runs `horsies upgrade`
    /// with a build of the target line. The statement answers the record
    /// with the refusal, from the snapshot of the caller's statement: no
    /// other read runs.
    #[error("{failed}")]
    ReleaseLineMigrationFailed {
        failed: Box<ReleaseLineMigrationFailed>,
    },
    /// The statements ran on a horsies database of another installation
    /// than the app's handle.
    #[error(
        "the transaction of app database {database} runs on {found}, not on installation \
         {expected} of the app's handle"
    )]
    TransactionOnOtherDatabase {
        database: AppDatabaseName,
        expected: InstallationId,
        found: FoundInstallation,
    },
    /// The statements refused the rerun `command_id`. Every refusal but an
    /// unregistered retention class wrote only its answer, which the
    /// caller's commit records; an unregistered class wrote nothing, so the
    /// id reads [`CommandResult::NotRecorded`].
    #[error("rerun command {command_id} was refused: {refusal}")]
    Refused {
        command_id: I,
        refusal: RerunRefused,
    },
    /// The database was installed by another client family (`stored`), or
    /// records none.
    #[error("rerun refused: this database was installed by {stored}; this is the {} client", .own.as_str())]
    ClientFamilyMismatch {
        stored: RecordedFamily,
        own: ClientFamily,
    },
    /// The family row of the database holds a value that is not a client
    /// family: corrupt stored data.
    #[error("rerun refused: {0}")]
    UnknownStoredFamily(UnknownStoredFamily),
    /// The idempotency key of the rerun is not valid.
    #[error("the idempotency key of the rerun is refused: {0}")]
    IdempotencyKeyRefused(IdempotencyKeyError),
    /// The stored retry list of the source names the custom code
    /// `retry_code`, and the task `task_name` of the app does not declare it.
    #[error(
        "rerun refused: the stored retry list of task '{task_name}' names the code '{retry_code}', \
         which the task does not declare"
    )]
    RetryCodeNotDeclared {
        task_name: String,
        retry_code: String,
    },
    /// The stored retry list of the source names a custom code, and the app
    /// does not register the task `task_name`.
    #[error(
        "rerun refused: the app does not register task '{task_name}', so the custom codes of \
         its stored retry list cannot be checked"
    )]
    TaskNotRegistered { task_name: String },
    /// The database of the caller's transaction has no horsies schema, its
    /// schema is older than this build, or `search_path` does not reach it.
    #[error("the database of app database {database} has no horsies schema ({sql_state})")]
    HorsiesSchemaMissing {
        database: AppDatabaseName,
        sql_state: SqlStateCode,
    },
    /// A statement met a missing function or table (`sql_state`), and the
    /// read of the stored release line on the app's handle failed (`cause`).
    #[error(
        "a rerun statement on app database {database} met a missing function or table \
         ({sql_state}), and the release line read failed: {cause}"
    )]
    ReleaseLineNotRead {
        database: AppDatabaseName,
        sql_state: SqlStateCode,
        cause: LineReadFailure,
    },
    /// The caller's driver failed a statement.
    #[error("a rerun statement failed on app database {database}: {driver_error}")]
    StatementFailed {
        database: AppDatabaseName,
        sql_state: SqlStateOf,
        driver_error: E,
    },
    /// A row does not fit its statement: a defect of the adapter that read
    /// it, or of the statement.
    #[error(
        "a rerun statement on app database {database} returned a row it does not define: {detail}"
    )]
    RowRefused {
        database: AppDatabaseName,
        detail: String,
    },
}

impl<E, I> RerunInError<E, I> {
    /// The code of this error's class. Pure.
    pub fn code(&self) -> RerunInErrorCode {
        match self {
            Self::AsyncContext => RerunInErrorCode::AsyncContext,
            Self::AppDatabaseNotDeclared(_) => RerunInErrorCode::AppDatabaseNotDeclared,
            Self::TransactionNotUsable { .. } => RerunInErrorCode::TransactionNotUsable,
            Self::HandleConnectFailed(_) => RerunInErrorCode::HandleConnectFailed,
            Self::ValidationFailed { .. } => RerunInErrorCode::ValidationFailed,
            Self::ReleaseLineNewer { .. } => RerunInErrorCode::ReleaseLineNewer,
            Self::ReleaseLineSuperseded { .. } => RerunInErrorCode::ReleaseLineSuperseded,
            Self::ReleaseLineNotYetAdvanced { .. } => RerunInErrorCode::ReleaseLineNotYetAdvanced,
            Self::ReleaseLineMigrationFailed { .. } => RerunInErrorCode::ReleaseLineMigrationFailed,
            Self::TransactionOnOtherDatabase { .. } => RerunInErrorCode::TransactionOnOtherDatabase,
            Self::Refused { .. } => RerunInErrorCode::Refused,
            Self::ClientFamilyMismatch { .. } => RerunInErrorCode::ClientFamilyMismatch,
            Self::UnknownStoredFamily(_) => RerunInErrorCode::UnknownStoredFamily,
            Self::IdempotencyKeyRefused(_) => RerunInErrorCode::IdempotencyKeyRefused,
            Self::RetryCodeNotDeclared { .. } => RerunInErrorCode::RetryCodeNotDeclared,
            Self::TaskNotRegistered { .. } => RerunInErrorCode::TaskNotRegistered,
            Self::HorsiesSchemaMissing { .. } => RerunInErrorCode::HorsiesSchemaMissing,
            Self::ReleaseLineNotRead { .. } => RerunInErrorCode::ReleaseLineNotRead,
            Self::StatementFailed { .. } => RerunInErrorCode::StatementFailed,
            Self::RowRefused { .. } => RerunInErrorCode::RowRefused,
        }
    }

    /// The caller's transaction after this error. Pure.
    ///
    /// The checks of the read's row (the client family, the key, the codes of
    /// the stored retry list) end the rerun after the read, which writes
    /// nothing: the transaction is usable.
    pub fn transaction_after(&self) -> CallerTransactionAfter {
        match self {
            Self::AsyncContext
            | Self::AppDatabaseNotDeclared(_)
            | Self::TransactionNotUsable { .. }
            | Self::HandleConnectFailed(_)
            | Self::ValidationFailed { .. } => CallerTransactionAfter::Unchanged,
            Self::ReleaseLineNewer {
                seen: LineAdvanceSeen::FenceAnswered,
                ..
            }
            | Self::ReleaseLineSuperseded {
                seen: LineAdvanceSeen::FenceAnswered,
                ..
            }
            | Self::ReleaseLineNotYetAdvanced { .. }
            | Self::ReleaseLineMigrationFailed { .. }
            | Self::TransactionOnOtherDatabase { .. }
            | Self::ClientFamilyMismatch { .. }
            | Self::UnknownStoredFamily(_)
            | Self::IdempotencyKeyRefused(_)
            | Self::RetryCodeNotDeclared { .. }
            | Self::TaskNotRegistered { .. } => CallerTransactionAfter::UsableNothingWritten,
            Self::Refused { refusal, .. } => refusal.transaction_after(),
            Self::ReleaseLineNewer {
                seen: LineAdvanceSeen::MissingFunction { .. },
                ..
            }
            | Self::ReleaseLineSuperseded {
                seen: LineAdvanceSeen::MissingFunction { .. },
                ..
            }
            | Self::HorsiesSchemaMissing { .. }
            | Self::ReleaseLineNotRead { .. }
            | Self::StatementFailed { .. } => CallerTransactionAfter::Aborted,
            Self::RowRefused { .. } => CallerTransactionAfter::MayHaveWritten,
        }
    }

    /// Whether the rerun can succeed when it is tried again. Pure.
    pub fn retry(&self) -> SendInRetry {
        match self {
            Self::AsyncContext => SendInRetry::UseAsyncForm,
            Self::HandleConnectFailed(cause) => retry_of(cause.transience()),
            Self::ReleaseLineNotYetAdvanced { .. } => SendInRetry::AfterLineSettles,
            Self::Refused { refusal, .. } => refusal.retry(),
            Self::ReleaseLineNotRead { cause, .. } => retry_of(cause.transience()),
            Self::StatementFailed { sql_state, .. } => statement_retry(*sql_state),
            Self::AppDatabaseNotDeclared(_)
            | Self::TransactionNotUsable { .. }
            | Self::ValidationFailed { .. }
            | Self::ReleaseLineNewer { .. }
            | Self::ReleaseLineSuperseded { .. }
            | Self::ReleaseLineMigrationFailed { .. }
            | Self::TransactionOnOtherDatabase { .. }
            | Self::ClientFamilyMismatch { .. }
            | Self::UnknownStoredFamily(_)
            | Self::IdempotencyKeyRefused(_)
            | Self::RetryCodeNotDeclared { .. }
            | Self::TaskNotRegistered { .. }
            | Self::HorsiesSchemaMissing { .. }
            | Self::RowRefused { .. } => SendInRetry::Never,
        }
    }

    /// The same error with the command id of a refusal given as `typed`
    /// returns it (a client's typed command id). Every other variant
    /// carries no command id and is moved as it is. Pure.
    pub fn map_command_id<J>(self, typed: impl FnOnce(I) -> J) -> RerunInError<E, J> {
        match self {
            Self::Refused {
                command_id,
                refusal,
            } => RerunInError::Refused {
                command_id: typed(command_id),
                refusal,
            },
            Self::AsyncContext => RerunInError::AsyncContext,
            Self::AppDatabaseNotDeclared(refused) => RerunInError::AppDatabaseNotDeclared(refused),
            Self::TransactionNotUsable { database, reason } => {
                RerunInError::TransactionNotUsable { database, reason }
            }
            Self::HandleConnectFailed(cause) => RerunInError::HandleConnectFailed(cause),
            Self::ValidationFailed { message, cause } => {
                RerunInError::ValidationFailed { message, cause }
            }
            Self::ReleaseLineNewer {
                stored,
                own_line: own,
                seen,
            } => RerunInError::ReleaseLineNewer {
                stored,
                own_line: own,
                seen,
            },
            Self::ReleaseLineSuperseded {
                own_line: own,
                to_line,
                seen,
            } => RerunInError::ReleaseLineSuperseded {
                own_line: own,
                to_line,
                seen,
            },
            Self::ReleaseLineNotYetAdvanced {
                stored,
                own_line: own,
            } => RerunInError::ReleaseLineNotYetAdvanced {
                stored,
                own_line: own,
            },
            Self::ReleaseLineMigrationFailed { failed } => {
                RerunInError::ReleaseLineMigrationFailed { failed }
            }
            Self::TransactionOnOtherDatabase {
                database,
                expected,
                found,
            } => RerunInError::TransactionOnOtherDatabase {
                database,
                expected,
                found,
            },
            Self::ClientFamilyMismatch { stored, own } => {
                RerunInError::ClientFamilyMismatch { stored, own }
            }
            Self::UnknownStoredFamily(unknown) => RerunInError::UnknownStoredFamily(unknown),
            Self::IdempotencyKeyRefused(refused) => RerunInError::IdempotencyKeyRefused(refused),
            Self::RetryCodeNotDeclared {
                task_name,
                retry_code,
            } => RerunInError::RetryCodeNotDeclared {
                task_name,
                retry_code,
            },
            Self::TaskNotRegistered { task_name } => RerunInError::TaskNotRegistered { task_name },
            Self::HorsiesSchemaMissing {
                database,
                sql_state,
            } => RerunInError::HorsiesSchemaMissing {
                database,
                sql_state,
            },
            Self::ReleaseLineNotRead {
                database,
                sql_state,
                cause,
            } => RerunInError::ReleaseLineNotRead {
                database,
                sql_state,
                cause,
            },
            Self::StatementFailed {
                database,
                sql_state,
                driver_error,
            } => RerunInError::StatementFailed {
                database,
                sql_state,
                driver_error,
            },
            Self::RowRefused { database, detail } => RerunInError::RowRefused { database, detail },
        }
    }
}

impl<E> From<CallerStatementFailure<E>> for RerunInError<E> {
    fn from(failure: CallerStatementFailure<E>) -> Self {
        match failure {
            CallerStatementFailure::ReleaseLineNewer {
                stored,
                own_line: own,
                seen,
            } => Self::ReleaseLineNewer {
                stored,
                own_line: own,
                seen,
            },
            CallerStatementFailure::ReleaseLineSuperseded {
                own_line: own,
                to_line,
                seen,
            } => Self::ReleaseLineSuperseded {
                own_line: own,
                to_line,
                seen,
            },
            CallerStatementFailure::HorsiesSchemaMissing {
                database,
                sql_state,
            } => Self::HorsiesSchemaMissing {
                database,
                sql_state,
            },
            CallerStatementFailure::ReleaseLineNotRead {
                database,
                sql_state,
                cause,
            } => Self::ReleaseLineNotRead {
                database,
                sql_state,
                cause,
            },
            CallerStatementFailure::StatementFailed {
                database,
                sql_state,
                driver_error,
            } => Self::StatementFailed {
                database,
                sql_state,
                driver_error,
            },
        }
    }
}

impl<E> RerunInError<E> {
    /// The error of a command id that could not be minted, as a send names
    /// it ([`crate::TaskSendInError::ValidationFailed`] with the rule's
    /// text). Pure.
    pub fn of_mint_refused(refused: &Uuid7Error) -> Self {
        Self::ValidationFailed {
            message: format!("task identity mint failed: {refused}"),
            cause: BrokerRefusalCause::Check,
        }
    }
}

/// The retry rule of a cause that may clear or not. Pure.
fn retry_of(transience: Transience) -> SendInRetry {
    match transience {
        Transience::Transient => SendInRetry::WhenCauseClears,
        Transience::Permanent => SendInRetry::Never,
    }
}

/// `horsies_rerun_in_read` (migration 1021): the write fence, the
/// installation check and the source read. Parameters: the release line of
/// the build, the installation id of the caller's handle, the source task
/// id, the retention class key of the new task. The columns are
/// [`RERUN_IN_READ_COLUMNS`].
pub(crate) static RERUN_IN_READ: TypedStatement = TypedStatement::new(
    "rerun_in_read",
    "SELECT outcome, found_installation_id, stored_state, stored_settled_line, stored_target_line, \
            migration_failed_at, migration_failed_version, migration_failed_sqlstate, \
            migration_failure, class_registered, client_family, location, absence_reason, task_id, task_name, \
            queue_name, priority, max_retries, status, is_workflow_task, rerun_root_task_id, \
            attempt_archive_version, attempt_snapshot, attempt_snapshot_digest, \
            rerun_input_disposition, rerun_input_version, rerun_input_digest, \
            rerun_input_inline \
     FROM horsies_rerun_in_read($1, $2, $3, $4)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Text,
    ],
);

/// The columns of the answer of a statement of the `_in` family that ran
/// before the source columns of [`RERUN_IN_READ`]: outcome, found
/// installation, the stored line, the recorded migration failure.
const READ_ANSWER_COLUMNS: [CallerColumn; 9] = [
    column("outcome", CallerType::Text),
    column("found_installation_id", CallerType::Uuid),
    column("stored_state", CallerType::Text),
    column("stored_settled_line", CallerType::Int4),
    column("stored_target_line", CallerType::Int4),
    column("migration_failed_at", CallerType::Timestamptz),
    column("migration_failed_version", CallerType::Int8),
    column("migration_failed_sqlstate", CallerType::Text),
    column("migration_failure", CallerType::Text),
];

/// The columns of [`RERUN_IN_READ`], in the order of its row: the answer
/// columns, then the source columns of the rerun read.
pub(crate) static RERUN_IN_READ_COLUMNS: [CallerColumn; 28] = {
    let mut columns = [column("outcome", CallerType::Text); 28];
    let mut index = 0;
    while index < READ_ANSWER_COLUMNS.len() {
        columns[index] = READ_ANSWER_COLUMNS[index];
        index += 1;
    }
    while index < columns.len() {
        columns[index] = RERUN_READ_COLUMNS[index - READ_ANSWER_COLUMNS.len()];
        index += 1;
    }
    columns
};

/// `horsies_rerun_in` (migration 1021): the new task of an eligible source.
/// Parameters in order: the release line of the build, the installation id
/// of the caller's handle, the command id (the new task id), then the task
/// values of a rerun's write (`EligibleRerun::task_values`; the key window
/// in microseconds is made into the exact `interval`). The columns are
/// [`RERUN_IN_WRITE_COLUMNS`]: the row of the function, then the id of the
/// caller's transaction ([`CALLER_TRANSACTION_COLUMN`]), which the commit
/// watch of the app's handle needs for an `ENQUEUED` answer.
pub(crate) static RERUN_IN: TypedStatement = TypedStatement::new(
    "rerun_in",
    "SELECT outcome, subject_task_id, class_key, found_installation_id, stored_state, \
            stored_settled_line, stored_target_line, migration_failed_at, \
            migration_failed_version, migration_failed_sqlstate, migration_failure, \
            pg_current_xact_id_if_assigned()::text::bigint AS caller_transaction_id \
     FROM horsies_rerun_in(\
     $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, \
     $21, $22::bigint * interval '1 microsecond', $23, $24, $25)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Int4,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Bool,
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Timestamptz,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Int2,
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Bytea,
    ],
);

/// `horsies_rerun_in_refusal` (migration 1021): the recorded refusal of the
/// source. Parameters: the release line of the build, the installation id
/// of the caller's handle, the command id, the retention class key of the
/// rerun, the source task id, the answer, the detail. The columns are
/// [`RERUN_IN_WRITE_COLUMNS`]; a refusal writes no task, so its answer does
/// not read the id of the caller's transaction.
pub(crate) static RERUN_IN_REFUSAL: TypedStatement = TypedStatement::new(
    "rerun_in_refusal",
    "SELECT outcome, subject_task_id, class_key, found_installation_id, stored_state, \
            stored_settled_line, stored_target_line, migration_failed_at, \
            migration_failed_version, migration_failed_sqlstate, migration_failure, \
            pg_current_xact_id_if_assigned()::text::bigint AS caller_transaction_id \
     FROM horsies_rerun_in_refusal($1, $2, $3, $4, $5, $6, $7)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Text,
        ParameterType::Uuid,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

/// The columns of [`RERUN_IN`] and [`RERUN_IN_REFUSAL`], in the order of
/// their row.
pub(crate) static RERUN_IN_WRITE_COLUMNS: [CallerColumn; 12] = [
    column("outcome", CallerType::Text),
    column("subject_task_id", CallerType::Uuid),
    column("class_key", CallerType::Text),
    column("found_installation_id", CallerType::Uuid),
    column("stored_state", CallerType::Text),
    column("stored_settled_line", CallerType::Int4),
    column("stored_target_line", CallerType::Int4),
    column("migration_failed_at", CallerType::Timestamptz),
    column("migration_failed_version", CallerType::Int8),
    column("migration_failed_sqlstate", CallerType::Text),
    column("migration_failure", CallerType::Text),
    column(CALLER_TRANSACTION_COLUMN, CallerType::Int8),
];

const fn column(name: &'static str, value_type: CallerType) -> CallerColumn {
    CallerColumn { name, value_type }
}

/// What ends a rerun in the caller's transaction without `Queued`, as the
/// rows of its statements answer it, before the client names the app
/// database and the command id ([`RerunInStop::into_error`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RerunInStop {
    /// The statements refused the rerun.
    Refused(RerunRefused),
    /// `RELEASE_LINE_NEWER`, with the stored line of the row.
    ReleaseLineNewer { stored: LineStage },
    /// `RELEASE_LINE_SUPERSEDED`: the stored line of the row migrates from
    /// this build's line to `to_line`.
    ReleaseLineSuperseded { to_line: ReleaseLine },
    /// `RELEASE_LINE_NOT_YET_ADVANCED`, with the stored line of the row.
    ReleaseLineNotYetAdvanced { stored: LineStage },
    /// `RELEASE_LINE_NOT_YET_ADVANCED` whose row also records the failed
    /// migration of the advance that it names.
    ReleaseLineMigrationFailed {
        failed: Box<ReleaseLineMigrationFailed>,
    },
    /// `OTHER_INSTALLATION`: the database holds `found`, not `expected`.
    OtherInstallation {
        expected: InstallationId,
        found: FoundInstallation,
    },
    /// The database records another client family, or none.
    ClientFamilyMismatch {
        stored: RecordedFamily,
        own: ClientFamily,
    },
    /// The family row holds a value that is not a client family.
    UnknownStoredFamily(UnknownStoredFamily),
    /// The idempotency key is not valid.
    IdempotencyKeyRefused(IdempotencyKeyError),
    /// The stored retry list names a custom code that the task does not
    /// declare.
    RetryCodeNotDeclared {
        task_name: String,
        retry_code: String,
    },
    /// The stored retry list names a custom code of a task that the app does
    /// not register.
    TaskNotRegistered { task_name: String },
    /// A row is outside its function's contract: an unknown outcome, a
    /// column that its outcome does not set, or a column that does not fit
    /// the statement.
    RowRefused { detail: String },
}

impl RerunInStop {
    /// The rerun error of this stop of the command `command_id`, on the app
    /// database `database`. Pure.
    pub fn into_error<E>(
        self,
        database: AppDatabaseName,
        command_id: CommandId,
    ) -> RerunInError<E> {
        match self {
            Self::Refused(refusal) => RerunInError::Refused {
                command_id,
                refusal,
            },
            Self::ReleaseLineNewer { stored } => RerunInError::ReleaseLineNewer {
                stored,
                own_line: RELEASE_LINE,
                seen: LineAdvanceSeen::FenceAnswered,
            },
            Self::ReleaseLineSuperseded { to_line } => RerunInError::ReleaseLineSuperseded {
                own_line: RELEASE_LINE,
                to_line,
                seen: LineAdvanceSeen::FenceAnswered,
            },
            Self::ReleaseLineNotYetAdvanced { stored } => RerunInError::ReleaseLineNotYetAdvanced {
                stored,
                own_line: RELEASE_LINE,
            },
            Self::ReleaseLineMigrationFailed { failed } => {
                RerunInError::ReleaseLineMigrationFailed { failed }
            }
            Self::OtherInstallation { expected, found } => {
                RerunInError::TransactionOnOtherDatabase {
                    database,
                    expected,
                    found,
                }
            }
            Self::ClientFamilyMismatch { stored, own } => {
                RerunInError::ClientFamilyMismatch { stored, own }
            }
            Self::UnknownStoredFamily(unknown) => RerunInError::UnknownStoredFamily(unknown),
            Self::IdempotencyKeyRefused(refused) => RerunInError::IdempotencyKeyRefused(refused),
            Self::RetryCodeNotDeclared {
                task_name,
                retry_code,
            } => RerunInError::RetryCodeNotDeclared {
                task_name,
                retry_code,
            },
            Self::TaskNotRegistered { task_name } => RerunInError::TaskNotRegistered { task_name },
            Self::RowRefused { detail } => RerunInError::RowRefused { database, detail },
        }
    }
}

/// The first statement of one rerun in the caller's transaction, with what
/// the decision on its row needs: the command, the policy, the command id
/// and the installation id that the statements carry. Frozen once built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerunInRead {
    statement: CallerStatement,
    command: RerunCommand,
    policy: RerunEnqueuePolicy,
    command_id: CommandId,
    installation: InstallationId,
}

/// The read of the rerun `command` with `policy`, as the command
/// `command_id`, on the installation `installation` (the id that the app's
/// handle read). The release line is this build's. Pure.
pub fn rerun_in_read(
    command: &RerunCommand,
    policy: &RerunEnqueuePolicy,
    command_id: CommandId,
    installation: InstallationId,
) -> RerunInRead {
    let statement = CallerStatement::new(
        &RERUN_IN_READ,
        vec![
            StatementValue::Int4(RELEASE_LINE.as_sql()),
            StatementValue::Uuid(installation.as_uuid()),
            StatementValue::Uuid(command.source_task_id()),
            StatementValue::Text(policy.retention_class_key()),
        ],
        &RERUN_IN_READ_COLUMNS,
    )
    .expect("the read of a rerun in the caller's transaction declares its four parameters");
    RerunInRead {
        statement,
        command: command.clone(),
        policy: policy.clone(),
        command_id,
        installation,
    }
}

impl RerunInRead {
    /// The statement that the caller's driver runs first.
    pub fn statement(&self) -> &CallerStatement {
        &self.statement
    }

    /// The command id of the rerun: the id of the new task.
    pub fn command_id(&self) -> CommandId {
        self.command_id
    }

    /// The second statement of the rerun, decided from `row`, the one row
    /// that the caller's driver gave for [`RerunInRead::statement`]: the new
    /// task of an eligible source sent at `sent_at`, or the recorded refusal
    /// of the source. `codes` are the declared custom codes of the calling
    /// app's tasks; `own` is the family of the calling client. Pure.
    ///
    /// Errors: [`RerunInStop`] for an answer of the fence or the
    /// installation check, a check of the row that ends the rerun with
    /// nothing written (the client family, the class, the key, the codes),
    /// or a row outside the function's contract.
    pub fn decide(
        &self,
        row: &CallerRow,
        codes: &RegisteredTaskCodes,
        own: ClientFamily,
        sent_at: DateTime<Utc>,
    ) -> Result<RerunInWrite, RerunInStop> {
        let answer = AnswerColumns::read(&self.statement, row)?;
        match answer.outcome.as_str() {
            "SOURCE_READ" if answer.no_stored_line() && answer.no_found_installation() => {}
            "SOURCE_READ" => {
                return Err(row_refused(
                    "SOURCE_READ with a stored line or a found installation".to_owned(),
                ))
            }
            other => return Err(answer.fence_or_installation(other, self.installation)),
        }
        let decision = decide_rerun_source(
            &self.statement,
            row,
            &self.command,
            &self.policy,
            codes,
            own,
        )
        .map_err(|refused| row_refused(refused.to_string()))?;
        match decision {
            SourceDecision::Eligible(eligible) => {
                let mut values = vec![
                    StatementValue::Int4(RELEASE_LINE.as_sql()),
                    StatementValue::Uuid(self.installation.as_uuid()),
                    StatementValue::Uuid(self.command_id.as_uuid()),
                ];
                values.extend(eligible.task_values(&self.command, sent_at));
                let statement = CallerStatement::new(&RERUN_IN, values, &RERUN_IN_WRITE_COLUMNS)
                    .expect("the rerun values follow the declared parameters of its statement");
                Ok(RerunInWrite {
                    statement,
                    command_id: self.command_id,
                    installation: self.installation,
                    source_task_id: self.command.source_task_id(),
                    kind: RerunInWriteKind::Enqueue {
                        source_task_id: eligible.source_task_id(),
                        rerun_root_task_id: eligible.rerun_root_task_id(),
                    },
                })
            }
            SourceDecision::Refused(refusal) => Ok(self.refusal_write(RerunRefused::of_source(
                refusal,
                self.command.source_task_id(),
            ))),
            SourceDecision::ClassNotRegistered { class_key } => Err(RerunInStop::Refused(
                RerunRefused::RetentionClassNotRegistered {
                    source_task_id: self.command.source_task_id(),
                    class_key,
                },
            )),
            SourceDecision::ClientFamilyMismatch { stored, own } => {
                Err(RerunInStop::ClientFamilyMismatch { stored, own })
            }
            SourceDecision::UnknownStoredFamily(unknown) => {
                Err(RerunInStop::UnknownStoredFamily(unknown))
            }
            SourceDecision::IdempotencyKeyRefused(refused) => {
                Err(RerunInStop::IdempotencyKeyRefused(refused))
            }
            SourceDecision::RetryCodeNotDeclared {
                task_name,
                retry_code,
            } => Err(RerunInStop::RetryCodeNotDeclared {
                task_name,
                retry_code,
            }),
            SourceDecision::TaskNotRegistered { task_name } => {
                Err(RerunInStop::TaskNotRegistered { task_name })
            }
        }
    }

    /// The statement that records `refusal`, a refusal of the source. Pure.
    fn refusal_write(&self, refusal: RerunRefused) -> RerunInWrite {
        let (answer, detail) = refusal.recorded_answer();
        let statement = CallerStatement::new(
            &RERUN_IN_REFUSAL,
            vec![
                StatementValue::Int4(RELEASE_LINE.as_sql()),
                StatementValue::Uuid(self.installation.as_uuid()),
                StatementValue::Uuid(self.command_id.as_uuid()),
                StatementValue::Text(self.policy.retention_class_key()),
                StatementValue::Uuid(self.command.source_task_id()),
                StatementValue::Text(answer.to_owned()),
                detail.map_or(StatementValue::Null(CallerType::Text), StatementValue::Text),
            ],
            &RERUN_IN_WRITE_COLUMNS,
        )
        .expect("the refusal values follow the declared parameters of its statement");
        RerunInWrite {
            statement,
            command_id: self.command_id,
            installation: self.installation,
            source_task_id: self.command.source_task_id(),
            kind: RerunInWriteKind::Refusal(refusal),
        }
    }
}

/// Which write a rerun runs.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RerunInWriteKind {
    /// `horsies_rerun_in`: the new task of an eligible source, a rerun of
    /// `source_task_id` in the chain rooted at `rerun_root_task_id`.
    Enqueue {
        source_task_id: Uuid,
        rerun_root_task_id: Uuid,
    },
    /// `horsies_rerun_in_refusal`: the refusal of the source, recorded.
    Refusal(RerunRefused),
}

/// The second statement of one rerun in the caller's transaction. Frozen
/// once built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerunInWrite {
    statement: CallerStatement,
    command_id: CommandId,
    installation: InstallationId,
    /// The source task of the rerun.
    source_task_id: Uuid,
    kind: RerunInWriteKind,
}

impl RerunInWrite {
    /// The statement that the caller's driver runs second.
    pub fn statement(&self) -> &CallerStatement {
        &self.statement
    }

    /// The command id of the rerun.
    pub fn command_id(&self) -> CommandId {
        self.command_id
    }

    /// The answer of `row`, the one row that the caller's driver gave for
    /// [`RerunInWrite::statement`]: when the rerun is queued, the applied
    /// answer with what the caller's transaction owes at its commit (pass it
    /// to [`crate::PostgresBroker::watch_caller_commit`]; `ENQUEUED`: the
    /// notices of the new task, `KEY_REPLAYED`: nothing), else the
    /// [`RerunInStop`]. Pure.
    ///
    /// Each outcome sets only its own columns; a row with another shape, an
    /// outcome that the other write gives, or `ENQUEUED` with no transaction
    /// id (the statement wrote the task, so its transaction has one) is
    /// [`RerunInStop::RowRefused`].
    pub fn answer(&self, row: &CallerRow) -> Result<CallerCommit<RerunApplied>, RerunInStop> {
        let read = |name: &'static str| {
            row.value(&self.statement, name)
                .map_err(|refused| row_refused(refused.to_string()))
        };
        let transaction = caller_transaction(&self.statement, row)
            .map_err(|refused| row_refused(refused.to_string()))?;
        let answer = AnswerColumns::read(&self.statement, row)?;
        let subject = read("subject_task_id")?;
        let class_key = read("class_key")?;
        let plain = answer.no_stored_line() && answer.no_found_installation();
        match (
            answer.outcome.as_str(),
            &self.kind,
            subject,
            class_key,
            plain,
        ) {
            (
                "ENQUEUED",
                RerunInWriteKind::Enqueue {
                    source_task_id,
                    rerun_root_task_id,
                },
                StatementValue::Null(_),
                StatementValue::Null(_),
                true,
            ) => match transaction {
                Some(transaction) => Ok(CallerCommit::new(
                    RerunApplied::Enqueued {
                        new_task_id: self.command_id.as_uuid(),
                        source_task_id: *source_task_id,
                        rerun_root_task_id: *rerun_root_task_id,
                    },
                    OwedAtCommit::Notices(transaction),
                )),
                None => Err(row_refused(
                    "ENQUEUED with no transaction id: the statement wrote the task".to_owned(),
                )),
            },
            (
                "KEY_REPLAYED",
                RerunInWriteKind::Enqueue { .. },
                StatementValue::Uuid(existing),
                StatementValue::Null(_),
                true,
            ) => Ok(CallerCommit::new(
                RerunApplied::KeyReplayed {
                    existing_task_id: *existing,
                },
                OwedAtCommit::Nothing,
            )),
            (
                "REFUSED_KEY_CONFLICT",
                RerunInWriteKind::Enqueue { .. },
                StatementValue::Uuid(owner),
                StatementValue::Null(_),
                true,
            ) => Err(RerunInStop::Refused(RerunRefused::KeyConflict {
                source_task_id: self.source_task_id,
                owner_task_id: *owner,
            })),
            (
                "REFUSAL_RECORDED",
                RerunInWriteKind::Refusal(refusal),
                StatementValue::Null(_),
                StatementValue::Null(_),
                true,
            ) => Err(RerunInStop::Refused(refusal.clone())),
            (
                "REFUSED_RETENTION_CLASS_NOT_REGISTERED",
                _,
                StatementValue::Null(_),
                StatementValue::Text(class_key),
                true,
            ) => Err(RerunInStop::Refused(
                RerunRefused::RetentionClassNotRegistered {
                    source_task_id: self.source_task_id,
                    class_key: class_key.clone(),
                },
            )),
            (
                outcome @ ("RELEASE_LINE_NEWER"
                | "RELEASE_LINE_SUPERSEDED"
                | "RELEASE_LINE_NOT_YET_ADVANCED"
                | "OTHER_INSTALLATION"),
                _,
                StatementValue::Null(_),
                StatementValue::Null(_),
                _,
            ) => Err(answer.fence_or_installation(outcome, self.installation)),
            (other, kind, _, _, _) => Err(row_refused(format!(
                "outcome {other:?} of the {} write with columns the function does not set for it",
                match kind {
                    RerunInWriteKind::Enqueue { .. } => "rerun",
                    RerunInWriteKind::Refusal(_) => "refusal",
                }
            ))),
        }
    }
}

/// The answer columns of a row of a rerun statement: the outcome, the found
/// installation and the stored line.
struct AnswerColumns<'r> {
    outcome: String,
    found_installation_id: &'r StatementValue,
    stored_state: &'r StatementValue,
    stored_settled_line: &'r StatementValue,
    stored_target_line: &'r StatementValue,
    failure: LineFailureColumns<'r>,
}

impl<'r> AnswerColumns<'r> {
    fn read(statement: &CallerStatement, row: &'r CallerRow) -> Result<Self, RerunInStop> {
        let value = |name: &'static str| {
            row.value(statement, name)
                .map_err(|refused| row_refused(refused.to_string()))
        };
        let StatementValue::Text(outcome) = value("outcome")? else {
            return Err(row_refused("the row has no outcome".to_owned()));
        };
        Ok(Self {
            outcome: outcome.clone(),
            found_installation_id: value("found_installation_id")?,
            stored_state: value("stored_state")?,
            stored_settled_line: value("stored_settled_line")?,
            stored_target_line: value("stored_target_line")?,
            failure: LineFailureColumns::read(statement, row)
                .map_err(|refused| row_refused(refused.to_string()))?,
        })
    }

    /// Whether the line columns and the failure columns are all NULL.
    fn no_stored_line(&self) -> bool {
        [
            self.stored_state,
            self.stored_settled_line,
            self.stored_target_line,
        ]
        .iter()
        .all(|value| matches!(value, StatementValue::Null(_)))
            && self.failure.is_absent()
    }

    /// Whether the found installation is NULL.
    fn no_found_installation(&self) -> bool {
        matches!(self.found_installation_id, StatementValue::Null(_))
    }

    /// The stored line of a line answer. Pure.
    fn stored_line(&self) -> Result<LineStage, RerunInStop> {
        let state = match self.stored_state {
            StatementValue::Text(state) => Some(state.as_str()),
            _ => None,
        };
        let line = |value: &StatementValue| match value {
            StatementValue::Int4(line) => Some(*line),
            _ => None,
        };
        LineStage::decode_nullable(
            state,
            line(self.stored_settled_line),
            line(self.stored_target_line),
        )
        .map_err(row_refused)
    }

    /// The stop of the answer `RELEASE_LINE_NOT_YET_ADVANCED`: the refusal,
    /// or the recorded failure of the advance that it names. Pure.
    fn not_yet_advanced(&self) -> RerunInStop {
        let stored = match self.stored_line() {
            Ok(stored) => stored,
            Err(refused) => return refused,
        };
        let recorded = match self.failure.recorded() {
            Ok(recorded) => recorded,
            Err(detail) => return row_refused(detail),
        };
        match not_yet_advanced_answer(stored, recorded) {
            Ok(NotYetAdvancedAnswer::Stands { stored }) => {
                RerunInStop::ReleaseLineNotYetAdvanced { stored }
            }
            Ok(NotYetAdvancedAnswer::MigrationFailed(failed)) => {
                RerunInStop::ReleaseLineMigrationFailed { failed }
            }
            Err(detail) => row_refused(detail),
        }
    }

    /// The stop of an answer of the fence or of the installation check:
    /// `outcome` with the columns of this row; `expected` is the installation
    /// id that the statement carried. Pure.
    fn fence_or_installation(&self, outcome: &str, expected: InstallationId) -> RerunInStop {
        if outcome != "RELEASE_LINE_NOT_YET_ADVANCED" && !self.failure.is_absent() {
            return row_refused(format!(
                "outcome {outcome:?} with a recorded migration failure, which only \
                 RELEASE_LINE_NOT_YET_ADVANCED carries"
            ));
        }
        match (outcome, self.no_found_installation(), self.no_stored_line()) {
            ("RELEASE_LINE_NEWER", true, _) => match self.stored_line() {
                Ok(stored) => match newer_line(stored) {
                    Ok(stored) => RerunInStop::ReleaseLineNewer { stored },
                    Err(detail) => row_refused(detail),
                },
                Err(refused) => refused,
            },
            ("RELEASE_LINE_SUPERSEDED", true, _) => match self.stored_line() {
                Ok(LineStage::Migrating { from, to }) if from == RELEASE_LINE => {
                    RerunInStop::ReleaseLineSuperseded { to_line: to }
                }
                Ok(other) => row_refused(format!(
                    "RELEASE_LINE_SUPERSEDED with the stored line {other}, not a migration from \
                     release line {RELEASE_LINE}"
                )),
                Err(refused) => refused,
            },
            ("RELEASE_LINE_NOT_YET_ADVANCED", true, _) => self.not_yet_advanced(),
            ("OTHER_INSTALLATION", _, true) => {
                other_installation(expected, self.found_installation_id)
            }
            (other, _, _) => row_refused(format!(
                "outcome {other:?} with columns the function does not set for it"
            )),
        }
    }
}

/// The answer `OTHER_INSTALLATION` with the found id `found` (NULL: no row).
/// A found id equal to `expected` contradicts the outcome. Pure.
fn other_installation(expected: InstallationId, found: &StatementValue) -> RerunInStop {
    match found {
        StatementValue::Uuid(id) if InstallationId::from_uuid(*id) == expected => row_refused(
            "OTHER_INSTALLATION names the installation id that the statement sent".to_owned(),
        ),
        StatementValue::Uuid(id) => RerunInStop::OtherInstallation {
            expected,
            found: FoundInstallation::Recorded(InstallationId::from_uuid(*id)),
        },
        StatementValue::Null(_) => RerunInStop::OtherInstallation {
            expected,
            found: FoundInstallation::NotRecorded,
        },
        other => row_refused(format!(
            "found_installation_id holds {:?}",
            other.caller_type()
        )),
    }
}

fn row_refused(detail: String) -> RerunInStop {
    RerunInStop::RowRefused { detail }
}

/// What `horsies_rerun_command_result` found for one command id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedRerunCommand {
    /// An unexpired answer row.
    Answer {
        command_kind: String,
        answer: String,
        subject_task_id: Option<Uuid>,
        answer_detail: Option<String>,
        source_task_id: Option<Uuid>,
    },
    /// No answer row, and a live or history task holds the id, with its
    /// lineage (both `None` for a task that is not a rerun).
    Task {
        rerun_of_task_id: Option<Uuid>,
        rerun_root_task_id: Option<Uuid>,
    },
    /// No source holds the id.
    NotRecorded,
}

/// The rerun answer of what the read found for `command_id`. Pure.
///
/// Errors: [`CommandReadError::AnswerUnreadable`] for an answer row of
/// another command kind, an unknown answer or detail, an answer without its
/// subject task, or a task that is not a rerun. A rerun records no answer for
/// a retention class that is not registered, so this read never gives
/// [`RerunRefused::RetentionClassNotRegistered`].
pub fn rerun_command_result(
    command_id: CommandId,
    recorded: RecordedRerunCommand,
) -> Result<CommandResult<RerunApplied, RerunRefused>, CommandReadError> {
    let unreadable = |detail: String| CommandReadError::AnswerUnreadable { command_id, detail };
    match recorded {
        RecordedRerunCommand::NotRecorded => Ok(CommandResult::NotRecorded),
        RecordedRerunCommand::Task {
            rerun_of_task_id: Some(source_task_id),
            rerun_root_task_id: Some(rerun_root_task_id),
        } => Ok(CommandResult::Applied(RerunApplied::Enqueued {
            new_task_id: command_id.as_uuid(),
            source_task_id,
            rerun_root_task_id,
        })),
        RecordedRerunCommand::Task { .. } => Err(unreadable(
            "the task of the command id is not a rerun: it has no lineage".to_owned(),
        )),
        RecordedRerunCommand::Answer {
            command_kind,
            answer,
            subject_task_id,
            answer_detail,
            source_task_id,
        } => match (command_kind.as_str(), source_task_id) {
            ("TASK_RERUN", Some(source)) => {
                rerun_answer(&answer, source, subject_task_id, answer_detail.as_deref()).ok_or_else(
                    || {
                        unreadable(format!(
                    "answer {answer:?} of kind TASK_RERUN with the subject {subject_task_id:?} \
                     and the detail {answer_detail:?}"
                ))
                    },
                )
            }
            (kind, _) => Err(unreadable(format!(
                "answer {answer:?} of kind {kind:?} with columns that no rerun answer has"
            ))),
        },
    }
}

/// The rerun answer of the recorded `answer` of the rerun of `source`, with
/// its `subject` (the task of the key, for a key answer) and `detail`, or
/// `None` when the row is no rerun answer. Pure.
fn rerun_answer(
    answer: &str,
    source: Uuid,
    subject: Option<Uuid>,
    detail: Option<&str>,
) -> Option<CommandResult<RerunApplied, RerunRefused>> {
    let refused = |refusal: RerunRefused| Some(CommandResult::Refused(refusal));
    match (answer, subject, detail) {
        ("KEY_REPLAYED", Some(existing_task_id), None) => {
            Some(CommandResult::Applied(RerunApplied::KeyReplayed {
                existing_task_id,
            }))
        }
        ("KEY_CONFLICT", Some(owner_task_id), None) => refused(RerunRefused::KeyConflict {
            source_task_id: source,
            owner_task_id,
        }),
        ("SOURCE_LIVE", None, None) => refused(RerunRefused::SourceLive {
            source_task_id: source,
        }),
        ("SOURCE_ABSENT", None, Some(reason)) => {
            TaskAbsenceReason::parse(reason).ok().and_then(|reason| {
                refused(RerunRefused::SourceAbsent {
                    source_task_id: source,
                    reason,
                })
            })
        }
        ("NOT_ELIGIBLE", None, Some(reason)) => {
            NotEligibleReason::parse(reason).and_then(|reason| {
                refused(RerunRefused::NotEligible {
                    source_task_id: source,
                    reason,
                })
            })
        }
        ("SOURCE_CORRUPT", None, Some(detail)) => {
            RefusalDetail::of_recorded(detail).and_then(|detail| {
                refused(RerunRefused::SourceCorrupt {
                    source_task_id: source,
                    detail,
                })
            })
        }
        ("INPUT_UNAVAILABLE", None, Some(disposition)) => InputDisposition::parse(disposition)
            .and_then(|disposition| {
                refused(RerunRefused::InputUnavailable {
                    source_task_id: source,
                    disposition,
                })
            }),
        ("INPUT_CORRUPT", None, Some(detail)) => {
            RefusalDetail::of_recorded(detail).and_then(|detail| {
                refused(RerunRefused::InputCorrupt {
                    source_task_id: source,
                    detail,
                })
            })
        }
        _ => None,
    }
}
