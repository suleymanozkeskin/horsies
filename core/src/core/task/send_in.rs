//! The send of a task in a transaction that the caller owns
//! (`horsies_send_in`, migration 1019), and the answers of commands
//! (`horsies_command_result`).
//!
//! - A send in the caller's transaction is a command. Its id
//!   ([`CommandId`], a UUIDv7) is the id of the task that it creates.
//! - The core builds one statement ([`SEND_IN`]); the caller's driver runs
//!   it in the caller's transaction ([`crate::CallerTransaction`]). Nothing
//!   commits inside the call: the command commits or rolls back with the
//!   caller's own writes.
//! - The statement proves the release line (the write fence) and the
//!   installation of the caller's handle before it writes. Every answer is
//!   a row, so a refusal leaves the caller's transaction usable
//!   ([`send_in_answer`]).
//! - A statement that finds another installation id
//!   ([`SendInRefusal::OtherInstallation`]) wrote nothing. The client then
//!   asks the app's handle to read its own id again
//!   ([`crate::PostgresBroker::recheck_installation`]): when the handle's
//!   database holds the found id (an installation reset after the handle
//!   read its id), the client runs the statement once more, on that id, in
//!   the same caller's transaction. A second refusal is final.
//! - A driver error of the statement is classified by its SQLSTATE
//!   ([`classify_send_in_failure`]): a missing function or table is
//!   [`TaskSendInError::HorsiesSchemaMissing`], or
//!   [`TaskSendInError::ReleaseLineNewer`] or
//!   [`TaskSendInError::ReleaseLineSuperseded`] when the database moved past
//!   this build's line, or [`TaskSendInError::ReleaseLineNotRead`] when the
//!   read of the stored line failed.
//! - The answer of a command is read later, after the caller's commit
//!   ([`CommandResult`]). A command that has not committed, rolled back,
//!   wrote nothing, or outlived its retention is
//!   [`CommandResult::NotRecorded`].
//!
//! The catalogs of this module ([`TaskSendInError`] with
//! [`TaskSendInErrorCode`], [`CommandResult`], [`TaskSendApplied`],
//! [`TaskSendRefused`], [`CommandReadError`] with [`CommandReadHandleError`]
//! and [`CommandReadErrorCode`], [`TransactionNotUsableReason`]) are defined
//! once here for every client.

use std::fmt;

use chrono::{DateTime, Utc};
use uuid::{Uuid, Version};

use crate::broker::installation::{InstallationId, InstallationQueryFailure};
use crate::broker::pools::PoolSettingsError;
use crate::broker::release_line::MigrationFailure;
use crate::broker::release_line::{
    missing_function_verdict, LineStage, MissingFunctionVerdict, PastLine, ReleaseLine,
    ReleaseLineMigrationFailed, RELEASE_LINE,
};
use crate::broker::{BrokerError, BrokerRefusalCause};
use crate::core::config::app_databases::{AppDatabaseName, AppDatabaseNotDeclared};
use crate::core::history::errors::HISTORY_LEAF_MISSING_SQLSTATE;
use crate::core::history::identity::uuid7::{mint_task_id, Uuid7Error};
use crate::core::history::rerun::caller::{
    caller_transaction, CallerColumn, CallerRow, CallerRowRefused, CallerStatement, CallerType,
    OwedAtCommit, SqlStateCode, SqlStateOf, StatementValue, CALLER_TRANSACTION_COLUMN,
};
use crate::db::{
    sqlstate_subject, ParameterType, SqlStateSubject, StatementFailure, Transience, TypedStatement,
};

#[cfg(test)]
mod tests;

/// The id of one command: a UUIDv7. For a task send it is the id of the
/// task that the command creates. Its text form is the canonical UUID text
/// (lowercase, hyphenated). Frozen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CommandId(Uuid);

/// Why a value is not a command id. Names the rule, never the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CommandIdInvalid {
    /// The text does not read as a UUID.
    #[error("a command id is the text of a UUID")]
    NotAUuid,
    /// The text reads as a UUID, and it is not the canonical text: 36
    /// lowercase characters, hyphenated.
    #[error("a command id is the canonical UUID text: lowercase and hyphenated")]
    NotCanonical,
    /// The UUID is not of version 7.
    #[error("a command id is a UUID of version 7; this one is of version {version}")]
    NotVersion7 { version: usize },
}

impl CommandId {
    /// A new command id from the process's UUIDv7 generator.
    ///
    /// Errors: [`Uuid7Error`] when the generator cannot mint (its clock
    /// went past the UUIDv7 range).
    pub fn mint() -> Result<Self, Uuid7Error> {
        mint_task_id().map(Self)
    }

    /// The command id `id`.
    ///
    /// Errors: [`CommandIdInvalid::NotVersion7`] for a UUID of another
    /// version.
    pub fn of_uuid(id: Uuid) -> Result<Self, CommandIdInvalid> {
        match id.get_version() {
            Some(Version::SortRand) => Ok(Self(id)),
            _ => Err(CommandIdInvalid::NotVersion7 {
                version: id.get_version_num(),
            }),
        }
    }

    /// The command id of its text form.
    ///
    /// Errors: [`CommandIdInvalid`] for a text that is not the canonical
    /// text of a UUIDv7.
    pub fn parse(text: &str) -> Result<Self, CommandIdInvalid> {
        let id = Uuid::try_parse(text).map_err(|_| CommandIdInvalid::NotAUuid)?;
        if id.hyphenated().to_string() != text {
            return Err(CommandIdInvalid::NotCanonical);
        }
        Self::of_uuid(id)
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for CommandId {
    /// The canonical UUID text.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0.hyphenated())
    }
}

/// The applied answer of a task send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskSendApplied {
    /// The send created the task `task_id` (the command id).
    Enqueued { task_id: Uuid },
    /// The idempotency key holds the task `task_id` with the same command;
    /// the send created no task.
    KeyReplayed { task_id: Uuid },
}

/// The refused answer of a task send. The send created no task and claimed
/// no key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskSendRefused {
    /// The idempotency key holds the task `holder_task_id` with another
    /// command. A send in the caller's transaction records this answer.
    KeyConflict { holder_task_id: Uuid },
    /// The database has no retention class `class_key` in the snapshot of
    /// the statement. A send in the caller's transaction records no answer
    /// for it, so the command id stays unused: a new transaction can send
    /// the same command once the class is registered (the schema install of
    /// the app's handle registers the classes of the app's config). Under
    /// `REPEATABLE READ` or `SERIALIZABLE` the snapshot is the caller's
    /// transaction's: a class registered after it is not seen.
    RetentionClassNotRegistered { class_key: String },
}

impl fmt::Display for TaskSendRefused {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyConflict { holder_task_id } => write!(
                formatter,
                "the idempotency key holds task {holder_task_id} with another command"
            ),
            Self::RetentionClassNotRegistered { class_key } => write!(
                formatter,
                "the database has no retention class {class_key:?}: register the class first"
            ),
        }
    }
}

/// The answer of one command. `A` is the applied answer and `R` the refused
/// answer of the command's kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandResult<A, R> {
    /// The command was applied.
    Applied(A),
    /// The command was refused; it wrote nothing but its answer.
    Refused(R),
    /// The command is committed and not yet applied. Only a command recorded
    /// in a database apart from the horsies database has this state; a
    /// command whose statement ran in the horsies database never has it.
    Pending,
    /// No record of the command: its transaction has not committed, it
    /// rolled back, the command wrote nothing (a retention class that is not
    /// registered), or the answer is past its retention.
    NotRecorded,
}

/// The installation that the statement found in the database of the
/// caller's transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoundInstallation {
    /// The database holds another installation id.
    Recorded(InstallationId),
    /// The database holds no installation row (it was deleted outside
    /// horsies).
    NotRecorded,
}

impl fmt::Display for FoundInstallation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recorded(id) => write!(formatter, "installation {id}"),
            Self::NotRecorded => write!(formatter, "no recorded installation"),
        }
    }
}

/// How a send in the caller's transaction learned that the database moved
/// past this build's release line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineAdvanceSeen {
    /// The write fence of the statement answered; the statement wrote
    /// nothing and the caller's transaction is usable.
    FenceAnswered,
    /// The statement met a missing function or table (`sql_state`), and a
    /// read of the stored line on the app's handle found the advance. The
    /// server aborted the caller's transaction.
    MissingFunction { sql_state: SqlStateCode },
}

/// Why a caller's connection cannot hold the statement. Each client checks
/// the reasons that its connection types can show, before any statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum TransactionNotUsableReason {
    /// The connection has no open transaction: a statement would start one
    /// that the caller may never commit.
    NoOpenTransaction,
    /// The transaction failed; the server refuses every statement until a
    /// rollback.
    FailedTransaction,
    /// The connection runs each statement in its own transaction.
    Autocommit,
    /// The connection does not tell whether it runs in autocommit.
    AutocommitNotReadable,
    /// The connection is closed.
    NotConnected,
    /// The connection is not a PostgreSQL connection.
    NotPostgresql,
    /// The driver returns result values in binary form, which the reader of
    /// the row does not read.
    ResultNotText,
}

impl TransactionNotUsableReason {
    /// The wire text, as the clients name the reason.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoOpenTransaction => "NO_OPEN_TRANSACTION",
            Self::FailedTransaction => "FAILED_TRANSACTION",
            Self::Autocommit => "AUTOCOMMIT",
            Self::AutocommitNotReadable => "AUTOCOMMIT_NOT_READABLE",
            Self::NotConnected => "NOT_CONNECTED",
            Self::NotPostgresql => "NOT_POSTGRESQL",
            Self::ResultNotText => "RESULT_NOT_TEXT",
        }
    }
}

/// Why the app's own handle could not give what a send in the caller's
/// transaction needs: the client family check and the installation id of
/// the horsies database. Nothing was sent.
#[derive(Debug, thiserror::Error)]
pub enum SendInHandleError {
    /// The app's handle could not be opened
    /// ([`crate::handle::CoreConnection::broker`]): its connection settings
    /// were refused. The open runs no statement; a server that does not
    /// answer fails the first statement instead (`SchemaInstall`,
    /// `ClientFamily`). Retry as [`BrokerError::is_retryable`] says.
    #[error("the app's handle could not be opened: {0}")]
    Connect(BrokerError),
    /// The client family check failed: another family, an unknown stored
    /// family, or a failed read ([`BrokerError::is_retryable`]).
    #[error("the client family check failed: {0}")]
    ClientFamily(BrokerError),
    /// The read of the installation id failed: the first read of the
    /// handle, or the second read after the statement found another id
    /// ([`crate::PostgresBroker::recheck_installation`]; that statement
    /// wrote nothing).
    #[error("the installation id read failed: {0}")]
    InstallationRead(InstallationQueryFailure),
    /// The horsies database holds no installation row.
    #[error("the horsies database records no installation id")]
    InstallationNotRecorded,
    /// The horsies database has no installation table: the schema is not
    /// installed, or it is older than this build.
    #[error("the horsies database has no installation table")]
    NoInstallationTable,
    /// The schema install of the app's handle failed
    /// ([`crate::broker::PostgresBroker::ensure_schema_initialized`]; a handle
    /// of schema mode `MIGRATE_AND_VALIDATE` installs before the first send,
    /// as a plain send does). Retry as [`BrokerError::is_retryable`] says.
    #[error("the schema install of the app's handle failed: {0}")]
    SchemaInstall(BrokerError),
}

impl SendInHandleError {
    /// Whether the cause may clear, so a repeat can succeed.
    pub fn transience(&self) -> Transience {
        match self {
            Self::Connect(error) | Self::ClientFamily(error) | Self::SchemaInstall(error) => {
                match error.is_retryable() {
                    true => Transience::Transient,
                    false => Transience::Permanent,
                }
            }
            Self::InstallationRead(failure) => failure.transience(),
            Self::InstallationNotRecorded | Self::NoInstallationTable => Transience::Permanent,
        }
    }
}

/// What the caller's transaction is after a send in it failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum CallerTransactionAfter {
    /// No statement ran: the transaction is as it was.
    Unchanged,
    /// The statement ran and wrote nothing; the transaction is usable.
    UsableNothingWritten,
    /// The statement wrote only the refused answer (a key conflict); the
    /// transaction is usable. A commit records the refusal; a rollback
    /// removes it.
    UsableAnswerWritten,
    /// The server aborted the transaction, or its connection is gone: roll
    /// it back.
    Aborted,
    /// The row did not fit the statement: the statement may have written.
    /// Roll the transaction back.
    MayHaveWritten,
}

/// Whether a send in the caller's transaction can succeed when it is tried
/// again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum SendInRetry {
    /// The same send meets the same refusal.
    Never,
    /// The blocking form cannot run on this thread; the async form can.
    UseAsyncForm,
    /// The cause may clear; the same send can succeed later.
    WhenCauseClears,
    /// The database admits a newer line, or runs the advance migrations: the
    /// send can succeed after the line settles.
    AfterLineSettles,
    /// The send can succeed in a new transaction once its cause is fixed:
    /// the retention class of the send is registered. The statement wrote
    /// nothing; send again in a new transaction.
    InNewTransaction,
    /// A serialization failure or a deadlock (SQLSTATE class `40`), a lost
    /// connection (class `08`), a server shutdown (`57P01`, `57P02`,
    /// `57P03`), an answer of the server for its own state (`25006`, a
    /// server that takes no writes during a failover; `25P03`; `58030`), or
    /// a driver that reports its connection gone with no SQLSTATE: roll
    /// back and run the whole transaction again. After `25006`, close that
    /// connection first (do not return it to the pool): a pool keeps it, and
    /// the retry must reach the horsies primary. A transaction that the
    /// caller opened `READ ONLY`, or one on a replica, meets `25006` at
    /// every retry.
    WholeTransaction,
    /// The retry rule of the caller's driver for this SQLSTATE.
    DriverRule,
}

/// The code of each class of a failed send in the caller's transaction. The
/// first four members have the text of the `TaskSendErrorCode` member of
/// the same failure of a plain send.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum TaskSendInErrorCode {
    /// Sends are suppressed in this process.
    SendSuppressed,
    /// The blocking form ran on a thread that runs an event loop or a tokio
    /// runtime.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// The arguments, the encoding, the options or the key were refused.
    ValidationFailed,
    /// The serialized input is over `payload.reject_bytes`.
    PayloadTooLarge,
    /// The app declares no app database of the given name.
    AppDatabaseNotDeclared,
    /// The caller's connection cannot hold the statement.
    TransactionNotUsable,
    /// The app's own handle could not give what the send needs.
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
    /// The statement ran on a horsies database of another installation.
    TransactionOnOtherDatabase,
    /// The statement refused the command: a key conflict, or a retention
    /// class that is not registered.
    Refused,
    /// The database of the caller's transaction has no reachable horsies
    /// schema.
    HorsiesSchemaMissing,
    /// The statement met a missing function or table, and the read of the
    /// stored release line failed.
    ReleaseLineNotRead,
    /// The caller's driver failed the statement.
    StatementFailed,
    /// The row does not fit the statement.
    RowRefused,
}

/// Why a send in the caller's transaction did not return `Queued`. `E` is
/// the error type of the caller's driver; `I` is the type of the command id
/// that a refusal carries (a client gives its own typed id through
/// [`TaskSendInError::map_command_id`]). Each variant states the caller's
/// transaction after it ([`TaskSendInError::transaction_after`]) and its
/// retry rule ([`TaskSendInError::retry`]).
#[derive(Debug, thiserror::Error)]
pub enum TaskSendInError<E, I = CommandId> {
    /// Sends are suppressed in this process (the import phase, `check`,
    /// `HORSIES_SUPPRESS_SENDS=1`).
    #[error("sends are suppressed in this process")]
    Suppressed,
    /// The blocking form ran on a thread that runs an event loop or a tokio
    /// runtime, and it needs the app's handle.
    #[error("the blocking send ran on a thread that runs an event loop; use the async form")]
    AsyncContext,
    /// The arguments, the encoding, the options or the key were refused.
    #[error("the send was refused before any statement: {message}")]
    ValidationFailed {
        message: String,
        cause: BrokerRefusalCause,
    },
    /// The serialized input is over `payload.reject_bytes`.
    #[error("the payload has {size_bytes} bytes; the limit is {limit_bytes}")]
    PayloadTooLarge { size_bytes: u64, limit_bytes: u64 },
    /// The app declares no app database of the given name.
    #[error(transparent)]
    AppDatabaseNotDeclared(AppDatabaseNotDeclared),
    /// The caller's connection cannot hold the statement.
    #[error("the transaction of app database {database} cannot hold the send: {}", .reason.as_str())]
    TransactionNotUsable {
        database: AppDatabaseName,
        reason: TransactionNotUsableReason,
    },
    /// The app's own handle could not give the client family check and the
    /// installation id. After a statement that found another installation
    /// id, the second read of the handle's id failed: that statement wrote
    /// nothing, and the transaction is usable.
    #[error("the app's handle could not connect: {0}")]
    HandleConnectFailed(SendInHandleError),
    /// The database admits a newer release line than this build's (`own_line`).
    /// `stored` is the stored line as the statement or the handle read it.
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
    /// The database does not admit this build's line yet: the line of this
    /// build is newer, no line has settled, or the advance migrations run.
    #[error("the database ({stored}) does not admit release line {own_line} yet")]
    ReleaseLineNotYetAdvanced {
        stored: LineStage,
        own_line: ReleaseLine,
    },
    /// An advance from a line below this build's line migrates, and the
    /// stored line records a migration of the advance that failed for good
    /// (`failed`: the lines of the advance, the migration, its SQLSTATE and
    /// text, and the time of the record). The statement wrote nothing. The
    /// same send is refused again until an operator fixes the cause and runs
    /// `horsies upgrade` with a build of the target line. The statement
    /// answers the record with the refusal, from the snapshot of the
    /// caller's statement: no other read runs.
    #[error("{failed}")]
    ReleaseLineMigrationFailed {
        failed: Box<ReleaseLineMigrationFailed>,
    },
    /// The statement ran on a horsies database of another installation than
    /// the app's handle: after the statement, the handle read its own id
    /// again, and its database does not hold `found`. A statement that found
    /// the id of an installation reset that came after the handle read its
    /// id ran once more on the new id and ends here only when that second
    /// statement also found another id (a second reset).
    #[error(
        "the transaction of app database {database} runs on {found}, not on installation \
         {expected} of the app's handle"
    )]
    TransactionOnOtherDatabase {
        database: AppDatabaseName,
        expected: InstallationId,
        found: FoundInstallation,
    },
    /// The statement refused the command `command_id`. A key conflict
    /// wrote only its answer, which the caller's commit records and
    /// [`crate::PostgresBroker::read_command`] reads by `command_id`; a
    /// retention class that is not registered wrote nothing, so the id reads
    /// [`CommandResult::NotRecorded`].
    #[error("command {command_id} was refused: {refusal}")]
    Refused {
        command_id: I,
        refusal: TaskSendRefused,
    },
    /// The database of the caller's transaction has no horsies schema, its
    /// schema is older than this build, or `search_path` does not reach it.
    #[error("the database of app database {database} has no horsies schema ({sql_state})")]
    HorsiesSchemaMissing {
        database: AppDatabaseName,
        sql_state: SqlStateCode,
    },
    /// The statement met a missing function or table (`sql_state`), and the
    /// read of the stored release line on the app's handle failed
    /// (`cause`): whether the database has no horsies schema or moved past
    /// this build's line is not known. The server aborted the caller's
    /// transaction. A read that waits behind a line transition (the settle
    /// of an advance holds the line row) ends here at the handle's caller
    /// deadline.
    #[error(
        "the send statement on app database {database} met a missing function or table \
         ({sql_state}), and the release line read failed: {cause}"
    )]
    ReleaseLineNotRead {
        database: AppDatabaseName,
        sql_state: SqlStateCode,
        cause: LineReadFailure,
    },
    /// The caller's driver failed the statement.
    #[error("the send statement failed on app database {database}: {driver_error}")]
    StatementFailed {
        database: AppDatabaseName,
        sql_state: SqlStateOf,
        driver_error: E,
    },
    /// The row does not fit the statement: a defect of the adapter that
    /// read it, or of the statement.
    #[error(
        "the send statement on app database {database} returned a row it does not define: {detail}"
    )]
    RowRefused {
        database: AppDatabaseName,
        detail: String,
    },
}

impl<E, I> TaskSendInError<E, I> {
    /// The code of this error's class. Pure.
    pub fn code(&self) -> TaskSendInErrorCode {
        match self {
            Self::Suppressed => TaskSendInErrorCode::SendSuppressed,
            Self::AsyncContext => TaskSendInErrorCode::AsyncContext,
            Self::ValidationFailed { .. } => TaskSendInErrorCode::ValidationFailed,
            Self::PayloadTooLarge { .. } => TaskSendInErrorCode::PayloadTooLarge,
            Self::AppDatabaseNotDeclared(_) => TaskSendInErrorCode::AppDatabaseNotDeclared,
            Self::TransactionNotUsable { .. } => TaskSendInErrorCode::TransactionNotUsable,
            Self::HandleConnectFailed(_) => TaskSendInErrorCode::HandleConnectFailed,
            Self::ReleaseLineNewer { .. } => TaskSendInErrorCode::ReleaseLineNewer,
            Self::ReleaseLineSuperseded { .. } => TaskSendInErrorCode::ReleaseLineSuperseded,
            Self::ReleaseLineNotYetAdvanced { .. } => {
                TaskSendInErrorCode::ReleaseLineNotYetAdvanced
            }
            Self::ReleaseLineMigrationFailed { .. } => {
                TaskSendInErrorCode::ReleaseLineMigrationFailed
            }
            Self::TransactionOnOtherDatabase { .. } => {
                TaskSendInErrorCode::TransactionOnOtherDatabase
            }
            Self::Refused { .. } => TaskSendInErrorCode::Refused,
            Self::HorsiesSchemaMissing { .. } => TaskSendInErrorCode::HorsiesSchemaMissing,
            Self::ReleaseLineNotRead { .. } => TaskSendInErrorCode::ReleaseLineNotRead,
            Self::StatementFailed { .. } => TaskSendInErrorCode::StatementFailed,
            Self::RowRefused { .. } => TaskSendInErrorCode::RowRefused,
        }
    }

    /// The caller's transaction after this error. Pure.
    pub fn transaction_after(&self) -> CallerTransactionAfter {
        match self {
            Self::Suppressed
            | Self::AsyncContext
            | Self::ValidationFailed { .. }
            | Self::PayloadTooLarge { .. }
            | Self::AppDatabaseNotDeclared(_)
            | Self::TransactionNotUsable { .. }
            | Self::HandleConnectFailed(_) => CallerTransactionAfter::Unchanged,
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
            | Self::TransactionOnOtherDatabase { .. } => {
                CallerTransactionAfter::UsableNothingWritten
            }
            Self::Refused {
                refusal: TaskSendRefused::KeyConflict { .. },
                ..
            } => CallerTransactionAfter::UsableAnswerWritten,
            Self::Refused {
                refusal: TaskSendRefused::RetentionClassNotRegistered { .. },
                ..
            } => CallerTransactionAfter::UsableNothingWritten,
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

    /// Whether the send can succeed when it is tried again. Pure.
    pub fn retry(&self) -> SendInRetry {
        match self {
            Self::AsyncContext => SendInRetry::UseAsyncForm,
            Self::HandleConnectFailed(cause) => match cause.transience() {
                Transience::Transient => SendInRetry::WhenCauseClears,
                Transience::Permanent => SendInRetry::Never,
            },
            Self::ReleaseLineNotYetAdvanced { .. } => SendInRetry::AfterLineSettles,
            Self::Refused {
                refusal: TaskSendRefused::RetentionClassNotRegistered { .. },
                ..
            } => SendInRetry::InNewTransaction,
            Self::ReleaseLineNotRead { cause, .. } => match cause.transience() {
                Transience::Transient => SendInRetry::WhenCauseClears,
                Transience::Permanent => SendInRetry::Never,
            },
            Self::StatementFailed { sql_state, .. } => statement_retry(*sql_state),
            Self::Suppressed
            | Self::ValidationFailed { .. }
            | Self::PayloadTooLarge { .. }
            | Self::AppDatabaseNotDeclared(_)
            | Self::TransactionNotUsable { .. }
            | Self::ReleaseLineNewer { .. }
            | Self::ReleaseLineSuperseded { .. }
            | Self::ReleaseLineMigrationFailed { .. }
            | Self::TransactionOnOtherDatabase { .. }
            | Self::Refused {
                refusal: TaskSendRefused::KeyConflict { .. },
                ..
            }
            | Self::HorsiesSchemaMissing { .. }
            | Self::RowRefused { .. } => SendInRetry::Never,
        }
    }

    /// The same error with the command id of a refusal given as `typed`
    /// returns it (a client's typed command id). Every other variant
    /// carries no command id and is moved as it is. Pure.
    pub fn map_command_id<J>(self, typed: impl FnOnce(I) -> J) -> TaskSendInError<E, J> {
        match self {
            Self::Refused {
                command_id,
                refusal,
            } => TaskSendInError::Refused {
                command_id: typed(command_id),
                refusal,
            },
            Self::Suppressed => TaskSendInError::Suppressed,
            Self::AsyncContext => TaskSendInError::AsyncContext,
            Self::ValidationFailed { message, cause } => {
                TaskSendInError::ValidationFailed { message, cause }
            }
            Self::PayloadTooLarge {
                size_bytes,
                limit_bytes,
            } => TaskSendInError::PayloadTooLarge {
                size_bytes,
                limit_bytes,
            },
            Self::AppDatabaseNotDeclared(refused) => {
                TaskSendInError::AppDatabaseNotDeclared(refused)
            }
            Self::TransactionNotUsable { database, reason } => {
                TaskSendInError::TransactionNotUsable { database, reason }
            }
            Self::HandleConnectFailed(cause) => TaskSendInError::HandleConnectFailed(cause),
            Self::ReleaseLineNewer {
                stored,
                own_line: own,
                seen,
            } => TaskSendInError::ReleaseLineNewer {
                stored,
                own_line: own,
                seen,
            },
            Self::ReleaseLineSuperseded {
                own_line: own,
                to_line,
                seen,
            } => TaskSendInError::ReleaseLineSuperseded {
                own_line: own,
                to_line,
                seen,
            },
            Self::ReleaseLineNotYetAdvanced {
                stored,
                own_line: own,
            } => TaskSendInError::ReleaseLineNotYetAdvanced {
                stored,
                own_line: own,
            },
            Self::ReleaseLineMigrationFailed { failed } => {
                TaskSendInError::ReleaseLineMigrationFailed { failed }
            }
            Self::TransactionOnOtherDatabase {
                database,
                expected,
                found,
            } => TaskSendInError::TransactionOnOtherDatabase {
                database,
                expected,
                found,
            },
            Self::HorsiesSchemaMissing {
                database,
                sql_state,
            } => TaskSendInError::HorsiesSchemaMissing {
                database,
                sql_state,
            },
            Self::ReleaseLineNotRead {
                database,
                sql_state,
                cause,
            } => TaskSendInError::ReleaseLineNotRead {
                database,
                sql_state,
                cause,
            },
            Self::StatementFailed {
                database,
                sql_state,
                driver_error,
            } => TaskSendInError::StatementFailed {
                database,
                sql_state,
                driver_error,
            },
            Self::RowRefused { database, detail } => {
                TaskSendInError::RowRefused { database, detail }
            }
        }
    }
}

/// The class of a driver error of a statement in the caller's transaction,
/// after the line read that a missing function or table needs
/// ([`crate::PostgresBroker::caller_statement_failure`]). One class for every
/// command kind: a send ([`TaskSendInError`]) and a rerun
/// ([`crate::RerunInError`]) take it through `From`. The server aborted the
/// caller's transaction in every case.
#[derive(Debug)]
pub enum CallerStatementFailure<E> {
    /// A missing function or table, and the database is at a line above
    /// this build's line (`own_line`): `stored` is the stage that the read
    /// found.
    ReleaseLineNewer {
        stored: LineStage,
        own_line: ReleaseLine,
        seen: LineAdvanceSeen,
    },
    /// A missing function or table, and an advance away from this build's
    /// line (`own_line`) migrates: `to_line` is its target.
    ReleaseLineSuperseded {
        own_line: ReleaseLine,
        to_line: ReleaseLine,
        seen: LineAdvanceSeen,
    },
    /// A missing function or table, and the stored line did not move past
    /// this build's line.
    HorsiesSchemaMissing {
        database: AppDatabaseName,
        sql_state: SqlStateCode,
    },
    /// A missing function or table, and the read of the stored line failed.
    ReleaseLineNotRead {
        database: AppDatabaseName,
        sql_state: SqlStateCode,
        cause: LineReadFailure,
    },
    /// Any other driver error.
    StatementFailed {
        database: AppDatabaseName,
        sql_state: SqlStateOf,
        driver_error: E,
    },
}

impl<E> From<CallerStatementFailure<E>> for TaskSendInError<E> {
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

/// Why the stored release line could not be read after the statement met a
/// missing function or table.
#[derive(Debug, thiserror::Error)]
pub enum LineReadFailure {
    /// The app's handle was closed, and its pools could not be opened
    /// again: the connection settings were refused. Not retryable.
    #[error("the app's handle could not connect: {0}")]
    PoolsNotReopened(PoolSettingsError),
    /// The read failed or ran past the caller deadline of the handle's main
    /// pool ([`LineReadFailure::transience`]).
    #[error("the release line read failed: {0}")]
    ReadFailed(StatementFailure),
    /// The stored line does not decode: a defect of the stored row or of the
    /// reader. Not retryable.
    #[error("the stored release line does not decode: {detail}")]
    LineUnreadable { detail: String },
}

impl LineReadFailure {
    /// Whether the cause may clear, so a repeat of the read can answer.
    pub fn transience(&self) -> Transience {
        match self {
            Self::ReadFailed(failure) => failure.transience(),
            Self::PoolsNotReopened(_) | Self::LineUnreadable { .. } => Transience::Permanent,
        }
    }
}

/// The SQLSTATE classes after which the whole transaction runs again: `40`
/// (a serialization failure or a deadlock) and `08` (the connection).
const WHOLE_TRANSACTION_RETRY_CLASSES: [&str; 2] = ["40", "08"];

/// The SQLSTATEs after which the session is gone because the server shuts
/// down: `57P01` (admin_shutdown, also the answer to `pg_terminate_backend`),
/// `57P02` (crash_shutdown) and `57P03` (cannot_connect_now). They have the
/// rule of class `08`. Exact states, not class `57`: `57014`
/// (query_canceled) keeps its rule.
const SERVER_SHUTDOWN_SQLSTATES: [&str; 3] = ["57P01", "57P02", "57P03"];

/// The retry rule of a driver error of the statement. Pure.
///
/// A lost connection is one rule on every driver: a SQLSTATE of class `08`,
/// a server shutdown state (`57P01`, `57P02`, `57P03`) and
/// [`SqlStateOf::ConnectionLost`] (no SQLSTATE, the driver reports its
/// connection gone) all retry the whole transaction. The server rolled the
/// transaction back. An answer of the server for its own state, the rule of
/// every catalog ([`crate::db::sqlstate_code_transience`]: `25006` from a
/// server that takes no writes during a failover, `25P03`, `58030`), retries
/// the whole transaction too. `25006` is a statement error, so the caller's
/// pool keeps the connection: the caller closes it before the retry, so the
/// new transaction can reach the promoted primary. A transaction that the
/// caller opened `READ ONLY`, or one that its router sends to a replica,
/// meets `25006` at every retry. Any other state of class `57`, for example
/// `57014`, follows the driver. `55H01` ([`HISTORY_LEAF_MISSING_SQLSTATE`],
/// a history leaf that the statement needs is missing) clears at the next
/// coverage pass of a worker, so a retry at once meets the same refusal.
pub fn statement_retry(sql_state: SqlStateOf) -> SendInRetry {
    match sql_state {
        SqlStateOf::Database(state) if state.as_str() == HISTORY_LEAF_MISSING_SQLSTATE => {
            SendInRetry::WhenCauseClears
        }
        SqlStateOf::Database(state) if WHOLE_TRANSACTION_RETRY_CLASSES.contains(&state.class()) => {
            SendInRetry::WholeTransaction
        }
        SqlStateOf::Database(state) if SERVER_SHUTDOWN_SQLSTATES.contains(&state.as_str()) => {
            SendInRetry::WholeTransaction
        }
        SqlStateOf::Database(state)
            if matches!(
                sqlstate_subject(state.as_str()),
                SqlStateSubject::ServerState(_)
            ) =>
        {
            SendInRetry::WholeTransaction
        }
        SqlStateOf::ConnectionLost => SendInRetry::WholeTransaction,
        SqlStateOf::Database(_)
        | SqlStateOf::DatabaseCodeAbsent
        | SqlStateOf::DatabaseCodeMalformed
        | SqlStateOf::NotADatabaseError => SendInRetry::DriverRule,
    }
}

/// The SQLSTATEs of a statement that names a function or a table that the
/// database does not have.
const MISSING_OBJECT_SQLSTATES: [&str; 2] = ["42883", "42P01"];

/// What a driver error of the statement means before any read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendInFailure {
    /// The database has no function or table that the statement names: no
    /// horsies schema, a schema older than this build, or an advance that
    /// dropped the function. The app's handle reads the stored line to
    /// tell them apart.
    MissingSchemaObject { sql_state: SqlStateCode },
    /// Any other driver error.
    Statement { sql_state: SqlStateOf },
}

/// The class of a driver error of the statement by its SQLSTATE. Pure.
pub fn classify_send_in_failure(sql_state: SqlStateOf) -> SendInFailure {
    match sql_state {
        SqlStateOf::Database(state) if MISSING_OBJECT_SQLSTATES.contains(&state.as_str()) => {
            SendInFailure::MissingSchemaObject { sql_state: state }
        }
        SqlStateOf::Database(_)
        | SqlStateOf::DatabaseCodeAbsent
        | SqlStateOf::DatabaseCodeMalformed
        | SqlStateOf::ConnectionLost
        | SqlStateOf::NotADatabaseError => SendInFailure::Statement { sql_state },
    }
}

/// `horsies_send_in` (migration 1019): one first send of a task in the
/// caller's transaction. Parameters in order: the release line of the
/// build, the installation id of the caller's handle, the command id (the
/// task id), task name, queue name, priority, input, task options,
/// execution, retention class key, retain rerun input, max retries, good
/// until, sent at, start kind, start time, start delay in seconds (cast to
/// `integer` by the server, so a value outside its range is the server's
/// refusal), fingerprint version, fingerprint, key kind, key digest, key
/// scope version, key window in microseconds (made into the exact
/// `interval`; NULL for an unkeyed send), trace kind, trace carrier text,
/// trace id. The columns are [`SEND_IN_COLUMNS`]: the row of the function,
/// then the id of the caller's transaction ([`CALLER_TRANSACTION_COLUMN`]),
/// which the commit watch of the app's handle needs for an `ENQUEUED`
/// answer.
pub(crate) static SEND_IN: TypedStatement = TypedStatement::new(
    "send_in",
    "SELECT outcome, holder_task_id, class_key, found_installation_id, stored_state, \
            stored_settled_line, stored_target_line, migration_failed_at, \
            migration_failed_version, migration_failed_sqlstate, migration_failure, \
            pg_current_xact_id_if_assigned()::text::bigint AS caller_transaction_id \
     FROM horsies_send_in(\
     $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, \
     $17::bigint::integer, $18, $19, $20, $21, $22, $23::bigint * interval '1 microsecond', \
     $24, $25, $26)",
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
        ParameterType::Text,
        ParameterType::Timestamptz,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Int2,
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Bytea,
    ],
);

/// The columns of [`SEND_IN`], in the order of its row.
pub(crate) static SEND_IN_COLUMNS: [CallerColumn; 12] = [
    CallerColumn {
        name: "outcome",
        value_type: CallerType::Text,
    },
    CallerColumn {
        name: "holder_task_id",
        value_type: CallerType::Uuid,
    },
    CallerColumn {
        name: "class_key",
        value_type: CallerType::Text,
    },
    CallerColumn {
        name: "found_installation_id",
        value_type: CallerType::Uuid,
    },
    CallerColumn {
        name: "stored_state",
        value_type: CallerType::Text,
    },
    CallerColumn {
        name: "stored_settled_line",
        value_type: CallerType::Int4,
    },
    CallerColumn {
        name: "stored_target_line",
        value_type: CallerType::Int4,
    },
    CallerColumn {
        name: "migration_failed_at",
        value_type: CallerType::Timestamptz,
    },
    CallerColumn {
        name: "migration_failed_version",
        value_type: CallerType::Int8,
    },
    CallerColumn {
        name: "migration_failed_sqlstate",
        value_type: CallerType::Text,
    },
    CallerColumn {
        name: "migration_failure",
        value_type: CallerType::Text,
    },
    CallerColumn {
        name: CALLER_TRANSACTION_COLUMN,
        value_type: CallerType::Int8,
    },
];

/// What the row of [`SEND_IN`] answered when the send is not queued.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendInRefusal {
    /// `REFUSED_KEY_CONFLICT` (the statement wrote only its answer) or
    /// `REFUSED_RETENTION_CLASS_NOT_REGISTERED` (the statement wrote
    /// nothing).
    Refused(TaskSendRefused),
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
    /// The row is outside the function's contract: an unknown outcome, a
    /// column that its outcome does not set, or a column that does not fit
    /// the statement.
    RowRefused { detail: String },
}

impl SendInRefusal {
    /// The send error of this answer to the command `command_id`, on the
    /// app database `database`. Pure.
    pub fn into_error<E>(
        self,
        database: AppDatabaseName,
        command_id: CommandId,
    ) -> TaskSendInError<E> {
        match self {
            Self::Refused(refusal) => TaskSendInError::Refused {
                command_id,
                refusal,
            },
            Self::ReleaseLineNewer { stored } => TaskSendInError::ReleaseLineNewer {
                stored,
                own_line: RELEASE_LINE,
                seen: LineAdvanceSeen::FenceAnswered,
            },
            Self::ReleaseLineSuperseded { to_line } => TaskSendInError::ReleaseLineSuperseded {
                own_line: RELEASE_LINE,
                to_line,
                seen: LineAdvanceSeen::FenceAnswered,
            },
            Self::ReleaseLineNotYetAdvanced { stored } => {
                TaskSendInError::ReleaseLineNotYetAdvanced {
                    stored,
                    own_line: RELEASE_LINE,
                }
            }
            Self::ReleaseLineMigrationFailed { failed } => {
                TaskSendInError::ReleaseLineMigrationFailed { failed }
            }
            Self::OtherInstallation { expected, found } => {
                TaskSendInError::TransactionOnOtherDatabase {
                    database,
                    expected,
                    found,
                }
            }
            Self::RowRefused { detail } => TaskSendInError::RowRefused { database, detail },
        }
    }
}

/// The values of one row of [`SEND_IN`], read by column.
struct SendInRow<'r> {
    outcome: &'r StatementValue,
    holder_task_id: &'r StatementValue,
    class_key: &'r StatementValue,
    found_installation_id: &'r StatementValue,
    stored_state: &'r StatementValue,
    stored_settled_line: &'r StatementValue,
    stored_target_line: &'r StatementValue,
    failure: LineFailureColumns<'r>,
}

impl<'r> SendInRow<'r> {
    fn read(statement: &CallerStatement, row: &'r CallerRow) -> Result<Self, CallerRowRefused> {
        Ok(Self {
            outcome: row.value(statement, "outcome")?,
            holder_task_id: row.value(statement, "holder_task_id")?,
            class_key: row.value(statement, "class_key")?,
            found_installation_id: row.value(statement, "found_installation_id")?,
            stored_state: row.value(statement, "stored_state")?,
            stored_settled_line: row.value(statement, "stored_settled_line")?,
            stored_target_line: row.value(statement, "stored_target_line")?,
            failure: LineFailureColumns::read(statement, row)?,
        })
    }

    /// Whether the line columns are all NULL.
    fn no_stored_line(&self) -> bool {
        [
            self.stored_state,
            self.stored_settled_line,
            self.stored_target_line,
        ]
        .iter()
        .all(|value| matches!(value, StatementValue::Null(_)))
    }

    /// The stored line of a line answer. Pure.
    fn stored_line(&self) -> Result<LineStage, String> {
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
    }
}

/// The answer of one row of [`SEND_IN`] (the `statement` that the caller's
/// driver ran, the `row` it gave): `Ok` when the send is queued, with what
/// the caller's transaction owes at its commit (`ENQUEUED`: the notices of
/// the task, in the transaction of the row's id; `KEY_REPLAYED`: nothing),
/// else the [`SendInRefusal`]. `expected` is the installation id that the
/// statement carried. Pure.
///
/// Each outcome sets only its own columns; a row with another shape is
/// [`SendInRefusal::RowRefused`], and so is `ENQUEUED` with no transaction
/// id: the statement wrote the task, so its transaction has one.
pub(crate) fn send_in_answer(
    statement: &CallerStatement,
    row: &CallerRow,
    expected: InstallationId,
) -> Result<OwedAtCommit, SendInRefusal> {
    let transaction =
        caller_transaction(statement, row).map_err(|refused| SendInRefusal::RowRefused {
            detail: refused.to_string(),
        })?;
    let row = SendInRow::read(statement, row).map_err(|refused| SendInRefusal::RowRefused {
        detail: refused.to_string(),
    })?;
    let refused = |detail: String| SendInRefusal::RowRefused { detail };
    let StatementValue::Text(outcome) = row.outcome else {
        return Err(refused("the row has no outcome".to_owned()));
    };
    if outcome != "RELEASE_LINE_NOT_YET_ADVANCED" && !row.failure.is_absent() {
        return Err(refused(format!(
            "outcome {outcome:?} with a recorded migration failure, which only \
             RELEASE_LINE_NOT_YET_ADVANCED carries"
        )));
    }
    let shape = (
        row.holder_task_id,
        row.class_key,
        row.found_installation_id,
        row.no_stored_line(),
    );
    match (outcome.as_str(), shape) {
        (
            "ENQUEUED",
            (StatementValue::Null(_), StatementValue::Null(_), StatementValue::Null(_), true),
        ) => match transaction {
            Some(transaction) => Ok(OwedAtCommit::Notices(transaction)),
            None => Err(refused(
                "ENQUEUED with no transaction id: the statement wrote the task".to_owned(),
            )),
        },
        (
            "KEY_REPLAYED",
            (StatementValue::Uuid(_), StatementValue::Null(_), StatementValue::Null(_), true),
        ) => Ok(OwedAtCommit::Nothing),
        (
            "REFUSED_KEY_CONFLICT",
            (StatementValue::Uuid(holder), StatementValue::Null(_), StatementValue::Null(_), true),
        ) => Err(SendInRefusal::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: *holder,
        })),
        (
            "REFUSED_RETENTION_CLASS_NOT_REGISTERED",
            (
                StatementValue::Null(_),
                StatementValue::Text(class_key),
                StatementValue::Null(_),
                true,
            ),
        ) => Err(SendInRefusal::Refused(
            TaskSendRefused::RetentionClassNotRegistered {
                class_key: class_key.clone(),
            },
        )),
        (
            "RELEASE_LINE_NEWER",
            (StatementValue::Null(_), StatementValue::Null(_), StatementValue::Null(_), _),
        ) => match newer_line(row.stored_line().map_err(refused)?) {
            Ok(stored) => Err(SendInRefusal::ReleaseLineNewer { stored }),
            Err(detail) => Err(refused(detail)),
        },
        (
            "RELEASE_LINE_SUPERSEDED",
            (StatementValue::Null(_), StatementValue::Null(_), StatementValue::Null(_), _),
        ) => match row.stored_line().map_err(refused)? {
            LineStage::Migrating { from, to } if from == RELEASE_LINE => {
                Err(SendInRefusal::ReleaseLineSuperseded { to_line: to })
            }
            other => Err(refused(format!(
                "RELEASE_LINE_SUPERSEDED with the stored line {other}, not a migration from \
                 release line {RELEASE_LINE}"
            ))),
        },
        (
            "RELEASE_LINE_NOT_YET_ADVANCED",
            (StatementValue::Null(_), StatementValue::Null(_), StatementValue::Null(_), _),
        ) => {
            let stored = row.stored_line().map_err(refused)?;
            let recorded = row.failure.recorded().map_err(refused)?;
            match not_yet_advanced_answer(stored, recorded).map_err(refused)? {
                NotYetAdvancedAnswer::Stands { stored } => {
                    Err(SendInRefusal::ReleaseLineNotYetAdvanced { stored })
                }
                NotYetAdvancedAnswer::MigrationFailed(failed) => {
                    Err(SendInRefusal::ReleaseLineMigrationFailed { failed })
                }
            }
        }
        ("OTHER_INSTALLATION", (StatementValue::Null(_), StatementValue::Null(_), found, true)) => {
            other_installation(expected, found)
        }
        (other, _) => Err(refused(format!(
            "outcome {other:?} with columns the function does not set for it"
        ))),
    }
}

/// The stored line of the answer `RELEASE_LINE_NEWER`: `stored` when it is
/// at a line above this build's line, else the detail of a row that
/// contradicts its outcome. The function reads the stage from the fence, so
/// the outcome and the stage agree also in a caller transaction whose
/// snapshot is older than the last transition. Pure.
pub(crate) fn newer_line(stored: LineStage) -> Result<LineStage, String> {
    match missing_function_verdict(stored, RELEASE_LINE) {
        MissingFunctionVerdict::LineAdvanced {
            past: PastLine::Newer { stored },
        } => Ok(stored),
        MissingFunctionVerdict::LineAdvanced {
            past: PastLine::Superseded { .. },
        }
        | MissingFunctionVerdict::NotAdvanced => Err(format!(
            "RELEASE_LINE_NEWER with the stored line {stored}, not a line above release line \
             {RELEASE_LINE}"
        )),
    }
}

/// The stored line of the answer `RELEASE_LINE_NOT_YET_ADVANCED`: `stored`
/// when this build's line is not admitted yet by it (no line settled, a
/// settled line below this build's line, or an advance that migrates from a
/// line below it), else the detail of a row that contradicts its outcome.
/// The stage never holds a request: a request does not change the fence.
/// Pure.
pub(crate) fn not_yet_line(stored: LineStage) -> Result<LineStage, String> {
    match stored {
        LineStage::NotSettled => Ok(stored),
        LineStage::Settled { line } if line < RELEASE_LINE => Ok(stored),
        LineStage::Migrating { from, .. } if from < RELEASE_LINE => Ok(stored),
        LineStage::Settled { .. }
        | LineStage::AdvanceRequested { .. }
        | LineStage::Migrating { .. } => Err(format!(
            "RELEASE_LINE_NOT_YET_ADVANCED with the stored line {stored}, which does not wait \
             for an advance to release line {RELEASE_LINE}"
        )),
    }
}

/// The failure columns of a line answer: the migration failure that the
/// row of the release line records, as the answering statement read it in
/// its own snapshot.
pub(crate) struct LineFailureColumns<'r> {
    failed_at: &'r StatementValue,
    version: &'r StatementValue,
    sqlstate: &'r StatementValue,
    failure: &'r StatementValue,
}

/// A recorded failed advance migration, as the columns of a line answer
/// hold it.
pub(crate) struct RecordedLineFailure {
    failed_at: DateTime<Utc>,
    failure: MigrationFailure,
}

impl<'r> LineFailureColumns<'r> {
    /// The four columns of `row`.
    ///
    /// Errors: a column that the statement does not select.
    pub(crate) fn read(
        statement: &CallerStatement,
        row: &'r CallerRow,
    ) -> Result<Self, CallerRowRefused> {
        Ok(Self {
            failed_at: row.value(statement, "migration_failed_at")?,
            version: row.value(statement, "migration_failed_version")?,
            sqlstate: row.value(statement, "migration_failed_sqlstate")?,
            failure: row.value(statement, "migration_failure")?,
        })
    }

    /// Whether all four columns are NULL.
    pub(crate) fn is_absent(&self) -> bool {
        [self.failed_at, self.version, self.sqlstate, self.failure]
            .iter()
            .all(|value| matches!(value, StatementValue::Null(_)))
    }

    /// The recorded failure of the columns: `None` when all four are NULL.
    /// Pure.
    ///
    /// Errors: some columns NULL and some not (the table records all or
    /// none), a SQLSTATE that is not five digits or uppercase letters, or a
    /// column of another type.
    pub(crate) fn recorded(&self) -> Result<Option<RecordedLineFailure>, String> {
        match (self.failed_at, self.version, self.sqlstate, self.failure) {
            (
                StatementValue::Null(_),
                StatementValue::Null(_),
                StatementValue::Null(_),
                StatementValue::Null(_),
            ) => Ok(None),
            (
                StatementValue::Timestamptz(failed_at),
                StatementValue::Int8(version),
                StatementValue::Text(sqlstate),
                StatementValue::Text(failure),
            ) => {
                let sqlstate = SqlStateCode::parse(sqlstate).map_err(|refused| {
                    format!("migration_failed_sqlstate {sqlstate:?} is not a SQLSTATE: {refused}")
                })?;
                Ok(Some(RecordedLineFailure {
                    failed_at: *failed_at,
                    failure: MigrationFailure::of_stored(*version, sqlstate, failure.clone()),
                }))
            }
            _ => Err("a partly recorded or mistyped migration failure in the row".to_owned()),
        }
    }
}

/// What the answer `RELEASE_LINE_NOT_YET_ADVANCED` of a statement in the
/// caller's transaction says.
pub(crate) enum NotYetAdvancedAnswer {
    /// The refusal stands: the line is not admitted yet, and the row records
    /// no failed advance.
    Stands { stored: LineStage },
    /// The advance that migrates from a line below this build's line
    /// stopped on a recorded failed migration.
    MigrationFailed(Box<ReleaseLineMigrationFailed>),
}

/// The answer `RELEASE_LINE_NOT_YET_ADVANCED` with the stored line `stored`
/// and the failure `recorded` of its row. Pure.
///
/// Errors: the detail of a row that contradicts its outcome: a stored line
/// that does not wait for an advance to this build's line
/// ([`not_yet_line`]), or a recorded failure at a stage that is not an
/// advance from a line below this build's line.
pub(crate) fn not_yet_advanced_answer(
    stored: LineStage,
    recorded: Option<RecordedLineFailure>,
) -> Result<NotYetAdvancedAnswer, String> {
    let stored = not_yet_line(stored)?;
    match (recorded, stored) {
        (None, _) => Ok(NotYetAdvancedAnswer::Stands { stored }),
        (Some(recorded), LineStage::Migrating { from, to }) => Ok(
            NotYetAdvancedAnswer::MigrationFailed(Box::new(ReleaseLineMigrationFailed::of_record(
                from,
                to,
                RELEASE_LINE,
                recorded.failed_at,
                &recorded.failure,
            ))),
        ),
        (Some(_), other) => Err(format!(
            "RELEASE_LINE_NOT_YET_ADVANCED records a failed migration at the stored line \
             {other}, which is not an advance from a line below release line {RELEASE_LINE}"
        )),
    }
}

/// The answer `OTHER_INSTALLATION` with the found id `found` (NULL: no
/// row). A found id equal to `expected` contradicts the outcome. Pure.
fn other_installation(
    expected: InstallationId,
    found: &StatementValue,
) -> Result<OwedAtCommit, SendInRefusal> {
    let found = match found {
        StatementValue::Uuid(id) if InstallationId::from_uuid(*id) == expected => {
            return Err(SendInRefusal::RowRefused {
                detail: "OTHER_INSTALLATION names the installation id that the statement sent"
                    .to_owned(),
            });
        }
        StatementValue::Uuid(id) => FoundInstallation::Recorded(InstallationId::from_uuid(*id)),
        StatementValue::Null(_) => FoundInstallation::NotRecorded,
        other => {
            return Err(SendInRefusal::RowRefused {
                detail: format!("found_installation_id holds {:?}", other.caller_type()),
            });
        }
    };
    Err(SendInRefusal::OtherInstallation { expected, found })
}

/// Why the app's handle could not give the read of a command's answer a
/// connection. Nothing was read.
#[derive(Debug, thiserror::Error)]
pub enum CommandReadHandleError {
    /// The app's handle could not be opened
    /// ([`crate::handle::CoreConnection::broker`]): its connection settings
    /// were refused. The open runs no statement; a server that does not
    /// answer fails the read instead ([`CommandReadError::ReadFailed`]).
    /// Retry as [`BrokerError::is_retryable`] says.
    #[error("the app's handle could not be opened: {0}")]
    Open(BrokerError),
    /// The app's handle was closed, and its pools could not be opened
    /// again: the connection settings were refused. Not retryable.
    #[error("the pools of the app's handle could not be opened again: {0}")]
    PoolsNotReopened(PoolSettingsError),
}

impl CommandReadHandleError {
    /// Whether the cause may clear, so a repeat of the read can answer.
    pub fn transience(&self) -> Transience {
        match self {
            Self::Open(error) => match error.is_retryable() {
                true => Transience::Transient,
                false => Transience::Permanent,
            },
            Self::PoolsNotReopened(_) => Transience::Permanent,
        }
    }
}

/// The code of each class of a failed read of a command's answer. The
/// first member is the refusal of a blocking read, which only a client
/// gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum CommandReadErrorCode {
    /// The blocking read ran on a thread that runs an event loop. Nothing
    /// was read.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// The app's handle could not give the read a connection.
    HandleConnectFailed,
    /// The read failed.
    ReadFailed,
    /// The stored answer does not decode.
    AnswerUnreadable,
}

/// Why the answer of a command could not be read.
#[derive(Debug, thiserror::Error)]
pub enum CommandReadError {
    /// The app's handle could not give the read a connection
    /// ([`CommandReadHandleError::transience`]).
    #[error("the app's handle could not connect: {0}")]
    HandleConnectFailed(CommandReadHandleError),
    /// The read failed ([`CommandReadError::transience`]).
    #[error("the command read failed: {0}")]
    ReadFailed(StatementFailure),
    /// The stored answer does not decode: a defect of the stored row or of
    /// the reader. Not retryable.
    #[error("the answer of command {command_id} does not decode: {detail}")]
    AnswerUnreadable {
        command_id: CommandId,
        detail: String,
    },
}

impl CommandReadError {
    /// Whether the cause may clear, so a repeat of the read can answer.
    pub fn transience(&self) -> Transience {
        match self {
            Self::HandleConnectFailed(cause) => cause.transience(),
            Self::ReadFailed(failure) => failure.transience(),
            Self::AnswerUnreadable { .. } => Transience::Permanent,
        }
    }

    /// The retry rule of the read, in the catalog of a send's retry rules:
    /// [`SendInRetry::WhenCauseClears`] when the cause may clear, else
    /// [`SendInRetry::Never`]. Pure.
    pub fn retry(&self) -> SendInRetry {
        match self.transience() {
            Transience::Transient => SendInRetry::WhenCauseClears,
            Transience::Permanent => SendInRetry::Never,
        }
    }

    /// The code of this error's class. Pure.
    pub fn code(&self) -> CommandReadErrorCode {
        match self {
            Self::HandleConnectFailed(_) => CommandReadErrorCode::HandleConnectFailed,
            Self::ReadFailed(_) => CommandReadErrorCode::ReadFailed,
            Self::AnswerUnreadable { .. } => CommandReadErrorCode::AnswerUnreadable,
        }
    }
}

/// What `horsies_command_result` found for one command id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedCommand {
    /// An unexpired answer row.
    Answer {
        command_kind: String,
        answer: String,
        subject_task_id: Option<Uuid>,
    },
    /// No answer row, and a live or history task holds the id.
    Task,
    /// No source holds the id.
    NotRecorded,
}

/// The task-send answer of what the read found for `command_id`. Pure.
///
/// Errors: [`CommandReadError::AnswerUnreadable`] for an answer row of
/// another command kind, an unknown answer, or an answer without its
/// subject task. A send in the caller's transaction records no answer for a
/// retention class that is not registered, so this read never gives
/// [`TaskSendRefused::RetentionClassNotRegistered`].
pub fn task_send_result(
    command_id: CommandId,
    recorded: RecordedCommand,
) -> Result<CommandResult<TaskSendApplied, TaskSendRefused>, CommandReadError> {
    let unreadable = |detail: String| CommandReadError::AnswerUnreadable { command_id, detail };
    match recorded {
        RecordedCommand::Task => Ok(CommandResult::Applied(TaskSendApplied::Enqueued {
            task_id: command_id.as_uuid(),
        })),
        RecordedCommand::NotRecorded => Ok(CommandResult::NotRecorded),
        RecordedCommand::Answer {
            command_kind,
            answer,
            subject_task_id,
        } => match (command_kind.as_str(), answer.as_str(), subject_task_id) {
            ("TASK_SEND", "KEY_REPLAYED", Some(task_id)) => {
                Ok(CommandResult::Applied(TaskSendApplied::KeyReplayed {
                    task_id,
                }))
            }
            ("TASK_SEND", "KEY_CONFLICT", Some(holder_task_id)) => {
                Ok(CommandResult::Refused(TaskSendRefused::KeyConflict {
                    holder_task_id,
                }))
            }
            (kind, answer, _) => Err(unreadable(format!(
                "answer {answer:?} of kind {kind:?} with columns that no task-send answer has"
            ))),
        },
    }
}

// ---------------------------------------------------------------------------
// 0.9.0 caller-transaction, separate app-DB outbox, and call_answer exports
// ---------------------------------------------------------------------------

pub use crate::broker::outbox::{
    app_outbox_insert_statement, held_caller_command_statement, AppOutbox, AppliedCommandOutcome,
    BatchAppliedItem, CallAnswerOutcome, CallRefusedAtApply, CallerBatchOutcome,
    CallerCommandAnswerCode, CallerCommandKind, CallerSendOutcome, DeferredCallRecord,
    DeferredCallStorage, HeldSignalCallError, OutboxError, OutboxNotice, OutcomeUnknowableReason,
    SignalRefusedAtApply, APP_OUTBOX_INSERT_COLUMNS, APP_OUTBOX_NOTICE_CHANNEL, APP_OUTBOX_TABLE,
    CALLER_COMMAND_PAYLOAD_MAXIMUM, HELD_CALLER_COMMAND_COLUMNS, HELD_CALLER_COMMAND_INSERT,
    SWEEP_MARK_CALLER_COMMANDS,
};
