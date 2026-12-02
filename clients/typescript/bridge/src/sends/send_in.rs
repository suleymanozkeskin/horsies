//! The send of a task in a transaction that the caller owns, and the read of
//! a command's answer.
//!
//! - `prepareSendIn`: the app database as the sending handle declares it
//!   (a second check after the package's), the core's checks of the send
//!   that need no connection (`CheckedSend::check`), then what the app's handle gives the send
//!   (`PostgresBroker::send_in_installation`: the schema install by the
//!   handle's schema mode, the client family check, the installation id),
//!   then the statement (`CheckedSend::send_in_statement`). The package runs
//!   the statement with the caller's driver; nothing here commits.
//! - `sendInAnswer`: the answer of the statement's row
//!   (`SendInStatement::answer`). It builds the statement again from the
//!   same request, the same trace and the same installation id, so it holds
//!   no state between the two calls and a seat isolate can relay both. The
//!   statement of one request is the same each time: the request carries the
//!   task id and the sent instant.
//! - `sendInFailure`: the error of a driver failure of the statement, by its
//!   SQLSTATE (`PostgresBroker::send_in_failure`: a missing function or table
//!   reads the stored release line on the app's handle).
//! - `sendInRecheck`: after the statement found another installation id, the
//!   handle's second read of its own database's id
//!   (`PostgresBroker::recheck_installation`). On a reset it gives the same
//!   send built on the id that the handle keeps now; the package runs it once
//!   more in the caller's transaction.
//! - `sendInLineRecord`: after the statement was refused as
//!   `RELEASE_LINE_NOT_YET_ADVANCED`, the read of the failure record of the
//!   advance (`PostgresBroker::not_yet_advanced_record`). Reads only.
//! - `commandResult`: the answer of a task send by its command id
//!   (`PostgresBroker::task_send_command_result`). Reads only.
//! - `checkAppDatabases`: the core's rule of the app database names of an
//!   app config (`AppDatabases::new`), before the config text is read.
//!
//! The rerun in the caller's transaction (`rerun_in.rs`) shares the records
//! of the release line, the installation, the SQLSTATE, the caller's
//! transaction after an error, the retry rule and the failed read of a
//! command's answer.
//!
//! Every error record carries the core's code of its class
//! (`TaskSendInError::code`, `CommandReadError::code`) and its retry rule
//! (`TaskSendInError::retry`, `CommandReadError::retry`).
//!
//! In a task child each call goes through the child host's producer handle,
//! as a plain send does (`ProducerHandle`). Every expected failure is a
//! value; a value that the package should have refused first throws
//! `CLIENT_DEFECT`.

use horsies_core::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, AppDatabaseNotDeclared, APP_DATABASE_NAME_MAX_BYTES,
    MAX_APP_DATABASES,
};
use horsies_core::db::Transience;
use horsies_core::handle::CoreConnection as LazyHandle;
use horsies_core::{
    AppDatabases, CallerTransactionAfter, CommandId, CommandReadError, CommandReadErrorCode,
    CommandReadHandleError, CommandResult, FailureCause, FoundInstallation, InstallationId,
    InstallationRecheck, LineAdvanceSeen, LineReadFailure, LineStage, NotYetAdvancedRecord,
    ReleaseLine, SendInHandleError, SendInRetry, SendInStatement, SqlStateCode, SqlStateOf,
    TaskSendApplied, TaskSendInError, TaskSendInErrorCode, TaskSendRefused, RELEASE_LINE,
};
use napi::bindgen_prelude::{BigInt, Object};
use napi::Env;
use napi_derive::napi;

use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::{guarded_start, spawn_operation};
use crate::call::thrown::{Envelope, NativeThrown};
use crate::facades::rerun::caller_values::{
    caller_row, statement_record, CallerRowArg, CallerStatementRecord,
};
use crate::handle::core_handle::CoreHandle;
use crate::process_core::runtime::pure_call_refusal;
use crate::sends::early_end::thrown_now;
use crate::sends::producer_handle::ProducerHandle;
use crate::sends::refusals::{CoreRefusal, RefusalHelp};
use crate::sends::send::{
    checked_send, command_of, enqueue_failure_record, EnqueueCommand, EnqueueRequest, SendKind,
};
use crate::values::boundary::{bigint_of_i64, text_of_uuid, uuid_of_text, BoundaryRefusal};
use crate::values::catalog_values::RawCatalogError;
use crate::values::core_failures::{CauseRecord, CoreFailureSource};
use crate::values::trace_carrier::TraceArgument;

/// The driver error of a failed statement: the package keeps the error of
/// the caller's driver, and the bridge gets only its SQLSTATE.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeptByCaller;

impl std::fmt::Display for KeptByCaller {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the driver error stays with the caller")
    }
}

/// The subject of the calls of a send in the caller's transaction.
const SEND_IN_SUBJECT: &str = "send_in";

/// The subject of the read of a command's answer.
const COMMAND_RESULT_SUBJECT: &str = "command_result";

/// What the caller's transaction is after a send in it failed (the core's
/// `CallerTransactionAfter`, with the wire texts of its generated catalog).
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionAfterName {
    Unchanged,
    UsableNothingWritten,
    UsableAnswerWritten,
    Aborted,
    MayHaveWritten,
}

impl From<CallerTransactionAfter> for TransactionAfterName {
    fn from(after: CallerTransactionAfter) -> Self {
        match after {
            CallerTransactionAfter::Unchanged => Self::Unchanged,
            CallerTransactionAfter::UsableNothingWritten => Self::UsableNothingWritten,
            CallerTransactionAfter::UsableAnswerWritten => Self::UsableAnswerWritten,
            CallerTransactionAfter::Aborted => Self::Aborted,
            CallerTransactionAfter::MayHaveWritten => Self::MayHaveWritten,
        }
    }
}

/// Whether a failed send can succeed when it is tried again (the core's
/// `SendInRetry`, with the wire texts of its generated catalog).
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendInRetryName {
    Never,
    UseAsyncForm,
    WhenCauseClears,
    AfterLineSettles,
    InNewTransaction,
    WholeTransaction,
    DriverRule,
}

impl From<SendInRetry> for SendInRetryName {
    fn from(retry: SendInRetry) -> Self {
        match retry {
            SendInRetry::Never => Self::Never,
            SendInRetry::UseAsyncForm => Self::UseAsyncForm,
            SendInRetry::WhenCauseClears => Self::WhenCauseClears,
            SendInRetry::AfterLineSettles => Self::AfterLineSettles,
            SendInRetry::InNewTransaction => Self::InNewTransaction,
            SendInRetry::WholeTransaction => Self::WholeTransaction,
            SendInRetry::DriverRule => Self::DriverRule,
        }
    }
}

/// The code of the class of a failed send in the caller's transaction (the
/// core's `TaskSendInErrorCode`, with the wire texts of its generated
/// catalog).
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskSendInErrorCodeName {
    SendSuppressed,
    AsyncContext,
    ValidationFailed,
    PayloadTooLarge,
    AppDatabaseNotDeclared,
    TransactionNotUsable,
    HandleConnectFailed,
    ReleaseLineNewer,
    ReleaseLineSuperseded,
    ReleaseLineNotYetAdvanced,
    ReleaseLineMigrationFailed,
    TransactionOnOtherDatabase,
    Refused,
    HorsiesSchemaMissing,
    ReleaseLineNotRead,
    StatementFailed,
    RowRefused,
}

impl From<TaskSendInErrorCode> for TaskSendInErrorCodeName {
    fn from(code: TaskSendInErrorCode) -> Self {
        match code {
            TaskSendInErrorCode::SendSuppressed => Self::SendSuppressed,
            TaskSendInErrorCode::AsyncContext => Self::AsyncContext,
            TaskSendInErrorCode::ValidationFailed => Self::ValidationFailed,
            TaskSendInErrorCode::PayloadTooLarge => Self::PayloadTooLarge,
            TaskSendInErrorCode::AppDatabaseNotDeclared => Self::AppDatabaseNotDeclared,
            TaskSendInErrorCode::TransactionNotUsable => Self::TransactionNotUsable,
            TaskSendInErrorCode::HandleConnectFailed => Self::HandleConnectFailed,
            TaskSendInErrorCode::ReleaseLineNewer => Self::ReleaseLineNewer,
            TaskSendInErrorCode::ReleaseLineSuperseded => Self::ReleaseLineSuperseded,
            TaskSendInErrorCode::ReleaseLineNotYetAdvanced => Self::ReleaseLineNotYetAdvanced,
            TaskSendInErrorCode::ReleaseLineMigrationFailed => Self::ReleaseLineMigrationFailed,
            TaskSendInErrorCode::TransactionOnOtherDatabase => Self::TransactionOnOtherDatabase,
            TaskSendInErrorCode::Refused => Self::Refused,
            TaskSendInErrorCode::HorsiesSchemaMissing => Self::HorsiesSchemaMissing,
            TaskSendInErrorCode::ReleaseLineNotRead => Self::ReleaseLineNotRead,
            TaskSendInErrorCode::StatementFailed => Self::StatementFailed,
            TaskSendInErrorCode::RowRefused => Self::RowRefused,
        }
    }
}

/// The code of the class of a failed read of a command's answer (the core's
/// `CommandReadErrorCode`, with the wire texts of its generated catalog).
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandReadErrorCodeName {
    AsyncContext,
    HandleConnectFailed,
    ReadFailed,
    AnswerUnreadable,
}

impl From<CommandReadErrorCode> for CommandReadErrorCodeName {
    fn from(code: CommandReadErrorCode) -> Self {
        match code {
            CommandReadErrorCode::AsyncContext => Self::AsyncContext,
            CommandReadErrorCode::HandleConnectFailed => Self::HandleConnectFailed,
            CommandReadErrorCode::ReadFailed => Self::ReadFailed,
            CommandReadErrorCode::AnswerUnreadable => Self::AnswerUnreadable,
        }
    }
}

/// A stored release line stage (the core's `LineStage`). The package gives
/// it back to `sendInLineRecord` and `rerunInLineRecord`.
#[napi(discriminant = "kind", discriminant_case = "camelCase")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReleaseLineStageRecord {
    NotSettled,
    Settled { line: u32 },
    AdvanceRequested { from: u32, to: u32 },
    Migrating { from: u32, to: u32 },
}

impl From<LineStage> for ReleaseLineStageRecord {
    fn from(stage: LineStage) -> Self {
        match stage {
            LineStage::NotSettled => Self::NotSettled,
            LineStage::Settled { line } => Self::Settled {
                line: line_number(line),
            },
            LineStage::AdvanceRequested { from, to } => Self::AdvanceRequested {
                from: line_number(from),
                to: line_number(to),
            },
            LineStage::Migrating { from, to } => Self::Migrating {
                from: line_number(from),
                to: line_number(to),
            },
        }
    }
}

impl ReleaseLineStageRecord {
    /// The core's stage. A line outside 1 to 65535 is refused: the package
    /// took the record from an error of this module. Pure.
    pub(crate) fn stage(&self) -> Result<LineStage, BoundaryRefusal> {
        match self {
            Self::NotSettled => Ok(LineStage::NotSettled),
            Self::Settled { line } => Ok(LineStage::Settled {
                line: release_line_of("stored.line", *line)?,
            }),
            Self::AdvanceRequested { from, to } => Ok(LineStage::AdvanceRequested {
                from: release_line_of("stored.from", *from)?,
                to: release_line_of("stored.to", *to)?,
            }),
            Self::Migrating { from, to } => Ok(LineStage::Migrating {
                from: release_line_of("stored.from", *from)?,
                to: release_line_of("stored.to", *to)?,
            }),
        }
    }
}

/// The release line of `number`. A number outside 1 to 65535 is refused.
/// Pure.
fn release_line_of(subject: &str, number: u32) -> Result<ReleaseLine, BoundaryRefusal> {
    u16::try_from(number)
        .ok()
        .and_then(std::num::NonZeroU16::new)
        .map(ReleaseLine::new)
        .ok_or_else(|| BoundaryRefusal::new(subject, "a release line, 1 to 65535"))
}

/// The number of a release line. Pure.
pub(crate) fn line_number(line: ReleaseLine) -> u32 {
    u32::from(line.get())
}

/// How the send learned that the database moved past this build's line.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LineAdvanceSeenRecord {
    /// The write fence answered; the statement wrote nothing.
    FenceAnswered,
    /// The statement met a missing function or table, and the stored line
    /// shows the advance.
    MissingFunction { sql_state: String },
}

/// The installation that the statement found.
#[napi(discriminant = "kind", discriminant_case = "camelCase")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FoundInstallationRecord {
    Recorded { installation_id: String },
    NotRecorded,
}

impl FoundInstallationRecord {
    /// The core's value. An id text outside the canonical form is a defect
    /// of the package, which took the text from an error of this module.
    /// Pure.
    pub(crate) fn found(&self) -> Result<FoundInstallation, BoundaryRefusal> {
        match self {
            Self::Recorded { installation_id } => {
                uuid_of_text("found.installationId", installation_id)
                    .map(|id| FoundInstallation::Recorded(InstallationId::from_uuid(id)))
            }
            Self::NotRecorded => Ok(FoundInstallation::NotRecorded),
        }
    }
}

/// The SQLSTATE of a driver error (the core's `SqlStateOf`).
#[napi(discriminant = "kind", discriminant_case = "camelCase")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SqlStateRecord {
    Database {
        code: String,
    },
    DatabaseCodeAbsent,
    DatabaseCodeMalformed,
    /// No SQLSTATE, and the driver reports its connection gone.
    ConnectionLost,
    NotADatabaseError,
}

impl SqlStateRecord {
    /// The core's value. A database code outside the SQLSTATE form is a
    /// defect of the package, which classifies it first.
    pub(crate) fn sql_state(&self) -> Result<SqlStateOf, BoundaryRefusal> {
        match self {
            Self::Database { code } => {
                SqlStateCode::parse(code)
                    .map(SqlStateOf::Database)
                    .map_err(|_| {
                        BoundaryRefusal::new(
                            "sqlState.code",
                            "five ASCII digits or upper-case letters",
                        )
                    })
            }
            Self::DatabaseCodeAbsent => Ok(SqlStateOf::DatabaseCodeAbsent),
            Self::DatabaseCodeMalformed => Ok(SqlStateOf::DatabaseCodeMalformed),
            Self::ConnectionLost => Ok(SqlStateOf::ConnectionLost),
            Self::NotADatabaseError => Ok(SqlStateOf::NotADatabaseError),
        }
    }

    /// The record of the core's value. Pure.
    pub(crate) fn of(sql_state: SqlStateOf) -> Self {
        match sql_state {
            SqlStateOf::Database(code) => Self::Database {
                code: code.as_str().to_owned(),
            },
            SqlStateOf::DatabaseCodeAbsent => Self::DatabaseCodeAbsent,
            SqlStateOf::DatabaseCodeMalformed => Self::DatabaseCodeMalformed,
            SqlStateOf::ConnectionLost => Self::ConnectionLost,
            SqlStateOf::NotADatabaseError => Self::NotADatabaseError,
        }
    }
}

/// The refused answer of a task send.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskSendRefusedRecord {
    TaskKeyConflict { holder_task_id: String },
    TaskRetentionClassNotRegistered { class_key: String },
}

impl From<TaskSendRefused> for TaskSendRefusedRecord {
    fn from(refused: TaskSendRefused) -> Self {
        match refused {
            TaskSendRefused::KeyConflict { holder_task_id } => Self::TaskKeyConflict {
                holder_task_id: text_of_uuid(holder_task_id),
            },
            TaskSendRefused::RetentionClassNotRegistered { class_key } => {
                Self::TaskRetentionClassNotRegistered { class_key }
            }
        }
    }
}

/// The applied answer of a task send.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskSendAppliedRecord {
    TaskEnqueued { task_id: String },
    TaskKeyReplayed { task_id: String },
}

impl From<TaskSendApplied> for TaskSendAppliedRecord {
    fn from(applied: TaskSendApplied) -> Self {
        match applied {
            TaskSendApplied::Enqueued { task_id } => Self::TaskEnqueued {
                task_id: text_of_uuid(task_id),
            },
            TaskSendApplied::KeyReplayed { task_id } => Self::TaskKeyReplayed {
                task_id: text_of_uuid(task_id),
            },
        }
    }
}

/// Why a send in the caller's transaction did not give `Queued`, from the
/// statement on: the variants of the core's `TaskSendInError` that the core
/// decides. The variants before any statement (the suppression, the checks
/// of the arguments, the app database name, the state of the caller's
/// connection) are the package's.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendInErrorDetail {
    AppDatabaseNotDeclared {
        database: String,
        declared: Vec<String>,
    },
    HandleConnectFailed {
        cause: CauseRecord,
    },
    ReleaseLineNewer {
        stored: ReleaseLineStageRecord,
        own_line: u32,
        seen: LineAdvanceSeenRecord,
    },
    ReleaseLineSuperseded {
        own_line: u32,
        to_line: u32,
        seen: LineAdvanceSeenRecord,
    },
    ReleaseLineNotYetAdvanced {
        stored: ReleaseLineStageRecord,
        own_line: u32,
    },
    /// The advance to this build's line stopped: the stored line records a
    /// migration of the advance that failed for good. `version` is the
    /// migration, `failed_at` the recorded instant as the core's text of a
    /// UTC instant.
    ReleaseLineMigrationFailed {
        from_line: u32,
        to_line: u32,
        own_line: u32,
        version: BigInt,
        sqlstate: String,
        failure: String,
        failed_at: String,
    },
    TransactionOnOtherDatabase {
        database: String,
        expected_installation_id: String,
        found: FoundInstallationRecord,
    },
    /// The statement refused the command `command_id` (the core's id of the
    /// refused command, the canonical text of a UUIDv7).
    Refused {
        command_id: String,
        refusal: TaskSendRefusedRecord,
    },
    HorsiesSchemaMissing {
        database: String,
        sql_state: String,
    },
    ReleaseLineNotRead {
        database: String,
        sql_state: String,
        cause: CauseRecord,
    },
    StatementFailed {
        database: String,
        sql_state: SqlStateRecord,
    },
    RowRefused {
        database: String,
        detail: String,
    },
}

/// One error of a send in the caller's transaction: the core's code of its
/// class, the core's text, the caller's transaction after it, its retry
/// rule, and its facts.
#[napi(object, object_from_js = false)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendInErrorRecord {
    pub code: TaskSendInErrorCodeName,
    pub message: String,
    pub transaction_after: TransactionAfterName,
    pub retry: SendInRetryName,
    pub error: SendInErrorDetail,
}

/// What the prepare of a send gives.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendInPreparation {
    /// Run `statement` in the caller's transaction, then give its row to
    /// `sendInAnswer` with `installationId`.
    Prepared {
        statement: CallerStatementRecord,
        installation_id: String,
    },
    /// The core's check of the send refused it: a class of the task send
    /// catalog. No statement ran.
    Refused { error: RawCatalogError },
    /// The app's handle could not give the installation id. No statement
    /// ran.
    Failed { error: SendInErrorRecord },
}

/// The answer of the statement's row.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendInAnswerRecord {
    /// The command is recorded and not refused.
    Queued {
        command_id: String,
    },
    Failed {
        error: SendInErrorRecord,
    },
}

/// What the app's handle answers after the statement found another
/// installation id.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendInRecheckRecord {
    /// The handle's database holds the found id (an installation reset after
    /// the handle read its id): run `statement`, the same send on
    /// `installation_id`, once more in the caller's transaction, then give its
    /// row to `sendInAnswer` with `installationId`.
    SendAgain {
        statement: CallerStatementRecord,
        installation_id: String,
    },
    /// The handle's database does not hold the found id: the refusal of the
    /// first statement stands.
    RefusalStands,
    /// The second read of the handle's id failed (`HANDLE_CONNECT_FAILED`);
    /// the first statement wrote nothing.
    Failed { error: SendInErrorRecord },
}

/// What the failure record of the advance adds to a refusal as
/// `RELEASE_LINE_NOT_YET_ADVANCED`.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendInLineRecord {
    /// No failed migration is recorded, or the read of the record failed:
    /// the refusal as `RELEASE_LINE_NOT_YET_ADVANCED` stands.
    RefusalStands,
    /// The stored line records a migration of the advance that failed for
    /// good: `error` is `RELEASE_LINE_MIGRATION_FAILED`.
    Failed { error: SendInErrorRecord },
}

/// The answer of a command, as the database records it.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::enum_variant_names,
    reason = "each variant name is the JavaScript `kind` of a command answer (`commandApplied`, `commandRefused`, `commandPending`, `commandNotRecorded`)"
)]
pub enum CommandResultRecord {
    CommandApplied { answer: TaskSendAppliedRecord },
    CommandRefused { refusal: TaskSendRefusedRecord },
    CommandPending,
    CommandNotRecorded,
}

/// Why the answer of a command could not be read.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandReadErrorDetail {
    HandleConnectFailed { cause: CauseRecord },
    ReadFailed { cause: CauseRecord },
    AnswerUnreadable { command_id: String, detail: String },
}

/// The read of one command's answer.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandRead {
    Read {
        result: CommandResultRecord,
    },
    /// The core's code of the class, its text, and its retry rule
    /// (`CommandReadError::retry`: `WHEN_CAUSE_CLEARS` or `NEVER`).
    Failed {
        code: CommandReadErrorCodeName,
        message: String,
        retry: SendInRetryName,
        error: CommandReadErrorDetail,
    },
}

/// The checks that need no connection, the installation id of the app's
/// handle, and the statement of one send of `request` in the caller's
/// transaction. In a task child through the child host's producer handle,
/// else through `handle`. The new task stores the carrier of `trace`. A
/// request value that breaks a boundary rule resolves with `CLIENT_DEFECT`.
/// Writes: the schema install of the handle under `MIGRATE_AND_VALIDATE`,
/// on the handle's own connections; never the caller's transaction.
#[napi(ts_return_type = "Promise<NativeEnvelope<SendInPreparation>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn prepare_send_in<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    request: EnqueueRequest,
    trace: TraceArgument,
    database: String,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let command = guarded_start(SEND_IN_SUBJECT, || {
        prepare_arguments(request, trace, &database).map_err(NativeThrown::from)
    });
    match command {
        Err(thrown) => thrown_now::<SendInPreparation>(env, thrown),
        Ok((command, database)) => {
            spawn_operation(env, SEND_IN_SUBJECT, CallKind::Write, move |_core| {
                prepare_operation(producer, command, database)
            })
        }
    }
}

/// The checked command and the app database name of a prepare. Pure.
fn prepare_arguments(
    request: EnqueueRequest,
    trace: TraceArgument,
    database: &str,
) -> Result<(EnqueueCommand, AppDatabaseName), BoundaryRefusal> {
    Ok((
        send_in_command(request, trace)?,
        app_database_name(database)?,
    ))
}

/// The checked command of a send in the caller's transaction: a first send
/// whose task id is a command id (a UUIDv7). Pure.
fn send_in_command(
    request: EnqueueRequest,
    trace: TraceArgument,
) -> Result<EnqueueCommand, BoundaryRefusal> {
    let command = command_of(request, SendKind::First, trace)?;
    CommandId::of_uuid(command.task_id)
        .map_err(|_| BoundaryRefusal::new("taskId", "a UUID of version 7 (a command id)"))?;
    Ok(command)
}

/// The prepare on the core runtime, in the order of the Rust client's
/// `send_in`: the app database as the sending handle declares it (in a task
/// child, the child host's producer handle, whose manifest carries the
/// app's app databases), the core's check of the send, the open of the
/// handle, then what the handle gives the send.
async fn prepare_operation(
    producer: ProducerHandle,
    command: EnqueueCommand,
    database: AppDatabaseName,
) -> SendInPreparation {
    let handle = producer.lazy_handle();
    if let Err(not_declared) = declared_on(handle, &database) {
        return SendInPreparation::Failed {
            error: error_record(not_declared),
        };
    }
    let send = match checked_send(handle.manifest().send.retain_rerun_input_default, &command) {
        Ok(send) => send,
        Err(error) => {
            return SendInPreparation::Refused {
                error: enqueue_failure_record(&command, &error),
            }
        }
    };
    let installation = match installation_of(handle).await {
        Ok(installation) => installation,
        Err(error) => {
            return SendInPreparation::Failed {
                error: error_record(TaskSendInError::<KeptByCaller>::HandleConnectFailed(error)),
            }
        }
    };
    let statement = send_in_statement(&send, installation);
    SendInPreparation::Prepared {
        statement: statement_record(statement.statement()),
        installation_id: text_of_uuid(installation.as_uuid()),
    }
}

/// The app database `database` as `handle` declares it. Pure.
///
/// Errors: [`TaskSendInError::AppDatabaseNotDeclared`]. Nothing ran.
fn declared_on(
    handle: &LazyHandle,
    database: &AppDatabaseName,
) -> Result<(), TaskSendInError<KeptByCaller>> {
    declared_app_database(handle, database).map_err(TaskSendInError::AppDatabaseNotDeclared)
}

/// The app database `database` as `handle` declares it, for a command of
/// the `_in` family. Pure.
///
/// Errors: [`AppDatabaseNotDeclared`]. Nothing ran.
pub(crate) fn declared_app_database(
    handle: &LazyHandle,
    database: &AppDatabaseName,
) -> Result<(), AppDatabaseNotDeclared> {
    let declared = handle.app_database(database.as_str())?;
    match declared.location() {
        // The statements join the caller's transaction directly.
        AppDatabaseLocation::SameAsHorsiesDatabase => Ok(()),
    }
}

/// The open of `handle`, then the installation id that it gives a command
/// of the `_in` family.
pub(crate) async fn installation_of(
    handle: &LazyHandle,
) -> Result<InstallationId, SendInHandleError> {
    let broker = handle.broker().await.map_err(SendInHandleError::Connect)?;
    broker.send_in_installation().await
}

/// The statement of `send` on `installation`. Panics when the task id is
/// not a UUIDv7: `send_in_command` checked it before.
fn send_in_statement(
    send: &horsies_core::CheckedSend<'_>,
    installation: InstallationId,
) -> SendInStatement {
    send.send_in_statement(installation)
        .unwrap_or_else(|refused| panic!("the checked task id is a command id: {refused}"))
}

/// The answer of `row`, the one row that the caller's driver gave for the
/// statement of the same `request`, `trace` and `installationId` on
/// `database` (an app database that the package resolved). Builds the
/// statement again; reads the handle's manifest; does no I/O.
#[napi(ts_return_type = "NativeEnvelope<SendInAnswerRecord>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn send_in_answer(
    handle: &CoreHandle,
    request: EnqueueRequest,
    trace: TraceArgument,
    installation_id: String,
    database: String,
    row: CallerRowArg,
) -> Envelope<SendInAnswerRecord> {
    let producer = ProducerHandle::of_process(handle);
    sync_call("send_in_answer", || match pure_call_refusal() {
        Some(refusal) => Envelope::Thrown(refusal.thrown()),
        None => match answer_of(&producer, request, trace, &installation_id, &database, row) {
            Ok(answer) => Envelope::Value(answer),
            Err(thrown) => Envelope::Thrown(thrown),
        },
    })
}

/// The answer of `row` for the statement of `request`. Pure apart from the
/// read of the handle's manifest.
fn answer_of(
    producer: &ProducerHandle,
    request: EnqueueRequest,
    trace: TraceArgument,
    installation_id: &str,
    database: &str,
    row: CallerRowArg,
) -> Result<SendInAnswerRecord, NativeThrown> {
    let command = send_in_command(request, trace)?;
    let installation = InstallationId::from_uuid(uuid_of_text("installationId", installation_id)?);
    let database = app_database_name(database)?;
    let send = checked_send(
        producer
            .lazy_handle()
            .manifest()
            .send
            .retain_rerun_input_default,
        &command,
    )
    .map_err(|error| NativeThrown::ClientDefect {
        subject: "sendInAnswer".to_owned(),
        rule: format!("the request is the one that prepareSendIn accepted: {error}"),
    })?;
    let statement = send_in_statement(&send, installation);
    let refused = |detail: String| SendInAnswerRecord::Failed {
        error: error_record(TaskSendInError::<KeptByCaller>::RowRefused {
            database: database.clone(),
            detail,
        }),
    };
    let row = match caller_row(statement.statement(), row) {
        Ok(row) => row,
        Err(refusal) => return Ok(refused(refusal.to_string())),
    };
    Ok(match statement.answer(&row) {
        Ok(command_id) => SendInAnswerRecord::Queued {
            command_id: command_id.to_string(),
        },
        Err(refusal) => SendInAnswerRecord::Failed {
            error: error_record(
                refusal.into_error::<KeptByCaller>(database, statement.command_id()),
            ),
        },
    })
}

/// The recheck of the installation id of the app's handle, after the
/// statement of `request` found the installation `found` (the `found` of
/// its `TRANSACTION_ON_OTHER_DATABASE` error), on `database` (an app
/// database that the package resolved). In a task child through the child
/// host's producer handle, else through `handle`. One read of the handle's
/// own database. When the handle's database holds `found`, the handle keeps
/// it from now on, and the answer holds the statement of the same send on
/// it. Never touches the caller's transaction. A value that breaks a
/// boundary rule resolves with `CLIENT_DEFECT`.
#[napi(ts_return_type = "Promise<NativeEnvelope<SendInRecheckRecord>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn send_in_recheck<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    request: EnqueueRequest,
    trace: TraceArgument,
    found: FoundInstallationRecord,
    database: String,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(SEND_IN_SUBJECT, || {
        recheck_arguments(request, trace, &found, &database).map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<SendInRecheckRecord>(env, thrown),
        Ok((command, found)) => {
            spawn_operation(env, SEND_IN_SUBJECT, CallKind::Read, move |_core| {
                recheck_operation(producer, command, found)
            })
        }
    }
}

/// The checked command and the found installation of a recheck. The app
/// database name is checked and dropped: the recheck reads the handle's own
/// database. Pure.
fn recheck_arguments(
    request: EnqueueRequest,
    trace: TraceArgument,
    found: &FoundInstallationRecord,
    database: &str,
) -> Result<(EnqueueCommand, FoundInstallation), BoundaryRefusal> {
    let _database = app_database_name(database)?;
    Ok((send_in_command(request, trace)?, found.found()?))
}

/// The recheck on the core runtime. Panics when the handle has no connected
/// broker (the prepare of the same send connected it, and a handle keeps its
/// connected broker for its life) or when the command that the prepare
/// accepted no longer passes the core's checks.
async fn recheck_operation(
    producer: ProducerHandle,
    command: EnqueueCommand,
    found: FoundInstallation,
) -> SendInRecheckRecord {
    let handle = producer.lazy_handle();
    let broker = match handle.broker().await {
        Ok(broker) => broker,
        Err(error) => panic!(
            "the prepare of the send connected this handle, and a handle keeps its connected broker: {error}"
        ),
    };
    match broker.recheck_installation(found).await {
        Ok(InstallationRecheck::Reset { current }) => send_again_record(handle, &command, current),
        Ok(InstallationRecheck::Differs) => SendInRecheckRecord::RefusalStands,
        Err(failure) => SendInRecheckRecord::Failed {
            error: error_record(TaskSendInError::<KeptByCaller>::HandleConnectFailed(
                SendInHandleError::InstallationRead(failure),
            )),
        },
    }
}

/// The statement of `command` on `installation`, as the handle's manifest
/// builds it. Pure. Panics as [`recheck_operation`].
fn send_again_record(
    handle: &LazyHandle,
    command: &EnqueueCommand,
    installation: InstallationId,
) -> SendInRecheckRecord {
    let send = checked_send(handle.manifest().send.retain_rerun_input_default, command)
        .unwrap_or_else(|error| {
            panic!("the request is the one that prepareSendIn accepted: {error}")
        });
    let statement = send_in_statement(&send, installation);
    SendInRecheckRecord::SendAgain {
        statement: statement_record(statement.statement()),
        installation_id: text_of_uuid(installation.as_uuid()),
    }
}

/// The read of the failure record of the advance, after the statement was
/// refused as `RELEASE_LINE_NOT_YET_ADVANCED` at the stage `stored`. In a
/// task child through the child host's producer handle, else through
/// `handle`. One read on the app's handle, only when `stored` migrates from
/// a line below this build's line. Never touches the caller's transaction.
/// A stored line outside 1 to 65535 resolves with `CLIENT_DEFECT`.
#[napi(ts_return_type = "Promise<NativeEnvelope<SendInLineRecord>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn send_in_line_record<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    stored: ReleaseLineStageRecord,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(SEND_IN_SUBJECT, || {
        stored.stage().map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<SendInLineRecord>(env, thrown),
        Ok(stage) => spawn_operation(env, SEND_IN_SUBJECT, CallKind::Read, move |_core| {
            line_record_operation(producer, stage)
        }),
    }
}

/// The record read on the core runtime. A handle whose broker does not
/// connect reads no record: the refusal stands, and the cause is logged.
async fn line_record_operation(producer: ProducerHandle, stored: LineStage) -> SendInLineRecord {
    let broker = match producer.lazy_handle().broker().await {
        Ok(broker) => broker,
        Err(error) => {
            tracing::warn!(
                error = %error,
                "the failure record of the advance was not read: the broker could not connect; \
                 the refusal as not yet advanced stands"
            );
            return SendInLineRecord::RefusalStands;
        }
    };
    match broker.not_yet_advanced_record(stored, RELEASE_LINE).await {
        NotYetAdvancedRecord::RefusalStands => SendInLineRecord::RefusalStands,
        NotYetAdvancedRecord::MigrationFailed(failed) => SendInLineRecord::Failed {
            error: error_record(
                TaskSendInError::<KeptByCaller>::ReleaseLineMigrationFailed { failed },
            ),
        },
    }
}

/// The app database name `text`, which the package resolved against the
/// app's declared entries. Pure.
pub(crate) fn app_database_name(text: &str) -> Result<AppDatabaseName, BoundaryRefusal> {
    AppDatabaseName::parse(text).map_err(|_| {
        BoundaryRefusal::new(
            "database",
            "a declared app database name, 1 to 63 bytes of [a-z][a-z0-9_]*",
        )
    })
}

/// The error of a driver failure of the statement on `database`, whose
/// SQLSTATE is `sqlState`. A missing function or table reads the stored
/// release line once on the app's handle (in a task child, the child host's
/// producer handle). The driver error stays with the caller.
#[napi(ts_return_type = "Promise<NativeEnvelope<SendInErrorRecord>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn send_in_failure<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    database: String,
    sql_state: SqlStateRecord,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(SEND_IN_SUBJECT, || {
        failure_arguments(&database, &sql_state).map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<SendInErrorRecord>(env, thrown),
        Ok((database, sql_state)) => {
            spawn_operation(env, SEND_IN_SUBJECT, CallKind::Read, move |_core| {
                failure_operation(producer, database, sql_state)
            })
        }
    }
}

/// The app database and the SQLSTATE of a failure, which the package
/// checked first. Pure.
fn failure_arguments(
    database: &str,
    sql_state: &SqlStateRecord,
) -> Result<(AppDatabaseName, SqlStateOf), BoundaryRefusal> {
    Ok((app_database_name(database)?, sql_state.sql_state()?))
}

/// The failure classification on the core runtime. Panics when the handle
/// has no connected broker: the prepare of the same send connected it, and a
/// handle keeps a connected broker for its life.
async fn failure_operation(
    producer: ProducerHandle,
    database: AppDatabaseName,
    sql_state: SqlStateOf,
) -> SendInErrorRecord {
    match producer.lazy_handle().broker().await {
        Ok(broker) => error_record(broker.send_in_failure(database, sql_state, KeptByCaller).await),
        Err(error) => panic!(
            "the prepare of the send connected this handle, and a handle keeps its connected broker: {error}"
        ),
    }
}

/// The answer of the task send `commandId`, in a task child through the
/// child host's producer handle, else through `handle`. Reads only; installs
/// no schema.
#[napi(ts_return_type = "Promise<NativeEnvelope<CommandRead>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn command_result<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    command_id: String,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(COMMAND_RESULT_SUBJECT, || {
        command_id_of(&command_id).map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<CommandRead>(env, thrown),
        Ok(command_id) => {
            spawn_operation(env, COMMAND_RESULT_SUBJECT, CallKind::Read, move |_core| {
                command_operation(producer, command_id)
            })
        }
    }
}

/// The command id of `text`, which the package parsed first. Pure.
pub(crate) fn command_id_of(text: &str) -> Result<CommandId, BoundaryRefusal> {
    CommandId::parse(text)
        .map_err(|_| BoundaryRefusal::new("commandId", "the canonical text of a UUID of version 7"))
}

/// The read on the core runtime.
async fn command_operation(producer: ProducerHandle, command_id: CommandId) -> CommandRead {
    let broker = match producer.lazy_handle().broker().await {
        Ok(broker) => broker,
        Err(error) => {
            return command_read_failed(&CommandReadError::HandleConnectFailed(
                CommandReadHandleError::Open(error),
            ))
        }
    };
    match broker.task_send_command_result(command_id).await {
        Ok(result) => CommandRead::Read {
            result: command_result_record(result),
        },
        Err(error) => command_read_failed(&error),
    }
}

/// The record of a command's answer. Pure.
fn command_result_record(
    result: CommandResult<TaskSendApplied, TaskSendRefused>,
) -> CommandResultRecord {
    match result {
        CommandResult::Applied(applied) => CommandResultRecord::CommandApplied {
            answer: applied.into(),
        },
        CommandResult::Refused(refused) => CommandResultRecord::CommandRefused {
            refusal: refused.into(),
        },
        CommandResult::Pending => CommandResultRecord::CommandPending,
        CommandResult::NotRecorded => CommandResultRecord::CommandNotRecorded,
    }
}

/// The record of a failed read of a command's answer. Pure.
fn command_read_failed(error: &CommandReadError) -> CommandRead {
    CommandRead::Failed {
        code: error.code().into(),
        message: error.to_string(),
        retry: error.retry().into(),
        error: command_read_error_detail(error),
    }
}

/// The facts of a failed read of a command's answer, of any command kind.
/// Pure.
pub(crate) fn command_read_error_detail(error: &CommandReadError) -> CommandReadErrorDetail {
    match error {
        CommandReadError::HandleConnectFailed(_) => CommandReadErrorDetail::HandleConnectFailed {
            cause: CauseRecord::of(COMMAND_RESULT_SUBJECT, error),
        },
        CommandReadError::ReadFailed(_) => CommandReadErrorDetail::ReadFailed {
            cause: CauseRecord::of(COMMAND_RESULT_SUBJECT, error),
        },
        CommandReadError::AnswerUnreadable { command_id, detail } => {
            CommandReadErrorDetail::AnswerUnreadable {
                command_id: command_id.to_string(),
                detail: detail.clone(),
            }
        }
    }
}

/// Whether `transience` may clear. Pure.
fn is_transient(transience: Transience) -> bool {
    match transience {
        Transience::Transient => true,
        Transience::Permanent => false,
    }
}

/// The record of `error`: its text, the caller's transaction after it, its
/// retry rule, and its facts. Pure.
///
/// Panics for a variant that only a client gives, before any statement: the
/// bridge builds none of them.
fn error_record(error: TaskSendInError<KeptByCaller>) -> SendInErrorRecord {
    SendInErrorRecord {
        code: error.code().into(),
        message: error.to_string(),
        transaction_after: error.transaction_after().into(),
        retry: error.retry().into(),
        error: error_detail(error),
    }
}

/// The facts of `error`. Pure. Panics as [`error_record`].
fn error_detail(error: TaskSendInError<KeptByCaller>) -> SendInErrorDetail {
    match error {
        TaskSendInError::AppDatabaseNotDeclared(not_declared) => {
            SendInErrorDetail::AppDatabaseNotDeclared {
                database: not_declared.database,
                declared: not_declared
                    .declared
                    .iter()
                    .map(|name| name.as_str().to_owned())
                    .collect(),
            }
        }
        TaskSendInError::HandleConnectFailed(cause) => SendInErrorDetail::HandleConnectFailed {
            cause: CauseRecord::of(SEND_IN_SUBJECT, &cause),
        },
        TaskSendInError::ReleaseLineNewer {
            stored,
            own_line: own,
            seen,
        } => SendInErrorDetail::ReleaseLineNewer {
            stored: stored.into(),
            own_line: line_number(own),
            seen: line_advance_seen(seen),
        },
        TaskSendInError::ReleaseLineSuperseded {
            own_line: own,
            to_line,
            seen,
        } => SendInErrorDetail::ReleaseLineSuperseded {
            own_line: line_number(own),
            to_line: line_number(to_line),
            seen: line_advance_seen(seen),
        },
        TaskSendInError::ReleaseLineNotYetAdvanced {
            stored,
            own_line: own,
        } => SendInErrorDetail::ReleaseLineNotYetAdvanced {
            stored: stored.into(),
            own_line: line_number(own),
        },
        TaskSendInError::ReleaseLineMigrationFailed { failed } => {
            SendInErrorDetail::ReleaseLineMigrationFailed {
                from_line: line_number(failed.from),
                to_line: line_number(failed.to),
                own_line: line_number(failed.own_line),
                version: bigint_of_i64(failed.version),
                sqlstate: failed.sqlstate.to_string(),
                failure: failed.failure,
                failed_at: failed.failed_at.to_string(),
            }
        }
        TaskSendInError::TransactionOnOtherDatabase {
            database,
            expected,
            found,
        } => SendInErrorDetail::TransactionOnOtherDatabase {
            database: database.as_str().to_owned(),
            expected_installation_id: text_of_uuid(expected.as_uuid()),
            found: found_installation(found),
        },
        TaskSendInError::Refused {
            command_id,
            refusal,
        } => SendInErrorDetail::Refused {
            command_id: command_id.to_string(),
            refusal: refusal.into(),
        },
        TaskSendInError::HorsiesSchemaMissing {
            database,
            sql_state,
        } => SendInErrorDetail::HorsiesSchemaMissing {
            database: database.as_str().to_owned(),
            sql_state: sql_state.as_str().to_owned(),
        },
        TaskSendInError::ReleaseLineNotRead {
            database,
            sql_state,
            cause,
        } => SendInErrorDetail::ReleaseLineNotRead {
            database: database.as_str().to_owned(),
            sql_state: sql_state.as_str().to_owned(),
            cause: CauseRecord::of(SEND_IN_SUBJECT, &cause),
        },
        TaskSendInError::StatementFailed {
            database,
            sql_state,
            driver_error: KeptByCaller,
        } => SendInErrorDetail::StatementFailed {
            database: database.as_str().to_owned(),
            sql_state: SqlStateRecord::of(sql_state),
        },
        TaskSendInError::RowRefused { database, detail } => SendInErrorDetail::RowRefused {
            database: database.as_str().to_owned(),
            detail,
        },
        TaskSendInError::Suppressed
        | TaskSendInError::AsyncContext
        | TaskSendInError::ValidationFailed { .. }
        | TaskSendInError::PayloadTooLarge { .. }
        | TaskSendInError::TransactionNotUsable { .. } => {
            panic!("the bridge gives only the send errors of the statement and of the app's handle; got: {error}")
        }
    }
}

/// The record of how a command learned that the database moved past this
/// build's line. Pure.
pub(crate) fn line_advance_seen(seen: LineAdvanceSeen) -> LineAdvanceSeenRecord {
    match seen {
        LineAdvanceSeen::FenceAnswered => LineAdvanceSeenRecord::FenceAnswered,
        LineAdvanceSeen::MissingFunction { sql_state } => LineAdvanceSeenRecord::MissingFunction {
            sql_state: sql_state.as_str().to_owned(),
        },
    }
}

/// The record of the installation that the statement found. Pure.
pub(crate) fn found_installation(found: FoundInstallation) -> FoundInstallationRecord {
    match found {
        FoundInstallation::Recorded(id) => FoundInstallationRecord::Recorded {
            installation_id: text_of_uuid(id.as_uuid()),
        },
        FoundInstallation::NotRecorded => FoundInstallationRecord::NotRecorded,
    }
}

impl CoreFailureSource for SendInHandleError {
    fn cause_class(&self) -> FailureCause {
        match self {
            Self::Connect(error) | Self::ClientFamily(error) | Self::SchemaInstall(error) => {
                error.failure_cause()
            }
            Self::InstallationRead(failure) => installation_read_cause(failure),
            Self::InstallationNotRecorded | Self::NoInstallationTable => {
                FailureCause::PreconditionFailed
            }
        }
    }
    fn cause_retryable(&self) -> bool {
        is_transient(self.transience())
    }
}

/// The class of a failed read of the installation id. Pure.
fn installation_read_cause(failure: &horsies_core::InstallationQueryFailure) -> FailureCause {
    match failure {
        horsies_core::InstallationQueryFailure::Statement(statement) => statement.failure_cause(),
        horsies_core::InstallationQueryFailure::PoolsNotReopened(_) => {
            FailureCause::PreconditionFailed
        }
        horsies_core::InstallationQueryFailure::RowUndecodable(_) => {
            FailureCause::ContractViolation
        }
    }
}

impl CoreFailureSource for LineReadFailure {
    fn cause_class(&self) -> FailureCause {
        match self {
            Self::ReadFailed(failure) => failure.failure_cause(),
            Self::PoolsNotReopened(_) => FailureCause::PreconditionFailed,
            Self::LineUnreadable { .. } => FailureCause::ContractViolation,
        }
    }
    fn cause_retryable(&self) -> bool {
        is_transient(self.transience())
    }
}

impl CoreFailureSource for CommandReadError {
    fn cause_class(&self) -> FailureCause {
        match self {
            Self::ReadFailed(failure) => failure.failure_cause(),
            Self::HandleConnectFailed(CommandReadHandleError::Open(error)) => error.failure_cause(),
            Self::HandleConnectFailed(CommandReadHandleError::PoolsNotReopened(_)) => {
                FailureCause::PreconditionFailed
            }
            Self::AnswerUnreadable { .. } => FailureCause::ContractViolation,
        }
    }
    fn cause_retryable(&self) -> bool {
        is_transient(self.transience())
    }
}

/// The outcome of the core's check of the app database names of an app
/// config.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppDatabasesCheck {
    Accepted,
    /// The refusal with the core's code of the rule
    /// (`AppDatabasesRefused::code`, `HRS-235`).
    Refused {
        refusal: CoreRefusal,
    },
}

/// Check the app database names `names` of an app config, in the order that
/// the config gives them, by the core's rule (`AppDatabases::new`): each
/// name 1 to 63 bytes of `[a-z][a-z0-9_]*`, each once, at most 64. The
/// package calls it before the core reads the config text, whose reader
/// refuses the same names. Pure: starts nothing.
#[napi(ts_return_type = "NativeEnvelope<AppDatabasesCheck>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn check_app_databases(names: Vec<String>) -> Envelope<AppDatabasesCheck> {
    sync_call("check_app_databases", || {
        Envelope::Value(app_databases_check(&names))
    })
}

/// The core's check of `names`. Pure.
fn app_databases_check(names: &[String]) -> AppDatabasesCheck {
    let entries = names
        .iter()
        .map(|name| (name.as_str(), AppDatabaseLocation::SameAsHorsiesDatabase));
    match AppDatabases::new(entries) {
        Ok(_declared) => AppDatabasesCheck::Accepted,
        Err(refused) => AppDatabasesCheck::Refused {
            refusal: CoreRefusal::coded(
                refused.code(),
                format!("invalid app databases: {refused}"),
                vec![format!("the names, in the order given: {names:?}")],
                RefusalHelp::Help {
                    line: format!(
                        "name each app database with 1 to {APP_DATABASE_NAME_MAX_BYTES} bytes of [a-z][a-z0-9_]*, for example \"core\", and declare at most {MAX_APP_DATABASES}"
                    ),
                },
            ),
        },
    }
}

#[cfg(test)]
mod tests;
