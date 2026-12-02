//! The rerun of a terminal task in a transaction that the caller owns, as a
//! command of the `_in` family, and the read of a rerun command's answer,
//! over the core's steps (`horsies_core::{rerun_in_read, RerunInRead,
//! RerunInWrite}`, `PostgresBroker::{send_in_installation,
//! caller_statement_failure, rerun_command_answer}`).
//!
//! - `prepareRerunIn`: the app database as the handle declares it, the mint
//!   of the command id (the id of the new task), what the app's handle gives
//!   the rerun (`PostgresBroker::send_in_installation`: the schema install by
//!   the handle's schema mode, the client family check, the installation
//!   id), the send instant from the core's clock, then the first statement
//!   (`horsies_rerun_in_read`). The facts of the rerun (`RerunInFacts`: the
//!   command id, the installation id, the send instant) go back with it.
//! - `decideRerunIn`: the second statement, decided from the row of the
//!   first (`RerunInRead::decide`), or the error that ends the rerun.
//! - `rerunInAnswer`: the answer of the row of the second statement
//!   (`RerunInWrite::answer`).
//! - `rerunInFailure`: the error of a driver failure of either statement,
//!   by its SQLSTATE (`PostgresBroker::caller_statement_failure`).
//! - `rerunInLineRecord`: after a statement was refused as
//!   `RELEASE_LINE_NOT_YET_ADVANCED`, the read of the failure record of the
//!   advance (`PostgresBroker::not_yet_advanced_record`). Reads only.
//! - `rerunCommandResult`: the answer of a rerun command by its command id
//!   (`PostgresBroker::rerun_command_answer`). Reads only.
//!
//! `decideRerunIn` and `rerunInAnswer` build each statement again from the
//! same command, policy, trace, codes, facts and rows, so they hold no
//! state between the calls and a seat isolate can relay each of them. They
//! do no I/O. The client family of every rerun here is `TYPESCRIPT`.
//!
//! Every error record carries the core's code of its class
//! (`RerunInError::code`), its text, the caller's transaction after it
//! (`RerunInError::transaction_after`) and its retry rule
//! (`RerunInError::retry`). The records that a rerun shares with a send in
//! the caller's transaction are the records of `send_in.rs`.
//!
//! In a task child each call goes through the child host's producer handle,
//! as a send in the caller's transaction does (`ProducerHandle`). Every
//! expected failure is a value; a value that the package should have
//! refused first throws `CLIENT_DEFECT`.

use chrono::{DateTime, Utc};
use horsies_core::core::config::app_databases::AppDatabaseName;
use horsies_core::{
    rerun_in_read, ClientFamily, CommandId, CommandReadError, CommandReadHandleError,
    CommandResult, InputDisposition, InstallationId, LineStage, NotYetAdvancedRecord,
    RegisteredTaskCodes, RerunApplied, RerunInError, RerunInErrorCode, RerunInRead, RerunInWrite,
    RerunRefused, SqlStateOf, TaskSendError, RELEASE_LINE,
};
use napi::bindgen_prelude::{BigInt, Object};
use napi::Env;
use napi_derive::napi;

use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::{guarded_start, spawn_operation};
use crate::call::thrown::{Envelope, NativeThrown};
use crate::facades::rerun::arguments::{
    registered_task_codes, rerun_command, rerun_policy, RegisteredTaskCodesArg, RerunCommandArg,
    RerunPolicyArg,
};
use crate::facades::rerun::caller_values::{
    caller_row, statement_record, CallerRowArg, CallerStatementRecord,
};
use crate::facades::rerun::records::{
    absence_reason_name, not_eligible_name, stored_family, AbsenceReasonName, NotEligibleName,
    StoredFamilyRecord,
};
use crate::handle::core_handle::CoreHandle;
use crate::process_core::runtime::pure_call_refusal;
use crate::sends::early_end::thrown_now;
use crate::sends::producer_handle::ProducerHandle;
use crate::sends::send_in::{
    app_database_name, command_id_of, command_read_error_detail, declared_app_database,
    found_installation, installation_of, line_advance_seen, line_number, CommandReadErrorCodeName,
    CommandReadErrorDetail, FoundInstallationRecord, KeptByCaller, LineAdvanceSeenRecord,
    ReleaseLineStageRecord, SendInRetryName, SqlStateRecord, TransactionAfterName,
};
use crate::values::boundary::{
    bigint_of_i64, epoch_micros_of, instant_of_epoch_micros, text_of_uuid, uuid_of_text,
    BoundaryRefusal,
};
use crate::values::catalog_values::RawCatalogError;
use crate::values::core_failures::CauseRecord;
use crate::values::trace_carrier::TraceArgument;

/// A rerun error of the core, as the bridge converts it: the package keeps
/// the error of the caller's driver.
type BridgeRerunError = RerunInError<KeptByCaller>;

/// The subject of the calls of a rerun in the caller's transaction.
const RERUN_IN_SUBJECT: &str = "rerun_in";

/// The subject of the read of a rerun command's answer.
const RERUN_COMMAND_SUBJECT: &str = "rerun_command_result";

/// The client family of every rerun in the caller's transaction.
const OWN_FAMILY: ClientFamily = ClientFamily::TypeScript;

/// The code of the class of a failed rerun in the caller's transaction (the
/// core's `RerunInErrorCode`, with the wire texts of its generated
/// catalog).
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RerunInErrorCodeName {
    AsyncContext,
    ValidationFailed,
    AppDatabaseNotDeclared,
    TransactionNotUsable,
    HandleConnectFailed,
    ReleaseLineNewer,
    ReleaseLineSuperseded,
    ReleaseLineNotYetAdvanced,
    ReleaseLineMigrationFailed,
    TransactionOnOtherDatabase,
    Refused,
    ClientFamilyMismatch,
    UnknownStoredFamily,
    IdempotencyKeyRefused,
    RetryCodeNotDeclared,
    TaskNotRegistered,
    HorsiesSchemaMissing,
    ReleaseLineNotRead,
    StatementFailed,
    RowRefused,
}

impl From<RerunInErrorCode> for RerunInErrorCodeName {
    fn from(code: RerunInErrorCode) -> Self {
        match code {
            RerunInErrorCode::AsyncContext => Self::AsyncContext,
            RerunInErrorCode::ValidationFailed => Self::ValidationFailed,
            RerunInErrorCode::AppDatabaseNotDeclared => Self::AppDatabaseNotDeclared,
            RerunInErrorCode::TransactionNotUsable => Self::TransactionNotUsable,
            RerunInErrorCode::HandleConnectFailed => Self::HandleConnectFailed,
            RerunInErrorCode::ReleaseLineNewer => Self::ReleaseLineNewer,
            RerunInErrorCode::ReleaseLineSuperseded => Self::ReleaseLineSuperseded,
            RerunInErrorCode::ReleaseLineNotYetAdvanced => Self::ReleaseLineNotYetAdvanced,
            RerunInErrorCode::ReleaseLineMigrationFailed => Self::ReleaseLineMigrationFailed,
            RerunInErrorCode::TransactionOnOtherDatabase => Self::TransactionOnOtherDatabase,
            RerunInErrorCode::Refused => Self::Refused,
            RerunInErrorCode::ClientFamilyMismatch => Self::ClientFamilyMismatch,
            RerunInErrorCode::UnknownStoredFamily => Self::UnknownStoredFamily,
            RerunInErrorCode::IdempotencyKeyRefused => Self::IdempotencyKeyRefused,
            RerunInErrorCode::RetryCodeNotDeclared => Self::RetryCodeNotDeclared,
            RerunInErrorCode::TaskNotRegistered => Self::TaskNotRegistered,
            RerunInErrorCode::HorsiesSchemaMissing => Self::HorsiesSchemaMissing,
            RerunInErrorCode::ReleaseLineNotRead => Self::ReleaseLineNotRead,
            RerunInErrorCode::StatementFailed => Self::StatementFailed,
            RerunInErrorCode::RowRefused => Self::RowRefused,
        }
    }
}

/// The facts of one rerun that the prepare fixed: the command id (the id of
/// the new task), the installation id of the app's handle, and the send
/// instant of the new task in epoch microseconds. The package passes them
/// back to each later call of the same rerun.
#[napi(object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RerunInFacts {
    pub command_id: String,
    pub installation_id: String,
    pub sent_at_micros: BigInt,
}

/// The refused answer of a rerun (the core's `RerunRefused`).
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunRefusedRecord {
    SourceLive {
        source_task_id: String,
    },
    SourceAbsent {
        source_task_id: String,
        reason: AbsenceReasonName,
    },
    /// `detail`: the core's bounded text (`RefusalDetail`).
    SourceCorrupt {
        source_task_id: String,
        detail: String,
    },
    NotEligible {
        source_task_id: String,
        reason: NotEligibleName,
    },
    InputUnavailable {
        source_task_id: String,
        disposition: InputDispositionName,
    },
    /// `detail`: the core's bounded text (`RefusalDetail`).
    InputCorrupt {
        source_task_id: String,
        detail: String,
    },
    KeyConflict {
        source_task_id: String,
        owner_task_id: String,
    },
    RetentionClassNotRegistered {
        source_task_id: String,
        class_key: String,
    },
}

/// Why the source of a rerun stores no input (the core's
/// `InputDisposition`, with the wire texts of its generated catalog).
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputDispositionName {
    OverBound,
    DeclinedByPolicy,
    NeverEligible,
}

impl From<InputDisposition> for InputDispositionName {
    fn from(disposition: InputDisposition) -> Self {
        match disposition {
            InputDisposition::OverBound => Self::OverBound,
            InputDisposition::DeclinedByPolicy => Self::DeclinedByPolicy,
            InputDisposition::NeverEligible => Self::NeverEligible,
        }
    }
}

impl From<RerunRefused> for RerunRefusedRecord {
    fn from(refused: RerunRefused) -> Self {
        let source = text_of_uuid(refused.source_task_id());
        match refused {
            RerunRefused::SourceLive { .. } => Self::SourceLive {
                source_task_id: source,
            },
            RerunRefused::SourceAbsent { reason, .. } => Self::SourceAbsent {
                source_task_id: source,
                reason: absence_reason_name(reason),
            },
            RerunRefused::SourceCorrupt { detail, .. } => Self::SourceCorrupt {
                source_task_id: source,
                detail: detail.as_str().to_owned(),
            },
            RerunRefused::NotEligible { reason, .. } => Self::NotEligible {
                source_task_id: source,
                reason: not_eligible_name(reason),
            },
            RerunRefused::InputUnavailable { disposition, .. } => Self::InputUnavailable {
                source_task_id: source,
                disposition: disposition.into(),
            },
            RerunRefused::InputCorrupt { detail, .. } => Self::InputCorrupt {
                source_task_id: source,
                detail: detail.as_str().to_owned(),
            },
            RerunRefused::KeyConflict { owner_task_id, .. } => Self::KeyConflict {
                source_task_id: source,
                owner_task_id: text_of_uuid(owner_task_id),
            },
            RerunRefused::RetentionClassNotRegistered { class_key, .. } => {
                Self::RetentionClassNotRegistered {
                    source_task_id: source,
                    class_key,
                }
            }
        }
    }
}

/// The applied answer of a rerun (the core's `RerunApplied`).
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunAppliedRecord {
    Enqueued {
        new_task_id: String,
        source_task_id: String,
        rerun_root_task_id: String,
    },
    KeyReplayed {
        existing_task_id: String,
    },
}

impl From<RerunApplied> for RerunAppliedRecord {
    fn from(applied: RerunApplied) -> Self {
        match applied {
            RerunApplied::Enqueued {
                new_task_id,
                source_task_id,
                rerun_root_task_id,
            } => Self::Enqueued {
                new_task_id: text_of_uuid(new_task_id),
                source_task_id: text_of_uuid(source_task_id),
                rerun_root_task_id: text_of_uuid(rerun_root_task_id),
            },
            RerunApplied::KeyReplayed { existing_task_id } => Self::KeyReplayed {
                existing_task_id: text_of_uuid(existing_task_id),
            },
        }
    }
}

/// Why a rerun in the caller's transaction did not give `Queued`, from the
/// prepare on: the variants of the core's `RerunInError` that the core
/// decides. The variants before any call (the app database name of the
/// package's check, the state of the caller's connection) are the
/// package's.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunInErrorDetail {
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
    /// The statements refused the command `command_id` (the canonical text
    /// of a UUIDv7, the id of the new task).
    Refused {
        command_id: String,
        refusal: RerunRefusedRecord,
    },
    ClientFamilyMismatch {
        stored: StoredFamilyRecord,
    },
    UnknownStoredFamily {
        stored: String,
    },
    IdempotencyKeyRefused,
    RetryCodeNotDeclared {
        task_name: String,
        retry_code: String,
    },
    TaskNotRegistered {
        task_name: String,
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

/// One error of a rerun in the caller's transaction: the core's code of
/// its class, the core's text, the caller's transaction after it, its retry
/// rule, and its facts.
#[napi(object, object_from_js = false)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RerunInErrorRecord {
    pub code: RerunInErrorCodeName,
    pub message: String,
    pub transaction_after: TransactionAfterName,
    pub retry: SendInRetryName,
    pub error: RerunInErrorDetail,
}

/// What the prepare of a rerun gives.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunInPreparation {
    /// Run `statement` in the caller's transaction, then give its row to
    /// `decideRerunIn` with `facts`.
    Prepared {
        statement: CallerStatementRecord,
        facts: RerunInFacts,
    },
    /// The command id could not be minted: the send's class
    /// `VALIDATION_FAILED` of the task send catalog
    /// (`RerunInError::of_mint_refused`). No statement ran.
    Refused { error: RawCatalogError },
    /// The app database is not declared, or the app's handle could not give
    /// the installation id. No statement ran.
    Failed { error: RerunInErrorRecord },
}

/// What the row of the first statement decides.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunInDecision {
    /// Run `statement` in the caller's transaction, then give its row to
    /// `rerunInAnswer`: the new task of an eligible source, or the recorded
    /// refusal of the source.
    Write { statement: CallerStatementRecord },
    /// The rerun ends: an answer of the fence or of the installation check,
    /// a check of the row, an unregistered retention class, or a row outside
    /// the statement's contract.
    Failed { error: RerunInErrorRecord },
}

/// The answer of the row of the second statement.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunInAnswerRecord {
    /// The rerun is recorded and not refused.
    Queued {
        command_id: String,
    },
    Failed {
        error: RerunInErrorRecord,
    },
}

/// What the failure record of the advance adds to a refusal as
/// `RELEASE_LINE_NOT_YET_ADVANCED`.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunInLineRecord {
    /// No failed migration is recorded, or the read of the record failed:
    /// the refusal as `RELEASE_LINE_NOT_YET_ADVANCED` stands.
    RefusalStands,
    /// The stored line records a migration of the advance that failed for
    /// good: `error` is `RELEASE_LINE_MIGRATION_FAILED`.
    Failed { error: RerunInErrorRecord },
}

/// The answer of a rerun command, as the database records it.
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
pub enum RerunCommandResultRecord {
    CommandApplied { answer: RerunAppliedRecord },
    CommandRefused { refusal: RerunRefusedRecord },
    CommandPending,
    CommandNotRecorded,
}

/// The read of one rerun command's answer.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RerunCommandRead {
    Read {
        result: RerunCommandResultRecord,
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

/// The checked arguments of a prepare.
struct PrepareArguments {
    command: horsies_core::RerunCommand,
    policy: horsies_core::RerunEnqueuePolicy,
    database: AppDatabaseName,
}

/// The app database, the command id, the installation id and the first
/// statement of one rerun of `command` with `policy` in the caller's
/// transaction on `database`. In a task child through the child host's
/// producer handle, else through `handle`. A value that breaks a boundary
/// rule resolves with `CLIENT_DEFECT`. Writes: the schema install of the
/// handle under `MIGRATE_AND_VALIDATE`, on the handle's own connections;
/// never the caller's transaction.
#[napi(ts_return_type = "Promise<NativeEnvelope<RerunInPreparation>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn prepare_rerun_in<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    command: RerunCommandArg,
    policy: RerunPolicyArg,
    database: String,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(RERUN_IN_SUBJECT, || {
        prepare_arguments(command, &policy, &database).map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<RerunInPreparation>(env, thrown),
        Ok(arguments) => spawn_operation(env, RERUN_IN_SUBJECT, CallKind::Write, move |_core| {
            prepare_operation(producer, arguments)
        }),
    }
}

/// The checked arguments of a prepare. Pure.
fn prepare_arguments(
    command: RerunCommandArg,
    policy: &RerunPolicyArg,
    database: &str,
) -> Result<PrepareArguments, BoundaryRefusal> {
    Ok(PrepareArguments {
        command: rerun_command(command)?,
        policy: rerun_policy(policy)?,
        database: app_database_name(database)?,
    })
}

/// The prepare on the core runtime, in the order of the Rust client's
/// `rerun_task_in`: the app database as the handle declares it, the mint of
/// the command id, the open of the handle and what it gives the rerun, then
/// the send instant and the first statement.
async fn prepare_operation(
    producer: ProducerHandle,
    arguments: PrepareArguments,
) -> RerunInPreparation {
    let handle = producer.lazy_handle();
    let failed = |error: BridgeRerunError| RerunInPreparation::Failed {
        error: error_record(error),
    };
    if let Err(not_declared) = declared_app_database(handle, &arguments.database) {
        return failed(RerunInError::AppDatabaseNotDeclared(not_declared));
    }
    let command_id = match CommandId::mint() {
        Ok(command_id) => command_id,
        Err(refused) => return mint_refused(BridgeRerunError::of_mint_refused(&refused)),
    };
    let installation = match installation_of(handle).await {
        Ok(installation) => installation,
        Err(error) => return failed(RerunInError::HandleConnectFailed(error)),
    };
    let read = rerun_in_read(
        &arguments.command,
        &arguments.policy,
        command_id,
        installation,
    );
    RerunInPreparation::Prepared {
        statement: statement_record(read.statement()),
        facts: RerunInFacts {
            command_id: command_id.to_string(),
            installation_id: text_of_uuid(installation.as_uuid()),
            sent_at_micros: epoch_micros_of(Utc::now()),
        },
    }
}

/// The prepare answer of a command id that could not be minted: the
/// send's class `VALIDATION_FAILED`, which the core gives for the same
/// failure. Pure.
///
/// Panics for another variant: `RerunInError::of_mint_refused` gives only
/// `ValidationFailed`.
fn mint_refused(error: BridgeRerunError) -> RerunInPreparation {
    let RerunInError::ValidationFailed { message, cause } = error else {
        panic!("the core's mint refusal of a rerun is ValidationFailed; got: {error}");
    };
    RerunInPreparation::Refused {
        error: RawCatalogError::of(
            RERUN_IN_SUBJECT,
            &TaskSendError::ValidationFailed { message, cause },
        ),
    }
}

/// The first statement of one rerun, with what the decision on its row
/// needs.
struct RerunInStep {
    read: RerunInRead,
    codes: RegisteredTaskCodes,
    sent_at: DateTime<Utc>,
    database: AppDatabaseName,
}

/// The values of one call after the prepare, as the core takes them.
struct StepArguments<'a> {
    command: RerunCommandArg,
    policy: &'a RerunPolicyArg,
    trace: TraceArgument,
    codes: &'a RegisteredTaskCodesArg,
    facts: &'a RerunInFacts,
    database: &'a str,
}

/// The first statement of the rerun that `arguments` name, built again.
/// Pure.
///
/// Errors: the [`BoundaryRefusal`] of the first value that breaks a
/// boundary rule; the package passes the values that the prepare accepted.
fn step_of(arguments: StepArguments<'_>) -> Result<RerunInStep, BoundaryRefusal> {
    let command = rerun_command(arguments.command)?.with_trace(arguments.trace.send_trace()?);
    let policy = rerun_policy(arguments.policy)?;
    let command_id = command_id_of(&arguments.facts.command_id)?;
    let installation = InstallationId::from_uuid(uuid_of_text(
        "installationId",
        &arguments.facts.installation_id,
    )?);
    Ok(RerunInStep {
        read: rerun_in_read(&command, &policy, command_id, installation),
        codes: registered_task_codes(arguments.codes)?,
        sent_at: instant_of_epoch_micros("sentAtMicros", &arguments.facts.sent_at_micros)?,
        database: app_database_name(arguments.database)?,
    })
}

/// The second statement of `step`, decided from `read_row`, the row that
/// the caller's driver gave for the first statement. Pure.
///
/// Errors: the rerun error that ends the rerun, with the command id.
fn written(step: &RerunInStep, read_row: CallerRowArg) -> Result<RerunInWrite, BridgeRerunError> {
    let row = caller_row(step.read.statement(), read_row).map_err(|refused| {
        BridgeRerunError::RowRefused {
            database: step.database.clone(),
            detail: refused.to_string(),
        }
    })?;
    step.read
        .decide(&row, &step.codes, OWN_FAMILY, step.sent_at)
        .map_err(|stop| stop.into_error(step.database.clone(), step.read.command_id()))
}

/// The second statement of one rerun, decided from `readRow`, the one row
/// that the caller's driver gave for the first statement of the same
/// command, policy and facts on `database`. The new task stores the carrier
/// of `trace`; `codes` are the declared custom codes of the calling app's
/// tasks, which the stored retry list of the source is checked against. Does
/// no I/O.
#[napi(ts_return_type = "NativeEnvelope<RerunInDecision>")]
#[allow(
    clippy::needless_pass_by_value,
    clippy::too_many_arguments,
    reason = "napi-rs passes the arguments of a JavaScript call by value, one per value of the rerun"
)]
pub fn decide_rerun_in(
    command: RerunCommandArg,
    policy: RerunPolicyArg,
    trace: TraceArgument,
    codes: RegisteredTaskCodesArg,
    facts: RerunInFacts,
    database: String,
    read_row: CallerRowArg,
) -> Envelope<RerunInDecision> {
    sync_call("decide_rerun_in", || {
        let arguments = StepArguments {
            command,
            policy: &policy,
            trace,
            codes: &codes,
            facts: &facts,
            database: &database,
        };
        match checked_step(arguments) {
            Err(thrown) => Envelope::Thrown(thrown),
            Ok(step) => Envelope::Value(match written(&step, read_row) {
                Ok(write) => RerunInDecision::Write {
                    statement: statement_record(write.statement()),
                },
                Err(error) => RerunInDecision::Failed {
                    error: error_record(error),
                },
            }),
        }
    })
}

/// The step of `arguments` after the fork and stop rules.
///
/// Errors: the thrown code of a forked or stopped core process, or
/// `CLIENT_DEFECT` for a value that breaks a boundary rule.
fn checked_step(arguments: StepArguments<'_>) -> Result<RerunInStep, NativeThrown> {
    if let Some(refusal) = pure_call_refusal() {
        return Err(refusal.thrown());
    }
    Ok(step_of(arguments)?)
}

/// The answer of `writeRow`, the one row that the caller's driver gave for
/// the second statement, which `decideRerunIn` gave for the same values and
/// `readRow`. Builds both statements again; does no I/O. A `readRow` for
/// which the decision gives no second statement is a defect of the package:
/// `CLIENT_DEFECT`.
#[napi(ts_return_type = "NativeEnvelope<RerunInAnswerRecord>")]
#[allow(
    clippy::needless_pass_by_value,
    clippy::too_many_arguments,
    reason = "napi-rs passes the arguments of a JavaScript call by value, one per value of the rerun"
)]
pub fn rerun_in_answer(
    command: RerunCommandArg,
    policy: RerunPolicyArg,
    trace: TraceArgument,
    codes: RegisteredTaskCodesArg,
    facts: RerunInFacts,
    database: String,
    read_row: CallerRowArg,
    write_row: CallerRowArg,
) -> Envelope<RerunInAnswerRecord> {
    sync_call("rerun_in_answer", || {
        let arguments = StepArguments {
            command,
            policy: &policy,
            trace,
            codes: &codes,
            facts: &facts,
            database: &database,
        };
        match checked_step(arguments)
            .and_then(|step| decided_write(&step, read_row).map(|write| (step, write)))
        {
            Err(thrown) => Envelope::Thrown(thrown),
            Ok((step, write)) => Envelope::Value(answer_of(&step, &write, write_row)),
        }
    })
}

/// The second statement that the decision on `read_row` gave.
///
/// Errors: `CLIENT_DEFECT` when the decision gives no second statement: the
/// package passes only a row for which `decideRerunIn` gave one.
fn decided_write(step: &RerunInStep, read_row: CallerRowArg) -> Result<RerunInWrite, NativeThrown> {
    written(step, read_row).map_err(|error| NativeThrown::ClientDefect {
        subject: "rerunInAnswer".to_owned(),
        rule: format!(
            "the read row is one for which decideRerunIn gave the second statement: {error}"
        ),
    })
}

/// The answer of `write_row` for `write`. Pure.
fn answer_of(
    step: &RerunInStep,
    write: &RerunInWrite,
    write_row: CallerRowArg,
) -> RerunInAnswerRecord {
    let failed = |error: BridgeRerunError| RerunInAnswerRecord::Failed {
        error: error_record(error),
    };
    let row = match caller_row(write.statement(), write_row) {
        Ok(row) => row,
        Err(refused) => {
            return failed(RerunInError::RowRefused {
                database: step.database.clone(),
                detail: refused.to_string(),
            })
        }
    };
    match write.answer(&row) {
        Ok(_applied) => RerunInAnswerRecord::Queued {
            command_id: write.command_id().to_string(),
        },
        Err(stop) => failed(stop.into_error(step.database.clone(), write.command_id())),
    }
}

/// The error of a driver failure of a statement of a rerun on `database`,
/// whose SQLSTATE is `sqlState`. A missing function or table reads the
/// stored release line once on the app's handle (in a task child, the child
/// host's producer handle). The driver error stays with the caller.
#[napi(ts_return_type = "Promise<NativeEnvelope<RerunInErrorRecord>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn rerun_in_failure<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    database: String,
    sql_state: SqlStateRecord,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(RERUN_IN_SUBJECT, || {
        failure_arguments(&database, &sql_state).map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<RerunInErrorRecord>(env, thrown),
        Ok((database, sql_state)) => {
            spawn_operation(env, RERUN_IN_SUBJECT, CallKind::Read, move |_core| {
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
/// has no connected broker: the prepare of the same rerun connected it, and
/// a handle keeps a connected broker for its life.
async fn failure_operation(
    producer: ProducerHandle,
    database: AppDatabaseName,
    sql_state: SqlStateOf,
) -> RerunInErrorRecord {
    match producer.lazy_handle().broker().await {
        Ok(broker) => error_record(
            broker
                .caller_statement_failure(database, sql_state, KeptByCaller)
                .await
                .into(),
        ),
        Err(error) => panic!(
            "the prepare of the rerun connected this handle, and a handle keeps its connected broker: {error}"
        ),
    }
}

/// The read of the failure record of the advance, after a statement of the
/// rerun was refused as `RELEASE_LINE_NOT_YET_ADVANCED` at the stage
/// `stored`. In a task child through the child host's producer handle, else
/// through `handle`. One read on the app's handle, only when `stored`
/// migrates from a line below this build's line. Never touches the caller's
/// transaction. A stored line outside 1 to 65535 resolves with
/// `CLIENT_DEFECT`.
#[napi(ts_return_type = "Promise<NativeEnvelope<RerunInLineRecord>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn rerun_in_line_record<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    stored: ReleaseLineStageRecord,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(RERUN_IN_SUBJECT, || {
        stored.stage().map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<RerunInLineRecord>(env, thrown),
        Ok(stage) => spawn_operation(env, RERUN_IN_SUBJECT, CallKind::Read, move |_core| {
            line_record_operation(producer, stage)
        }),
    }
}

/// The record read on the core runtime. A handle whose broker does not
/// connect reads no record: the refusal stands, and the cause is logged.
async fn line_record_operation(producer: ProducerHandle, stored: LineStage) -> RerunInLineRecord {
    let broker = match producer.lazy_handle().broker().await {
        Ok(broker) => broker,
        Err(error) => {
            tracing::warn!(
                error = %error,
                "the failure record of the advance was not read: the broker could not connect; \
                 the refusal as not yet advanced stands"
            );
            return RerunInLineRecord::RefusalStands;
        }
    };
    match broker.not_yet_advanced_record(stored, RELEASE_LINE).await {
        NotYetAdvancedRecord::RefusalStands => RerunInLineRecord::RefusalStands,
        NotYetAdvancedRecord::MigrationFailed(failed) => RerunInLineRecord::Failed {
            error: error_record(BridgeRerunError::ReleaseLineMigrationFailed { failed }),
        },
    }
}

/// The answer of the rerun command `commandId`, in a task child through the
/// child host's producer handle, else through `handle`. Reads only; installs
/// no schema.
#[napi(ts_return_type = "Promise<NativeEnvelope<RerunCommandRead>>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn rerun_command_result<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    command_id: String,
) -> napi::Result<Object<'env>> {
    let producer = ProducerHandle::of_process(handle);
    let checked = guarded_start(RERUN_COMMAND_SUBJECT, || {
        command_id_of(&command_id).map_err(NativeThrown::from)
    });
    match checked {
        Err(thrown) => thrown_now::<RerunCommandRead>(env, thrown),
        Ok(command_id) => {
            spawn_operation(env, RERUN_COMMAND_SUBJECT, CallKind::Read, move |_core| {
                command_operation(producer, command_id)
            })
        }
    }
}

/// The read on the core runtime.
async fn command_operation(producer: ProducerHandle, command_id: CommandId) -> RerunCommandRead {
    let broker = match producer.lazy_handle().broker().await {
        Ok(broker) => broker,
        Err(error) => {
            return read_failed(&CommandReadError::HandleConnectFailed(
                CommandReadHandleError::Open(error),
            ))
        }
    };
    match broker.rerun_command_answer(command_id).await {
        Ok(result) => RerunCommandRead::Read {
            result: command_result_record(result),
        },
        Err(error) => read_failed(&error),
    }
}

/// The record of a rerun command's answer. Pure.
fn command_result_record(
    result: CommandResult<RerunApplied, RerunRefused>,
) -> RerunCommandResultRecord {
    match result {
        CommandResult::Applied(applied) => RerunCommandResultRecord::CommandApplied {
            answer: applied.into(),
        },
        CommandResult::Refused(refused) => RerunCommandResultRecord::CommandRefused {
            refusal: refused.into(),
        },
        CommandResult::Pending => RerunCommandResultRecord::CommandPending,
        CommandResult::NotRecorded => RerunCommandResultRecord::CommandNotRecorded,
    }
}

/// The record of a failed read of a rerun command's answer. Pure.
fn read_failed(error: &CommandReadError) -> RerunCommandRead {
    RerunCommandRead::Failed {
        code: error.code().into(),
        message: error.to_string(),
        retry: error.retry().into(),
        error: command_read_error_detail(error),
    }
}

/// The record of `error`: the core's code of its class, its text, the
/// caller's transaction after it, its retry rule, and its facts. Pure.
///
/// Panics for a variant that only a client gives, before any call: the
/// bridge builds none of them.
fn error_record(error: BridgeRerunError) -> RerunInErrorRecord {
    RerunInErrorRecord {
        code: error.code().into(),
        message: error.to_string(),
        transaction_after: error.transaction_after().into(),
        retry: error.retry().into(),
        error: error_detail(error),
    }
}

/// The facts of `error`. Pure. Panics as [`error_record`].
fn error_detail(error: BridgeRerunError) -> RerunInErrorDetail {
    let name = |database: AppDatabaseName| database.as_str().to_owned();
    match error {
        RerunInError::AppDatabaseNotDeclared(not_declared) => {
            RerunInErrorDetail::AppDatabaseNotDeclared {
                database: not_declared.database,
                declared: not_declared.declared.iter().map(|name| name.as_str().to_owned()).collect(),
            }
        }
        RerunInError::HandleConnectFailed(cause) => RerunInErrorDetail::HandleConnectFailed {
            cause: CauseRecord::of(RERUN_IN_SUBJECT, &cause),
        },
        RerunInError::ReleaseLineNewer { stored, own_line: own, seen } => {
            RerunInErrorDetail::ReleaseLineNewer {
                stored: stored.into(),
                own_line: line_number(own),
                seen: line_advance_seen(seen),
            }
        }
        RerunInError::ReleaseLineSuperseded { own_line: own, to_line, seen } => {
            RerunInErrorDetail::ReleaseLineSuperseded {
                own_line: line_number(own),
                to_line: line_number(to_line),
                seen: line_advance_seen(seen),
            }
        }
        RerunInError::ReleaseLineNotYetAdvanced { stored, own_line: own } => {
            RerunInErrorDetail::ReleaseLineNotYetAdvanced { stored: stored.into(), own_line: line_number(own) }
        }
        RerunInError::ReleaseLineMigrationFailed { failed } => {
            RerunInErrorDetail::ReleaseLineMigrationFailed {
                from_line: line_number(failed.from),
                to_line: line_number(failed.to),
                own_line: line_number(failed.own_line),
                version: bigint_of_i64(failed.version),
                sqlstate: failed.sqlstate.to_string(),
                failure: failed.failure,
                failed_at: failed.failed_at.to_string(),
            }
        }
        RerunInError::TransactionOnOtherDatabase { database, expected, found } => {
            RerunInErrorDetail::TransactionOnOtherDatabase {
                database: name(database),
                expected_installation_id: text_of_uuid(expected.as_uuid()),
                found: found_installation(found),
            }
        }
        RerunInError::Refused { command_id, refusal } => RerunInErrorDetail::Refused {
            command_id: command_id.to_string(),
            refusal: refusal.into(),
        },
        RerunInError::ClientFamilyMismatch { stored, own: _ } => {
            RerunInErrorDetail::ClientFamilyMismatch { stored: stored_family(stored) }
        }
        RerunInError::UnknownStoredFamily(unknown) => {
            RerunInErrorDetail::UnknownStoredFamily { stored: unknown.stored }
        }
        RerunInError::IdempotencyKeyRefused(_) => RerunInErrorDetail::IdempotencyKeyRefused,
        RerunInError::RetryCodeNotDeclared { task_name, retry_code } => {
            RerunInErrorDetail::RetryCodeNotDeclared { task_name, retry_code }
        }
        RerunInError::TaskNotRegistered { task_name } => RerunInErrorDetail::TaskNotRegistered { task_name },
        RerunInError::HorsiesSchemaMissing { database, sql_state } => {
            RerunInErrorDetail::HorsiesSchemaMissing { database: name(database), sql_state: sql_state.as_str().to_owned() }
        }
        RerunInError::ReleaseLineNotRead { database, sql_state, cause } => RerunInErrorDetail::ReleaseLineNotRead {
            database: name(database),
            sql_state: sql_state.as_str().to_owned(),
            cause: CauseRecord::of(RERUN_IN_SUBJECT, &cause),
        },
        RerunInError::StatementFailed { database, sql_state, driver_error: KeptByCaller } => {
            RerunInErrorDetail::StatementFailed { database: name(database), sql_state: SqlStateRecord::of(sql_state) }
        }
        RerunInError::RowRefused { database, detail } => RerunInErrorDetail::RowRefused { database: name(database), detail },
        RerunInError::AsyncContext
        | RerunInError::ValidationFailed { .. }
        | RerunInError::TransactionNotUsable { .. } => panic!(
            "the bridge gives only the rerun errors of the prepare, the statements and the app's handle; got: {error}"
        ),
    }
}

#[cfg(test)]
mod tests;
