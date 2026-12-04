//! Post-terminal rerun as a fresh, lineage-bearing enqueue.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::{RowDecodeError, StatementLog};
use crate::broker::pools::PoolSettingsError;
use crate::broker::BrokerRefusalCause;
use crate::core::config::EnqueueRetention;
use crate::core::history::enqueue::EnqueuePreparationError;
use crate::core::history::identity::fingerprint::FingerprintError;
use crate::core::history::identity::keys::{validate_reservation_window, IdempotencyKeyError};
use crate::core::history::identity::uuid7::Uuid7Error;
use crate::core::history::reads::detail::TaskAbsenceReason;
use crate::core::task::DeclaredErrorCodes;
use crate::db::{ParameterType, StatementFailure, Transaction, TypedStatement, WorkDeadline};
use crate::telemetry::trace_carrier::{SendTrace, StoredTrace};

use super::caller::{CallerTransaction, OwnTransaction, OwnTransactionError};
use super::steps::{
    decode_rerun_write, prepare_rerun_write, rerun_read, RerunPreparation, RerunRowError,
};

/// One rerun command: the source task, the latest start time (`good_until`)
/// and the idempotency key of the new task, and its trace carrier
/// ([`RerunCommand::new`] has none; [`RerunCommand::with_trace`] sets one).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerunCommand {
    source_task_id: Uuid,
    good_until: Option<DateTime<Utc>>,
    idempotency_key: Option<String>,
    trace: StoredTrace,
}

impl RerunCommand {
    pub fn new(
        source_task_id: Uuid,
        good_until: Option<DateTime<Utc>>,
        idempotency_key: Option<String>,
    ) -> Self {
        Self {
            source_task_id,
            good_until,
            idempotency_key,
            trace: StoredTrace::NoCarrier,
        }
    }

    /// The request with the trace carrier `trace` of the caller's span. The
    /// carrier is checked against the bounds of `telemetry::trace_carrier`:
    /// a carrier that breaks a bound is not stored, the new task keeps no
    /// carrier, and the process logs one warning. Never refuses the rerun.
    pub fn with_trace(self, trace: SendTrace) -> Self {
        Self {
            trace: StoredTrace::of_send(trace),
            ..self
        }
    }

    /// The trace that the new task stores.
    pub fn trace(&self) -> &StoredTrace {
        &self.trace
    }

    pub fn source_task_id(&self) -> Uuid {
        self.source_task_id
    }

    pub fn good_until(&self) -> Option<DateTime<Utc>> {
        self.good_until
    }

    pub fn idempotency_key(&self) -> Option<&str> {
        self.idempotency_key.as_deref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerunEnqueuePolicy {
    retention: EnqueueRetention,
    retain_rerun_input: bool,
    reservation_window: Duration,
}

impl RerunEnqueuePolicy {
    /// Errors: [`RerunError::Idempotency`] for a reservation window that is
    /// not above zero, is above 30 days, or is finer than a microsecond.
    pub fn new(
        retention: EnqueueRetention,
        retain_rerun_input: bool,
        reservation_window: Duration,
    ) -> Result<Self, RerunError> {
        validate_reservation_window(reservation_window)?;
        Ok(Self {
            retention,
            retain_rerun_input,
            reservation_window,
        })
    }

    pub fn standard(retain_rerun_input: bool) -> Self {
        Self {
            retention: EnqueueRetention::Default,
            retain_rerun_input,
            reservation_window: Duration::hours(24),
        }
    }

    pub fn retention(&self) -> EnqueueRetention {
        self.retention
    }

    /// The class key of the retention ([`EnqueueRetention::class_key`]).
    pub fn retention_class_key(&self) -> String {
        self.retention.class_key()
    }

    pub fn retain_rerun_input(&self) -> bool {
        self.retain_rerun_input
    }

    pub fn reservation_window(&self) -> Duration {
        self.reservation_window
    }
}

/// The declared custom codes of every task that the calling app registers,
/// by task name: the app's registry as a rerun reads it. A rerun checks the
/// stored retry list of its source against it
/// ([`RerunError::RetryCodeNotDeclared`], [`RerunError::TaskNotRegistered`]).
/// Built-in codes are not in it: the core knows them. Frozen once built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredTaskCodes {
    tasks: BTreeMap<String, DeclaredErrorCodes>,
}

impl RegisteredTaskCodes {
    /// The codes of an app that registers no task.
    pub const NONE: Self = Self {
        tasks: BTreeMap::new(),
    };

    /// The codes of the registered tasks `tasks`: each task by its name,
    /// with the custom codes that it declares ([`DeclaredErrorCodes::NONE`]
    /// for a task that declares none). The map holds each name once.
    pub fn new(tasks: BTreeMap<String, DeclaredErrorCodes>) -> Self {
        Self { tasks }
    }

    /// The declared custom codes of the task `task_name`. Pure.
    pub fn of(&self, task_name: &str) -> DeclaredCodes<'_> {
        match self.tasks.get(task_name) {
            Some(custom) => DeclaredCodes::Registered { custom },
            None => DeclaredCodes::TaskNotRegistered,
        }
    }
}

/// The declared custom codes of one task in the calling app.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclaredCodes<'a> {
    /// The app registers the task. `custom` holds the custom codes that the
    /// task declares; it is empty for a task that declares none.
    Registered { custom: &'a DeclaredErrorCodes },
    /// The app does not register the task, so no custom code of the task
    /// can be checked.
    TaskNotRegistered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotEligibleReason {
    CompletedSource,
    NotAPlainTask,
}

impl NotEligibleReason {
    /// The wire text, as the clients and the answer of a rerun command name
    /// the reason.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CompletedSource => "COMPLETED_SOURCE",
            Self::NotAPlainTask => "NOT_A_PLAIN_TASK",
        }
    }

    /// The reason of its wire text, or `None` for a text that names no
    /// reason. Pure.
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "COMPLETED_SOURCE" => Some(Self::CompletedSource),
            "NOT_A_PLAIN_TASK" => Some(Self::NotAPlainTask),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RerunOutcome {
    Enqueued {
        new_task_id: Uuid,
        source_task_id: Uuid,
        rerun_root_task_id: Uuid,
    },
    SourceLive {
        source_task_id: Uuid,
    },
    SourceAbsent {
        source_task_id: Uuid,
        reason: TaskAbsenceReason,
    },
    /// The source history row does not decode: a stored status that is not a
    /// task status, an attempt snapshot that fails its check, or a location
    /// the staged read does not define. Nothing is written; a repeat gives the
    /// same outcome until the stored row or the server changes.
    SourceCorrupt {
        source_task_id: Uuid,
        detail: String,
    },
    NotEligible {
        source_task_id: Uuid,
        reason: NotEligibleReason,
    },
    InputUnavailable {
        source_task_id: Uuid,
        disposition: String,
    },
    InputCorrupt {
        source_task_id: Uuid,
        detail: String,
    },
    KeyConflict {
        source_task_id: Uuid,
        owner_task_id: Uuid,
    },
    KeyReplay {
        existing_task_id: Uuid,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum RerunError {
    /// A statement of the rerun failed with one of the statement layer's
    /// three outcomes. Nothing committed, except after `OutcomeUnknown` at
    /// `COMMIT`: the rerun may have committed, and the same keyed rerun sent
    /// again answers `KeyReplay` for it. Retryable when the cause may clear
    /// ([`StatementFailure::transience`]).
    #[error("database error: {0}")]
    Statement(#[from] StatementFailure),
    /// A statement of the rerun met a missing function or table (SQLSTATE
    /// `42883` or `42P01`), and the database is at a release line above this
    /// build's line (`own_line`): an advance dropped a function that this
    /// build calls. `stored` is the stage that the read after the refusal
    /// found. Nothing committed. Not retryable: this build cannot write into
    /// the database until a build of the line replaces it.
    #[error(
        "the database moved past release line {own_line}: it is at {stored}; this build \
         cannot rerun here ({cause})"
    )]
    ReleaseLineNewer {
        stored: crate::broker::release_line::LineStage,
        own_line: crate::broker::release_line::ReleaseLine,
        cause: StatementFailure,
    },
    /// A statement of the rerun met a missing function or table, as
    /// [`Self::ReleaseLineNewer`], and an advance away from this build's
    /// line (`own_line`) migrates: `to_line` is its target. Nothing
    /// committed. Not retryable: a build of `to_line` replaces this one.
    #[error(
        "the database moved past release line {own_line}: an advance to release line \
         {to_line} migrates; this build cannot rerun here ({cause})"
    )]
    ReleaseLineSuperseded {
        own_line: crate::broker::release_line::ReleaseLine,
        to_line: crate::broker::release_line::ReleaseLine,
        cause: StatementFailure,
    },
    /// A row of the source read or the key claim does not have the shape its
    /// reader requires. Nothing committed. Not retryable.
    #[error("{0}")]
    RowDecode(#[from] RowDecodeError),
    /// A row of a rerun step does not fit its statement's columns, or holds
    /// `NULL` where its function sets a value. Nothing committed. Not
    /// retryable.
    #[error("{0}")]
    CallerRow(#[from] RerunRowError),
    /// A closed broker could not open its pools again. Nothing was read or
    /// written. Not retryable.
    #[error("connection settings refused: {0}")]
    PoolSettings(#[from] PoolSettingsError),
    #[error("unknown retention class {0:?}: register the class before rerunning into it")]
    UnknownRetentionClass(String),
    #[error("invalid rerun policy: {0}")]
    InvalidPolicy(String),
    /// The stored retry list of the source names the custom code `code`,
    /// and the task `task_name` of the calling app does not declare it: the
    /// new task would not retry on the code that the list names. Nothing
    /// was written. Not retryable: the same call meets it again until the
    /// app declares the code.
    #[error(
        "rerun refused: the stored retry list of task '{task_name}' names the code '{retry_code}', \
         which the task does not declare"
    )]
    RetryCodeNotDeclared {
        task_name: String,
        retry_code: String,
    },
    /// The stored retry list of the source names a custom code, and the
    /// calling app does not register the task `task_name`, so the code
    /// cannot be checked. Nothing was written. Not retryable: the same call
    /// meets it again until the app registers the task.
    #[error(
        "rerun refused: the app does not register task '{task_name}', so the custom codes of \
         its stored retry list cannot be checked"
    )]
    TaskNotRegistered { task_name: String },
    #[error("rerun enqueue preparation failed: {0}")]
    EnqueuePreparation(#[from] EnqueuePreparationError),
    #[error("rerun fingerprint failed: {0}")]
    Fingerprint(#[from] FingerprintError),
    #[error("rerun idempotency key failed: {0}")]
    Idempotency(#[from] IdempotencyKeyError),
    /// A check before the write refused the rerun: the id of the new task
    /// could not be minted (the clock of the id source is outside the
    /// UUIDv7 range). Nothing was written. A send gives the same variant for
    /// the same failure ([`RerunError::of_mint_refused`]). Not retryable
    /// while the clock stays outside that range.
    #[error("the rerun was refused before its write: {message}")]
    ValidationFailed {
        message: String,
        cause: BrokerRefusalCause,
    },
    #[error("rerun JSON serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),
    /// The database records another client family, or none. Nothing was
    /// read or written. Not retryable: the database stays of its family.
    #[error(
        "rerun refused: this database was installed by {stored}; this is the {} client",
        own.as_str()
    )]
    ClientFamilyMismatch {
        stored: crate::broker::client_family::RecordedFamily,
        own: crate::broker::client_family::ClientFamily,
    },
    /// The family row holds a value that is not a client family: corrupt
    /// stored data. Nothing was written. Not retryable: the same row is
    /// refused again until it is repaired.
    #[error("rerun refused: {0}")]
    UnknownStoredFamily(crate::broker::client_family::UnknownStoredFamily),
    /// The client-family check before the rerun could not read the family
    /// row. Nothing was read or written. Retryable when
    /// [`FamilyCheckFailure::transience`] is `Transient`: the check keeps no
    /// answer after a failure, so a retry reads the row again.
    ///
    /// [`FamilyCheckFailure::transience`]: crate::broker::client_family::FamilyCheckFailure::transience
    #[error("rerun refused: {0}")]
    FamilyCheckFailed(crate::broker::client_family::FamilyCheckFailure),
}

impl RerunError {
    /// The error of a new task id that could not be minted, as a send names
    /// it ([`crate::TaskSendError::ValidationFailed`] with the rule's text,
    /// the text of [`super::RerunInError::of_mint_refused`]). Pure.
    pub fn of_mint_refused(refused: &Uuid7Error) -> Self {
        Self::ValidationFailed {
            message: format!("task identity mint failed: {refused}"),
            cause: BrokerRefusalCause::Check,
        }
    }
}

/// `horsies_rerun_source_read` (`0006_history_functions.sql`): the class
/// check, the recorded client family, the detail read and the absence read
/// in one statement. `$1` is the source task id, `$2` the retention class
/// key of the new task. The detail reader keeps ACCESS SHARE on the source
/// leaf until the transaction ends. The columns are
/// `steps::RERUN_READ_COLUMNS`, in this order.
pub(super) static RERUN_SOURCE_READ: TypedStatement = TypedStatement::new(
    "rerun_source_read",
    "SELECT class_registered, client_family, location, absence_reason, task_id, task_name, \
            queue_name, priority, max_retries, status, task_origin, rerun_root_task_id, \
            attempt_archive_version, attempt_snapshot, attempt_snapshot_digest, \
            rerun_input_disposition, rerun_input_version, rerun_input_digest, \
            rerun_input_inline \
     FROM horsies_rerun_source_read($1, $2)",
    &[ParameterType::Uuid, ParameterType::Text],
);

/// The first statement of a rerun, which names a checkout that failed
/// before it.
pub(crate) fn rerun_first_statement() -> &'static TypedStatement {
    &RERUN_SOURCE_READ
}

/// `horsies_enqueue_task` for a rerun, in the caller's transaction (Python
/// `rerun_task_in_async`): start `NOW`, lineage `RERUN`, send kind `FIRST`; a keyed
/// rerun claims its key inside the call. Parameters in order: task id, task
/// name, queue name, priority, input, task options, execution, retention
/// class key, retain rerun input, max retries, good until, sent at,
/// fingerprint version, fingerprint, source task id, root task id, key kind,
/// key digest, key scope version, key window in microseconds (made into the
/// exact `interval`; NULL for an unkeyed rerun), trace kind, trace carrier
/// text, trace id (`StoredTrace::columns`), and the release line of the
/// build ([`crate::broker::release_line::RELEASE_LINE`]), which the function
/// checks first (`HR001` or `55H02` abort the caller's transaction). The
/// row carries the source's
/// exact input and options texts and stores no envelope: the move builds it
/// from `input` and `task_options`.
pub(super) static RERUN_ENQUEUE: TypedStatement = TypedStatement::new(
    "rerun_enqueue",
    "SELECT outcome, task_id FROM horsies_enqueue_task(\
     $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 'NOW', NULL, NULL, $13, $14, \
     'RERUN', $15, $16, $17, $18, $19, $20::bigint * interval '1 microsecond', 'FIRST', \
     $21, $22, $23, $24)",
    &[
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
        ParameterType::Int4,
    ],
);

/// Run one rerun inside the caller's transaction (Python `rerun_task_in_async`,
/// `clients/python/horsies/core/history/rerun/operations.py`): the three steps of
/// `steps` on `transaction`, so the core's own path and a client's
/// transaction run one rerun.
///
/// Statements: the source read (`horsies_rerun_source_read`); for a source
/// with an inline input, one `horsies_enqueue_task` with the lineage `RERUN`,
/// which claims an idempotency key first. Each outcome but `Enqueued` writes
/// nothing. The caller's commit or rollback decides whether the claim and
/// the row stay. `own` is the family of the calling handle: a database of
/// another family is refused before the write. `codes` are the declared
/// custom codes of the calling app's tasks: the stored retry list of the
/// source is checked against them before the write.
///
/// Errors: [`RerunError::UnknownRetentionClass`],
/// [`RerunError::ClientFamilyMismatch`], [`RerunError::UnknownStoredFamily`],
/// [`RerunError::Idempotency`] (the idempotency key),
/// [`RerunError::RetryCodeNotDeclared`], [`RerunError::TaskNotRegistered`]
/// and [`RerunError::ValidationFailed`] before any write;
/// [`RerunError::Statement`] (a missing history reader is refused with
/// `42883`); [`RerunError::RowDecode`] and [`RerunError::CallerRow`]. After
/// an error the caller's transaction may hold the claim; the caller does not
/// commit it.
///
/// Every statement runs within `deadline`, the deadline of the caller's unit
/// of work.
pub(crate) async fn rerun_task_in_transaction(
    transaction: &mut Transaction<'_>,
    deadline: WorkDeadline,
    log: StatementLog,
    command: &RerunCommand,
    policy: &RerunEnqueuePolicy,
    codes: &RegisteredTaskCodes,
    own: ClientFamily,
) -> Result<RerunOutcome, RerunError> {
    let mut transaction = OwnTransaction::new(transaction, deadline);
    let read = rerun_read(command, policy);
    log.log(read.typed_statement());
    let row = transaction
        .query_one(&read)
        .await
        .map_err(own_transaction_error)?;
    let write = match prepare_rerun_write(&read, &row, command, policy, codes, own, Utc::now())? {
        RerunPreparation::Write(write) => write,
        RerunPreparation::Refused(refusal) => return Ok(refusal.into()),
        RerunPreparation::ClassNotRegistered { class_key } => {
            return Err(RerunError::UnknownRetentionClass(class_key));
        }
        RerunPreparation::ClientFamilyMismatch { stored, own } => {
            return Err(RerunError::ClientFamilyMismatch { stored, own });
        }
        RerunPreparation::UnknownStoredFamily(unknown) => {
            return Err(RerunError::UnknownStoredFamily(unknown));
        }
        RerunPreparation::IdempotencyKeyRefused(refused) => {
            return Err(RerunError::Idempotency(refused));
        }
        RerunPreparation::RetryCodeNotDeclared {
            task_name,
            retry_code,
        } => {
            return Err(RerunError::RetryCodeNotDeclared {
                task_name,
                retry_code,
            });
        }
        RerunPreparation::TaskNotRegistered { task_name } => {
            return Err(RerunError::TaskNotRegistered { task_name });
        }
        RerunPreparation::MintRefused(refused) => {
            return Err(RerunError::of_mint_refused(&refused));
        }
    };
    log.log(write.statement().typed_statement());
    let row = transaction
        .query_one(write.statement())
        .await
        .map_err(own_transaction_error)?;
    Ok(decode_rerun_write(&write, &row)?.into())
}

/// The rerun error of a statement of the core's own transaction.
fn own_transaction_error(error: OwnTransactionError) -> RerunError {
    match error {
        OwnTransactionError::Statement(failure) => RerunError::Statement(failure),
        OwnTransactionError::RowDecode(error) => RerunError::RowDecode(error),
    }
}
