//! The [`UpgradePort`] on a database: the run's own session (the advance
//! holder session) and the install on the session-work pool.
//!
//! - The holder session is one session-work connection, checked out at the
//!   start of the run and discarded at its end: the server ends the session
//!   and every lock it holds, so no pooled connection keeps the advance
//!   holder lock after the run. Every statement of the run except the
//!   install runs on it, so a lost session fails the next step: the run
//!   never acts on an advance that it no longer holds.
//! - Each statement takes the caller work deadline of the pool. The two
//!   transitions (`MIGRATING`, the settle alone) run in one READ COMMITTED
//!   transaction each, with `lock_timeout` = the caller work bound (the
//!   exclusive migration lock wait). Its `BEGIN`, statements and `COMMIT`
//!   or `ROLLBACK` share one deadline: the lock wait plus the caller work
//!   bound. The server ends a lock wait (55P03) before that deadline, so
//!   the transaction rolls back on the holder session, which keeps the
//!   advance holder lock.

use std::num::NonZeroU64;
use std::sync::LazyLock;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use chrono::{DateTime, Utc};

use super::run::{
    finish_advance, requester_of, run_upgrade, withdraw_advance, InstallFailure, PortFailure,
    UpgradePort,
};
use super::{
    drain_observation_slack, AdvanceState, AdvanceWithdrawn, BeginAnswer, CustomCodeCheck,
    CustomCodeFinding, CustomCodeFindings, CustomCodePlace, FinishEnd, FinishError, HeldCustomCode,
    HolderTake, LinelessRead, LivenessLock, MigrationFailure, MigrationFailureRecord, RecordAnswer,
    RequestAnswer, UnreadAttemptArchive, UpgradeError, UpgradeOutcome, WaitedRead, WaitedRecord,
    WaitedWorker, WithdrawError, WorkerListReach, LINELESS_WORKER_BATCH, RECORDED_BOUND_CEILING,
    UPGRADE_SESSIONS, WAITED_WORKER_BATCH,
};
use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::{column, one_row, query_in, query_on, RowDecodeError, StatementLog};
use crate::broker::migrations::{
    exclusive_lock_wait, install_schema_on, is_lock_wait_cause, AdvanceSettle, InstallLineRule,
    InstallLockPlan, InstallRan, MigrationLockWait, SchemaInstallError, LATER_MIGRATION_FILES,
    RUN_TABLES_MIGRATION_VERSION, SETTLE_LINE_ADVANCE, SET_LOCAL_LOCK_TIMEOUT,
};
use crate::broker::release_line::boot::{WithdrawAnswer, WITHDRAW_LINE_ADVANCE};
use crate::broker::release_line::{
    names_a_missing_object, read_line_on, refused_with_record_on_pool, LineReadError, LineReading,
    LineStage, ReleaseLine, ReleaseLineMigrationFailed, ReleaseLineRefusal, StoredLine,
    RELEASE_LINE,
};
use crate::broker::BrokerError;
use crate::core::task::BuiltInTaskCode;
use crate::db::{
    CheckoutClass, CorePool, DiscardReason, IsolationLevel, NotSentCause, ParameterType,
    PooledConnection, RollbackOutcome, Row, StatementFailure, TypedStatement, WorkDeadline,
};
use crate::SqlStateCode;

/// `pg_try_advisory_lock` of the advance holder key; it never waits.
static TRY_ADVANCE_HOLDER: TypedStatement = TypedStatement::new(
    "try_advance_holder",
    "SELECT pg_try_advisory_lock(horsies_release_line_advance_key()) AS acquired",
    &[],
);

/// `pg_advisory_unlock` of the advance holder key.
static RELEASE_ADVANCE_HOLDER: TypedStatement = TypedStatement::new(
    "release_advance_holder",
    "SELECT pg_advisory_unlock(horsies_release_line_advance_key()) AS released",
    &[],
);

/// The `requested_by` of the stored line; no row when no line has settled.
static READ_ADVANCE_REQUESTER: TypedStatement = TypedStatement::new(
    "read_advance_requester",
    "SELECT requested_by FROM horsies_release_line_state()",
    &[],
);

/// Whether the database holds `horsies_workflows`: a schema before the
/// run-table migration, on which the custom-code check applies.
static WORKFLOW_TABLE_PRESENT: TypedStatement = TypedStatement::new(
    "workflow_table_present",
    "SELECT to_regclass('horsies_workflows') IS NOT NULL AS present",
    &[],
);

/// The line that opens the custom-code query in the run-table migration.
pub(crate) const CUSTOM_CODE_QUERY_BEGIN: &str = "-- BEGIN CUSTOM CODE QUERY\n";

/// The line that closes the custom-code query in the run-table migration.
pub(crate) const CUSTOM_CODE_QUERY_END: &str = "-- END CUSTOM CODE QUERY\n";

/// The marker lines of the custom-code query are not in a migration text,
/// or not in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CustomCodeQueryMissing;

/// The text between the two custom-code query marker lines of `migration`:
/// one read-only `SELECT` with the columns `place`, `code`,
/// `archive_version` and `row_count`.
/// Pure.
///
/// Errors: [`CustomCodeQueryMissing`] when a marker line is absent, or the
/// end marker comes first.
pub(crate) fn custom_code_query_of(migration: &str) -> Result<&str, CustomCodeQueryMissing> {
    let start = migration
        .find(CUSTOM_CODE_QUERY_BEGIN)
        .ok_or(CustomCodeQueryMissing)?
        + CUSTOM_CODE_QUERY_BEGIN.len();
    let length = migration[start..]
        .find(CUSTOM_CODE_QUERY_END)
        .ok_or(CustomCodeQueryMissing)?;
    Ok(&migration[start..start + length])
}

/// The text of the run-table migration that this build embeds.
fn run_tables_migration_text() -> &'static str {
    let found = LATER_MIGRATION_FILES
        .iter()
        .find(|(version, _, _)| *version == RUN_TABLES_MIGRATION_VERSION);
    match found {
        Some((_, _, text)) => text,
        None => panic!(
            "the migration list holds no migration {RUN_TABLES_MIGRATION_VERSION}, the run-table \
             migration"
        ),
    }
}

/// The custom-code check of the run-table migration, read-only: each place,
/// code and row count of a stored custom code with the text of a built-in
/// code, and each attempt archive version that the check does not read with
/// its row count. Its text is the text between the query marker lines of that
/// migration, so the check of `horsies upgrade` and the first step of the
/// migration are one query.
static CUSTOM_CODES_NAMED_AS_BUILT_IN: LazyLock<TypedStatement> = LazyLock::new(|| {
    let text = run_tables_migration_text();
    match custom_code_query_of(text) {
        Ok(query) => TypedStatement::new("custom_codes_named_as_built_in", query, &[]),
        Err(CustomCodeQueryMissing) => panic!(
            "migration {RUN_TABLES_MIGRATION_VERSION} holds no custom-code query between the \
             lines {CUSTOM_CODE_QUERY_BEGIN:?} and {CUSTOM_CODE_QUERY_END:?}"
        ),
    }
});

/// The worker ids of the liveness rows whose advisory lock a session holds,
/// in worker id order, at most `$1`. It reads no column of the release
/// line, so it runs on a schema before the release line.
pub(crate) static READ_LINELESS_WORKERS: TypedStatement = TypedStatement::new(
    "read_lineless_workers",
    "WITH held AS MATERIALIZED (
         -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
         SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
         FROM pg_locks l
         WHERE l.locktype = 'advisory'
           AND l.objsubid = 1
           AND l.granted
           AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
     )
     SELECT r.worker_id
     FROM horsies_worker_liveness r
     WHERE EXISTS (SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(r.worker_id))
     ORDER BY r.worker_id COLLATE \"C\"
     LIMIT $1",
    &[ParameterType::Int4],
);

/// `horsies_request_line_advance($1, $2, $3)`.
static REQUEST_LINE_ADVANCE: TypedStatement = TypedStatement::new(
    "request_line_advance",
    "SELECT outcome FROM horsies_request_line_advance($1, $2, $3)",
    &[
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Text,
    ],
);

/// `horsies_live_workers_below_line($1, $2)`.
static LIVE_WORKERS_BELOW_LINE: TypedStatement = TypedStatement::new(
    "live_workers_below_line",
    "SELECT worker_id, release_line, liveness_lock, lock_release_bound_ms, regain_bound_ms
     FROM horsies_live_workers_below_line($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

/// `horsies_begin_line_migration($1)`.
static BEGIN_LINE_MIGRATION: TypedStatement = TypedStatement::new(
    "begin_line_migration",
    "SELECT horsies_begin_line_migration($1) AS answer",
    &[ParameterType::Int4],
);

/// `horsies_release_line_records()`: the failure record of the stored line.
/// No row: no line has settled.
static READ_MIGRATION_FAILURE: TypedStatement = TypedStatement::new(
    "read_migration_failure",
    "SELECT migration_failed_at, migration_failed_version, migration_failed_sqlstate, \
            migration_failure \
     FROM horsies_release_line_records()",
    &[],
);

/// `horsies_record_line_migration_failure($1, $2, $3, $4)`.
static RECORD_MIGRATION_FAILURE: TypedStatement = TypedStatement::new(
    "record_line_migration_failure",
    "SELECT horsies_record_line_migration_failure($1, $2, $3, $4) AS answer",
    &[
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

/// The longest run identity that the request stores (the column CHECK of
/// `horsies_release_line.requested_by`).
const REQUESTER_MAX_CHARS: usize = 512;

/// The port of one run on `pool`, the session-work pool, for a client of
/// `family`.
pub(crate) struct DatabaseUpgrade<'a> {
    pool: &'a CorePool,
    session: PooledConnection,
    family: ClientFamily,
    run_id: String,
    log: StatementLog,
}

impl Drop for DatabaseUpgrade<'_> {
    fn drop(&mut self) {
        // The session may hold the advance holder lock: end it.
        self.session.discard();
    }
}

/// One run of `horsies upgrade` for this build on `pool`, the session-work
/// pool of a handle, for a client of `family` (the family of the install).
///
/// Errors: [`UpgradeError`]. A pool that admits fewer than
/// [`UPGRADE_SESSIONS`] batch checkouts is
/// [`UpgradeError::SessionPoolTooSmall`], and a checkout of the holder
/// session that fails is [`UpgradeError::DatabaseUnavailable`]; nothing was
/// written by either.
pub(crate) async fn upgrade_on(
    pool: &CorePool,
    family: ClientFamily,
    log: StatementLog,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    sessions_admitted(pool.sizing().batch_limit())?;
    let session = pool
        .checkout_before(CheckoutClass::Batch, pool.caller_work_deadline())
        .await
        .map_err(|cause| UpgradeError::DatabaseUnavailable {
            cause: StatementFailure::NotSent {
                statement: TRY_ADVANCE_HOLDER.name(),
                cause: NotSentCause::Checkout(cause),
            },
            state: AdvanceState::NothingWritten,
        })?;
    let slack = drain_observation_slack(pool.caller_work_bound());
    let mut port = DatabaseUpgrade {
        pool,
        session,
        family,
        run_id: run_identity(),
        log,
    };
    run_upgrade(&mut port, RELEASE_LINE, slack, cancel).await
}

/// The port of one run on `pool` with its own holder session, checked out
/// before the caller work deadline; `first` names the statement that a
/// failed checkout did not send.
///
/// Errors: the checkout failure as [`StatementFailure::NotSent`].
async fn open_port<'a>(
    pool: &'a CorePool,
    family: ClientFamily,
    log: StatementLog,
    first: &TypedStatement,
) -> Result<DatabaseUpgrade<'a>, StatementFailure> {
    let session = pool
        .checkout_before(CheckoutClass::Batch, pool.caller_work_deadline())
        .await
        .map_err(|cause| StatementFailure::NotSent {
            statement: first.name(),
            cause: NotSentCause::Checkout(cause),
        })?;
    Ok(DatabaseUpgrade {
        pool,
        session,
        family,
        run_id: run_identity(),
        log,
    })
}

/// The finish of the advance from `from` to this build's line by a worker
/// that found it `MIGRATING` with no holder ([`finish_advance`]), on
/// `pool`, the session-work pool of the worker, with the install of
/// `family`. The holder session is discarded at the end, so the holder lock
/// ends with it. `Ok` means that the database is settled at this build's
/// line (by this finish or by another process); the caller then runs its
/// plain install, which checks the client family and applies pending
/// migrations of the line.
///
/// Errors, as the worker start reads them:
/// - a pool that admits fewer than [`UPGRADE_SESSIONS`] batch checkouts: one
///   read of the failure record, then [`BrokerError::ReleaseLine`] with
///   [`ReleaseLineRefusal::NotYetAdvanced`] (`MIGRATING` from `from`) when
///   no failure is recorded or the read fails, logged with its cause: run
///   `horsies upgrade`, or wait for the session that holds the advance;
/// - a live holder: the same refusal, with no read;
/// - a recorded refused migration:
///   [`BrokerError::ReleaseLineMigrationFailed`], logged: fix the cause, then
///   run `horsies upgrade` with a build of this line;
/// - the errors of the finish ([`finish_error`]).
///
/// # Panics
///
/// As [`finish_advance`].
pub(crate) async fn finish_abandoned_advance(
    pool: &CorePool,
    family: ClientFamily,
    log: StatementLog,
    from: ReleaseLine,
) -> Result<(), BrokerError> {
    let own = RELEASE_LINE;
    let refusal = ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::Stage(LineStage::Migrating { from, to: own }),
        own_line: own,
    };
    let not_yet = || BrokerError::ReleaseLine(refusal);
    if let Err(too_small) = sessions_admitted(pool.sizing().batch_limit()) {
        tracing::error!(
            from_line = %from,
            target_line = %own,
            "the advance from release line {from} to {own} migrates with no holder, and this \
             worker cannot finish it: {too_small}; run horsies upgrade",
        );
        // A recorded failure of the advance names the cause: no worker
        // finishes it, whatever its pool admits.
        return Err(refused_with_record_on_pool(pool, refusal).await.into());
    }
    tracing::warn!(
        from_line = %from,
        target_line = %own,
        "the advance from release line {from} to {own} migrates with no holder: this worker \
         takes the advance holder lock and finishes it before it starts",
    );
    let mut port = open_port(pool, family, log, &TRY_ADVANCE_HOLDER).await?;
    match finish_advance(&mut port, own).await {
        Ok(FinishEnd::Finished) => {
            tracing::warn!(
                from_line = %from,
                target_line = %own,
                "this worker finished the advance from release line {from} to {own}: the \
                 database is settled at release line {own}",
            );
            Ok(())
        }
        Ok(FinishEnd::SettledBefore) => {
            tracing::info!(
                from_line = %from,
                target_line = %own,
                "another process finished the advance from release line {from} to {own} before \
                 this worker took the advance holder lock: the database is settled at release \
                 line {own}",
            );
            Ok(())
        }
        Ok(FinishEnd::HolderLive) => {
            tracing::warn!(
                from_line = %from,
                target_line = %own,
                "the advance from release line {from} to {own} migrates, and another session \
                 holds the advance (a running horsies upgrade, or a worker of release line {own} \
                 that finishes it); this worker starts after it settles",
            );
            Err(not_yet())
        }
        Ok(FinishEnd::FailureRecorded { failed_at, failure }) => {
            tracing::error!(
                from_line = %from,
                target_line = %own,
                failed_at = %failed_at,
                version = failure.version(),
                sqlstate = %failure.sqlstate(),
                "the advance from release line {from} to {own} migrates with no holder, and {failure} \
                 (recorded at {failed_at}); no worker tries it again; fix the cause, then run \
                 horsies upgrade with this build",
            );
            Err(BrokerError::ReleaseLineMigrationFailed(Box::new(
                ReleaseLineMigrationFailed::of_record(from, own, own, failed_at, &failure),
            )))
        }
        Err(error) => Err(finish_error(error)),
    }
}

/// The broker error of a worker's finish that ended with `error`. Pure.
fn finish_error(error: FinishError) -> BrokerError {
    match error {
        FinishError::LineChanged => BrokerError::ReleaseLineChanged,
        FinishError::Statement(failure) => BrokerError::Statement(failure),
        FinishError::RowDecode(error) => BrokerError::RowDecode(error),
        // The worker start retries it by the class of the failure (class 55
        // is transient); the version and the wait are logged here.
        FinishError::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        } => {
            tracing::error!(
                version,
                lock_wait_ms = u64::try_from(lock_wait.as_millis()).unwrap_or(u64::MAX),
                statement = failure.statement(),
                "a schema migration of the advance met its lock wait on every run of the install",
            );
            BrokerError::Statement(failure)
        }
        FinishError::InstallFailed { cause } => cause,
    }
}

/// One run of `horsies upgrade --withdraw` on `pool`, the session-work pool
/// of a handle ([`withdraw_advance`]): one session, discarded at the end.
///
/// Errors: [`WithdrawError`]; a checkout that fails is
/// [`WithdrawError::DatabaseUnavailable`]; nothing was written.
pub(crate) async fn withdraw_on(
    pool: &CorePool,
    family: ClientFamily,
    log: StatementLog,
) -> Result<AdvanceWithdrawn, WithdrawError> {
    let mut port = open_port(pool, family, log, &WITHDRAW_LINE_ADVANCE)
        .await
        .map_err(|cause| WithdrawError::DatabaseUnavailable { cause })?;
    withdraw_advance(&mut port).await
}

/// Whether a session-work pool that admits `batch_limit` batch checkouts
/// can hold the [`UPGRADE_SESSIONS`] sessions of a run. Pure.
///
/// Errors: [`UpgradeError::SessionPoolTooSmall`].
pub(crate) fn sessions_admitted(batch_limit: u32) -> Result<(), UpgradeError> {
    match batch_limit >= UPGRADE_SESSIONS {
        true => Ok(()),
        false => Err(UpgradeError::SessionPoolTooSmall {
            sessions: batch_limit,
            required: UPGRADE_SESSIONS,
        }),
    }
}

/// The run identity that the request stores: host, process id and start
/// time, at most [`REQUESTER_MAX_CHARS`] characters.
fn run_identity() -> String {
    let host = gethostname::gethostname().to_string_lossy().into_owned();
    let text = format!(
        "{host} pid {} started {}",
        std::process::id(),
        chrono::Utc::now().to_rfc3339(),
    );
    text.chars().take(REQUESTER_MAX_CHARS).collect()
}

/// How one transition ended.
#[derive(Debug)]
pub(super) enum TransitionEnd {
    /// The transaction committed with this answer.
    Answer(String),
    /// The statement met its lock wait of `lock_wait` (55P03), and the
    /// transaction rolled back on the holder session: the session stays
    /// usable and keeps the advance holder lock.
    LockWaitMet {
        failure: StatementFailure,
        lock_wait: MigrationLockWait,
    },
}

/// Whether a failed statement met its `lock_timeout`.
enum LockWaitRefusal {
    /// The server refused it with 55P03 (`lock_not_available`).
    Met,
    /// Any other failure.
    NotALockWait,
}

/// The [`LockWaitRefusal`] of `failure`. Pure.
fn lock_wait_refusal(failure: &StatementFailure) -> LockWaitRefusal {
    match failure {
        StatementFailure::StatementRefused { cause, .. } if is_lock_wait_cause(cause) => {
            LockWaitRefusal::Met
        }
        StatementFailure::StatementRefused { .. }
        | StatementFailure::NotSent { .. }
        | StatementFailure::OutcomeUnknown { .. } => LockWaitRefusal::NotALockWait,
    }
}

/// How a transition ends whose statement failed with `failure` under the
/// lock wait `lock_wait`, after its `ROLLBACK` ended with `rolled_back`:
/// - a lock wait met that rolled back: [`TransitionEnd::LockWaitMet`];
/// - a lock wait met whose `ROLLBACK` failed: the failure of the
///   `ROLLBACK`; the session was discarded, and the advance holder lock
///   ends with it (logged with the lock wait);
/// - any other failure: `failure`, as the session was left.
///
/// Errors: [`PortFailure::Statement`] as above.
pub(super) fn failed_transition_end(
    failure: StatementFailure,
    lock_wait: MigrationLockWait,
    rolled_back: RollbackOutcome,
) -> Result<TransitionEnd, PortFailure> {
    match (lock_wait_refusal(&failure), rolled_back) {
        (LockWaitRefusal::Met, RollbackOutcome::RolledBack) => {
            Ok(TransitionEnd::LockWaitMet { failure, lock_wait })
        }
        (
            LockWaitRefusal::Met,
            RollbackOutcome::ConnectionDiscarded(DiscardReason::RollbackFailed(rollback)),
        ) => {
            tracing::warn!(
                lock_wait_failure = %failure,
                "statement {} met its lock wait, and its rollback failed: {rollback}; the holder \
                 session is discarded",
                failure.statement(),
            );
            Err(unavailable(rollback))
        }
        (
            LockWaitRefusal::Met,
            RollbackOutcome::ConnectionDiscarded(DiscardReason::EarlierFailure),
        )
        | (
            LockWaitRefusal::NotALockWait,
            RollbackOutcome::RolledBack | RollbackOutcome::ConnectionDiscarded(_),
        ) => Err(unavailable(failure)),
    }
}

fn unavailable(cause: StatementFailure) -> PortFailure {
    PortFailure::Statement(cause)
}

fn row_decode(error: RowDecodeError) -> PortFailure {
    PortFailure::RowDecode(error)
}

/// How a read of the live workers of a database with no release line
/// failed.
#[derive(Debug)]
pub(crate) enum ReadFailure {
    Statement(StatementFailure),
    RowDecode(RowDecodeError),
}

impl From<ReadFailure> for PortFailure {
    fn from(failure: ReadFailure) -> Self {
        match failure {
            ReadFailure::Statement(failure) => PortFailure::Statement(failure),
            ReadFailure::RowDecode(error) => PortFailure::RowDecode(error),
        }
    }
}

/// One read of the live workers of a database with no release line, read
/// as `reading`, on `connection`, before `deadline`: at most
/// [`LINELESS_WORKER_BATCH`] worker ids. A missing liveness table or key
/// function (42P01, 42883) means no live worker only for
/// [`LineReading::NoSchema`] (no chain was installed); with a chain
/// installed it is a failure.
///
/// Errors: [`ReadFailure`].
pub(crate) async fn read_lineless_workers_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
    reading: LineReading,
) -> Result<LinelessRead, ReadFailure> {
    let statement = &READ_LINELESS_WORKERS;
    let batch = LINELESS_WORKER_BATCH;
    let bound = statement.bind().value(&batch).finish();
    let rows = match query_on(connection, log, &bound, deadline).await {
        Ok(rows) => rows,
        Err(failure) => match (names_a_missing_object(&failure), reading) {
            (true, LineReading::NoSchema) => Vec::new(),
            (
                true,
                LineReading::SchemaBeforeLine
                | LineReading::FirstUpgradeStopped { .. }
                | LineReading::NotSettled
                | LineReading::Stored { .. },
            )
            | (false, _) => return Err(ReadFailure::Statement(failure)),
        },
    };
    let workers = rows
        .iter()
        .map(|row| column::<String>(row, statement, "worker_id"))
        .collect::<Result<Vec<String>, RowDecodeError>>()
        .map_err(ReadFailure::RowDecode)?;
    Ok(LinelessRead {
        reach: reach_of(workers.len(), batch),
        workers,
    })
}

/// One row of the custom-code check: a held code (a code, no archive
/// version) or an unread attempt archive (an archive version at the attempt
/// snapshot, no code).
///
/// Errors: [`PortFailure::RowDecode`] for a column that does not read, a
/// place that is not a [`CustomCodePlace`], a code that is not a built-in
/// code of this build, a row count below 1, an archive version at another
/// place, or both or neither of the code and the archive version.
fn custom_code_finding(
    row: &Row,
    statement: &TypedStatement,
) -> Result<CustomCodeFinding, PortFailure> {
    let place_text: String = column(row, statement, "place").map_err(row_decode)?;
    let code: Option<String> = column(row, statement, "code").map_err(row_decode)?;
    let archive_version: Option<i16> =
        column(row, statement, "archive_version").map_err(row_decode)?;
    let row_count: i64 = column(row, statement, "row_count").map_err(row_decode)?;
    let place = CustomCodePlace::of_column(&place_text).ok_or_else(|| {
        shape(
            statement,
            format!("the place {place_text:?} is not a place of the custom-code check"),
        )
    })?;
    let rows = u64::try_from(row_count)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| {
            shape(
                statement,
                format!("row_count {row_count} at {place}; a finding counts 1 row or more"),
            )
        })?;
    match (code, archive_version, place) {
        (Some(text), None, _) => match BuiltInTaskCode::parse(&text) {
            Some(code) => Ok(CustomCodeFinding::Held(HeldCustomCode {
                place,
                code,
                rows,
            })),
            None => Err(shape(
                statement,
                format!("the code {text:?} at {place} is not a built-in code of this build"),
            )),
        },
        (None, Some(version), CustomCodePlace::HistoryAttemptSnapshot) => Ok(
            CustomCodeFinding::UnreadAttemptArchive(UnreadAttemptArchive { version, rows }),
        ),
        (None, Some(version), _) => Err(shape(
            statement,
            format!("an attempt archive version {version} at {place}, not at the attempt snapshot"),
        )),
        (Some(_), Some(_), _) | (None, None, _) => Err(shape(
            statement,
            format!("a finding at {place} has both or neither of a code and an archive version"),
        )),
    }
}

fn shape(statement: &TypedStatement, reason: String) -> PortFailure {
    PortFailure::RowDecode(RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    })
}

impl DatabaseUpgrade<'_> {
    fn deadline(&self) -> WorkDeadline {
        self.pool.caller_work_deadline()
    }

    /// One statement on the holder session; its rows.
    async fn rows(
        &mut self,
        statement: &crate::db::BoundStatement<'_>,
    ) -> Result<Vec<Row>, StatementFailure> {
        let deadline = self.deadline();
        query_on(&mut self.session, self.log, statement, deadline).await
    }

    /// One transition in its own READ COMMITTED transaction with the
    /// exclusive lock wait: `statement` with the line `to`, one row with
    /// the text column `column_name`. The deadline of the transaction is the
    /// lock wait plus the caller work bound
    /// ([`WorkDeadline::caller_work_after_lock_wait`]), so the server ends a
    /// lock wait first; the transaction then rolls back on the holder
    /// session ([`failed_transition_end`]).
    async fn transition(
        &mut self,
        statement: &'static TypedStatement,
        column_name: &'static str,
        to: ReleaseLine,
    ) -> Result<TransitionEnd, PortFailure> {
        let caller_work_bound = self.pool.caller_work_bound();
        let lock_wait = exclusive_lock_wait(caller_work_bound);
        let deadline =
            WorkDeadline::caller_work_after_lock_wait(lock_wait.duration(), caller_work_bound);
        let setting = lock_wait.setting();
        let line = to.as_sql();
        let log = self.log;
        let mut transaction = self
            .session
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(unavailable)?;
        let ran = async {
            let _set = query_in(
                &mut transaction,
                log,
                &SET_LOCAL_LOCK_TIMEOUT.bind().value(&setting).finish(),
                deadline,
            )
            .await?;
            query_in(
                &mut transaction,
                log,
                &statement.bind().value(&line).finish(),
                deadline,
            )
            .await
        }
        .await;
        match ran {
            Ok(rows) => {
                transaction.commit(deadline).await.map_err(unavailable)?;
                let row = one_row(rows, statement).map_err(row_decode)?;
                let answer: String = column(&row, statement, column_name).map_err(row_decode)?;
                Ok(TransitionEnd::Answer(answer))
            }
            Err(failure) => {
                let rolled_back = transaction.rollback(deadline).await;
                failed_transition_end(failure, lock_wait, rolled_back)
            }
        }
    }
}

impl UpgradePort for DatabaseUpgrade<'_> {
    async fn take_holder(&mut self) -> Result<HolderTake, PortFailure> {
        let statement = &TRY_ADVANCE_HOLDER;
        let rows = match self.rows(&statement.bind().finish()).await {
            Ok(rows) => rows,
            Err(failure) if names_a_missing_object(&failure) => {
                return Ok(HolderTake::NoLineTable);
            }
            Err(failure) => return Err(unavailable(failure)),
        };
        let row = one_row(rows, statement).map_err(row_decode)?;
        let acquired: bool = column(&row, statement, "acquired").map_err(row_decode)?;
        match acquired {
            true => Ok(HolderTake::Taken),
            false => {
                let statement = &READ_ADVANCE_REQUESTER;
                let rows = self
                    .rows(&statement.bind().finish())
                    .await
                    .map_err(unavailable)?;
                let requested_by: Option<String> = match rows.first() {
                    Some(row) => column(row, statement, "requested_by").map_err(row_decode)?,
                    None => None,
                };
                Ok(HolderTake::HeldElsewhere {
                    requested_by: requester_of(requested_by),
                })
            }
        }
    }

    async fn release_holder(&mut self) -> Result<(), PortFailure> {
        let statement = &RELEASE_ADVANCE_HOLDER;
        let rows = self
            .rows(&statement.bind().finish())
            .await
            .map_err(unavailable)?;
        let row = one_row(rows, statement).map_err(row_decode)?;
        let released: bool = column(&row, statement, "released").map_err(row_decode)?;
        match released {
            true => Ok(()),
            false => Err(shape(
                statement,
                "the holder session did not hold the advance holder lock".to_owned(),
            )),
        }
    }

    async fn read_line(&mut self) -> Result<LineReading, PortFailure> {
        let deadline = self.deadline();
        read_line_on(&mut self.session, self.log, deadline)
            .await
            .map_err(|error| match error {
                LineReadError::Statement(failure) => unavailable(failure),
                LineReadError::RowDecode(error) => row_decode(error),
            })
    }

    async fn custom_codes(&mut self) -> Result<CustomCodeCheck, PortFailure> {
        let statement = &WORKFLOW_TABLE_PRESENT;
        let rows = self
            .rows(&statement.bind().finish())
            .await
            .map_err(unavailable)?;
        let row = one_row(rows, statement).map_err(row_decode)?;
        let present: bool = column(&row, statement, "present").map_err(row_decode)?;
        match present {
            false => return Ok(CustomCodeCheck::NoTableBeforeTheRunTables),
            true => {}
        }
        let statement: &TypedStatement = &CUSTOM_CODES_NAMED_AS_BUILT_IN;
        let rows = self
            .rows(&statement.bind().finish())
            .await
            .map_err(unavailable)?;
        let findings = rows
            .iter()
            .map(|row| custom_code_finding(row, statement))
            .collect::<Result<Vec<CustomCodeFinding>, PortFailure>>()?;
        match CustomCodeFindings::of(findings) {
            None => Ok(CustomCodeCheck::NoneHeld),
            Some(findings) => Ok(CustomCodeCheck::Found(findings)),
        }
    }

    async fn lineless_workers(
        &mut self,
        reading: LineReading,
    ) -> Result<LinelessRead, PortFailure> {
        let deadline = self.deadline();
        read_lineless_workers_on(&mut self.session, self.log, deadline, reading)
            .await
            .map_err(PortFailure::from)
    }

    async fn request_advance(
        &mut self,
        from: ReleaseLine,
        to: ReleaseLine,
    ) -> Result<RequestAnswer, PortFailure> {
        let statement = &REQUEST_LINE_ADVANCE;
        let (from_line, to_line) = (from.as_sql(), to.as_sql());
        let run_id = self.run_id.clone();
        let rows = self
            .rows(
                &statement
                    .bind()
                    .value(&from_line)
                    .value(&to_line)
                    .value(&run_id)
                    .finish(),
            )
            .await
            .map_err(unavailable)?;
        let row = one_row(rows, statement).map_err(row_decode)?;
        let answer: String = column(&row, statement, "outcome").map_err(row_decode)?;
        RequestAnswer::decode(&answer).map_err(|reason| shape(statement, reason))
    }

    async fn withdraw(&mut self, to: ReleaseLine) -> Result<WithdrawAnswer, PortFailure> {
        let statement = &WITHDRAW_LINE_ADVANCE;
        let line = to.as_sql();
        let rows = self
            .rows(&statement.bind().value(&line).finish())
            .await
            .map_err(unavailable)?;
        let row = one_row(rows, statement).map_err(row_decode)?;
        let answer: String = column(&row, statement, "answer").map_err(row_decode)?;
        WithdrawAnswer::decode(&answer).map_err(|reason| shape(statement, reason))
    }

    async fn waited_workers(&mut self, line: ReleaseLine) -> Result<WaitedRead, PortFailure> {
        let statement = &LIVE_WORKERS_BELOW_LINE;
        let (line, batch) = (line.as_sql(), WAITED_WORKER_BATCH);
        let rows = self
            .rows(&statement.bind().value(&line).value(&batch).finish())
            .await
            .map_err(unavailable)?;
        let workers = rows
            .iter()
            .map(|row| waited_worker(row, statement))
            .collect::<Result<Vec<WaitedWorker>, RowDecodeError>>()
            .map_err(row_decode)?;
        Ok(WaitedRead {
            reach: reach_of(workers.len(), batch),
            workers,
        })
    }

    async fn begin_migration(&mut self, to: ReleaseLine) -> Result<BeginAnswer, PortFailure> {
        let statement = &BEGIN_LINE_MIGRATION;
        match self.transition(statement, "answer", to).await? {
            TransitionEnd::Answer(answer) => {
                BeginAnswer::decode(&answer).map_err(|reason| shape(statement, reason))
            }
            TransitionEnd::LockWaitMet { failure, lock_wait } => {
                tracing::warn!(
                    %failure,
                    "the step that writes MIGRATING met its lock wait; the drain reads again",
                );
                Ok(BeginAnswer::LockWaitMet {
                    lock_wait: lock_wait.duration(),
                })
            }
        }
    }

    async fn install(&mut self) -> Result<InstallRan, InstallFailure> {
        install_schema_on(
            self.pool,
            self.family,
            InstallLineRule::Upgrade,
            InstallLockPlan::fleet(),
            self.log,
        )
        .await
        .map_err(install_failure)
    }

    async fn read_migration_failure(&mut self) -> Result<MigrationFailureRecord, PortFailure> {
        let statement = &READ_MIGRATION_FAILURE;
        let rows = self
            .rows(&statement.bind().finish())
            .await
            .map_err(unavailable)?;
        match rows.as_slice() {
            [] => Ok(MigrationFailureRecord::NotRecorded),
            [row] => migration_failure_of_row(row, statement).map_err(row_decode),
            _ => Err(shape(
                statement,
                format!("{} rows; the function returns at most one", rows.len()),
            )),
        }
    }

    async fn record_migration_failure(
        &mut self,
        to: ReleaseLine,
        failure: &MigrationFailure,
    ) -> Result<RecordAnswer, PortFailure> {
        let statement = &RECORD_MIGRATION_FAILURE;
        let line = to.as_sql();
        let version = failure.version();
        let sqlstate = failure.sqlstate().as_str().to_owned();
        let text = failure.failure().to_owned();
        let rows = self
            .rows(
                &statement
                    .bind()
                    .value(&line)
                    .value(&version)
                    .value(&sqlstate)
                    .value(&text)
                    .finish(),
            )
            .await
            .map_err(unavailable)?;
        let row = one_row(rows, statement).map_err(row_decode)?;
        let answer: String = column(&row, statement, "answer").map_err(row_decode)?;
        RecordAnswer::decode(&answer).map_err(|reason| shape(statement, reason))
    }

    async fn settle_alone(&mut self, to: ReleaseLine) -> Result<AdvanceSettle, PortFailure> {
        let statement = &SETTLE_LINE_ADVANCE;
        match self.transition(statement, "outcome", to).await? {
            TransitionEnd::Answer(answer) => {
                AdvanceSettle::decode(&answer).map_err(|reason| shape(statement, reason))
            }
            // The state stays MIGRATING with the chain installed; a rerun
            // settles. SQLSTATE 55P03 is transient by the class rule.
            TransitionEnd::LockWaitMet { failure, .. } => Err(unavailable(failure)),
        }
    }
}

/// The install failure of a run for `error`. A statement of the
/// transaction of a migration that the server refused with a permanent
/// SQLSTATE ([`SchemaInstallError::InMigration`]) is
/// [`InstallFailure::MigrationRefused`]: the same migration meets the same
/// refusal again. Pure.
pub(super) fn install_failure(error: SchemaInstallError) -> InstallFailure {
    match error {
        SchemaInstallError::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        } => InstallFailure::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        },
        SchemaInstallError::ReleaseLine(_) | SchemaInstallError::ReleaseLineChanged => {
            InstallFailure::LineChanged
        }
        SchemaInstallError::PreLineWorkersLive { workers, reach, .. } => {
            InstallFailure::PreLineWorkersLive { workers, reach }
        }
        SchemaInstallError::InMigration { version, failure } => {
            let refusal = migration_refusal(version, &failure);
            let cause = BrokerError::from(SchemaInstallError::InMigration { version, failure });
            match refusal {
                MigrationRefusal::Refused(failure) => {
                    InstallFailure::MigrationRefused { failure, cause }
                }
                MigrationRefusal::NotForGood => InstallFailure::Failed { cause },
            }
        }
        other @ (SchemaInstallError::Refused(_)
        | SchemaInstallError::OtherFamily { .. }
        | SchemaInstallError::UnknownStoredFamily(_)
        | SchemaInstallError::Lock(_)
        | SchemaInstallError::Statement(_)
        | SchemaInstallError::RowDecode(_)) => InstallFailure::Failed {
            cause: BrokerError::from(other),
        },
    }
}

/// Whether a failed statement of a migration transaction is a refusal for
/// good.
enum MigrationRefusal {
    /// The server refused it with a permanent SQLSTATE.
    Refused(MigrationFailure),
    /// A transient refusal, or no refusal (not sent, outcome unknown).
    NotForGood,
}

/// The refusal of migration `version` that `failure` is. A permanent
/// refusal whose SQLSTATE is not five ASCII digits or uppercase letters is
/// not for good: the record function refuses such a SQLSTATE, so it is not
/// recorded. Pure.
fn migration_refusal(version: i64, failure: &StatementFailure) -> MigrationRefusal {
    match (failure, failure.transience()) {
        (StatementFailure::StatementRefused { cause, .. }, crate::db::Transience::Permanent) => {
            match SqlStateCode::parse(cause.server_error().code().code()) {
                Ok(sqlstate) => MigrationRefusal::Refused(MigrationFailure::of_refusal(
                    version,
                    sqlstate,
                    &failure.to_string(),
                )),
                Err(_) => MigrationRefusal::NotForGood,
            }
        }
        (StatementFailure::StatementRefused { .. }, crate::db::Transience::Transient)
        | (StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. }, _) => {
            MigrationRefusal::NotForGood
        }
    }
}

/// One read of the failure record of the stored line on `pool` before
/// `deadline` ([`READ_MIGRATION_FAILURE`]): the read of the check at the
/// first operation, and of a producer write that the fence refused while
/// the line migrates. A database with no `horsies_release_line_records()`
/// (before migration 1024: SQLSTATE `42883` or `42P01`) records no failure.
/// Reads only.
///
/// Errors: [`LineReadError`].
pub(crate) async fn read_failure_record(
    pool: &CorePool,
    deadline: WorkDeadline,
) -> Result<MigrationFailureRecord, LineReadError> {
    let statement = &READ_MIGRATION_FAILURE;
    let bound = statement.bind().finish();
    let rows = match pool.query(CheckoutClass::Batch, &bound, deadline).await {
        Ok(rows) => rows,
        Err(failure) if names_a_missing_object(&failure) => {
            return Ok(MigrationFailureRecord::NotRecorded);
        }
        Err(failure) => return Err(LineReadError::Statement(failure)),
    };
    failure_record_of_rows(&rows, statement).map_err(LineReadError::RowDecode)
}

/// The failure record of the rows of `statement`
/// ([`READ_MIGRATION_FAILURE`]): no row (no line has settled) records no
/// failure. Pure.
///
/// Errors: more than one row, or a row that [`migration_failure_of_row`]
/// refuses.
fn failure_record_of_rows(
    rows: &[Row],
    statement: &TypedStatement,
) -> Result<MigrationFailureRecord, RowDecodeError> {
    match rows {
        [] => Ok(MigrationFailureRecord::NotRecorded),
        [row] => migration_failure_of_row(row, statement),
        _ => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("{} rows; the function returns at most one", rows.len()),
        }),
    }
}

/// The failure record of a row of [`READ_MIGRATION_FAILURE`]. Pure.
///
/// Errors: a column that does not decode; some of the four columns NULL
/// and some not (the table CHECK records all or none); a SQLSTATE that is
/// not five ASCII digits or uppercase letters (the column CHECK refuses
/// it).
fn migration_failure_of_row(
    row: &Row,
    statement: &TypedStatement,
) -> Result<MigrationFailureRecord, RowDecodeError> {
    let failed_at: Option<DateTime<Utc>> = column(row, statement, "migration_failed_at")?;
    let version: Option<i64> = column(row, statement, "migration_failed_version")?;
    let sqlstate: Option<String> = column(row, statement, "migration_failed_sqlstate")?;
    let failure: Option<String> = column(row, statement, "migration_failure")?;
    match (failed_at, version, sqlstate, failure) {
        (None, None, None, None) => Ok(MigrationFailureRecord::NotRecorded),
        (Some(failed_at), Some(version), Some(sqlstate), Some(failure)) => {
            let sqlstate =
                SqlStateCode::parse(&sqlstate).map_err(|refused| RowDecodeError::Shape {
                    statement: statement.name(),
                    reason: format!(
                        "migration_failed_sqlstate {sqlstate:?} is not a SQLSTATE: {refused}"
                    ),
                })?;
            Ok(MigrationFailureRecord::Recorded {
                failed_at,
                failure: MigrationFailure::of_stored(version, sqlstate, failure),
            })
        }
        (failed_at, version, sqlstate, failure) => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!(
                "a partly recorded migration failure: at {failed_at:?}, version {version:?}, \
                 SQLSTATE {sqlstate:?}, text {failure:?}"
            ),
        }),
    }
}

/// A recorded lock release bound or regain bound of `millis`: above zero
/// and at most [`RECORDED_BOUND_CEILING`]. Pure.
///
/// Errors: the reason for any other value.
pub(crate) fn recorded_bound(millis: i64) -> Result<Duration, String> {
    match u64::try_from(millis).map(Duration::from_millis) {
        Ok(bound) if !bound.is_zero() && bound <= RECORDED_BOUND_CEILING => Ok(bound),
        Ok(_) | Err(_) => Err(format!(
            "a recorded bound of {millis} ms, not above zero and at most {} ms",
            RECORDED_BOUND_CEILING.as_millis()
        )),
    }
}

/// Whether a read of `count` rows with the limit `batch` returned every
/// row. Pure.
fn reach_of(count: usize, batch: i32) -> WorkerListReach {
    match usize::try_from(batch).is_ok_and(|limit| count >= limit) {
        true => WorkerListReach::Cut,
        false => WorkerListReach::Complete,
    }
}

/// One row of [`LIVE_WORKERS_BELOW_LINE`]. Pure.
///
/// Errors: a column that does not decode; a lock text other than `HELD`
/// and `FREE`; a recorded line outside 1..=65535; recorded values of which
/// some are NULL (the table CHECK records all or none); a bound not above
/// zero.
fn waited_worker(row: &Row, statement: &TypedStatement) -> Result<WaitedWorker, RowDecodeError> {
    let shape = |reason: String| RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    };
    let worker_id: String = column(row, statement, "worker_id")?;
    let line: Option<i32> = column(row, statement, "release_line")?;
    let lock: String = column(row, statement, "liveness_lock")?;
    let release_ms: Option<i64> = column(row, statement, "lock_release_bound_ms")?;
    let regain_ms: Option<i64> = column(row, statement, "regain_bound_ms")?;
    let lock = match lock.as_str() {
        "HELD" => LivenessLock::Held,
        "FREE" => LivenessLock::Free,
        other => return Err(shape(format!("unknown liveness lock {other:?}"))),
    };
    let positive = |millis: i64| recorded_bound(millis).map_err(shape);
    let record = match (line, release_ms, regain_ms) {
        (None, None, None) => WaitedRecord::NotRecorded,
        (Some(line), Some(release_ms), Some(regain_ms)) => WaitedRecord::Recorded {
            line: ReleaseLine::from_stored(line).map_err(shape)?,
            lock_release_bound: positive(release_ms)?,
            regain_bound: positive(regain_ms)?,
        },
        (line, release_ms, regain_ms) => {
            return Err(shape(format!(
                "a partly recorded liveness row: line {line:?}, lock release bound \
                 {release_ms:?} ms, regain bound {regain_ms:?} ms"
            )));
        }
    };
    Ok(WaitedWorker {
        worker_id,
        record,
        lock,
    })
}
