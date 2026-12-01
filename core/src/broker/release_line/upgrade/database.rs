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
//!   exclusive migration lock wait), whose `BEGIN`, statements and `COMMIT`
//!   share one deadline.

use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::run::{requester_of, run_upgrade, UpgradePort};
use super::{
    BeginAnswer, HolderTake, LinelessRead, LivenessLock, RequestAnswer, UpgradeError,
    UpgradeOutcome, WaitedRead, WaitedRecord, WaitedWorker, WorkerListReach, LINELESS_WORKER_BATCH,
    WAITED_WORKER_BATCH,
};
use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::{column, one_row, query_in, query_on, RowDecodeError, StatementLog};
use crate::broker::migrations::{
    exclusive_lock_wait, install_schema_on, is_lock_wait_cause, AdvanceSettle, InstallLineRule,
    InstallLockPlan, SchemaInstallError, SETTLE_LINE_ADVANCE, SET_LOCAL_LOCK_TIMEOUT,
};
use crate::broker::release_line::boot::{WithdrawAnswer, WITHDRAW_LINE_ADVANCE};
use crate::broker::release_line::{
    names_a_missing_object, read_line_on, LineCheckError, LineReading, ReleaseLine, RELEASE_LINE,
};
use crate::broker::BrokerError;
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, PooledConnection, Row,
    StatementFailure, TypedStatement, WorkDeadline,
};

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

/// The worker ids of the liveness rows whose advisory lock a session holds,
/// in worker id order, at most `$1`. It reads no column of the release
/// line, so it runs on a schema before the release line.
static READ_LINELESS_WORKERS: TypedStatement = TypedStatement::new(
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
/// Errors: [`UpgradeError`]. A checkout of the holder session that fails is
/// [`UpgradeError::DatabaseUnavailable`]; nothing was written.
pub(crate) async fn upgrade_on(
    pool: &CorePool,
    family: ClientFamily,
    log: StatementLog,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    let session = pool
        .checkout_before(CheckoutClass::Batch, pool.caller_work_deadline())
        .await
        .map_err(|cause| UpgradeError::DatabaseUnavailable {
            cause: StatementFailure::NotSent {
                statement: TRY_ADVANCE_HOLDER.name(),
                cause: NotSentCause::Checkout(cause),
            },
        })?;
    let mut port = DatabaseUpgrade {
        pool,
        session,
        family,
        run_id: run_identity(),
        log,
    };
    run_upgrade(&mut port, RELEASE_LINE, cancel).await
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
enum TransitionEnd {
    /// The transaction committed with this answer.
    Answer(String),
    /// A statement met the lock wait (55P03); the transaction rolled back.
    LockWaitMet(StatementFailure),
}

fn unavailable(cause: StatementFailure) -> UpgradeError {
    UpgradeError::DatabaseUnavailable { cause }
}

fn shape(statement: &TypedStatement, reason: String) -> UpgradeError {
    UpgradeError::RowDecode(RowDecodeError::Shape {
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
    /// the text column `column_name`. A lock wait met (55P03) rolls back and
    /// is [`TransitionEnd::LockWaitMet`].
    async fn transition(
        &mut self,
        statement: &'static TypedStatement,
        column_name: &'static str,
        to: ReleaseLine,
    ) -> Result<TransitionEnd, UpgradeError> {
        let deadline = self.deadline();
        let setting = exclusive_lock_wait(self.pool.caller_work_bound()).setting();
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
                let row = one_row(rows, statement).map_err(UpgradeError::RowDecode)?;
                let answer: String =
                    column(&row, statement, column_name).map_err(UpgradeError::RowDecode)?;
                Ok(TransitionEnd::Answer(answer))
            }
            Err(failure) => {
                let _rolled_back = transaction.rollback(deadline).await;
                match &failure {
                    StatementFailure::StatementRefused { cause, .. }
                        if is_lock_wait_cause(cause) =>
                    {
                        Ok(TransitionEnd::LockWaitMet(failure))
                    }
                    StatementFailure::StatementRefused { .. }
                    | StatementFailure::NotSent { .. }
                    | StatementFailure::OutcomeUnknown { .. } => Err(unavailable(failure)),
                }
            }
        }
    }
}

impl UpgradePort for DatabaseUpgrade<'_> {
    async fn take_holder(&mut self) -> Result<HolderTake, UpgradeError> {
        let statement = &TRY_ADVANCE_HOLDER;
        let rows = match self.rows(&statement.bind().finish()).await {
            Ok(rows) => rows,
            Err(failure) if names_a_missing_object(&failure) => {
                return Ok(HolderTake::NoLineTable);
            }
            Err(failure) => return Err(unavailable(failure)),
        };
        let row = one_row(rows, statement).map_err(UpgradeError::RowDecode)?;
        let acquired: bool =
            column(&row, statement, "acquired").map_err(UpgradeError::RowDecode)?;
        match acquired {
            true => Ok(HolderTake::Taken),
            false => {
                let statement = &READ_ADVANCE_REQUESTER;
                let rows = self
                    .rows(&statement.bind().finish())
                    .await
                    .map_err(unavailable)?;
                let requested_by: Option<String> = match rows.first() {
                    Some(row) => {
                        column(row, statement, "requested_by").map_err(UpgradeError::RowDecode)?
                    }
                    None => None,
                };
                Ok(HolderTake::HeldElsewhere {
                    requested_by: requester_of(requested_by),
                })
            }
        }
    }

    async fn release_holder(&mut self) -> Result<(), UpgradeError> {
        let statement = &RELEASE_ADVANCE_HOLDER;
        let rows = self
            .rows(&statement.bind().finish())
            .await
            .map_err(unavailable)?;
        let row = one_row(rows, statement).map_err(UpgradeError::RowDecode)?;
        let released: bool =
            column(&row, statement, "released").map_err(UpgradeError::RowDecode)?;
        match released {
            true => Ok(()),
            false => Err(shape(
                statement,
                "the holder session did not hold the advance holder lock".to_owned(),
            )),
        }
    }

    async fn read_line(&mut self) -> Result<LineReading, UpgradeError> {
        let deadline = self.deadline();
        read_line_on(&mut self.session, self.log, deadline)
            .await
            .map_err(|error| match error {
                LineCheckError::Statement(failure) => unavailable(failure),
                LineCheckError::RowDecode(error) => UpgradeError::RowDecode(error),
                LineCheckError::Refused(_) | LineCheckError::Changed => UpgradeError::LineChanged,
            })
    }

    async fn lineless_workers(&mut self) -> Result<LinelessRead, UpgradeError> {
        let statement = &READ_LINELESS_WORKERS;
        let batch = LINELESS_WORKER_BATCH;
        let rows = match self.rows(&statement.bind().value(&batch).finish()).await {
            Ok(rows) => rows,
            // An empty database has no liveness table: no live worker.
            Err(failure) if names_a_missing_object(&failure) => Vec::new(),
            Err(failure) => return Err(unavailable(failure)),
        };
        let workers = rows
            .iter()
            .map(|row| column::<String>(row, statement, "worker_id"))
            .collect::<Result<Vec<String>, RowDecodeError>>()
            .map_err(UpgradeError::RowDecode)?;
        Ok(LinelessRead {
            reach: reach_of(workers.len(), batch),
            workers,
        })
    }

    async fn request_advance(
        &mut self,
        from: ReleaseLine,
        to: ReleaseLine,
    ) -> Result<RequestAnswer, UpgradeError> {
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
        let row = one_row(rows, statement).map_err(UpgradeError::RowDecode)?;
        let answer: String = column(&row, statement, "outcome").map_err(UpgradeError::RowDecode)?;
        RequestAnswer::decode(&answer).map_err(|reason| shape(statement, reason))
    }

    async fn withdraw(&mut self, to: ReleaseLine) -> Result<WithdrawAnswer, UpgradeError> {
        let statement = &WITHDRAW_LINE_ADVANCE;
        let line = to.as_sql();
        let rows = self
            .rows(&statement.bind().value(&line).finish())
            .await
            .map_err(unavailable)?;
        let row = one_row(rows, statement).map_err(UpgradeError::RowDecode)?;
        let answer: String = column(&row, statement, "answer").map_err(UpgradeError::RowDecode)?;
        WithdrawAnswer::decode(&answer).map_err(|reason| shape(statement, reason))
    }

    async fn waited_workers(&mut self, line: ReleaseLine) -> Result<WaitedRead, UpgradeError> {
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
            .map_err(UpgradeError::RowDecode)?;
        Ok(WaitedRead {
            reach: reach_of(workers.len(), batch),
            workers,
        })
    }

    async fn begin_migration(&mut self, to: ReleaseLine) -> Result<BeginAnswer, UpgradeError> {
        let statement = &BEGIN_LINE_MIGRATION;
        match self.transition(statement, "answer", to).await? {
            TransitionEnd::Answer(answer) => {
                BeginAnswer::decode(&answer).map_err(|reason| shape(statement, reason))
            }
            TransitionEnd::LockWaitMet(failure) => {
                tracing::warn!(
                    %failure,
                    "the step that writes MIGRATING met its lock wait; the drain reads again",
                );
                Ok(BeginAnswer::LockWaitMet)
            }
        }
    }

    async fn install(&mut self) -> Result<(), UpgradeError> {
        install_schema_on(
            self.pool,
            self.family,
            InstallLineRule::Upgrade,
            InstallLockPlan::fleet(),
            self.log,
        )
        .await
        .map_err(install_error)
    }

    async fn settle_alone(&mut self, to: ReleaseLine) -> Result<AdvanceSettle, UpgradeError> {
        let statement = &SETTLE_LINE_ADVANCE;
        match self.transition(statement, "outcome", to).await? {
            TransitionEnd::Answer(answer) => {
                AdvanceSettle::decode(&answer).map_err(|reason| shape(statement, reason))
            }
            // The state stays MIGRATING with the chain installed; a rerun
            // settles. SQLSTATE 55P03 is transient by the class rule.
            TransitionEnd::LockWaitMet(failure) => Err(unavailable(failure)),
        }
    }
}

/// The error of the install of a run. Pure.
fn install_error(error: SchemaInstallError) -> UpgradeError {
    match error {
        SchemaInstallError::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        } => UpgradeError::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        },
        SchemaInstallError::ReleaseLine(_) | SchemaInstallError::ReleaseLineChanged => {
            UpgradeError::LineChanged
        }
        other @ (SchemaInstallError::Refused(_)
        | SchemaInstallError::OtherFamily { .. }
        | SchemaInstallError::UnknownStoredFamily(_)
        | SchemaInstallError::Lock(_)
        | SchemaInstallError::Statement(_)
        | SchemaInstallError::RowDecode(_)) => UpgradeError::InstallFailed {
            cause: BrokerError::from(other),
        },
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
    let positive = |millis: i64| -> Result<Duration, RowDecodeError> {
        match u64::try_from(millis) {
            Ok(value) if value > 0 => Ok(Duration::from_millis(value)),
            Ok(_) | Err(_) => Err(shape(format!("a bound of {millis} ms, not above zero"))),
        }
    };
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
