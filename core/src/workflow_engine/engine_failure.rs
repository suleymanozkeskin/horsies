//! The end of a wake-up whose engine stopped with an error, for both engines.
//!
//! An engine stops a wake-up with a [`BrokerError`] in two cases
//! ([`EngineFailure::of`]):
//! - the database failed: its cause can clear, or no statement could be sent
//!   at all. The run is due again, for as long as the failure lasts;
//! - this run cannot go on: the server refuses a statement for a cause that
//!   stays, or a stored row or an answer breaks the contract of its reader.
//!
//! A race of two reads can give the second case once, and it clears by itself.
//! So a wake-up of each case ends as a failed database call, which blames
//! nobody. When as many wake-ups in a row as the crash limit have ended so and
//! the last of them met the second case, the run is quarantined with the
//! cause. A quarantine that is not written leaves the run due again: its delay
//! grows, and each try logs the cause.
//!
//! In every case the failure stops one run: the process that hosts the wake-up
//! goes on with its other runs. A panic of an engine has no database fact
//! behind it, and is not handled here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use tokio_postgres::error::{DbError, SqlState};

use crate::broker::core_rows::{checkout_batch, column, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::core::history::rerun::{SqlStateCode, SqlStateOf};
use crate::db::{
    sqlstate_transience, AbortedBy, CorePool, IsolationLevel, NotSentCause, ParameterType,
    StatementFailure, Transaction, Transience, TypedStatement, WorkDeadline,
    IN_FAILED_SQL_TRANSACTION,
};
use crate::worker::executor::child_host::WakeUpBodyScope;
use crate::workflow_engine::quarantine::{
    commit_quarantine, render_quarantine_detail, LastWriteQuarantine, QuarantineDetail,
    QuarantineWrite, UnreadableRecord,
};
use crate::workflow_engine::wake_up::{BegunWakeUp, StepsRecorded};

/// What an error that stopped an engine means for the run of its wake-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EngineFailure {
    /// The database failed for a cause that can clear, or nothing could be
    /// sent to it: not a fact about this run.
    DatabaseFailed,
    /// The next wake-up of this run meets the same failure. The detail names
    /// it for the quarantine.
    RunCannotGoOn(QuarantineDetail),
}

impl EngineFailure {
    /// The meaning of `error`. Pure.
    pub(crate) fn of(error: &BrokerError) -> Self {
        match error {
            BrokerError::Statement(failure) => Self::of_statement(failure),
            // The connection or the settings of this process: every run meets them alike.
            BrokerError::ConnectionFailed(_)
            | BrokerError::ListenerClosed
            | BrokerError::InvalidConnectionSettings(_)
            | BrokerError::ClientFamilyMismatch { .. }
            | BrokerError::SchemaRefused(_)
            | BrokerError::InstallLock(_)
            | BrokerError::PoolSettings(_)
            | BrokerError::ProcessRuntime(_) => Self::DatabaseFailed,
            broken @ (BrokerError::Serialization(_)
            | BrokerError::InvalidWorkflowNodeStatus
            | BrokerError::InvalidStatus(_)
            | BrokerError::InvalidExecutionClass(_)
            | BrokerError::TerminalizationContract(_)
            | BrokerError::ReadContract(_)
            | BrokerError::ClaimContract(_)
            | BrokerError::EndingCauseMissing { .. }
            | BrokerError::RowDecode(_)) => Self::contract_broken(&broken.to_string()),
        }
    }

    fn of_statement(failure: &StatementFailure) -> Self {
        match failure {
            StatementFailure::StatementRefused { statement, cause } => {
                Self::of_refusal(statement, cause.server_error())
            }
            StatementFailure::NotSent { statement, cause } => match cause {
                NotSentCause::Checkout(_)
                | NotSentCause::ConnectionClosed
                | NotSentCause::ConnectionDiscarded => Self::DatabaseFailed,
                NotSentCause::PrepareFailed(error) => match error.as_db_error() {
                    Some(server) => Self::of_refusal(statement, server),
                    None => Self::DatabaseFailed,
                },
                NotSentCause::TransactionAborted { by } => {
                    Self::of_aborted(statement, *by, &failure.to_string())
                }
            },
            // The next wake-up reads what the server decided.
            StatementFailure::OutcomeUnknown { .. } => Self::DatabaseFailed,
        }
    }

    /// The meaning of the error `server` that the server answered to
    /// `statement`: its SQLSTATE says whether the cause can clear. Pure.
    fn of_refusal(statement: &str, server: &DbError) -> Self {
        match sqlstate_transience(server.code()) {
            Transience::Transient => Self::DatabaseFailed,
            Transience::Permanent => {
                Self::refused(statement, server.code().code(), server.message())
            }
        }
    }

    /// The meaning of `statement`, which a transaction that `by` aborted did not
    /// send: the engine went on after a failure. The SQLSTATE of the refused
    /// statement says whether the cause can clear. With no such code it is 25P02,
    /// the answer of the server to a statement in an aborted transaction. Pure.
    fn of_aborted(statement: &str, by: AbortedBy, message: &str) -> Self {
        match by {
            AbortedBy::Statement {
                name,
                state: SqlStateOf::Database(code),
            } => match sqlstate_transience(&SqlState::from_code(code.as_str())) {
                Transience::Transient => Self::DatabaseFailed,
                Transience::Permanent => Self::refused(name, code.as_str(), message),
            },
            AbortedBy::Statement {
                name,
                state:
                    SqlStateOf::DatabaseCodeAbsent
                    | SqlStateOf::DatabaseCodeMalformed
                    | SqlStateOf::ConnectionLost
                    | SqlStateOf::NotADatabaseError,
            } => Self::refused(name, IN_FAILED_SQL_TRANSACTION, message),
            AbortedBy::RefusedCall => Self::refused(statement, IN_FAILED_SQL_TRANSACTION, message),
        }
    }

    fn refused(statement: &str, sqlstate: &str, message: &str) -> Self {
        match SqlStateCode::parse(sqlstate) {
            Ok(sqlstate) => Self::RunCannotGoOn(QuarantineDetail::statement_refused(
                statement, sqlstate, message,
            )),
            Err(refused) => Self::contract_broken(&format!(
                "the server refused the statement `{statement}` with the code {sqlstate:?} \
                 ({refused}): {message}"
            )),
        }
    }

    fn contract_broken(cause: &str) -> Self {
        Self::RunCannotGoOn(QuarantineDetail::record_unreadable(
            UnreadableRecord::EngineRow,
            cause,
        ))
    }
}

/// How the wake-up of a stopped engine ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailedWakeUpEnd {
    /// The host ends it as a failed database call: the run is due again.
    DueAgain,
    /// [`end_failed_wake_up`] wrote its end with the quarantine of the run, or
    /// found that the run or the claim was gone, so no end is owed.
    Settled,
}

/// An engine that stopped with an error, and the work that the code of its
/// wake-up left. The cancel rounds of that work are over. A quarantine with the
/// cause is written now ([`end_failed_wake_up`]): work that does not stop must not
/// hide it. Every other end of the wake-up waits until the work ended.
pub(crate) struct StoppedEngine {
    pub(crate) error: BrokerError,
    pub(crate) left_work: Arc<WakeUpBodyScope>,
}

/// The wake-up whose engine stopped, and where its end is written.
pub(crate) struct FailedWakeUp<'w> {
    pub(crate) pool: &'w CorePool,
    pub(crate) log: StatementLog,
    pub(crate) begun: &'w BegunWakeUp,
    /// The wake-ups in a row that may fail before the run is quarantined.
    pub(crate) crash_limit: i16,
    pub(crate) notice_pump: &'w Arc<OpenPools>,
}

/// Ends the wake-up `failed`, whose engine stopped with `error`, by the rule of
/// this module. A failure of the run is logged as an error with its cause; one
/// of the database, as a warning.
///
/// It gives no error: a quarantine that cannot be written is logged, and the
/// run is due again.
pub(crate) async fn end_failed_wake_up(
    failed: &FailedWakeUp<'_>,
    error: &BrokerError,
) -> FailedWakeUpEnd {
    let run = failed.begun.workflow_run_id;
    let detail = match EngineFailure::of(error) {
        EngineFailure::DatabaseFailed => {
            tracing::warn!(
                workflow_run_id = %run,
                wake_up_generation = failed.begun.claim_generation,
                %error,
                "a database call of the wake-up of workflow run {run} failed ({error}); the run \
                 is due again"
            );
            return FailedWakeUpEnd::DueAgain;
        }
        EngineFailure::RunCannotGoOn(detail) => detail,
    };
    let cause = render_quarantine_detail(&detail);
    match quarantine_at_the_limit(failed, &detail).await {
        Ok(AtTheLimit::Below { failures }) => {
            tracing::error!(
                workflow_run_id = %run,
                wake_up_generation = failed.begun.claim_generation,
                failures,
                crash_limit = failed.crash_limit,
                "the wake-up of workflow run {run} cannot go on: {cause}; {failures} wake-ups in \
                 a row failed, and {} quarantine the run",
                failed.crash_limit
            );
            FailedWakeUpEnd::DueAgain
        }
        Ok(AtTheLimit::Written(write)) => {
            tracing::error!(
                workflow_run_id = %run,
                wake_up_generation = failed.begun.claim_generation,
                crash_limit = failed.crash_limit,
                "workflow run {run} cannot go on: {cause}; its quarantine answered {write:?}"
            );
            FailedWakeUpEnd::Settled
        }
        Err(unwritten) => {
            tracing::error!(
                workflow_run_id = %run,
                wake_up_generation = failed.begun.claim_generation,
                error = %unwritten,
                "workflow run {run} cannot go on: {cause}; its quarantine was not written \
                 ({unwritten}), so the run is due again"
            );
            FailedWakeUpEnd::DueAgain
        }
    }
}

/// What the check of the crash limit did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AtTheLimit {
    /// `failures` wake-ups in a row failed, this one with them: fewer than the
    /// limit. Nothing was written.
    Below { failures: i32 },
    /// The limit is reached: the answer of the quarantine, committed.
    Written(QuarantineWrite),
}

/// Quarantines the run of `failed` with `detail` when this wake-up is the one
/// at the crash limit, in one transaction of its own.
///
/// Errors: a failed statement or commit. Nothing is written then, or the reply
/// of the commit is lost.
async fn quarantine_at_the_limit(
    failed: &FailedWakeUp<'_>,
    detail: &QuarantineDetail,
) -> Result<AtTheLimit, BrokerError> {
    let (pool, begun) = (failed.pool, failed.begun);
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &FAILED_WAKE_UPS_IN_A_ROW, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let failures = failures_before_in(&mut tx, failed, deadline)
        .await?
        .saturating_add(1);
    if failures < i32::from(failed.crash_limit) {
        tx.commit(deadline).await?;
        return Ok(AtTheLimit::Below { failures });
    }
    let quarantine = LastWriteQuarantine {
        begun,
        detail,
        steps_recorded: StepsRecorded::CountFromJournal,
        notice_pump: Some(failed.notice_pump),
    };
    let written = commit_quarantine(tx, failed.log, &quarantine, deadline).await?;
    Ok(AtTheLimit::Written(written))
}

/// The wake-ups of the run directly before this one that ended as a failed
/// database call, at most the crash limit.
async fn failures_before_in(
    tx: &mut Transaction<'_>,
    failed: &FailedWakeUp<'_>,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    let begun = failed.begun;
    let crash_limit = i32::from(failed.crash_limit);
    let statement = FAILED_WAKE_UPS_IN_A_ROW
        .bind()
        .value(&begun.workflow_run_id)
        .value(&begun.retention_class_id)
        .value(&begun.claim_generation)
        .value(&crash_limit)
        .finish();
    let row = one_row(
        query_in(tx, failed.log, &statement, deadline).await?,
        &FAILED_WAKE_UPS_IN_A_ROW,
    )?;
    Ok(column(&row, &FAILED_WAKE_UPS_IN_A_ROW, "failures")?)
}

static FAILED_WAKE_UPS_IN_A_ROW: TypedStatement = TypedStatement::new(
    "engine_failure_failed_wake_ups_in_a_row",
    "SELECT horsies.horsies_failed_wake_ups_in_a_row($1, $2, $3, $4) AS failures",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
        ParameterType::Int4,
    ],
);

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::broker::core_rows::RowDecodeError;
    use crate::catalog::QuarantineReason;
    use crate::db::{
        CancelRequestOutcome, CheckoutFailure, PoolRole, RefusalCause, UnknownOutcomeCause,
    };

    fn refused_with(server: DbError) -> BrokerError {
        BrokerError::Statement(StatementFailure::StatementRefused {
            statement: "write_a_step",
            cause: RefusalCause::Server(Box::new(server)),
        })
    }

    fn not_sent(cause: NotSentCause) -> BrokerError {
        BrokerError::Statement(StatementFailure::NotSent {
            statement: "write_a_step",
            cause,
        })
    }

    /// A refusal for a cause that stays is a fact about the run, and its detail
    /// names the statement, the code and the text of the server. A refusal for
    /// a cause that can clear is a fact about the database.
    #[tokio::test]
    async fn a_refused_statement_stops_the_run_only_for_a_cause_that_stays() {
        for code in [
            "23514", "23505", "42501", "42P01", "22001", "P0001", "XX001",
        ] {
            let server = crate::test_support::raised_server_error(code, "no such luck").await;
            assert_eq!(
                EngineFailure::of(&refused_with(server)),
                EngineFailure::RunCannotGoOn(QuarantineDetail::statement_refused(
                    "write_a_step",
                    SqlStateCode::parse(code).expect("a SQLSTATE"),
                    "no such luck",
                )),
                "{code}"
            );
        }
        for code in [
            "40001", "40P01", "55P03", "57014", "57P01", "53300", "25006", "XX000",
        ] {
            let server = crate::test_support::raised_server_error(code, "busy").await;
            assert_eq!(
                EngineFailure::of(&refused_with(server)),
                EngineFailure::DatabaseFailed,
                "{code}"
            );
        }
    }

    /// A statement that reached no server says nothing about the run, also when
    /// the cause stays (a closed pool). A statement after a failed one is a
    /// defect of the engine on this run.
    #[test]
    fn a_statement_that_was_not_sent_stops_the_run_only_on_an_aborted_transaction() {
        let closed = NotSentCause::Checkout(CheckoutFailure::PoolClosed {
            role: PoolRole::Main,
        });
        for cause in [
            closed,
            NotSentCause::ConnectionClosed,
            NotSentCause::ConnectionDiscarded,
        ] {
            assert_eq!(
                EngineFailure::of(&not_sent(cause)),
                EngineFailure::DatabaseFailed
            );
        }
    }

    /// A statement of an aborted transaction is as final as the refusal that aborted
    /// the transaction, and the detail names that refusal.
    #[test]
    fn an_aborted_transaction_has_the_meaning_of_the_refusal_that_aborted_it() {
        let of = |by| EngineFailure::of(&not_sent(NotSentCause::TransactionAborted { by }));
        let refused_with = |code: &str| AbortedBy::Statement {
            name: "read_the_run",
            state: SqlStateOf::Database(SqlStateCode::parse(code).expect("a SQLSTATE")),
        };
        assert_eq!(of(refused_with("40P01")), EngineFailure::DatabaseFailed);
        for (by, name, code) in [
            (refused_with("23514"), "read_the_run", "23514"),
            (AbortedBy::RefusedCall, "write_a_step", "25P02"),
        ] {
            let failure = of(by);
            let EngineFailure::RunCannotGoOn(QuarantineDetail::DatabaseStatementRefused {
                statement,
                sqlstate,
                ..
            }) = &failure
            else {
                panic!("the detail names the refusal {code}: {failure:?}");
            };
            assert_eq!(statement.as_str(), name);
            assert_eq!(sqlstate.as_str(), code);
        }
    }

    #[test]
    fn a_lost_reply_is_a_failure_of_the_database() {
        let lost = BrokerError::Statement(StatementFailure::OutcomeUnknown {
            statement: "write_a_step",
            cause: UnknownOutcomeCause::NoReplyWithinBound {
                bound: Duration::from_secs(1),
                grace: Duration::from_secs(1),
                cancel: CancelRequestOutcome::Sent,
            },
        });
        assert_eq!(EngineFailure::of(&lost), EngineFailure::DatabaseFailed);
    }

    /// A row that breaks the contract of its reader names itself in the detail.
    #[test]
    fn a_broken_row_stops_the_run_as_an_unreadable_record() {
        let broken = BrokerError::from(RowDecodeError::NoRow {
            statement: "read_the_run",
        });
        match EngineFailure::of(&broken) {
            EngineFailure::RunCannotGoOn(detail) => {
                assert_eq!(detail.reason(), QuarantineReason::RecordUnreadable);
                assert!(
                    render_quarantine_detail(&detail).contains("read_the_run"),
                    "{detail:?}"
                );
            }
            EngineFailure::DatabaseFailed => panic!("a broken row is a fact about the run"),
        }
    }
}
