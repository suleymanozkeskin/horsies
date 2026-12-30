//! A claimed task run whose begin failed because of the run itself: its stored
//! record cannot be read, or the database refused the begin for a value of its
//! own row. What tells each from another failure, and the count that ends the run
//! at its `max_attempts`.
//!
//! The record of a task run is its row, the rows that the row names (its options,
//! its workflow run, the root of its tree, the subject of a hook) and the rows of
//! the attempts before the claimed one. No send of the same read gives a broken
//! record, so a run that is only released would come back for ever.
//!
//! The count is `perennial_attempt_queue.failed_begins`. It counts these begins
//! only: `claims` also counts the claims that a worker gave back for another
//! cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::error::Error;
use std::time::Duration;

use tokio_postgres::types::WrongType;

use super::{commit_or_error, duration_to_micros_i64, ClaimedAttempt, LOAD_RETENTION_CLASSES};
use crate::broker::contract_breach::BreachKind;
use crate::broker::core_rows::{checkout_batch, column, one_row, query_in, StatementLog};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::migrations::expected_schema_version;
use crate::broker::terminalization::stored_error_message;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, RefusalCause, StatementFailure, TypedStatement,
};
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode};
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;

/// SQLSTATE `data_corrupted`: the server cannot give the stored bytes of a row.
const DATA_CORRUPTED: &str = "XX001";

static COUNT_FAILED_BEGIN: TypedStatement = TypedStatement::new(
    "claims_count_failed_begin",
    "SELECT perennial.perennial_count_failed_begin( \
         p_task_run_id => $1, \
         p_worker_id => $2, \
         p_generation => $3, \
         p_schema_version => $4, \
         p_ended_by => $5, \
         p_error_code => $6, \
         p_error_message => $7, \
         p_delay => ($8::bigint * interval '1 microsecond') \
     ) AS outcome",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Int8,
    ],
);

/// What the failure of a read that names one claimed task run alone says of its
/// stored record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailedRead {
    /// The record cannot be read, by any send of the read.
    RecordUnreadable,
    /// The failure is not one of the record: the database did not answer, it
    /// refused the statement, or the registry of the retention classes or the
    /// schema does not fit this build.
    OtherCause,
}

impl FailedRead {
    /// What `error` says. Pure.
    pub(crate) fn of(error: &BrokerError) -> Self {
        match error {
            BrokerError::ReadContract(breach) => Self::of_breach(breach.kind()),
            BrokerError::RowDecode(RowDecodeError::Column {
                statement, cause, ..
            }) if *statement != LOAD_RETENTION_CLASSES.name() => Self::of_column(cause),
            BrokerError::Statement(StatementFailure::StatementRefused {
                cause: RefusalCause::Server(refused),
                ..
            }) if refused.code().code() == DATA_CORRUPTED => Self::RecordUnreadable,
            BrokerError::Statement(_)
            | BrokerError::RowDecode(_)
            | BrokerError::InvalidWorkflowNodeStatus
            | BrokerError::Serialization(_)
            | BrokerError::InvalidStatus(_)
            | BrokerError::InvalidExecutionClass(_)
            | BrokerError::ConnectionFailed(_)
            | BrokerError::InvalidConnectionSettings(_)
            | BrokerError::ClientFamilyMismatch { .. }
            | BrokerError::SchemaRefused(_)
            | BrokerError::InstallLock(_)
            | BrokerError::ListenerClosed
            | BrokerError::TerminalizationContract(_)
            | BrokerError::ClaimContract(_)
            | BrokerError::EndingCauseMissing { .. }
            | BrokerError::EndNotEncoded(_)
            | BrokerError::PoolSettings(_)
            | BrokerError::ProcessRuntime(_) => Self::OtherCause,
        }
    }

    /// What a breach of `kind` says. The end of a run needs the registry row of
    /// its class, so a class with none is not a breach that an end can answer.
    /// Pure.
    fn of_breach(kind: &BreachKind) -> Self {
        match kind {
            BreachKind::RowMissing { .. }
            | BreachKind::PartitionMissing { .. }
            | BreachKind::FactMissing { .. }
            | BreachKind::OutsideItsSet { .. }
            | BreachKind::DoesNotDecode { .. }
            | BreachKind::Impossible { .. } => Self::RecordUnreadable,
            BreachKind::ClassNotRegistered { .. } | BreachKind::DoesNotEncode { .. } => {
                Self::OtherCause
            }
        }
    }

    /// What the failed decode `cause` of one column says: a value that does not
    /// decode is one of the record. A column that is absent or of another type
    /// is so in every row, so it is one of the schema. Pure.
    fn of_column(cause: &tokio_postgres::Error) -> Self {
        match cause.source() {
            Some(value) if !value.is::<WrongType>() => Self::RecordUnreadable,
            Some(_) | None => Self::OtherCause,
        }
    }
}

/// The SQLSTATE class of a value that the server cannot use (`data_exception`):
/// a number or a time out of its range, a division by zero.
const DATA_EXCEPTION_CLASS: &str = "22";
/// SQLSTATE `not_null_violation`.
const NOT_NULL_VIOLATION: &str = "23502";
/// SQLSTATE `check_violation`: also a rule of a row (`perennial_*_row_rules`).
const CHECK_VIOLATION: &str = "23514";

/// The refusal of a begin of one task run alone, with a code that a value of its own row
/// gives. A trigger or a defect of the begin gives the same codes for many runs, so the
/// claim pass counts it only beside a begin that the database accepted
/// (`Begins::settle_refused_for_a_row`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RefusedForItsRow {
    sqlstate: String,
    /// The text of the server.
    message: String,
}

impl RefusedForItsRow {
    /// The refusal that `error` tells, the failure of a begin that names one run
    /// alone. `None`: another cause. A unique or an exclusion conflict can be a
    /// race with another transaction, and every other refusal (a permission, a
    /// function that is not there, a lock) meets the begin of each run until the
    /// cause is gone, so none of them may end a run. Pure.
    pub(crate) fn of(error: &BrokerError) -> Option<Self> {
        let BrokerError::Statement(StatementFailure::StatementRefused {
            cause: RefusalCause::Server(refused),
            ..
        }) = error
        else {
            return None;
        };
        let code = refused.code().code();
        let of_the_row = code.starts_with(DATA_EXCEPTION_CLASS)
            || matches!(code, NOT_NULL_VIOLATION | CHECK_VIOLATION);
        of_the_row.then(|| Self {
            sqlstate: code.to_owned(),
            message: refused.message().to_owned(),
        })
    }

    pub(crate) fn sqlstate(&self) -> &str {
        &self.sqlstate
    }
}

/// Why the begin of a claimed task run failed because of the run itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FailedBeginCause {
    /// Its stored record cannot be read, for this reason.
    RecordUnreadable(String),
    /// The database refused the begin for a value of its row.
    Refused(RefusedForItsRow),
}

impl FailedBeginCause {
    /// The code with which the run ends. Pure.
    pub(crate) fn code(&self) -> BuiltInCode {
        match self {
            Self::RecordUnreadable(_) => BuiltInCode::TaskRunRecordUnreadable,
            Self::Refused(_) => BuiltInCode::TaskRunBeginRefused,
        }
    }

    /// Who ends the run. Pure.
    fn ended_by(&self) -> AttemptEndedBy {
        match self {
            Self::RecordUnreadable(_) => AttemptEndedBy::TaskRunRecordUnreadable,
            Self::Refused(_) => AttemptEndedBy::TaskRunBeginRefused,
        }
    }

    /// Why the claim goes back when the count did not end the run. Pure.
    pub(crate) fn release_reason(&self) -> ClaimReleaseReason {
        match self {
            Self::RecordUnreadable(_) => ClaimReleaseReason::RecordUnreadable,
            Self::Refused(_) => ClaimReleaseReason::DatabaseRefused,
        }
    }

    /// The cause in words, for the message of the end and for the logs. Pure.
    pub(crate) fn text(&self) -> String {
        match self {
            Self::RecordUnreadable(cause) => {
                format!("the stored record of the task run cannot be read: {cause}")
            }
            Self::Refused(refused) => format!(
                "the database refuses the begin of the task run for a value of its row: SQLSTATE {}: {}",
                refused.sqlstate, refused.message
            ),
        }
    }
}

/// What the count of a failed begin came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailedBeginOutcome {
    /// The begin is counted, and the attempt waits again.
    Counted,
    /// The attempt waits again and nothing is counted: the database holds a
    /// schema version above the one of this build, so a newer build can have
    /// written the record in a form that this build does not know.
    NotCounted,
    /// The count reached the `max_attempts` of the run: it ended failed with
    /// the code of the cause ([`FailedBeginCause::code`]). No attempt began.
    Ended,
    /// Another claim holds the attempt, or none. Nothing changed.
    LostClaim,
    /// The run has no attempt any more: it ended. Nothing changed.
    TaskAbsent,
    /// The claim holds the attempt in a state that is not claimed. Nothing
    /// changed.
    SourceStateConflict,
}

/// Counts the failed begin of the attempt `claimed`, which the worker
/// `worker_id` claimed and which `cause` keeps from its begin, with
/// `perennial_count_failed_begin`: the attempt waits again, not due before
/// `delay`, or the run ends failed with `cause` when the count reaches its
/// `max_attempts` (1 when that value cannot be read either).
///
/// The notices that it owes are drained after the commit.
///
/// Errors: [`BrokerError`] when the statement fails or its answer is none of the
/// listed outcomes, and nothing is written then. The statement runs in a `READ
/// COMMITTED` transaction, because an end reads the runs that wait for it after it
/// waited for a lock. After a lost reply of the `COMMIT` it may have committed, and
/// the claim is lost then.
pub(crate) async fn count_failed_begin(
    pool: &CorePool,
    log: StatementLog,
    claimed: &ClaimedAttempt,
    worker_id: i32,
    cause: &FailedBeginCause,
    delay: Duration,
    drain: NoticeDrain<'_>,
) -> Result<FailedBeginOutcome, BrokerError> {
    let statement = &COUNT_FAILED_BEGIN;
    let delay_us = duration_to_micros_i64(delay, "release delay")?;
    let schema_version = expected_schema_version();
    let ended_by = cause.ended_by().to_db_code();
    let error_code = cause.code().as_str();
    let error_message = stored_error_message(&cause.text());
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let bound = statement
        .bind()
        .value(&claimed.task_run_id)
        .value(&worker_id)
        .value(&claimed.claim_generation)
        .value(&schema_version)
        .value(&ended_by)
        .value(&error_code)
        .value(&error_message)
        .value(&delay_us)
        .finish();
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let rows = query_in(&mut tx, log, &bound, deadline).await?;
    let row = one_row(rows, statement)?;
    let answer: String = column(&row, statement, "outcome")?;
    let outcome = failed_begin_outcome_of(&answer)?;
    commit_or_error(tx, deadline).await?;
    match outcome {
        FailedBeginOutcome::Counted
        | FailedBeginOutcome::NotCounted
        | FailedBeginOutcome::Ended => {
            drain.after_commit();
        }
        FailedBeginOutcome::LostClaim
        | FailedBeginOutcome::TaskAbsent
        | FailedBeginOutcome::SourceStateConflict => {}
    }
    Ok(outcome)
}

/// The outcome that the answer `answer` of `perennial_count_failed_begin` names.
/// Pure.
fn failed_begin_outcome_of(answer: &str) -> Result<FailedBeginOutcome, RowDecodeError> {
    match answer {
        "RELEASED" => Ok(FailedBeginOutcome::Counted),
        "NOT_COUNTED" => Ok(FailedBeginOutcome::NotCounted),
        "ENDED" => Ok(FailedBeginOutcome::Ended),
        "LOST_CLAIM" => Ok(FailedBeginOutcome::LostClaim),
        "TASK_ABSENT" => Ok(FailedBeginOutcome::TaskAbsent),
        "SOURCE_STATE_CONFLICT" => Ok(FailedBeginOutcome::SourceStateConflict),
        other => Err(RowDecodeError::Shape {
            statement: COUNT_FAILED_BEGIN.name(),
            reason: format!("unexpected perennial_count_failed_begin outcome {other:?}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::contract_breach::ContractBreach;

    #[test]
    fn a_broken_record_is_told_from_a_failure_that_is_not_one_of_the_record() {
        let run = "task run 7";
        for broken in [
            ContractBreach::row_missing(run, "perennial_task_runs_c1"),
            ContractBreach::partition_missing(run, "perennial_workflow_runs_c1"),
            ContractBreach::fact_missing(run, "schedule name"),
            ContractBreach::outside_its_set(run, "origin", 12),
            ContractBreach::does_not_decode(run, "a wrong length"),
            ContractBreach::impossible(run, "it names two owners"),
        ] {
            let error = BrokerError::from(broken);
            assert_eq!(
                FailedRead::of(&error),
                FailedRead::RecordUnreadable,
                "{error}"
            );
        }
        for other in [
            BrokerError::from(ContractBreach::class_not_registered(run, 3)),
            BrokerError::ClaimContract(ContractBreach::impossible(run, "a wrong answer")),
            BrokerError::RowDecode(RowDecodeError::NoRow {
                statement: "a read",
            }),
            BrokerError::ConnectionFailed("the server is away".to_owned()),
            BrokerError::ListenerClosed,
        ] {
            assert_eq!(FailedRead::of(&other), FailedRead::OtherCause, "{other}");
        }
    }

    /// The server names a row whose stored bytes are corrupted with `XX001`. A
    /// refusal for another cause says nothing of the record.
    #[tokio::test]
    async fn corrupted_bytes_of_a_row_are_a_broken_record_and_another_refusal_is_not() {
        for (sqlstate, says) in [
            (DATA_CORRUPTED, FailedRead::RecordUnreadable),
            ("42501", FailedRead::OtherCause),
            ("40001", FailedRead::OtherCause),
        ] {
            let raised = perennial_core_db::db_test_support::errors::raised_server_error(
                sqlstate,
                "test refusal",
            )
            .await;
            let refused = BrokerError::Statement(StatementFailure::StatementRefused {
                statement: "test_statement",
                cause: RefusalCause::Server(Box::new(raised)),
            });
            assert_eq!(FailedRead::of(&refused), says, "{sqlstate}");
        }
    }

    #[test]
    fn each_answer_names_its_outcome_and_an_unknown_one_is_refused() {
        for (answer, outcome) in [
            ("RELEASED", FailedBeginOutcome::Counted),
            ("NOT_COUNTED", FailedBeginOutcome::NotCounted),
            ("ENDED", FailedBeginOutcome::Ended),
            ("LOST_CLAIM", FailedBeginOutcome::LostClaim),
            ("TASK_ABSENT", FailedBeginOutcome::TaskAbsent),
            (
                "SOURCE_STATE_CONFLICT",
                FailedBeginOutcome::SourceStateConflict,
            ),
        ] {
            assert_eq!(failed_begin_outcome_of(answer).ok(), Some(outcome));
        }
        assert!(failed_begin_outcome_of("GONE").is_err());
    }
}
