//! The read of the claim state of each run that a worker holds
//! (`horsies_run_claim_states`).
//!
//! A run is held while its live row is CLAIMED or RUNNING at the worker and
//! at the claim generation of the run, whatever its finalizing marker
//! holds. Otherwise the claim ended the task itself (a history row that only
//! the claim writes, at the worker and the claim generation), an operator
//! cancelled it at that claim (history kind `CANCEL_ADMIN` at the same claim
//! generation), or its claim is lost: the live row is at another claim, the
//! task is in history with another end, or neither table holds it. A lost
//! claim stays lost.
//!
//! The read is bounded: at most [`MAX_RUN_CLAIM_STATES_READ`] runs per
//! statement, and one deadline from before the checkout
//! ([`RUN_CLAIM_STATES_READ_BOUND`]): the wait for a pooled connection is at
//! most [`RUN_CLAIM_STATES_CHECKOUT_WAIT`], and the statement gets its cancel
//! request at the end of the read, at least
//! [`RUN_CLAIM_STATES_STATEMENT_BOUND`] after the checkout. These are the
//! bounds that the read of cancelled runs had before it.
//!
//! The worker's cancel router reads the claim states of its beat misses and,
//! after its listener lost notices, of every held run
//! (`crate::worker::cancel_router`). The SQL function
//! `horsies_cancelled_runs` stays in the schema for a worker of an earlier
//! build; this core does not call it.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, SubsecRound, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{column, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::postgres::PostgresBroker;
use crate::db::{
    CheckoutClass, CorePool, ExplicitReadBound, NotSentCause, ParameterType, Row, StatementFailure,
    TypedStatement, WorkDeadline,
};

/// The most runs of one read statement: the bound of
/// `horsies_run_claim_states`. A caller with more runs reads them in parts
/// of this size.
pub(crate) const MAX_RUN_CLAIM_STATES_READ: usize = 1_000;

/// The longest wait of the read for a pooled connection.
pub(crate) const RUN_CLAIM_STATES_CHECKOUT_WAIT: Duration = Duration::from_secs(2);

/// The shortest run of the statement of the read before its cancel request:
/// the statement gets the time of the read that the checkout left.
pub(crate) const RUN_CLAIM_STATES_STATEMENT_BOUND: Duration = Duration::from_secs(5);

/// The sub-second digits that a PostgreSQL `timestamptz` holds: microseconds.
const CLAIM_GENERATION_SUBSEC_DIGITS: u16 = 6;

/// The bound of the whole read, its checkout included.
const RUN_CLAIM_STATES_READ_BOUND: ExplicitReadBound = ExplicitReadBound::checkout_then_statement(
    RUN_CLAIM_STATES_CHECKOUT_WAIT,
    RUN_CLAIM_STATES_STATEMENT_BOUND,
);

/// One run of a task: the task id and the claim generation (`claimed_at`)
/// of the claim that runs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RunClaim {
    pub task_id: Uuid,
    pub claimed_at: DateTime<Utc>,
}

/// The stage of a run whose claim holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeldPhase {
    /// The row is CLAIMED: the start of the attempt has not committed.
    NotStarted,
    /// The row is RUNNING with no finalizing marker.
    Running,
    /// The row is RUNNING with the finalizing marker: the body ended and the
    /// end is on its way.
    Finalizing,
}

/// What the read found for a run whose claim is lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LostEvidence {
    /// The live row is at another owner or claim generation, or in another
    /// status (recovery put it back to PENDING, or another claim took it).
    LiveAtOtherClaim,
    /// No live row; the history row is of another end than an operator
    /// cancel at this claim generation.
    InHistory,
    /// No live row and no history row (pruned, or never sent).
    NotFound,
}

/// The claim state of one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunClaimState {
    /// The claim holds.
    Held(HeldPhase),
    /// The claim ended the task itself: the history row is an end that only
    /// the claim writes (its success or failed attempt, or a stop of its
    /// child before the body), at this worker and this claim generation. The
    /// claim was not lost; the end of the run is on its way.
    EndedByThisClaim,
    /// An operator cancelled the task while this claim ran it.
    CancelledByOperator,
    /// The claim is lost, for good.
    ClaimLost(LostEvidence),
}

/// One run and its claim state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ClaimStateOfRun {
    pub(crate) run: RunClaim,
    pub(crate) state: RunClaimState,
}

/// The claim state of each pair of `$2` and `$3` (in matching order) for the
/// worker `$1`: `horsies_run_claim_states`. Reads only; locks nothing.
static RUN_CLAIM_STATES: TypedStatement = TypedStatement::new(
    "run_claim_states",
    "SELECT task_id, claimed_at, state, evidence \
     FROM horsies_run_claim_states($1::text, $2::uuid[], $3::timestamptz[])",
    &[
        ParameterType::Text,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
    ],
);

/// Why a read of claim states gave no answer.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RunClaimStatesReadError {
    /// The worker id is empty; nothing was sent. The function refuses an
    /// empty worker id (22023) whatever the runs; this read refuses it first.
    #[error("a read of claim states needs a worker id; the worker id is empty")]
    EmptyWorkerId,
    /// More runs than one statement reads; nothing was sent.
    #[error(
        "a read of claim states takes at most {max} runs, not {count}",
        max = MAX_RUN_CLAIM_STATES_READ
    )]
    TooManyRuns { count: usize },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl PostgresBroker {
    /// [`read_run_claim_states`] on the main core pool of this broker.
    ///
    /// Errors: as [`read_run_claim_states`], and
    /// [`RunClaimStatesReadError::Broker`] with [`BrokerError::PoolSettings`]
    /// when the pools cannot open (nothing sent).
    pub(crate) async fn read_run_claim_states(
        &self,
        worker_id: &str,
        runs: &[RunClaim],
    ) -> Result<Vec<ClaimStateOfRun>, RunClaimStatesReadError> {
        let open = self.core_pools_for_read()?;
        read_run_claim_states(open.main(), self.statement_log(), worker_id, runs).await
    }
}

/// The claim state of each run of `runs` that the worker `worker_id` holds,
/// in the order of `runs`, each distinct run once: one statement on `pool`,
/// checked out as reserved work (the read decides whether running task code
/// must stop), within the bounds of the module docs. Reads only.
///
/// The claim generation of each run is cut to microseconds (what the column
/// holds) before the call and before the comparison with the answers; the
/// runs of the result carry the cut value, and two runs of one task that
/// differ only below a microsecond are one run.
///
/// A live row of the same owner and the same claim generation in another
/// status (for example PENDING after a recovery) answers
/// `LIVE_AT_OTHER_CLAIM`: the read fails closed, and only `CLAIM_LOST` means
/// stop. The end that the claim wrote itself is `ENDED_BY_THIS_CLAIM`, never
/// `CLAIM_LOST`.
///
/// Errors: [`RunClaimStatesReadError::EmptyWorkerId`] for an empty
/// `worker_id`, with no run or with runs (nothing sent);
/// [`RunClaimStatesReadError::TooManyRuns`] for more than
/// [`MAX_RUN_CLAIM_STATES_READ`] runs (nothing sent);
/// [`RunClaimStatesReadError::Broker`]: [`BrokerError::Statement`] for no
/// connection within [`RUN_CLAIM_STATES_CHECKOUT_WAIT`] (nothing sent), a
/// refusal or a cancel at the end of the read,
/// transient when its cause may clear; [`BrokerError::RowDecode`] for a row
/// outside the statement's columns, an unknown state or evidence, or answers
/// that are not the distinct runs in input order. No error changes a row.
pub(crate) async fn read_run_claim_states(
    pool: &CorePool,
    log: StatementLog,
    worker_id: &str,
    runs: &[RunClaim],
) -> Result<Vec<ClaimStateOfRun>, RunClaimStatesReadError> {
    if worker_id.is_empty() {
        return Err(RunClaimStatesReadError::EmptyWorkerId);
    }
    match runs.len() {
        0 => return Ok(Vec::new()),
        count if count > MAX_RUN_CLAIM_STATES_READ => {
            return Err(RunClaimStatesReadError::TooManyRuns { count })
        }
        _ => {}
    }
    let runs = runs_at_column_precision(runs);
    let statement = &RUN_CLAIM_STATES;
    let task_ids: Vec<Uuid> = runs.iter().map(|run| run.task_id).collect();
    let claim_generations: Vec<DateTime<Utc>> = runs.iter().map(|run| run.claimed_at).collect();
    let bound = statement
        .bind()
        .value(&worker_id)
        .value(&task_ids)
        .value(&claim_generations)
        .finish();
    log.log(statement);
    let deadline = WorkDeadline::explicit_read(RUN_CLAIM_STATES_READ_BOUND);
    let mut connection = pool
        .checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: statement.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let rows = connection
        .query(&bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let answers = rows
        .iter()
        .map(claim_state_of_row)
        .collect::<Result<Vec<_>, _>>()
        .map_err(BrokerError::from)?;
    answers_for_runs(&runs, answers)
        .map_err(|error| RunClaimStatesReadError::Broker(BrokerError::from(error)))
}

/// `runs` with each claim generation cut to microseconds. Pure.
fn runs_at_column_precision(runs: &[RunClaim]) -> Vec<RunClaim> {
    runs.iter()
        .map(|run| RunClaim {
            task_id: run.task_id,
            claimed_at: run.claimed_at.trunc_subsecs(CLAIM_GENERATION_SUBSEC_DIGITS),
        })
        .collect()
}

/// The run and the claim state of one row.
fn claim_state_of_row(row: &Row) -> Result<ClaimStateOfRun, RowDecodeError> {
    let statement = &RUN_CLAIM_STATES;
    let run = RunClaim {
        task_id: column::<Uuid>(row, statement, "task_id")?,
        claimed_at: column::<DateTime<Utc>>(row, statement, "claimed_at")?,
    };
    let state = column::<&str>(row, statement, "state")?;
    let evidence = column::<&str>(row, statement, "evidence")?;
    let state = parse_claim_state(state, evidence)?;
    Ok(ClaimStateOfRun { run, state })
}

/// The claim state of the text pair `state`, `evidence` of a row. Pure.
///
/// Errors: [`RowDecodeError::Shape`] for a pair outside the contract of
/// `horsies_run_claim_states`.
fn parse_claim_state(state: &str, evidence: &str) -> Result<RunClaimState, RowDecodeError> {
    match (state, evidence) {
        ("HELD", "NOT_STARTED") => Ok(RunClaimState::Held(HeldPhase::NotStarted)),
        ("HELD", "RUNNING") => Ok(RunClaimState::Held(HeldPhase::Running)),
        ("HELD", "FINALIZING") => Ok(RunClaimState::Held(HeldPhase::Finalizing)),
        ("ENDED_BY_THIS_CLAIM", "IN_HISTORY") => Ok(RunClaimState::EndedByThisClaim),
        ("CANCELLED_BY_OPERATOR", "CANCEL_ADMIN") => Ok(RunClaimState::CancelledByOperator),
        ("CLAIM_LOST", "LIVE_AT_OTHER_CLAIM") => {
            Ok(RunClaimState::ClaimLost(LostEvidence::LiveAtOtherClaim))
        }
        ("CLAIM_LOST", "IN_HISTORY") => Ok(RunClaimState::ClaimLost(LostEvidence::InHistory)),
        ("CLAIM_LOST", "NOT_FOUND") => Ok(RunClaimState::ClaimLost(LostEvidence::NotFound)),
        _ => Err(RowDecodeError::Shape {
            statement: RUN_CLAIM_STATES.name(),
            reason: format!("unknown claim state {state:?} with evidence {evidence:?}"),
        }),
    }
}

/// `answers` when they are the distinct runs of `runs`, each once, in the
/// order of its first position: the result contract of
/// `horsies_run_claim_states`. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming the first position where the
/// answers and the runs differ. A run with no answer is never taken as held
/// or as lost.
fn answers_for_runs(
    runs: &[RunClaim],
    answers: Vec<ClaimStateOfRun>,
) -> Result<Vec<ClaimStateOfRun>, RowDecodeError> {
    let mut seen: HashSet<RunClaim> = HashSet::with_capacity(runs.len());
    let distinct: Vec<RunClaim> = runs
        .iter()
        .copied()
        .filter(|run| seen.insert(*run))
        .collect();
    let answered: Vec<RunClaim> = answers.iter().map(|answer| answer.run).collect();
    match distinct == answered {
        true => Ok(answers),
        false => Err(RowDecodeError::Shape {
            statement: RUN_CLAIM_STATES.name(),
            reason: format!(
                "{} answers for {} distinct runs; first difference at position {}",
                answered.len(),
                distinct.len(),
                first_difference(&distinct, &answered),
            ),
        }),
    }
}

/// The first position where `expected` and `answered` differ: the length of
/// the shorter list when one is a prefix of the other. Pure.
fn first_difference(expected: &[RunClaim], answered: &[RunClaim]) -> usize {
    expected
        .iter()
        .zip(answered)
        .position(|(left, right)| left != right)
        .unwrap_or_else(|| expected.len().min(answered.len()))
}

#[cfg(test)]
mod tests;
