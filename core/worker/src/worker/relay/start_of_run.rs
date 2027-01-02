//! Whether a queued caller command can still make a workflow run: what a
//! relay asks when it applies a held signal whose receiving run does not
//! exist.
//!
//! The call of such a signal did not find its run, because a call of the same
//! caller's transaction, or of a transaction before it, starts the run. The
//! relay can meet the signal before the run exists: the apply of the start
//! failed and the start stays queued, another relay applies the start now, or
//! the start is behind the signal in the queue. A stored refusal is the final
//! answer of a call, so the relay refuses the signal only when no queued
//! command can make its run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use perennial_core_db::db::{CorePool, ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, one_row, query_in, read_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::AppOutbox;

/// The queued start batches whose payloads one look searches for the id of
/// a run, oldest first. Engine tuning: the read of the payloads grows with
/// it. With more batches queued the look cannot tell, and it answers that the
/// start is queued: a signal is then looked at again, never refused wrongly.
pub(super) const START_BATCHES_SEARCHED: i64 = 64;

/// Whether a held command that can make the workflow run `$1` is queued. A
/// start, a signal-or-start and a rerun have the id of their run as their
/// command id. A start batch holds the 16 bytes of the id of each of its runs
/// in its payload: the statement searches the oldest `$2` batches, and
/// answers `true` when at least that many are queued.
static START_IS_HELD: TypedStatement = TypedStatement::new(
    "relay_start_is_held",
    "SELECT CASE \
         WHEN EXISTS ( \
             SELECT 1 FROM perennial.perennial_caller_commands s \
             WHERE s.command_id = $1 AND s.state = 1 AND s.kind IN (1, 5, 8) \
         ) THEN true \
         ELSE ( \
             SELECT count(*) >= $2 \
                    OR coalesce(bool_or(position(uuid_send($1) IN b.payload) > 0), false) \
             FROM ( \
                 SELECT q.payload FROM perennial.perennial_caller_commands q \
                 WHERE q.applied_at IS NULL AND q.kind = 6 \
                 ORDER BY q.queued_at ASC \
                 LIMIT $2 \
             ) AS b \
         ) \
     END AS start_is_queued",
    &[ParameterType::Uuid, ParameterType::Int8],
);

/// Where the command that starts the receiving run of a signal can be
/// queued.
#[derive(Clone, Copy)]
pub(super) enum StartQueues<'a> {
    /// The held commands of the Perennial database: the signal is one of them.
    HeldCommands,
    /// The held commands, and the outbox of the separate app database that
    /// the signal came from.
    HeldCommandsAndOutbox {
        app_pool: &'a CorePool,
        outbox: &'a AppOutbox,
    },
}

/// Whether a queued command can still make a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartOfRun {
    /// A queued command makes the run, or more start batches are queued than
    /// one look searches.
    Queued,
    /// No queued command makes the run. A start that was queued before this
    /// look has its answer by now, and its run exists when it was applied.
    NotQueued,
}

impl StartOfRun {
    /// Pure.
    const fn of(start_is_queued: bool) -> Self {
        match start_is_queued {
            true => Self::Queued,
            false => Self::NotQueued,
        }
    }
}

impl StartQueues<'_> {
    /// Looks for a queued command that makes `workflow_run_id`, first among the
    /// held commands (in `tx`), then in the outbox (on its own connection).
    /// Reads only, and takes no lock: a start that another relay applies now
    /// is queued until that relay commits.
    ///
    /// Errors: the failure of a read.
    pub(super) async fn start_of(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        workflow_run_id: Uuid,
        deadline: WorkDeadline,
    ) -> Result<StartOfRun, BrokerError> {
        let bound = START_IS_HELD
            .bind()
            .value(&workflow_run_id)
            .value(&START_BATCHES_SEARCHED)
            .finish();
        let row = one_row(query_in(tx, log, &bound, deadline).await?, &START_IS_HELD)?;
        let held = StartOfRun::of(column(&row, &START_IS_HELD, "start_is_queued")?);
        match (held, self) {
            (StartOfRun::Queued, _) => Ok(StartOfRun::Queued),
            (StartOfRun::NotQueued, Self::HeldCommands) => Ok(StartOfRun::NotQueued),
            (StartOfRun::NotQueued, Self::HeldCommandsAndOutbox { app_pool, outbox }) => {
                start_in_outbox(app_pool, outbox, log, workflow_run_id).await
            }
        }
    }
}

/// Looks for a row of `outbox` that makes `workflow_run_id`, as
/// [`START_IS_HELD`] looks for a held command.
///
/// Errors: the checkout on the app database or the read failed.
async fn start_in_outbox(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
    workflow_run_id: Uuid,
) -> Result<StartOfRun, BrokerError> {
    let statement = &outbox.statements().start_is_queued;
    let deadline = app_pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(app_pool, statement, deadline).await?;
    let bound = statement
        .bind()
        .value(&workflow_run_id)
        .value(&START_BATCHES_SEARCHED)
        .finish();
    let row = one_row(read_on(&mut conn, log, &bound, deadline).await?, statement)?;
    Ok(StartOfRun::of(column(&row, statement, "start_is_queued")?))
}
