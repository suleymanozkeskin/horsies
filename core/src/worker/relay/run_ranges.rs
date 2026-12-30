//! The id ranges of the runs that a relayed command makes.
//!
//! A command reaches the relay after its caller committed it, and by then the
//! id range of its run can be closed or missing. A stored refusal is the final
//! answer of a call, so the relay gets the range back and applies the command
//! ([`call_ranges`](perennial_core_store::history::partitions::call_ranges)):
//!
//! - A closed range opens again in the transaction that applies the command
//!   ([`apply_in_open_ranges`]). A command that ends with a refusal leaves the
//!   range closed, as it was.
//! - A missing range is made between two transactions of the command (the
//!   `pass` module): the creation of a partition commits on its own.
//! - A range that a purge marked, or that is detaching or dropped, takes no
//!   run again: the command is refused with that range.
//! - A run whose time is ahead of the clock of the database waits for its
//!   range: the command stays queued, and the pass goes on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::start_of_run::StartQueues;
use super::{apply_command_inside_locked_tx, InnerTxApplyResult, RelayError};
use perennial_core_db::db::{SqlScript, Transaction, WorkDeadline};
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::CallRefusedAtApply;
use perennial_core_store::history::enqueue::PreparedTaskSend;
use perennial_core_store::history::partitions::call_ranges::{open_closed_ranges_in, RunOfCall};
use perennial_core_store::workflow_engine::start::PreparedWorkflowStart;

static SAVEPOINT_RELAY_RANGES: SqlScript =
    SqlScript::new("relay_savepoint_ranges", "SAVEPOINT perennial_relay_ranges");
static RELEASE_SAVEPOINT_RELAY_RANGES: SqlScript = SqlScript::new(
    "relay_release_savepoint_ranges",
    "RELEASE SAVEPOINT perennial_relay_ranges",
);
static ROLLBACK_SAVEPOINT_RELAY_RANGES: SqlScript = SqlScript::new(
    "relay_rollback_savepoint_ranges",
    "ROLLBACK TO SAVEPOINT perennial_relay_ranges",
);

/// The run that the send `item` makes. Pure.
pub(super) fn run_of_send(item: &PreparedTaskSend) -> RunOfCall {
    RunOfCall {
        retention_class_id: item.retention_class_id,
        run_id: item.task_run_id,
    }
}

/// The run that the start `item` makes. Pure.
pub(super) fn run_of_start(item: &PreparedWorkflowStart) -> RunOfCall {
    RunOfCall {
        retention_class_id: item.retention_class_id,
        run_id: item.workflow_run_id,
    }
}

/// Why the id range of a run of a command does not take the run.
pub(super) enum RangeNotOpen {
    /// No range holds the id of the run of the item `item_index`.
    Missing { item_index: usize },
    /// The range that holds the id takes no new run. The refusal is the answer
    /// of the command when the range does not open again.
    Closed(CallRefusedAtApply),
}

impl RangeNotOpen {
    /// The answer that the send path and the start path give for the item
    /// `item_index`: `range_id` is the range that is not open, `None` when no
    /// range holds the id. Pure.
    pub(super) fn of(item_index: usize, retention_class_id: i16, range_id: Option<i32>) -> Self {
        match range_id {
            Some(range_id) => Self::Closed(CallRefusedAtApply::IdRangeClosed {
                item_index: u32::try_from(item_index).unwrap_or(u32::MAX),
                retention_class_id,
                range_id,
            }),
            None => Self::Missing { item_index },
        }
    }

    /// The result of the apply of a command that makes `runs`. Pure.
    ///
    /// Panics (a defect of the apply): the refused item is not an item of the
    /// command.
    pub(super) fn into_result(self, runs: Vec<RunOfCall>) -> InnerTxApplyResult {
        match self {
            Self::Missing { item_index } => {
                let Some(first_missing) = runs.get(item_index).copied() else {
                    panic!(
                        "the apply found no id range for item {item_index} of a command that \
                         makes {} runs",
                        runs.len()
                    )
                };
                InnerTxApplyResult::NoRange(RunsWithoutRange {
                    first_missing,
                    runs,
                })
            }
            Self::Closed(refusal) => InnerTxApplyResult::RangeClosed { runs, refusal },
        }
    }
}

/// The runs of a command with a run whose id no range holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RunsWithoutRange {
    /// The first run whose id no range holds.
    pub(super) first_missing: RunOfCall,
    /// Every run that the command makes.
    pub(super) runs: Vec<RunOfCall>,
}

/// A caller command whose row the transaction of the relay holds, with what
/// its apply uses.
pub(super) struct CommandToApply<'a> {
    pub(super) log: StatementLog,
    pub(super) codec: Option<&'a dyn ValueCodec>,
    pub(super) start_queues: StartQueues<'a>,
    pub(super) command_id: Uuid,
    pub(super) kind: i16,
    pub(super) payload: Option<&'a [u8]>,
    pub(super) deadline: WorkDeadline,
}

impl CommandToApply<'_> {
    async fn apply(&self, tx: &mut Transaction<'_>) -> Result<InnerTxApplyResult, RelayError> {
        // On the heap: the futures of the send and start paths are large.
        Box::pin(apply_command_inside_locked_tx(
            tx,
            self.log,
            self.codec,
            self.start_queues,
            self.command_id,
            self.kind,
            self.payload,
            self.deadline,
        ))
        .await
    }

    async fn run_script(
        &self,
        tx: &mut Transaction<'_>,
        script: &SqlScript,
    ) -> Result<(), RelayError> {
        self.log.log_script(script);
        tx.run_script(script, self.deadline)
            .await
            .map_err(BrokerError::from)?;
        Ok(())
    }

    /// Takes back what `tx` did since the ranges were opened: they are closed
    /// again, and their id range locks are released.
    async fn close_ranges_again(&self, tx: &mut Transaction<'_>) -> Result<(), RelayError> {
        self.log.log_script(&ROLLBACK_SAVEPOINT_RELAY_RANGES);
        tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_RANGES, self.deadline)
            .await
            .map_err(BrokerError::from)?;
        self.run_script(tx, &RELEASE_SAVEPOINT_RELAY_RANGES).await
    }
}

/// Applies `command` in `tx`. When a range of its runs is closed, opens the
/// closed ranges again and applies the command once more.
///
/// The second apply also runs when this call opened no range: another relay can
/// have opened it in between. The ranges stay open only with an applied command:
/// after a refusal of the second apply they are closed as they were. A command
/// that stays queued ends the transaction without a commit.
///
/// Errors: a failure of an apply, or of the statements of the ranges
/// ([`RelayError::IdRange`]); the caller ends `tx` without a commit.
pub(super) async fn apply_in_open_ranges(
    tx: &mut Transaction<'_>,
    command: &CommandToApply<'_>,
) -> Result<InnerTxApplyResult, RelayError> {
    let runs = match command.apply(tx).await? {
        InnerTxApplyResult::RangeClosed { runs, refusal: _ } => runs,
        ended @ (InnerTxApplyResult::Applied { .. }
        | InnerTxApplyResult::Refused(_)
        | InnerTxApplyResult::Transient
        | InnerTxApplyResult::WaitsForStart { .. }
        | InnerTxApplyResult::OfNewerVersion { .. }
        | InnerTxApplyResult::NoRange(_)) => return Ok(ended),
    };
    command.run_script(tx, &SAVEPOINT_RELAY_RANGES).await?;
    let opened = open_closed_ranges_in(tx, command.log, &runs, command.deadline)
        .await
        .map_err(RelayError::IdRange)?;
    let ended = command.apply(tx).await?;
    match &ended {
        InnerTxApplyResult::Applied { .. } => {
            command
                .run_script(tx, &RELEASE_SAVEPOINT_RELAY_RANGES)
                .await?;
            log_opened_ranges(command.command_id, &opened);
        }
        InnerTxApplyResult::Refused(_) | InnerTxApplyResult::RangeClosed { .. } => {
            command.close_ranges_again(tx).await?;
        }
        InnerTxApplyResult::Transient
        | InnerTxApplyResult::WaitsForStart { .. }
        | InnerTxApplyResult::OfNewerVersion { .. }
        | InnerTxApplyResult::NoRange(_) => {}
    }
    Ok(ended)
}

fn log_opened_ranges(command_id: Uuid, opened: &[i32]) {
    if opened.is_empty() {
        return;
    }
    tracing::info!(
        %command_id,
        ranges = ?opened,
        "the apply of caller command {command_id} opens the closed id ranges {opened:?} again: \
         they closed while the command was queued"
    );
}
