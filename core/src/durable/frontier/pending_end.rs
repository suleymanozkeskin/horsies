//! The end of a step that a turn read and did not write ([`PendingStepEnd`]).
//!
//! A wake-up that lingered at one queued step runs the engine again when the step
//! ended. When that end is all that phase 1 finds, its transaction rolls back, and
//! the body runs on what it read. The end is committed by its task already, with its
//! outcome, so what the body sees is final. The inbox still holds the item, so a
//! crash before the write leaves the run as it was.
//!
//! The pending end is written before anything else of the run:
//! - the start of a queued step writes it in its own transaction;
//! - every other write of the turn first gives it a transaction of its own.
//!
//! The write names the inbox item and removes it first. When a commit of it had an
//! unknown result and did commit, the item is gone, and the next write changes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::phase1::{write_counters_in, UnwrittenEnd};
use super::{load_durable_run_fence_in, LeafNames, DELETE_INBOX_ITEMS, LOCK_WORKFLOW_RUN_EXCL};
use crate::durable::step_ends::write_step_ends_in;
use perennial_core_db::db::{CorePool, IsolationLevel, Transaction, WorkDeadline};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_store::broker::core_rows::{
    checkout_batch, execute_in, query_in, roll_back, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::leaf_answer::{
    end_of_failed_unit_on, FailedUnit, LeafAnswer,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The end of the awaited step that the body saw, with what its write needs.
#[derive(Debug)]
pub(in crate::durable) struct PendingStepEnd {
    pub(super) log: StatementLog,
    pub(super) leaves: LeafNames,
    pub(super) begun: BegunWakeUp,
    pub(super) unwritten: UnwrittenEnd,
}

impl PendingStepEnd {
    /// Writes the end in `tx`, as the first writes of it. Locks the row of the run and
    /// its lock first. Writes nothing when the wake-up lost the run or the run has no row
    /// (the caller's own check of its claim gives that answer), and nothing when an
    /// earlier commit of the end went through.
    ///
    /// [`LeafAnswer::LeafGone`]: the leaf of the run is gone, so there is no run to write
    /// to. The owner of `tx` sends nothing more on it and rolls it back.
    ///
    /// Errors: a statement failed. The leaf of the steps or of their events can be gone
    /// then, and so can a table that is no leaf of the run. After the owner of `tx` rolled
    /// it back, one read tells which of the two it was: [`Self::write`] does it itself, and
    /// for a transaction of a call the entry of the engine does it.
    ///
    /// # Panics
    ///
    /// When another rank is next in the run: only the wake-up that holds the run counts
    /// the ends of its steps.
    pub(in crate::durable) async fn write_in(
        &self,
        tx: &mut Transaction<'_>,
        deadline: WorkDeadline,
    ) -> Result<LeafAnswer<()>, BrokerError> {
        let (run_id, class) = (self.begun.workflow_run_id, self.begun.retention_class_id);
        let (log, leaf) = (self.log, &self.leaves.run_leaf);
        let load = load_durable_run_fence_in(tx, log, leaf, run_id, class, deadline);
        let run = match load.await? {
            LeafAnswer::Answered(Some(run)) => run,
            LeafAnswer::Answered(None) => return Ok(LeafAnswer::Answered(())),
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        };
        let lock = LOCK_WORKFLOW_RUN_EXCL
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&run_id)
            .finish();
        let _locked = query_in(tx, log, &lock, deadline).await?;
        if !run.is_claimed_by(&self.begun) {
            return Ok(LeafAnswer::Answered(()));
        }
        let items = vec![self.unwritten.inbox_seq];
        let delete = DELETE_INBOX_ITEMS
            .bind()
            .value(&run_id)
            .value(&items)
            .finish();
        if execute_in(tx, log, &delete, deadline).await? == 0 {
            return Ok(LeafAnswer::Answered(()));
        }
        let UnwrittenEnd {
            end,
            ended_at,
            open_steps,
            failed_steps,
            ..
        } = self.unwritten;
        assert_eq!(
            run.next_ended_rank, end.ended_rank,
            "workflow run {run_id}: the rank of the pending end of step {}",
            end.step_seq
        );
        let (steps_leaf, scope) = (
            &self.leaves.steps_leaf,
            self.leaves.step_event_scope(&self.begun),
        );
        write_step_ends_in(tx, log, steps_leaf, scope, &[end], ended_at, deadline).await?;
        let counters = [open_steps, failed_steps, end.ended_rank + 1];
        write_counters_in(tx, log, &self.leaves, &self.begun, counters, deadline).await?;
        Ok(LeafAnswer::Answered(()))
    }

    /// Writes the end in a transaction of its own. [`LeafAnswer::LeafGone`]: a leaf of the
    /// run is gone. The transaction is rolled back, and nothing is written: the caller
    /// answers that the run is absent, and writes nothing after it. The read is here, and
    /// not only at the entry of the engine, because a call of the body gives the answer
    /// before the turn ends.
    ///
    /// Errors: a statement failed. Nothing is written, or the result of the commit is
    /// unknown; the write can run again in both cases.
    pub(in crate::durable) async fn write(
        self: Arc<Self>,
        pool: &CorePool,
    ) -> Result<LeafAnswer<()>, BrokerError> {
        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        match self.write_in(&mut tx, deadline).await {
            Ok(LeafAnswer::Answered(())) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                Ok(LeafAnswer::Answered(()))
            }
            Ok(LeafAnswer::LeafGone) => {
                let _rolled_back: Result<(), BrokerError> = roll_back(tx, deadline).await;
                Ok(LeafAnswer::LeafGone)
            }
            Err(error) => {
                let _rolled_back = roll_back(tx, deadline).await;
                // Boxed: this read runs only after a failure, so its state is no part of
                // the future of each write.
                let read = end_of_failed_unit_on(&mut conn, self.log, error, &self.begun, deadline);
                match Box::pin(read).await {
                    FailedUnit::RunAbsent => Ok(LeafAnswer::LeafGone),
                    FailedUnit::Failed(error) => Err(error),
                }
            }
        }
    }
}
