//! The reads of phase 1 that go to the server together ([`crate::db::read_ahead`]).
//!
//! Phase 1 begins with reads that need no answer of one another. They go in two groups, each
//! in one round trip: the reads up to the lock of the run ([`read_up_to_the_lock_in`]), and
//! the lock with the reads behind it ([`ReadsBehindTheLock`]). The functions of phase 1 send
//! the same statements as before, in the same order, and take the answers from the groups.
//!
//! The lock is a statement of its own in the second group. So each read behind it has a
//! snapshot that began after the lock came, and it sees what committed before that. No read
//! may move into the statement of the lock: that one has its snapshot from before its wait.
//!
//! When phase 1 writes, the answers that are left are dropped, and the later reads go to the
//! server. So the open waits of a wake-up with inbox items are read again after its writes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::broker::core_rows::read_ahead_in;
use crate::db::read_ahead::AheadRead;
use crate::workflow_engine::durable::waits::open_wait_read;
use crate::workflow_engine::engine_clock::clock_and_stored_value_limit_read;
use crate::workflow_engine::hooks::run_end::hook_owner_reads;
use crate::workflow_engine::signals::target_run::run_lock_keys_read;

/// The most change items of an inbox that one transaction reads, as the claim read counts
/// them. Pure.
pub(super) fn targets_of_one_transaction() -> i64 {
    i64::try_from(FRONTIER_TARGETS_MAXIMUM).unwrap_or(i64::MAX)
}

/// Sends the first reads of the wake-up `begun` in one round trip: its claim, the row of its
/// run with the row lock, its open wait, and the lock key of the run. The claim is read
/// before any lock.
pub(super) async fn read_up_to_the_lock_in(
    tx: &mut Transaction<'_>,
    begun: &BegunWakeUp,
    leaves: &LeafNames,
    deadline: WorkDeadline,
) {
    let targets = targets_of_one_transaction();
    let run = WorkflowRunLocation {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
    };
    let own_run = [begun.workflow_run_id];
    let own_run = own_run.as_slice();
    let claim = READ_WAKE_UP_CLAIMED_AT
        .bind()
        .value(&begun.workflow_run_id)
        .value(&begun.worker_id)
        .value(&begun.claim_generation)
        .value(&targets)
        .finish();
    let reads = vec![
        AheadRead::of(&claim),
        AheadRead::of_leaf(
            LOAD_DURABLE_RUN_ROW,
            durable_run_row_sql(&leaves.run_leaf, true),
            &RUN_ROW_PARAMETERS,
            vec![&run.workflow_run_id, &run.retention_class_id],
        ),
        open_wait_read(leaves, &run),
        run_lock_keys_read(&own_run),
    ];
    read_ahead_in(tx, reads, deadline).await;
}

/// The values of the reads of phase 1 behind the lock of its run.
pub(super) struct ReadsBehindTheLock<'a> {
    run: WorkflowRunLocation,
    leaves: &'a LeafNames,
    run_leaf: &'a str,
    workflow_version_id: i32,
    /// The last step that an earlier turn of the wake-up read.
    after_seq: i32,
}

impl<'a> ReadsBehindTheLock<'a> {
    /// The reads of the run at `run`, whose row names the version `workflow_version_id`, for
    /// the steps behind `after_seq`. Pure.
    pub(super) fn of(
        run: WorkflowRunLocation,
        leaves: &'a LeafNames,
        workflow_version_id: i32,
        after_seq: i32,
    ) -> Self {
        Self {
            run,
            leaves,
            run_leaf: &leaves.run_leaf,
            workflow_version_id,
            after_seq,
        }
    }

    /// The reads, in the order in which phase 1 calls them. Pure.
    pub(super) fn reads(&self) -> Vec<AheadRead<'_>> {
        let run_id = &self.run.workflow_run_id;
        let mut reads = vec![
            open_wait_read(self.leaves, &self.run),
            clock_and_stored_value_limit_read(),
            AheadRead::of(
                &LOAD_VERSION_META
                    .bind()
                    .value(&self.workflow_version_id)
                    .finish(),
            ),
            AheadRead::of_leaf(
                LOAD_ACTIVE_SEGMENT_STEPS,
                active_segment_steps_sql(&self.leaves.steps_leaf),
                &SEGMENT_STEPS_PARAMETERS,
                vec![run_id, &self.run.retention_class_id, &self.after_seq],
            ),
        ];
        reads.extend(hook_owner_reads(
            &self.run,
            &self.run_leaf,
            &self.workflow_version_id,
        ));
        reads.push(AheadRead::of(
            &LOAD_INBOX_ITEMS.bind().value(run_id).finish(),
        ));
        reads.push(open_wait_read(self.leaves, &self.run));
        reads.push(AheadRead::of(
            &LOAD_OPEN_WAITS.bind().value(run_id).finish(),
        ));
        reads
    }
}
