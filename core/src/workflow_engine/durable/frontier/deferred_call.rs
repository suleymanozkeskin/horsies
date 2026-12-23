//! The end of a wake-up whose body made a deferred call
//! (`DurableBodyError::CallDeferred`). Nothing of the call is recorded: the
//! next wake-up replays to the call and makes it again.
//!
//! - The key of a signal-or-start named another run at each try: the call can
//!   succeed now, so the wake-up yields and the run is due at once.
//! - A partition does not exist yet (the id range of a new run, the end leaf
//!   of a task run): a later pass of the partition maintenance creates it. The
//!   wake-up suspends, and the run is due after [`CALL_AGAIN_DELAY`]. A new
//!   inbox item makes it due at once, and the run keeps its deadline and the
//!   end of its end window (`horsies_release_wake_up`).
//! - The value codec of the worker failed: its key service can answer later,
//!   or a worker of the new deployment has the codec. The run is due after the
//!   same delay, no crash is counted, and a warning names the setting.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::turn_outcome_of_release;
use crate::broker::core_rows::{checkout_batch, column, one_row, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::CorePool;
use crate::worker::claim_pass::UNHOSTED_OR_CODEC_RELEASE_DELAY;
use crate::workflow_engine::durable::{DeferredCallCause, DurableTurnOutcome};
use crate::workflow_engine::engine_clock::READ_ENGINE_CLOCK;
use crate::workflow_engine::wake_up::{
    suspend_wake_up, yield_wake_up, BegunWakeUp, SuspendWakeUpRequest, YieldWakeUpRequest,
};

/// How long a run waits before it makes a call again that a missing partition
/// or a failed codec deferred: the delay of every release whose cause can still hold at the next
/// claim.
const CALL_AGAIN_DELAY: Duration = UNHOSTED_OR_CODEC_RELEASE_DELAY;

/// Ends the wake-up `begun`, whose body made a call that `cause` defers, with
/// `steps_recorded` steps before that call. The release of the wake-up
/// commits.
///
/// Errors: a failed statement (the release may have committed when its reply
/// was lost), and those of [`turn_outcome_of_release`].
pub(super) async fn end_wake_up_of_deferred_call(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    cause: DeferredCallCause,
    steps_recorded: i32,
) -> Result<DurableTurnOutcome, BrokerError> {
    match cause {
        DeferredCallCause::KeyMovedDuringCall { .. } => {
            yield_at_once(pool, log, begun, steps_recorded).await
        }
        DeferredCallCause::IdRangeNotOpen { .. }
        | DeferredCallCause::TaskRunEndLeafMissing { .. } => {
            suspend_to_call_again(pool, log, begun, steps_recorded).await
        }
        DeferredCallCause::ValueCodecRefused => {
            tracing::warn!(
                workflow_run_id = %begun.workflow_run_id,
                wake_up_generation = begun.claim_generation,
                delay_seconds = CALL_AGAIN_DELAY.as_secs(),
                "the value codec of this worker failed on a value of a durable run; the worker \
                 releases the run, which is due again after {} s; check the value_codec setting \
                 of the app of this worker",
                CALL_AGAIN_DELAY.as_secs()
            );
            suspend_to_call_again(pool, log, begun, steps_recorded).await
        }
    }
}

/// Yields the wake-up `begun`: the run is due at once. The release commits.
///
/// Errors: as [`end_wake_up_of_deferred_call`].
pub(super) async fn yield_at_once(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    steps_recorded: i32,
) -> Result<DurableTurnOutcome, BrokerError> {
    let request = YieldWakeUpRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        steps_recorded,
        next_route_id: None,
    };
    let released = yield_wake_up(pool, log, &request).await?;
    turn_outcome_of_release(
        begun,
        released,
        DurableTurnOutcome::Yield { steps_recorded },
    )
}

/// Suspends the wake-up: the run is due [`CALL_AGAIN_DELAY`] after the
/// database time.
async fn suspend_to_call_again(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    steps_recorded: i32,
) -> Result<DurableTurnOutcome, BrokerError> {
    let next_due_at = Some(read_database_time(pool, log).await? + CALL_AGAIN_DELAY);
    let request = SuspendWakeUpRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        steps_recorded,
        next_due_at,
        next_route_id: None,
    };
    let released = suspend_wake_up(pool, log, &request).await?;
    let suspended = DurableTurnOutcome::Suspend {
        steps_recorded,
        next_due_at,
    };
    turn_outcome_of_release(begun, released, suspended)
}

/// Reads the database time that the due time of a wake-up is compared with.
async fn read_database_time(
    pool: &CorePool,
    log: StatementLog,
) -> Result<DateTime<Utc>, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &READ_ENGINE_CLOCK, deadline).await?;
    let statement = READ_ENGINE_CLOCK.bind().finish();
    let rows = query_on(&mut conn, log, &statement, deadline).await?;
    // A select with no `FROM`: one row always.
    let row = one_row(rows, &READ_ENGINE_CLOCK)?;
    Ok(column(&row, &READ_ENGINE_CLOCK, "db_now")?)
}
