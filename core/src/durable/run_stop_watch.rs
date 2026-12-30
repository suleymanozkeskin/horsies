//! The watch for the stop of a workflow run while the body of an inline step or
//! of a database step runs in its wake-up.
//!
//! A run asks its running steps to stop when it accepted a cancel or a fail that
//! includes the running tasks, or when its deadline or its end window passed. The next wake-up
//! writes the ending. The body of such a step holds the wake-up before it, so
//! the wake-up reads the request itself:
//!
//! - when work came for the run ([`WakeUpWorkBell`]): the command arms the
//!   entry of the wake-up, and the worker tells the seat;
//! - at the deadline of the run, or at the end of its end window when that is
//!   sooner;
//! - at least once in [`LONGEST_TIME_BETWEEN_LOOKS`], because a notice can be
//!   lost.
//!
//! The watch reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::host::running_body::wake_up_host::WakeUpWorkBell;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::defaults::DEFAULT_BEAT_INTERVAL_MICROS;
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, first_row, read_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;

/// The longest time between two looks. A stop request to a queued attempt
/// whose notice was lost reaches its body within one beat of the worker, and
/// this is the default time between two beats.
const LONGEST_TIME_BETWEEN_LOOKS: Duration = Duration::from_micros(DEFAULT_BEAT_INTERVAL_MICROS);

/// The time from the begin of a body to the first look that no work asked for,
/// and from a failed look to the next one. Engine tuning: a shorter time reads
/// the run in more short steps, a longer one tells a body later of a last
/// moment that passes in this time. The stop reaches the body in both cases.
const FIRST_LOOK_AFTER: Duration = Duration::from_secs(1);

/// Whether the run `$1` of the class `$2` asks its running steps to stop, and
/// the time to its last moment: its deadline, or the end of its end window when
/// that is sooner (`least` skips a NULL). The ending of each includes the running
/// tasks.
static READ_RUN_STOP: TypedStatement = TypedStatement::new(
    "durable_inline_read_run_stop",
    "SELECT (EXISTS ( \
                 SELECT 1 FROM perennial.perennial_workflow_run_inbox i \
                 WHERE i.workflow_run_id = r.id AND i.kind = 4 AND i.command IN (3, 5) \
                   AND i.ending_task_policy = 2) \
             OR coalesce(least(r.deadline, r.end_window_ends_at) \
                             <= perennial.perennial_now(), false)) AS asks_to_stop, \
            (EXTRACT(EPOCH FROM least(r.deadline, r.end_window_ends_at) \
                 - perennial.perennial_now()) * 1000000)::int8 AS time_left_in_micros \
     FROM perennial.perennial_workflow_runs r \
     WHERE r.id = $1 AND r.retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

/// What one look at the run found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunStopLook {
    /// The run asks its running steps to stop.
    AsksToStop,
    /// The run goes on. Its next look comes after `next_look_in` at the latest.
    GoesOn { next_look_in: Duration },
}

impl RunStopLook {
    /// The look at a run that asks for no stop, and that has
    /// `time_left_in_micros` up to its last moment (`None`: it has none). Pure.
    fn goes_on(time_left_in_micros: Option<i64>) -> Self {
        let to_the_last_moment = time_left_in_micros.map(|micros| {
            // A last moment that passes in this moment is read again at once.
            Duration::from_micros(u64::try_from(micros).unwrap_or(0).max(1))
        });
        Self::GoesOn {
            next_look_in: to_the_last_moment.map_or(LONGEST_TIME_BETWEEN_LOOKS, |left| {
                left.min(LONGEST_TIME_BETWEEN_LOOKS)
            }),
        }
    }
}

/// The watch of one run for the time of the body of one step.
#[derive(Clone, Copy)]
pub(crate) struct RunStopWatch<'a> {
    pub(crate) pool: &'a CorePool,
    pub(crate) log: StatementLog,
    pub(crate) run: WorkflowRunLocation,
    /// The claim generation of the wake-up that runs the body.
    pub(crate) wake_up_generation: i64,
    /// Rings when work came for the run.
    pub(crate) work_came: &'a WakeUpWorkBell,
}

impl RunStopWatch<'_> {
    /// Returns when the run asks its running steps to stop; else it does not
    /// return. It reads the run, and writes only the log. A look that fails is
    /// repeated: the end of the step meets the same database, and gives its
    /// failure.
    pub(crate) async fn asks_to_stop(self) {
        let mut next_look_in = FIRST_LOOK_AFTER;
        loop {
            tokio::select! {
                () = self.work_came.rung() => {}
                () = tokio::time::sleep(next_look_in) => {}
            }
            next_look_in = match self.look().await {
                Ok(RunStopLook::AsksToStop) => return,
                Ok(RunStopLook::GoesOn { next_look_in }) => next_look_in,
                Err(failed) => {
                    tracing::warn!(
                        workflow_run_id = %self.run.workflow_run_id,
                        wake_up_generation = self.wake_up_generation,
                        "a step could not read whether its run stops, and reads it again: \
                         {failed}"
                    );
                    FIRST_LOOK_AFTER
                }
            };
        }
    }

    /// One look at the run. A run whose row is gone asks for nothing: the end
    /// of the step finds the lost claim.
    async fn look(self) -> Result<RunStopLook, BrokerError> {
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(self.pool, &READ_RUN_STOP, deadline).await?;
        let statement = READ_RUN_STOP
            .bind()
            .value(&self.run.workflow_run_id)
            .value(&self.run.retention_class_id)
            .finish();
        let rows = read_on(&mut conn, self.log, &statement, deadline).await?;
        let Some(row) = first_row(rows) else {
            return Ok(RunStopLook::goes_on(None));
        };
        let asks: bool = column(&row, &READ_RUN_STOP, "asks_to_stop")?;
        if asks {
            return Ok(RunStopLook::AsksToStop);
        }
        let time_left_in_micros = column(&row, &READ_RUN_STOP, "time_left_in_micros")?;
        Ok(RunStopLook::goes_on(time_left_in_micros))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The next look comes at the last moment of the run, or after the longest
    /// time between two looks when that is sooner.
    #[test]
    fn the_next_look_comes_at_the_last_moment_or_after_the_longest_time() {
        let longest = RunStopLook::GoesOn {
            next_look_in: LONGEST_TIME_BETWEEN_LOOKS,
        };
        let far = i64::try_from(DEFAULT_BEAT_INTERVAL_MICROS).expect("an interval") + 1;
        assert_eq!(RunStopLook::goes_on(None), longest);
        assert_eq!(RunStopLook::goes_on(Some(far)), longest);
        for (left, next) in [(5_000, 5_000), (0, 1), (-7, 1)] {
            assert_eq!(
                RunStopLook::goes_on(Some(left)),
                RunStopLook::GoesOn {
                    next_look_in: Duration::from_micros(next),
                }
            );
        }
    }
}
