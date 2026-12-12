//! The points of workflow wake-ups, schedule fires and relay passes.
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::wake_up_ended`] | `horsies.workflow.wake_ups{seat_end}`, `horsies.workflow.wake_ups.unwritten{cause}`, `horsies.workflow.wake_up.duration`, `horsies.workflow.steps.recorded` |
//! | [`WorkerTelemetry::schedule_fire_refused`] | `horsies.schedule.fires.refused{schedule, cause}` |
//! | [`WorkerTelemetry::relay_pass`] | `horsies.relay.commands{source, result}` |

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::time::Instant;

use super::{TelemetryOn, WorkerTelemetry};
use crate::broker::schedules::ScheduleRefusalCause;
use crate::catalog::SeatEndCode;
use crate::telemetry::labels::{RelayResult, RelaySource, WakeUpUnwrittenCause};
use crate::worker::executor::slots::WakeUpEnd;
use crate::worker::relay::RelayPassReport;

/// What the end of a wake-up counts as. Pure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WakeUpCount {
    /// The wake-up ended with the seat end `seat_end` and recorded `steps`
    /// steps; the child reported the end, or the worker writes the end that
    /// the child owed.
    Ended { seat_end: SeatEndCode, steps: u64 },
    /// The end of the wake-up is not written by this worker's report.
    Unwritten(WakeUpUnwrittenCause),
    /// The end named a seat end code outside the closed set of the
    /// database: a defect of the child, logged, and counted nowhere.
    UnknownSeatEnd { ended_how: i16 },
}

/// What `end` counts as. Pure.
pub(crate) fn count_of(end: &WakeUpEnd) -> WakeUpCount {
    match end {
        WakeUpEnd::Ended(frame) => ended_count(frame.ended_how, frame.steps_recorded),
        WakeUpEnd::EndNotWritten(frame) => ended_count(frame.ended_how, frame.steps_recorded),
        WakeUpEnd::LostWithChild(_) => WakeUpCount::Unwritten(WakeUpUnwrittenCause::LostWithChild),
        WakeUpEnd::EndUnknown { .. } => WakeUpCount::Unwritten(WakeUpUnwrittenCause::EndUnknown),
        WakeUpEnd::NotDispatched(_) => WakeUpCount::Unwritten(WakeUpUnwrittenCause::NotDispatched),
        WakeUpEnd::NotBegun => WakeUpCount::Unwritten(WakeUpUnwrittenCause::NotBegun),
    }
}

fn ended_count(ended_how: i16, steps_recorded: i32) -> WakeUpCount {
    match SeatEndCode::from_db_code(ended_how) {
        Some(seat_end) => WakeUpCount::Ended {
            seat_end,
            steps: u64::try_from(steps_recorded).unwrap_or(0),
        },
        None => WakeUpCount::UnknownSeatEnd { ended_how },
    }
}

impl WorkerTelemetry {
    /// The end `end` of a wake-up reached the worker, which dispatched the
    /// wake-up to a child at `dispatched_at`.
    pub(crate) fn wake_up_ended(&self, end: &WakeUpEnd, dispatched_at: Instant) {
        match self {
            Self::Off => {}
            Self::On(on) => on.wake_up_ended(count_of(end), dispatched_at),
        }
    }

    /// The scheduler of this worker refused the fire time of `schedule`
    /// for `cause`.
    pub(crate) fn schedule_fire_refused(&self, schedule: &str, cause: ScheduleRefusalCause) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.fires_refused.add(
                    (on.registry.labels().schedules.value_of(schedule), cause),
                    1,
                );
            }
        }
    }

    /// A relay pass over `source` ended with `report`: one count of each
    /// result that handled a command.
    pub(crate) fn relay_pass(&self, source: RelaySource, report: &RelayPassReport) {
        match self {
            Self::Off => {}
            Self::On(on) => on.relay_pass(source, report),
        }
    }
}

impl TelemetryOn {
    fn wake_up_ended(&self, count: WakeUpCount, dispatched_at: Instant) {
        match count {
            WakeUpCount::Ended { seat_end, steps } => {
                let _counted = self.metrics.wake_ups.add((seat_end,), 1);
                let _steps = self.metrics.steps_recorded.add((), steps);
                let _timed = self
                    .metrics
                    .wake_up_duration
                    .observe((), dispatched_at.elapsed());
            }
            WakeUpCount::Unwritten(cause) => {
                let _counted = self.metrics.wake_ups_unwritten.add((cause,), 1);
            }
            WakeUpCount::UnknownSeatEnd { ended_how } => tracing::error!(
                ended_how,
                "a wake-up ended with the seat end code {ended_how}, which the database does not \
                 know; the end is not counted"
            ),
        }
    }

    pub(super) fn relay_pass(&self, source: RelaySource, report: &RelayPassReport) {
        let results = [
            (RelayResult::Applied, report.applied),
            (RelayResult::Replayed, report.replayed),
            (RelayResult::Refused, report.refused),
            (
                RelayResult::AlreadyAppliedCleaned,
                report.already_applied_cleaned,
            ),
            (RelayResult::Deferred, report.transient_deferred),
            (RelayResult::Failed, report.failed.len()),
        ];
        for (result, commands) in results {
            if commands > 0 {
                let _counted = self.metrics.relay_commands.add(
                    (source, result),
                    u64::try_from(commands).unwrap_or(u64::MAX),
                );
            }
        }
    }
}
