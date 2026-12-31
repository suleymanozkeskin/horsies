//! The points of workflow wake-ups, schedule fires and relay passes.
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::wake_up_ended`] | `perennial.workflow.wake_ups{workflow, seat_end}`, `perennial.workflow.wake_ups.unwritten{cause}`, `perennial.workflow.wake_up.duration{workflow, execution}`, `perennial.workflow.steps.recorded` |
//! | [`WorkerTelemetry::wake_up_exit_settled`] | `perennial.workflow.wake_ups{workflow, seat_end}`, `perennial.workflow.wake_ups.unwritten{cause}` |
//! | [`WorkerTelemetry::recorded_steps_read`] | `perennial.workflow.steps.recorded` |
//! | [`WorkerTelemetry::schedule_fire_refused`] | `perennial.schedule.fires.refused{schedule, cause}` |
//! | [`WorkerTelemetry::schedule_fire_deferred`] | `perennial.schedule.fires.deferred{schedule, cause}` |
//! | [`WorkerTelemetry::relay_pass`] | `perennial.relay.commands{source, result}`, `perennial.held_calls.refused{call, code}` |

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::time::Instant;

use super::{ScheduleLabel, TelemetryOn, WorkerTelemetry};
use crate::worker::claim_pass::PreparedBegunWakeUp;
use crate::worker::executor::slots::{WakeUpEnd, WakeUpSettlement};
use crate::worker::relay::RelayPassReport;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::fire_deferral::FireDeferralCause;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::width::u64_of_usize;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_store::workflow_engine::unbegun_wake_up::StepsRecorded;
use perennial_core_telemetry::telemetry::labels::{RelayResult, RelaySource, WakeUpUnwrittenCause};

/// What the end of a wake-up counts as. Pure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WakeUpCount {
    /// The engine ended the wake-up with the seat end `seat_end` and recorded
    /// `steps` steps; the child reported the end.
    Ended { seat_end: SeatEndCode, steps: u64 },
    /// The wake-up ended with the seat end `seat_end`, and only its record has
    /// its steps: the server counted them, or the worker writes the end that
    /// the child owed. [`WorkerTelemetry::recorded_steps_read`] adds them.
    EndedWithStepsInRecord { seat_end: SeatEndCode },
    /// The child exited with the wake-up. The settlement of the exit writes
    /// its end, and [`WorkerTelemetry::wake_up_exit_settled`] counts that
    /// end under its settled seat end; only the time is observed here.
    LostWithChild,
    /// This worker holds no written end of the wake-up.
    Unwritten(WakeUpUnwrittenCause),
    /// The end named a seat end code outside the closed set of the
    /// database: a defect of the child, logged, and counted nowhere.
    UnknownSeatEnd { ended_how: i16 },
    /// The end recorded a negative number of steps: no wake-up records one,
    /// so the end is corrupt, logged and counted nowhere.
    NegativeStepCount { steps_recorded: i32 },
}

/// The schedule of a refused or a deferred fire, as far as the worker read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefusedSchedule {
    /// The schedule is in the code; its name is a declared name or counts
    /// under the fallback value of the `schedule` label.
    OwnedByCode { name: String },
    /// The schedule was created at run time. Its name is user data and never
    /// a label value: it counts under `(data_schedule)`.
    OwnedByData,
    /// The schedule has no definition any more (a remove ran after the
    /// refusal): its name is read, its owner is not.
    Removed { name: String },
    /// The name was not read: the fallback value of the label.
    NotRead,
}

/// What `end` counts as. Pure.
pub(crate) fn count_of(end: &WakeUpEnd) -> WakeUpCount {
    match end {
        WakeUpEnd::Ended(frame) => ended_count(frame.ended_how, frame.steps_recorded),
        WakeUpEnd::EndNotWritten(frame) => match SeatEndCode::from_db_code(frame.ended_how) {
            Some(seat_end) => WakeUpCount::EndedWithStepsInRecord { seat_end },
            None => WakeUpCount::UnknownSeatEnd {
                ended_how: frame.ended_how,
            },
        },
        WakeUpEnd::LostWithChild(_) => WakeUpCount::LostWithChild,
        WakeUpEnd::EndUnknown { .. } => WakeUpCount::Unwritten(WakeUpUnwrittenCause::EndUnknown),
        // No child ran it, as when none took it.
        WakeUpEnd::NotDispatched(_) | WakeUpEnd::CodeMissing => {
            WakeUpCount::Unwritten(WakeUpUnwrittenCause::NotDispatched)
        }
        WakeUpEnd::NotBegun => WakeUpCount::Unwritten(WakeUpUnwrittenCause::NotBegun),
    }
}

fn ended_count(ended_how: i16, steps_recorded: i32) -> WakeUpCount {
    let Some(seat_end) = SeatEndCode::from_db_code(ended_how) else {
        return WakeUpCount::UnknownSeatEnd { ended_how };
    };
    match StepsRecorded::at_end(seat_end, steps_recorded) {
        StepsRecorded::CountFromJournal => WakeUpCount::EndedWithStepsInRecord { seat_end },
        StepsRecorded::Known(reported) => match u64::try_from(reported) {
            Ok(steps) => WakeUpCount::Ended { seat_end, steps },
            Err(_negative) => WakeUpCount::NegativeStepCount { steps_recorded },
        },
    }
}

impl WorkerTelemetry {
    /// The end `end` of `wake_up` reached the worker, which dispatched the
    /// wake-up to a child at `dispatched_at`.
    pub(crate) fn wake_up_ended(
        &self,
        end: &WakeUpEnd,
        wake_up: &PreparedBegunWakeUp,
        dispatched_at: Instant,
    ) {
        match self {
            Self::Off => {}
            Self::On(on) => on.wake_up_ended(count_of(end), wake_up, dispatched_at),
        }
    }

    /// The settlement of a child exit wrote the end of `wake_up` with the
    /// seat end `seat_end`: `settlement` tells if the write is held.
    pub(crate) fn wake_up_exit_settled(
        &self,
        wake_up: &PreparedBegunWakeUp,
        seat_end: SeatEndCode,
        settlement: &WakeUpSettlement,
    ) {
        match self {
            Self::Off => {}
            Self::On(on) => on.wake_up_exit_settled(wake_up, seat_end, settlement),
        }
    }

    /// The worker read `steps` in the record of a wake-up of this worker whose
    /// frame held no count for the metric
    /// ([`WakeUpCount::EndedWithStepsInRecord`], [`WakeUpCount::LostWithChild`]).
    pub(crate) fn recorded_steps_read(&self, steps: u64) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _steps = on.metrics.steps_recorded.add((), steps);
            }
        }
    }

    /// The scheduler of this worker refused the fire time of `schedule`
    /// for `cause`.
    pub(crate) fn schedule_fire_refused(
        &self,
        schedule: &RefusedSchedule,
        cause: ScheduleRefusalCause,
    ) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let label = on.label_of_schedule(schedule);
                let _recorded = on.metrics.fires_refused.add((label, cause), 1);
            }
        }
    }

    /// A tick of the scheduler of this worker deferred the fire time of `schedule`
    /// for `cause`.
    pub(crate) fn schedule_fire_deferred(
        &self,
        schedule: &RefusedSchedule,
        cause: FireDeferralCause,
    ) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let label = on.label_of_schedule(schedule);
                let _recorded = on.metrics.fires_deferred.add((label, cause), 1);
            }
        }
    }

    /// A relay pass over `source` ended with `report`: one count of each
    /// result that handled a command.
    pub fn relay_pass(&self, source: RelaySource, report: &RelayPassReport) {
        match self {
            Self::Off => {}
            Self::On(on) => on.relay_pass(source, report),
        }
    }
}

impl TelemetryOn {
    /// The label value of `schedule`: the name of a data schedule is never one.
    fn label_of_schedule(&self, schedule: &RefusedSchedule) -> ScheduleLabel {
        let schedules = &self.registry.labels().schedules;
        match schedule {
            RefusedSchedule::OwnedByCode { name } | RefusedSchedule::Removed { name } => {
                schedules.value_of(name)
            }
            RefusedSchedule::OwnedByData => schedules.data_schedule(),
            RefusedSchedule::NotRead => schedules.fallback(),
        }
    }

    fn wake_up_ended(
        &self,
        count: WakeUpCount,
        wake_up: &PreparedBegunWakeUp,
        dispatched_at: Instant,
    ) {
        let workflow = self
            .registry
            .labels()
            .workflows
            .value_of(&wake_up.workflow_name);
        let execution = wake_up.execution_mode;
        let ran_for = || {
            let _timed = self
                .metrics
                .wake_up_duration
                .observe((workflow, execution), dispatched_at.elapsed());
        };
        match count {
            WakeUpCount::Ended { seat_end, steps } => {
                let _counted = self.metrics.wake_ups.add((workflow, seat_end), 1);
                let _steps = self.metrics.steps_recorded.add((), steps);
                ran_for();
            }
            WakeUpCount::EndedWithStepsInRecord { seat_end } => {
                let _counted = self.metrics.wake_ups.add((workflow, seat_end), 1);
                ran_for();
            }
            WakeUpCount::LostWithChild => ran_for(),
            WakeUpCount::Unwritten(cause) => {
                let _counted = self.metrics.wake_ups_unwritten.add((cause,), 1);
            }
            WakeUpCount::UnknownSeatEnd { ended_how } => tracing::error!(
                workflow_run_id = %wake_up.workflow_run_id,
                wake_up_generation = wake_up.claim_generation,
                ended_how,
                "a wake-up ended with the seat end code {ended_how}, which the database does not \
                 know; the end is not counted"
            ),
            WakeUpCount::NegativeStepCount { steps_recorded } => tracing::error!(
                workflow_run_id = %wake_up.workflow_run_id,
                wake_up_generation = wake_up.claim_generation,
                steps_recorded,
                "a wake-up ended with a negative number of recorded steps; the end is not counted"
            ),
        }
    }

    fn wake_up_exit_settled(
        &self,
        wake_up: &PreparedBegunWakeUp,
        seat_end: SeatEndCode,
        settlement: &WakeUpSettlement,
    ) {
        match settlement {
            WakeUpSettlement::Released(_)
            | WakeUpSettlement::KeptForFreshConfirmation { .. }
            | WakeUpSettlement::NotKept(_) => {
                let workflow = self
                    .registry
                    .labels()
                    .workflows
                    .value_of(&wake_up.workflow_name);
                let _counted = self.metrics.wake_ups.add((workflow, seat_end), 1);
            }
            WakeUpSettlement::NotWritten => {
                let _counted = self
                    .metrics
                    .wake_ups_unwritten
                    .add((WakeUpUnwrittenCause::WriteFailed,), 1);
            }
        }
    }

    pub fn relay_pass(&self, source: RelaySource, report: &RelayPassReport) {
        let results = [
            (RelayResult::Applied, report.applied),
            (RelayResult::Replayed, report.replayed),
            (
                RelayResult::AlreadyAppliedCleaned,
                report.already_applied_cleaned,
            ),
            (
                RelayResult::Deferred,
                report.transient_deferred
                    + report.waiting_for_start.len()
                    + report.waiting_for_range.len()
                    + report.waiting_for_newer_worker.len()
                    + report.ran_out_of_time.len(),
            ),
            (RelayResult::Failed, report.failed.len()),
        ];
        for (result, commands) in results {
            if commands > 0 {
                let _counted = self
                    .metrics
                    .relay_commands
                    .add((source, result), u64_of_usize(commands));
            }
        }
        for refused in &report.refused {
            let _counted = self
                .metrics
                .held_calls_refused
                .add((refused.verb, refused.refusal), 1);
        }
    }
}

#[cfg(test)]
mod ended_count_tests {
    use super::{ended_count, WakeUpCount};
    use perennial_core_model::catalog::SeatEndCode;

    /// An end that recorded a negative number of steps is corrupt: it is not
    /// counted as an end with zero steps.
    #[test]
    fn an_end_with_a_negative_step_count_is_not_an_end_with_zero_steps() {
        let code = SeatEndCode::Suspended.to_db_code();
        assert_eq!(
            ended_count(code, 4),
            WakeUpCount::Ended {
                seat_end: SeatEndCode::Suspended,
                steps: 4
            }
        );
        assert_eq!(
            ended_count(code, -1),
            WakeUpCount::NegativeStepCount { steps_recorded: -1 }
        );
    }
}
