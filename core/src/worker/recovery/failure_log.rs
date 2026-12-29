//! The log cadence of the failed steps of a reaper pass.
//!
//! One line at the first failure of a step, one line at every
//! [`RECOVERY_FAILURE_LOG_EVERY`]th failure in a row, and one line with the
//! count when the step succeeds again. A step that fails on every pass does
//! not log on every pass.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use crate::worker::recovery::step::{RecoveryStep, RecoveryStepFailure};

/// A failed step logs again at every this many failures in a row.
pub const RECOVERY_FAILURE_LOG_EVERY: u32 = 10;

/// One line that the cadence asks the worker to log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureLogLine {
    /// The step failed. `in_a_row` counts this failure.
    Failed {
        step: RecoveryStep,
        in_a_row: u32,
        cause: String,
    },
    /// The step succeeded after `failures_in_a_row` failures.
    Recovered {
        step: RecoveryStep,
        failures_in_a_row: u32,
    },
}

/// The failures in a row of each step, over the passes of one worker.
#[derive(Debug, Clone, Default)]
pub struct FailureStreaks {
    in_a_row: BTreeMap<RecoveryStep, u32>,
}

impl FailureStreaks {
    /// Records one pass: the steps in `failures` failed, the steps in
    /// `succeeded` ran and succeeded. A step in neither (off, not due, or not
    /// reached) keeps its count. Returns the lines to log. Pure.
    pub fn record_pass(
        &mut self,
        failures: &[RecoveryStepFailure],
        succeeded: &[RecoveryStep],
    ) -> Vec<FailureLogLine> {
        let mut lines = Vec::new();
        for failure in failures {
            let count = self.in_a_row.entry(failure.step).or_insert(0);
            *count = count.saturating_add(1);
            if *count == 1 || count.is_multiple_of(RECOVERY_FAILURE_LOG_EVERY) {
                lines.push(FailureLogLine::Failed {
                    step: failure.step,
                    in_a_row: *count,
                    cause: failure.cause.clone(),
                });
            }
        }
        for &step in succeeded {
            if let Some(failures_in_a_row) = self.in_a_row.remove(&step) {
                lines.push(FailureLogLine::Recovered {
                    step,
                    failures_in_a_row,
                });
            }
        }
        lines
    }
}

/// Writes `lines` to the log of the worker.
pub fn log_failure_lines(lines: &[FailureLogLine]) {
    for line in lines {
        match line {
            FailureLogLine::Failed {
                step,
                in_a_row,
                cause,
            } => tracing::warn!(
                step = step.name(),
                in_a_row,
                "recovery step {} failed ({in_a_row} in a row); the pass went on: {cause}",
                step.name()
            ),
            FailureLogLine::Recovered {
                step,
                failures_in_a_row,
            } => tracing::info!(
                step = step.name(),
                failures_in_a_row,
                "recovery step {} succeeded again after {failures_in_a_row} failures in a row",
                step.name()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(step: RecoveryStep) -> Vec<RecoveryStepFailure> {
        vec![RecoveryStepFailure {
            step,
            cause: "boom".to_owned(),
        }]
    }

    fn failed_lines_at(streaks: &mut FailureStreaks, passes: u32) -> Vec<u32> {
        let mut at = Vec::new();
        for _ in 0..passes {
            for line in streaks.record_pass(&failed(RecoveryStep::Relay), &[]) {
                if let FailureLogLine::Failed { in_a_row, .. } = line {
                    at.push(in_a_row);
                }
            }
        }
        at
    }

    #[test]
    fn a_step_that_fails_logs_at_the_first_failure_and_at_every_tenth() {
        let mut streaks = FailureStreaks::default();
        assert_eq!(failed_lines_at(&mut streaks, 21), vec![1, 10, 20]);
    }

    #[test]
    fn a_step_that_succeeds_again_logs_one_recovery_line_with_the_count() {
        let mut streaks = FailureStreaks::default();
        let _quiet = failed_lines_at(&mut streaks, 3);
        let lines = streaks.record_pass(&[], &[RecoveryStep::Relay]);
        assert_eq!(
            lines,
            vec![FailureLogLine::Recovered {
                step: RecoveryStep::Relay,
                failures_in_a_row: 3
            }]
        );
        assert!(streaks.record_pass(&[], &[RecoveryStep::Relay]).is_empty());
        assert_eq!(failed_lines_at(&mut streaks, 1), vec![1]);
    }

    #[test]
    fn a_step_that_did_not_run_keeps_its_count_and_each_step_counts_alone() {
        let mut streaks = FailureStreaks::default();
        let _quiet = failed_lines_at(&mut streaks, 9);
        let other = streaks.record_pass(&failed(RecoveryStep::Purge), &[]);
        assert_eq!(other.len(), 1);
        assert!(streaks.record_pass(&[], &[]).is_empty());
        assert_eq!(failed_lines_at(&mut streaks, 1), vec![10]);
    }

    #[test]
    fn a_step_that_succeeds_with_no_prior_failure_logs_nothing() {
        let mut streaks = FailureStreaks::default();
        assert!(streaks
            .record_pass(&[], &[RecoveryStep::DeclareDead, RecoveryStep::Relay])
            .is_empty());
    }
}
