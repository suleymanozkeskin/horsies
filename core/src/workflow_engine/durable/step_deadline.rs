//! The deadline of a queued task step (`ctx.run_step(..., deadline=)`): the
//! latest time at which an attempt of the step's task run may begin, as the
//! send of a task takes it (`Deadline.first_attempt` / `every_attempt`, a
//! duration after the due time or an instant). The frontier resolves it at
//! the step's due time and writes it on the task run and its entry; the
//! deadline is a call option, not part of the call's identity, so a replay
//! with another deadline is no journal mismatch.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Duration as ChronoDuration, Utc};

use crate::broker::registries::WorkflowRunDeadline;
use crate::core::history::enqueue::TaskSendDeadline;
use crate::core::task::DeadlineScope;
use crate::workflow_engine::durable::invalid_call::InvalidDurableCall;
use crate::workflow_engine::start::WorkflowStartDeadline;

/// The deadline of a step's task run, resolved at the step's due time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvedStepDeadline {
    /// The call names no deadline.
    NoDeadline,
    /// An attempt may begin until `instant` (`scope`: the first attempt
    /// only, or every attempt).
    At {
        instant: DateTime<Utc>,
        scope: DeadlineScope,
    },
}

impl ResolvedStepDeadline {
    /// The task run's `deadline` and `deadline_scope` columns; the entry's
    /// `deadline` is the same instant. Pure.
    pub(crate) fn columns(self) -> (Option<DateTime<Utc>>, Option<i16>) {
        match self {
            Self::NoDeadline => (None, None),
            Self::At { instant, scope } => (Some(instant), Some(scope.to_db_code())),
        }
    }
}

/// Why a deadline leaves a step no time to begin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoTimeToBegin {
    /// The call names the instant `deadline`, and the step is not due before
    /// it. The clock decides this, not the code.
    DeadlinePassed { deadline: DateTime<Utc> },
    /// The call names a length that gives no instant after the due time
    /// `due_at`: zero, or one past the time range. It is so at each time.
    LengthGivesNoLaterTime { due_at: DateTime<Utc> },
}

/// The deadline of a step due at `due_at`. Errors: a deadline that is not
/// after the due time ([`NoTimeToBegin`]). Pure.
pub(crate) fn resolve_step_deadline(
    deadline: Option<TaskSendDeadline>,
    due_at: DateTime<Utc>,
) -> Result<ResolvedStepDeadline, NoTimeToBegin> {
    match deadline {
        None => Ok(ResolvedStepDeadline::NoDeadline),
        Some(TaskSendDeadline::At { instant, scope }) => match instant > due_at {
            true => Ok(ResolvedStepDeadline::At { instant, scope }),
            false => Err(NoTimeToBegin::DeadlinePassed { deadline: instant }),
        },
        Some(TaskSendDeadline::AfterDue { duration, scope }) => ChronoDuration::from_std(duration)
            .ok()
            .and_then(|length| due_at.checked_add_signed(length))
            .filter(|instant| *instant > due_at)
            .map(|instant| ResolvedStepDeadline::At { instant, scope })
            .ok_or(NoTimeToBegin::LengthGivesNoLaterTime { due_at }),
    }
}

/// The run deadline of a child workflow due at `due_at`. A named deadline on
/// the call replaces the child version's run deadline (earlier or later); with
/// `OfVersion`, the child takes the version's run deadline; with `NoDeadline`,
/// it has none. Errors: a named
/// deadline at or before `due_at`
/// ([`InvalidDurableCall::StepDeadlineNotAfterDueTime`]). Pure.
pub(crate) fn resolve_child_deadline(
    deadline: WorkflowStartDeadline,
    version_deadline: WorkflowRunDeadline,
    due_at: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, InvalidDurableCall> {
    let instant = match deadline {
        WorkflowStartDeadline::OfVersion => return Ok(version_deadline.instant_after(due_at)),
        WorkflowStartDeadline::NoDeadline => return Ok(None),
        WorkflowStartDeadline::At(instant) => Some(instant),
        WorkflowStartDeadline::AfterDue(duration) => ChronoDuration::from_std(duration)
            .ok()
            .and_then(|length| due_at.checked_add_signed(length)),
    };
    match instant {
        Some(instant) if instant > due_at => Ok(Some(instant)),
        Some(_) | None => Err(InvalidDurableCall::StepDeadlineNotAfterDueTime { due_at }),
    }
}

/// The due time and the deadline of a step's task run whose deadline
/// `deadline` resolved to `at_start` at its start `started_at`, and that may
/// use its run limit place from `may_run_from` on. The run is due then, and a
/// deadline of some length counts from then. A deadline that names an instant
/// before that time stays: the run is due at its start, and its deadline
/// passes while it waits for its place. Pure.
pub(crate) fn step_timing(
    deadline: Option<TaskSendDeadline>,
    started_at: DateTime<Utc>,
    at_start: ResolvedStepDeadline,
    may_run_from: DateTime<Utc>,
) -> (DateTime<Utc>, ResolvedStepDeadline) {
    match resolve_step_deadline(deadline, may_run_from) {
        Ok(resolved) => (may_run_from, resolved),
        Err(_named_an_earlier_instant) => (started_at, at_start),
    }
}

/// The due time and the run deadline of a child workflow run: the rule of
/// [`step_timing`] for a child. Pure.
pub(crate) fn child_timing(
    deadline: WorkflowStartDeadline,
    version_deadline: WorkflowRunDeadline,
    (started_at, at_start): (DateTime<Utc>, Option<DateTime<Utc>>),
    may_run_from: DateTime<Utc>,
) -> (DateTime<Utc>, Option<DateTime<Utc>>) {
    match resolve_child_deadline(deadline, version_deadline, may_run_from) {
        Ok(resolved) => (may_run_from, resolved),
        Err(_named_an_earlier_instant) => (started_at, at_start),
    }
}

/// When the first wake-up entry of a workflow run is due that holds its run
/// limit place, or needs none: from `may_run_from` on, or at the run deadline
/// when that comes first. The wake-up at the deadline ends the run; a later
/// one would end it late by the reuse delay of the place. Pure.
pub(crate) fn first_wake_up_due(
    may_run_from: DateTime<Utc>,
    run_deadline: Option<DateTime<Utc>>,
) -> DateTime<Utc> {
    run_deadline.map_or(may_run_from, |deadline| may_run_from.min(deadline))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn utc(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).expect("a time in range")
    }

    #[test]
    fn a_step_deadline_is_after_its_due_time_or_leaves_no_time_to_begin() {
        let due = utc(1_000);
        let every = DeadlineScope::BeforeEveryAttempt;
        assert_eq!(
            resolve_step_deadline(None, due),
            Ok(ResolvedStepDeadline::NoDeadline)
        );
        assert_eq!(
            resolve_step_deadline(
                Some(TaskSendDeadline::AfterDue {
                    duration: Duration::from_secs(30),
                    scope: every
                }),
                due
            ),
            Ok(ResolvedStepDeadline::At {
                instant: utc(1_030),
                scope: every
            })
        );
        let first = DeadlineScope::BeforeFirstAttempt;
        let at = |instant| {
            resolve_step_deadline(
                Some(TaskSendDeadline::At {
                    instant,
                    scope: first,
                }),
                due,
            )
        };
        assert_eq!(
            at(utc(1_001)),
            Ok(ResolvedStepDeadline::At {
                instant: utc(1_001),
                scope: first
            })
        );
        for passed in [due, utc(999)] {
            assert_eq!(
                at(passed),
                Err(NoTimeToBegin::DeadlinePassed { deadline: passed })
            );
        }
        for length in [Duration::ZERO, Duration::MAX] {
            assert_eq!(
                resolve_step_deadline(
                    Some(TaskSendDeadline::AfterDue {
                        duration: length,
                        scope: every
                    }),
                    due
                ),
                Err(NoTimeToBegin::LengthGivesNoLaterTime { due_at: due })
            );
        }
        assert_eq!(
            ResolvedStepDeadline::At {
                instant: utc(1_030),
                scope: every
            }
            .columns(),
            (Some(utc(1_030)), Some(2))
        );
    }

    #[test]
    fn a_child_with_no_deadline_has_none_whatever_its_version_declares() {
        let due = utc(1_000);
        for version in [
            WorkflowRunDeadline::AfterDue(Duration::from_secs(300)),
            WorkflowRunDeadline::NoDeadline,
        ] {
            assert_eq!(
                resolve_child_deadline(WorkflowStartDeadline::NoDeadline, version, due),
                Ok(None)
            );
        }
    }

    #[test]
    fn a_child_deadline_overrides_the_version_deadline_and_must_follow_due_time() {
        let due = utc(1_000);
        let version = WorkflowRunDeadline::AfterDue(Duration::from_secs(300));
        assert_eq!(
            resolve_child_deadline(WorkflowStartDeadline::OfVersion, version, due),
            Ok(Some(utc(1_300)))
        );
        assert_eq!(
            resolve_child_deadline(
                WorkflowStartDeadline::OfVersion,
                WorkflowRunDeadline::NoDeadline,
                due
            ),
            Ok(None)
        );
        assert_eq!(
            resolve_child_deadline(
                WorkflowStartDeadline::AfterDue(Duration::from_secs(45)),
                version,
                due
            ),
            Ok(Some(utc(1_045)))
        );
        assert_eq!(
            resolve_child_deadline(WorkflowStartDeadline::At(utc(2_000)), version, due),
            Ok(Some(utc(2_000)))
        );
        assert_eq!(
            resolve_child_deadline(WorkflowStartDeadline::At(due), version, due),
            Err(InvalidDurableCall::StepDeadlineNotAfterDueTime { due_at: due })
        );
        assert_eq!(
            resolve_child_deadline(
                WorkflowStartDeadline::AfterDue(Duration::ZERO),
                version,
                due
            ),
            Err(InvalidDurableCall::StepDeadlineNotAfterDueTime { due_at: due })
        );
    }

    /// A place that may be used only after a named deadline: the run is due at
    /// its start and keeps the deadline; a length counts from the place.
    #[test]
    fn a_deadline_before_the_place_stays_and_a_length_counts_from_the_place() {
        let (start, place) = (utc(1_000), utc(5_000));
        let first = DeadlineScope::BeforeFirstAttempt;
        let named = Some(TaskSendDeadline::At {
            instant: utc(2_000),
            scope: first,
        });
        let at_start = resolve_step_deadline(named, start).expect("after the start");
        assert_eq!(
            step_timing(named, start, at_start, place),
            (start, at_start)
        );
        let length = Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(30),
            scope: first,
        });
        let at_start = resolve_step_deadline(length, start).expect("after the start");
        assert_eq!(
            step_timing(length, start, at_start, place),
            (
                place,
                ResolvedStepDeadline::At {
                    instant: utc(5_030),
                    scope: first
                }
            )
        );

        let version = WorkflowRunDeadline::NoDeadline;
        let named = WorkflowStartDeadline::At(utc(2_000));
        assert_eq!(
            child_timing(named, version, (start, Some(utc(2_000))), place),
            (start, Some(utc(2_000)))
        );
        assert_eq!(first_wake_up_due(place, Some(utc(2_000))), utc(2_000));
        assert_eq!(first_wake_up_due(place, Some(utc(9_000))), place);
        assert_eq!(first_wake_up_due(place, None), place);
    }
}
