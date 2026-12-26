//! The deadline of a queued task step (`ctx.run_step(..., start_by=)`): the
//! latest time at which an attempt of the step's task run may begin, as the
//! send of a task takes it (`FirstAttempt` / `EveryAttempt`, a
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
use crate::operations::wire::scalars::every_client_reads;
use crate::workflow_engine::durable::invalid_call::InvalidDurableCall;
use crate::workflow_engine::start::ChildRunDeadline;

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
    /// The call names a length that ends at `deadline`, later than the latest
    /// time that every client reads.
    LaterThanReadable { deadline: DateTime<Utc> },
}

/// Why a length after a due time gives no deadline. It is so at each time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LengthRefused {
    /// The length is zero, or it ends past the time range.
    GivesNoLaterTime,
    /// The length ends at `deadline`, later than the latest time that every
    /// client reads.
    LaterThanReadable { deadline: DateTime<Utc> },
}

/// `instant`, when every client reads it. Pure.
fn readable(instant: DateTime<Utc>) -> Result<DateTime<Utc>, LengthRefused> {
    match every_client_reads(instant) {
        true => Ok(instant),
        false => Err(LengthRefused::LaterThanReadable { deadline: instant }),
    }
}

/// The time `length` after `due_at`. Errors: [`LengthRefused`]. Pure.
fn instant_after_due(
    due_at: DateTime<Utc>,
    length: std::time::Duration,
) -> Result<DateTime<Utc>, LengthRefused> {
    ChronoDuration::from_std(length)
        .ok()
        .and_then(|length| due_at.checked_add_signed(length))
        .filter(|instant| *instant > due_at)
        .ok_or(LengthRefused::GivesNoLaterTime)
        .and_then(readable)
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
        Some(TaskSendDeadline::AfterDue { duration, scope }) => instant_after_due(due_at, duration)
            .map(|instant| ResolvedStepDeadline::At { instant, scope })
            .map_err(|refused| match refused {
                LengthRefused::GivesNoLaterTime => NoTimeToBegin::LengthGivesNoLaterTime { due_at },
                LengthRefused::LaterThanReadable { deadline } => {
                    NoTimeToBegin::LaterThanReadable { deadline }
                }
            }),
    }
}

/// The run deadline of a child workflow due at `due_at`. A named deadline on
/// the call replaces the child version's run deadline (earlier or later); with
/// `OfVersion`, the child takes the version's run deadline; with `NoDeadline`,
/// it has none. Errors: a length of zero, or one past the time range
/// ([`InvalidDurableCall::ChildDeadlineNotAfterDueTime`]), and a deadline of the
/// call or of the version that is later than every client reads
/// ([`InvalidDurableCall::ChildDeadlineOverMaximum`]). Pure.
pub(crate) fn resolve_child_deadline(
    deadline: ChildRunDeadline,
    version_deadline: WorkflowRunDeadline,
    due_at: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, InvalidDurableCall> {
    let resolved = match deadline {
        ChildRunDeadline::NoDeadline => return Ok(None),
        ChildRunDeadline::OfVersion => match version_deadline.instant_after(due_at) {
            None => return Ok(None),
            Some(instant) => readable(instant),
        },
        ChildRunDeadline::AfterDue(duration) => instant_after_due(due_at, duration),
    };
    resolved.map(Some).map_err(|refused| match refused {
        LengthRefused::GivesNoLaterTime => {
            InvalidDurableCall::ChildDeadlineNotAfterDueTime { due_at }
        }
        LengthRefused::LaterThanReadable { deadline } => {
            InvalidDurableCall::ChildDeadlineOverMaximum { deadline }
        }
    })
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

/// The due time and the run deadline of a child workflow run that may use its
/// run limit place from `may_run_from` on: the child is due then, and its
/// deadline counts from then. A length that gives no time from then keeps the
/// due time and the deadline of the start. Pure.
pub(crate) fn child_timing(
    deadline: ChildRunDeadline,
    version_deadline: WorkflowRunDeadline,
    (started_at, at_start): (DateTime<Utc>, Option<DateTime<Utc>>),
    may_run_from: DateTime<Utc>,
) -> (DateTime<Utc>, Option<DateTime<Utc>>) {
    match resolve_child_deadline(deadline, version_deadline, may_run_from) {
        Ok(resolved) => (may_run_from, resolved),
        Err(_past_the_time_range) => (started_at, at_start),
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

    /// 300 years: from each time of these tests the end is after the latest
    /// readable time, in the year 2255.
    const TOO_LONG: Duration = Duration::from_secs(300 * 365 * 86_400);

    #[test]
    fn a_length_that_ends_after_the_latest_readable_time_is_refused_as_a_time_over_the_maximum() {
        let due = utc(1_000);
        let step = resolve_step_deadline(
            Some(TaskSendDeadline::AfterDue {
                duration: TOO_LONG,
                scope: DeadlineScope::BeforeEveryAttempt,
            }),
            due,
        )
        .expect_err("no client reads this deadline");
        assert!(matches!(step, NoTimeToBegin::LaterThanReadable { .. }));
        for (call, version) in [
            (
                ChildRunDeadline::AfterDue(TOO_LONG),
                WorkflowRunDeadline::NoDeadline,
            ),
            (
                ChildRunDeadline::OfVersion,
                WorkflowRunDeadline::AfterDue(Duration::from_secs(284 * 365 * 86_400)),
            ),
        ] {
            let late = match call {
                ChildRunDeadline::OfVersion => utc(60 * 365 * 86_400),
                ChildRunDeadline::NoDeadline | ChildRunDeadline::AfterDue(_) => due,
            };
            assert!(matches!(
                resolve_child_deadline(call, version, late),
                Err(InvalidDurableCall::ChildDeadlineOverMaximum { .. })
            ));
        }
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
                resolve_child_deadline(ChildRunDeadline::NoDeadline, version, due),
                Ok(None)
            );
        }
    }

    #[test]
    fn a_child_deadline_overrides_the_version_deadline_and_must_follow_due_time() {
        let due = utc(1_000);
        let version = WorkflowRunDeadline::AfterDue(Duration::from_secs(300));
        assert_eq!(
            resolve_child_deadline(ChildRunDeadline::OfVersion, version, due),
            Ok(Some(utc(1_300)))
        );
        assert_eq!(
            resolve_child_deadline(
                ChildRunDeadline::OfVersion,
                WorkflowRunDeadline::NoDeadline,
                due
            ),
            Ok(None)
        );
        assert_eq!(
            resolve_child_deadline(
                ChildRunDeadline::AfterDue(Duration::from_secs(45)),
                version,
                due
            ),
            Ok(Some(utc(1_045)))
        );
        assert_eq!(
            resolve_child_deadline(ChildRunDeadline::AfterDue(Duration::ZERO), version, due),
            Err(InvalidDurableCall::ChildDeadlineNotAfterDueTime { due_at: due })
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
        let length = ChildRunDeadline::AfterDue(Duration::from_secs(30));
        assert_eq!(
            child_timing(length, version, (start, Some(utc(1_030))), place),
            (place, Some(utc(5_030)))
        );
        assert_eq!(first_wake_up_due(place, Some(utc(2_000))), utc(2_000));
        assert_eq!(first_wake_up_due(place, Some(utc(9_000))), place);
        assert_eq!(first_wake_up_due(place, None), place);
    }
}
