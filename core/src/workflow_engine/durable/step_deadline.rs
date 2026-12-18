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

/// The deadline of a step due at `due_at`. Errors: a deadline at or before
/// the due time, the refusal of the send's rule
/// ([`InvalidDurableCall::StepDeadlineNotAfterDueTime`]). Pure.
pub(crate) fn resolve_step_deadline(
    deadline: Option<TaskSendDeadline>,
    due_at: DateTime<Utc>,
) -> Result<ResolvedStepDeadline, InvalidDurableCall> {
    let (instant, scope) = match deadline {
        None => return Ok(ResolvedStepDeadline::NoDeadline),
        Some(TaskSendDeadline::At { instant, scope }) => (Some(instant), scope),
        Some(TaskSendDeadline::AfterDue { duration, scope }) => {
            let instant = match ChronoDuration::from_std(duration) {
                Ok(length) => due_at.checked_add_signed(length),
                // A length past the time range has no instant: the send's
                // rule refuses it the same way.
                Err(_past_range) => None,
            };
            (instant, scope)
        }
    };
    match instant {
        Some(instant) if instant > due_at => Ok(ResolvedStepDeadline::At { instant, scope }),
        Some(_) | None => Err(InvalidDurableCall::StepDeadlineNotAfterDueTime { due_at }),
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn utc(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).expect("a time in range")
    }

    #[test]
    fn a_step_deadline_is_after_its_due_time_or_refused() {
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
        let refused = at(due).expect_err("a deadline at the due time");
        assert_eq!(
            refused,
            InvalidDurableCall::StepDeadlineNotAfterDueTime { due_at: due }
        );
        assert!(resolve_step_deadline(
            Some(TaskSendDeadline::AfterDue {
                duration: Duration::ZERO,
                scope: every
            }),
            due
        )
        .is_err());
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
}
