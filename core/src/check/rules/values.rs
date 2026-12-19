//! The static rules about values: numbers inside their bounds, durations above
//! zero, sizes, and the counts of hooks.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::Found;
use crate::broker::registries::{
    RunLimitWhenFull, StoredLengthError, WorkflowRunDeadline, HOOKS_PER_SUBJECT_MAXIMUM,
    STORED_VALUE_MAXIMUM, STORED_VALUE_MIN_BYTES,
};
use crate::check::declared::{DeclaredDefinitions, DeclaredHookTarget, DeclaredScheduleTarget};
use crate::check::{CheckProblem, CheckProblemCode};
use crate::worker::scheduler::calculator::{
    parse_schedule_pattern, parse_timezone, SCHEDULE_TIMEZONE_MAX_BYTES,
};

/// The code of a length that cannot be stored: zero is
/// `DURATION_NOT_ABOVE_ZERO`, a part of a microsecond is
/// `DURATION_NOT_WHOLE_MICROSECONDS`, and a length above its maximum is
/// `VALUE_OUT_OF_BOUND`. Pure.
pub(super) fn length_code(cause: StoredLengthError) -> CheckProblemCode {
    match cause {
        StoredLengthError::NotPositive => CheckProblemCode::DurationNotAboveZero,
        StoredLengthError::NotWholeMicroseconds => CheckProblemCode::DurationNotWholeMicroseconds,
        StoredLengthError::AboveMaximum { .. } => CheckProblemCode::ValueOutOfBound,
    }
}

/// The problem of a length that cannot be stored, when there is one.
fn length_problem(found: &mut Found, owner: &str, field: &str, refusal: Option<StoredLengthError>) {
    let Some(cause) = refusal else {
        return;
    };
    found.add(length_code(cause), owner, &format!("`{field}`: {cause}"));
}

/// The problems of the pattern texts of code schedules, one list entry for
/// each text that [`parse_schedule_pattern`] refuses, with the code of the
/// refusal (`CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`, or
/// `VALUE_OUT_OF_BOUND`). A client whose pattern is a text calls it before it
/// builds the definitions. Pure.
pub fn schedule_pattern_text_problems(
    schedules: impl IntoIterator<Item = (String, String)>,
) -> Vec<CheckProblem> {
    let mut found = Found::none();
    for (name, text) in schedules {
        if let Err(cause) = parse_schedule_pattern(&text) {
            found.add(
                cause.check_code(),
                &format!("schedule {name}"),
                &cause.to_string(),
            );
        }
    }
    found.into_problems()
}

/// `TIME_ZONE_UNKNOWN` for the time zone of a schedule that is not an IANA
/// name of 1 to `SCHEDULE_TIMEZONE_MAX_BYTES` bytes in its exact form.
/// Registration refuses the same text.
fn schedule_time_zone_problem(found: &mut Found, owner: &str, time_zone: &str) {
    if let Err(refused) = parse_timezone(time_zone) {
        found.add(
            CheckProblemCode::TimeZoneUnknown,
            owner,
            &format!(
                "`time_zone` is not an IANA time zone name of 1 to {SCHEDULE_TIMEZONE_MAX_BYTES} bytes: {refused}"
            ),
        );
    }
}

/// `TIME_ZONE_UNKNOWN` for each schedule whose time zone is not an IANA name.
pub(crate) fn time_zone_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for schedule in &defs.code_schedules {
        let owner = format!("schedule {}", schedule.name);
        schedule_time_zone_problem(found, &owner, &schedule.time_zone);
    }
}

/// The durations of the definitions: each is above zero, a whole number of
/// microseconds and at most its maximum.
pub(crate) fn duration_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for limit in &defs.run_limits {
        let owner = format!("run limit {}", limit.name);
        if let Some(reuse) = limit.place_reuse_after {
            let maximum = crate::broker::registries::DEADLINE_LENGTH_MAXIMUM;
            let stored = crate::broker::registries::stored_length_micros(reuse, maximum);
            length_problem(found, &owner, "place_reuse_after", stored.err());
        }
    }
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        if let WorkflowRunDeadline::AfterDue(_) = version.run_deadline {
            length_problem(
                found,
                &owner,
                "run_deadline",
                version.run_deadline.stored().err(),
            );
        }
        for hook in &version.run_hooks {
            if let DeclaredHookTarget::Task { deadline, .. } = hook {
                length_problem(found, &owner, "hook deadline", deadline.stored().err());
            }
        }
    }
    for schedule in &defs.code_schedules {
        let owner = format!("schedule {}", schedule.name);
        if let DeclaredScheduleTarget::Task {
            deadline_after: Some(after),
            ..
        } = &schedule.target
        {
            let maximum = crate::broker::registries::DEADLINE_LENGTH_MAXIMUM;
            let stored = crate::broker::registries::stored_length_micros(*after, maximum);
            length_problem(found, &owner, "deadline_after", stored.err());
        }
    }
}

/// The stored value limit of the cluster settings when it is inside its bound.
/// A limit outside its bound is `VALUE_OUT_OF_BOUND`, and no size is judged by
/// it. Pure.
pub(super) fn usable_stored_value_limit(defs: &DeclaredDefinitions) -> Option<usize> {
    defs.cluster_settings
        .stored_value_limit
        .whole()
        .filter(|limit| (STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM as i64).contains(limit))
        .and_then(|limit| usize::try_from(limit).ok())
}

/// `SCHEDULE_INPUT_TOO_LARGE`, `END_HOOK_COUNT_ABOVE_MAXIMUM` and
/// `LIMITED_WORKFLOW_WITHOUT_DEADLINE`. The last one applies only to a limit
/// that makes a run wait (`RunLimitWhenFull::Wait`); a limit that refuses never
/// holds a run back.
pub(crate) fn size_and_count_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let cap = usable_stored_value_limit(defs);
    for schedule in &defs.code_schedules {
        let size = schedule.input.len();
        if cap.is_some_and(|cap| size > cap) {
            found.add(
                CheckProblemCode::ScheduleInputTooLarge,
                &format!("schedule {}", schedule.name),
                &format!(
                    "the input has {size} bytes; the cluster stored value limit is {}",
                    defs.cluster_settings.stored_value_limit
                ),
            );
        }
    }
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        if version.run_hooks.len() > HOOKS_PER_SUBJECT_MAXIMUM {
            found.add(
                CheckProblemCode::EndHookCountAboveMaximum,
                &owner,
                &format!(
                    "{} run hooks; the maximum is {HOOKS_PER_SUBJECT_MAXIMUM}",
                    version.run_hooks.len()
                ),
            );
        }
        let waiting_limit = version.run_limit.as_ref().filter(|binding| {
            defs.run_limits.iter().any(|limit| {
                limit.name == binding.limit_name && limit.when_full == RunLimitWhenFull::Wait
            })
        });
        if let (Some(binding), WorkflowRunDeadline::NoDeadline) =
            (waiting_limit, version.run_deadline)
        {
            found.add(
                CheckProblemCode::LimitedWorkflowWithoutDeadline,
                &owner,
                &format!(
                    "the run limit `{}` holds a place for a run that can wait for ever",
                    binding.limit_name
                ),
            );
        }
    }
}
