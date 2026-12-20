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
    HookTargetSpec, QueueDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec,
    StoredLengthError, WorkflowRunDeadline, BATCHES_AT_ONCE_MAXIMUM, HOOKS_PER_SUBJECT_MAXIMUM,
    MAX_CLUSTER_WINDOW_DAYS, MAX_PERMIT_STRIPES, MAX_PRIORITY, MAX_SIGNAL_BUFFER_LIMIT,
    MIN_PRIORITY, RUN_LIMIT_MAXIMUM, STORED_VALUE_MAXIMUM, STORED_VALUE_MIN_BYTES,
};
use crate::check::{CheckProblem, CheckProblemCode};
use crate::core::workflow::WorkflowVersionNumber;
use crate::worker::from_manifest::AppDefinitions;
use crate::worker::scheduler::calculator::{
    parse_schedule_pattern, parse_timezone, SCHEDULE_TIMEZONE_MAX_BYTES,
};

/// Adds `VALUE_OUT_OF_BOUND` when `value` is outside `minimum..=maximum`.
fn in_range(
    found: &mut Found,
    owner: &str,
    field: &str,
    value: i64,
    (minimum, maximum): (i64, i64),
) {
    if !(minimum..=maximum).contains(&value) {
        found.add(
            CheckProblemCode::ValueOutOfBound,
            owner,
            &format!("`{field}` is {value}; the bound is {minimum}..={maximum}"),
        );
    }
}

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

/// `VALUE_OUT_OF_BOUND` for each queue whose priority is outside
/// `MIN_PRIORITY..=MAX_PRIORITY`. A queue that registration would refuse for
/// its priority is found here first. Pure.
fn queue_priority_problems(queues: &[QueueDeclaration], found: &mut Found) {
    for queue in queues {
        let owner = format!("queue {}", queue.name);
        let range = (i64::from(MIN_PRIORITY), i64::from(MAX_PRIORITY));
        in_range(found, &owner, "priority", i64::from(queue.priority), range);
    }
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

/// The bounds of the numbers of tasks, workflow versions, run limits, signals
/// and schedules, and of the priority of each queue.
pub(crate) fn bound_problems(defs: &AppDefinitions, found: &mut Found) {
    queue_priority_problems(&defs.queues, found);
    for workflow in &defs.workflows {
        let owner = format!("workflow {}", workflow.name);
        for signal in &workflow.signals {
            let limit = i64::from(signal.buffer_limit);
            let field = format!("signal {} buffer_limit", signal.name);
            in_range(
                found,
                &owner,
                &field,
                limit,
                (1, i64::from(MAX_SIGNAL_BUFFER_LIMIT)),
            );
        }
    }
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        if WorkflowVersionNumber::new(version.version).is_err() {
            in_range(
                found,
                &owner,
                "version",
                i64::from(version.version),
                (1, i64::from(i16::MAX)),
            );
        }
        let priority = i64::from(version.wake_up_priority);
        let range = (i64::from(MIN_PRIORITY), i64::from(MAX_PRIORITY));
        in_range(found, &owner, "wake_up_priority", priority, range);
    }
    for limit in &defs.run_limits {
        let owner = format!("run limit {}", limit.name);
        let max_open = i64::from(limit.initial_max_open);
        in_range(
            found,
            &owner,
            "initial_max_open",
            max_open,
            (1, i64::from(RUN_LIMIT_MAXIMUM)),
        );
    }
    schedule_bound_problems(defs, found);
    cluster_bound_problems(defs, found);
}

/// `VALUE_OUT_OF_BOUND` for the priority of a task schedule outside
/// `MIN_PRIORITY..=MAX_PRIORITY`.
fn schedule_priority_problem(found: &mut Found, owner: &str, target: &ScheduleTargetSpec) {
    match target {
        ScheduleTargetSpec::Task {
            priority: Some(priority),
            ..
        } => in_range(
            found,
            owner,
            "priority",
            i64::from(*priority),
            (i64::from(MIN_PRIORITY), i64::from(MAX_PRIORITY)),
        ),
        ScheduleTargetSpec::Task { priority: None, .. } | ScheduleTargetSpec::Workflow { .. } => {}
    }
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

fn schedule_bound_problems(defs: &AppDefinitions, found: &mut Found) {
    for schedule in &defs.code_schedules {
        let owner = format!("schedule {}", schedule.name);
        in_range(
            found,
            &owner,
            "catch_up",
            i64::from(schedule.catch_up),
            (1, i64::from(i32::MAX)),
        );
        schedule_priority_problem(found, &owner, &schedule.target);
        schedule_time_zone_problem(found, &owner, &schedule.time_zone);
        if let Err(cause) = schedule.retention_class().kind.leaf_days() {
            found.add(
                CheckProblemCode::ValueOutOfBound,
                &owner,
                &cause.to_string(),
            );
        }
    }
    for class in &defs.retention_classes {
        if let Err(cause) = class.kind.leaf_days() {
            found.add(
                CheckProblemCode::ValueOutOfBound,
                "retention classes",
                &cause.to_string(),
            );
        }
    }
}

fn cluster_bound_problems(defs: &AppDefinitions, found: &mut Found) {
    let cluster = &defs.cluster_settings;
    let owner = "cluster settings";
    in_range(
        found,
        owner,
        "stored_value_limit",
        cluster.stored_value_limit,
        (STORED_VALUE_MIN_BYTES, STORED_VALUE_MAXIMUM),
    );
    let windows = [
        ("worker_snapshot_days", cluster.worker_snapshot_days),
        ("incident_record_days", cluster.incident_record_days),
        ("request_record_days", cluster.request_record_days),
    ];
    for (field, days) in windows {
        in_range(
            found,
            owner,
            field,
            i64::from(days),
            (1, i64::from(MAX_CLUSTER_WINDOW_DAYS)),
        );
    }
    let batches = i64::from(cluster.batches_at_once);
    in_range(
        found,
        owner,
        "batches_at_once",
        batches,
        (0, i64::from(BATCHES_AT_ONCE_MAXIMUM)),
    );
    if let Some(cap) = cluster.cluster_cap {
        in_range(
            found,
            owner,
            "cluster_cap",
            i64::from(cap.limit),
            (1, i64::from(i32::MAX)),
        );
        if let Some(stripes) = cap.stripes {
            let top = i64::from(MAX_PERMIT_STRIPES).min(i64::from(cap.limit));
            in_range(
                found,
                owner,
                "cluster_cap_stripes",
                i64::from(stripes),
                (1, top),
            );
        }
    }
}

/// The durations of the definitions: each is above zero, a whole number of
/// microseconds and at most its maximum.
pub(crate) fn duration_problems(defs: &AppDefinitions, found: &mut Found) {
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
            if let HookTargetSpec::Task { deadline, .. } = hook {
                length_problem(found, &owner, "hook deadline", deadline.stored().err());
            }
        }
    }
    for schedule in &defs.code_schedules {
        let owner = format!("schedule {}", schedule.name);
        if let crate::broker::registries::ScheduleTargetSpec::Task {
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
pub(super) fn usable_stored_value_limit(defs: &AppDefinitions) -> Option<usize> {
    let limit = defs.cluster_settings.stored_value_limit;
    match (STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM).contains(&limit) {
        true => usize::try_from(limit).ok(),
        false => None,
    }
}

/// `SCHEDULE_INPUT_TOO_LARGE`, `END_HOOK_COUNT_ABOVE_MAXIMUM` and
/// `LIMITED_WORKFLOW_WITHOUT_DEADLINE`. The last one applies only to a limit
/// that makes a run wait (`RunLimitWhenFull::Wait`); a limit that refuses never
/// holds a run back.
pub(crate) fn size_and_count_problems(defs: &AppDefinitions, found: &mut Found) {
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
    schedule_limit_key_problems(defs, found);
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

/// `SCHEDULE_LIMIT_KEY_INVALID`: a code schedule whose target has an
/// `InputField` run limit must carry a strict JSON object with that top-level
/// field holding a canonical key text (a JSON string or a signed 64-bit
/// integer). The subject names the schedule and the key field.
fn schedule_limit_key_problems(defs: &AppDefinitions, found: &mut Found) {
    for schedule in &defs.code_schedules {
        let binding = match &schedule.target {
            ScheduleTargetSpec::Task { task_name, .. } => defs
                .tasks
                .iter()
                .find(|task| task.name == *task_name)
                .and_then(|task| task.run_limit()),
            ScheduleTargetSpec::Workflow {
                workflow_name,
                version,
                ..
            } => defs
                .workflow_versions
                .iter()
                .find(|wf| wf.workflow_name == *workflow_name && wf.version == *version)
                .and_then(|wf| wf.run_limit.as_ref()),
        };
        let Some(binding) = binding.filter(|b| b.scope == RunLimitScope::InputField) else {
            continue;
        };
        let Some(key_field) = defs
            .run_limits
            .iter()
            .find(|limit| limit.name == binding.limit_name)
            .and_then(|limit| limit.key_field.as_deref())
        else {
            continue;
        };
        let subject = format!("schedule {} key field {key_field}", schedule.name);
        let detail = match std::str::from_utf8(&schedule.input) {
            Err(_) => Some(format!(
                "the schedule input is not valid UTF-8 (run limit {:?})",
                binding.limit_name
            )),
            Ok(text) => check_schedule_key_text(text, key_field, &binding.limit_name),
        };
        if let Some(detail) = detail {
            found.add(CheckProblemCode::ScheduleLimitKeyInvalid, &subject, &detail);
        }
    }
}

fn check_schedule_key_text(text: &str, key_field: &str, limit_name: &str) -> Option<String> {
    use crate::core::codec::check_json_text;
    use crate::core::history::identity::key_text::canonical_key_text;
    use std::collections::HashMap;

    if let Err(refusal) = check_json_text(text) {
        return Some(format!(
            "the schedule input is not strict JSON (run limit {limit_name:?}): {refusal}"
        ));
    }
    let Ok(fields) =
        serde_json::from_str::<HashMap<String, Box<serde_json::value::RawValue>>>(text)
    else {
        return Some(format!(
            "the schedule input is not a JSON object (run limit {limit_name:?})"
        ));
    };
    let Some(field_raw) = fields.get(key_field) else {
        return Some(format!(
            "the schedule input has no top-level field {key_field:?} for run limit {limit_name:?}"
        ));
    };
    canonical_key_text(field_raw.get().as_bytes())
        .err()
        .map(|refused| format!("field {key_field:?} for run limit {limit_name:?}: {refused}"))
}
