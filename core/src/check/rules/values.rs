//! The static rules about values: numbers inside their bounds, durations above
//! zero, sizes, the counts of hooks, and the retry codes of a task.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;

use super::found::{repeated, Found};
use super::names::is_built_in_code;
use crate::broker::registries::{
    HookTargetSpec, StoredLengthError, WorkflowRunDeadline, BATCHES_AT_ONCE_MAXIMUM,
    HOOKS_PER_SUBJECT_MAXIMUM, MAX_CLUSTER_WINDOW_DAYS, MAX_PERMIT_STRIPES, MAX_PRIORITY,
    MAX_SIGNAL_BUFFER_LIMIT, MIN_PRIORITY, RUN_LIMIT_MAXIMUM, STORED_VALUE_MAXIMUM,
    STORED_VALUE_MIN_BYTES,
};
use crate::check::CheckProblemCode;
use crate::core::workflow::WorkflowVersionNumber;
use crate::worker::from_manifest::AppDefinitions;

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

/// The problem of a length that cannot be stored: zero is
/// `DURATION_NOT_ABOVE_ZERO`; the other causes are `VALUE_OUT_OF_BOUND`.
fn length_problem(found: &mut Found, owner: &str, field: &str, refusal: Option<StoredLengthError>) {
    let Some(cause) = refusal else {
        return;
    };
    let code = match cause {
        StoredLengthError::NotPositive => CheckProblemCode::DurationNotAboveZero,
        StoredLengthError::NotWholeMicroseconds | StoredLengthError::AboveMaximum { .. } => {
            CheckProblemCode::ValueOutOfBound
        }
    };
    found.add(code, owner, &format!("`{field}`: {cause}"));
}

/// The bounds of the numbers of tasks, workflow versions, run limits, signals
/// and schedules.
pub(crate) fn bound_problems(defs: &AppDefinitions, found: &mut Found) {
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
        if let Err(cause) = schedule.retention_class.kind.leaf_days() {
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
    match (cluster.cluster_cap, cluster.cluster_cap_stripes) {
        (Some(cap), stripes) => {
            in_range(
                found,
                owner,
                "cluster_cap",
                i64::from(cap),
                (1, i64::from(i32::MAX)),
            );
            if let Some(stripes) = stripes {
                let top = i64::from(MAX_PERMIT_STRIPES).min(i64::from(cap));
                in_range(
                    found,
                    owner,
                    "cluster_cap_stripes",
                    i64::from(stripes),
                    (1, top),
                );
            }
        }
        (None, Some(_)) => found.add(
            CheckProblemCode::ValueOutOfBound,
            owner,
            "`cluster_cap_stripes` is set and `cluster_cap` is not",
        ),
        (None, None) => {}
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

/// `SCHEDULE_INPUT_TOO_LARGE`, `END_HOOK_COUNT_ABOVE_MAXIMUM` and
/// `LIMITED_WORKFLOW_WITHOUT_DEADLINE`.
pub(crate) fn size_and_count_problems(defs: &AppDefinitions, found: &mut Found) {
    let cap = u64::try_from(defs.cluster_settings.stored_value_limit).unwrap_or(0);
    for schedule in &defs.code_schedules {
        let size = u64::try_from(schedule.input.len()).unwrap_or(u64::MAX);
        if size > cap {
            found.add(
                CheckProblemCode::ScheduleInputTooLarge,
                &format!("schedule {}", schedule.name),
                &format!("the input has {size} bytes; the cluster stored value limit is {cap}"),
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
        if let (Some(binding), WorkflowRunDeadline::NoDeadline) =
            (&version.run_limit, version.run_deadline)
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

/// The codes of `retry_for` in the stored options of a task. Options that are
/// no JSON text of that form name no retry code.
fn retry_codes_of(encoded: &[u8]) -> Vec<String> {
    let Ok(options) = serde_json::from_slice::<serde_json::Value>(encoded) else {
        return Vec::new();
    };
    options
        .get("retry_policy")
        .and_then(|policy| policy.get("retry_for"))
        .and_then(|codes| codes.as_array())
        .map(|codes| {
            codes
                .iter()
                .filter_map(|code| code.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// `RETRY_CODE_NAMED_TWICE` and `RETRY_CODE_NOT_DECLARED_BY_TASK`: a retry code
/// is named once, and is a built-in code or an error code of the definitions.
pub(crate) fn retry_code_problems(defs: &AppDefinitions, found: &mut Found) {
    let declared: HashSet<&str> = defs.error_codes.iter().map(String::as_str).collect();
    for task in &defs.tasks {
        let owner = format!("task {}", task.name);
        let codes = retry_codes_of(&task.options.encoded);
        for code in repeated(codes.iter().map(String::as_str)) {
            found.add(
                CheckProblemCode::RetryCodeNamedTwice,
                &owner,
                &format!("`{code}` is in retry_for twice"),
            );
        }
        let mut distinct = HashSet::new();
        for code in &codes {
            if !distinct.insert(code.as_str()) {
                continue;
            }
            if !is_built_in_code(code) && !declared.contains(code.as_str()) {
                found.add(
                    CheckProblemCode::RetryCodeNotDeclaredByTask,
                    &owner,
                    &format!(
                        "`{code}` is neither a built-in code nor an error code of the definitions"
                    ),
                );
            }
        }
    }
}
