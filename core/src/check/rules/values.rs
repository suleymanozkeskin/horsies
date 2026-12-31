//! The static rules about values: time zones, sizes, and the counts of hooks.
//! The parse of the declared definitions owns every number and duration.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::Found;
use crate::check::{CheckProblem, CheckProblemCode, ProblemLocation};
use perennial_core_model::check_words::declared::DeclaredStoredValueLimit;
use perennial_core_model::check_words::declared::{
    DeclaredDefinitions, DeclaredRunDeadline, DeclaredScheduleTarget,
};
use perennial_core_model::core::declarations::{
    HookTargetSpec, QueueDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec,
    StoredLengthError, WorkflowRunDeadline, BATCHES_AT_ONCE_MAXIMUM, MAX_CLUSTER_WINDOW_DAYS,
    MAX_PRIORITY, MAX_SIGNAL_BUFFER_LIMIT, MIN_PRIORITY, RUN_LIMIT_MAXIMUM, STORED_VALUE_MIN_BYTES,
};
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::schedule_times::{
    parse_schedule_pattern, parse_timezone, SCHEDULE_TIMEZONE_MAX_BYTES,
};
use perennial_core_model::core::value_codec::VALUE_CODEC_HEADER_LENGTH;
use perennial_core_store::broker::registries::{HOOKS_PER_SUBJECT_MAXIMUM, MAX_PERMIT_STRIPES};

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

/// The problems of the pattern texts of code schedules, one list entry for
/// each text that [`parse_schedule_pattern`] refuses, with the code of the
/// refusal (`CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`, or
/// `VALUE_OUT_OF_BOUND`). A client whose pattern is a text calls it before it
/// builds the definitions. Pure.
pub fn schedule_pattern_text_problems(
    schedules: impl IntoIterator<Item = (String, String)>,
) -> Vec<CheckProblem> {
    schedule_pattern_text_problems_at(
        schedules
            .into_iter()
            .map(|(name, text)| (name, text, crate::check::DefinitionSite::NotCaptured)),
    )
}

/// The problems of the pattern texts of code schedules, each at `site`, the
/// site of the schedule declaration. Pure.
pub fn schedule_pattern_text_problems_at(
    schedules: impl IntoIterator<Item = (String, String, crate::check::DefinitionSite)>,
) -> Vec<CheckProblem> {
    let mut found = Found::none();
    for (name, text, site) in schedules {
        if let Err(cause) = parse_schedule_pattern(&text) {
            found.add(
                cause.check_code(),
                &format!("schedule {name}"),
                &cause.to_string(),
                site.location(),
            );
        }
    }
    found.into_problems()
}

/// `TIME_ZONE_UNKNOWN` for the time zone of a schedule that is not an IANA
/// name of 1 to `SCHEDULE_TIMEZONE_MAX_BYTES` bytes in its exact form.
/// Registration refuses the same text.
fn schedule_time_zone_problem(
    found: &mut Found,
    owner: &str,
    time_zone: &str,
    location: ProblemLocation,
) {
    if let Err(refused) = parse_timezone(time_zone) {
        found.add(
            CheckProblemCode::TimeZoneUnknown,
            owner,
            &format!(
                "`time_zone` is not an IANA time zone name of 1 to {SCHEDULE_TIMEZONE_MAX_BYTES} bytes: {refused}"
            ),
            location,
        );
    }
}

/// `TIME_ZONE_UNKNOWN` for each schedule whose time zone is not an IANA name.
pub(crate) fn time_zone_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for schedule in defs.code_schedules.listed() {
        let owner = format!("schedule {}", schedule.name);
        schedule_time_zone_problem(found, &owner, &schedule.time_zone, schedule.site.location());
    }
}

/// The stored value limit of the cluster settings when it is inside its bound.
/// A limit outside its bound is `VALUE_OUT_OF_BOUND`, and no size is judged by
/// it. Pure.
pub(super) fn usable_stored_value_limit(defs: &DeclaredDefinitions) -> Option<usize> {
    let declared = match &defs.cluster_settings.stored_value_limit {
        DeclaredStoredValueLimit::AtMostBytes(bytes) => bytes.whole(),
        DeclaredStoredValueLimit::LargestStorable => Some(STORED_VALUE_MAXIMUM as i64),
    };
    declared
        .filter(|limit| (STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM as i64).contains(limit))
        .and_then(|limit| usize::try_from(limit).ok())
}

/// `SCHEDULE_INPUT_TOO_LARGE`, `END_HOOK_COUNT_ABOVE_MAXIMUM` and
/// `LIMITED_WORKFLOW_WITHOUT_DEADLINE`. The last one applies only to a limit
/// that makes a run wait (`RunLimitWhenFull::Wait`); a limit that refuses never
/// holds a run back.
///
/// The size of a schedule input is that of its stored form with no value codec: the header
/// and the plain input. The registration of a worker judges the bytes that a codec gives.
pub(crate) fn size_and_count_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let cap = usable_stored_value_limit(defs);
    for schedule in defs.code_schedules.listed() {
        let size = VALUE_CODEC_HEADER_LENGTH + schedule.input.len();
        if let Some(cap) = cap.filter(|cap| size > *cap) {
            found.add(
                CheckProblemCode::ScheduleInputTooLarge,
                &format!("schedule {}", schedule.name),
                &format!(
                    "the stored input has {size} bytes; the cluster stored value limit is {cap}"
                ),
                schedule.site.location(),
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
                version.site.location(),
            );
        }
        let waiting_limit = version.run_limit.as_ref().filter(|binding| {
            defs.run_limits.iter().any(|limit| {
                limit.name == binding.limit_name && limit.when_full == RunLimitWhenFull::Wait
            })
        });
        if let (Some(binding), DeclaredRunDeadline::NoDeadline) =
            (waiting_limit, &version.run_deadline)
        {
            found.add(
                CheckProblemCode::LimitedWorkflowWithoutDeadline,
                &owner,
                &format!(
                    "the run limit `{}` holds a place for a run that can wait for ever",
                    binding.limit_name
                ),
                version.site.location(),
            );
        }
    }
}

/// `SCHEDULE_LIMIT_KEY_INVALID`: a code schedule whose target has an
/// `InputField` run limit must carry a strict JSON object with that top-level
/// field holding a canonical key text (a JSON string or a signed 64-bit
/// integer). The subject names the schedule and the key field.
fn schedule_limit_key_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for schedule in defs.code_schedules.listed() {
        let binding = match &schedule.target {
            DeclaredScheduleTarget::Task { task_name, .. } => defs
                .tasks
                .iter()
                .find(|task| task.name == *task_name)
                .and_then(|task| task.run_limit()),
            DeclaredScheduleTarget::Workflow {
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
            found.add(
                CheckProblemCode::ScheduleLimitKeyInvalid,
                &subject,
                &detail,
                schedule.site.location(),
            );
        }
    }
}

fn check_schedule_key_text(text: &str, key_field: &str, limit_name: &str) -> Option<String> {
    use perennial_core_model::core::codec::check_json_text;
    use perennial_core_model::core::keys::key_text::canonical_key_text;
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
