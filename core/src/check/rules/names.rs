//! The static rules about names: a name is 1 to its maximum in bytes, a name
//! is declared once, a list stays below its maximum, and an error code is a
//! custom code.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{HashMap, HashSet};

use super::found::{repeated, Found};
use crate::broker::registries::{
    WorkflowForm, QUEUE_NAME_MAX_BYTES, REGISTRY_NAME_MAX_BYTES, WORKFLOW_DEFINITION_LIST_MAXIMUM,
};
use crate::check::declared::{DeclaredDefinitions, DeclaredScheduleTarget, DeclaredWorkflow};
use crate::check::CheckProblemCode;
use crate::core::task::error::{CustomCode, CustomCodeRefused};

/// `true` when `name` is 1 to `maximum` bytes. Pure.
pub(super) const fn name_is_in_bounds(name: &str, maximum: usize) -> bool {
    !name.is_empty() && name.len() <= maximum
}

/// Adds `NAME_INVALID` when `name` is empty or above `maximum` bytes.
pub(super) fn name_in_bounds(found: &mut Found, owner: &str, name: &str, maximum: usize) {
    if !name_is_in_bounds(name, maximum) {
        found.add(
            CheckProblemCode::NameInvalid,
            owner,
            &format!(
                "a name is 1 to {maximum} bytes; the name `{name}` has {} bytes",
                name.len()
            ),
        );
    }
}

/// `NAME_INVALID` for each name of the definitions that is outside its bound.
pub(crate) fn name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    // A queue name is judged once, on the queue that the definitions
    // declare: every queue that a task or a version names is declared.
    for queue in &defs.queues {
        let owner = format!("queue {}", queue.name);
        name_in_bounds(found, &owner, &queue.name, QUEUE_NAME_MAX_BYTES);
    }
    for task in &defs.tasks {
        let owner = format!("task {}", task.name);
        name_in_bounds(found, &owner, &task.name, REGISTRY_NAME_MAX_BYTES);
        for value in &task.published_value_names {
            name_in_bounds(found, &owner, value, REGISTRY_NAME_MAX_BYTES);
        }
    }
    for workflow in &defs.workflows {
        let owner = format!("workflow {}", workflow.name);
        name_in_bounds(found, &owner, &workflow.name, REGISTRY_NAME_MAX_BYTES);
        for signal in &workflow.signals {
            name_in_bounds(found, &owner, &signal.name, REGISTRY_NAME_MAX_BYTES);
        }
        for value in &workflow.published_value_names {
            name_in_bounds(found, &owner, value, REGISTRY_NAME_MAX_BYTES);
        }
    }
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        for signal in &version.signals {
            name_in_bounds(found, &owner, signal, REGISTRY_NAME_MAX_BYTES);
        }
        let targets = version
            .step_definitions
            .iter()
            .chain(version.observed_definitions())
            .chain(version.sent_definitions());
        for target in targets {
            name_in_bounds(found, &owner, target.name(), REGISTRY_NAME_MAX_BYTES);
        }
    }
    for limit in &defs.run_limits {
        let owner = format!("run limit {}", limit.name);
        name_in_bounds(found, &owner, &limit.name, REGISTRY_NAME_MAX_BYTES);
        if let Some(field) = &limit.key_field {
            name_in_bounds(found, &owner, field, REGISTRY_NAME_MAX_BYTES);
        }
    }
    schedule_name_problems(defs, found);
}

fn schedule_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for schedule in &defs.code_schedules {
        let owner = format!("schedule {}", schedule.name);
        name_in_bounds(found, &owner, &schedule.name, REGISTRY_NAME_MAX_BYTES);
        // The pattern rule of `parse` reports a text the core cannot parse; this rule
        // judges the canonical pattern text of a pattern that parsed.
        if let Ok(pattern) =
            crate::worker::scheduler::calculator::parse_schedule_pattern(&schedule.pattern_text)
        {
            if let Ok(canonical) =
                crate::worker::scheduler::calculator::canonical_pattern_text(&pattern)
            {
                name_in_bounds(found, &owner, &canonical, REGISTRY_NAME_MAX_BYTES);
            }
        }
        // The time zone is not a name of the registry: `TIME_ZONE_UNKNOWN`
        // (the rule of the values) owns every text that is not an IANA name,
        // the empty text and a text above its bytes too.
        match &schedule.target {
            DeclaredScheduleTarget::Task { task_name, .. } => {
                name_in_bounds(found, &owner, task_name, REGISTRY_NAME_MAX_BYTES);
            }
            DeclaredScheduleTarget::Workflow { workflow_name, .. } => {
                name_in_bounds(found, &owner, workflow_name, REGISTRY_NAME_MAX_BYTES);
            }
        }
    }
}

fn repeat_problem(found: &mut Found, code: CheckProblemCode, owner: &str, name: &str) {
    found.add(code, owner, &format!("`{name}` is declared more than once"));
}

/// The `*_REPEATED` codes: a task, a workflow, a workflow version, a queue, a
/// run limit, a schedule, a signal and a published value name is declared
/// once.
pub(crate) fn repeated_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    workflow_name_problems(defs, found);
    for name in repeated(defs.tasks.iter().map(|task| task.name.as_str())) {
        repeat_problem(found, CheckProblemCode::TaskNameRepeated, "tasks", name);
    }
    let versions = repeated(
        defs.workflow_versions
            .iter()
            .map(|version| (version.workflow_name.as_str(), &version.version)),
    );
    for (name, version) in versions {
        repeat_problem(
            found,
            CheckProblemCode::WorkflowVersionListedTwice,
            "workflow versions",
            &format!("{name} version {version}"),
        );
    }
    // A client lists each queue and each run limit of its definitions once
    // for each distinct declaration, so a name listed twice has two
    // declarations with different settings.
    for name in repeated(defs.queues.iter().map(|queue| queue.name.as_str())) {
        repeat_problem(found, CheckProblemCode::QueueNameRepeated, "queues", name);
    }
    for name in repeated(defs.run_limits.iter().map(|limit| limit.name.as_str())) {
        repeat_problem(
            found,
            CheckProblemCode::RunLimitNameRepeated,
            "run limits",
            name,
        );
    }
    for name in repeated(defs.code_schedules.iter().map(|s| s.name.as_str())) {
        repeat_problem(
            found,
            CheckProblemCode::ScheduleNameRepeated,
            "schedules",
            name,
        );
    }
    scoped_repeat_problems(defs, found);
}

/// `WORKFLOW_NAME_REPEATED` for a workflow that two declarations list in one
/// form, and `WORKFLOW_FORM_MISMATCH` for a name under two forms: two
/// declarations of one name, or a version whose form is not the form of its
/// workflow. Each name is reported once for each code.
fn workflow_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let mut first_forms: HashMap<&str, WorkflowForm> = HashMap::new();
    let mut reported: HashSet<(&str, CheckProblemCode)> = HashSet::new();
    for workflow in &defs.workflows {
        let name = workflow.name.as_str();
        let Some(first_form) = first_forms.insert(name, workflow.form) else {
            continue;
        };
        let code = match first_form == workflow.form {
            true => CheckProblemCode::WorkflowNameRepeated,
            false => CheckProblemCode::WorkflowFormMismatch,
        };
        if reported.insert((name, code)) {
            found.add(
                code,
                "workflows",
                &format!(
                    "`{name}` is declared as {first_form:?} and as {:?}",
                    workflow.form
                ),
            );
        }
    }
    for version in &defs.workflow_versions {
        let name = version.workflow_name.as_str();
        let version_form = version.body.form();
        let Some(workflow_form) = first_forms.get(name) else {
            continue;
        };
        if version_form != *workflow_form
            && reported.insert((name, CheckProblemCode::WorkflowFormMismatch))
        {
            found.add(
                CheckProblemCode::WorkflowFormMismatch,
                &format!("workflow {name} version {}", version.version),
                &format!(
                    "the workflow is a {workflow_form:?} and the version is a {version_form:?}"
                ),
            );
        }
    }
}

/// Signal names of one workflow or one version, and published value names of
/// one task or one workflow, are declared once.
fn scoped_repeat_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for workflow in &defs.workflows {
        let owner = format!("workflow {}", workflow.name);
        for name in repeated(workflow.signals.iter().map(|signal| signal.name.as_str())) {
            signal_repeat_problem(found, &owner, workflow, name);
        }
        for name in repeated(workflow.published_value_names.iter().map(String::as_str)) {
            repeat_problem(
                found,
                CheckProblemCode::PublishedValueNameRepeated,
                &owner,
                name,
            );
        }
    }
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        for name in repeated(version.signals.iter().map(String::as_str)) {
            repeat_problem(found, CheckProblemCode::SignalNameRepeated, &owner, name);
        }
    }
    for task in &defs.tasks {
        let owner = format!("task {}", task.name);
        for name in repeated(task.published_value_names.iter().map(String::as_str)) {
            repeat_problem(
                found,
                CheckProblemCode::PublishedValueNameRepeated,
                &owner,
                name,
            );
        }
    }
}

/// A signal name that a workflow declares more than once: the declarations
/// give different buffer limits (`SIGNAL_BUFFER_LIMIT_CONFLICT`: the limit
/// belongs to the workflow and the signal name), or the same limit
/// (`SIGNAL_NAME_REPEATED`). Pure of everything but `found`.
fn signal_repeat_problem(found: &mut Found, owner: &str, workflow: &DeclaredWorkflow, name: &str) {
    let limits: Vec<String> = workflow
        .signals
        .iter()
        .filter(|signal| signal.name == name)
        .map(|signal| signal.buffer_limit.to_string())
        .collect();
    let differ = limits.windows(2).any(|pair| pair[0] != pair[1]);
    match differ {
        true => found.add(
            CheckProblemCode::SignalBufferLimitConflict,
            owner,
            &format!(
                "signal `{name}` is declared with the buffer limits [{}]",
                limits.join(", ")
            ),
        ),
        false => repeat_problem(found, CheckProblemCode::SignalNameRepeated, owner, name),
    }
}

/// `DEFINITION_LIST_ABOVE_MAXIMUM` for each list of a workflow version above
/// its maximum.
pub(crate) fn list_size_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        let lists: [(&str, usize); 4] = [
            ("step_definitions", version.step_definitions.len()),
            ("observed_definitions", version.observed_definitions().len()),
            ("sent_definitions", version.sent_definitions().len()),
            ("signals", version.signals.len()),
        ];
        for (list, len) in lists {
            if len > WORKFLOW_DEFINITION_LIST_MAXIMUM {
                found.add(
                    CheckProblemCode::DefinitionListAboveMaximum,
                    &owner,
                    &format!("`{list}` has {len} entries; the maximum is {WORKFLOW_DEFINITION_LIST_MAXIMUM}"),
                );
            }
        }
    }
}

/// `ERROR_CODE_TEXT_INVALID`, `ERROR_CODE_RESERVED` and `ERROR_CODE_REPEATED`
/// for the error codes of the definitions.
pub(crate) fn error_code_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for code in &defs.error_codes {
        match CustomCode::parse(code.clone()) {
            Ok(_) => {}
            Err(CustomCodeRefused::Shape(refusal)) => found.add(
                CheckProblemCode::ErrorCodeTextInvalid,
                &format!("error code {code}"),
                &refusal.to_string(),
            ),
            Err(
                refusal @ (CustomCodeRefused::BuiltInName(_) | CustomCodeRefused::ReservedName(_)),
            ) => {
                found.add(
                    CheckProblemCode::ErrorCodeReserved,
                    &format!("error code {code}"),
                    &refusal.to_string(),
                );
            }
        }
    }
    for code in repeated(defs.error_codes.iter().map(String::as_str)) {
        repeat_problem(
            found,
            CheckProblemCode::ErrorCodeRepeated,
            "error codes",
            code,
        );
    }
}
