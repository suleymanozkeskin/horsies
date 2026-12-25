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
use crate::check::declared::{
    DeclaredCodeSchedules, DeclaredDefinitions, DeclaredScheduleTarget, DeclaredSignal,
    DeclaredVersionBody, DeclaredWorkflow, DeclaredWorkflowVersion,
};
use crate::check::{
    CheckProblemCode, DefinitionSite, DEFINITION_LIST_MAXIMUM, GRAPH_CHECK_INPUT_MAXIMUM,
};
use crate::core::task::error::{CustomCode, CustomCodeRefused};
use crate::refusal::TextHasNul;
use crate::workflow_engine::signals::MatchKeyRule;

/// `true` when `name` is 1 to `maximum` bytes. Pure.
pub(super) const fn name_is_in_bounds(name: &str, maximum: usize) -> bool {
    !name.is_empty() && name.len() <= maximum
}

/// Adds `NAME_INVALID` when `name` is empty or above `maximum` bytes, and
/// `NAME_TEXT_INVALID` when it has a NUL character, which PostgreSQL stores in
/// no text.
pub(super) fn name_in_bounds(
    found: &mut Found,
    owner: &str,
    name: &str,
    maximum: usize,
    site: &DefinitionSite,
) {
    if !name_is_in_bounds(name, maximum) {
        found.add(
            CheckProblemCode::NameInvalid,
            owner,
            &format!(
                "a name is 1 to {maximum} bytes; the name `{name}` has {} bytes",
                name.len()
            ),
            site.location(),
        );
    } else if let Err(refused) = TextHasNul::check(name) {
        found.add(
            CheckProblemCode::NameTextInvalid,
            owner,
            &refused.to_string(),
            site.location(),
        );
    }
}

/// `NAME_INVALID` or `NAME_TEXT_INVALID` for each name of the definitions that is outside its bound.
pub(crate) fn name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    queue_name_problems(defs, found);
    task_name_problems(defs, found);
    workflow_definition_name_problems(defs, found);
    version_name_problems(defs, found);
    run_limit_name_problems(defs, found);
    schedule_name_problems(defs, found);
}

/// `NAME_INVALID` for each queue name outside its bound.
fn queue_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    // A queue name is judged once, on the queue that the definitions
    // declare: every queue that a task or a version names is declared.
    for queue in &defs.queues {
        let owner = format!("queue {}", queue.name);
        name_in_bounds(
            found,
            &owner,
            &queue.name,
            QUEUE_NAME_MAX_BYTES,
            &queue.site,
        );
    }
}

/// `NAME_INVALID` for each task name and each of its published value names.
fn task_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for task in &defs.tasks {
        let owner = format!("task {}", task.name);
        name_in_bounds(
            found,
            &owner,
            &task.name,
            REGISTRY_NAME_MAX_BYTES,
            &task.site,
        );
        for value in &task.published_values {
            name_in_bounds(
                found,
                &owner,
                &value.name,
                REGISTRY_NAME_MAX_BYTES,
                &value.site,
            );
        }
    }
}

/// `NAME_INVALID` for each workflow name, its signal names and its published value names.
fn workflow_definition_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for workflow in &defs.workflows {
        let owner = format!("workflow {}", workflow.name);
        name_in_bounds(
            found,
            &owner,
            &workflow.name,
            REGISTRY_NAME_MAX_BYTES,
            &workflow.site,
        );
        for signal in &workflow.signals {
            name_in_bounds(
                found,
                &owner,
                &signal.name,
                REGISTRY_NAME_MAX_BYTES,
                &signal.site,
            );
        }
        for value in &workflow.published_values {
            name_in_bounds(
                found,
                &owner,
                &value.name,
                REGISTRY_NAME_MAX_BYTES,
                &value.site,
            );
        }
    }
}

/// `NAME_INVALID` for each workflow version signal name and each of its listed target names.
fn version_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        for signal in &version.signals {
            name_in_bounds(
                found,
                &owner,
                signal,
                REGISTRY_NAME_MAX_BYTES,
                &version.site,
            );
        }
        let targets = version
            .step_definitions
            .iter()
            .chain(version.observed_definitions())
            .chain(version.sent_definitions());
        for target in targets {
            name_in_bounds(
                found,
                &owner,
                target.name(),
                REGISTRY_NAME_MAX_BYTES,
                &version.site,
            );
        }
    }
}

/// `NAME_INVALID` for each run limit name and its keying field name.
fn run_limit_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for limit in &defs.run_limits {
        let owner = format!("run limit {}", limit.name);
        name_in_bounds(
            found,
            &owner,
            &limit.name,
            REGISTRY_NAME_MAX_BYTES,
            &limit.site,
        );
        if let Some(field) = &limit.key_field {
            name_in_bounds(found, &owner, field, REGISTRY_NAME_MAX_BYTES, &limit.site);
        }
    }
}

fn schedule_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    if let DeclaredCodeSchedules::Set(set) = &defs.code_schedules {
        let owner = format!("schedule set {}", set.name);
        name_in_bounds(found, &owner, &set.name, REGISTRY_NAME_MAX_BYTES, &set.site);
    }
    for schedule in defs.code_schedules.listed() {
        let owner = format!("schedule {}", schedule.name);
        name_in_bounds(
            found,
            &owner,
            &schedule.name,
            REGISTRY_NAME_MAX_BYTES,
            &schedule.site,
        );
        // The pattern rule of `parse` reports a text the core cannot parse; this rule
        // judges the stored form of a pattern that parsed. It can be longer than the
        // declared text, and the registration refuses the same form.
        if let Ok(pattern) =
            crate::worker::scheduler::calculator::parse_schedule_pattern(&schedule.pattern_text)
        {
            if let Err(cause) =
                crate::worker::scheduler::calculator::canonical_pattern_text(&pattern)
            {
                found.add(
                    cause.check_code(),
                    &owner,
                    &format!("the stored form of the pattern is refused: {cause}"),
                    schedule.site.location(),
                );
            }
        }
        // The time zone is not a name of the registry: `TIME_ZONE_UNKNOWN`
        // (the rule of the values) owns every text that is not an IANA name,
        // the empty text and a text above its bytes too.
        match &schedule.target {
            DeclaredScheduleTarget::Task { task_name, .. } => {
                name_in_bounds(
                    found,
                    &owner,
                    task_name,
                    REGISTRY_NAME_MAX_BYTES,
                    &schedule.site,
                );
            }
            DeclaredScheduleTarget::Workflow { workflow_name, .. } => {
                name_in_bounds(
                    found,
                    &owner,
                    workflow_name,
                    REGISTRY_NAME_MAX_BYTES,
                    &schedule.site,
                );
            }
        }
    }
}

fn repeat_problem(
    found: &mut Found,
    code: CheckProblemCode,
    owner: &str,
    name: &str,
    site: &DefinitionSite,
) {
    found.add(
        code,
        owner,
        &format!("`{name}` is declared more than once"),
        site.location(),
    );
}

/// The `*_REPEATED` codes: a task, a workflow, a workflow version, a queue, a
/// run limit, a schedule, a signal and a published value name is declared
/// once.
pub(crate) fn repeated_name_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    workflow_name_problems(defs, found);
    task_name_repeated_problems(defs, found);
    version_repeated_problems(defs, found);
    // A client lists each queue and each run limit of its definitions once
    // for each distinct declaration, so a name listed twice has two
    // declarations with different settings.
    queue_repeated_problems(defs, found);
    run_limit_repeated_problems(defs, found);
    schedule_repeated_problems(defs, found);
    scoped_repeat_problems(defs, found);
}

/// `TASK_NAME_REPEATED` for each task name declared more than once.
fn task_name_repeated_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for name in repeated(defs.tasks.iter().map(|task| task.name.as_str())) {
        let site = defs
            .tasks
            .iter()
            .rev()
            .find(|task| task.name == name)
            .map_or(&defs.site, |task| &task.site);
        repeat_problem(
            found,
            CheckProblemCode::TaskNameRepeated,
            "tasks",
            name,
            site,
        );
    }
}

/// `WORKFLOW_VERSION_LISTED_TWICE` for each workflow version declared more than once.
fn version_repeated_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let versions = repeated(
        defs.workflow_versions
            .iter()
            .map(|version| (version.workflow_name.as_str(), &version.version)),
    );
    for (name, version) in versions {
        let site = defs
            .workflow_versions
            .iter()
            .rev()
            .find(|candidate| candidate.workflow_name == name && candidate.version == *version)
            .map_or(&defs.site, |candidate| &candidate.site);
        repeat_problem(
            found,
            CheckProblemCode::WorkflowVersionListedTwice,
            "workflow versions",
            &format!("{name} version {version}"),
            site,
        );
    }
}

/// `QUEUE_NAME_REPEATED` for each queue name declared more than once.
fn queue_repeated_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for name in repeated(defs.queues.iter().map(|queue| queue.name.as_str())) {
        let site = defs
            .queues
            .iter()
            .rev()
            .find(|queue| queue.name == name)
            .map_or(&defs.site, |queue| &queue.site);
        repeat_problem(
            found,
            CheckProblemCode::QueueNameRepeated,
            "queues",
            name,
            site,
        );
    }
}

/// `RUN_LIMIT_NAME_REPEATED` for each run limit name declared more than once.
fn run_limit_repeated_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for name in repeated(defs.run_limits.iter().map(|limit| limit.name.as_str())) {
        let site = defs
            .run_limits
            .iter()
            .rev()
            .find(|limit| limit.name == name)
            .map_or(&defs.site, |limit| &limit.site);
        repeat_problem(
            found,
            CheckProblemCode::RunLimitNameRepeated,
            "run limits",
            name,
            site,
        );
    }
}

/// `SCHEDULE_NAME_REPEATED` for each schedule name declared more than once.
fn schedule_repeated_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for name in repeated(defs.code_schedules.listed().iter().map(|s| s.name.as_str())) {
        let site = defs
            .code_schedules
            .listed()
            .iter()
            .rev()
            .find(|schedule| schedule.name == name)
            .map_or(&defs.site, |schedule| &schedule.site);
        repeat_problem(
            found,
            CheckProblemCode::ScheduleNameRepeated,
            "schedules",
            name,
            site,
        );
    }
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
                workflow.site.location(),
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
                version.site.location(),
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
        for name in repeated(
            workflow
                .published_values
                .iter()
                .map(|value| value.name.as_str()),
        ) {
            let site = workflow
                .published_values
                .iter()
                .rev()
                .find(|value| value.name == name)
                .map_or(&workflow.site, |value| &value.site);
            repeat_problem(
                found,
                CheckProblemCode::PublishedValueNameRepeated,
                &owner,
                name,
                site,
            );
        }
    }
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        for name in repeated(version.signals.iter().map(String::as_str)) {
            repeat_problem(
                found,
                CheckProblemCode::SignalNameRepeated,
                &owner,
                name,
                &version.site,
            );
        }
    }
    for task in &defs.tasks {
        let owner = format!("task {}", task.name);
        for name in repeated(
            task.published_values
                .iter()
                .map(|value| value.name.as_str()),
        ) {
            let site = task
                .published_values
                .iter()
                .rev()
                .find(|value| value.name == name)
                .map_or(&task.site, |value| &value.site);
            repeat_problem(
                found,
                CheckProblemCode::PublishedValueNameRepeated,
                &owner,
                name,
                site,
            );
        }
    }
}

/// A signal name that a workflow declares more than once. The buffer limit and
/// the match key rule belong to the workflow and the signal name, so each fact
/// in which the declarations differ is one problem
/// (`SIGNAL_BUFFER_LIMIT_CONFLICT`, `SIGNAL_MATCH_KEY_RULE_CONFLICT`); equal
/// declarations are `SIGNAL_NAME_REPEATED`. Pure of everything but `found`.
fn signal_repeat_problem(found: &mut Found, owner: &str, workflow: &DeclaredWorkflow, name: &str) {
    let declared: Vec<&DeclaredSignal> = workflow
        .signals
        .iter()
        .filter(|signal| signal.name == name)
        .collect();
    let site = declared
        .last()
        .map_or(&workflow.site, |signal| &signal.site);
    let limits: Vec<String> = declared
        .iter()
        .map(|signal| signal.buffer_limit.to_string())
        .collect();
    let rules: Vec<&str> = declared
        .iter()
        .map(|signal| match_key_rule_word(signal.match_key_rule))
        .collect();
    let limits_differ = limits.windows(2).any(|pair| pair[0] != pair[1]);
    let rules_differ = rules.windows(2).any(|pair| pair[0] != pair[1]);
    if limits_differ {
        found.add(
            CheckProblemCode::SignalBufferLimitConflict,
            owner,
            &format!(
                "signal `{name}` is declared with the buffer limits [{}]",
                limits.join(", ")
            ),
            site.location(),
        );
    }
    if rules_differ {
        found.add(
            CheckProblemCode::SignalMatchKeyRuleConflict,
            owner,
            &format!(
                "signal `{name}` is declared with the match key rules [{}]",
                rules.join(", ")
            ),
            site.location(),
        );
    }
    if !limits_differ && !rules_differ {
        repeat_problem(
            found,
            CheckProblemCode::SignalNameRepeated,
            owner,
            name,
            site,
        );
    }
}

/// The word of a match key rule, as the declarations of the clients write it. Pure.
const fn match_key_rule_word(rule: MatchKeyRule) -> &'static str {
    match rule {
        MatchKeyRule::NotTaken => "NOT_TAKEN",
        MatchKeyRule::Required => "REQUIRED",
    }
}

/// `DEFINITION_LIST_ABOVE_MAXIMUM` for each list of the definitions above
/// [`DEFINITION_LIST_MAXIMUM`].
fn definition_list_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let lists: [(&str, usize); 3] = [
        ("tasks", defs.tasks.len()),
        ("workflows", defs.workflow_versions.len()),
        ("schedules", defs.code_schedules.listed().len()),
    ];
    for (list, len) in lists {
        if len > DEFINITION_LIST_MAXIMUM {
            found.add(
                CheckProblemCode::DefinitionListAboveMaximum,
                "definitions",
                &format!("`{list}` has {len} entries; the maximum is {DEFINITION_LIST_MAXIMUM}"),
                defs.site.location(),
            );
        }
    }
}

/// The problem of the number of check inputs of a graph version:
/// `VALUE_OUT_OF_BOUND` for none, because `check` then never runs the builder,
/// and `DEFINITION_LIST_ABOVE_MAXIMUM` above [`GRAPH_CHECK_INPUT_MAXIMUM`].
fn check_input_count_problem(version: &DeclaredWorkflowVersion, owner: &str, found: &mut Found) {
    let DeclaredVersionBody::Graph { check_input_count } = version.body else {
        return;
    };
    let (code, detail) = match check_input_count {
        1..=GRAPH_CHECK_INPUT_MAXIMUM => return,
        0 => (
            CheckProblemCode::ValueOutOfBound,
            format!(
                "`check_inputs` has no entry, so `check` never builds the graph; a graph has 1 to \
                 {GRAPH_CHECK_INPUT_MAXIMUM}"
            ),
        ),
        above => (
            CheckProblemCode::DefinitionListAboveMaximum,
            format!(
                "`check_inputs` has {above} entries; the maximum is {GRAPH_CHECK_INPUT_MAXIMUM}"
            ),
        ),
    };
    found.add(code, owner, &detail, version.site.location());
}

/// The problems of the lists of the definitions: a list of `Definitions` or of
/// a workflow version above its maximum, and the check inputs of a graph.
pub(crate) fn list_size_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    definition_list_problems(defs, found);
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        check_input_count_problem(version, &owner, found);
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
                    defs.site.location(),
                );
            }
        }
    }
}

/// `ERROR_CODE_TEXT_INVALID`, `ERROR_CODE_RESERVED` and `ERROR_CODE_REPEATED`
/// for the error codes of the definitions. A client lists a code twice only
/// when two errors of one definition have it: two definitions can each declare
/// the code, because a reader knows the definition of the run.
pub(crate) fn error_code_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for code in &defs.error_codes {
        match CustomCode::parse(code.code.clone()) {
            Ok(_) => {}
            Err(CustomCodeRefused::Shape(refusal)) => found.add(
                CheckProblemCode::ErrorCodeTextInvalid,
                &format!("error code {}", code.code),
                &refusal.to_string(),
                code.site.location(),
            ),
            Err(
                refusal @ (CustomCodeRefused::BuiltInName(_) | CustomCodeRefused::ReservedName(_)),
            ) => {
                found.add(
                    CheckProblemCode::ErrorCodeReserved,
                    &format!("error code {}", code.code),
                    &refusal.to_string(),
                    code.site.location(),
                );
            }
        }
    }
    for code in repeated(defs.error_codes.iter().map(|code| code.code.as_str())) {
        let site = defs
            .error_codes
            .iter()
            .rev()
            .find(|candidate| candidate.code == code)
            .map_or(&defs.site, |candidate| &candidate.site);
        repeat_problem(
            found,
            CheckProblemCode::ErrorCodeRepeated,
            "error codes",
            code,
            site,
        );
    }
}
