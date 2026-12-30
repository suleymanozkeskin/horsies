//! The static rules about what the definitions name: a name that is listed,
//! a body for each definition, the reserved signal, run limit scopes, the
//! cycles of run limit waits and of end hooks, and the execution modes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::found::{repeated, Found};
use super::names::name_is_in_bounds;
use super::parse::{segment_limit, version_number};
use super::scans::body_kind_mismatch;
use crate::check::{BodyKind, CheckProblemCode, ProblemLocation};
use perennial_core_durable::host::{AppCode, WorkflowCodeKey};
use perennial_core_model::check_words::declared::{
    DeclaredDefinitions, DeclaredHookTarget, DeclaredNumber, DeclaredScheduleTarget,
    DeclaredVersionBody, DeclaredWorkflowVersion,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitScope, TaskKind, WaitTarget, WorkflowForm, RESERVED_END_REQUEST_SIGNAL,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::fn_trait::RegisteredTask;
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::refusal::{RegisteredName, TextHasNul};
use perennial_core_store::broker::registries::REGISTRY_NAME_MAX_BYTES;

/// The names that the definitions list.
struct Listed<'a> {
    tasks: HashMap<&'a str, TaskKind>,
    workflows: HashMap<&'a str, WorkflowForm>,
    versions: HashSet<(&'a str, &'a DeclaredNumber)>,
    limits: HashMap<&'a str, RunLimitScope>,
}

impl<'a> Listed<'a> {
    fn of(defs: &'a DeclaredDefinitions) -> Self {
        Self {
            tasks: defs
                .tasks
                .iter()
                .map(|task| (task.name.as_str(), task.kind()))
                .collect(),
            workflows: defs
                .workflows
                .iter()
                .map(|workflow| (workflow.name.as_str(), workflow.form))
                .collect(),
            versions: defs
                .workflow_versions
                .iter()
                .map(|version| (version.workflow_name.as_str(), &version.version))
                .collect(),
            limits: defs
                .run_limits
                .iter()
                .map(|limit| (limit.name.as_str(), limit.scope))
                .collect(),
        }
    }
}

fn not_listed(found: &mut Found, owner: &str, what: &str, name: &str, location: ProblemLocation) {
    found.add(
        CheckProblemCode::DefinitionReferencedNotListed,
        owner,
        &format!("{what} `{name}` is named and is not in the definitions"),
        location,
    );
}

/// `DEFINITION_REFERENCED_NOT_LISTED` for each name that a definition uses and
/// that the definitions do not list.
pub(crate) fn listed_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let listed = Listed::of(defs);
    task_limit_listed_problems(defs, &listed, found);
    version_listed_problems(defs, &listed, found);
    schedule_listed_problems(defs, &listed, found);
}

/// `DEFINITION_REFERENCED_NOT_LISTED` for the run limit of each task that names one.
fn task_limit_listed_problems(defs: &DeclaredDefinitions, listed: &Listed<'_>, found: &mut Found) {
    for task in &defs.tasks {
        if let Some(binding) = task.run_limit() {
            limit_listed(
                found,
                &format!("task {}", task.name),
                binding,
                listed,
                task.site.location(),
            );
        }
    }
}

/// `DEFINITION_REFERENCED_NOT_LISTED` for the names that each workflow version uses.
fn version_listed_problems(defs: &DeclaredDefinitions, listed: &Listed<'_>, found: &mut Found) {
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        let location = version.site.location();
        if !listed
            .workflows
            .contains_key(version.workflow_name.as_str())
        {
            not_listed(
                found,
                &owner,
                "workflow",
                &version.workflow_name,
                location.clone(),
            );
        }
        if let Some(binding) = &version.run_limit {
            limit_listed(found, &owner, binding, listed, location.clone());
        }
        let targets = version
            .step_definitions
            .iter()
            .chain(version.observed_definitions())
            .chain(version.sent_definitions());
        for target in targets {
            target_listed(found, &owner, target, listed, location.clone());
        }
        for hook in &version.run_hooks {
            hook_listed(found, &owner, hook, listed, location.clone());
        }
    }
}

/// `DEFINITION_REFERENCED_NOT_LISTED` for the target of each schedule.
fn schedule_listed_problems(defs: &DeclaredDefinitions, listed: &Listed<'_>, found: &mut Found) {
    for schedule in defs.code_schedules.listed() {
        let owner = format!("schedule {}", schedule.name);
        let location = schedule.site.location();
        match &schedule.target {
            DeclaredScheduleTarget::Task { task_name, .. } => task_target_listed(
                found,
                &owner,
                task_name,
                (listed, CheckProblemCode::ScheduleTargetNotQueuedTask),
                location,
            ),
            DeclaredScheduleTarget::Workflow { workflow_name, .. }
                if !listed.workflows.contains_key(workflow_name.as_str()) =>
            {
                not_listed(found, &owner, "workflow", workflow_name, location);
            }
            DeclaredScheduleTarget::Workflow {
                workflow_name,
                version,
                ..
            } if version_number(version).is_some()
                && !listed.versions.contains(&(workflow_name.as_str(), version)) =>
            {
                not_listed(
                    found,
                    &owner,
                    "workflow version",
                    &format!("{workflow_name} version {version}"),
                    location,
                );
            }
            DeclaredScheduleTarget::Workflow { .. } => {}
        }
    }
}

/// `not_queued` when the task `task_name` is a database step task, and
/// `DEFINITION_REFERENCED_NOT_LISTED` when the definitions do not list it.
fn task_target_listed(
    found: &mut Found,
    owner: &str,
    task_name: &str,
    (listed, not_queued): (&Listed<'_>, CheckProblemCode),
    location: ProblemLocation,
) {
    match listed.tasks.get(task_name) {
        None => not_listed(found, owner, "task", task_name, location),
        Some(TaskKind::DatabaseStep) => found.add(
            not_queued,
            owner,
            &format!("the target task `{task_name}` is a database step task, not a queued task"),
            location,
        ),
        Some(TaskKind::Queued) => {}
    }
}

fn limit_listed(
    found: &mut Found,
    owner: &str,
    binding: &RunLimitBinding,
    listed: &Listed<'_>,
    location: ProblemLocation,
) {
    if !listed.limits.contains_key(binding.limit_name.as_str()) {
        not_listed(found, owner, "run limit", &binding.limit_name, location);
    }
}

fn target_listed(
    found: &mut Found,
    owner: &str,
    target: &WaitTarget,
    listed: &Listed<'_>,
    location: ProblemLocation,
) {
    match target {
        WaitTarget::Task(name) if !listed.tasks.contains_key(name.as_str()) => {
            not_listed(found, owner, "task", name, location);
        }
        WaitTarget::Workflow(name) if !listed.workflows.contains_key(name.as_str()) => {
            not_listed(found, owner, "workflow", name, location);
        }
        WaitTarget::Task(_) | WaitTarget::Workflow(_) => {}
    }
}

/// `DEFINITION_REFERENCED_NOT_LISTED` for a hook whose target the definitions
/// do not list. A version number outside its bound is the parse's problem.
fn hook_listed(
    found: &mut Found,
    owner: &str,
    hook: &DeclaredHookTarget,
    listed: &Listed<'_>,
    location: ProblemLocation,
) {
    match hook {
        DeclaredHookTarget::Task { task_name, .. } => task_target_listed(
            found,
            owner,
            task_name,
            (listed, CheckProblemCode::EndHookTargetNotQueuedTask),
            location,
        ),
        DeclaredHookTarget::WorkflowVersion {
            workflow_name,
            version,
        } if version_number(version).is_some()
            && !listed.versions.contains(&(workflow_name.as_str(), version)) =>
        {
            not_listed(
                found,
                owner,
                "workflow version",
                &format!("{workflow_name} {version}"),
                location,
            );
        }
        DeclaredHookTarget::WorkflowVersion { .. } => {}
    }
}

/// `SIGNAL_NAME_RESERVED` and `SIGNAL_NOT_DECLARED`. The reserved end request
/// name is refused on a workflow of both forms.
pub(crate) fn signal_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let forms: HashMap<&str, WorkflowForm> = defs
        .workflows
        .iter()
        .map(|workflow| (workflow.name.as_str(), workflow.form))
        .collect();
    for workflow in &defs.workflows {
        let owner = format!("workflow {}", workflow.name);
        let reserved = workflow
            .signals
            .iter()
            .any(|signal| signal.name == RESERVED_END_REQUEST_SIGNAL);
        if reserved {
            found.add(
                CheckProblemCode::SignalNameReserved,
                &owner,
                &format!("`{RESERVED_END_REQUEST_SIGNAL}` is the built-in end request signal"),
                workflow.site.location(),
            );
        }
    }
    for version in &defs.workflow_versions {
        let declared: HashSet<&str> = defs
            .workflows
            .iter()
            .filter(|workflow| workflow.name == version.workflow_name)
            .flat_map(|workflow| workflow.signals.iter().map(|signal| signal.name.as_str()))
            .collect();
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        for signal in &version.signals {
            let known = declared.contains(signal.as_str());
            let form_known = forms.contains_key(version.workflow_name.as_str());
            if form_known && !known && signal != RESERVED_END_REQUEST_SIGNAL {
                found.add(
                    CheckProblemCode::SignalNotDeclared,
                    &owner,
                    &format!("the version accepts `{signal}` and its workflow does not declare it"),
                    version.site.location(),
                );
            }
        }
    }
}

/// `RUN_LIMIT_SCOPE_INVALID` and `RUN_LIMIT_KEY_ON_END_HOOK_TARGET`.
pub(crate) fn run_limit_scope_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    // A binding to a name declared more than once is not compared: the
    // repeat rule (`RUN_LIMIT_NAME_REPEATED`) names that cause, and no one
    // declaration is the limit of the binding.
    let declared_twice: HashSet<&str> =
        repeated(defs.run_limits.iter().map(|limit| limit.name.as_str()))
            .into_iter()
            .collect();
    let scopes: HashMap<&str, RunLimitScope> = defs
        .run_limits
        .iter()
        .filter(|limit| !declared_twice.contains(limit.name.as_str()))
        .map(|limit| (limit.name.as_str(), limit.scope))
        .collect();
    for limit in &defs.run_limits {
        let keyed = limit.key_field.is_some();
        let wants_key = limit.scope == RunLimitScope::InputField;
        if keyed != wants_key {
            found.add(
                CheckProblemCode::RunLimitScopeInvalid,
                &format!("run limit {}", limit.name),
                &format!(
                    "scope {:?} and key field {:?} do not fit",
                    limit.scope, limit.key_field
                ),
                limit.site.location(),
            );
        }
    }
    let bindings = defs
        .tasks
        .iter()
        .filter_map(|task| {
            task.run_limit()
                .map(|b| (format!("task {}", task.name), b, task.site.location()))
        })
        .chain(defs.workflow_versions.iter().filter_map(|version| {
            version.run_limit.as_ref().map(|binding| {
                (
                    format!(
                        "workflow {} version {}",
                        version.workflow_name, version.version
                    ),
                    binding,
                    version.site.location(),
                )
            })
        }));
    for (owner, binding, location) in bindings {
        if let Some(scope) = scopes.get(binding.limit_name.as_str()) {
            if *scope != binding.scope {
                found.add(
                    CheckProblemCode::RunLimitScopeInvalid,
                    &owner,
                    &format!(
                        "binds `{}` with scope {:?}; the limit has scope {:?}",
                        binding.limit_name, binding.scope, scope
                    ),
                    location,
                );
            }
        }
    }
    hook_target_limit_problems(defs, &scopes, found);
}

fn hook_target_limit_problems(
    defs: &DeclaredDefinitions,
    scopes: &HashMap<&str, RunLimitScope>,
    found: &mut Found,
) {
    for version in &defs.workflow_versions {
        let owner = format!(
            "workflow {} version {}",
            version.workflow_name, version.version
        );
        for hook in &version.run_hooks {
            keyed_target_problem(
                found,
                &owner,
                hook,
                hook_target_is_keyed(defs, scopes, hook),
                version.site.location(),
            );
        }
    }
}

fn keyed_target_problem(
    found: &mut Found,
    owner: &str,
    hook: &DeclaredHookTarget,
    keyed: bool,
    location: ProblemLocation,
) {
    if keyed {
        found.add(
            CheckProblemCode::RunLimitKeyOnEndHookTarget,
            owner,
            &format!(
                "the hook target {} has a run limit keyed by an input field",
                hook_text(hook)
            ),
            location,
        );
    }
}

/// The text of a hook target in a problem. Pure.
fn hook_text(hook: &DeclaredHookTarget) -> String {
    match hook {
        DeclaredHookTarget::Task { task_name, .. } => format!("task `{task_name}`"),
        DeclaredHookTarget::WorkflowVersion {
            workflow_name,
            version,
        } => format!("workflow `{workflow_name}` version {version}"),
    }
}

/// Whether the run limit of the target of `hook` is keyed by a field of the
/// input of its run. Pure.
fn hook_target_is_keyed(
    defs: &DeclaredDefinitions,
    scopes: &HashMap<&str, RunLimitScope>,
    hook: &DeclaredHookTarget,
) -> bool {
    let keyed = |binding: Option<&RunLimitBinding>| {
        binding
            .and_then(|binding| scopes.get(binding.limit_name.as_str()))
            .is_some_and(|scope| *scope == RunLimitScope::InputField)
    };
    match hook {
        DeclaredHookTarget::Task { task_name, .. } => defs
            .tasks
            .iter()
            .any(|task| &task.name == task_name && keyed(task.run_limit())),
        DeclaredHookTarget::WorkflowVersion {
            workflow_name,
            version,
        } => defs.workflow_versions.iter().any(|candidate| {
            &candidate.workflow_name == workflow_name
                && candidate.version == *version
                && keyed(candidate.run_limit.as_ref())
        }),
    }
}

/// The rules that apply to each end hook of a step or a node: its target is
/// listed, and its target has no run limit keyed by an input field.
pub(super) struct NodeHookRules<'a> {
    defs: &'a DeclaredDefinitions,
    listed: Listed<'a>,
    scopes: HashMap<&'a str, RunLimitScope>,
}

impl<'a> NodeHookRules<'a> {
    pub(super) fn of(defs: &'a DeclaredDefinitions) -> Self {
        Self {
            defs,
            listed: Listed::of(defs),
            scopes: defs
                .run_limits
                .iter()
                .map(|limit| (limit.name.as_str(), limit.scope))
                .collect(),
        }
    }

    /// Adds `DEFINITION_REFERENCED_NOT_LISTED` and
    /// `RUN_LIMIT_KEY_ON_END_HOOK_TARGET` for `hook`.
    pub(super) fn check(
        &self,
        found: &mut Found,
        owner: &str,
        hook: &DeclaredHookTarget,
        location: ProblemLocation,
    ) {
        hook_listed(found, owner, hook, &self.listed, location.clone());
        let keyed = hook_target_is_keyed(self.defs, &self.scopes, hook);
        keyed_target_problem(found, owner, hook, keyed, location);
    }
}

/// The nodes that lie on a cycle of `edges`, or between cycles; none when the
/// graph has no cycle. The pruning rounds are bounded by the node count. Pure.
fn cyclic_nodes<N: Ord + Clone>(
    nodes: &BTreeSet<N>,
    edges: &BTreeMap<N, BTreeSet<N>>,
) -> BTreeSet<N> {
    let mut left: BTreeSet<N> = nodes.clone();
    for _round in 0..=nodes.len() {
        let before = left.len();
        let with_in: BTreeSet<N> = left
            .iter()
            .flat_map(|node| edges.get(node).into_iter().flatten())
            .filter(|target| left.contains(*target))
            .cloned()
            .collect();
        let with_out: BTreeSet<N> = left
            .iter()
            .filter(|node| {
                edges
                    .get(*node)
                    .is_some_and(|targets| targets.iter().any(|target| left.contains(target)))
            })
            .cloned()
            .collect();
        left = left
            .intersection(&with_in)
            .cloned()
            .collect::<BTreeSet<N>>()
            .intersection(&with_out)
            .cloned()
            .collect();
        if left.len() == before {
            break;
        }
    }
    left
}

/// `END_HOOK_CYCLE`: a workflow version whose run hooks lead back to it.
pub(crate) fn end_hook_cycle_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let nodes: BTreeSet<(String, DeclaredNumber)> = defs
        .workflow_versions
        .iter()
        .map(|version| (version.workflow_name.clone(), version.version.clone()))
        .collect();
    let mut edges: BTreeMap<(String, DeclaredNumber), BTreeSet<(String, DeclaredNumber)>> =
        BTreeMap::new();
    for version in &defs.workflow_versions {
        let from = (version.workflow_name.clone(), version.version.clone());
        for hook in &version.run_hooks {
            if let DeclaredHookTarget::WorkflowVersion {
                workflow_name,
                version,
            } = hook
            {
                edges
                    .entry(from.clone())
                    .or_default()
                    .insert((workflow_name.clone(), version.clone()));
            }
        }
    }
    for (name, version) in cyclic_nodes(&nodes, &edges) {
        let site = defs
            .workflow_version(&name, &version)
            .map_or(&defs.site, |candidate| &candidate.site);
        found.add(
            CheckProblemCode::EndHookCycle,
            &format!("workflow {name} version {version}"),
            "its run hooks lead back to it",
            site.location(),
        );
    }
}

/// Whether `family` runs a task or a workflow wake-up of `mode`.
fn mode_supported(family: ClientFamily, mode: ExecutionMode, wake_up: bool) -> bool {
    match (family, mode, wake_up) {
        (ClientFamily::TypeScript, ExecutionMode::SharedThread, true) => false,
        (
            ClientFamily::Python | ClientFamily::Rust | ClientFamily::TypeScript,
            ExecutionMode::Isolated | ExecutionMode::SharedAsync | ExecutionMode::SharedThread,
            _,
        ) => true,
    }
}

/// `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT` and
/// `EXECUTION_MODE_BODY_KIND_MISMATCH`.
pub(crate) fn execution_mode_problems(
    defs: &DeclaredDefinitions,
    code: &AppCode,
    family: ClientFamily,
    found: &mut Found,
) {
    for task in &defs.tasks {
        let owner = format!("task {}", task.name);
        let Some(mode) = task.execution_mode() else {
            continue;
        };
        if !mode_supported(family, mode, false) {
            found.add(
                CheckProblemCode::ExecutionModeNotSupportedByClient,
                &owner,
                &format!("the {} client does not run {mode:?} tasks", family.as_str()),
                task.site.location(),
            );
        }
        if let Some(body) = code.tasks().get(&task.name) {
            body_kind_problem(found, &owner, mode, body, task.site.location());
        }
    }
    for version in &defs.workflow_versions {
        if !mode_supported(family, version.execution_mode, true) {
            found.add(
                CheckProblemCode::ExecutionModeNotSupportedByClient,
                &format!(
                    "workflow {} version {}",
                    version.workflow_name, version.version
                ),
                &format!(
                    "the {} client does not run {:?} wake-ups",
                    family.as_str(),
                    version.execution_mode
                ),
                version.site.location(),
            );
        }
    }
}

fn body_kind_problem(
    found: &mut Found,
    owner: &str,
    mode: ExecutionMode,
    body: &RegisteredTask,
    location: ProblemLocation,
) {
    let kind = match body {
        RegisteredTask::Async { .. } => BodyKind::Async,
        RegisteredTask::Blocking { .. } => BodyKind::Blocking,
    };
    if let Some(detail) = body_kind_mismatch(mode, kind) {
        found.add(
            CheckProblemCode::ExecutionModeBodyKindMismatch,
            owner,
            detail,
            location,
        );
    }
}

/// The key of the code of `version`, or none when the code registry cannot
/// hold its body: a name, a version number or the segment limit of a durable
/// function outside its bound. A client registers no body under such a key,
/// and the rule of that bound reports the cause once.
fn version_key(version: &DeclaredWorkflowVersion) -> Option<WorkflowCodeKey> {
    if let DeclaredVersionBody::DurableFunction {
        segment_limit: limit,
        ..
    } = &version.body
    {
        segment_limit(limit)?;
    }
    Some(WorkflowCodeKey {
        name: RegisteredName::new(version.workflow_name.clone()).ok()?,
        version: WorkflowVersionNumber::new(version_number(&version.version)?).ok()?,
    })
}

/// `IMPLEMENTATION_NOT_LISTED` and `DEFINITION_NOT_LISTED`: each definition has
/// a body, and each body has a definition.
pub(crate) fn implementation_problems(
    defs: &DeclaredDefinitions,
    code: &AppCode,
    found: &mut Found,
) {
    for task in &defs.tasks {
        // A client registers no body under a name that the names rule
        // refuses (`NAME_INVALID`, `NAME_TEXT_INVALID`), so such a task is not
        // compared.
        if !name_is_in_bounds(&task.name, REGISTRY_NAME_MAX_BYTES)
            || TextHasNul::check(&task.name).is_err()
        {
            continue;
        }
        let has_body = match task.kind() {
            TaskKind::Queued => code.tasks().contains(&task.name),
            TaskKind::DatabaseStep => RegisteredName::new(task.name.clone())
                .ok()
                .is_some_and(|name| code.database_step(&name).is_some()),
        };
        if !has_body {
            found.add(
                CheckProblemCode::ImplementationNotListed,
                &format!("task {}", task.name),
                "the definition has no body",
                task.site.location(),
            );
        }
    }
    for version in &defs.workflow_versions {
        let declared = defs
            .workflows
            .iter()
            .any(|workflow| workflow.name == version.workflow_name);
        // A client registers the body of a version in the form of the
        // version; a version whose form is not the form of its workflow is
        // `WORKFLOW_FORM_MISMATCH` alone.
        let has_body = match (declared, version_key(version), version.body.form()) {
            (true, Some(key), WorkflowForm::Graph) => {
                code.workflows().graph_builder(&key).is_some()
            }
            (true, Some(key), WorkflowForm::DurableFunction) => {
                code.workflows().durable_body(&key).is_some()
            }
            (false, _, _) | (_, None, _) => true,
        };
        if !has_body {
            found.add(
                CheckProblemCode::ImplementationNotListed,
                &format!(
                    "workflow {} version {}",
                    version.workflow_name, version.version
                ),
                "the definition has no body or builder",
                version.site.location(),
            );
        }
    }
    body_without_definition_problems(defs, code, found);
}

fn body_without_definition_problems(defs: &DeclaredDefinitions, code: &AppCode, found: &mut Found) {
    let task_names: HashSet<&str> = defs.tasks.iter().map(|task| task.name.as_str()).collect();
    let mut bodies: Vec<&str> = code.tasks().task_names().collect();
    bodies.extend(code.database_step_names().map(RegisteredName::as_str));
    bodies.sort_unstable();
    for name in bodies {
        if !task_names.contains(name) {
            found.add(
                CheckProblemCode::DefinitionNotListed,
                &format!("task {name}"),
                "the body has no definition in the definitions",
                defs.site.location(),
            );
        }
    }
    let versions: HashSet<(&str, &DeclaredNumber)> = defs
        .workflow_versions
        .iter()
        .map(|version| (version.workflow_name.as_str(), &version.version))
        .collect();
    for (name, version) in code.workflows().registered_versions() {
        if !versions.contains(&(name, &DeclaredNumber::from(version))) {
            found.add(
                CheckProblemCode::DefinitionNotListed,
                &format!("workflow {name} version {version}"),
                "the body or builder has no definition in the definitions",
                defs.site.location(),
            );
        }
    }
}
