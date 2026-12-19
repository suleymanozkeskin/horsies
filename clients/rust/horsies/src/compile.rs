//! The definitions of the app as the core's registration data and code.
//!
//! `compile` is pure: it reads the registry and makes fresh registration data, fresh code parts (the bodies are made
//! again for each call) and the problems that only this client can find. The core's `check_client` / `check_definitions`
//! finds the rest.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use horsies_core::check::{
    BuiltBlueprint, CHECK_INPUT_LIST_MAXIMUM, CheckProblem, CheckProblemCode as CoreCheckCode,
    CheckSeverity as CoreSeverity, CheckSubject, ClientCheckCode, ClientCheckProblem,
    RetryCodeDeclaration, RetryDeclaration, TaskCheckDeclaration,
};
use horsies_core::definitions::{
    AppDefinitions, ClusterCapDeclaration, ClusterSettingsDeclaration, CodeScheduleDeclaration,
    DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds, DeclaredRetry,
    DeclaredTaskOptions, EndHookDeadline, ExecutionMode, HookTargetSpec, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, RetryCodeScope, RunLimitBinding, RunLimitDeclaration,
    RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec, SegmentStepLimit, SignalDeclaration,
    TaskDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use horsies_core::host::{
    AppCodeParts, DatabaseStepBody, GraphNodeKind, StoredValueOwner, StoredValueTypeCheck,
    TaskRegistry, WorkflowCode, WorkflowCodeKey, WorkflowVersionNumber,
};
use horsies_core::refusal::RegisteredName;

use crate::client::{ChildProcessStart, Cluster, ValueCodec};
use crate::definitions::{Cap, ExecutionKind, OnStopRequest, Retention, WhenFull};
use crate::reasons::CallName;
use crate::registry::{
    CodeScheduleEntry, DatabaseStepEntry, EndHookTargetData, Registry, RetryData, RetryPolicy,
    RunLimitData, ScheduleTargetKind, ScopeData, TaskEntry, WaitTargetData, WorkflowKindEntry,
};

/// The definitions of an app, made for the core.
pub(crate) struct Compiled {
    pub(crate) definitions: AppDefinitions,
    pub(crate) parts: AppCodeParts,
    pub(crate) task_checks: Vec<TaskCheckDeclaration>,
    pub(crate) blueprints: Vec<BuiltBlueprint>,
    /// Definitions that the core cannot receive because they do not convert to its data (a value out of bound, a name
    /// repeated). They are listed by this client beside the problems of the core.
    pub(crate) refusals: Vec<CheckProblem>,
    /// The problems that only this client finds.
    pub(crate) client_problems: Vec<ClientCheckProblem>,
}

fn problem(code: CoreCheckCode, subject: &str, detail: impl AsRef<str>) -> CheckProblem {
    CheckProblem::new(code, CoreSeverity::Problem, subject, detail.as_ref())
}

fn execution_mode_of(kind: ExecutionKind) -> ExecutionMode {
    match kind {
        ExecutionKind::Isolated => ExecutionMode::Isolated,
        ExecutionKind::SharedAsync => ExecutionMode::SharedAsync,
        ExecutionKind::SharedThread => ExecutionMode::SharedThread,
    }
}

fn micros(subject: &str, field: &str, duration: Duration, problems: &mut Vec<CheckProblem>) -> u64 {
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        problems.push(problem(
            CoreCheckCode::DurationNotWholeMicroseconds,
            subject,
            format!("{field} has a part below one microsecond"),
        ));
    }
    u64::try_from(duration.as_micros()).unwrap_or_else(|_| {
        problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            subject,
            format!("{field} is above 64 bits of microseconds"),
        ));
        u64::MAX
    })
}

fn retry_texts(retry: &RetryData) -> Vec<String> {
    let mut texts: Vec<String> = retry
        .on_errors
        .iter()
        .map(|text| (*text).to_owned())
        .collect();
    for code in &retry.on_built_in {
        texts.push(code.text().to_owned());
    }
    texts
}

fn declared_retry(retry: &RetryData) -> DeclaredRetry {
    match &retry.policy {
        RetryPolicy::NoRetry => DeclaredRetry::NoRetry,
        RetryPolicy::Fixed {
            max_attempts,
            delay,
            jitter_pct,
        } => DeclaredRetry::Fixed {
            intervals: vec![*delay],
            max_attempts: i64::from(*max_attempts),
            jitter_percent: crate::link::narrowed::<_, u8>("compile.rs", *jitter_pct),
            retry_for: retry_texts(retry),
        },
        RetryPolicy::Exponential {
            max_attempts,
            base,
            max_delay,
            jitter_pct,
        } => DeclaredRetry::Exponential {
            base: *base,
            max_attempts: i64::from(*max_attempts),
            jitter_percent: crate::link::narrowed::<_, u8>("compile.rs", *jitter_pct),
            max_delay: DeclaredMaxDelay::Duration(*max_delay),
            retry_for: retry_texts(retry),
        },
    }
}

/// The retry of the options of a task. A policy whose attempt count is out of
/// its bound is left out of the options: the core check names that cause from
/// the task check (`VALUE_OUT_OF_BOUND`, `retries_of_attempts`) and refuses the
/// program, so these options are never registered, and the cause is named
/// once.
fn options_retry(retry: &RetryData) -> DeclaredRetry {
    let max_attempts = match retry.policy {
        RetryPolicy::NoRetry => return DeclaredRetry::NoRetry,
        RetryPolicy::Fixed { max_attempts, .. } | RetryPolicy::Exponential { max_attempts, .. } => {
            max_attempts
        }
    };
    match horsies_core::definitions::retries_of_attempts(i64::from(max_attempts)) {
        Ok(_retries) => declared_retry(retry),
        Err(_named_by_the_check) => DeclaredRetry::NoRetry,
    }
}

fn retry_declaration(retry: &RetryData) -> RetryDeclaration {
    match retry.policy {
        RetryPolicy::NoRetry => RetryDeclaration::NoRetry,
        RetryPolicy::Fixed { max_attempts, .. } | RetryPolicy::Exponential { max_attempts, .. } => {
            let mut codes: Vec<RetryCodeDeclaration> = retry
                .on_errors
                .iter()
                .map(|text| RetryCodeDeclaration::Declared((*text).to_owned()))
                .collect();
            for code in &retry.on_built_in {
                codes.push(RetryCodeDeclaration::BuiltIn(
                    crate::mirror::built_in_code_to_core(*code),
                ));
            }
            RetryDeclaration::RetryOn {
                codes,
                max_attempts: i64::from(max_attempts),
            }
        }
    }
}

fn retention_kind(
    subject: &str,
    retention: Retention,
    problems: &mut Vec<CheckProblem>,
) -> RetentionKind {
    match retention.period_days() {
        None => RetentionKind::Forever,
        Some(days) => match i16::try_from(days) {
            Ok(days) if (1..=18_250).contains(&days) => RetentionKind::Period { days },
            Ok(_) | Err(_) => {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    subject,
                    format!("retention of {days} days is outside 1 to 18,250"),
                ));
                RetentionKind::Forever
            }
        },
    }
}

fn scope_of(scope: &ScopeData) -> (RunLimitScope, Option<String>) {
    match scope {
        ScopeData::WholeLimit => (RunLimitScope::WholeLimit, None),
        ScopeData::InputField { field, .. } => {
            (RunLimitScope::InputField, Some((*field).to_owned()))
        }
        ScopeData::CreatingRun => (RunLimitScope::CreatingRun, None),
    }
}

fn binding_of(limit: &RunLimitData) -> RunLimitBinding {
    let (scope, _) = scope_of(&limit.scope);
    RunLimitBinding {
        limit_name: limit.name.to_owned(),
        scope,
    }
}

fn collect_run_limit(
    limit: &RunLimitData,
    seen: &mut Vec<RunLimitDeclaration>,
    problems: &mut Vec<CheckProblem>,
) {
    let (scope, key_field) = scope_of(&limit.scope);
    let initial_max_open = i32::try_from(limit.initial_max_open).unwrap_or_else(|_| {
        problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            limit.name,
            format!(
                "initial_max_open {} is outside signed 32-bit range",
                limit.initial_max_open
            ),
        ));
        i32::MAX
    });
    let declaration = RunLimitDeclaration {
        name: limit.name.to_owned(),
        initial_max_open,
        place_reuse_after: limit.place_reuse_delay,
        when_full: match limit.when_full {
            WhenFull::Wait => RunLimitWhenFull::Wait,
            WhenFull::Refuse => RunLimitWhenFull::Refuse,
        },
        key_field,
        scope,
    };
    if let Some(existing) = seen.iter().find(|entry| entry.name == declaration.name) {
        if existing != &declaration {
            problems.push(problem(
                CoreCheckCode::RunLimitDefinitionConflict,
                limit.name,
                "two definitions declare the same run limit name with different settings",
            ));
        }
    } else {
        seen.push(declaration);
    }
}

fn push_unique_error_codes(error_codes: &mut Vec<String>, codes: &[&'static str]) {
    for code in codes {
        if !error_codes.iter().any(|seen| seen == code) {
            error_codes.push((*code).to_owned());
        }
    }
}

fn task_declaration(
    entry: &TaskEntry,
    problems: &mut Vec<CheckProblem>,
) -> Option<TaskDeclaration> {
    let spec = &entry.spec;
    let execution_mode = execution_mode_of(spec.execution.kind);
    let timeout = micros(entry.name, "the timeout", spec.timeout, problems);
    let cancel_grace = match (
        spec.execution.kind,
        spec.execution.on_stop_request,
        spec.execution.cancel_grace,
    ) {
        (ExecutionKind::Isolated, OnStopRequest::LeaveToBody, _) => DeclaredMicroseconds::NotSet,
        (_, _, Some(grace)) => {
            DeclaredMicroseconds::Set(micros(entry.name, "the cancel grace", grace, problems))
        }
        (_, _, None) => DeclaredMicroseconds::NotSet,
    };
    let mut allowed_retry_codes: Vec<String> = entry
        .error_codes
        .iter()
        .map(|code| (*code).to_owned())
        .collect();
    for code in &spec.retry.on_built_in {
        allowed_retry_codes.push(code.text().to_owned());
    }
    let options = DeclaredTaskOptions {
        task_name: entry.name.to_owned(),
        queue: spec.execution.queue.name().to_owned(),
        execution: execution_mode,
        timeout_micros: DeclaredMicroseconds::Set(timeout),
        cancel_grace_micros: cancel_grace,
        retry: options_retry(&spec.retry),
        retry_codes: RetryCodeScope::Declared(allowed_retry_codes),
    };
    let options = match TaskOptionsSpec::of_declared(options) {
        Ok(options) => options,
        Err(refusals) => {
            for refusal in refusals {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    entry.name,
                    format!("{refusal:?}"),
                ));
            }
            return None;
        }
    };
    Some(TaskDeclaration {
        name: entry.name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: spec.execution.queue.name().to_owned(),
            execution_mode,
            run_limit: spec.run_limit.as_ref().map(binding_of),
        },
        options,
        published_value_names: spec
            .published
            .iter()
            .map(|name| (*name).to_owned())
            .collect(),
    })
}

fn database_step_declaration(
    entry: &DatabaseStepEntry,
    problems: &mut Vec<CheckProblem>,
) -> Option<TaskDeclaration> {
    let timeout_micros = micros(entry.name, "the timeout", entry.spec.timeout, problems);
    let retry = entry
        .spec
        .retry
        .as_ref()
        .map_or(DeclaredRetry::NoRetry, options_retry);
    let mut allowed_retry_codes: Vec<String> = entry
        .error_codes
        .iter()
        .map(|code| (*code).to_owned())
        .collect();
    if let Some(retry_spec) = &entry.spec.retry {
        for code in &retry_spec.on_built_in {
            allowed_retry_codes.push(code.text().to_owned());
        }
    }
    let declared = DeclaredDatabaseStepOptions {
        task_name: entry.name.to_owned(),
        timeout_micros,
        retry,
        retry_codes: RetryCodeScope::Declared(allowed_retry_codes),
    };
    let options = match TaskOptionsSpec::of_declared_database_step(declared) {
        Ok(options) => options,
        Err(refusals) => {
            for refusal in refusals {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    entry.name,
                    format!("{refusal:?}"),
                ));
            }
            return None;
        }
    };
    Some(TaskDeclaration {
        name: entry.name.to_owned(),
        placement: TaskPlacement::DatabaseStep,
        options,
        published_value_names: Vec::new(),
    })
}

fn hook_target_spec(
    owner: &str,
    hook: &EndHookTargetData,
    problems: &mut Vec<CheckProblem>,
) -> HookTargetSpec {
    match hook {
        EndHookTargetData::Task { name, deadline } => HookTargetSpec::Task {
            task_name: (*name).to_owned(),
            deadline: match deadline {
                Some(duration) => EndHookDeadline::AfterEnd(*duration),
                None => EndHookDeadline::NoDeadline,
            },
        },
        EndHookTargetData::Workflow { name, version } => {
            let version_i16 = i16::try_from(*version).unwrap_or_else(|_| {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    owner,
                    format!("end hook workflow version {version} is outside 1..=32,767"),
                ));
                i16::MAX
            });
            HookTargetSpec::WorkflowVersion {
                workflow_name: (*name).to_owned(),
                version: version_i16,
            }
        }
    }
}

fn wait_target_of(target: WaitTargetData) -> WaitTarget {
    match target {
        WaitTargetData::Task(name) => WaitTarget::Task(name.to_owned()),
        WaitTargetData::Workflow(name) => WaitTarget::Workflow(name.to_owned()),
    }
}

/// The queue problems that only the Rust host sees: a cap of zero and a queue
/// name that is declared with conflicting settings. The priority bound is the
/// core rule over `AppDefinitions::queues`.
fn check_queues(registry: &Registry, problems: &mut Vec<CheckProblem>) {
    let mut seen: BTreeMap<&'static str, (u8, Option<u32>)> = BTreeMap::new();
    let mut check_one = |queue: crate::definitions::Queue| {
        let name = queue.name();
        let priority = queue.priority();
        let cap = queue.cap_limit();
        let subject = format!("queue {name}");
        if cap == Some(0) {
            problems.push(problem(
                CoreCheckCode::ValueOutOfBound,
                &subject,
                "queue cap is 0; a cap is at least 1",
            ));
        }
        if let Some(&(prev_prio, prev_cap)) = seen.get(name) {
            if prev_prio != priority || prev_cap != cap {
                problems.push(problem(
                    CoreCheckCode::QueueNameRepeated,
                    &subject,
                    format!(
                        "queue `{name}` is declared with conflicting settings \
                         (priority {prev_prio} / cap {prev_cap:?} vs priority {priority} / cap {cap:?})"
                    ),
                ));
            }
        } else {
            seen.insert(name, (priority, cap));
        }
    };
    for entry in &registry.tasks {
        check_one(entry.spec.execution.queue);
    }
    for entry in &registry.workflows {
        check_one(entry.execution().queue);
    }
}

fn push_unique_wait_target(targets: &mut Vec<WaitTarget>, target: WaitTarget) {
    if !targets.contains(&target) {
        targets.push(target);
    }
}

/// The step targets of a durable function: the tasks and children that its body names at a call site
/// (`#[horsies::workflow]` writes them), its `waits_on`, and, for a kind of call that the body makes without naming
/// its target, every definition of that kind. A step to any other definition is refused at run time.
fn durable_step_targets(
    registry: &Registry,
    entry: &crate::registry::WorkflowEntry,
) -> Vec<WaitTarget> {
    use crate::definitions::UnnamedTargets;
    let mut targets: Vec<WaitTarget> = Vec::new();
    for target in entry
        .body_targets()
        .iter()
        .chain(entry.waits_on())
        .copied()
        .map(wait_target_of)
    {
        push_unique_wait_target(&mut targets, target);
    }
    let (unnamed_tasks, unnamed_children) = entry.body_unnamed();
    if unnamed_tasks == UnnamedTargets::Some {
        for task in &registry.tasks {
            push_unique_wait_target(&mut targets, WaitTarget::Task(task.name.to_owned()));
        }
        for db_step in &registry.database_steps {
            push_unique_wait_target(&mut targets, WaitTarget::Task(db_step.name.to_owned()));
        }
    }
    if unnamed_children == UnnamedTargets::Some {
        for workflow in registry.workflows.iter().filter(|wf| wf.name != entry.name) {
            push_unique_wait_target(&mut targets, WaitTarget::Workflow(workflow.name.to_owned()));
        }
    }
    targets
}

fn compile_workflows(
    registry: &Registry,
    specs: &Arc<crate::registry::CallSpecs>,
    core_codec: &Arc<dyn horsies_core::values::ValueCodec>,
    run_limits: &mut Vec<RunLimitDeclaration>,
    error_codes: &mut Vec<String>,
    workflow_code: &mut WorkflowCode,
    value_types: &mut BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>>,
    blueprints: &mut Vec<BuiltBlueprint>,
    problems: &mut Vec<CheckProblem>,
    client_problems: &mut Vec<ClientCheckProblem>,
) -> (Vec<WorkflowDeclaration>, Vec<WorkflowVersionDeclaration>) {
    let entries = &registry.workflows;
    let mut workflows: Vec<WorkflowDeclaration> = Vec::new();
    let mut workflow_versions: Vec<WorkflowVersionDeclaration> = Vec::new();

    for entry in entries {
        let form = match &entry.kind {
            WorkflowKindEntry::Durable { .. } => WorkflowForm::DurableFunction,
            WorkflowKindEntry::Graph { .. } => WorkflowForm::Graph,
        };
        let owner = format!("workflow {} version {}", entry.name, entry.version);
        if let Some(limit) = entry.run_limit() {
            collect_run_limit(limit, run_limits, problems);
        }

        // Check per-version duplicate signal and published names.
        let mut version_signals: HashSet<&'static str> = HashSet::new();
        for signal in entry.signals() {
            if !version_signals.insert(signal.name) {
                problems.push(problem(
                    CoreCheckCode::SignalNameRepeated,
                    &owner,
                    format!("signal `{}` is declared twice on this version", signal.name),
                ));
            }
        }
        let mut version_published: HashSet<&'static str> = HashSet::new();
        for name in entry.published() {
            if !version_published.insert(*name) {
                problems.push(problem(
                    CoreCheckCode::PublishedValueNameRepeated,
                    &owner,
                    format!("published value `{name}` is declared twice on this version"),
                ));
            }
        }

        // Merge into the parent WorkflowDeclaration.
        if let Some(wf) = workflows.iter_mut().find(|wf| wf.name == entry.name) {
            if wf.form != form {
                problems.push(problem(
                    CoreCheckCode::WorkflowFormMismatch,
                    entry.name,
                    "both a durable function and a graph are declared under this workflow name",
                ));
            }
            for signal in entry.signals() {
                let limit = i32::try_from(signal.buffer_limit).unwrap_or_else(|_| {
                    problems.push(problem(
                        CoreCheckCode::ValueOutOfBound,
                        &owner,
                        format!("signal `{}` buffer_limit is out of range", signal.name),
                    ));
                    i32::MAX
                });
                if let Some(existing) = wf.signals.iter().find(|s| s.name == signal.name) {
                    if existing.buffer_limit != limit {
                        problems.push(problem(
                            CoreCheckCode::SignalBufferLimitConflict,
                            &owner,
                            format!(
                                "signal `{}` has buffer_limit {} here and {} on another version",
                                signal.name, limit, existing.buffer_limit
                            ),
                        ));
                    }
                } else {
                    wf.signals.push(SignalDeclaration {
                        name: signal.name.to_owned(),
                        buffer_limit: limit,
                    });
                }
            }
            for name in entry.published() {
                if !wf.published_value_names.iter().any(|seen| seen == name) {
                    wf.published_value_names.push((*name).to_owned());
                }
            }
        } else {
            let signals = entry
                .signals()
                .iter()
                .map(|signal| {
                    let buffer_limit = i32::try_from(signal.buffer_limit).unwrap_or_else(|_| {
                        problems.push(problem(
                            CoreCheckCode::ValueOutOfBound,
                            &owner,
                            format!("signal `{}` buffer_limit is out of range", signal.name),
                        ));
                        i32::MAX
                    });
                    SignalDeclaration {
                        name: signal.name.to_owned(),
                        buffer_limit,
                    }
                })
                .collect();
            let published_value_names = entry
                .published()
                .iter()
                .map(|name| (*name).to_owned())
                .collect();
            workflows.push(WorkflowDeclaration {
                name: entry.name.to_owned(),
                form,
                signals,
                published_value_names,
            });
        }

        let version_i16 = match i16::try_from(entry.version) {
            Ok(v) if v >= 1 => v,
            _ => {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    &owner,
                    format!("workflow version {} is outside 1..=32,767", entry.version),
                ));
                entry.version.min(i16::MAX as u16) as i16
            }
        };

        let mut graph_step_targets: Vec<WaitTarget> = Vec::new();
        let body = match &entry.kind {
            WorkflowKindEntry::Durable {
                spec,
                error_codes: wf_errors,
                body,
                ..
            } => {
                push_unique_error_codes(error_codes, wf_errors);
                let segment_limit = match SegmentStepLimit::new(spec.max_steps_per_segment) {
                    Ok(limit) => limit,
                    Err(err) => {
                        problems.push(problem(
                            CoreCheckCode::ValueOutOfBound,
                            &owner,
                            err.to_string(),
                        ));
                        match SegmentStepLimit::new(1_000) {
                            Ok(default_limit) => default_limit,
                            Err(_) => unreachable!("1_000 is always within segment step limit"),
                        }
                    }
                };
                if let (Ok(reg_name), Ok(ver_num)) = (
                    RegisteredName::new(entry.name.to_owned()),
                    WorkflowVersionNumber::new(version_i16),
                ) {
                    let key = WorkflowCodeKey {
                        name: reg_name.clone(),
                        version: ver_num,
                    };
                    let _ = workflow_code.register_durable(
                        key,
                        segment_limit,
                        (body)(Arc::clone(specs), Arc::clone(core_codec)),
                    );
                    value_types.insert(
                        StoredValueOwner::WorkflowInput {
                            name: reg_name.clone(),
                            version: ver_num,
                        },
                        Arc::clone(&entry.input_type_check),
                    );
                    value_types.insert(
                        StoredValueOwner::WorkflowOutcome {
                            name: reg_name,
                            version: ver_num,
                        },
                        Arc::clone(&entry.outcome_type_check),
                    );
                }
                let observed_definitions: Vec<WaitTarget> = entry
                    .waits_on()
                    .iter()
                    .copied()
                    .map(wait_target_of)
                    .collect();
                WorkflowVersionBody::DurableFunction {
                    segment_limit,
                    observed_definitions,
                    sent_definitions: Vec::new(),
                }
            }
            WorkflowKindEntry::Graph {
                spec,
                builder,
                build_check,
            } => {
                if spec.check_inputs.len() > CHECK_INPUT_LIST_MAXIMUM {
                    problems.push(problem(
                        CoreCheckCode::ValueOutOfBound,
                        &owner,
                        format!(
                            "check_inputs has {} items, above the maximum of {CHECK_INPUT_LIST_MAXIMUM}",
                            spec.check_inputs.len()
                        ),
                    ));
                }
                for (index, input) in spec
                    .check_inputs
                    .iter()
                    .enumerate()
                    .take(CHECK_INPUT_LIST_MAXIMUM)
                {
                    let Ok(position) = u16::try_from(index) else {
                        break;
                    };
                    let check_input_subject = CheckSubject::CheckInput {
                        name: entry.name.to_owned(),
                        version: version_i16,
                        index: position,
                    };
                    match input {
                        Err(cause) => {
                            client_problems.push(ClientCheckProblem::new(
                                ClientCheckCode::GraphCheckInputDoesNotEncode,
                                check_input_subject,
                                &format!("does not encode as JSON: {cause}"),
                            ));
                        }
                        Ok(plain) => {
                            let mut stored = Vec::with_capacity(1 + plain.len());
                            stored.push(0x00);
                            stored.extend_from_slice(plain);
                            let ctx = horsies_core::host::GraphBuildContext {
                                workflow_run_id: uuid::Uuid::nil(),
                                root_workflow_run_id: uuid::Uuid::nil(),
                                parent_workflow_run_id: None,
                                workflow_name: entry.name.to_owned(),
                                version: version_i16,
                                origin: horsies_core::host::WorkflowRunOrigin::SentByCaller,
                                root_origin: horsies_core::host::WorkflowRunOrigin::SentByCaller,
                                depth: 0,
                                plain_input: Some(plain.clone()),
                                stored_input: stored.clone(),
                            };
                            match (build_check)(specs, &ctx) {
                                Ok(blueprint) => {
                                    for node in &blueprint.nodes {
                                        match &node.kind {
                                            GraphNodeKind::Task(task_node) => {
                                                push_unique_wait_target(
                                                    &mut graph_step_targets,
                                                    WaitTarget::Task(task_node.task_name.clone()),
                                                );
                                            }
                                            GraphNodeKind::ChildWorkflow(child_node) => {
                                                push_unique_wait_target(
                                                    &mut graph_step_targets,
                                                    WaitTarget::Workflow(
                                                        child_node.workflow_name.clone(),
                                                    ),
                                                );
                                            }
                                            GraphNodeKind::Sleep(_)
                                            | GraphNodeKind::SignalWait(_)
                                            | GraphNodeKind::Join => {}
                                        }
                                    }
                                    blueprints.push(BuiltBlueprint {
                                        workflow_name: entry.name.to_owned(),
                                        version: version_i16,
                                        check_input: stored,
                                        blueprint,
                                    });
                                }
                                Err(failure) => {
                                    client_problems.push(ClientCheckProblem::new(
                                        ClientCheckCode::GraphBuilderRaisedOnCheckInput,
                                        check_input_subject,
                                        &format!("failed to build: {failure}"),
                                    ));
                                }
                            }
                        }
                    }
                }
                if let (Ok(reg_name), Ok(ver_num)) = (
                    RegisteredName::new(entry.name.to_owned()),
                    WorkflowVersionNumber::new(version_i16),
                ) {
                    let key = WorkflowCodeKey {
                        name: reg_name.clone(),
                        version: ver_num,
                    };
                    let _ = workflow_code.register_graph(&key, (builder)(Arc::clone(specs)));
                    value_types.insert(
                        StoredValueOwner::WorkflowInput {
                            name: reg_name.clone(),
                            version: ver_num,
                        },
                        Arc::clone(&entry.input_type_check),
                    );
                    value_types.insert(
                        StoredValueOwner::WorkflowOutcome {
                            name: reg_name,
                            version: ver_num,
                        },
                        Arc::clone(&entry.outcome_type_check),
                    );
                }
                WorkflowVersionBody::Graph
            }
        };

        let execution = entry.execution();
        let run_hooks = entry
            .end_hooks()
            .iter()
            .map(|hook| hook_target_spec(&owner, hook, problems))
            .collect();
        let step_definitions = match &entry.kind {
            WorkflowKindEntry::Durable { .. } => durable_step_targets(registry, entry),
            WorkflowKindEntry::Graph { .. } => {
                for target in entry.waits_on().iter().copied().map(wait_target_of) {
                    push_unique_wait_target(&mut graph_step_targets, target);
                }
                graph_step_targets
            }
        };
        let signals = entry.signals().iter().map(|s| s.name.to_owned()).collect();
        workflow_versions.push(WorkflowVersionDeclaration {
            workflow_name: entry.name.to_owned(),
            version: version_i16,
            wake_up_queue: execution.queue.name().to_owned(),
            wake_up_priority: i16::from(execution.queue.priority()),
            execution_mode: execution_mode_of(execution.kind),
            run_limit: entry.run_limit().map(binding_of),
            run_deadline: match entry.deadline() {
                Some(duration) => WorkflowRunDeadline::AfterDue(duration),
                None => WorkflowRunDeadline::NoDeadline,
            },
            body,
            run_hooks,
            step_definitions,
            signals,
        });
    }

    (workflows, workflow_versions)
}

fn compile_code_schedule(
    entry: &CodeScheduleEntry,
    registry: &Registry,
    problems: &mut Vec<CheckProblem>,
    client_problems: &mut Vec<ClientCheckProblem>,
) -> Option<CodeScheduleDeclaration> {
    let subject = format!("schedule {}", entry.name);
    if !entry.target.forbidden_options.is_empty() {
        problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            &subject,
            format!(
                "schedule target call sets option(s) refused on schedules: {}",
                entry.target.forbidden_options.join(", ")
            ),
        ));
    }
    let input = match &entry.target.input {
        Ok(bytes) => bytes.clone(),
        Err(cause) => {
            client_problems.push(ClientCheckProblem::new(
                ClientCheckCode::ScheduleInputDoesNotFit,
                CheckSubject::Schedule {
                    name: entry.name.to_owned(),
                },
                &format!("schedule input does not encode as JSON: {cause}"),
            ));
            return None;
        }
    };
    let pattern = match entry.pattern.parse_core(CallName::Parse) {
        Ok(pattern) => pattern,
        Err(invalid) => {
            problems.push(problem(
                CoreCheckCode::ValueOutOfBound,
                &subject,
                format!("invalid schedule pattern: {}", invalid.detail),
            ));
            return None;
        }
    };
    let catch_up = i32::try_from(entry.catch_up).unwrap_or_else(|_| {
        problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            &subject,
            format!("catch_up {} is outside 1..=2,147,483,647", entry.catch_up),
        ));
        i32::MAX
    });
    let target = match entry.target.kind {
        ScheduleTargetKind::Task => {
            let retention = entry
                .retention
                .or_else(|| registry.task(entry.target.name).map(|e| e.spec.retention))
                .unwrap_or_else(Retention::forever);
            let retention = retention_kind(&subject, retention, problems);
            ScheduleTargetSpec::Task {
                task_name: entry.target.name.to_owned(),
                priority: entry.priority.map(i16::from),
                deadline_after: entry.deadline_after,
                retention,
            }
        }
        ScheduleTargetKind::Workflow => {
            if entry.deadline_after.is_some() {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    &subject,
                    "deadline_after is refused on workflow schedule targets",
                ));
            }
            if entry.priority.is_some() {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    &subject,
                    "priority is refused on workflow schedule targets",
                ));
            }
            let version_u16 = entry.target.workflow_version.unwrap_or(1);
            let version = i16::try_from(version_u16).unwrap_or_else(|_| {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    &subject,
                    format!("workflow version {version_u16} is outside 1..=32,767"),
                ));
                i16::MAX
            });
            let retention = entry
                .retention
                .or_else(|| {
                    registry
                        .workflow(entry.target.name, version_u16)
                        .map(|e| e.retention())
                })
                .unwrap_or_else(Retention::forever);
            let retention = retention_kind(&subject, retention, problems);
            ScheduleTargetSpec::Workflow {
                workflow_name: entry.target.name.to_owned(),
                version,
                retention,
            }
        }
    };
    Some(CodeScheduleDeclaration {
        name: entry.name.to_owned(),
        target,
        pattern,
        time_zone: entry.timezone.name().to_owned(),
        catch_up,
        input,
    })
}

fn push_retention_class(
    classes: &mut Vec<RetentionClassDeclaration>,
    family: RetentionFamily,
    kind: RetentionKind,
) {
    let class = RetentionClassDeclaration { family, kind };
    if !classes.contains(&class) {
        classes.push(class);
    }
}

fn retention_classes(
    registry: &Registry,
    code_schedules: &[CodeScheduleDeclaration],
    problems: &mut Vec<CheckProblem>,
) -> Vec<RetentionClassDeclaration> {
    let mut classes: Vec<RetentionClassDeclaration> = Vec::new();
    for entry in &registry.tasks {
        let kind = retention_kind(entry.name, entry.spec.retention, problems);
        push_retention_class(&mut classes, RetentionFamily::Task, kind);
    }
    for entry in &registry.workflows {
        let kind = retention_kind(entry.name, entry.retention(), problems);
        push_retention_class(&mut classes, RetentionFamily::Workflow, kind);
    }
    for schedule in code_schedules {
        let class = schedule.retention_class();
        push_retention_class(&mut classes, class.family, class.kind);
    }
    classes
}

fn cluster_settings(
    cluster: &Cluster,
    problems: &mut Vec<CheckProblem>,
) -> ClusterSettingsDeclaration {
    const DAY: u64 = 24 * 60 * 60;
    let days = |field: &str, duration: Duration, problems: &mut Vec<CheckProblem>| -> i16 {
        let whole = duration.subsec_nanos() == 0 && duration.as_secs().is_multiple_of(DAY);
        match (whole, i16::try_from(duration.as_secs() / DAY)) {
            (true, Ok(days)) => days,
            (_, _) => {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    field,
                    "a whole number of days (as 16 bits) is required",
                ));
                1
            }
        }
    };
    ClusterSettingsDeclaration {
        stored_value_limit: crate::link::narrowed::<_, i64>(
            "compile.rs",
            cluster.stored_value_limit_bytes,
        ),
        cluster_cap: match cluster.cluster_cap {
            Cap::Unlimited => None,
            Cap::AtMost(limit) => Some(ClusterCapDeclaration {
                limit: crate::link::narrowed::<_, i32>("compile.rs", limit),
                stripes: None,
            }),
        },
        worker_snapshot_days: days(
            "cluster.worker_snapshots",
            cluster.worker_snapshots,
            problems,
        ),
        incident_record_days: days(
            "cluster.incident_records",
            cluster.incident_records,
            problems,
        ),
        request_record_days: days("cluster.repeat_records", cluster.repeat_records, problems),
        batches_at_once: crate::link::narrowed::<_, i32>("compile.rs", cluster.batches_at_once),
        lock_entries_for_other_apps: cluster.lock_entries_for_other_apps,
    }
}

/// Makes the registration data and the code parts of `registry`, under the cluster settings `cluster`,
/// optional value codec `codec`, and optional child start hook `child_start`.
pub(crate) fn compile(
    registry: &Registry,
    cluster: &Cluster,
    codec: Option<&Arc<dyn ValueCodec>>,
    child_start: Option<&ChildProcessStart>,
) -> Compiled {
    let mut problems: Vec<CheckProblem> = Vec::new();
    let mut client_problems: Vec<ClientCheckProblem> = Vec::new();
    let mut tasks = Vec::new();
    let mut task_option_texts: std::collections::HashMap<&'static str, String> =
        std::collections::HashMap::new();
    let mut db_step_option_texts: std::collections::HashMap<&'static str, String> =
        std::collections::HashMap::new();
    let mut registered = TaskRegistry::new();
    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    let mut value_types: BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>> =
        BTreeMap::new();
    let mut task_checks = Vec::new();
    let mut error_codes: Vec<String> = Vec::new();
    let mut run_limits: Vec<RunLimitDeclaration> = Vec::new();

    check_queues(registry, &mut problems);

    for entry in &registry.tasks {
        if let Some(limit) = &entry.spec.run_limit {
            collect_run_limit(limit, &mut run_limits, &mut problems);
        }
        if let Some(declaration) = task_declaration(entry, &mut problems) {
            if let Ok(text) = String::from_utf8(declaration.options.encoded.clone()) {
                task_option_texts.insert(entry.name, text);
            }
            tasks.push(declaration);
        }
    }
    for entry in &registry.database_steps {
        if let Some(declaration) = database_step_declaration(entry, &mut problems) {
            if let Ok(text) = String::from_utf8(declaration.options.encoded.clone()) {
                db_step_option_texts.insert(entry.name, text);
            }
            tasks.push(declaration);
        }
    }

    let stored_value_limit = usize::try_from(cluster.stored_value_limit_bytes)
        .unwrap_or(horsies_core::values::STORED_VALUE_MAXIMUM);
    let specs = Arc::new(registry.call_specs_with(
        &task_option_texts,
        &db_step_option_texts,
        stored_value_limit,
    ));
    let core_codec = crate::bodies::core_codec_of(codec);

    for entry in &registry.tasks {
        if registered
            .register(entry.name, (entry.body)(Arc::clone(&specs)))
            .is_err()
        {
            problems.push(problem(
                CoreCheckCode::TaskNameRepeated,
                entry.name,
                "the task name is defined twice",
            ));
        }
        if let Ok(reg_name) = RegisteredName::new(entry.name.to_owned()) {
            value_types.insert(
                StoredValueOwner::TaskInput(reg_name.clone()),
                Arc::clone(&entry.input_type_check),
            );
            value_types.insert(
                StoredValueOwner::TaskOutcome(reg_name),
                Arc::clone(&entry.outcome_type_check),
            );
        }
        push_unique_error_codes(&mut error_codes, entry.error_codes);
        task_checks.push(TaskCheckDeclaration {
            task_name: entry.name.to_owned(),
            timeout: entry.spec.timeout,
            declared_error_codes: entry
                .error_codes
                .iter()
                .map(|code| (*code).to_owned())
                .collect(),
            retry: retry_declaration(&entry.spec.retry),
        });
    }

    for entry in &registry.database_steps {
        if let Ok(reg_name) = RegisteredName::new(entry.name.to_owned()) {
            if database_steps
                .insert(reg_name.clone(), (entry.body)(Arc::clone(&specs)))
                .is_some()
            {
                problems.push(problem(
                    CoreCheckCode::TaskNameRepeated,
                    entry.name,
                    "the database step task name is defined twice",
                ));
            }
            value_types.insert(
                StoredValueOwner::TaskInput(reg_name.clone()),
                Arc::clone(&entry.input_type_check),
            );
            value_types.insert(
                StoredValueOwner::TaskOutcome(reg_name),
                Arc::clone(&entry.outcome_type_check),
            );
        }
        push_unique_error_codes(&mut error_codes, entry.error_codes);
        let retry_decl = entry
            .spec
            .retry
            .as_ref()
            .map_or(RetryDeclaration::NoRetry, retry_declaration);
        task_checks.push(TaskCheckDeclaration {
            task_name: entry.name.to_owned(),
            timeout: entry.spec.timeout,
            declared_error_codes: entry
                .error_codes
                .iter()
                .map(|code| (*code).to_owned())
                .collect(),
            retry: retry_decl,
        });
    }

    let mut workflow_code = WorkflowCode::new();
    let mut blueprints = Vec::new();
    let (workflows, workflow_versions) = compile_workflows(
        registry,
        &specs,
        &core_codec,
        &mut run_limits,
        &mut error_codes,
        &mut workflow_code,
        &mut value_types,
        &mut blueprints,
        &mut problems,
        &mut client_problems,
    );

    let mut code_schedules = Vec::new();
    for entry in &registry.schedules {
        if let Some(schedule) =
            compile_code_schedule(entry, registry, &mut problems, &mut client_problems)
        {
            code_schedules.push(schedule);
        }
    }

    let retention_classes = retention_classes(registry, &code_schedules, &mut problems);
    let definitions = AppDefinitions {
        queues: registry.queues().iter().map(queue_declaration).collect(),
        retention_classes,
        error_codes,
        run_limits,
        tasks,
        workflows,
        workflow_versions,
        code_schedules,
        cluster_settings: cluster_settings(cluster, &mut problems),
    };
    let parts = AppCodeParts {
        tasks: registered,
        database_steps,
        workflows: workflow_code,
        value_types,
        child_start: crate::bodies::child_start_hook_of(child_start),
        codec: crate::bodies::app_codec_of(codec),
    };
    Compiled {
        definitions,
        parts,
        task_checks,
        blueprints,
        refusals: problems,
        client_problems,
    }
}

/// The queue declaration of a queue of the definitions.
pub(crate) fn queue_declaration(
    queue: &crate::definitions::Queue,
) -> horsies_core::definitions::QueueDeclaration {
    horsies_core::definitions::QueueDeclaration {
        name: queue.name().to_owned(),
        priority: i16::from(queue.priority()),
        permit_limit: queue
            .cap_limit()
            .map(|limit| crate::link::narrowed::<_, i32>("compile.rs", limit)),
        stripe_count: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A length with a part below one millisecond keeps every microsecond,
    /// and a part below one microsecond is a check problem with its own code.
    #[test]
    fn a_length_is_whole_microseconds() {
        let mut problems = Vec::new();
        assert_eq!(
            micros(
                "t",
                "the timeout",
                Duration::from_micros(1_000_500),
                &mut problems
            ),
            1_000_500
        );
        assert!(problems.is_empty(), "{problems:?}");

        micros("t", "the timeout", Duration::new(1, 1_500), &mut problems);
        assert_eq!(problems.len(), 1);
        assert_eq!(
            problems[0].code,
            CoreCheckCode::DurationNotWholeMicroseconds
        );
    }

    /// A length above 64 bits of microseconds is a check problem of its own.
    #[test]
    fn a_length_above_64_bits_of_microseconds_is_a_check_problem() {
        let mut problems = Vec::new();
        micros(
            "t",
            "the timeout",
            Duration::from_secs(u64::MAX),
            &mut problems,
        );
        assert!(
            problems
                .iter()
                .any(|problem| problem.code == CoreCheckCode::ValueOutOfBound)
        );
    }
}
