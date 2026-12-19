//! The definitions of the app as the core's declared definitions and code.
//!
//! `compile` is pure: it reads the registry and makes fresh declared definitions, fresh code parts (the bodies are made
//! again for each call) and the problems that only this client can find. Every number crosses as this client declares
//! it ([`DeclaredNumber`]); the core's `check_client` / `check_definitions` reads each number against its bound, owns
//! every refusal of a task's options, and finds the rest.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use horsies_core::check::{
    BuiltBlueprint, CHECK_INPUT_LIST_MAXIMUM, CheckProblem, CheckProblemCode as CoreCheckCode,
    CheckSeverity as CoreSeverity, CheckSubject, ClientCheckCode, ClientCheckProblem,
    DeclaredBackoff, DeclaredCancelGrace, DeclaredClusterCap, DeclaredClusterSettings,
    DeclaredCodeSchedule, DeclaredDefinitions, DeclaredHookDeadline, DeclaredHookTarget,
    DeclaredMaxDelayMicros, DeclaredNumber, DeclaredQueue, DeclaredQueueCap, DeclaredRetention,
    DeclaredRetentionClass, DeclaredRunDeadline, DeclaredRunLimit, DeclaredScheduleTarget,
    DeclaredSignal, DeclaredStripes, DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry,
    DeclaredVersionBody, DeclaredWorkflow, DeclaredWorkflowVersion, RetryCodeDeclaration,
};
use horsies_core::definitions::{
    DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds, DeclaredRetry,
    DeclaredTaskOptions, ExecutionMode, RetentionFamily, RetryCodeScope, RunLimitBinding,
    RunLimitScope, RunLimitWhenFull, SegmentStepLimit, TaskOptionsSpec, WaitTarget, WorkflowForm,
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
    CallSpecs, CodeScheduleEntry, DatabaseStepEntry, EndHookTargetData, ExecutionData, Registry,
    RetryData, RetryPolicy, RunLimitData, ScheduleTargetKind, ScopeData, TaskEntry, WaitTargetData,
    WorkflowEntry, WorkflowKindEntry,
};

/// Unit factor: the seconds of one day.
const SECONDS_PER_DAY: u64 = 24 * 60 * 60;

/// The type check of each stored value of the app, by its owner.
type ValueTypes = BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>>;

/// The builder of a graph version as the check runs it on a check input.
type GraphBuildCheck = dyn Fn(
        &Arc<CallSpecs>,
        &horsies_core::host::GraphBuildContext,
    ) -> Result<horsies_core::host::GraphBlueprint, horsies_core::host::GraphBuildFailure>
    + Send
    + Sync;

/// The definitions of an app, made for the core.
pub(crate) struct Compiled {
    /// The definitions as this client declares them: the core's check reads every number against its bound.
    pub(crate) definitions: DeclaredDefinitions,
    pub(crate) parts: AppCodeParts,
    pub(crate) blueprints: Vec<BuiltBlueprint>,
    /// The problems with a code of the core that this client finds in what the core does not receive: a length with a
    /// part below one microsecond (the core receives whole microseconds), a queue or a run limit declared twice with
    /// different settings (the core receives one of them), a schedule option that the schedule's target refuses. They
    /// are listed beside the problems of the core.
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

// ---------------------------------------------------------------------------------------------------------------------
// Numbers as declared
// ---------------------------------------------------------------------------------------------------------------------

/// A whole number of this client as a declared number: the number inside the signed 64-bit range, its decimal text
/// outside it. The check reads it against the bound of its field. Pure.
fn declared_whole(value: u128) -> DeclaredNumber {
    match i64::try_from(value) {
        Ok(whole) => DeclaredNumber::Whole(whole),
        Err(_outside_64_bits) => DeclaredNumber::WholeOutside64Bits {
            text: value.to_string(),
        },
    }
}

/// The version of a workflow definition as a declared number; the check bounds it to 1 to 32,767. Pure.
fn declared_version(version: u16) -> DeclaredNumber {
    DeclaredNumber::Whole(i64::from(version))
}

/// The length `duration` of the field `field` of `subject` as a declared number of whole microseconds
/// (`Duration::as_micros`). The core receives whole microseconds, so it cannot see a part below one microsecond: that
/// part is `DURATION_NOT_WHOLE_MICROSECONDS` in `problems`, and the check reads the whole microseconds against the
/// bound of the field.
fn declared_micros(
    subject: &str,
    field: &str,
    duration: Duration,
    problems: &mut Vec<CheckProblem>,
) -> DeclaredNumber {
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        problems.push(problem(
            CoreCheckCode::DurationNotWholeMicroseconds,
            subject,
            format!("{field} has a part below one microsecond"),
        ));
    }
    declared_whole(duration.as_micros())
}

/// A retention window of the cluster as a declared number of days. A length of whole days is that number; any other
/// length is not a whole number of days, written as `<days> day(s) and <rest>`, which the check refuses with
/// `VALUE_OUT_OF_BOUND` (the bound of a window is whole days). Pure.
fn declared_days(duration: Duration) -> DeclaredNumber {
    let whole_days = duration.as_secs() / SECONDS_PER_DAY;
    let rest = Duration::new(
        duration.as_secs() % SECONDS_PER_DAY,
        duration.subsec_nanos(),
    );
    let days = match whole_days {
        1 => "1 day".to_owned(),
        count => format!("{count} days"),
    };
    match rest.is_zero() {
        true => declared_whole(u128::from(whole_days)),
        false => DeclaredNumber::NotWhole {
            text: format!("{days} and {rest:?}"),
        },
    }
}

fn declared_retention(retention: Retention) -> DeclaredRetention {
    match retention.period_days() {
        None => DeclaredRetention::Forever,
        Some(days) => DeclaredRetention::Days(DeclaredNumber::from(days)),
    }
}

fn owned_texts(texts: &[&'static str]) -> Vec<String> {
    texts.iter().map(|text| (*text).to_owned()).collect()
}

// ---------------------------------------------------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------------------------------------------------

fn retry_codes_of(retry: &RetryData) -> Vec<RetryCodeDeclaration> {
    let declared = retry
        .on_errors
        .iter()
        .map(|text| RetryCodeDeclaration::Declared((*text).to_owned()));
    let built_in = retry
        .on_built_in
        .iter()
        .map(|code| RetryCodeDeclaration::BuiltIn(crate::mirror::built_in_code_to_core(*code)));
    declared.chain(built_in).collect()
}

/// The retry policy of a task as declared: its codes, attempts, jitter and waits as given.
fn declared_retry(
    subject: &str,
    retry: &RetryData,
    problems: &mut Vec<CheckProblem>,
) -> DeclaredTaskRetry {
    let (max_attempts, jitter_pct, backoff) = match &retry.policy {
        RetryPolicy::NoRetry => return DeclaredTaskRetry::NoRetry,
        RetryPolicy::Fixed {
            max_attempts,
            delay,
            jitter_pct,
        } => (
            *max_attempts,
            *jitter_pct,
            DeclaredBackoff::Fixed {
                intervals_micros: vec![declared_micros(
                    subject,
                    "the retry delay",
                    *delay,
                    problems,
                )],
            },
        ),
        RetryPolicy::Exponential {
            max_attempts,
            base,
            max_delay,
            jitter_pct,
        } => (
            *max_attempts,
            *jitter_pct,
            DeclaredBackoff::Exponential {
                base_micros: declared_micros(subject, "the retry base", *base, problems),
                max_delay: DeclaredMaxDelayMicros::AtMost(declared_micros(
                    subject,
                    "the retry max delay",
                    *max_delay,
                    problems,
                )),
            },
        ),
    };
    DeclaredTaskRetry::RetryOn {
        codes: retry_codes_of(retry),
        max_attempts: DeclaredNumber::from(max_attempts),
        jitter_percent: DeclaredNumber::from(jitter_pct),
        backoff,
    }
}

/// The cancel grace of a queued task as declared. An isolated task whose body is left to answer a stop request names
/// none: the worker does not end it after a grace.
fn declared_cancel_grace(
    subject: &str,
    execution: &ExecutionData,
    problems: &mut Vec<CheckProblem>,
) -> DeclaredCancelGrace {
    match (
        execution.kind,
        execution.on_stop_request,
        execution.cancel_grace,
    ) {
        (ExecutionKind::Isolated, OnStopRequest::LeaveToBody, _) | (_, _, None) => {
            DeclaredCancelGrace::NotSet
        }
        (_, _, Some(grace)) => DeclaredCancelGrace::Microseconds(declared_micros(
            subject,
            "the cancel grace",
            grace,
            problems,
        )),
    }
}

fn declared_task(entry: &TaskEntry, problems: &mut Vec<CheckProblem>) -> DeclaredTask {
    let subject = format!("task {}", entry.name);
    let spec = &entry.spec;
    DeclaredTask {
        name: entry.name.to_owned(),
        placement: DeclaredTaskPlacement::Queued {
            queue_name: spec.execution.queue.name().to_owned(),
            execution_mode: execution_mode_of(spec.execution.kind),
            run_limit: spec.run_limit.as_ref().map(binding_of),
            cancel_grace: declared_cancel_grace(&subject, &spec.execution, problems),
        },
        timeout_micros: declared_micros(&subject, "the timeout", spec.timeout, problems),
        retry: declared_retry(&subject, &spec.retry, problems),
        declared_error_codes: owned_texts(entry.error_codes),
        published_value_names: owned_texts(&spec.published),
    }
}

fn declared_database_step(
    entry: &DatabaseStepEntry,
    problems: &mut Vec<CheckProblem>,
) -> DeclaredTask {
    let subject = format!("task {}", entry.name);
    DeclaredTask {
        name: entry.name.to_owned(),
        placement: DeclaredTaskPlacement::DatabaseStep,
        timeout_micros: declared_micros(&subject, "the timeout", entry.spec.timeout, problems),
        retry: match &entry.spec.retry {
            None => DeclaredTaskRetry::NoRetry,
            Some(retry) => declared_retry(&subject, retry, problems),
        },
        declared_error_codes: owned_texts(entry.error_codes),
        published_value_names: Vec::new(),
    }
}

/// `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`: a cancel grace on a blocking body of a shared child process, which runs on
/// a thread seat that cannot be cancelled. The core leaves this rule to the client, which sees the body.
fn cancel_grace_problem(entry: &TaskEntry) -> Option<ClientCheckProblem> {
    match (entry.spec.execution.kind, entry.spec.execution.cancel_grace) {
        (ExecutionKind::SharedThread, Some(_grace)) => Some(ClientCheckProblem::new(
            ClientCheckCode::CancelGraceOnBlockingSharedTask,
            CheckSubject::Task {
                name: entry.name.to_owned(),
            },
            "a blocking body on a shared child process runs on a thread seat, which cannot be cancelled: a \
             cancel grace is for an async body or an isolated task",
        )),
        (ExecutionKind::SharedThread, None)
        | (ExecutionKind::SharedAsync | ExecutionKind::Isolated, _) => None,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The stored options of a task for its inline and database steps
// ---------------------------------------------------------------------------------------------------------------------

/// A declared number in the type `T` that stores it; none when it is not whole or does not fit. Pure.
fn stored<T: TryFrom<i64>>(number: &DeclaredNumber) -> Option<T> {
    number.whole().and_then(|whole| T::try_from(whole).ok())
}

fn stored_wait(micros: &DeclaredNumber) -> Option<Duration> {
    stored::<u64>(micros).map(Duration::from_micros)
}

fn stored_grace(grace: &DeclaredCancelGrace) -> Option<DeclaredMicroseconds> {
    match grace {
        DeclaredCancelGrace::NotSet => Some(DeclaredMicroseconds::NotSet),
        DeclaredCancelGrace::Microseconds(micros) => {
            stored::<u64>(micros).map(DeclaredMicroseconds::Set)
        }
    }
}

/// The text of a retry code in the stored options. Pure.
fn retry_code_text(code: &RetryCodeDeclaration) -> String {
    match code {
        RetryCodeDeclaration::BuiltIn(built_in) => built_in.as_str().to_owned(),
        RetryCodeDeclaration::Declared(text) => text.clone(),
    }
}

/// The retry policy of a declaration with its numbers in their stored types; none when one does not fit. Pure.
fn stored_retry(retry: &DeclaredTaskRetry) -> Option<DeclaredRetry> {
    let (codes, max_attempts, jitter_percent, backoff) = match retry {
        DeclaredTaskRetry::NoRetry => return Some(DeclaredRetry::NoRetry),
        DeclaredTaskRetry::RetryOn {
            codes,
            max_attempts,
            jitter_percent,
            backoff,
        } => (codes, max_attempts, jitter_percent, backoff),
    };
    let max_attempts: i64 = stored(max_attempts)?;
    let jitter_percent: u8 = stored(jitter_percent)?;
    let retry_for: Vec<String> = codes.iter().map(retry_code_text).collect();
    match backoff {
        DeclaredBackoff::Fixed { intervals_micros } => Some(DeclaredRetry::Fixed {
            intervals: intervals_micros
                .iter()
                .map(stored_wait)
                .collect::<Option<Vec<Duration>>>()?,
            max_attempts,
            jitter_percent,
            retry_for,
        }),
        DeclaredBackoff::Exponential {
            base_micros,
            max_delay,
        } => Some(DeclaredRetry::Exponential {
            base: stored_wait(base_micros)?,
            max_attempts,
            jitter_percent,
            max_delay: match max_delay {
                DeclaredMaxDelayMicros::NoCap => DeclaredMaxDelay::NoCap,
                DeclaredMaxDelayMicros::AtMost(micros) => {
                    DeclaredMaxDelay::Duration(stored_wait(micros)?)
                }
            },
            retry_for,
        }),
    }
}

/// The stored options text of `task` that the core reads for the retry of an inline or a database step of the task.
/// It is the text that the check stores for the same declaration: the core's constructor of stored options, on the
/// numbers of the declaration in their stored types.
///
/// None when a number does not fit its stored type, or when the constructor refuses the declaration: the check refuses
/// the same declaration with its own problems (every bound of a field is inside its stored type), so the app has no
/// client and no step of the task runs. This function reports no problem. Pure.
fn step_options_text(task: &DeclaredTask) -> Option<String> {
    let timeout_micros: u64 = stored(&task.timeout_micros)?;
    let retry = stored_retry(&task.retry)?;
    let retry_codes = RetryCodeScope::Declared(task.declared_error_codes.clone());
    let options = match &task.placement {
        DeclaredTaskPlacement::Queued {
            queue_name,
            execution_mode,
            cancel_grace,
            ..
        } => TaskOptionsSpec::of_declared(DeclaredTaskOptions {
            task_name: task.name.clone(),
            queue: queue_name.clone(),
            execution: *execution_mode,
            timeout_micros: DeclaredMicroseconds::Set(timeout_micros),
            cancel_grace_micros: stored_grace(cancel_grace)?,
            retry,
            retry_codes,
        }),
        DeclaredTaskPlacement::DatabaseStep => {
            TaskOptionsSpec::of_declared_database_step(DeclaredDatabaseStepOptions {
                task_name: task.name.clone(),
                timeout_micros,
                retry,
                retry_codes,
            })
        }
    };
    // A refusal of the constructor is a problem of the check, which reads the same declaration.
    let options = options.ok()?;
    match String::from_utf8(options.encoded) {
        Ok(text) => Some(text),
        Err(cause) => crate::link::defect(
            "compile".to_owned(),
            format!(
                "the stored options of task {} are not UTF-8 text: {cause}",
                task.name
            ),
        ),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Run limits, queues and error codes
// ---------------------------------------------------------------------------------------------------------------------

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

/// Adds the run limit `limit` to `seen` once by its name. The same name with other settings is
/// `RUN_LIMIT_DEFINITION_CONFLICT`: the core receives one declaration of each name and cannot see the other.
fn collect_run_limit(
    limit: &RunLimitData,
    seen: &mut Vec<DeclaredRunLimit>,
    problems: &mut Vec<CheckProblem>,
) {
    let (scope, key_field) = scope_of(&limit.scope);
    let declaration = DeclaredRunLimit {
        name: limit.name.to_owned(),
        initial_max_open: DeclaredNumber::from(limit.initial_max_open),
        place_reuse_after_micros: limit.place_reuse_delay.map(DeclaredNumber::microseconds_of),
        when_full: match limit.when_full {
            WhenFull::Wait => RunLimitWhenFull::Wait,
            WhenFull::Refuse => RunLimitWhenFull::Refuse,
        },
        key_field,
        scope,
    };
    match seen.iter().find(|entry| entry.name == declaration.name) {
        Some(existing) if existing != &declaration => problems.push(problem(
            CoreCheckCode::RunLimitDefinitionConflict,
            limit.name,
            "two definitions declare the same run limit name with different settings",
        )),
        Some(_same) => {}
        None => seen.push(declaration),
    }
}

fn push_unique_error_codes(error_codes: &mut Vec<String>, codes: &[&'static str]) {
    for code in codes {
        if !error_codes.iter().any(|seen| seen == code) {
            error_codes.push((*code).to_owned());
        }
    }
}

/// `QUEUE_NAME_REPEATED` for a queue name that two definitions declare with different settings: the core receives one
/// queue of each name (the first one) and cannot see the other. The bounds of a priority and a cap are the core's.
fn check_queues(registry: &Registry, problems: &mut Vec<CheckProblem>) {
    let mut seen: BTreeMap<&'static str, (u8, Option<u32>)> = BTreeMap::new();
    let mut check_one = |queue: crate::definitions::Queue| {
        let name = queue.name();
        let settings = (queue.priority(), queue.cap_limit());
        match seen.get(name) {
            Some(&(prev_prio, prev_cap)) if (prev_prio, prev_cap) != settings => {
                let (priority, cap) = settings;
                problems.push(problem(
                    CoreCheckCode::QueueNameRepeated,
                    &format!("queue {name}"),
                    format!(
                        "queue `{name}` is declared with conflicting settings \
                         (priority {prev_prio} / cap {prev_cap:?} vs priority {priority} / cap {cap:?})"
                    ),
                ));
            }
            Some(_same) => {}
            None => {
                seen.insert(name, settings);
            }
        }
    };
    for entry in &registry.tasks {
        check_one(entry.spec.execution.queue);
    }
    for entry in &registry.workflows {
        check_one(entry.execution().queue);
    }
}

/// A queue of the definitions as declared: its priority and its cap as given.
fn declared_queue(queue: &crate::definitions::Queue) -> DeclaredQueue {
    DeclaredQueue {
        name: queue.name().to_owned(),
        priority: DeclaredNumber::from(queue.priority()),
        cap: match queue.cap_limit() {
            None => DeclaredQueueCap::Unlimited,
            Some(limit) => DeclaredQueueCap::AtMost {
                limit: DeclaredNumber::from(limit),
                stripes: DeclaredStripes::Default,
            },
        },
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------------------------------------------------

fn wait_target_of(target: WaitTargetData) -> WaitTarget {
    match target {
        WaitTargetData::Task(name) => WaitTarget::Task(name.to_owned()),
        WaitTargetData::Workflow(name) => WaitTarget::Workflow(name.to_owned()),
    }
}

fn hook_target_of(hook: &EndHookTargetData) -> DeclaredHookTarget {
    match hook {
        EndHookTargetData::Task { name, deadline } => DeclaredHookTarget::Task {
            task_name: (*name).to_owned(),
            deadline: match deadline {
                Some(duration) => {
                    DeclaredHookDeadline::AfterEndMicros(DeclaredNumber::microseconds_of(*duration))
                }
                None => DeclaredHookDeadline::NoDeadline,
            },
        },
        EndHookTargetData::Workflow { name, version } => DeclaredHookTarget::WorkflowVersion {
            workflow_name: (*name).to_owned(),
            version: declared_version(*version),
        },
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
fn durable_step_targets(registry: &Registry, entry: &WorkflowEntry) -> Vec<WaitTarget> {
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

/// The version number of a workflow definition that the code keys hold; none for a version outside 1 to 32,767.
///
/// The rule for such a version: its body or builder is not registered, its builder does not run on its check inputs,
/// and its value types are not registered, because a code key cannot hold the version. The check refuses the
/// declaration's version (`VALUE_OUT_OF_BOUND`) and does not ask for a body of a version that it refuses, so the
/// version gives that one problem. Pure.
fn code_version(version: u16) -> Option<WorkflowVersionNumber> {
    i16::try_from(version)
        .ok()
        .and_then(|version| WorkflowVersionNumber::new(version).ok())
}

/// The code key of a workflow version; none when its name is not a registered name or its version is outside the
/// code keys (`code_version`). The check refuses such a declaration. Pure.
fn code_key(entry: &WorkflowEntry) -> Option<WorkflowCodeKey> {
    Some(WorkflowCodeKey {
        name: RegisteredName::new(entry.name.to_owned()).ok()?,
        version: code_version(entry.version)?,
    })
}

fn register_workflow_value_types(
    value_types: &mut ValueTypes,
    key: &WorkflowCodeKey,
    entry: &WorkflowEntry,
) {
    value_types.insert(
        StoredValueOwner::WorkflowInput {
            name: key.name.clone(),
            version: key.version,
        },
        Arc::clone(&entry.input_type_check),
    );
    value_types.insert(
        StoredValueOwner::WorkflowOutcome {
            name: key.name.clone(),
            version: key.version,
        },
        Arc::clone(&entry.outcome_type_check),
    );
}

/// What the workflow definitions add to besides their declarations: the code, the value types, the blueprints of
/// the check inputs, the error codes, the run limits and the problems.
struct WorkflowOutputs<'a> {
    specs: &'a Arc<CallSpecs>,
    core_codec: &'a Arc<dyn horsies_core::values::ValueCodec>,
    run_limits: &'a mut Vec<DeclaredRunLimit>,
    error_codes: &'a mut Vec<String>,
    workflow_code: WorkflowCode,
    value_types: &'a mut ValueTypes,
    blueprints: Vec<BuiltBlueprint>,
    problems: &'a mut Vec<CheckProblem>,
    client_problems: &'a mut Vec<ClientCheckProblem>,
}

/// `SIGNAL_NAME_REPEATED` and `PUBLISHED_VALUE_NAME_REPEATED` for a name that one version declares twice.
fn version_name_problems(entry: &WorkflowEntry, owner: &str, problems: &mut Vec<CheckProblem>) {
    let mut version_signals: HashSet<&'static str> = HashSet::new();
    for signal in entry.signals() {
        if !version_signals.insert(signal.name) {
            problems.push(problem(
                CoreCheckCode::SignalNameRepeated,
                owner,
                format!("signal `{}` is declared twice on this version", signal.name),
            ));
        }
    }
    let mut version_published: HashSet<&'static str> = HashSet::new();
    for name in entry.published() {
        if !version_published.insert(*name) {
            problems.push(problem(
                CoreCheckCode::PublishedValueNameRepeated,
                owner,
                format!("published value `{name}` is declared twice on this version"),
            ));
        }
    }
}

/// The signals and published values of `entry` in the declaration of its workflow (one declaration per name): the
/// first version of a name gives the declaration, a later version is merged into it. A form or a signal buffer limit
/// that differs from another version's is a problem: the core receives the merged declaration and cannot see it.
fn merge_workflow(
    workflows: &mut Vec<DeclaredWorkflow>,
    entry: &WorkflowEntry,
    form: WorkflowForm,
    owner: &str,
    problems: &mut Vec<CheckProblem>,
) {
    let Some(workflow) = workflows.iter_mut().find(|wf| wf.name == entry.name) else {
        workflows.push(DeclaredWorkflow {
            name: entry.name.to_owned(),
            form,
            signals: entry
                .signals()
                .iter()
                .map(|signal| DeclaredSignal {
                    name: signal.name.to_owned(),
                    buffer_limit: DeclaredNumber::from(signal.buffer_limit),
                })
                .collect(),
            published_value_names: owned_texts(entry.published()),
        });
        return;
    };
    if workflow.form != form {
        problems.push(problem(
            CoreCheckCode::WorkflowFormMismatch,
            entry.name,
            "both a durable function and a graph are declared under this workflow name",
        ));
    }
    for signal in entry.signals() {
        let buffer_limit = DeclaredNumber::from(signal.buffer_limit);
        match workflow.signals.iter().find(|s| s.name == signal.name) {
            Some(existing) if existing.buffer_limit != buffer_limit => problems.push(problem(
                CoreCheckCode::SignalBufferLimitConflict,
                owner,
                format!(
                    "signal `{}` has buffer_limit {} here and {} on another version",
                    signal.name, buffer_limit, existing.buffer_limit
                ),
            )),
            Some(_same) => {}
            None => workflow.signals.push(DeclaredSignal {
                name: signal.name.to_owned(),
                buffer_limit,
            }),
        }
    }
    for name in entry.published() {
        if !workflow
            .published_value_names
            .iter()
            .any(|seen| seen == name)
        {
            workflow.published_value_names.push((*name).to_owned());
        }
    }
}

/// The task and workflow targets of the nodes of `blueprint`, added to `targets` once each.
fn push_node_targets(
    targets: &mut Vec<WaitTarget>,
    blueprint: &horsies_core::host::GraphBlueprint,
) {
    for node in &blueprint.nodes {
        match &node.kind {
            GraphNodeKind::Task(task_node) => {
                push_unique_wait_target(targets, WaitTarget::Task(task_node.task_name.clone()));
            }
            GraphNodeKind::ChildWorkflow(child_node) => {
                push_unique_wait_target(
                    targets,
                    WaitTarget::Workflow(child_node.workflow_name.clone()),
                );
            }
            GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => {}
        }
    }
}

/// The build context of a check input `plain` of the graph `name` at `version`: a root run that a caller sent, with the
/// input in its stored form (the plain codec byte, then the JSON).
fn check_input_context(
    name: &str,
    version: WorkflowVersionNumber,
    plain: &[u8],
) -> horsies_core::host::GraphBuildContext {
    let mut stored = Vec::with_capacity(1 + plain.len());
    stored.push(0x00);
    stored.extend_from_slice(plain);
    horsies_core::host::GraphBuildContext {
        workflow_run_id: uuid::Uuid::nil(),
        root_workflow_run_id: uuid::Uuid::nil(),
        parent_workflow_run_id: None,
        workflow_name: name.to_owned(),
        version: version.get(),
        origin: horsies_core::host::WorkflowRunOrigin::SentByCaller,
        root_origin: horsies_core::host::WorkflowRunOrigin::SentByCaller,
        depth: 0,
        plain_input: Some(plain.to_vec()),
        stored_input: stored,
    }
}

/// Runs the builder of a graph version on each of its check inputs: each blueprint goes to the check, and the targets
/// of its nodes are the step targets of the version. A check input that does not encode, or a builder that fails on
/// one, is a problem of this client. The builder runs only for a version that the code keys hold (`code_version`).
fn build_check_inputs(
    entry: &WorkflowEntry,
    spec: &crate::registry::GraphSpecData,
    build_check: &GraphBuildCheck,
    out: &mut WorkflowOutputs<'_>,
) -> Vec<WaitTarget> {
    let owner = format!("workflow {} version {}", entry.name, entry.version);
    let mut step_targets: Vec<WaitTarget> = Vec::new();
    if spec.check_inputs.len() > CHECK_INPUT_LIST_MAXIMUM {
        out.problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            &owner,
            format!(
                "check_inputs has {} items, above the maximum of {CHECK_INPUT_LIST_MAXIMUM}",
                spec.check_inputs.len()
            ),
        ));
    }
    let Some(version) = code_version(entry.version) else {
        return step_targets;
    };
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
            version: declared_version(entry.version),
            index: position,
        };
        let plain = match input {
            Ok(plain) => plain,
            Err(cause) => {
                out.client_problems.push(ClientCheckProblem::new(
                    ClientCheckCode::GraphCheckInputDoesNotEncode,
                    check_input_subject,
                    &format!("does not encode as JSON: {cause}"),
                ));
                continue;
            }
        };
        let ctx = check_input_context(entry.name, version, plain);
        match build_check(out.specs, &ctx) {
            Ok(blueprint) => {
                push_node_targets(&mut step_targets, &blueprint);
                out.blueprints.push(BuiltBlueprint {
                    workflow_name: entry.name.to_owned(),
                    version: declared_version(entry.version),
                    check_input: ctx.stored_input,
                    blueprint,
                });
            }
            Err(failure) => {
                out.client_problems.push(ClientCheckProblem::new(
                    ClientCheckCode::GraphBuilderRaisedOnCheckInput,
                    check_input_subject,
                    &format!("failed to build: {failure}"),
                ));
            }
        }
    }
    step_targets
}

/// The body of a workflow version as declared, with its code registered under its key and its step targets.
///
/// A durable body is registered only with a segment limit inside its bound: the code holds the limit as a
/// `SegmentStepLimit`. For a limit outside it, no body is registered and the check refuses the declared limit
/// (`VALUE_OUT_OF_BOUND`); this client makes no limit up.
fn version_body(
    registry: &Registry,
    entry: &WorkflowEntry,
    out: &mut WorkflowOutputs<'_>,
) -> (DeclaredVersionBody, Vec<WaitTarget>) {
    let key = code_key(entry);
    if let Some(key) = &key {
        register_workflow_value_types(out.value_types, key, entry);
    }
    match &entry.kind {
        WorkflowKindEntry::Durable {
            spec,
            error_codes,
            body,
            ..
        } => {
            push_unique_error_codes(out.error_codes, error_codes);
            let limit = SegmentStepLimit::new(spec.max_steps_per_segment).ok();
            if let (Some(key), Some(limit)) = (key, limit) {
                // A second body of one version is not registered: the core reports the version listed twice.
                let _listed_twice = out.workflow_code.register_durable(
                    key,
                    limit,
                    body(Arc::clone(out.specs), Arc::clone(out.core_codec)),
                );
            }
            let declared = DeclaredVersionBody::DurableFunction {
                segment_limit: DeclaredNumber::from(spec.max_steps_per_segment),
                observed_definitions: entry
                    .waits_on()
                    .iter()
                    .copied()
                    .map(wait_target_of)
                    .collect(),
                sent_definitions: Vec::new(),
            };
            (declared, durable_step_targets(registry, entry))
        }
        WorkflowKindEntry::Graph {
            spec,
            builder,
            build_check,
        } => {
            let mut step_targets = build_check_inputs(entry, spec, build_check.as_ref(), out);
            if let Some(key) = &key {
                // A second builder of one version is not registered: the core reports the version listed twice.
                let _listed_twice = out
                    .workflow_code
                    .register_graph(key, builder(Arc::clone(out.specs)));
            }
            for target in entry.waits_on().iter().copied().map(wait_target_of) {
                push_unique_wait_target(&mut step_targets, target);
            }
            (DeclaredVersionBody::Graph, step_targets)
        }
    }
}

fn declared_workflow_version(
    entry: &WorkflowEntry,
    body: DeclaredVersionBody,
    step_definitions: Vec<WaitTarget>,
) -> DeclaredWorkflowVersion {
    let execution = entry.execution();
    DeclaredWorkflowVersion {
        workflow_name: entry.name.to_owned(),
        version: declared_version(entry.version),
        wake_up_queue: execution.queue.name().to_owned(),
        wake_up_priority: DeclaredNumber::from(execution.queue.priority()),
        execution_mode: execution_mode_of(execution.kind),
        run_limit: entry.run_limit().map(binding_of),
        run_deadline: match entry.deadline() {
            Some(duration) => {
                DeclaredRunDeadline::AfterDueMicros(DeclaredNumber::microseconds_of(duration))
            }
            None => DeclaredRunDeadline::NoDeadline,
        },
        body,
        run_hooks: entry.end_hooks().iter().map(hook_target_of).collect(),
        step_definitions,
        signals: entry.signals().iter().map(|s| s.name.to_owned()).collect(),
    }
}

fn compile_workflows(
    registry: &Registry,
    out: &mut WorkflowOutputs<'_>,
) -> (Vec<DeclaredWorkflow>, Vec<DeclaredWorkflowVersion>) {
    let mut workflows: Vec<DeclaredWorkflow> = Vec::new();
    let mut workflow_versions: Vec<DeclaredWorkflowVersion> = Vec::new();
    for entry in &registry.workflows {
        let form = match &entry.kind {
            WorkflowKindEntry::Durable { .. } => WorkflowForm::DurableFunction,
            WorkflowKindEntry::Graph { .. } => WorkflowForm::Graph,
        };
        let owner = format!("workflow {} version {}", entry.name, entry.version);
        if let Some(limit) = entry.run_limit() {
            collect_run_limit(limit, out.run_limits, out.problems);
        }
        version_name_problems(entry, &owner, out.problems);
        merge_workflow(&mut workflows, entry, form, &owner, out.problems);
        let (body, step_definitions) = version_body(registry, entry, out);
        workflow_versions.push(declared_workflow_version(entry, body, step_definitions));
    }
    (workflows, workflow_versions)
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules, retention classes and the cluster
// ---------------------------------------------------------------------------------------------------------------------

/// The target of a schedule as declared. A workflow target that sets a deadline or a priority is a problem: the
/// declared target of a workflow has no place for them.
fn declared_schedule_target(
    entry: &CodeScheduleEntry,
    registry: &Registry,
    subject: &str,
    problems: &mut Vec<CheckProblem>,
) -> DeclaredScheduleTarget {
    match entry.target.kind {
        ScheduleTargetKind::Task => {
            let retention = entry
                .retention
                .or_else(|| registry.task(entry.target.name).map(|e| e.spec.retention))
                .unwrap_or_else(Retention::forever);
            DeclaredScheduleTarget::Task {
                task_name: entry.target.name.to_owned(),
                priority: entry.priority.map(DeclaredNumber::from),
                deadline_after_micros: entry.deadline_after.map(DeclaredNumber::microseconds_of),
                retention: declared_retention(retention),
            }
        }
        ScheduleTargetKind::Workflow => {
            if entry.deadline_after.is_some() {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    subject,
                    "deadline_after is refused on workflow schedule targets",
                ));
            }
            if entry.priority.is_some() {
                problems.push(problem(
                    CoreCheckCode::ValueOutOfBound,
                    subject,
                    "priority is refused on workflow schedule targets",
                ));
            }
            let Some(version) = entry.target.workflow_version else {
                crate::link::defect(
                    format!("schedule {}", entry.name),
                    "the target of a workflow schedule carries the version of its workflow call"
                        .to_owned(),
                )
            };
            let retention = entry
                .retention
                .or_else(|| {
                    registry
                        .workflow(entry.target.name, version)
                        .map(|e| e.retention())
                })
                .unwrap_or_else(Retention::forever);
            DeclaredScheduleTarget::Workflow {
                workflow_name: entry.target.name.to_owned(),
                version: declared_version(version),
                retention: declared_retention(retention),
            }
        }
    }
}

fn compile_code_schedule(
    entry: &CodeScheduleEntry,
    registry: &Registry,
    problems: &mut Vec<CheckProblem>,
    client_problems: &mut Vec<ClientCheckProblem>,
) -> Option<DeclaredCodeSchedule> {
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
    Some(DeclaredCodeSchedule {
        name: entry.name.to_owned(),
        target: declared_schedule_target(entry, registry, &subject, problems),
        pattern,
        time_zone: entry.timezone.name().to_owned(),
        catch_up: DeclaredNumber::from(entry.catch_up),
        input,
    })
}

fn push_retention_class(
    classes: &mut Vec<DeclaredRetentionClass>,
    family: RetentionFamily,
    retention: DeclaredRetention,
) {
    let class = DeclaredRetentionClass { family, retention };
    if !classes.contains(&class) {
        classes.push(class);
    }
}

/// The retention classes that the definitions use, once each.
fn retention_classes(
    registry: &Registry,
    code_schedules: &[DeclaredCodeSchedule],
) -> Vec<DeclaredRetentionClass> {
    let mut classes: Vec<DeclaredRetentionClass> = Vec::new();
    for entry in &registry.tasks {
        let retention = declared_retention(entry.spec.retention);
        push_retention_class(&mut classes, RetentionFamily::Task, retention);
    }
    for entry in &registry.workflows {
        let retention = declared_retention(entry.retention());
        push_retention_class(&mut classes, RetentionFamily::Workflow, retention);
    }
    for schedule in code_schedules {
        let class = schedule.target.retention_class();
        push_retention_class(&mut classes, class.family, class.retention);
    }
    classes
}

/// The settings of the cluster as declared: each number as given, each window as a number of days.
fn declared_cluster_settings(cluster: &Cluster) -> DeclaredClusterSettings {
    DeclaredClusterSettings {
        stored_value_limit: declared_whole(u128::from(cluster.stored_value_limit_bytes)),
        cluster_cap: match cluster.cluster_cap {
            Cap::Unlimited => DeclaredClusterCap::Unlimited,
            Cap::AtMost(limit) => DeclaredClusterCap::AtMost {
                limit: DeclaredNumber::from(limit),
                stripes: DeclaredStripes::Default,
            },
        },
        worker_snapshot_days: declared_days(cluster.worker_snapshots),
        incident_record_days: declared_days(cluster.incident_records),
        request_record_days: declared_days(cluster.repeat_records),
        batches_at_once: DeclaredNumber::from(cluster.batches_at_once),
        lock_entries_for_other_apps: DeclaredNumber::from(cluster.lock_entries_for_other_apps),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The app
// ---------------------------------------------------------------------------------------------------------------------

/// The declared tasks of the registry (its queued tasks, then its database step tasks), the error codes that they
/// declare, and the stored options text of each task for its inline and database steps (`step_options_text`).
struct DeclaredTasks {
    tasks: Vec<DeclaredTask>,
    error_codes: Vec<String>,
    task_option_texts: HashMap<&'static str, String>,
    db_step_option_texts: HashMap<&'static str, String>,
}

fn declared_tasks(
    registry: &Registry,
    run_limits: &mut Vec<DeclaredRunLimit>,
    problems: &mut Vec<CheckProblem>,
    client_problems: &mut Vec<ClientCheckProblem>,
) -> DeclaredTasks {
    let mut declared = DeclaredTasks {
        tasks: Vec::new(),
        error_codes: Vec::new(),
        task_option_texts: HashMap::new(),
        db_step_option_texts: HashMap::new(),
    };
    for entry in &registry.tasks {
        if let Some(limit) = &entry.spec.run_limit {
            collect_run_limit(limit, run_limits, problems);
        }
        client_problems.extend(cancel_grace_problem(entry));
        push_unique_error_codes(&mut declared.error_codes, entry.error_codes);
        let task = declared_task(entry, problems);
        if let Some(text) = step_options_text(&task) {
            declared.task_option_texts.insert(entry.name, text);
        }
        declared.tasks.push(task);
    }
    for entry in &registry.database_steps {
        push_unique_error_codes(&mut declared.error_codes, entry.error_codes);
        let task = declared_database_step(entry, problems);
        if let Some(text) = step_options_text(&task) {
            declared.db_step_option_texts.insert(entry.name, text);
        }
        declared.tasks.push(task);
    }
    declared
}

/// The bodies of the queued tasks and the database step tasks, and their value types. A second body of one name is
/// not registered: the core reports the repeated name from the declared tasks (`TASK_NAME_REPEATED`), and this client
/// reports it too.
fn task_bodies(
    registry: &Registry,
    specs: &Arc<CallSpecs>,
    value_types: &mut ValueTypes,
    problems: &mut Vec<CheckProblem>,
) -> (
    TaskRegistry,
    BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
) {
    let mut registered = TaskRegistry::new();
    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    for entry in &registry.tasks {
        if registered
            .register(entry.name, (entry.body)(Arc::clone(specs)))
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
    }
    for entry in &registry.database_steps {
        if let Ok(reg_name) = RegisteredName::new(entry.name.to_owned()) {
            if database_steps
                .insert(reg_name.clone(), (entry.body)(Arc::clone(specs)))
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
    }
    (registered, database_steps)
}

/// The call specs that the bodies of the app read: the stored options texts of the steps and the stored value limit of
/// the cluster. A limit that does not fit `usize` (a target narrower than 64 bits) is above `STORED_VALUE_MAXIMUM`,
/// which the check refuses, so no body of this app runs and the limit of the specs is that maximum.
fn call_specs_of(
    registry: &Registry,
    declared: &DeclaredTasks,
    cluster: &Cluster,
) -> Arc<CallSpecs> {
    let stored_value_limit = usize::try_from(cluster.stored_value_limit_bytes)
        .unwrap_or(horsies_core::values::STORED_VALUE_MAXIMUM);
    Arc::new(registry.call_specs_with(
        &declared.task_option_texts,
        &declared.db_step_option_texts,
        stored_value_limit,
    ))
}

/// Makes the declared definitions and the code parts of `registry`, under the cluster settings `cluster`, optional
/// value codec `codec`, and optional child start hook `child_start`.
pub(crate) fn compile(
    registry: &Registry,
    cluster: &Cluster,
    codec: Option<&Arc<dyn ValueCodec>>,
    child_start: Option<&ChildProcessStart>,
) -> Compiled {
    let mut problems: Vec<CheckProblem> = Vec::new();
    let mut client_problems: Vec<ClientCheckProblem> = Vec::new();
    let mut run_limits: Vec<DeclaredRunLimit> = Vec::new();
    let mut value_types: ValueTypes = BTreeMap::new();

    check_queues(registry, &mut problems);
    let mut declared = declared_tasks(
        registry,
        &mut run_limits,
        &mut problems,
        &mut client_problems,
    );
    let specs = call_specs_of(registry, &declared, cluster);
    let core_codec = crate::bodies::core_codec_of(codec);
    let (tasks, database_steps) = task_bodies(registry, &specs, &mut value_types, &mut problems);

    let mut outputs = WorkflowOutputs {
        specs: &specs,
        core_codec: &core_codec,
        run_limits: &mut run_limits,
        error_codes: &mut declared.error_codes,
        workflow_code: WorkflowCode::new(),
        value_types: &mut value_types,
        blueprints: Vec::new(),
        problems: &mut problems,
        client_problems: &mut client_problems,
    };
    let (workflows, workflow_versions) = compile_workflows(registry, &mut outputs);
    let WorkflowOutputs {
        workflow_code,
        blueprints,
        ..
    } = outputs;

    let code_schedules: Vec<DeclaredCodeSchedule> = registry
        .schedules
        .iter()
        .filter_map(|entry| {
            compile_code_schedule(entry, registry, &mut problems, &mut client_problems)
        })
        .collect();

    let definitions = DeclaredDefinitions {
        queues: registry.queues().iter().map(declared_queue).collect(),
        retention_classes: retention_classes(registry, &code_schedules),
        error_codes: declared.error_codes,
        run_limits,
        tasks: declared.tasks,
        workflows,
        workflow_versions,
        code_schedules,
        cluster_settings: declared_cluster_settings(cluster),
    };
    let parts = AppCodeParts {
        tasks,
        database_steps,
        workflows: workflow_code,
        value_types,
        child_start: crate::bodies::child_start_hook_of(child_start),
        codec: crate::bodies::app_codec_of(codec),
    };
    Compiled {
        definitions,
        parts,
        blueprints,
        refusals: problems,
        client_problems,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A length with a part below one millisecond keeps every microsecond, and a part below one microsecond is a check
    /// problem with its own code.
    #[test]
    fn a_length_is_whole_microseconds() {
        let mut problems = Vec::new();
        assert_eq!(
            declared_micros(
                "t",
                "the timeout",
                Duration::from_micros(1_000_500),
                &mut problems
            ),
            DeclaredNumber::Whole(1_000_500)
        );
        assert!(problems.is_empty(), "{problems:?}");

        declared_micros("t", "the timeout", Duration::new(1, 1_500), &mut problems);
        assert_eq!(problems.len(), 1);
        assert_eq!(
            problems[0].code,
            CoreCheckCode::DurationNotWholeMicroseconds
        );
    }

    /// A length above 64 bits of microseconds crosses as its decimal text, with no problem of this client: the check
    /// reads it against the bound of its field.
    #[test]
    fn a_length_above_64_bits_of_microseconds_crosses_as_its_decimal_text() {
        let mut problems = Vec::new();
        let declared = declared_micros(
            "t",
            "the timeout",
            Duration::from_secs(u64::MAX),
            &mut problems,
        );
        assert_eq!(
            declared,
            DeclaredNumber::WholeOutside64Bits {
                text: (u128::from(u64::MAX) * 1_000_000).to_string()
            }
        );
        assert!(problems.is_empty(), "{problems:?}");
    }

    /// A window of whole days crosses as its days; any other length crosses as a number that is not whole, which the
    /// check refuses.
    #[test]
    fn a_cluster_window_crosses_as_its_days() {
        const DAY: Duration = Duration::from_secs(SECONDS_PER_DAY);
        assert_eq!(declared_days(7 * DAY), DeclaredNumber::Whole(7));
        assert_eq!(
            declared_days(7 * DAY + Duration::from_secs(3_600)),
            DeclaredNumber::NotWhole {
                text: "7 days and 3600s".to_owned()
            }
        );
        assert_eq!(
            declared_days(DAY + Duration::from_millis(1_500)),
            DeclaredNumber::NotWhole {
                text: "1 day and 1.5s".to_owned()
            }
        );
        assert_eq!(
            declared_days(Duration::from_nanos(1)),
            DeclaredNumber::NotWhole {
                text: "0 days and 1ns".to_owned()
            }
        );
    }
}
