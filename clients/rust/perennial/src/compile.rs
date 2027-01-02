//! The definitions of the app as the core's declared definitions and code.
//!
//! `compile` is pure: it reads the registry and makes fresh declared definitions, fresh code parts (the bodies are made
//! again for each call) and the problems that only this client can find. Every number and every length crosses as
//! this client declares it ([`DeclaredNumber`]); the core's `check_client` / `check_definitions` reads each number
//! against its bound, owns every refusal of a task's options and every repeated name, and finds the rest.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use perennial_core::check::{
    BodyKind, BuilderAnswer, BuiltBlueprint, CheckProblem, CheckProblemCode as CoreCheckCode,
    CheckSeverity as CoreSeverity, CheckSubject, ClientCheckCode, ClientCheckProblem,
    DeclaredBackoff, DeclaredCancelGrace, DeclaredClusterCap, DeclaredClusterSettings,
    DeclaredCodeSchedule, DeclaredCodeSchedules, DeclaredDefinitions, DeclaredErrorCode,
    DeclaredHookDeadline, DeclaredHookTarget, DeclaredMaxDelayMicros, DeclaredNumber,
    DeclaredOnStopRequest, DeclaredOutputLimit, DeclaredPlaceReuse, DeclaredPublishedValue,
    DeclaredQueue, DeclaredQueueCap, DeclaredRetention, DeclaredRetentionClass,
    DeclaredRunDeadline, DeclaredRunLimit, DeclaredScheduleSet, DeclaredScheduleTarget,
    DeclaredSign, DeclaredSignal, DeclaredStoredValueLimit, DeclaredStripes,
    DeclaredTargetRetention, DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry,
    DeclaredVersionBody, DeclaredWorkflow, DeclaredWorkflowVersion, DefinitionSite,
    DurableBodyScan, GRAPH_CHECK_INPUT_MAXIMUM, NoSourceCause, ProblemLocation,
    RecordUnionDeclaration, RetryCodeDeclaration, ScannedCall, SourceLocation,
};
use perennial_core::definitions::{
    DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds, DeclaredRetry,
    DeclaredTaskOptions, ExecutionMode, OutputLimit as CoreOutputLimit, PlaceReuseStart,
    RetentionFamily, RetryCodeScope, RunLimitBinding, RunLimitScope, RunLimitWhenFull,
    TaskOptionsSpec, TaskOutputLimit, WaitTarget, WorkflowForm,
};
use perennial_core::host::{
    AppCodeParts, DatabaseStepBody, GraphNodeKind, StoredValueOwner, StoredValueTypeCheck,
    TaskRegistry, WorkflowCode, WorkflowCodeKey, WorkflowVersionNumber,
};
use perennial_core::refusal::RegisteredName;

use crate::child_nesting::{NestedRun, NestingWalk, nesting_of_check_input};
use crate::client::{ChildProcessStart, Cluster, ValueCodec};
use crate::definitions::{
    BodyRead, Cap, ExecutionKind, OnStopRequest, OutputLimit, PlaceReuseDelay, Retention,
    StoredValueLimit, WhenFull,
};
use crate::graph_build::{BuildStopped, BuiltGraph};
use crate::input_shape::{InputShape, MemberKind};
use crate::registry::{
    CallSpecs, CallValueLimit, CodeScheduleEntry, DatabaseStepEntry, DurableFunctionSpecData,
    EndHookTargetData, ExecutionData, PatternData, Registry, RetryData, RetryPolicy, RunLimitData,
    ScheduleSetEntry, ScheduleTargetKind, ScopeData, TaskEntry, WaitTargetData, WorkflowEntry,
    WorkflowKindEntry,
};

/// Unit factor: the nanoseconds of one day (86,400 seconds of 10^9 nanoseconds).
const NANOS_PER_DAY: u128 = 86_400 * 1_000_000_000;

/// The digits after the decimal point of a length of days that is not whole. 10^14 is the first power of ten above
/// `NANOS_PER_DAY`, so a length with a part of one nanosecond or more beyond its whole days has a digit that is not
/// zero, and its text is never the text of a whole number.
const DAY_FRACTION_DIGITS: u32 = 14;

/// The type check of each stored value of the app, by its owner.
type ValueTypes = BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>>;

/// The builder of a graph version as the check runs it on a check input.
type GraphBuildCheck = dyn Fn(
        &Arc<CallSpecs>,
        &perennial_core::host::GraphBuildContext,
    ) -> Result<BuiltGraph, BuildStopped>
    + Send
    + Sync;

/// The definitions of an app, made for the core.
pub(crate) struct Compiled {
    /// The definitions as this client declares them: the core's check reads every number against its bound.
    pub(crate) definitions: DeclaredDefinitions,
    pub(crate) parts: AppCodeParts,
    /// The record union shapes of the declared types: the Rust client cannot inspect serde types, so its check
    /// states the rule `RECORD_UNION_MEMBERS_OVERLAP` in its docs and sends an empty list.
    pub(crate) record_unions: Vec<RecordUnionDeclaration>,
    /// What the attribute scan found in the body of each durable function version.
    pub(crate) body_scans: Vec<DurableBodyScan>,
    pub(crate) blueprints: Vec<BuiltBlueprint>,
    /// The problems with a code of the core that this client finds in what the core does not receive: a schedule
    /// pattern that the core's pattern parse refuses (the core receives the schedules whose pattern it reads), and a
    /// list of check inputs of a graph above its maximum (the core receives the blueprints). They are listed beside the
    /// problems of the core.
    pub(crate) refusals: Vec<CheckProblem>,
    /// The problems that only this client finds.
    pub(crate) client_problems: Vec<ClientCheckProblem>,
}

fn problem(code: CoreCheckCode, subject: &str, detail: impl AsRef<str>) -> CheckProblem {
    CheckProblem::new(
        code,
        CoreSeverity::Problem,
        subject,
        detail.as_ref(),
        ProblemLocation::NoSource(NoSourceCause::NotCaptured),
    )
}

fn declared_error_code(code: String) -> DeclaredErrorCode {
    DeclaredErrorCode {
        code,
        site: DefinitionSite::NotCaptured,
    }
}

fn declared_published_value(name: String) -> DeclaredPublishedValue {
    DeclaredPublishedValue {
        name,
        site: DefinitionSite::NotCaptured,
    }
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
            sign: perennial_core::check::DeclaredSign::Positive,
            text: value.to_string(),
        },
    }
}

/// The version of a workflow definition as a declared number; the check bounds it to 1 to 32,767. Pure.
fn declared_version(version: u16) -> DeclaredNumber {
    DeclaredNumber::Whole(i64::from(version))
}

/// A record window of the cluster as a declared number of days. A length of whole days is that number; any other
/// length is `NotWhole` with its decimal number of days: at most `DAY_FRACTION_DIGITS` digits after the point (the
/// digits past them are cut) and no trailing zero, so the check refuses it with `DURATION_NOT_WHOLE_DAYS`. Pure.
fn declared_days(duration: Duration) -> DeclaredNumber {
    let nanos = duration.as_nanos();
    let whole_days = nanos / NANOS_PER_DAY;
    let rest = nanos % NANOS_PER_DAY;
    match rest {
        0 => declared_whole(whole_days),
        rest => {
            // `rest` is below NANOS_PER_DAY (below 2^47), so `rest * 10^14` is below 2^94 and fits u128; it is at
            // least one nanosecond, so `fraction` is at least 1.
            let fraction = rest * 10_u128.pow(DAY_FRACTION_DIGITS) / NANOS_PER_DAY;
            let digits = format!("{fraction:0width$}", width = DAY_FRACTION_DIGITS as usize);
            DeclaredNumber::NotWhole {
                text: format!("{whole_days}.{}", digits.trim_end_matches('0')),
            }
        }
    }
}

fn declared_retention(retention: Retention) -> DeclaredRetention {
    match retention.period_days() {
        None => DeclaredRetention::Forever,
        Some(days) => DeclaredRetention::Days(DeclaredNumber::from(days)),
    }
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

/// The retry policy of a task as declared: its codes, attempts, jitter and waits as given, each wait in microseconds
/// (`DeclaredNumber::microseconds_of`).
fn declared_retry(retry: &RetryData) -> DeclaredTaskRetry {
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
                intervals_micros: vec![DeclaredNumber::microseconds_of(*delay)],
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
                base_micros: DeclaredNumber::microseconds_of(*base),
                max_delay: DeclaredMaxDelayMicros::AtMost(DeclaredNumber::microseconds_of(
                    *max_delay,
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

/// The cancel grace of a queued task as declared, in microseconds. An isolated task whose body is left to answer a
/// stop request names none: the worker does not end it after a grace. A grace on a blocking task of a shared child
/// process is sent as declared: the core refuses it (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`).
fn declared_cancel_grace(execution: &ExecutionData) -> DeclaredCancelGrace {
    if !execution.cancel_grace_set {
        return DeclaredCancelGrace::NotSet;
    }
    match (
        execution.kind,
        execution.on_stop_request,
        execution.cancel_grace,
    ) {
        (ExecutionKind::Isolated, OnStopRequest::LeaveToBody, _) | (_, _, None) => {
            DeclaredCancelGrace::NotSet
        }
        (_, _, Some(grace)) => {
            DeclaredCancelGrace::Microseconds(DeclaredNumber::microseconds_of(grace))
        }
    }
}

fn declared_on_stop_request(execution: &ExecutionData) -> DeclaredOnStopRequest {
    if !execution.on_stop_request_set {
        return DeclaredOnStopRequest::NotSet;
    }
    match execution.on_stop_request {
        OnStopRequest::KillAfterGrace => DeclaredOnStopRequest::KillAfterGrace,
        OnStopRequest::LeaveToBody => DeclaredOnStopRequest::LeaveToBody,
    }
}

/// The output limit as declared. A number above the signed 64-bit range is sent as its text, and the core refuses it.
fn declared_output_limit(limit: Option<OutputLimit>) -> DeclaredOutputLimit {
    match limit {
        None => DeclaredOutputLimit::NotSet,
        Some(OutputLimit::Unlimited) => DeclaredOutputLimit::Unlimited,
        Some(OutputLimit::AtMostBytes(bytes)) => {
            DeclaredOutputLimit::AtMost(i64::try_from(bytes).map_or_else(
                |_above| DeclaredNumber::WholeOutside64Bits {
                    sign: DeclaredSign::Positive,
                    text: bytes.to_string(),
                },
                DeclaredNumber::Whole,
            ))
        }
    }
}

fn declared_task(entry: &TaskEntry) -> DeclaredTask {
    let spec = &entry.spec;
    DeclaredTask {
        name: entry.name.to_owned(),
        placement: DeclaredTaskPlacement::Queued {
            queue_name: spec
                .execution
                .queue_set
                .then(|| spec.execution.queue.name().to_owned()),
            execution_mode: execution_mode_of(spec.execution.kind),
            run_limit: spec.run_limit.as_ref().map(binding_of),
            cancel_grace: declared_cancel_grace(&spec.execution),
            on_stop_request: declared_on_stop_request(&spec.execution),
            output_limit: declared_output_limit(spec.output_limit),
            retention: spec.retention.explicit().map(declared_retention),
        },
        timeout_micros: DeclaredNumber::microseconds_of(spec.timeout),
        retry: if spec.retry_set {
            declared_retry(&spec.retry)
        } else {
            DeclaredTaskRetry::NotSet
        },
        declared_error_codes: entry
            .error_codes
            .iter()
            .map(|code| declared_error_code((*code).to_owned()))
            .collect(),
        published_values: spec
            .published
            .iter()
            .map(|name| declared_published_value((*name).to_owned()))
            .collect(),
        site: entry.site.clone(),
    }
}

fn declared_database_step(entry: &DatabaseStepEntry) -> DeclaredTask {
    DeclaredTask {
        name: entry.name.to_owned(),
        placement: DeclaredTaskPlacement::DatabaseStep,
        timeout_micros: DeclaredNumber::microseconds_of(entry.spec.timeout),
        retry: match &entry.spec.retry {
            None => DeclaredTaskRetry::NotSet,
            Some(retry) => declared_retry(retry),
        },
        declared_error_codes: entry
            .error_codes
            .iter()
            .map(|code| declared_error_code((*code).to_owned()))
            .collect(),
        published_values: Vec::new(),
        site: entry.site.clone(),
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

fn stored_output_limit(limit: &DeclaredOutputLimit) -> Option<TaskOutputLimit> {
    match limit {
        DeclaredOutputLimit::NotSet => Some(TaskOutputLimit::NotDeclared),
        DeclaredOutputLimit::Unlimited => {
            Some(TaskOutputLimit::Declared(CoreOutputLimit::Unlimited))
        }
        DeclaredOutputLimit::AtMost(bytes) => stored::<u64>(bytes)
            .and_then(NonZeroU64::new)
            .map(|bytes| TaskOutputLimit::Declared(CoreOutputLimit::AtMost(bytes))),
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
        DeclaredTaskRetry::NotSet | DeclaredTaskRetry::NoRetry => {
            return Some(DeclaredRetry::NoRetry);
        }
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
    let retry_codes = RetryCodeScope::Declared(task.declared_error_code_texts());
    let options = match &task.placement {
        DeclaredTaskPlacement::Queued {
            queue_name,
            execution_mode,
            cancel_grace,
            output_limit,
            ..
        } => TaskOptionsSpec::of_declared(DeclaredTaskOptions {
            task_name: task.name.clone(),
            queue: queue_name.clone().unwrap_or_else(|| "default".to_owned()),
            execution: *execution_mode,
            timeout_micros: DeclaredMicroseconds::Set(timeout_micros),
            cancel_grace_micros: stored_grace(cancel_grace)?,
            retry,
            retry_codes,
            output_limit: stored_output_limit(output_limit)?,
        }),
        DeclaredTaskPlacement::DatabaseStep => {
            TaskOptionsSpec::of_declared_database_step(&DeclaredDatabaseStepOptions {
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

/// The problem of `subject`, whose run limit `limit` has a key field that its input does not have
/// (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`), or that gives no text and no integer
/// (`RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER`). Pure.
fn run_limit_key_problem(
    limit: Option<&RunLimitData>,
    (input, member_kind): (InputShape, fn(&str) -> MemberKind),
    subject: CheckSubject,
    site: &DefinitionSite,
) -> Option<ClientCheckProblem> {
    let ScopeData::InputField { field, .. } = &limit?.scope else {
        return None;
    };
    let (code, cause) = match (input.lacks(field), member_kind(field).gives_no_key()) {
        (Some(lacks), _) => (
            ClientCheckCode::RunLimitKeyOfAnotherInput,
            format!("the input does not have it: {lacks}"),
        ),
        (None, Some(no_key)) => (
            ClientCheckCode::RunLimitKeyFieldNotTextOrInteger,
            format!("{no_key}; a key is a text or an integer"),
        ),
        (None, None) => return None,
    };
    let detail = format!("the key of the run limit is the input field `{field}`, and {cause}");
    Some(ClientCheckProblem::new(code, subject, &detail).with_location(site.location()))
}

/// The `run_limit_key_problem` of each task and workflow version of `registry`. Pure.
fn run_limit_key_problems(registry: &Registry) -> Vec<ClientCheckProblem> {
    let of_tasks = registry.tasks.iter().filter_map(|entry| {
        let subject = CheckSubject::Task {
            name: entry.name.to_owned(),
        };
        let limit = entry.spec.run_limit.as_ref();
        let input = (entry.input_shape, entry.input_member_kind);
        run_limit_key_problem(limit, input, subject, &entry.site)
    });
    let of_workflows = registry.workflows.iter().filter_map(|entry| {
        let subject = CheckSubject::WorkflowVersion {
            name: entry.name.to_owned(),
            version: declared_version(entry.version),
        };
        let input = (entry.input_shape, entry.input_member_kind);
        run_limit_key_problem(entry.run_limit(), input, subject, &entry.site)
    });
    of_tasks.chain(of_workflows).collect()
}

fn declared_place_reuse(reuse: PlaceReuseDelay) -> DeclaredPlaceReuse {
    let (delay, counts_from) = match reuse {
        PlaceReuseDelay::FromTake(delay) => (delay, PlaceReuseStart::Take),
        PlaceReuseDelay::FromEnd(delay) => (delay, PlaceReuseStart::HolderEnd),
    };
    DeclaredPlaceReuse {
        delay_micros: DeclaredNumber::microseconds_of(delay),
        counts_from,
    }
}

/// Adds the declaration of the run limit `limit` to `seen` when `seen` does not hold the same declaration: each distinct
/// declaration is listed once. Two declarations of one name with different settings are two entries, and the core
/// reports the repeated name (`RUN_LIMIT_NAME_REPEATED`).
fn collect_run_limit(limit: &RunLimitData, seen: &mut Vec<DeclaredRunLimit>) {
    let (scope, key_field) = scope_of(&limit.scope);
    let declaration = DeclaredRunLimit {
        name: limit.name.to_owned(),
        initial_max_open: DeclaredNumber::from(limit.initial_max_open),
        place_reuse: limit.place_reuse_delay.map(declared_place_reuse),
        when_full: match limit.when_full {
            WhenFull::Wait => RunLimitWhenFull::Wait,
            WhenFull::Refuse => RunLimitWhenFull::Refuse,
        },
        key_field,
        scope,
        site: DefinitionSite::NotCaptured,
    };
    if !seen.contains(&declaration) {
        seen.push(declaration);
    }
}

fn push_unique_error_codes(error_codes: &mut Vec<DeclaredErrorCode>, codes: &[&'static str]) {
    for code in codes {
        if !error_codes.iter().any(|seen| seen.code == *code) {
            error_codes.push(declared_error_code((*code).to_owned()));
        }
    }
}

/// The queues of the definitions as declared, in the order of their first use: each distinct declaration once. Two
/// declarations of one name with different settings are two entries, and the core reports the repeated name
/// (`QUEUE_NAME_REPEATED`). Pure.
fn declared_queues(registry: &Registry) -> Vec<DeclaredQueue> {
    let mut queues: Vec<DeclaredQueue> = Vec::new();
    let used = registry
        .tasks
        .iter()
        .map(|entry| entry.spec.execution.queue)
        .chain(
            registry
                .workflows
                .iter()
                .map(|entry| entry.execution().queue),
        );
    for queue in used {
        let declared = declared_queue(&queue);
        if !queues.contains(&declared) {
            queues.push(declared);
        }
    }
    queues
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
        site: DefinitionSite::NotCaptured,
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

/// Whether the definitions list `target`. Pure.
fn is_listed(registry: &Registry, target: &WaitTarget) -> bool {
    match target {
        WaitTarget::Task(name) => {
            registry.tasks.iter().any(|task| task.name == name)
                || registry.database_steps.iter().any(|step| step.name == name)
        }
        WaitTarget::Workflow(name) => registry
            .workflows
            .iter()
            .any(|workflow| workflow.name == name),
    }
}

/// The step targets of a durable function: the listed tasks and children that its body names at a call site
/// (`#[perennial::workflow]` writes them) and its `.other_target`. A named target that the definitions do not list is left
/// out: the scan of the body holds its call, and the core refuses it there (`STEP_CALL_NOT_IN_DEFINITIONS`). An
/// unnameable call never expands to every definition in the build; `wait_target_problems` refuses it when
/// the version has no `.other_target`.
fn durable_step_targets(entry: &WorkflowEntry, registry: &Registry) -> Vec<WaitTarget> {
    let mut targets: Vec<WaitTarget> = Vec::new();
    let named = entry
        .scanned_targets()
        .named
        .iter()
        .copied()
        .map(wait_target_of)
        .filter(|target| is_listed(registry, target));
    for target in named.chain(entry.other_targets().iter().copied().map(wait_target_of)) {
        push_unique_wait_target(&mut targets, target);
    }
    targets
}

/// The listed tasks and workflows of the runs that the body starts outside itself, once each. A target that the
/// definitions do not list is left out: the scan of the body holds its call, and the core refuses it there
/// (`SENT_RUN_NOT_IN_DEFINITIONS`).
fn listed_sent_targets(spec: &DurableFunctionSpecData, registry: &Registry) -> Vec<WaitTarget> {
    let mut targets: Vec<WaitTarget> = Vec::new();
    for target in spec.body_sent_targets.iter().copied().map(wait_target_of) {
        if is_listed(registry, &target) {
            push_unique_wait_target(&mut targets, target);
        }
    }
    targets
}

/// The word for the scanned function of a workflow version: the body of a durable function, or the builder of a graph.
fn scanned_function(entry: &WorkflowEntry) -> &'static str {
    match &entry.kind {
        WorkflowKindEntry::Durable { .. } => "body",
        WorkflowKindEntry::Graph { .. } => "builder",
    }
}

/// The subject of a problem about the workflow version `entry`.
fn version_subject(entry: &WorkflowEntry) -> CheckSubject {
    CheckSubject::WorkflowVersion {
        name: entry.name.to_owned(),
        version: declared_version(entry.version),
    }
}

/// The problems of the step, child and node targets that the scan of `entry` cannot name: `WAIT_TARGETS_NOT_DECLARED` for
/// each call, also beside an `.other_target`, and the ones of the calls that the scan cannot see. Pure.
fn wait_target_problems(entry: &WorkflowEntry) -> Vec<ClientCheckProblem> {
    let mut problems = unnamed_call_problems(entry);
    match entry.other_targets().is_empty() {
        true => problems.extend(hidden_calls_problem(entry)),
        false => problems.extend(passed_on_findings(entry)),
    }
    problems
}

/// `WAIT_TARGETS_NOT_DECLARED` for each call of the body or of the builder whose target the scan cannot name. An `.other_target`
/// does not replace the list of the call.
fn unnamed_call_problems(entry: &WorkflowEntry) -> Vec<ClientCheckProblem> {
    use crate::definitions::CalledKind;
    let function = scanned_function(entry);
    let calls = entry.scanned_targets().unnamed_calls.iter();
    calls
        .map(|call| {
            let word = match call.called {
                CalledKind::Task => "task",
                CalledKind::Workflow => "workflow",
            };
            let detail = format!(
                "the {function} calls `{}` with an argument that names no {word}; list the definition of each {word} \
                 that this call can start in its `.among([..])`",
                call.method
            );
            let code = ClientCheckCode::WaitTargetsNotDeclared;
            ClientCheckProblem::new(code, version_subject(entry), &detail)
                .with_location(location_in_impl(entry, call.place))
        })
        .collect()
}

/// `WAIT_TARGETS_NOT_DECLARED` for a version with no `.other_target` whose scan stopped at its bound, or whose body or builder
/// gives its context or its builder object to other code: calls that the scan cannot see may exist.
fn hidden_calls_problem(entry: &WorkflowEntry) -> Option<ClientCheckProblem> {
    let is_cut_short = matches!(
        entry.body_read(),
        crate::definitions::BodyRead::CutShort { .. }
    );
    if entry.scanned_targets().passed_on.is_empty() && !is_cut_short {
        return None;
    }
    let detail = format!(
        "the check cannot read each call of the {}, and it has no .other_target; name each possible target with .other_target",
        scanned_function(entry)
    );
    let code = ClientCheckCode::WaitTargetsNotDeclared;
    Some(
        ClientCheckProblem::new(code, version_subject(entry), &detail)
            .with_location(entry.site.location()),
    )
}

/// The location of `place` in the source file of the impl of `entry`, or the site of the definition when the attribute could
/// not give the place. Pure.
fn location_in_impl(
    entry: &WorkflowEntry,
    place: crate::definitions::PlaceInFile,
) -> ProblemLocation {
    let site = &entry.site;
    site.source()
        .and_then(|source| SourceLocation::new(source.file(), place.line, place.column).ok())
        .map_or_else(|| site.location(), ProblemLocation::AtSource)
}

/// `WAIT_TARGET_NOT_NAMED` for each place that gives the context or the builder object to other code: the check cannot
/// compare the calls of that code with `.other_target`. A scan that stopped at its bound has its own finding
/// (`BODY_SCAN_BOUND_REACHED`).
fn passed_on_findings(entry: &WorkflowEntry) -> Vec<ClientCheckProblem> {
    let function = scanned_function(entry);
    let parameter = match &entry.kind {
        WorkflowKindEntry::Durable { .. } => "context",
        WorkflowKindEntry::Graph { .. } => "builder object",
    };
    let detail = format!(
        "the {function} gives its {parameter} to code that the check does not read; name with .other_target each task and \
         workflow that this code can call, or the run is quarantined"
    );
    let places = entry.scanned_targets().passed_on.iter();
    places
        .map(|place| {
            let code = ClientCheckCode::WaitTargetNotNamed;
            ClientCheckProblem::new(code, version_subject(entry), &detail)
                .with_location(location_in_impl(entry, *place))
        })
        .collect()
}

/// `STOP_REQUEST_NOT_READ` for each isolated task that leaves a stop request to its body
/// (`OnStopRequest::LeaveToBody`), and whose body never asks for it: Perennial does not kill such a body after a cancel. A
/// shared task with this choice is the core's (`ON_STOP_REQUEST_ON_SHARED_TASK`). Pure.
fn unread_stop_request_problems(registry: &Registry) -> Vec<ClientCheckProblem> {
    use crate::definitions::StopRequestUse;
    let left_to_the_body = registry.tasks.iter().filter(|entry| {
        let execution = &entry.spec.execution;
        matches!(execution.kind, ExecutionKind::Isolated)
            && matches!(execution.on_stop_request, OnStopRequest::LeaveToBody)
    });
    left_to_the_body
        .filter_map(|entry| {
            let detail = match entry.stop_request {
                StopRequestUse::Read => return None,
                StopRequestUse::AttemptPassedOn => {
                    "the task leaves a stop request to its body, and the check finds no call of `stop_request` or \
                     `wait_stop_request`; the body gives its attempt to code that the check does not read, so make \
                     sure that this code asks for the stop request"
                }
                StopRequestUse::NotRead => {
                    "the task leaves a stop request to its body, and the body never calls `stop_request` or \
                     `wait_stop_request` of its attempt: after a cancel the body runs to its end"
                }
            };
            let subject = CheckSubject::Task {
                name: entry.name.to_owned(),
            };
            let code = ClientCheckCode::StopRequestNotRead;
            Some(ClientCheckProblem::new(code, subject, detail).with_location(entry.site.location()))
        })
        .collect()
}

/// `WAIT_TARGETS_NOT_DECLARED` for each run that the body of a durable function observes and whose definition no
/// `.other_target` names: the core quarantines a run that observes such a run, also one that it started itself. A call that does
/// not write the definition is a problem only when there is no `.other_target`: another entry may be its definition.
fn observed_runs_not_declared_problems(entry: &WorkflowEntry) -> Vec<ClientCheckProblem> {
    use crate::definitions::UnnamedTargets;
    let mut causes: Vec<String> = Vec::new();
    for target in entry.body_observed_targets() {
        let (WaitTargetData::Task(name) | WaitTargetData::Workflow(name)) = target;
        let cause = format!("no .other_target names `{name}`");
        if !entry.other_targets().contains(target) && !causes.contains(&cause) {
            causes.push(cause);
        }
    }
    if entry.body_unnamed_observed() == UnnamedTargets::Some && entry.other_targets().is_empty() {
        causes.push("the definition of the run is not written at the call".to_owned());
    }
    causes
        .into_iter()
        .map(|cause| {
            ClientCheckProblem::new(
                ClientCheckCode::WaitTargetsNotDeclared,
                version_subject(entry),
                &format!(
                    "the body observes another run (state or published of the context, or a member of ChangeOf), and \
                     {cause}; name its definition with .other_target"
                ),
            )
            .with_location(entry.site.location())
        })
        .collect()
}

/// `PATCH_NOT_DECLARED` for each patch that the body of a durable function reads and its spec does not list
/// (`.patch(..)`). A patch that the body reads more than once gives one problem.
fn patch_not_declared_problems(
    entry: &WorkflowEntry,
    spec: &DurableFunctionSpecData,
) -> Vec<ClientCheckProblem> {
    let mut not_declared: Vec<&'static str> = Vec::new();
    for patch in spec.body_patches.iter().copied() {
        if !spec.patches.contains(&patch) && !not_declared.contains(&patch) {
            not_declared.push(patch);
        }
    }
    not_declared
        .into_iter()
        .map(|patch| {
            ClientCheckProblem::new(
                ClientCheckCode::PatchNotDeclared,
                CheckSubject::WorkflowVersion {
                    name: entry.name.to_owned(),
                    version: declared_version(entry.version),
                },
                &format!(
                    "the body reads the patch `{patch}`, and the spec does not list it with `.patch(..)`"
                ),
            ).with_location(entry.site.location())
        })
        .collect()
}

/// The scan of the body of a durable function version, for the rules of the core about the calls of a body: each step
/// and child call that the body names, the ones of these that run inline, and each send and start.
fn body_scan_of(
    entry: &WorkflowEntry,
    spec: &DurableFunctionSpecData,
    body_kind: BodyKind,
) -> DurableBodyScan {
    let mut inline_step_tasks: Vec<ScannedCall> = Vec::new();
    for name in &spec.body_inline_tasks {
        let call = ScannedCall::new(WaitTarget::Task((*name).to_owned()), entry.site.clone());
        if !inline_step_tasks.contains(&call) {
            inline_step_tasks.push(call);
        }
    }
    let step_calls = entry
        .scanned_targets()
        .named
        .iter()
        .copied()
        .map(wait_target_of)
        .filter(|target| !inline_step_tasks.iter().any(|call| &call.target == target))
        .map(|target| ScannedCall::new(target, entry.site.clone()))
        .collect();
    DurableBodyScan {
        workflow_name: entry.name.to_owned(),
        version: declared_version(entry.version),
        body_kind,
        step_calls,
        observed_calls: Vec::new(),
        sent_calls: spec
            .body_sent_targets
            .iter()
            .copied()
            .map(|target| ScannedCall::new(wait_target_of(target), entry.site.clone()))
            .collect(),
        inline_step_tasks,
    }
}

/// The version number of a workflow definition that the code keys hold; none for a version outside 1 to 32,767.
///
/// The rule for such a version: its body or builder is not registered, its builder does not run on its check inputs,
/// and its value types are not registered, because a code key cannot hold the version. The check refuses the
/// declaration's version (`VALUE_OUT_OF_BOUND`) and does not ask for a body of a version that it refuses, so the
/// version gives that one problem. Pure.
pub(crate) fn code_version(version: u16) -> Option<WorkflowVersionNumber> {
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
    registry: &'a Registry,
    /// The specs that the bodies and the graph builders of a run read.
    specs: &'a Arc<CallSpecs>,
    /// The specs that a graph builder reads when it runs on a check input.
    check_input_specs: Arc<CallSpecs>,
    core_codec: &'a Arc<dyn perennial_core::values::ValueCodec>,
    run_limits: &'a mut Vec<DeclaredRunLimit>,
    error_codes: &'a mut Vec<DeclaredErrorCode>,
    workflow_code: WorkflowCode,
    value_types: &'a mut ValueTypes,
    body_scans: Vec<DurableBodyScan>,
    blueprints: Vec<BuiltBlueprint>,
    problems: &'a mut Vec<CheckProblem>,
    client_problems: &'a mut Vec<ClientCheckProblem>,
}

/// Merges the version `entry` into the declaration of its workflow (one declaration per name, with the form of its
/// first version), in the order of the definitions:
/// - `signals`: each distinct pair of a signal name and a buffer limit once. A name with two limits is two entries,
///   and the core reports `SIGNAL_BUFFER_LIMIT_CONFLICT`.
/// - `published_value_names`: a name of the version is appended until the list holds it as many times as the version
///   lists it. A version that lists a name twice leaves it twice, and the core reports `PUBLISHED_VALUE_NAME_REPEATED`;
///   two versions that list it once leave it once.
///
/// The version's own signal list is sent as declared (the core reports `SIGNAL_NAME_REPEATED` for a name listed twice
/// on it), and a version whose form is not the workflow's form is the core's `WORKFLOW_FORM_MISMATCH`. This function
/// reports no problem.
fn merge_workflow(
    workflows: &mut Vec<DeclaredWorkflow>,
    entry: &WorkflowEntry,
    form: WorkflowForm,
) {
    let position = match workflows.iter().position(|wf| wf.name == entry.name) {
        Some(position) => position,
        None => {
            workflows.push(DeclaredWorkflow {
                name: entry.name.to_owned(),
                form,
                signals: Vec::new(),
                published_values: Vec::new(),
                site: entry.site.clone(),
            });
            workflows.len() - 1
        }
    };
    let workflow = &mut workflows[position];
    for signal in entry.signals() {
        let declared = DeclaredSignal {
            name: signal.name.to_owned(),
            buffer_limit: DeclaredNumber::from(signal.buffer_limit),
            match_key_rule: signal.match_key_rule,
            site: DefinitionSite::NotCaptured,
        };
        if !workflow.signals.contains(&declared) {
            workflow.signals.push(declared);
        }
    }
    let version_names = entry.published();
    for name in version_names {
        let in_version = version_names.iter().filter(|other| *other == name).count();
        let in_workflow = workflow
            .published_values
            .iter()
            .filter(|other| other.name.as_str() == *name)
            .count();
        if in_workflow < in_version {
            workflow
                .published_values
                .push(declared_published_value((*name).to_owned()));
        }
    }
}

/// The task and workflow targets of the nodes of `blueprint`, in the order of the nodes. Pure.
fn node_targets(
    blueprint: &perennial_core::host::GraphBlueprint,
) -> impl Iterator<Item = WaitTarget> {
    blueprint.nodes.iter().filter_map(|node| match &node.kind {
        GraphNodeKind::Task(task_node) => Some(WaitTarget::Task(task_node.task_name.clone())),
        GraphNodeKind::ChildWorkflow(child_node) => {
            Some(WaitTarget::Workflow(child_node.workflow_name.clone()))
        }
        GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => None,
    })
}

/// The listed task and workflow targets of the nodes of `blueprint`, added to `targets` once each. A target that the
/// definitions do not list is left out: the core refuses it at its node (`NODE_DEFINITION_NOT_IN_DEFINITIONS`).
fn push_node_targets(
    targets: &mut Vec<WaitTarget>,
    blueprint: &perennial_core::host::GraphBlueprint,
    registry: &Registry,
) {
    for target in node_targets(blueprint) {
        if is_listed(registry, &target) {
            push_unique_wait_target(targets, target);
        }
    }
}

/// The targets that the scan of the graph builder of `entry` names, on whatever branch their node is, added to `targets`
/// once each. A target that the definitions do not list is added too, so the core refuses it
/// (`DEFINITION_REFERENCED_NOT_LISTED`), except when a node of a checked graph has it: the core refuses that node.
fn push_scanned_node_targets(
    targets: &mut Vec<WaitTarget>,
    entry: &WorkflowEntry,
    out: &WorkflowOutputs<'_>,
) {
    let version = declared_version(entry.version);
    let is_in_a_checked_graph = |target: &WaitTarget| {
        out.blueprints
            .iter()
            .filter(|built| built.workflow_name == entry.name && built.version == version)
            .any(|built| match &built.answer {
                BuilderAnswer::Graph(blueprint) => {
                    node_targets(blueprint).any(|node| &node == target)
                }
                BuilderAnswer::DataTooLong { .. } => false,
            })
    };
    let named = entry.scanned_targets().named.iter().copied();
    for target in named.map(wait_target_of) {
        if is_listed(out.registry, &target) || !is_in_a_checked_graph(&target) {
            push_unique_wait_target(targets, target);
        }
    }
}

/// The build context of a check input `plain` of the graph `name` at `version`: a root run that a caller sent, with the
/// input in its stored form (the plain codec byte, then the JSON).
pub(crate) fn check_input_context(
    name: &str,
    version: WorkflowVersionNumber,
    plain: &[u8],
) -> perennial_core::host::GraphBuildContext {
    let mut stored = Vec::with_capacity(1 + plain.len());
    stored.push(0x00);
    stored.extend_from_slice(plain);
    perennial_core::host::GraphBuildContext {
        workflow_run_id: uuid::Uuid::nil(),
        root_workflow_run_id: uuid::Uuid::nil(),
        parent_workflow_run_id: None,
        workflow_name: name.to_owned(),
        version: version.get(),
        origin: perennial_core::host::WorkflowRunOrigin::SentByCaller,
        root_origin: perennial_core::host::WorkflowRunOrigin::SentByCaller,
        depth: 0,
        plain_input: Some(plain.to_vec()),
        stored_input: stored,
    }
}

/// The problem of a builder that stopped on the check input at the position `index` of the graph version `entry`: at the
/// builder call with the mistake, or at the definition when the stop has no such call. Pure.
fn build_stopped_problem(
    entry: &WorkflowEntry,
    index: u16,
    stopped: &BuildStopped,
) -> ClientCheckProblem {
    let detail = format!("failed to build: {}", stopped.failure);
    let found = check_input_problem(entry, index, stopped.code, &detail);
    match &stopped.site {
        DefinitionSite::Captured(_) => found.with_location(stopped.site.location()),
        DefinitionSite::NotCaptured => found,
    }
}

/// A problem of this client about the check input at the position `index` of the graph version `entry`. Pure.
fn check_input_problem(
    entry: &WorkflowEntry,
    index: u16,
    code: ClientCheckCode,
    detail: &str,
) -> ClientCheckProblem {
    let subject = CheckSubject::CheckInput {
        name: entry.name.to_owned(),
        version: declared_version(entry.version),
        index,
    };
    ClientCheckProblem::new(code, subject, detail).with_location(entry.site.location())
}

/// `CHILD_NESTING_CANNOT_END` for the check input `plain` at the position `index` of the graph version `entry`, whose
/// builder made `blueprint`. Effects: runs the builders of the child graphs.
fn nesting_problem(
    entry: &WorkflowEntry,
    index: u16,
    version: WorkflowVersionNumber,
    plain: &[u8],
    blueprint: &perennial_core::host::GraphBlueprint,
    out: &WorkflowOutputs<'_>,
) -> Option<ClientCheckProblem> {
    let checked = NestedRun {
        workflow_name: entry.name.to_owned(),
        version,
        input_json: plain.to_vec(),
    };
    let specs = &out.check_input_specs;
    let at = match nesting_of_check_input(&checked, blueprint, out.registry, specs) {
        NestingWalk::Ends { .. } => return None,
        NestingWalk::CannotEnd { at } => at,
    };
    let detail = format!(
        "unbounded child graph nesting at {} version {}",
        at.workflow_name,
        at.version.get()
    );
    let code = ClientCheckCode::ChildNestingCannotEnd;
    Some(check_input_problem(entry, index, code, &detail))
}

/// Runs the builder of a graph version on each of its check inputs: each blueprint goes to the check, and the targets
/// of its nodes are the step targets of the version. A check input that does not encode, a builder that fails on one,
/// and child graphs that nest with no end are problems of this client. The builder runs only for a version that the
/// code keys hold (`code_version`).
fn build_check_inputs(
    entry: &WorkflowEntry,
    spec: &crate::registry::GraphSpecData,
    build_check: &GraphBuildCheck,
    out: &mut WorkflowOutputs<'_>,
) -> Vec<WaitTarget> {
    let mut step_targets: Vec<WaitTarget> = Vec::new();
    let Some(version) = code_version(entry.version) else {
        return step_targets;
    };
    for (index, input) in spec
        .check_inputs
        .iter()
        .enumerate()
        .take(GRAPH_CHECK_INPUT_MAXIMUM)
    {
        let Ok(position) = u16::try_from(index) else {
            break;
        };
        let plain = match input {
            Ok(text) => text.get().as_bytes(),
            Err(cause) => {
                out.client_problems.push(check_input_problem(
                    entry,
                    position,
                    ClientCheckCode::GraphCheckInputDoesNotEncode,
                    &format!("does not encode as JSON: {cause}"),
                ));
                continue;
            }
        };
        let ctx = check_input_context(entry.name, version, plain);
        match build_check(&out.check_input_specs, &ctx) {
            Ok(built) => {
                let node_sites = built.node_sites();
                let blueprint = built.blueprint;
                push_node_targets(&mut step_targets, &blueprint, out.registry);
                let nesting = nesting_problem(entry, position, version, plain, &blueprint, out);
                out.client_problems.extend(nesting);
                out.blueprints.push(BuiltBlueprint {
                    workflow_name: entry.name.to_owned(),
                    version: declared_version(entry.version),
                    check_input: ctx.stored_input,
                    answer: BuilderAnswer::Graph(blueprint),
                    node_sites,
                });
            }
            Err(stopped) => out
                .client_problems
                .push(build_stopped_problem(entry, position, &stopped)),
        }
    }
    step_targets
}

/// `BODY_SCAN_BOUND_REACHED` for a version whose body or builder the attribute scan could not read to its end. The
/// core gives it the severity of a finding: `check` lists it and `create` goes on.
fn body_scan_bound_problem(entry: &WorkflowEntry) -> Option<ClientCheckProblem> {
    match entry.body_read() {
        BodyRead::Finished => None,
        BodyRead::CutShort { depth_limit } => Some(ClientCheckProblem::new(
            ClientCheckCode::BodyScanBoundReached,
            CheckSubject::WorkflowVersion {
                name: entry.name.to_owned(),
                version: declared_version(entry.version),
            },
            &format!(
                "the scan stopped at a group nested deeper than {depth_limit}; the rest of the body is not scanned"
            ),
        ).with_location(entry.site.location())),
    }
}

/// The body of a workflow version as declared, with its code registered under its key and its step targets.
///
/// The step limit of a durable body's segments is the checked declaration of the version; the code holds no copy.
fn version_body(
    entry: &WorkflowEntry,
    out: &mut WorkflowOutputs<'_>,
) -> (DeclaredVersionBody, Vec<WaitTarget>) {
    let key = code_key(entry);
    if let Some(key) = &key {
        register_workflow_value_types(out.value_types, key, entry);
    }
    out.client_problems.extend(body_scan_bound_problem(entry));
    out.client_problems.extend(wait_target_problems(entry));
    match &entry.kind {
        WorkflowKindEntry::Durable {
            blocking,
            spec,
            error_codes,
            body,
        } => {
            let body_kind = match blocking {
                true => BodyKind::Blocking,
                false => BodyKind::Async,
            };
            push_unique_error_codes(out.error_codes, error_codes);
            if let Some(key) = &key {
                // A second body of one version is not registered: the core reports the version listed twice.
                let _listed_twice = out.workflow_code.register_durable(
                    key.clone(),
                    body(Arc::clone(out.specs), Arc::clone(out.core_codec)),
                );
            }
            let declared = DeclaredVersionBody::DurableFunction {
                segment_limit: DeclaredNumber::from(spec.max_steps_per_segment),
                observed_definitions: entry
                    .other_targets()
                    .iter()
                    .copied()
                    .map(wait_target_of)
                    .collect(),
                sent_definitions: listed_sent_targets(spec, out.registry),
            };
            out.client_problems
                .extend(observed_runs_not_declared_problems(entry));
            out.client_problems
                .extend(patch_not_declared_problems(entry, spec));
            out.body_scans.push(body_scan_of(entry, spec, body_kind));
            let step_definitions = durable_step_targets(entry, out.registry);
            if let Some(key) = &key {
                for target in &step_definitions {
                    let WaitTarget::Task(step) = target else {
                        continue;
                    };
                    let Ok(step) = RegisteredName::new(step.clone()) else {
                        continue;
                    };
                    let Some(check) = out
                        .value_types
                        .get(&StoredValueOwner::TaskOutcome(step.clone()))
                        .map(Arc::clone)
                    else {
                        continue;
                    };
                    let _prev = out.value_types.insert(
                        StoredValueOwner::DurableStepOutcome {
                            function: key.name.clone(),
                            version: key.version,
                            step,
                        },
                        check,
                    );
                }
            }
            (declared, step_definitions)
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
            push_scanned_node_targets(&mut step_targets, entry, out);
            for target in entry.other_targets().iter().copied().map(wait_target_of) {
                push_unique_wait_target(&mut step_targets, target);
            }
            let declared = DeclaredVersionBody::Graph {
                check_input_count: spec.check_inputs.len(),
            };
            (declared, step_targets)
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
        wake_up_queue: execution
            .queue_set
            .then(|| execution.queue.name().to_owned()),
        wake_up_priority: execution
            .queue_set
            .then(|| DeclaredNumber::from(execution.queue.priority())),
        execution_mode: execution_mode_of(execution.kind),
        run_limit: entry.run_limit().map(binding_of),
        retention: entry
            .declared_retention()
            .explicit()
            .map(declared_retention),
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
        site: entry.site.clone(),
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
        if let Some(limit) = entry.run_limit() {
            collect_run_limit(limit, out.run_limits);
        }
        merge_workflow(&mut workflows, entry, form);
        let (body, step_definitions) = version_body(entry, out);
        workflow_versions.push(declared_workflow_version(entry, body, step_definitions));
    }
    (workflows, workflow_versions)
}

// ---------------------------------------------------------------------------------------------------------------------
// The panic strategy of the build
// ---------------------------------------------------------------------------------------------------------------------

/// What a panic does in the build of the program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PanicStrategy {
    /// A panic unwinds the stack: Perennial catches the panic of a body, and a blocking durable body suspends by
    /// unwinding.
    Unwind,
    /// A panic ends the process (`panic = "abort"`).
    Abort,
}

impl PanicStrategy {
    /// The panic strategy of this build. Pure.
    ///
    /// `cfg!(panic = ..)` reads the strategy that this crate is compiled with. Cargo compiles every crate of a program
    /// with the `panic` setting of the profile of the final build (a profile cannot set `panic` for one package), so
    /// the value is the strategy of the program. A test build unwinds whatever the profile sets (Cargo ignores `panic`
    /// for tests), so a check that runs in a test reads `Unwind`, and `Client::create` in the program's own binary
    /// reads the profile of that binary. Every strategy that does not unwind is `Abort`.
    pub(crate) const fn of_this_build() -> PanicStrategy {
        match cfg!(panic = "unwind") {
            true => PanicStrategy::Unwind,
            false => PanicStrategy::Abort,
        }
    }
}

/// Whether the body of the workflow version `entry` suspends by unwinding: a blocking durable body does; an async
/// durable body and a graph builder do not. Pure.
fn suspends_by_unwinding(entry: &WorkflowEntry) -> bool {
    match &entry.kind {
        WorkflowKindEntry::Durable { blocking, .. } => *blocking,
        WorkflowKindEntry::Graph { .. } => false,
    }
}

/// The problems of a build with the panic strategy `strategy`. A build that unwinds has none. A build that aborts has
/// `PANIC_STRATEGY_IS_ABORT` about the program, and `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` about each version of
/// `registry` whose body suspends by unwinding. Pure.
pub(crate) fn panic_strategy_problems(
    registry: &Registry,
    strategy: PanicStrategy,
) -> Vec<ClientCheckProblem> {
    match strategy {
        PanicStrategy::Unwind => Vec::new(),
        PanicStrategy::Abort => {
            let program = ClientCheckProblem::new(
                ClientCheckCode::PanicStrategyIsAbort,
                CheckSubject::Program,
                "the build does not unwind a panic (panic = \"abort\"); a panic of a body or a builder ends the \
                 process instead of failing its call",
            );
            let blocking_bodies = registry
                .workflows
                .iter()
                .filter(|entry| suspends_by_unwinding(entry))
                .map(|entry| {
                    ClientCheckProblem::new(
                        ClientCheckCode::BlockingDurableBodyNeedsPanicUnwind,
                        CheckSubject::WorkflowVersion {
                            name: entry.name.to_owned(),
                            version: declared_version(entry.version),
                        },
                        "the blocking body suspends by unwinding, and the build does not unwind a panic \
                         (panic = \"abort\"); each suspend would end the process",
                    ).with_location(entry.site.location())
                });
            std::iter::once(program).chain(blocking_bodies).collect()
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules, retention classes and the cluster
// ---------------------------------------------------------------------------------------------------------------------

/// The target of a schedule as declared, and the problem of a target that no definition of the registry declares:
/// the retention of an unlisted target that the schedule names no retention for is unknown, so no retention is made
/// up (`DeclaredTargetRetention::TargetNotListed`). The core reports an unlisted target of a schedule that it reads;
/// the returned problem is for a schedule that its input or pattern keeps from the core. A workflow target has no
/// place for a deadline or a priority: an option of the schedule that its target does not take is a problem of this
/// client (`schedule_option_problem`).
fn declared_schedule_target(
    entry: &CodeScheduleEntry,
    registry: &Registry,
) -> (DeclaredScheduleTarget, Option<CheckProblem>) {
    match entry.target.kind {
        ScheduleTargetKind::Task => {
            let target_entry = registry.task(entry.target.name);
            let unlisted = target_entry.is_none().then(|| {
                problem(
                    CoreCheckCode::DefinitionReferencedNotListed,
                    &format!("schedule {}", entry.name),
                    format!(
                        "task `{}` is named and is not in the definitions",
                        entry.target.name
                    ),
                )
            });
            let retention = match (entry.retention, target_entry) {
                (Some(retention), _) => {
                    DeclaredTargetRetention::Resolved(declared_retention(retention))
                }
                (None, Some(target_entry)) => DeclaredTargetRetention::Resolved(
                    declared_retention(target_entry.spec.retention.resolved()),
                ),
                (None, None) => DeclaredTargetRetention::TargetNotListed,
            };
            (
                DeclaredScheduleTarget::Task {
                    task_name: entry.target.name.to_owned(),
                    priority: entry.priority.map(DeclaredNumber::from),
                    deadline_after_micros: entry.start_within.map(DeclaredNumber::microseconds_of),
                    retention,
                },
                unlisted,
            )
        }
        ScheduleTargetKind::Workflow => {
            let Some(version) = entry.target.workflow_version else {
                crate::link::defect(
                    format!("schedule {}", entry.name),
                    "the target of a workflow schedule carries the version of its workflow call"
                        .to_owned(),
                )
            };
            let target_entry = registry.workflow(entry.target.name, version);
            let unlisted = target_entry.is_none().then(|| {
                if registry.latest_workflow(entry.target.name).is_none() {
                    problem(
                        CoreCheckCode::DefinitionReferencedNotListed,
                        &format!("schedule {}", entry.name),
                        format!(
                            "workflow `{}` is named and is not in the definitions",
                            entry.target.name
                        ),
                    )
                } else {
                    problem(
                        CoreCheckCode::DefinitionReferencedNotListed,
                        &format!("schedule {}", entry.name),
                        format!(
                            "workflow version `{} version {version}` is named and is not in the definitions",
                            entry.target.name
                        ),
                    )
                }
            });
            let retention = match (entry.retention, target_entry) {
                (Some(retention), _) => {
                    DeclaredTargetRetention::Resolved(declared_retention(retention))
                }
                (None, Some(target_entry)) => {
                    DeclaredTargetRetention::Resolved(declared_retention(target_entry.retention()))
                }
                (None, None) => DeclaredTargetRetention::TargetNotListed,
            };
            (
                DeclaredScheduleTarget::Workflow {
                    workflow_name: entry.target.name.to_owned(),
                    version: declared_version(version),
                    retention,
                },
                unlisted,
            )
        }
    }
}

/// `SCHEDULE_OPTION_NOT_FOR_TARGET`: one problem for the schedule `entry` that names an option that its target does
/// not take, naming every such option: an option of the target call (a schedule takes none), and `start_within` or
/// `priority` of the schedule on a workflow target. None when it names no such option. Pure.
fn schedule_option_problem(entry: &CodeScheduleEntry) -> Option<ClientCheckProblem> {
    let schedule_options: Vec<&'static str> = match entry.target.kind {
        ScheduleTargetKind::Task => Vec::new(),
        ScheduleTargetKind::Workflow => [
            entry.start_within.map(|_| "start_within"),
            entry.priority.map(|_| "priority"),
        ]
        .into_iter()
        .flatten()
        .collect(),
    };
    let call_options = &entry.target.forbidden_options;
    let parts: Vec<String> = [
        (!call_options.is_empty()).then(|| {
            format!(
                "the target call sets {}, which a schedule does not take",
                call_options.join(", ")
            )
        }),
        (!schedule_options.is_empty()).then(|| {
            format!(
                "the schedule sets {}, which a workflow target does not take",
                schedule_options.join(", ")
            )
        }),
    ]
    .into_iter()
    .flatten()
    .collect();
    match parts.is_empty() {
        true => None,
        false => Some(
            ClientCheckProblem::new(
                ClientCheckCode::ScheduleOptionNotForTarget,
                CheckSubject::Schedule {
                    name: entry.name.clone(),
                },
                &parts.join("; "),
            )
            .with_location(entry.site.location()),
        ),
    }
}

/// The pattern of the schedule `entry` as the core reads it, or none with its problems in `problems`: a text that the
/// core's pattern parse refuses gives the core's code of its cause (`CRON_EXPRESSION_MALFORMED`,
/// `DURATION_NOT_WHOLE_SECONDS` or `VALUE_OUT_OF_BOUND`, `schedule_pattern_text_problems`), and values that make no
/// pattern (an hour above 23) are `VALUE_OUT_OF_BOUND`.
fn schedule_pattern(entry: &CodeScheduleEntry, problems: &mut Vec<CheckProblem>) -> Option<String> {
    match &entry.pattern {
        // The core check parses the declared pattern text and reports its code, beside
        // the other problems of the schedule.
        PatternData::Document(text) => Some(text.clone()),
        PatternData::Invalid(reason) => {
            problems.push(problem(
                CoreCheckCode::ValueOutOfBound,
                &format!("schedule {}", entry.name),
                format!("the pattern values make no pattern: {reason}"),
            ));
            None
        }
    }
}

/// The declared schedule of `entry`, or none when its input does not encode or its pattern is refused. Every problem
/// of the schedule is listed: an option that its target does not take, an input that does not encode, a refused
/// pattern.
fn compile_code_schedule(
    entry: &CodeScheduleEntry,
    registry: &Registry,
    problems: &mut Vec<CheckProblem>,
    client_problems: &mut Vec<ClientCheckProblem>,
) -> Option<DeclaredCodeSchedule> {
    client_problems.extend(schedule_option_problem(entry));
    let input = match &entry.target.input {
        Ok(bytes) => Some(bytes.clone()),
        Err(cause) => {
            client_problems.push(
                ClientCheckProblem::new(
                    ClientCheckCode::ScheduleInputDoesNotFit,
                    CheckSubject::Schedule {
                        name: entry.name.to_owned(),
                    },
                    &format!("schedule input does not encode as JSON: {cause}"),
                )
                .with_location(entry.site.location()),
            );
            None
        }
    };
    let pattern_text = schedule_pattern(entry, problems);
    let (target, unlisted) = declared_schedule_target(entry, registry);
    let (Some(input), Some(pattern_text)) = (input, pattern_text) else {
        problems.extend(unlisted);
        return None;
    };
    Some(DeclaredCodeSchedule {
        name: entry.name.to_owned(),
        target,
        pattern_text,
        time_zone: entry.timezone.name().to_owned(),
        catch_up: DeclaredNumber::from(entry.catch_up),
        input: input.into_bytes(),
        site: entry.site.clone(),
    })
}

/// The declared schedule set of the app. A schedule that does not compile is left out, and its problem is listed.
fn declared_code_schedules(
    registry: &Registry,
    problems: &mut Vec<CheckProblem>,
    client_problems: &mut Vec<ClientCheckProblem>,
) -> DeclaredCodeSchedules {
    let ScheduleSetEntry::Set {
        name,
        schedules,
        site,
    } = &registry.schedules
    else {
        return DeclaredCodeSchedules::NoSet;
    };
    DeclaredCodeSchedules::Set(DeclaredScheduleSet {
        name: name.clone(),
        schedules: schedules
            .iter()
            .filter_map(|entry| compile_code_schedule(entry, registry, problems, client_problems))
            .collect(),
        site: site.clone(),
    })
}

fn push_retention_class(
    classes: &mut Vec<DeclaredRetentionClass>,
    family: RetentionFamily,
    retention: DeclaredRetention,
) {
    let class = DeclaredRetentionClass {
        family,
        retention,
        site: DefinitionSite::NotCaptured,
    };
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
        let retention = declared_retention(entry.spec.retention.resolved());
        push_retention_class(&mut classes, RetentionFamily::Task, retention);
    }
    for entry in &registry.workflows {
        let retention = declared_retention(entry.retention());
        push_retention_class(&mut classes, RetentionFamily::Workflow, retention);
    }
    for schedule in code_schedules {
        let Some(class) = schedule.target.retention_class() else {
            continue;
        };
        push_retention_class(&mut classes, class.family, class.retention);
    }
    classes
}

/// The settings of the cluster as declared: each number as given, each window as a number of days.
fn declared_cluster_settings(cluster: &Cluster) -> DeclaredClusterSettings {
    DeclaredClusterSettings {
        stored_value_limit: match cluster.stored_value_limit {
            StoredValueLimit::AtMostBytes(bytes) => {
                DeclaredStoredValueLimit::AtMostBytes(declared_whole(u128::from(bytes)))
            }
            StoredValueLimit::LargestStorable => DeclaredStoredValueLimit::LargestStorable,
        },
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
        suspected_tasks: match cluster.suspected_tasks {
            crate::client::SuspectedTasks::TestAlone => {
                perennial_core::definitions::SuspectedTasks::TestAlone
            }
            crate::client::SuspectedTasks::KeepShared => {
                perennial_core::definitions::SuspectedTasks::KeepShared
            }
        },
        site: DefinitionSite::NotCaptured,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The app
// ---------------------------------------------------------------------------------------------------------------------

/// The declared tasks of the registry (its queued tasks, then its database step tasks), the error codes that they
/// declare, and the stored options text of each task for its inline and database steps (`step_options_text`).
struct DeclaredTasks {
    tasks: Vec<DeclaredTask>,
    error_codes: Vec<DeclaredErrorCode>,
    task_option_texts: HashMap<&'static str, String>,
    db_step_option_texts: HashMap<&'static str, String>,
}

/// The declared tasks of `registry` (its queued tasks, then its database step tasks), with each distinct run limit
/// declaration of the queued tasks added to `run_limits`. A repeated task name keeps the stored options text of its
/// first declaration; the core reports the repeat (`TASK_NAME_REPEATED`).
fn declared_tasks(registry: &Registry, run_limits: &mut Vec<DeclaredRunLimit>) -> DeclaredTasks {
    let mut declared = DeclaredTasks {
        tasks: Vec::new(),
        error_codes: Vec::new(),
        task_option_texts: HashMap::new(),
        db_step_option_texts: HashMap::new(),
    };
    for entry in &registry.tasks {
        if let Some(limit) = &entry.spec.run_limit {
            collect_run_limit(limit, run_limits);
        }
        push_unique_error_codes(&mut declared.error_codes, entry.error_codes);
        let task = declared_task(entry);
        if let Some(text) = step_options_text(&task) {
            let _first_kept = declared.task_option_texts.entry(entry.name).or_insert(text);
        }
        declared.tasks.push(task);
    }
    for entry in &registry.database_steps {
        push_unique_error_codes(&mut declared.error_codes, entry.error_codes);
        let task = declared_database_step(entry);
        if let Some(text) = step_options_text(&task) {
            let _first_kept = declared
                .db_step_option_texts
                .entry(entry.name)
                .or_insert(text);
        }
        declared.tasks.push(task);
    }
    declared
}

/// Adds the input and outcome type checks of the task `name` to `value_types`, unless they hold the types of a task of
/// that name already: the first declaration of a repeated name keeps its types.
fn register_task_value_types(
    value_types: &mut ValueTypes,
    name: &RegisteredName,
    input: &Arc<dyn StoredValueTypeCheck>,
    outcome: &Arc<dyn StoredValueTypeCheck>,
) {
    let _first_kept = value_types
        .entry(StoredValueOwner::TaskInput(name.clone()))
        .or_insert_with(|| Arc::clone(input));
    let _first_kept = value_types
        .entry(StoredValueOwner::TaskOutcome(name.clone()))
        .or_insert_with(|| Arc::clone(outcome));
}

/// The bodies of the queued tasks and the database step tasks, and their value types. The code registry takes the
/// body of the first declaration of each name that it takes; this function reports no problem:
/// - a repeated name keeps the first body (the core reports `TASK_NAME_REPEATED` from the declared tasks);
/// - a name that the registry refuses (an empty name, or a database step task name that is not a registered name) has
///   no body and no value types (the core reports `NAME_INVALID`, and asks no body for it).
fn task_bodies(
    registry: &Registry,
    specs: &Arc<CallSpecs>,
    value_types: &mut ValueTypes,
) -> (
    TaskRegistry,
    BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
) {
    let mut registered = TaskRegistry::new();
    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    for entry in &registry.tasks {
        if registered.contains(entry.name) {
            continue;
        }
        // An empty name is refused, and nothing is registered under it.
        let Ok(()) = registered.register(entry.name, (entry.body)(Arc::clone(specs))) else {
            continue;
        };
        if let Ok(name) = RegisteredName::new(entry.name.to_owned()) {
            register_task_value_types(
                value_types,
                &name,
                &entry.input_type_check,
                &entry.outcome_type_check,
            );
        }
    }
    for entry in &registry.database_steps {
        let Ok(name) = RegisteredName::new(entry.name.to_owned()) else {
            continue;
        };
        if database_steps.contains_key(&name) {
            continue;
        }
        let _absent = database_steps.insert(name.clone(), (entry.body)(Arc::clone(specs)));
        register_task_value_types(
            value_types,
            &name,
            &entry.input_type_check,
            &entry.outcome_type_check,
        );
    }
    (registered, database_steps)
}

/// The stored value limit of `cluster` as the bodies of an app read it. A declared limit that does not fit `usize` is
/// `CallValueLimit::AboveUsize`: it is above `STORED_VALUE_MAXIMUM`, which the check refuses, so no body of the app
/// runs with it. Pure.
pub(crate) fn stored_value_limit_of(cluster: &Cluster) -> CallValueLimit {
    let declared_bytes = match cluster.stored_value_limit {
        StoredValueLimit::AtMostBytes(bytes) => bytes,
        StoredValueLimit::LargestStorable => {
            return CallValueLimit::Bytes(perennial_core::values::STORED_VALUE_MAXIMUM);
        }
    };
    match usize::try_from(declared_bytes) {
        Ok(bytes) => CallValueLimit::Bytes(bytes),
        Err(_above_usize) => CallValueLimit::AboveUsize { declared_bytes },
    }
}

/// The call specs that the bodies of the app read: the stored options texts of the steps and the stored value limit of
/// the cluster (`stored_value_limit_of`).
fn call_specs_of(registry: &Registry, declared: &DeclaredTasks) -> Arc<CallSpecs> {
    Arc::new(registry.call_specs_with(
        &declared.task_option_texts,
        &declared.db_step_option_texts,
        stored_value_limit_of(&registry.cluster),
    ))
}

/// Makes the declared definitions and the code parts of `registry`, under its cluster settings, the optional
/// value codec `codec`, optional child start hook `child_start`, and the panic strategy `panic_strategy` of the build.
pub(crate) fn compile(
    registry: &Registry,
    codec: Option<&Arc<dyn ValueCodec>>,
    child_start: Option<&ChildProcessStart>,
    panic_strategy: PanicStrategy,
) -> Compiled {
    let mut problems: Vec<CheckProblem> = Vec::new();
    let mut client_problems: Vec<ClientCheckProblem> =
        panic_strategy_problems(registry, panic_strategy);
    client_problems.extend(run_limit_key_problems(registry));
    client_problems.extend(unread_stop_request_problems(registry));
    let mut run_limits: Vec<DeclaredRunLimit> = Vec::new();
    let mut value_types: ValueTypes = BTreeMap::new();

    let mut declared = declared_tasks(registry, &mut run_limits);
    let specs = call_specs_of(registry, &declared);
    let core_codec = crate::bodies::core_codec_of(codec);
    let (tasks, database_steps) = task_bodies(registry, &specs, &mut value_types);

    let mut outputs = WorkflowOutputs {
        registry,
        specs: &specs,
        check_input_specs: Arc::new(specs.for_check_inputs()),
        core_codec: &core_codec,
        run_limits: &mut run_limits,
        error_codes: &mut declared.error_codes,
        workflow_code: WorkflowCode::new(),
        value_types: &mut value_types,
        body_scans: Vec::new(),
        blueprints: Vec::new(),
        problems: &mut problems,
        client_problems: &mut client_problems,
    };
    let (workflows, workflow_versions) = compile_workflows(registry, &mut outputs);
    let WorkflowOutputs {
        workflow_code,
        body_scans,
        blueprints,
        ..
    } = outputs;

    let code_schedules = declared_code_schedules(registry, &mut problems, &mut client_problems);

    let definitions = DeclaredDefinitions {
        queues: declared_queues(registry),
        retention_classes: retention_classes(registry, code_schedules.listed()),
        default_retention: registry
            .default_retention
            .explicit()
            .map(declared_retention),
        error_codes: declared.error_codes,
        run_limits,
        tasks: declared.tasks,
        workflows,
        workflow_versions,
        code_schedules,
        cluster_settings: declared_cluster_settings(&registry.cluster),
        site: DefinitionSite::NotCaptured,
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
        record_unions: Vec::new(),
        body_scans,
        blueprints,
        refusals: problems,
        client_problems,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: Duration = Duration::from_secs(86_400);

    /// A window of whole days crosses as its days.
    /// Each form of the reuse delay reaches the core with its length and with the point from which it counts.
    #[test]
    fn a_reuse_delay_is_declared_with_the_point_from_which_it_counts() {
        let delay = std::time::Duration::from_secs(3);
        let declared = |reuse| super::declared_place_reuse(reuse);
        let take = declared(crate::definitions::PlaceReuseDelay::FromTake(delay));
        let end = declared(crate::definitions::PlaceReuseDelay::FromEnd(delay));
        assert_eq!(take.counts_from, super::PlaceReuseStart::Take);
        assert_eq!(end.counts_from, super::PlaceReuseStart::HolderEnd);
        assert_eq!(
            take.delay_micros,
            super::DeclaredNumber::microseconds_of(delay)
        );
        assert_eq!(end.delay_micros, take.delay_micros);
    }

    #[test]
    fn a_cluster_window_of_whole_days_crosses_as_its_days() {
        assert_eq!(declared_days(7 * DAY), DeclaredNumber::Whole(7));
        assert_eq!(declared_days(DAY), DeclaredNumber::Whole(1));
    }

    /// Any other window crosses as its decimal number of days, a text that `f64::from_str` reads and that is not the
    /// text of a whole number: the check refuses it with `DURATION_NOT_WHOLE_DAYS`. The expected texts are the
    /// lengths divided by 86,400 seconds: 36 h = 1.5 days; 7 days + 1 h = 7 + 1/24 = 7.041666...; 1 day + 1.5 s =
    /// 1 + 1.5/86,400 = 1.0000173611...; 1 ns = 1/86,400,000,000,000 = 0.0000000000000115..., cut at 14 digits.
    #[test]
    fn a_cluster_window_that_is_not_whole_days_crosses_as_its_decimal_days() {
        let cases = [
            (Duration::from_secs(36 * 60 * 60), "1.5"),
            (7 * DAY + Duration::from_secs(3_600), "7.04166666666666"),
            (DAY + Duration::from_millis(1_500), "1.00001736111111"),
            (Duration::from_nanos(1), "0.00000000000001"),
        ];
        for (duration, text) in cases {
            assert_eq!(
                declared_days(duration),
                DeclaredNumber::NotWhole {
                    text: text.to_owned()
                },
                "{duration:?}"
            );
            let read: f64 = text.parse().expect("a decimal number text");
            assert!(read > 0.0 && read.is_finite(), "{text}");
        }
    }

    /// The largest length crosses without an overflow: its whole days fit 64 bits, and its rest is a fraction.
    #[test]
    fn the_largest_window_crosses_as_its_decimal_days() {
        let declared = declared_days(Duration::MAX);
        let whole_days = u128::from(u64::MAX) / 86_400;
        match declared {
            DeclaredNumber::NotWhole { text } => {
                assert!(text.starts_with(&format!("{whole_days}.")), "{text}");
            }
            other @ (DeclaredNumber::Whole(_) | DeclaredNumber::WholeOutside64Bits { .. }) => {
                panic!("expected a number of days that is not whole, got {other:?}")
            }
        }
    }
}
