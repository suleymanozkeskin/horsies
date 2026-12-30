//! The parse of the declared definitions: every number against the bound of
//! its field, then the narrow [`AppDefinitions`] that registration reads.
//!
//! This is the one owner of the bound of every declared number: a number
//! outside its bound is `VALUE_OUT_OF_BOUND` with the field, the number as
//! the client wrote it and the bound. The narrow type of a field is built
//! only from a number inside its bound, and every bound is inside the narrow
//! type of its field.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::declarations::StoredValueLimitDeclaration;
use std::time::Duration;

use super::found::Found;
use super::parse_task::checked_task;
use crate::check::{CheckProblemCode, DefinitionSite};
use perennial_core_model::check_words::declared::{
    DeclaredClusterCap, DeclaredClusterSettings, DeclaredCodeSchedule, DeclaredCodeSchedules,
    DeclaredDefinitions, DeclaredHookDeadline, DeclaredHookTarget, DeclaredNumber, DeclaredQueue,
    DeclaredQueueCap, DeclaredRetention, DeclaredRunDeadline, DeclaredRunLimit,
    DeclaredScheduleTarget, DeclaredSignal, DeclaredStoredValueLimit, DeclaredStripes,
    DeclaredTargetRetention, DeclaredTask, DeclaredVersionBody, DeclaredWorkflow,
    DeclaredWorkflowVersion,
};
use perennial_core_model::check_words::defaults::effective_default_retention;
use perennial_core_model::core::config::queue::{DEFAULT_QUEUE_NAME, DEFAULT_QUEUE_PRIORITY};
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::TaskDeclaration;
use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, ClusterSettingsDeclaration, CodeScheduleDeclaration, CodeSchedules,
    EndHookDeadline, HookTargetSpec, PlaceReuse, QueueDeclaration, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, RunLimitDeclaration, ScheduleSetDeclaration,
    ScheduleTargetSpec, SegmentStepLimit, SignalDeclaration, WorkflowDeclaration,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration, BATCHES_AT_ONCE_MAXIMUM,
    DEADLINE_LENGTH_MAXIMUM, MAX_CLUSTER_WINDOW_DAYS, MAX_PRIORITY, MAX_SIGNAL_BUFFER_LIMIT,
    MIN_PRIORITY, RETENTION_PERIOD_MAXIMUM, RUN_LIMIT_MAXIMUM, STORED_VALUE_MIN_BYTES,
};
use perennial_core_model::core::defaults::MAX_STEPS_PER_SEGMENT_MAXIMUM;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::workflow::definition::{
    MAX_WORKFLOW_VERSION, MIN_WORKFLOW_VERSION,
};
use perennial_core_store::broker::registries::MAX_PERMIT_STRIPES;

/// The bound of a workflow version number: 1 to 32,767.
const VERSION_BOUND: (i64, i64) = (MIN_WORKFLOW_VERSION as i64, MAX_WORKFLOW_VERSION as i64);

/// The bound of a priority: 1 (the highest) to 100.
const PRIORITY_BOUND: (i64, i64) = (MIN_PRIORITY as i64, MAX_PRIORITY as i64);

/// The bound of a cap of running tasks (of a queue or of the cluster): 1 to
/// the `integer` that stores it.
const CAP_BOUND: (i64, i64) = (1, i32::MAX as i64);

/// The bound of the missed fires of a schedule that one pass fires: 1 to the
/// `integer` that stores it.
const CATCH_UP_BOUND: (i64, i64) = (1, i32::MAX as i64);

/// The bound of a deadline length and of the reuse delay of a run limit place
/// in microseconds: 1 to [`DEADLINE_LENGTH_MAXIMUM`] (the stored length).
const DEADLINE_LENGTH_BOUND: (i64, i64) = (1, DEADLINE_LENGTH_MAXIMUM.as_micros() as i64);

/// The length of `field` of `owner` in microseconds when it is inside
/// [`DEADLINE_LENGTH_BOUND`]; otherwise its problem in `found` and none.
fn deadline_length(
    found: &mut Found,
    (owner, field): (&str, &str),
    site: &DefinitionSite,
    micros: &DeclaredNumber,
) -> Option<Duration> {
    bounded_duration(
        found,
        (owner, field),
        site,
        micros,
        DurationUnit::Microseconds,
        DEADLINE_LENGTH_BOUND,
    )
    .map(Duration::from_micros)
}

/// The microseconds of a deadline length when they are inside
/// [`DEADLINE_LENGTH_BOUND`], with no problem: the parse of the declaration
/// that holds the length reports a length outside it. Pure.
pub(crate) fn deadline_length_micros(micros: &DeclaredNumber) -> Option<i64> {
    micros
        .whole()
        .filter(|value| (DEADLINE_LENGTH_BOUND.0..=DEADLINE_LENGTH_BOUND.1).contains(value))
}

/// The number of `field` of `owner` when it is whole and inside
/// `minimum..=maximum`, in the narrow type `T` of the field; otherwise
/// `VALUE_OUT_OF_BOUND` in `found` and none.
///
/// # Panics
///
/// When the bound is not inside `T`: the bound of a field is inside the type
/// that stores it.
pub(super) fn bounded<T: TryFrom<i64>>(
    found: &mut Found,
    (owner, field): (&str, &str),
    site: &DefinitionSite,
    number: &DeclaredNumber,
    (minimum, maximum): (i64, i64),
) -> Option<T> {
    let Some(value) = number
        .whole()
        .filter(|value| (minimum..=maximum).contains(value))
    else {
        found.add(
            CheckProblemCode::ValueOutOfBound,
            owner,
            &format!("`{field}` is {number}; the bound is {minimum}..={maximum}"),
            site.location(),
        );
        return None;
    };
    match T::try_from(value) {
        Ok(narrow) => Some(narrow),
        Err(_) => {
            panic!("the bound {minimum}..={maximum} of `{field}` is inside the type that stores it")
        }
    }
}

/// The unit of a declared duration: the fraction of it that a duration
/// cannot hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DurationUnit {
    /// A whole number of microseconds.
    Microseconds,
    /// A whole number of days.
    Days,
}

/// Why a declared duration number has no form in its field.
enum DurationRefusal {
    /// The number is zero or below.
    NotAboveZero,
    /// The number is above zero and has a fraction of its unit.
    NotWhole(DurationUnit),
    /// The number is not inside the bound of its field (a whole number
    /// above zero outside it, or a text that names no number).
    OutsideBound,
}

/// Why `number`, a duration above zero in `unit`, is refused by
/// `minimum..=maximum`; none when it is inside. Pure.
fn duration_refusal(
    number: &DeclaredNumber,
    unit: DurationUnit,
    (minimum, maximum): (i64, i64),
) -> Option<DurationRefusal> {
    match number {
        DeclaredNumber::Whole(value) if *value <= 0 => Some(DurationRefusal::NotAboveZero),
        DeclaredNumber::Whole(value) => {
            (!(minimum..=maximum).contains(value)).then_some(DurationRefusal::OutsideBound)
        }
        DeclaredNumber::WholeOutside64Bits { sign, .. } => match sign {
            crate::check::DeclaredSign::Negative => Some(DurationRefusal::NotAboveZero),
            crate::check::DeclaredSign::Positive => Some(DurationRefusal::OutsideBound),
        },
        DeclaredNumber::NotWhole { text } => match text.parse::<f64>() {
            Ok(value) if value <= 0.0 => Some(DurationRefusal::NotAboveZero),
            Ok(value) if value.is_finite() => Some(DurationRefusal::NotWhole(unit)),
            Ok(_) | Err(_) => Some(DurationRefusal::OutsideBound),
        },
    }
}

/// The duration of `field` of `owner` in `unit` when it is whole and inside
/// `minimum..=maximum` (a minimum of 1 or more), in the narrow type `T` of the
/// field; otherwise its problem in `found` and none: zero or below is
/// `DURATION_NOT_ABOVE_ZERO`, a fraction of the unit is
/// `DURATION_NOT_WHOLE_MICROSECONDS` or `DURATION_NOT_WHOLE_DAYS`, and the
/// rest is `VALUE_OUT_OF_BOUND`.
///
/// # Panics
///
/// When the bound is not inside `T`, or its minimum is not above zero.
pub(super) fn bounded_duration<T: TryFrom<i64>>(
    found: &mut Found,
    (owner, field): (&str, &str),
    site: &DefinitionSite,
    number: &DeclaredNumber,
    unit: DurationUnit,
    bound: (i64, i64),
) -> Option<T> {
    assert!(
        bound.0 >= 1,
        "the bound of the duration `{field}` starts above zero"
    );
    let Some(refusal) = duration_refusal(number, unit, bound) else {
        return bounded(found, (owner, field), site, number, bound);
    };
    let (code, rule) = match refusal {
        DurationRefusal::NotAboveZero => (
            CheckProblemCode::DurationNotAboveZero,
            "a duration is above zero".to_owned(),
        ),
        DurationRefusal::NotWhole(DurationUnit::Microseconds) => (
            CheckProblemCode::DurationNotWholeMicroseconds,
            "a duration is a whole number of microseconds".to_owned(),
        ),
        DurationRefusal::NotWhole(DurationUnit::Days) => (
            CheckProblemCode::DurationNotWholeDays,
            "a duration is a whole number of days".to_owned(),
        ),
        DurationRefusal::OutsideBound => (
            CheckProblemCode::ValueOutOfBound,
            format!("the bound is {}..={}", bound.0, bound.1),
        ),
    };
    found.add(
        code,
        owner,
        &format!("`{field}` is {number}; {rule}"),
        site.location(),
    );
    None
}

/// The version number of a declared version when it is inside its bound,
/// with no problem: the parse of the declaration that holds the version
/// reports a version outside it. Pure.
pub(crate) fn version_number(version: &DeclaredNumber) -> Option<i16> {
    version
        .whole()
        .filter(|value| (VERSION_BOUND.0..=VERSION_BOUND.1).contains(value))
        .and_then(|value| i16::try_from(value).ok())
}

/// The segment limit of a declared durable function body when it is inside
/// its bound, with no problem: the parse of the version reports a limit
/// outside it. Pure.
pub(crate) fn segment_limit(segment_limit: &DeclaredNumber) -> Option<SegmentStepLimit> {
    segment_limit
        .whole()
        .and_then(|limit| u32::try_from(limit).ok())
        .and_then(|limit| SegmentStepLimit::new(limit).ok())
}

fn checked_default_retention(
    declared: &DeclaredDefinitions,
    found: &mut Found,
) -> Option<RetentionKind> {
    let retention = match &declared.default_retention {
        Some(explicit) => explicit,
        None => &effective_default_retention(declared),
    };
    checked_retention(
        found,
        "definitions default_retention",
        &declared.site,
        retention,
    )
}

fn checked_task_entry(
    task: &DeclaredTask,
    default_retention: Option<RetentionKind>,
    listed_classes: &[RetentionClassDeclaration],
    classes_valid: bool,
    found: &mut Found,
) -> Option<TaskDeclaration> {
    let retention = match &task.placement {
        perennial_core_model::check_words::declared::DeclaredTaskPlacement::Queued {
            retention,
            ..
        } => Some(retention.as_ref()),
        perennial_core_model::check_words::declared::DeclaredTaskPlacement::DatabaseStep => None,
    };
    let resolved_retention = checked_definition_retention(
        found,
        &format!("task {}", task.name),
        &task.site,
        RetentionFamily::Task,
        retention,
        default_retention,
        listed_classes,
        classes_valid,
    );
    let mut declaration = checked_task(task, found)?;
    if let perennial_core_model::core::declarations::TaskPlacement::Queued { retention, .. } =
        &mut declaration.placement
    {
        *retention = resolved_retention;
    }
    Some(declaration)
}

fn checked_version_entry(
    version: &DeclaredWorkflowVersion,
    default_retention: Option<RetentionKind>,
    listed_classes: &[RetentionClassDeclaration],
    classes_valid: bool,
    found: &mut Found,
) -> Option<WorkflowVersionDeclaration> {
    let owner = format!(
        "workflow {} version {}",
        version.workflow_name, version.version
    );
    let retention = checked_definition_retention(
        found,
        &owner,
        &version.site,
        RetentionFamily::Workflow,
        Some(version.retention.as_ref()),
        default_retention,
        listed_classes,
        classes_valid,
    );
    let mut declaration = checked_version(version, found)?;
    declaration.retention = retention;
    Some(declaration)
}

/// The definitions that registration reads, built from `declared`, or none
/// when a number or a task option of it is refused. Each refusal that this
/// parse owns is a problem in `found`; the refusals of a task's retry codes
/// and of a cancel grace on a blocking shared task have their own rules.
pub(crate) fn checked_definitions(
    declared: &DeclaredDefinitions,
    found: &mut Found,
) -> Option<AppDefinitions> {
    let queues = checked_queues(&declared.queues, found);
    let retention_classes = all(declared.retention_classes.iter().map(|class| {
        checked_retention(found, "retention classes", &class.site, &class.retention).map(|kind| {
            RetentionClassDeclaration {
                family: class.family,
                kind,
            }
        })
    }));
    let default_retention = checked_default_retention(declared, found);
    let listed_classes = retention_classes.as_deref().unwrap_or(&[]);
    let classes_valid = retention_classes.is_some();
    let run_limits = all(declared
        .run_limits
        .iter()
        .map(|limit| checked_run_limit(limit, found)));
    let tasks = all(declared.tasks.iter().map(|task| {
        checked_task_entry(
            task,
            default_retention,
            listed_classes,
            classes_valid,
            found,
        )
    }));
    let workflows = all(declared
        .workflows
        .iter()
        .map(|workflow| checked_workflow(workflow, found)));
    let workflow_versions = all(declared.workflow_versions.iter().map(|version| {
        checked_version_entry(
            version,
            default_retention,
            listed_classes,
            classes_valid,
            found,
        )
    }));
    let code_schedules = checked_code_schedules(&declared.code_schedules, found);
    let cluster_settings = checked_cluster_settings(&declared.cluster_settings, found);
    Some(AppDefinitions {
        queues: queues?,
        retention_classes: retention_classes?,
        error_codes: declared
            .error_codes
            .iter()
            .map(|code| code.code.clone())
            .collect(),
        run_limits: run_limits?,
        tasks: tasks?,
        workflows: workflows?,
        workflow_versions: workflow_versions?,
        code_schedules: code_schedules?,
        cluster_settings: cluster_settings?,
    })
}

/// Every item, or none when one of them is none. It reads the whole
/// iterator, so every item adds its problems. Pure.
fn all<T>(items: impl Iterator<Item = Option<T>>) -> Option<Vec<T>> {
    let parsed: Vec<Option<T>> = items.collect();
    parsed.into_iter().collect()
}

/// The queues that registration and the worker read, or none when a number
/// of one of them is refused; each refusal is a problem in `found`.
pub(crate) fn checked_queues(
    queues: &[DeclaredQueue],
    found: &mut Found,
) -> Option<Vec<QueueDeclaration>> {
    all(queues.iter().map(|queue| checked_queue(queue, found)))
}

fn checked_queue(queue: &DeclaredQueue, found: &mut Found) -> Option<QueueDeclaration> {
    let owner = format!("queue {}", queue.name);
    let priority = bounded(
        found,
        (&owner, "priority"),
        &queue.site,
        &queue.priority,
        PRIORITY_BOUND,
    );
    let cap = checked_cap(
        found,
        (&owner, "cap"),
        &queue.site,
        &queue_cap_as_cluster(&queue.cap),
    );
    let (permit_limit, stripe_count) = match cap? {
        None => (None, None),
        Some(cap) => (Some(cap.limit), cap.stripes),
    };
    Some(QueueDeclaration {
        name: queue.name.clone(),
        priority: priority?,
        permit_limit,
        stripe_count,
    })
}

/// The cap of a queue in the form of the cluster cap: both are a limit of
/// running tasks with a permit pool of stripes. Pure.
fn queue_cap_as_cluster(cap: &DeclaredQueueCap) -> DeclaredClusterCap {
    match cap {
        DeclaredQueueCap::Unlimited => DeclaredClusterCap::Unlimited,
        DeclaredQueueCap::AtMost { limit, stripes } => DeclaredClusterCap::AtMost {
            limit: limit.clone(),
            stripes: stripes.clone(),
        },
    }
}

/// The cap `cap` of the field `field`: none for no cap. A limit is 1 to
/// 2,147,483,647; its stripes are 1 to `min(64, limit)`. The outer none is a
/// refused cap.
fn checked_cap(
    found: &mut Found,
    (owner, field): (&str, &str),
    site: &DefinitionSite,
    cap: &DeclaredClusterCap,
) -> Option<Option<ClusterCapDeclaration>> {
    let (limit, stripes) = match cap {
        DeclaredClusterCap::Unlimited => return Some(None),
        DeclaredClusterCap::AtMost { limit, stripes } => (limit, stripes),
    };
    let limit: Option<i32> = bounded(found, (owner, field), site, limit, CAP_BOUND);
    // The stripes are judged also when the limit is refused: their bound
    // 1..=64 does not depend on it; with a limit, the top is
    // `min(64, limit)`.
    let top = limit.map_or(i64::from(MAX_PERMIT_STRIPES), |limit| {
        i64::from(MAX_PERMIT_STRIPES).min(i64::from(limit))
    });
    let stripes = match stripes {
        DeclaredStripes::Default => Some(None),
        DeclaredStripes::Count(count) => {
            let field = format!("{field}_stripes");
            bounded(found, (owner, &field), site, count, (1, top)).map(Some)
        }
    };
    Some(Some(ClusterCapDeclaration {
        limit: limit?,
        stripes: stripes?,
    }))
}

fn checked_retention(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    retention: &DeclaredRetention,
) -> Option<RetentionKind> {
    match retention {
        DeclaredRetention::Forever => Some(RetentionKind::Forever),
        DeclaredRetention::Days(days) => {
            let bound = (1, i64::from(RETENTION_PERIOD_MAXIMUM));
            bounded_duration(
                found,
                (owner, "retention days"),
                site,
                days,
                DurationUnit::Days,
                bound,
            )
            .map(|days| RetentionKind::Period { days })
        }
    }
}

fn checked_run_limit(limit: &DeclaredRunLimit, found: &mut Found) -> Option<RunLimitDeclaration> {
    let owner = format!("run limit {}", limit.name);
    let bound = (1, i64::from(RUN_LIMIT_MAXIMUM));
    let initial_max_open = bounded(
        found,
        (&owner, "initial_max_open"),
        &limit.site,
        &limit.initial_max_open,
        bound,
    );
    let place_reuse = match &limit.place_reuse {
        None => Some(None),
        Some(reuse) => deadline_length(
            found,
            (&owner, "place_reuse_delay"),
            &limit.site,
            &reuse.delay_micros,
        )
        .map(|delay| {
            Some(PlaceReuse {
                delay,
                counts_from: reuse.counts_from,
            })
        }),
    };
    Some(RunLimitDeclaration {
        name: limit.name.clone(),
        initial_max_open: initial_max_open?,
        place_reuse: place_reuse?,
        when_full: limit.when_full,
        key_field: limit.key_field.clone(),
        scope: limit.scope,
    })
}

fn checked_workflow(workflow: &DeclaredWorkflow, found: &mut Found) -> Option<WorkflowDeclaration> {
    let owner = format!("workflow {}", workflow.name);
    let signals = all(workflow
        .signals
        .iter()
        .map(|signal| checked_signal(&owner, signal, found)));
    Some(WorkflowDeclaration {
        name: workflow.name.clone(),
        form: workflow.form,
        signals: signals?,
        published_value_names: workflow
            .published_values
            .iter()
            .map(|value| value.name.clone())
            .collect(),
    })
}

fn checked_signal(
    owner: &str,
    signal: &DeclaredSignal,
    found: &mut Found,
) -> Option<SignalDeclaration> {
    let field = format!("signal {} buffer_limit", signal.name);
    let bound = (1, i64::from(MAX_SIGNAL_BUFFER_LIMIT));
    let buffer_limit = bounded(
        found,
        (owner, &field),
        &signal.site,
        &signal.buffer_limit,
        bound,
    )?;
    Some(SignalDeclaration {
        name: signal.name.clone(),
        buffer_limit,
        match_key_rule: signal.match_key_rule,
    })
}

fn checked_definition_retention(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    family: RetentionFamily,
    declared: Option<Option<&DeclaredRetention>>,
    default_retention: Option<RetentionKind>,
    classes: &[RetentionClassDeclaration],
    classes_valid: bool,
) -> Option<RetentionKind> {
    let declared_opt = declared?;
    // A refused class list holds the retention that a definition names (each
    // retention in use is a class), and has reported it: one value out of
    // bound is one problem, not one for the class and one for each user.
    if !classes_valid {
        return None;
    }
    let kind = match declared_opt {
        Some(retention) => checked_retention(found, owner, site, retention),
        None => default_retention,
    }?;
    if !classes
        .iter()
        .any(|class| class.family == family && class.kind == kind)
    {
        let text = match kind {
            RetentionKind::Forever => "forever".to_owned(),
            RetentionKind::Period { days } => format!("{days} days"),
        };
        found.add(
            CheckProblemCode::DefinitionReferencedNotListed,
            owner,
            &format!("retention `{text}` is not in the declared retention classes"),
            site.location(),
        );
    }
    Some(kind)
}

fn checked_version(
    version: &DeclaredWorkflowVersion,
    found: &mut Found,
) -> Option<WorkflowVersionDeclaration> {
    let owner = format!(
        "workflow {} version {}",
        version.workflow_name, version.version
    );
    let number = bounded(
        found,
        (&owner, "version"),
        &version.site,
        &version.version,
        VERSION_BOUND,
    );
    let default_priority = DeclaredNumber::from(DEFAULT_QUEUE_PRIORITY);
    let priority = bounded(
        found,
        (&owner, "wake_up_priority"),
        &version.site,
        version
            .wake_up_priority
            .as_ref()
            .unwrap_or(&default_priority),
        PRIORITY_BOUND,
    );
    let body = checked_body(found, &owner, &version.site, &version.body);
    let run_deadline = match &version.run_deadline {
        DeclaredRunDeadline::NoDeadline => Some(WorkflowRunDeadline::NoDeadline),
        DeclaredRunDeadline::AfterDueMicros(micros) => {
            deadline_length(found, (&owner, "run_deadline"), &version.site, micros)
                .map(WorkflowRunDeadline::AfterDue)
        }
    };
    let hooks = all(version
        .run_hooks
        .iter()
        .map(|hook| checked_hook(found, &owner, &version.site, hook)));
    Some(WorkflowVersionDeclaration {
        workflow_name: version.workflow_name.clone(),
        version: number?,
        wake_up_queue: version
            .wake_up_queue
            .clone()
            .unwrap_or_else(|| DEFAULT_QUEUE_NAME.to_owned()),
        wake_up_priority: priority?,
        execution_mode: version.execution_mode,
        run_limit: version.run_limit.clone(),
        run_deadline: run_deadline?,
        body: body?,
        run_hooks: hooks?,
        step_definitions: version.step_definitions.clone(),
        signals: version.signals.clone(),
        retention: None,
    })
}

fn checked_body(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    body: &DeclaredVersionBody,
) -> Option<WorkflowVersionBody> {
    match body {
        DeclaredVersionBody::Graph { .. } => Some(WorkflowVersionBody::Graph),
        DeclaredVersionBody::DurableFunction {
            segment_limit,
            observed_definitions,
            sent_definitions,
        } => {
            let bound = (1, i64::from(MAX_STEPS_PER_SEGMENT_MAXIMUM));
            let limit: u32 = bounded(
                found,
                (owner, "max_steps_per_segment"),
                site,
                segment_limit,
                bound,
            )?;
            let segment_limit = match SegmentStepLimit::new(limit) {
                Ok(segment_limit) => segment_limit,
                Err(refused) => {
                    panic!("a step limit inside its bound is a segment limit: {refused}")
                }
            };
            Some(WorkflowVersionBody::DurableFunction {
                segment_limit,
                observed_definitions: observed_definitions.clone(),
                sent_definitions: sent_definitions.clone(),
            })
        }
    }
}

fn checked_hook(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    hook: &DeclaredHookTarget,
) -> Option<HookTargetSpec> {
    match hook {
        DeclaredHookTarget::Task {
            task_name,
            deadline,
        } => {
            let deadline = match deadline {
                DeclaredHookDeadline::NoDeadline => Some(EndHookDeadline::NoDeadline),
                DeclaredHookDeadline::AfterEndMicros(micros) => {
                    let field = format!("hook {task_name} deadline");
                    deadline_length(found, (owner, &field), site, micros)
                        .map(EndHookDeadline::AfterEnd)
                }
            };
            Some(HookTargetSpec::Task {
                task_name: task_name.clone(),
                deadline: deadline?,
            })
        }
        DeclaredHookTarget::WorkflowVersion {
            workflow_name,
            version,
        } => {
            let field = format!("hook {workflow_name} version");
            let version = bounded(found, (owner, &field), site, version, VERSION_BOUND)?;
            Some(HookTargetSpec::WorkflowVersion {
                workflow_name: workflow_name.clone(),
                version,
            })
        }
    }
}

/// The schedule set that registration reads, or none when one of its schedules
/// is refused; each refusal is a problem in `found`.
fn checked_code_schedules(
    declared: &DeclaredCodeSchedules,
    found: &mut Found,
) -> Option<CodeSchedules> {
    let DeclaredCodeSchedules::Set(set) = declared else {
        return Some(CodeSchedules::NoSet);
    };
    let schedules = all(set
        .schedules
        .iter()
        .map(|schedule| checked_schedule(schedule, found)));
    Some(CodeSchedules::Set(ScheduleSetDeclaration {
        name: set.name.clone(),
        schedules: schedules?,
    }))
}

fn checked_schedule(
    schedule: &DeclaredCodeSchedule,
    found: &mut Found,
) -> Option<CodeScheduleDeclaration> {
    let owner = format!("schedule {}", schedule.name);
    let catch_up = bounded(
        found,
        (&owner, "catch_up"),
        &schedule.site,
        &schedule.catch_up,
        CATCH_UP_BOUND,
    );
    let target = checked_schedule_target(found, &owner, &schedule.site, &schedule.target);
    let pattern = match perennial_core_model::core::schedule_times::parse_schedule_pattern(
        &schedule.pattern_text,
    ) {
        Ok(pattern) => Some(pattern),
        Err(cause) => {
            found.add(
                cause.check_code(),
                &owner,
                &cause.to_string(),
                schedule.site.location(),
            );
            None
        }
    };
    Some(CodeScheduleDeclaration {
        name: schedule.name.clone(),
        target: target?,
        pattern: pattern?,
        time_zone: schedule.time_zone.clone(),
        catch_up: catch_up?,
        input: schedule.input.clone(),
    })
}

fn checked_schedule_target(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    target: &DeclaredScheduleTarget,
) -> Option<ScheduleTargetSpec> {
    match target {
        DeclaredScheduleTarget::Task {
            task_name,
            priority,
            deadline_after_micros,
            retention,
        } => {
            let priority = match priority {
                None => Some(None),
                Some(priority) => {
                    bounded(found, (owner, "priority"), site, priority, PRIORITY_BOUND).map(Some)
                }
            };
            let deadline_after = match deadline_after_micros {
                None => Some(None),
                Some(micros) => {
                    deadline_length(found, (owner, "start_within"), site, micros).map(Some)
                }
            };
            let retention = match retention {
                DeclaredTargetRetention::Resolved(retention) => {
                    checked_retention(found, owner, site, retention)
                }
                DeclaredTargetRetention::TargetNotListed => None,
            };
            Some(ScheduleTargetSpec::Task {
                task_name: task_name.clone(),
                priority: priority?,
                deadline_after: deadline_after?,
                retention: retention?,
            })
        }
        DeclaredScheduleTarget::Workflow {
            workflow_name,
            version,
            retention,
        } => {
            let version = bounded(found, (owner, "version"), site, version, VERSION_BOUND);
            let retention = match retention {
                DeclaredTargetRetention::Resolved(retention) => {
                    checked_retention(found, owner, site, retention)
                }
                DeclaredTargetRetention::TargetNotListed => None,
            };
            Some(ScheduleTargetSpec::Workflow {
                workflow_name: workflow_name.clone(),
                version: version?,
                retention: retention?,
            })
        }
    }
}

/// The cluster settings that registration and the worker read, or none when
/// a number of them is refused; each refusal is a problem in `found`.
pub(crate) fn checked_cluster_settings(
    cluster: &DeclaredClusterSettings,
    found: &mut Found,
) -> Option<ClusterSettingsDeclaration> {
    let owner = "cluster settings";
    let stored_value_limit = match &cluster.stored_value_limit {
        DeclaredStoredValueLimit::AtMostBytes(bytes) => bounded(
            found,
            (owner, "stored_value_limit"),
            &cluster.site,
            bytes,
            (STORED_VALUE_MIN_BYTES, STORED_VALUE_MAXIMUM as i64),
        )
        .map(StoredValueLimitDeclaration::AtMostBytes),
        DeclaredStoredValueLimit::LargestStorable => {
            Some(StoredValueLimitDeclaration::LargestStorable)
        }
    };
    let days = (1, i64::from(MAX_CLUSTER_WINDOW_DAYS));
    let window = |found: &mut Found, field: &str, number: &DeclaredNumber| {
        bounded_duration(
            found,
            (owner, field),
            &cluster.site,
            number,
            DurationUnit::Days,
            days,
        )
    };
    let snapshot = window(found, "worker_snapshot_days", &cluster.worker_snapshot_days);
    let incident = window(found, "incident_record_days", &cluster.incident_record_days);
    let request = window(found, "request_record_days", &cluster.request_record_days);
    let batches_bound = (0, i64::from(BATCHES_AT_ONCE_MAXIMUM));
    let batches = bounded(
        found,
        (owner, "batches_at_once"),
        &cluster.site,
        &cluster.batches_at_once,
        batches_bound,
    );
    // The bound of the free lock entries is the `u32` that the server checks
    // read it as: no rule of the model bounds it below.
    let entries_bound = (0, i64::from(u32::MAX));
    let entries = bounded(
        found,
        (owner, "lock_entries_for_other_apps"),
        &cluster.site,
        &cluster.lock_entries_for_other_apps,
        entries_bound,
    );
    let cap = checked_cap(
        found,
        (owner, "cluster_cap"),
        &cluster.site,
        &cluster.cluster_cap,
    );
    Some(ClusterSettingsDeclaration {
        stored_value_limit: stored_value_limit?,
        cluster_cap: cap?,
        worker_snapshot_days: snapshot?,
        incident_record_days: incident?,
        request_record_days: request?,
        batches_at_once: batches?,
        suspected_tasks: cluster.suspected_tasks,
        lock_entries_for_other_apps: entries?,
    })
}
