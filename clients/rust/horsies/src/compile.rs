//! The definitions of the app as the core's registration data and code.
//!
//! `compile` is pure: it reads the registry and makes fresh registration data, fresh code parts (the bodies are made
//! again for each call) and the problems that only this client can find. The core's `check_client` finds the rest.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies_core::check::{
    CheckProblem, CheckProblemCode as CoreCheckCode, CheckSeverity as CoreSeverity,
    RetryCodeDeclaration, RetryDeclaration, TaskCheckDeclaration,
};
use horsies_core::definitions::{
    AppDefinitions, ClusterCapDeclaration, ClusterSettingsDeclaration, DeclaredMaxDelay,
    DeclaredMilliseconds, DeclaredRetry, DeclaredTaskOptions, Execution as CoreExecution,
    ExecutionMode, RetentionClassDeclaration, RetentionFamily, RetentionKind, RetryCodeScope,
    TaskDeclaration, TaskOptionsSpec, TaskPlacement,
};
use horsies_core::host::{AppCodeParts, AppCodec, ChildStartHook, TaskRegistry, WorkflowCode};

use crate::app::Cluster;
use crate::definitions::{Cap, ExecutionKind, Retention};
use crate::registry::{Registry, RetryData, RetryPolicy, TaskEntry};

/// The definitions of an app, made for the core.
pub(crate) struct Compiled {
    pub(crate) definitions: AppDefinitions,
    pub(crate) parts: AppCodeParts,
    pub(crate) task_checks: Vec<TaskCheckDeclaration>,
    pub(crate) problems: Vec<CheckProblem>,
}

fn problem(code: CoreCheckCode, subject: &str, detail: impl AsRef<str>) -> CheckProblem {
    CheckProblem::new(code, CoreSeverity::Problem, subject, detail.as_ref())
}

fn execution_of(kind: ExecutionKind) -> (CoreExecution, ExecutionMode) {
    match kind {
        ExecutionKind::Isolated => (CoreExecution::Isolated, ExecutionMode::Isolated),
        ExecutionKind::SharedAsync => (CoreExecution::SharedAsync, ExecutionMode::SharedAsync),
        ExecutionKind::SharedThread => (CoreExecution::SharedThread, ExecutionMode::SharedThread),
    }
}

/// The whole seconds of `duration`; a part below a second is a problem.
fn whole_seconds(
    subject: &str,
    field: &str,
    duration: Duration,
    problems: &mut Vec<CheckProblem>,
) -> u32 {
    if duration.subsec_nanos() != 0 {
        problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            subject,
            format!(
                "{field} has a part below a second; the stored retry rule counts whole seconds"
            ),
        ));
    }
    u32::try_from(duration.as_secs()).unwrap_or_else(|_| {
        problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            subject,
            format!("{field} is above 32 bits of seconds"),
        ));
        u32::MAX
    })
}

fn milliseconds(
    subject: &str,
    field: &str,
    duration: Duration,
    problems: &mut Vec<CheckProblem>,
) -> u32 {
    u32::try_from(duration.as_millis()).unwrap_or_else(|_| {
        problems.push(problem(
            CoreCheckCode::ValueOutOfBound,
            subject,
            format!("{field} is above 32 bits of milliseconds"),
        ));
        u32::MAX
    })
}

fn retry_texts(retry: &RetryData) -> Vec<String> {
    let mut texts: Vec<String> = retry
        .on_errors
        .iter()
        .map(|text| (*text).to_owned())
        .collect();
    for code in &retry.on_built_in {
        texts.push(
            crate::mirror::built_in_code_to_core(*code)
                .as_str()
                .to_owned(),
        );
    }
    texts
}

fn declared_retry(
    subject: &str,
    retry: &RetryData,
    problems: &mut Vec<CheckProblem>,
) -> DeclaredRetry {
    match &retry.policy {
        RetryPolicy::NoRetry => DeclaredRetry::NoRetry,
        RetryPolicy::Fixed {
            max_attempts,
            delay,
        } => {
            let seconds = whole_seconds(subject, "the retry delay", *delay, problems);
            let retries = max_attempts.saturating_sub(1);
            DeclaredRetry::Fixed {
                intervals_seconds: vec![seconds; usize::try_from(retries).unwrap_or(usize::MAX)],
                jitter: false,
                retry_for: retry_texts(retry),
            }
        }
        RetryPolicy::Exponential {
            max_attempts,
            base,
            max_delay,
            jitter_pct,
        } => DeclaredRetry::Exponential {
            base_seconds: whole_seconds(subject, "the retry base delay", *base, problems),
            max_retries: max_attempts.saturating_sub(1),
            jitter: *jitter_pct > 0,
            max_delay: DeclaredMaxDelay::Seconds(whole_seconds(
                subject,
                "the retry maximum delay",
                *max_delay,
                problems,
            )),
            retry_for: retry_texts(retry),
        },
    }
}

fn retry_declaration(retry: &RetryData) -> RetryDeclaration {
    match retry.policy {
        RetryPolicy::NoRetry => RetryDeclaration::NoRetry,
        RetryPolicy::Fixed { .. } | RetryPolicy::Exponential { .. } => {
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
            RetryDeclaration::RetryOn { codes }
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

fn task_declaration(
    entry: &TaskEntry,
    problems: &mut Vec<CheckProblem>,
) -> Option<TaskDeclaration> {
    let spec = &entry.spec;
    let (execution, execution_mode) = execution_of(spec.execution.kind);
    let timeout = milliseconds(entry.name, "the timeout", spec.timeout, problems);
    let cancel_grace = match spec.execution.kind {
        ExecutionKind::SharedAsync => DeclaredMilliseconds::Set(milliseconds(
            entry.name,
            "the cancel grace",
            spec.execution.cancel_grace,
            problems,
        )),
        ExecutionKind::Isolated | ExecutionKind::SharedThread => DeclaredMilliseconds::NotSet,
    };
    let options = DeclaredTaskOptions {
        task_name: entry.name.to_owned(),
        queue: spec.execution.queue.name().to_owned(),
        execution,
        timeout_ms: DeclaredMilliseconds::Set(timeout),
        cancel_grace_ms: cancel_grace,
        retry: declared_retry(entry.name, &spec.retry, problems),
        retry_codes: RetryCodeScope::Declared(
            entry
                .error_codes
                .iter()
                .map(|code| (*code).to_owned())
                .collect(),
        ),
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
            run_limit: None,
        },
        options,
        published_value_names: spec
            .published
            .iter()
            .map(|name| (*name).to_owned())
            .collect(),
    })
}

fn retention_classes(
    registry: &Registry,
    problems: &mut Vec<CheckProblem>,
) -> Vec<RetentionClassDeclaration> {
    let mut kinds: Vec<RetentionKind> = Vec::new();
    for entry in &registry.tasks {
        let kind = retention_kind(entry.name, entry.spec.retention, problems);
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    let mut classes = Vec::new();
    for family in [RetentionFamily::Task, RetentionFamily::Workflow] {
        for kind in &kinds {
            classes.push(RetentionClassDeclaration {
                family,
                kind: *kind,
            });
        }
    }
    classes
}

fn cluster_settings(
    cluster: &Cluster,
    problems: &mut Vec<CheckProblem>,
) -> ClusterSettingsDeclaration {
    const DAY: u64 = 24 * 60 * 60;
    let days = |field: &str, duration: Duration, problems: &mut Vec<CheckProblem>| -> i16 {
        let whole = duration.subsec_nanos() == 0 && duration.as_secs() % DAY == 0;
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
        stored_value_limit: i64::try_from(cluster.stored_value_limit_bytes).unwrap_or(i64::MAX),
        cluster_cap: match cluster.cluster_cap {
            Cap::Unlimited => None,
            Cap::AtMost(limit) => Some(ClusterCapDeclaration {
                limit: i32::try_from(limit).unwrap_or(i32::MAX),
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
        batches_at_once: i32::try_from(cluster.batches_at_once).unwrap_or(i32::MAX),
        lock_entries_for_other_apps: cluster.lock_entries_for_other_apps,
    }
}

/// Makes the registration data and the code parts of `registry`, under the cluster settings `cluster`.
pub(crate) fn compile(registry: &Registry, cluster: &Cluster) -> Compiled {
    let mut problems: Vec<CheckProblem> = Vec::new();
    let mut tasks = Vec::new();
    let mut registered = TaskRegistry::new();
    let mut task_checks = Vec::new();
    let mut error_codes: Vec<String> = Vec::new();
    for entry in &registry.tasks {
        if let Some(declaration) = task_declaration(entry, &mut problems) {
            tasks.push(declaration);
        }
        if registered.register(entry.name, (entry.body)()).is_err() {
            problems.push(problem(
                CoreCheckCode::TaskNameRepeated,
                entry.name,
                "the task name is defined twice",
            ));
        }
        for code in entry.error_codes {
            if !error_codes.iter().any(|seen| seen == code) {
                error_codes.push((*code).to_owned());
            }
        }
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
    let retention_classes = retention_classes(registry, &mut problems);
    let definitions = AppDefinitions {
        retention_classes,
        error_codes,
        run_limits: Vec::new(),
        tasks,
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: Vec::new(),
        cluster_settings: cluster_settings(cluster, &mut problems),
    };
    let parts = AppCodeParts {
        tasks: registered,
        database_steps: BTreeMap::new(),
        workflows: WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    };
    Compiled {
        definitions,
        parts,
        task_checks,
        problems,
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
            .map(|limit| i32::try_from(limit).unwrap_or(i32::MAX)),
        stripe_count: None,
    }
}
