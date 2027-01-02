//! The metric registry of a worker parent, built from the definitions of
//! its app: the task, queue, handler and schedule names, the custom error
//! codes of the app, and the facts of the process.
//!
//! A name that cannot be a label value of its own (empty, the fallback text
//! of its label, or past the bound of names) is not declared: its samples
//! count in the fallback series, and the registry names it
//! ([`WorkerRegistry::folded`]) for the WARNING line of the start.

use std::sync::Arc;

use crate::telemetry::declared::{
    DeclaredNames, ErrorCodeValues, FoldedNames, QueueName, ScheduleName, TaskName, WorkflowName,
};
use crate::telemetry::registry::{ProcessFacts, Registry, RegistryLabels, WorkerFacts};
use perennial_core_model::core::task::DeclaredErrorCodes;

/// The registry of a worker and the names that it does not declare.
pub struct WorkerRegistry {
    pub registry: Arc<Registry>,
    /// The names and error codes that are not declared.
    pub folded: FoldedNames,
}

/// The names that a worker declares as label values.
#[derive(Debug, Clone, Copy)]
pub struct WorkerNames<'a> {
    /// The tasks of the app.
    pub tasks: &'a [String],
    /// The queues of the app.
    pub queues: &'a [String],
    /// The workflows of the app: the values of the `workflow` label.
    pub workflows: &'a [String],
    /// The schedules of the app: the values of the `schedule` label.
    pub schedules: &'a [String],
    /// The custom error codes that the app declares: the values of the
    /// `error_code` label besides the built-in codes and `undeclared`.
    pub error_codes: &'a DeclaredErrorCodes,
}

/// The registry of a worker that declares `names`, with the facts `facts`.
/// Pure.
///
/// Never refuses: a name that is empty, is the fallback text of its label,
/// or comes after `MAX_DECLARED_NAMES` names, and an error code after
/// `MAX_DECLARED_NAMES` codes, is not declared, and `folded` names it.
pub fn worker_registry(names: WorkerNames<'_>, facts: WorkerFacts) -> WorkerRegistry {
    let task_names = DeclaredNames::<TaskName>::new(names.tasks);
    let queue_names = DeclaredNames::<QueueName>::new(names.queues);
    let workflow_names = DeclaredNames::<WorkflowName>::new(names.workflows);
    let schedule_names = DeclaredNames::<ScheduleName>::new(names.schedules);
    let error_codes = ErrorCodeValues::new([names.error_codes]);
    let folded = task_names
        .folded
        .and(queue_names.folded)
        .and(workflow_names.folded)
        .and(schedule_names.folded)
        .and(error_codes.folded);
    let labels = RegistryLabels {
        tasks: task_names.declared,
        queues: queue_names.declared,
        workflows: workflow_names.declared,
        schedules: schedule_names.declared,
        error_codes: error_codes.declared,
        process: ProcessFacts::Worker(facts),
    };
    let registry = match Registry::for_worker(labels) {
        Ok(registry) => registry,
        // Only a registry with no worker facts refuses the worker metrics.
        Err(refused) => panic!("a worker registry with worker facts was refused: {refused}"),
    };
    WorkerRegistry {
        registry: Arc::new(registry),
        folded,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::catalog::MetricId;
    use crate::telemetry::declared::{FoldReason, FoldedName, MAX_DECLARED_NAMES};
    use crate::telemetry::labels::DeclaredSource;
    use crate::telemetry::registry::{Recorded, SampleValue};
    use crate::telemetry::series_in_tests::series_of;
    use perennial_core_model::core::task::execution::ExecutionMode;

    fn facts() -> WorkerFacts {
        WorkerFacts {
            version: "0.8.0".to_owned(),
            profile: "default".to_owned(),
            worker_id: "worker-1".to_owned(),
        }
    }

    fn codes(codes: &[&str]) -> DeclaredErrorCodes {
        serde_json::from_value(serde_json::json!(codes)).expect("valid declared codes")
    }

    static NO_CODES: DeclaredErrorCodes = DeclaredErrorCodes::NONE;

    /// The names of a worker of `tasks` and `queues` with no handler, no
    /// schedule and no custom code.
    fn names<'a>(tasks: &'a [String], queues: &'a [String]) -> WorkerNames<'a> {
        WorkerNames {
            tasks,
            queues,
            workflows: &[],
            schedules: &[],
            error_codes: &NO_CODES,
        }
    }

    fn texts(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn the_registry_declares_the_names_and_the_codes_of_the_app() {
        let tasks = texts(&["app.fetch", "app.store"]);
        let queues = texts(&["default", "billing"]);
        let schedules = texts(&["nightly"]);
        let app_codes = codes(&["NOT_FOUND"]);
        let WorkerRegistry { registry, folded } = worker_registry(
            WorkerNames {
                tasks: &tasks,
                queues: &queues,
                workflows: &[],
                schedules: &schedules,
                error_codes: &app_codes,
            },
            facts(),
        );

        assert_eq!(folded, FoldedNames::none());
        assert_eq!(
            registry.labels().tasks.texts(),
            [
                "app.fetch",
                "app.store",
                DeclaredSource::TaskNames.fallback()
            ]
        );
        assert_eq!(
            registry.labels().queues.texts(),
            ["default", "billing", DeclaredSource::QueueNames.fallback()]
        );
        assert_eq!(
            registry.labels().schedules.texts(),
            [
                "nightly",
                DeclaredSource::ScheduleNames.fallback(),
                crate::telemetry::labels::DATA_SCHEDULE_LABEL
            ]
        );
        assert_eq!(registry.labels().error_codes.declared(), ["NOT_FOUND"]);
        let info = series_of(&registry, MetricId::WorkerInfo);
        assert_eq!(info.len(), 1);
        assert_eq!(info[0].0, ["0.8.0", "default"]);
    }

    fn folded_name(set: DeclaredSource, name: &str, reason: FoldReason) -> FoldedName {
        FoldedName {
            set,
            name: name.to_owned(),
            reason,
        }
    }

    /// Add 1 to `perennial.task.attempts.end_not_known` for the task `task`
    /// on the queue `queue`, as the worker records it.
    fn record_end_not_known(registry: &Registry, task: &str, queue: &str) {
        let ended = registry
            .counter::<(
                crate::telemetry::declared::DeclaredValue<TaskName>,
                crate::telemetry::declared::DeclaredValue<QueueName>,
                ExecutionMode,
            )>(MetricId::TaskAttemptsEndNotKnown)
            .expect("a worker registry holds the metric");
        let labels = registry.labels();
        let recorded = ended.add(
            (
                labels.tasks.value_of(task),
                labels.queues.value_of(queue),
                ExecutionMode::Isolated,
            ),
            1,
        );
        assert_eq!(recorded, Recorded::Added);
    }

    /// A task or queue name that is empty or is the fallback text of its
    /// label is not declared: no refusal, each is named once with its
    /// reason, and its samples count in the fallback series. A declared
    /// name keeps its own series.
    #[test]
    fn an_empty_or_fallback_name_counts_in_the_fallback_series() {
        let tasks = vec![
            "app.fetch".to_owned(),
            "(unregistered)".to_owned(),
            String::new(),
        ];
        let queues = ["default".to_owned(), "(unknown)".to_owned(), String::new()];
        let WorkerRegistry { registry, folded } = worker_registry(names(&tasks, &queues), facts());

        assert_eq!(
            folded.names().to_vec(),
            vec![
                folded_name(
                    DeclaredSource::TaskNames,
                    "(unregistered)",
                    FoldReason::FallbackText
                ),
                folded_name(DeclaredSource::TaskNames, "", FoldReason::EmptyName),
                folded_name(
                    DeclaredSource::QueueNames,
                    "(unknown)",
                    FoldReason::FallbackText
                ),
                folded_name(DeclaredSource::QueueNames, "", FoldReason::EmptyName),
            ]
        );
        assert_eq!(
            registry.labels().tasks.texts(),
            ["app.fetch", DeclaredSource::TaskNames.fallback()]
        );
        assert_eq!(
            registry.labels().queues.texts(),
            ["default", DeclaredSource::QueueNames.fallback()]
        );

        record_end_not_known(&registry, "app.fetch", "default");
        record_end_not_known(&registry, "(unregistered)", "(unknown)");
        record_end_not_known(&registry, "", "");
        assert_eq!(
            series_of(&registry, MetricId::TaskAttemptsEndNotKnown),
            vec![
                (
                    vec![
                        "(unregistered)".to_owned(),
                        "(unknown)".to_owned(),
                        "ISOLATED".to_owned()
                    ],
                    SampleValue::Counter(2)
                ),
                (
                    vec![
                        "app.fetch".to_owned(),
                        "default".to_owned(),
                        "ISOLATED".to_owned()
                    ],
                    SampleValue::Counter(1)
                ),
            ]
        );
    }

    /// A task after `MAX_DECLARED_NAMES` tasks is not declared: no refusal,
    /// it is named once, and its samples count in the fallback series.
    #[test]
    fn a_task_past_the_bound_counts_in_the_fallback_series() {
        let tasks: Vec<String> = (0..=MAX_DECLARED_NAMES)
            .map(|index| format!("task_{index:06}"))
            .collect();
        let last = format!("task_{MAX_DECLARED_NAMES:06}");
        let queues = ["default".to_owned()];
        let WorkerRegistry { registry, folded } = worker_registry(names(&tasks, &queues), facts());

        assert_eq!(
            folded.names().to_vec(),
            vec![folded_name(
                DeclaredSource::TaskNames,
                &last,
                FoldReason::PastBound
            )]
        );
        assert_eq!(registry.labels().tasks.names().len(), MAX_DECLARED_NAMES);

        record_end_not_known(&registry, &last, "default");
        record_end_not_known(&registry, "task_000000", "default");
        assert_eq!(
            series_of(&registry, MetricId::TaskAttemptsEndNotKnown),
            vec![
                (
                    vec![
                        "(unregistered)".to_owned(),
                        "default".to_owned(),
                        "ISOLATED".to_owned()
                    ],
                    SampleValue::Counter(1)
                ),
                (
                    vec![
                        "task_000000".to_owned(),
                        "default".to_owned(),
                        "ISOLATED".to_owned()
                    ],
                    SampleValue::Counter(1)
                ),
            ]
        );
    }
}
