//! The registry rows that the names of one outbox call need: the tasks, the
//! queues, the retention classes and the workflow versions that its items name.
//!
//! One statement reads all rows of one kind, whatever the number of items: the
//! relay applies a call in one transaction with one deadline, so a statement
//! for each item would let a large batch pass its deadline at every try.
//!
//! The reads say what is registered. The `outbox_names` module judges the items
//! in their order, so the refusal of a call names its first wrong item.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};

use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::core::declarations::{RetentionFamily, RetentionKind};
use perennial_core_operations::operations::wire::families::sends::resolve::max_attempts_of_options;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{column, query_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::call_names::{
    OutboxRetention, OutboxStartItem, OutboxTaskItem,
};

/// The registered tasks among the names `$1`, each with its stored options and
/// the priority of its queue. A task without a queue is not in the answer.
static REGISTERED_TASKS: TypedStatement = TypedStatement::new(
    "outbox_names_registered_tasks",
    "SELECT t.name, q.priority AS queue_priority, o.options AS task_options, \
            t.retention_class_id \
     FROM perennial.perennial_task_names t \
     JOIN perennial.perennial_task_options o ON o.options_id = t.options_id \
     JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
     WHERE t.name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

/// The registered queues among the names `$1`.
static REGISTERED_QUEUES: TypedStatement = TypedStatement::new(
    "outbox_names_registered_queues",
    "SELECT name, priority FROM perennial.perennial_queues WHERE name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

/// The registered classes of the family `$1`: those with a period of `$2` days,
/// and the forever class (the class without a period).
static REGISTERED_CLASSES: TypedStatement = TypedStatement::new(
    "outbox_names_registered_classes",
    "SELECT retention_class_id, period_days \
     FROM perennial.perennial_retention_classes \
     WHERE family = $1 AND (period_days = ANY($2::smallint[]) OR period_days IS NULL)",
    &[ParameterType::Int2, ParameterType::Int2Array],
);

/// The registered versions among the pairs of a workflow name `$1[i]` and a
/// version `$2[i]`, each with its retention class.
static REGISTERED_VERSIONS: TypedStatement = TypedStatement::new(
    "outbox_names_registered_versions",
    "SELECT w.name, v.version, v.retention_class_id \
     FROM unnest($1::text[], $2::smallint[]) AS named(name, version) \
     JOIN perennial.perennial_workflows w ON w.name = named.name \
     JOIN perennial.perennial_workflow_versions v \
       ON v.workflow_id = w.workflow_id AND v.version = named.version",
    &[ParameterType::TextArray, ParameterType::Int2Array],
);

/// What the registry gives a send of a task for the facts that the call leaves
/// out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TaskDefaults {
    /// The priority of the queue that the task is registered on.
    pub(super) queue_priority: i16,
    pub(super) max_attempts: i16,
    /// The registered retention class, which each task on a queue has.
    pub(super) retention_class_id: i16,
}

/// The registered names of the items of one send or send batch.
pub(super) struct SendNames {
    tasks: HashMap<String, TaskDefaults>,
    queue_priorities: HashMap<String, i16>,
    classes: HashMap<RetentionKind, i16>,
}

impl SendNames {
    /// Reads the rows that `items` name: one statement for the tasks, and one
    /// each for the queues and the retention classes when an item needs one.
    ///
    /// Errors: a failed statement or a row that does not decode.
    pub(super) async fn read_in(
        tx: &mut Transaction<'_>,
        log: StatementLog,
        items: &[OutboxTaskItem],
        deadline: WorkDeadline,
    ) -> Result<Self, BrokerError> {
        let retentions = items.iter().map(|item| item.retention);
        let named = named_retentions(retentions);
        Ok(Self {
            tasks: read_tasks(tx, log, items, deadline).await?,
            queue_priorities: read_queue_priorities(tx, log, items, deadline).await?,
            classes: read_classes(tx, log, RetentionFamily::Task, &named, deadline).await?,
        })
    }

    /// The defaults of the queued task `name`; `None` when it is not
    /// registered. Pure.
    pub(super) fn task(&self, name: &str) -> Option<TaskDefaults> {
        self.tasks.get(name).copied()
    }

    /// The priority of the queue `name` of an item that leaves its priority
    /// out; `None` when the queue is not registered. Pure.
    pub(super) fn queue_priority(&self, name: &str) -> Option<i16> {
        self.queue_priorities.get(name).copied()
    }

    /// The class of `kind`; `None` when it is not registered. Pure.
    pub(super) fn retention_class(&self, kind: RetentionKind) -> Option<i16> {
        self.classes.get(&kind).copied()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn for_test(
        tasks: HashMap<String, TaskDefaults>,
        queue_priorities: HashMap<String, i16>,
        classes: HashMap<RetentionKind, i16>,
    ) -> Self {
        Self {
            tasks,
            queue_priorities,
            classes,
        }
    }
}

/// The registered names of the items of one start or start batch.
pub(super) struct StartNames {
    classes: HashMap<RetentionKind, i16>,
    /// The retention class of each version, indexed by workflow name so lookups
    /// borrow `&str` with zero `String` allocations.
    version_classes: HashMap<String, Vec<(i16, i16)>>,
}

impl StartNames {
    /// Reads the rows that `items` name: one statement each for the retention
    /// classes and for the versions whose own class an item takes, when an item
    /// needs one.
    ///
    /// Errors: a failed statement or a row that does not decode.
    pub(super) async fn read_in(
        tx: &mut Transaction<'_>,
        log: StatementLog,
        items: &[OutboxStartItem],
        deadline: WorkDeadline,
    ) -> Result<Self, BrokerError> {
        let retentions = items.iter().map(|item| item.retention);
        let named = named_retentions(retentions);
        Ok(Self {
            classes: read_classes(tx, log, RetentionFamily::Workflow, &named, deadline).await?,
            version_classes: read_version_classes(tx, log, items, deadline).await?,
        })
    }

    /// The class of `kind`; `None` when it is not registered. Pure.
    pub(super) fn retention_class(&self, kind: RetentionKind) -> Option<i16> {
        self.classes.get(&kind).copied()
    }

    /// The registered class of `version` of the workflow `name`, for an item
    /// that names no retention; `None` when the version is not registered.
    /// Pure.
    pub(super) fn version_class(&self, name: &str, version: i16) -> Option<i16> {
        self.version_classes
            .get(name)?
            .iter()
            .find_map(|&(ver, class)| (ver == version).then_some(class))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn for_test(
        classes: HashMap<RetentionKind, i16>,
        version_classes: HashMap<String, Vec<(i16, i16)>>,
    ) -> Self {
        Self {
            classes,
            version_classes,
        }
    }
}

/// The distinct retentions that a call names. Pure.
fn named_retentions(retentions: impl Iterator<Item = OutboxRetention>) -> BTreeSet<RetentionKind> {
    retentions.filter_map(OutboxRetention::kind).collect()
}

/// The registered tasks that `items` name, each with its defaults.
///
/// Errors: a failed statement, a row that does not decode, or stored options
/// that do not give the attempts of their task.
async fn read_tasks(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[OutboxTaskItem],
    deadline: WorkDeadline,
) -> Result<HashMap<String, TaskDefaults>, BrokerError> {
    let statement = &REGISTERED_TASKS;
    let distinct: BTreeSet<&str> = items.iter().map(|item| item.task_name.as_str()).collect();
    let names: Vec<&str> = distinct.into_iter().collect();
    let bound = statement.bind().value(&names).finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let mut tasks = HashMap::with_capacity(rows.len());
    for row in &rows {
        let name: String = column(row, statement, "name")?;
        let options: &[u8] = column(row, statement, "task_options")?;
        let max_attempts = max_attempts_of_options(options).map_err(|failure| {
            ContractBreach::does_not_decode(
                format!("the options row of task {name:?}"),
                format_args!("it does not give the attempts of the task: {failure:?}"),
            )
        })?;
        let defaults = TaskDefaults {
            queue_priority: column(row, statement, "queue_priority")?,
            max_attempts,
            retention_class_id: column(row, statement, "retention_class_id")?,
        };
        let _none_before = tasks.insert(name, defaults);
    }
    Ok(tasks)
}

/// The priorities of the queues of the items that name a queue and no
/// priority.
async fn read_queue_priorities(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[OutboxTaskItem],
    deadline: WorkDeadline,
) -> Result<HashMap<String, i16>, BrokerError> {
    let distinct: BTreeSet<&str> = items
        .iter()
        .filter(|item| item.priority.is_none())
        .filter_map(|item| item.queue_override.as_deref())
        .collect();
    let mut priorities = HashMap::with_capacity(distinct.len());
    if distinct.is_empty() {
        return Ok(priorities);
    }
    let statement = &REGISTERED_QUEUES;
    let names: Vec<&str> = distinct.into_iter().collect();
    let bound = statement.bind().value(&names).finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    for row in &rows {
        let name: String = column(row, statement, "name")?;
        let priority: i16 = column(row, statement, "priority")?;
        let _none_before = priorities.insert(name, priority);
    }
    Ok(priorities)
}

async fn read_classes(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    named: &BTreeSet<RetentionKind>,
    deadline: WorkDeadline,
) -> Result<HashMap<RetentionKind, i16>, BrokerError> {
    let mut classes = HashMap::with_capacity(named.len());
    if named.is_empty() {
        return Ok(classes);
    }
    let statement = &REGISTERED_CLASSES;
    let family_code = family.as_i16();
    let periods: Vec<i16> = named.iter().filter_map(|kind| kind.period_days()).collect();
    let bound = statement
        .bind()
        .value(&family_code)
        .value(&periods)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    for row in &rows {
        let period_days: Option<i16> = column(row, statement, "period_days")?;
        let kind = match period_days {
            Some(days) => RetentionKind::Period { days },
            None => RetentionKind::Forever,
        };
        let class: i16 = column(row, statement, "retention_class_id")?;
        let _none_before = classes.insert(kind, class);
    }
    Ok(classes)
}

/// The classes of the versions of the items that name no retention.
async fn read_version_classes(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[OutboxStartItem],
    deadline: WorkDeadline,
) -> Result<HashMap<String, Vec<(i16, i16)>>, BrokerError> {
    let distinct: BTreeSet<(&str, i16)> = items
        .iter()
        .filter(|item| item.retention.kind().is_none())
        .map(|item| (item.workflow_name.as_str(), item.version))
        .collect();
    let mut classes: HashMap<String, Vec<(i16, i16)>> = HashMap::with_capacity(distinct.len());
    if distinct.is_empty() {
        return Ok(classes);
    }
    let statement = &REGISTERED_VERSIONS;
    let names: Vec<&str> = distinct.iter().map(|(name, _)| *name).collect();
    let versions: Vec<i16> = distinct.iter().map(|(_, version)| *version).collect();
    let bound = statement.bind().value(&names).value(&versions).finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    for row in &rows {
        let name: String = column(row, statement, "name")?;
        let version: i16 = column(row, statement, "version")?;
        let class: i16 = column(row, statement, "retention_class_id")?;
        classes.entry(name).or_default().push((version, class));
    }
    Ok(classes)
}

#[cfg(test)]
mod wk03_registered_names_tests {
    use super::*;

    /// Exact-count test: `StartNames::version_class` borrows `&str`
    /// without allocating a `String` on every lookup.
    #[test]
    fn start_names_version_class_lookup_makes_zero_allocs() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let mut version_classes = HashMap::new();
        version_classes.insert("orders.flow".to_owned(), vec![(1, 10), (2, 20)]);
        let names = StartNames {
            classes: HashMap::new(),
            version_classes,
        };

        let before = alloc_count_of_this_thread();
        for _ in 0..100 {
            assert_eq!(names.version_class("orders.flow", 2), Some(20));
            assert_eq!(names.version_class("orders.flow", 99), None);
            assert_eq!(names.version_class("missing.flow", 1), None);
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "StartNames::version_class lookups must make 0 heap allocs, got {allocs}"
        );
    }
}
