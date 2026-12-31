//! Registry name-to-id cache for durable context calls: resolves retention
//! classes (`(RetentionFamily, RetentionKind) <-> retention_class_id`) and
//! published value names (`(owner, name) -> value_name_id`) once from
//! PostgreSQL and serves subsequent calls from memory.
//!
//! No path updates or deletes a registry row. A failover can lose one: the id of a
//! lost retention class goes to no other class
//! (`RetentionClassDeclaration::id_of_a_new_class`), but the id of a lost value name can
//! go to another name, so a process that held it must start again. Misses are never cached so a newly deployed registration
//! becomes visible immediately.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

use perennial_core_db::db::{
    CorePool, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::declarations::{RetentionFamily, RetentionKind};
use perennial_core_operations::operations::wire::families::sends::values::{
    RetentionDays, RetentionWire,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, first_row, query_in, read_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;

static LOOKUP_PERIOD_CLASS: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_period_class",
    "SELECT retention_class_id FROM perennial.perennial_retention_classes \
     WHERE family = $1 AND kind = $2 AND period_days = $3",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

static LOOKUP_FOREVER_CLASS: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_forever_class",
    "SELECT retention_class_id FROM perennial.perennial_retention_classes \
     WHERE family = $1 AND kind = $2",
    &[ParameterType::Int2, ParameterType::Int2],
);

static LOOKUP_TASK_DEFAULT_CLASS: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_task_default_class",
    "SELECT kind, retention_class_id FROM perennial.perennial_task_names WHERE name = $1",
    &[ParameterType::Text],
);

static LOOKUP_WORKFLOW_VERSION_CLASS: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_wf_version_class",
    "SELECT v.retention_class_id \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
     WHERE wf.name = $1 AND v.version = $2",
    &[ParameterType::Text, ParameterType::Int2],
);

static LOOKUP_WORKFLOW_LATEST_CLASS: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_wf_latest_class",
    "SELECT v.retention_class_id \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
     WHERE wf.name = $1 \
     ORDER BY v.version DESC LIMIT 1",
    &[ParameterType::Text],
);

static LOOKUP_CLASS_BY_ID: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_class_by_id",
    "SELECT family, kind, period_days FROM perennial.perennial_retention_classes \
     WHERE retention_class_id = $1",
    &[ParameterType::Int2],
);

static LOOKUP_TASK_VALUE_NAME: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_task_value_name",
    "SELECT vn.value_name_id \
     FROM perennial.perennial_value_names vn \
     JOIN perennial.perennial_task_names t ON t.task_name_id = vn.task_name_id \
     WHERE vn.owner_kind = 1 AND t.name = $1 AND vn.name = $2",
    &[ParameterType::Text, ParameterType::Text],
);

static LOOKUP_WORKFLOW_VALUE_NAME: TypedStatement = TypedStatement::new(
    "durable_cache_lookup_workflow_value_name",
    "SELECT vn.value_name_id \
     FROM perennial.perennial_value_names vn \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = vn.workflow_id \
     WHERE vn.owner_kind = 2 AND wf.name = $1 AND vn.name = $2",
    &[ParameterType::Text, ParameterType::Text],
);

/// The registered definition that owns a published value name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum ValueNameOwner {
    Task(String),
    Workflow(String),
}

impl ValueNameOwner {
    pub fn name(&self) -> &str {
        match self {
            Self::Task(name) | Self::Workflow(name) => name,
        }
    }

    /// The statement that finds the id of a value name of this definition.
    fn lookup(&self) -> &'static TypedStatement {
        match self {
            Self::Task(_) => &LOOKUP_TASK_VALUE_NAME,
            Self::Workflow(_) => &LOOKUP_WORKFLOW_VALUE_NAME,
        }
    }
}

#[derive(Default)]
struct ValueNameMap {
    task: HashMap<String, HashMap<String, i32>>,
    workflow: HashMap<String, HashMap<String, i32>>,
}

impl ValueNameMap {
    fn get(&self, owner: &ValueNameOwner, name: &str) -> Option<i32> {
        let by_owner = match owner {
            ValueNameOwner::Task(_) => &self.task,
            ValueNameOwner::Workflow(_) => &self.workflow,
        };
        by_owner.get(owner.name())?.get(name).copied()
    }

    fn insert(&mut self, owner: &ValueNameOwner, name: &str, id: i32) {
        let by_owner = match owner {
            ValueNameOwner::Task(_) => &mut self.task,
            ValueNameOwner::Workflow(_) => &mut self.workflow,
        };
        if let Some(names) = by_owner.get_mut(owner.name()) {
            let _ = names.insert(name.to_owned(), id);
        } else {
            let mut names = HashMap::new();
            let _ = names.insert(name.to_owned(), id);
            let _ = by_owner.insert(owner.name().to_owned(), names);
        }
    }
}

/// Shared cache of retention classes and published value names for durable
/// wake-ups.
#[derive(Default)]
pub struct DurableRegistryCache {
    retention_by_key: Mutex<HashMap<(RetentionFamily, RetentionKind), i16>>,
    retention_by_id: Mutex<HashMap<i16, RetentionKind>>,
    value_names: Mutex<ValueNameMap>,
    db_lookups: AtomicUsize,
}

fn kind_of(retention: RetentionWire) -> RetentionKind {
    match retention {
        RetentionWire::Days(days) => RetentionKind::Period { days: days.get() },
        RetentionWire::Forever => RetentionKind::Forever,
    }
}

/// The public form of the stored `kind` of the class `retention_class_id`.
/// Pure.
///
/// Errors: a period outside the bounds of a retention period.
fn wire_of(retention_class_id: i16, kind: RetentionKind) -> Result<RetentionWire, ContractBreach> {
    match kind {
        RetentionKind::Forever => Ok(RetentionWire::Forever),
        RetentionKind::Period { days } => RetentionDays::new(days)
            .map(RetentionWire::Days)
            .map_err(|cause| {
                ContractBreach::does_not_decode(
                    format!("retention class {retention_class_id}"),
                    format!("its period of {days} days: {cause}"),
                )
            }),
    }
}

impl DurableRegistryCache {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn db_lookups(&self) -> usize {
        self.db_lookups.load(Ordering::Acquire)
    }

    fn remember_retention(&self, family: RetentionFamily, kind: RetentionKind, id: i16) {
        let _ = self
            .retention_by_key
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((family, kind), id);
        let _ = self
            .retention_by_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, kind);
    }

    /// Resolves `(family, retention)` to its `retention_class_id`, checking
    /// the cache first and querying PostgreSQL on a cache miss. Returns `None`
    /// when no matching retention class is registered.
    pub(crate) async fn resolve_retention_id(
        &self,
        pool: &CorePool,
        log: StatementLog,
        family: RetentionFamily,
        retention: RetentionWire,
    ) -> Result<Option<i16>, BrokerError> {
        let kind = kind_of(retention);
        if let Some(id) = self
            .retention_by_key
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(family, kind))
            .copied()
        {
            return Ok(Some(id));
        }
        self.db_lookups.fetch_add(1, Ordering::AcqRel);
        let deadline = pool.worker_parent_work_deadline();
        let family_code = family.as_i16();
        let kind_code = kind.code();
        let period_days = kind.period_days();
        let statement = match period_days {
            Some(_) => &LOOKUP_PERIOD_CLASS,
            None => &LOOKUP_FOREVER_CLASS,
        };
        let mut conn = checkout_batch(pool, statement, deadline).await?;
        let bound = match &period_days {
            Some(days) => statement
                .bind()
                .value(&family_code)
                .value(&kind_code)
                .value(days)
                .finish(),
            None => statement
                .bind()
                .value(&family_code)
                .value(&kind_code)
                .finish(),
        };
        let rows = read_on(&mut conn, log, &bound, deadline).await?;
        let Some(row) = first_row(rows) else {
            return Ok(None);
        };
        let id: i16 = column(&row, statement, "retention_class_id")?;
        self.remember_retention(family, kind, id);
        Ok(Some(id))
    }

    /// Looks up the registered default retention class of a queued task.
    /// Returns `Ok(Ok(class_id))`, or `Ok(Err(deploy_code))` when the task is
    /// not registered or is not a queued task.
    pub(crate) async fn resolve_task_default_retention_id(
        &self,
        pool: &CorePool,
        log: StatementLog,
        task_name: &str,
    ) -> Result<Result<i16, perennial_core_model::catalog::DeployCode>, BrokerError> {
        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(pool, &LOOKUP_TASK_DEFAULT_CLASS, deadline).await?;
        let name_text = task_name.to_owned();
        let bound = LOOKUP_TASK_DEFAULT_CLASS.bind().value(&name_text).finish();
        let rows = read_on(&mut conn, log, &bound, deadline).await?;
        let Some(row) = first_row(rows) else {
            return Ok(Err(
                perennial_core_model::catalog::DeployCode::TaskNotRegistered,
            ));
        };
        let kind: i16 = column(&row, &LOOKUP_TASK_DEFAULT_CLASS, "kind")?;
        if kind != 1 {
            return Ok(Err(
                perennial_core_model::catalog::DeployCode::TaskNotQueued,
            ));
        }
        let class_id: Option<i16> = column(&row, &LOOKUP_TASK_DEFAULT_CLASS, "retention_class_id")?;
        let id = class_id.ok_or_else(|| {
            ContractBreach::fact_missing(format!("queued task {task_name:?}"), "retention class")
        })?;
        Ok(Ok(id))
    }

    /// Looks up the registered default retention class of a workflow version
    /// (latest version when `version` is `None`).
    pub(crate) async fn resolve_workflow_default_retention_id(
        &self,
        pool: &CorePool,
        log: StatementLog,
        workflow_name: &str,
        version: Option<i16>,
    ) -> Result<Option<i16>, BrokerError> {
        let deadline = pool.worker_parent_work_deadline();
        let name_text = workflow_name.to_owned();
        let statement = match version {
            Some(_) => &LOOKUP_WORKFLOW_VERSION_CLASS,
            None => &LOOKUP_WORKFLOW_LATEST_CLASS,
        };
        let mut conn = checkout_batch(pool, statement, deadline).await?;
        let bound = match &version {
            Some(ver) => statement.bind().value(&name_text).value(ver).finish(),
            None => statement.bind().value(&name_text).finish(),
        };
        let rows = read_on(&mut conn, log, &bound, deadline).await?;
        let Some(row) = first_row(rows) else {
            return Ok(None);
        };
        let id: i16 = column(&row, statement, "retention_class_id")?;
        Ok(Some(id))
    }

    /// Resolves `retention_class_id` back to its public [`RetentionWire`] form
    /// (for answers that carry a [`crate::durable::wire_context::members::RunLocationWire`]).
    pub(crate) async fn resolve_retention_wire(
        &self,
        pool: &CorePool,
        log: StatementLog,
        retention_class_id: i16,
    ) -> Result<Option<RetentionWire>, BrokerError> {
        if let Some(kind) = self
            .retention_by_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&retention_class_id)
            .copied()
        {
            return Ok(Some(wire_of(retention_class_id, kind)?));
        }
        self.db_lookups.fetch_add(1, Ordering::AcqRel);
        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(pool, &LOOKUP_CLASS_BY_ID, deadline).await?;
        let bound = LOOKUP_CLASS_BY_ID
            .bind()
            .value(&retention_class_id)
            .finish();
        let rows = read_on(&mut conn, log, &bound, deadline).await?;
        let Some(row) = first_row(rows) else {
            return Ok(None);
        };
        let family_code: i16 = column(&row, &LOOKUP_CLASS_BY_ID, "family")?;
        let kind_code: i16 = column(&row, &LOOKUP_CLASS_BY_ID, "kind")?;
        let period_days: Option<i16> = column(&row, &LOOKUP_CLASS_BY_ID, "period_days")?;
        let class = format!("retention class {retention_class_id}");
        let family = RetentionFamily::from_i16(family_code)
            .map_err(|cause| ContractBreach::does_not_decode(&class, cause))?;
        let kind = match (kind_code, period_days) {
            (1, Some(days)) => RetentionKind::Period { days },
            (2, None) => RetentionKind::Forever,
            (kind, days) => {
                return Err(ContractBreach::impossible(
                    class,
                    format!("it has the kind {kind} with the period {days:?}"),
                )
                .into())
            }
        };
        self.remember_retention(family, kind, retention_class_id);
        Ok(Some(wire_of(retention_class_id, kind)?))
    }

    /// Resolves `(owner, name)` to its `value_name_id`: from the cache, else
    /// with a read in `tx`, so that the caller needs no second connection.
    /// `None`: the definition does not register that published value name.
    pub(crate) async fn resolve_value_name_id_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        owner: &ValueNameOwner,
        name: &str,
        deadline: WorkDeadline,
    ) -> Result<Option<i32>, BrokerError> {
        if let Some(id) = self.known_value_name_id(owner, name) {
            return Ok(Some(id));
        }
        self.db_lookups.fetch_add(1, Ordering::AcqRel);
        let statement = owner.lookup();
        let owner_text = owner.name();
        let bound = statement.bind().value(&owner_text).value(&name).finish();
        let rows = query_in(tx, log, &bound, deadline).await?;
        self.remember_value_name(statement, rows, owner, name)
    }

    fn known_value_name_id(&self, owner: &ValueNameOwner, name: &str) -> Option<i32> {
        self.value_names
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(owner, name)
    }

    /// The id in the first of `rows`, which the cache keeps from here on.
    fn remember_value_name(
        &self,
        statement: &'static TypedStatement,
        rows: Vec<Row>,
        owner: &ValueNameOwner,
        name: &str,
    ) -> Result<Option<i32>, BrokerError> {
        let Some(row) = first_row(rows) else {
            return Ok(None);
        };
        let id: i32 = column(&row, statement, "value_name_id")?;
        self.value_names
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(owner, name, id);
        Ok(Some(id))
    }
}

#[cfg(test)]
mod cache_alloc_tests {
    use super::*;
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    #[test]
    fn registry_cache_known_value_name_id_makes_zero_heap_allocs() {
        let cache = DurableRegistryCache::new();
        let owner = ValueNameOwner::Task("demo.task".to_owned());
        cache
            .value_names
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(&owner, "progress", 42);

        let before = alloc_count_of_this_thread();
        for _ in 0..100 {
            assert_eq!(cache.known_value_name_id(&owner, "progress"), Some(42));
            assert_eq!(cache.known_value_name_id(&owner, "missing"), None);
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "known_value_name_id lookups must make 0 heap allocs, got {allocs}"
        );
    }
}
