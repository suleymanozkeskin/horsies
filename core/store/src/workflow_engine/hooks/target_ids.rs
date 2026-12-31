//! The ids of the end hook targets that a declaration names, registered on
//! first use.
//!
//! A step's end hook names its target by identity ([`HookTargetSpec`]): a
//! queued task with its written deadline, or a workflow version. The step row
//! and the graph shape store target ids. Before the transaction that writes
//! the step (or builds the graph), the engine finds the id of each target: in
//! the [`HookTargetCache`] of the wake-up, then by a read of the identity. A target
//! with no row gets one in a short transaction of its own, never inside the
//! step's transaction: the missing targets in ascending [`HookTargetKey`],
//! each an insert on the identity with `ON CONFLICT DO NOTHING`, then a read
//! of the id. Registration writes the targets of run hooks with the same
//! statements, the same id sequence and the same order, so two writers never
//! wait for each other in a cycle.
//!
//! The rows are counted against [`HOOK_TARGET_ROWS_MAXIMUM`]: every writer
//! inserts under the registry order lock and counts the rows after its
//! inserts, in the same transaction; a count over the maximum rolls the
//! inserts back.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, one_row, query_in, read_on, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::{REGISTRY_ORDER_LOCK_KEY1, REGISTRY_ORDER_LOCK_KEY2};
use crate::workflow_engine::hooks::model::{DeclaredEndHooks, HookTargetId};
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, RollbackOutcome, Row,
    TypedStatement, WorkDeadline,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::{
    HookTargetSpec, RunLimitScope, StoredLengthError, TaskKind,
};
use perennial_core_model::core::defaults::HOOKS_PER_SUBJECT_MAXIMUM;

/// The most target ids that one cache holds. Reason: it bounds the memory of a
/// wake-up; its code names few targets, and a full cache is cleared and fills again
/// from reads.
pub const HOOK_TARGET_CACHE_ENTRIES: usize = 4_096;

/// The most rows of `perennial_hook_targets`. Reason: no path deletes a target
/// row, and a step's hook with a deadline computed per call writes a new
/// target each time; without a maximum the table grows without limit. A
/// write that would pass it is refused (`END_HOOK_TARGET_MAXIMUM_REACHED`).
pub const HOOK_TARGET_ROWS_MAXIMUM: i64 = 100_000;

/// The count of the target rows. The sequence of the ids is no count: an
/// insert that rolls back or loses a race to the same identity still takes a
/// value.
pub const COUNT_HOOK_TARGETS_SQL: &str =
    "SELECT count(*) AS target_rows FROM perennial.perennial_hook_targets";

/// The read of a task target by identity: the task name row with the scope of
/// its run limit, and the target row when it exists.
pub(crate) const READ_TASK_HOOK_TARGET_SQL: &str = "SELECT tn.task_name_id, tn.kind AS task_kind, \
            tn.run_limit_scope, t.hook_target_id \
     FROM perennial.perennial_task_names tn \
     LEFT JOIN perennial.perennial_hook_targets t \
       ON t.kind = 1 AND t.task_name_id = tn.task_name_id AND t.workflow_version_id IS NULL \
      AND t.deadline_kind = $2::int2 \
      AND t.deadline_length IS NOT DISTINCT FROM $3::int8::float8 * interval '1 microsecond' \
     WHERE tn.name = $1::text";

/// The read of a workflow version target by identity: the version row with
/// the scope of its run limit, and the target row when it exists.
pub(crate) const READ_WORKFLOW_HOOK_TARGET_SQL: &str = "SELECT wv.workflow_version_id, \
            wv.run_limit_scope, t.hook_target_id \
     FROM perennial.perennial_workflows wf \
     JOIN perennial.perennial_workflow_versions wv \
       ON wv.workflow_id = wf.workflow_id AND wv.version = $2::int2 \
     LEFT JOIN perennial.perennial_hook_targets t \
       ON t.kind = 2 AND t.task_name_id IS NULL AND t.workflow_version_id = wv.workflow_version_id \
      AND t.deadline_kind IS NULL AND t.deadline_length IS NULL \
     WHERE wf.name = $1::text";

/// The insert of one target on its identity. A row with the identity stays as
/// it is; the sequence value that the insert took is not reused.
pub(crate) const INSERT_HOOK_TARGET_SQL: &str = "INSERT INTO perennial.perennial_hook_targets ( \
         hook_target_id, task_name_id, workflow_version_id, deadline_length, kind, deadline_kind \
     ) VALUES ( \
         pg_catalog.nextval('perennial.perennial_hook_target_id'::regclass), $1::int4, $2::int4, \
         $3::int8::float8 * interval '1 microsecond', $4::int2, $5::int2 \
     ) \
     ON CONFLICT ON CONSTRAINT perennial_hook_targets_identity DO NOTHING";

static READ_TASK_HOOK_TARGET: TypedStatement = TypedStatement::new(
    "end_hooks_read_task_target",
    READ_TASK_HOOK_TARGET_SQL,
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

static READ_WORKFLOW_HOOK_TARGET: TypedStatement = TypedStatement::new(
    "end_hooks_read_workflow_target",
    READ_WORKFLOW_HOOK_TARGET_SQL,
    &[ParameterType::Text, ParameterType::Int2],
);

static TAKE_REGISTRY_ORDER_LOCK: TypedStatement = TypedStatement::new(
    "end_hooks_take_registry_order_lock",
    "SELECT pg_advisory_xact_lock($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

static COUNT_HOOK_TARGETS: TypedStatement =
    TypedStatement::new("end_hooks_count_targets", COUNT_HOOK_TARGETS_SQL, &[]);

static INSERT_HOOK_TARGET: TypedStatement = TypedStatement::new(
    "end_hooks_insert_target",
    INSERT_HOOK_TARGET_SQL,
    &[
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

/// The identity of a target in the columns of its unique key. Every writer
/// inserts several targets in ascending order of this key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct HookTargetKey {
    pub kind: i16,
    pub task_name_id: Option<i32>,
    pub workflow_version_id: Option<i32>,
    pub deadline_kind: Option<i16>,
    pub deadline_micros: Option<i64>,
}

impl HookTargetKey {
    /// The key of a queued task target.
    pub const fn task(task_name_id: i32, deadline: (i16, Option<i64>)) -> Self {
        Self {
            kind: 1,
            task_name_id: Some(task_name_id),
            workflow_version_id: None,
            deadline_kind: Some(deadline.0),
            deadline_micros: deadline.1,
        }
    }

    /// The key of a workflow version target.
    pub const fn workflow_version(workflow_version_id: i32) -> Self {
        Self {
            kind: 2,
            task_name_id: None,
            workflow_version_id: Some(workflow_version_id),
            deadline_kind: None,
            deadline_micros: None,
        }
    }
}

/// The target ids that one wake-up found, by identity. No path changes or deletes a
/// target row, but a failover can lose one, and its id can go to another target then.
/// A step row stores the bare id. So a cache lives as long as its wake-up and no
/// longer: the next wake-up reads the ids that the database has.
#[derive(Debug, Default)]
pub struct HookTargetCache {
    ids: Mutex<HashMap<HookTargetSpec, HookTargetId>>,
}

impl HookTargetCache {
    /// An empty cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// The id of `spec`, when the cache holds it.
    pub fn get(&self, spec: &HookTargetSpec) -> Option<HookTargetId> {
        // A panic while the lock was held leaves a map of whole entries.
        let ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        ids.get(spec).copied()
    }

    /// Keeps the id of `spec`; a full cache is cleared first.
    pub fn remember(&self, spec: &HookTargetSpec, id: HookTargetId) {
        let mut ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        if ids.len() >= HOOK_TARGET_CACHE_ENTRIES && !ids.contains_key(spec) {
            ids.clear();
        }
        let _replaced = ids.insert(spec.clone(), id);
    }
}

/// Why a declared hook list cannot be written. `hook_index` is the 1-based
/// place of the hook in its list.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndHookDeclarationRefusal {
    #[error("{count} end hooks; the maximum is {HOOKS_PER_SUBJECT_MAXIMUM}")]
    TooManyHooks { count: usize },
    #[error("end hook {hook_index}: deadline: {cause}")]
    InvalidDeadline {
        hook_index: usize,
        cause: StoredLengthError,
    },
    #[error("end hook {hook_index} names {target:?}, which is not registered")]
    TargetNotRegistered {
        hook_index: usize,
        target: HookTargetSpec,
    },
    #[error("end hook {hook_index} names task `{task_name}`, which is not a queued task")]
    TaskTargetNotQueued {
        hook_index: usize,
        task_name: String,
    },
    /// The target's run limit is keyed by a field of the run's input; a hook
    /// run's input is its subject's end, resolved after the start, so no key
    /// exists at the start (`RUN_LIMIT_KEY_ON_END_HOOK_TARGET`).
    #[error(
        "end hook {hook_index} names {target:?}, whose run limit is keyed by an input field \
         (RUN_LIMIT_KEY_ON_END_HOOK_TARGET)"
    )]
    TargetRunLimitKeyedByInputField {
        hook_index: usize,
        target: HookTargetSpec,
    },
}

/// The target rows would pass [`HOOK_TARGET_ROWS_MAXIMUM`]: the inserts of
/// the declaration's new targets rolled back. Its deploy cause is
/// `END_HOOK_TARGET_MAXIMUM_REACHED`, which each caller names with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "{rows} end hook target rows with the new targets; the maximum is \
     {HOOK_TARGET_ROWS_MAXIMUM}"
)]
pub struct HookTargetMaximumReached {
    /// The rows that the insert transaction counted, its new rows included.
    pub rows: i64,
}

/// The failure of [`resolve_end_hook_targets`].
#[derive(Debug, thiserror::Error)]
pub enum ResolveEndHooksError {
    /// The declaration cannot be written; nothing was written.
    #[error(transparent)]
    Refused(EndHookDeclarationRefusal),
    /// A new target would pass the maximum of target rows; nothing was
    /// written. A deployment problem: the code declares targets without end.
    #[error(transparent)]
    MaximumReached(HookTargetMaximumReached),
    /// A statement failed. Targets inserted before it may be committed; each
    /// is a registered target like any other.
    #[error(transparent)]
    Database(#[from] BrokerError),
}

/// Checks the count and the deadlines of a declaration. Pure.
pub(crate) fn check_end_hook_declaration(
    declared: &[HookTargetSpec],
) -> Result<(), EndHookDeclarationRefusal> {
    if declared.len() > HOOKS_PER_SUBJECT_MAXIMUM {
        return Err(EndHookDeclarationRefusal::TooManyHooks {
            count: declared.len(),
        });
    }
    for (position, spec) in declared.iter().enumerate() {
        match spec {
            HookTargetSpec::Task { deadline, .. } => {
                if let Err(cause) = deadline.stored() {
                    return Err(EndHookDeclarationRefusal::InvalidDeadline {
                        hook_index: position + 1,
                        cause,
                    });
                }
            }
            HookTargetSpec::WorkflowVersion { .. } => {}
        }
    }
    Ok(())
}

/// The registered ids of the targets of `declared`, in hook index order,
/// writing the target rows that do not exist yet. Checks out a connection
/// only when the cache misses. Runs outside any other transaction of the
/// caller: its inserts commit in their own transaction.
///
/// Refuses (nothing written) a declaration of more than
/// `HOOKS_PER_SUBJECT_MAXIMUM` hooks, a deadline that cannot be stored, a
/// target whose task or workflow version is not registered, a task target
/// that is not a queued task, a target whose run limit is keyed by an input
/// field, and new targets that would pass [`HOOK_TARGET_ROWS_MAXIMUM`].
pub async fn resolve_end_hook_targets(
    pool: &CorePool,
    cache: &HookTargetCache,
    log: StatementLog,
    declared: &[HookTargetSpec],
    deadline: WorkDeadline,
) -> Result<DeclaredEndHooks, ResolveEndHooksError> {
    check_end_hook_declaration(declared).map_err(ResolveEndHooksError::Refused)?;
    let known = cached_ids(cache, declared);
    if known.len() == distinct_count(declared) {
        return Ok(hooks_of(declared, &known));
    }
    let mut conn = checkout_batch(pool, &READ_TASK_HOOK_TARGET, deadline).await?;
    resolve_end_hook_targets_on(&mut conn, cache, log, declared, deadline).await
}

/// [`resolve_end_hook_targets`] on a connection that the caller holds and
/// that is in no transaction.
pub async fn resolve_end_hook_targets_on(
    conn: &mut PooledConnection,
    cache: &HookTargetCache,
    log: StatementLog,
    declared: &[HookTargetSpec],
    deadline: WorkDeadline,
) -> Result<DeclaredEndHooks, ResolveEndHooksError> {
    check_end_hook_declaration(declared).map_err(ResolveEndHooksError::Refused)?;
    let mut known = cached_ids(cache, declared);
    let missing = distinct(
        declared
            .iter()
            .filter(|spec| !known.contains_key(*spec))
            .collect(),
    );
    if !missing.is_empty() {
        let found = read_targets_on(conn, log, &missing, deadline).await?;
        refuse_unregistered(declared, &found).map_err(ResolveEndHooksError::Refused)?;
        let written = write_missing_targets_on(conn, log, &missing, found, deadline)
            .await?
            .map_err(ResolveEndHooksError::MaximumReached)?;
        for (spec, id) in written {
            cache.remember(spec, id);
            let _replaced = known.insert(spec, id);
        }
    }
    Ok(hooks_of(declared, &known))
}

/// The ids of the specs of `declared` that the cache holds.
fn cached_ids<'a>(
    cache: &HookTargetCache,
    declared: &'a [HookTargetSpec],
) -> HashMap<&'a HookTargetSpec, HookTargetId> {
    declared
        .iter()
        .filter_map(|spec| cache.get(spec).map(|id| (spec, id)))
        .collect()
}

fn distinct_count(declared: &[HookTargetSpec]) -> usize {
    declared.iter().collect::<HashSet<_>>().len()
}

/// The specs of `specs` without repeats, in first-seen order.
fn distinct(specs: Vec<&HookTargetSpec>) -> Vec<&HookTargetSpec> {
    let mut seen = HashSet::new();
    specs
        .into_iter()
        .filter(|spec| seen.insert(*spec))
        .collect()
}

/// The hook list of `declared`, each target of which `known` holds.
fn hooks_of(
    declared: &[HookTargetSpec],
    known: &HashMap<&HookTargetSpec, HookTargetId>,
) -> DeclaredEndHooks {
    let ids = declared
        .iter()
        .map(|spec| match known.get(spec) {
            Some(id) => *id,
            None => panic!("end hook target {spec:?} has no id after its row was read or written"),
        })
        .collect::<Vec<_>>();
    DeclaredEndHooks::from_targets(ids).unwrap_or_else(|cause| {
        panic!("a checked end hook declaration of {declared:?} gave no hook list: {cause}")
    })
}

/// What the read of one identity found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetLookup {
    /// The task or workflow version is registered; the target row exists when
    /// `id` holds one.
    Registered {
        key: HookTargetKey,
        id: Option<HookTargetId>,
    },
    /// No task name or no workflow version of the identity.
    NotRegistered,
    /// The task name is registered as a database step task.
    TaskNotQueued,
    /// The task or the workflow version has a run limit keyed by an input
    /// field.
    RunLimitKeyedByInputField,
}

async fn read_targets_on<'a>(
    conn: &mut PooledConnection,
    log: StatementLog,
    specs: &[&'a HookTargetSpec],
    deadline: WorkDeadline,
) -> Result<HashMap<&'a HookTargetSpec, TargetLookup>, BrokerError> {
    let mut found = HashMap::with_capacity(specs.len());
    for spec in specs {
        let lookup = read_target_on(conn, log, spec, deadline).await?;
        let _replaced = found.insert(*spec, lookup);
    }
    Ok(found)
}

#[compiled_once]
async fn read_target_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    spec: &HookTargetSpec,
    deadline: WorkDeadline,
) -> Result<TargetLookup, BrokerError> {
    match spec {
        HookTargetSpec::Task {
            task_name,
            deadline: hook_deadline,
        } => {
            let stored = stored_task_deadline(spec, hook_deadline.stored());
            let bound = READ_TASK_HOOK_TARGET
                .bind()
                .value(task_name)
                .value(&stored.0)
                .value(&stored.1)
                .finish();
            let rows = read_on(conn, log, &bound, deadline).await?;
            decode_task_lookup(rows.first(), stored)
        }
        HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        } => {
            let bound = READ_WORKFLOW_HOOK_TARGET
                .bind()
                .value(workflow_name)
                .value(version)
                .finish();
            let rows = read_on(conn, log, &bound, deadline).await?;
            decode_workflow_lookup(rows.first())
        }
    }
}

/// The stored deadline of a checked declaration.
fn stored_task_deadline(
    spec: &HookTargetSpec,
    stored: Result<(i16, Option<i64>), StoredLengthError>,
) -> (i16, Option<i64>) {
    stored.unwrap_or_else(|cause| panic!("checked end hook {spec:?} has a bad deadline: {cause}"))
}

fn decode_task_lookup(
    row: Option<&Row>,
    stored: (i16, Option<i64>),
) -> Result<TargetLookup, BrokerError> {
    let Some(row) = row else {
        return Ok(TargetLookup::NotRegistered);
    };
    let task_name_id: i32 = column(row, &READ_TASK_HOOK_TARGET, "task_name_id")?;
    let task_kind: i16 = column(row, &READ_TASK_HOOK_TARGET, "task_kind")?;
    let scope: Option<i16> = column(row, &READ_TASK_HOOK_TARGET, "run_limit_scope")?;
    let id: Option<i32> = column(row, &READ_TASK_HOOK_TARGET, "hook_target_id")?;
    let task_name = || format!("task name {task_name_id}");
    let kind = TaskKind::from_i16(task_kind)
        .map_err(|_outside| ContractBreach::outside_its_set(task_name(), "kind", task_kind))?;
    let scope = scope
        .map(|code| stored_run_limit_scope(task_name(), code))
        .transpose()?;
    match (kind, scope) {
        (TaskKind::DatabaseStep, _) => Ok(TargetLookup::TaskNotQueued),
        (TaskKind::Queued, Some(RunLimitScope::InputField)) => {
            Ok(TargetLookup::RunLimitKeyedByInputField)
        }
        (TaskKind::Queued, None | Some(RunLimitScope::WholeLimit | RunLimitScope::CreatingRun)) => {
            Ok(TargetLookup::Registered {
                key: HookTargetKey::task(task_name_id, stored),
                id: id.map(stored_target_id).transpose()?,
            })
        }
    }
}

/// The scope of the run limit of `owner` (a task name or a workflow version)
/// from its stored `run_limit_scope`. Pure.
///
/// Errors: a code outside 1 to 3.
fn stored_run_limit_scope(owner: String, code: i16) -> Result<RunLimitScope, ContractBreach> {
    RunLimitScope::from_i16(code)
        .map_err(|_outside| ContractBreach::outside_its_set(owner, "run limit scope", code))
}

fn decode_workflow_lookup(row: Option<&Row>) -> Result<TargetLookup, BrokerError> {
    let Some(row) = row else {
        return Ok(TargetLookup::NotRegistered);
    };
    let version_id: i32 = column(row, &READ_WORKFLOW_HOOK_TARGET, "workflow_version_id")?;
    let scope: Option<i16> = column(row, &READ_WORKFLOW_HOOK_TARGET, "run_limit_scope")?;
    let id: Option<i32> = column(row, &READ_WORKFLOW_HOOK_TARGET, "hook_target_id")?;
    let scope = scope
        .map(|code| stored_run_limit_scope(format!("workflow version {version_id}"), code))
        .transpose()?;
    match scope {
        Some(RunLimitScope::InputField) => Ok(TargetLookup::RunLimitKeyedByInputField),
        None | Some(RunLimitScope::WholeLimit | RunLimitScope::CreatingRun) => {
            Ok(TargetLookup::Registered {
                key: HookTargetKey::workflow_version(version_id),
                id: id.map(stored_target_id).transpose()?,
            })
        }
    }
}

fn stored_target_id(id: i32) -> Result<HookTargetId, ContractBreach> {
    HookTargetId::new(id)
        .map_err(|cause| ContractBreach::does_not_decode(format!("end hook target {id}"), cause))
}

/// Refuses the first hook, in hook index order, whose target cannot be named.
fn refuse_unregistered(
    declared: &[HookTargetSpec],
    found: &HashMap<&HookTargetSpec, TargetLookup>,
) -> Result<(), EndHookDeclarationRefusal> {
    for (position, spec) in declared.iter().enumerate() {
        match (found.get(spec), spec) {
            (Some(TargetLookup::NotRegistered), _) => {
                return Err(EndHookDeclarationRefusal::TargetNotRegistered {
                    hook_index: position + 1,
                    target: spec.clone(),
                });
            }
            (Some(TargetLookup::TaskNotQueued), HookTargetSpec::Task { task_name, .. }) => {
                return Err(EndHookDeclarationRefusal::TaskTargetNotQueued {
                    hook_index: position + 1,
                    task_name: task_name.clone(),
                });
            }
            (Some(TargetLookup::TaskNotQueued), HookTargetSpec::WorkflowVersion { .. }) => {
                panic!("a workflow target {spec:?} was read as a task that is not queued")
            }
            (Some(TargetLookup::RunLimitKeyedByInputField), _) => {
                return Err(EndHookDeclarationRefusal::TargetRunLimitKeyedByInputField {
                    hook_index: position + 1,
                    target: spec.clone(),
                });
            }
            (Some(TargetLookup::Registered { .. }) | None, _) => {}
        }
    }
    Ok(())
}

/// The spec of each target with its id.
type WrittenTargets<'a> = Vec<(&'a HookTargetSpec, HookTargetId)>;

/// Inserts the targets of `found` that have no row, in ascending key, in one
/// transaction; then reads each id again. Returns every spec of `specs` with
/// its id, or the refusal of new targets that would pass the maximum (nothing
/// written).
async fn write_missing_targets_on<'a>(
    conn: &mut PooledConnection,
    log: StatementLog,
    specs: &[&'a HookTargetSpec],
    found: HashMap<&'a HookTargetSpec, TargetLookup>,
    deadline: WorkDeadline,
) -> Result<Result<WrittenTargets<'a>, HookTargetMaximumReached>, BrokerError> {
    let mut keys: Vec<HookTargetKey> = found
        .values()
        .filter_map(|lookup| match lookup {
            TargetLookup::Registered { key, id: None } => Some(*key),
            TargetLookup::Registered { id: Some(_), .. }
            | TargetLookup::NotRegistered
            | TargetLookup::TaskNotQueued
            | TargetLookup::RunLimitKeyedByInputField => None,
        })
        .collect();
    keys.sort_unstable();
    keys.dedup();
    if !keys.is_empty() {
        if let Err(reached) = insert_targets_on(conn, log, &keys, deadline).await? {
            return Ok(Err(reached));
        }
    }
    let mut written = Vec::with_capacity(specs.len());
    for spec in specs {
        let id = match found.get(spec) {
            Some(TargetLookup::Registered { id: Some(id), .. }) => *id,
            Some(TargetLookup::Registered { id: None, .. }) => {
                read_written_id_on(conn, log, spec, deadline).await?
            }
            Some(
                TargetLookup::NotRegistered
                | TargetLookup::TaskNotQueued
                | TargetLookup::RunLimitKeyedByInputField,
            )
            | None => {
                panic!("end hook target {spec:?} reached the write after its refusal check")
            }
        };
        written.push((*spec, id));
    }
    Ok(Ok(written))
}

/// The id of the target of `spec`, whose row the insert of this call wrote.
///
/// Errors: a failed statement; no row of the target, although its insert
/// committed ([`BrokerError::ReadContract`]).
async fn read_written_id_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    spec: &HookTargetSpec,
    deadline: WorkDeadline,
) -> Result<HookTargetId, BrokerError> {
    match read_target_on(conn, log, spec, deadline).await? {
        TargetLookup::Registered { id: Some(id), .. } => Ok(id),
        other @ (TargetLookup::Registered { id: None, .. }
        | TargetLookup::NotRegistered
        | TargetLookup::TaskNotQueued
        | TargetLookup::RunLimitKeyedByInputField) => Err(ContractBreach::impossible(
            format!("end hook target {spec:?}"),
            format!("its insert committed, and the read after it found {other:?}"),
        )
        .into()),
    }
}

/// Inserts `keys` (ascending) in one transaction of their own, under the
/// registry order lock (taken first, alone), and counts the rows after the
/// inserts. A count over [`HOOK_TARGET_ROWS_MAXIMUM`] rolls the inserts back.
/// Every writer of target rows counts under the same lock, so the count is
/// exact.
async fn insert_targets_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    keys: &[HookTargetKey],
    deadline: WorkDeadline,
) -> Result<Result<(), HookTargetMaximumReached>, BrokerError> {
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match insert_and_count_in(&mut tx, log, keys, deadline).await {
        Ok(rows) if rows <= HOOK_TARGET_ROWS_MAXIMUM => {
            tx.commit(deadline).await?;
            Ok(Ok(()))
        }
        Ok(rows) => {
            roll_back_targets(tx, deadline).await;
            Ok(Err(HookTargetMaximumReached { rows }))
        }
        Err(cause) => {
            roll_back_targets(tx, deadline).await;
            Err(cause)
        }
    }
}

/// The lock, the inserts and the count of [`insert_targets_on`].
async fn insert_and_count_in(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    keys: &[HookTargetKey],
    deadline: WorkDeadline,
) -> Result<i64, BrokerError> {
    let lock = TAKE_REGISTRY_ORDER_LOCK
        .bind()
        .value(&REGISTRY_ORDER_LOCK_KEY1)
        .value(&REGISTRY_ORDER_LOCK_KEY2)
        .finish();
    let _locked = query_in(tx, log, &lock, deadline).await?;
    for key in keys {
        let bound = INSERT_HOOK_TARGET
            .bind()
            .value(&key.task_name_id)
            .value(&key.workflow_version_id)
            .value(&key.deadline_micros)
            .value(&key.kind)
            .value(&key.deadline_kind)
            .finish();
        let _inserted = execute_in(tx, log, &bound, deadline).await?;
    }
    let rows = query_in(tx, log, &COUNT_HOOK_TARGETS.bind().finish(), deadline).await?;
    let row = one_row(rows, &COUNT_HOOK_TARGETS)?;
    Ok(column(&row, &COUNT_HOOK_TARGETS, "target_rows")?)
}

/// Ends the insert transaction with nothing written. A connection that cannot
/// roll back is discarded by the pool, which ends the transaction too.
async fn roll_back_targets(tx: perennial_core_db::db::Transaction<'_>, deadline: WorkDeadline) {
    match tx.rollback(deadline).await {
        RollbackOutcome::RolledBack | RollbackOutcome::ConnectionDiscarded(_) => {}
    }
}
