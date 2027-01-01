//! The rows of a declaration that the registration reads and writes in one
//! statement for each table, not in one statement for each name.
//!
//! Every function runs in the registration transaction, which holds the
//! exclusive registry order lock: between the read of the rows that exist and
//! the insert of the missing ones no other registration writes. New ids follow
//! the order of the declaration, from the highest id of the table.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap, HashSet};

use tokio_postgres::Transaction;
use uuid::Uuid;

use super::conflicts::{stored_wait_edge, TaskRunLimitBinding, READ_VERSION_WAIT_EDGES_SQL};
use super::{next_int_id, RegisteredIds, RegistrationError};
use perennial_core_model::core::declarations::{
    TaskDeclaration, TaskKind, TaskOptionsSpec, WaitEdgeSpec, WaitTarget, WorkflowForm,
    WorkflowVersionDeclaration,
};
use perennial_core_model::core::task::execution::ExecutionMode;

/// `count` new ids of `column` of `table`, ascending from its highest id.
///
/// Errors: [`RegistrationError::RegistryIdRangeExhausted`] with the first id
/// that the column cannot hold; [`RegistrationError::Statement`].
async fn new_ids(
    tx: &Transaction<'_>,
    table: &str,
    column: &str,
    count: usize,
) -> Result<Vec<i32>, RegistrationError> {
    let first = i64::from(next_int_id(tx, table, column).await?);
    (first..)
        .take(count)
        .map(|next| {
            i32::try_from(next).map_err(|_| RegistrationError::RegistryIdRangeExhausted {
                table: table.to_owned(),
                column: column.to_owned(),
                next,
            })
        })
        .collect()
}

/// Makes sure that each of `codes` is an error code of the registry, and keeps
/// their ids in `ids`. At most three statements.
///
/// Errors: as [`new_ids`].
pub(super) async fn ensure_error_codes(
    tx: &Transaction<'_>,
    codes: &[String],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    if codes.is_empty() {
        return Ok(());
    }
    let rows = tx
        .query(
            "SELECT code, error_code_id FROM perennial.perennial_error_codes \
             WHERE code = ANY($1::text[])",
            &[&codes],
        )
        .await?;
    for row in &rows {
        ids.error_codes
            .insert(row.try_get("code")?, row.try_get("error_code_id")?);
    }
    let mut seen = HashSet::new();
    let missing: Vec<&str> = codes
        .iter()
        .map(String::as_str)
        .filter(|&code| !ids.error_codes.contains_key(code) && seen.insert(code))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let made = new_ids(tx, "perennial_error_codes", "error_code_id", missing.len()).await?;
    tx.execute(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         SELECT error_code_id, code FROM unnest($1::integer[], $2::text[]) \
             AS new (error_code_id, code)",
        &[&made, &missing],
    )
    .await?;
    for (code, id) in missing.into_iter().zip(made) {
        ids.error_codes.insert(code.to_owned(), id);
    }
    Ok(())
}

/// Makes sure that the options of each of `tasks` are stored, and keeps their
/// ids in `ids`. At most three statements.
///
/// Errors: as [`new_ids`].
pub(super) async fn ensure_task_options(
    tx: &Transaction<'_>,
    tasks: &[&TaskDeclaration],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let digests: Vec<Uuid> = tasks.iter().map(|task| task.options.digest).collect();
    let rows = tx
        .query(
            "SELECT options_digest, options_id FROM perennial.perennial_task_options \
             WHERE options_digest = ANY($1::uuid[])",
            &[&digests],
        )
        .await?;
    for row in &rows {
        ids.task_options
            .insert(row.try_get("options_digest")?, row.try_get("options_id")?);
    }
    let mut seen = HashSet::new();
    let missing: Vec<&TaskOptionsSpec> = tasks
        .iter()
        .map(|task| &task.options)
        .filter(|spec| !ids.task_options.contains_key(&spec.digest) && seen.insert(spec.digest))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let made = new_ids(tx, "perennial_task_options", "options_id", missing.len()).await?;
    let new_digests: Vec<Uuid> = missing.iter().map(|spec| spec.digest).collect();
    let encoded: Vec<&[u8]> = missing.iter().map(|spec| spec.encoded.as_slice()).collect();
    tx.execute(
        "INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
         SELECT options_id, options_digest, options \
         FROM unnest($1::integer[], $2::uuid[], $3::bytea[]) \
             AS new (options_id, options_digest, options)",
        &[&made, &new_digests, &encoded],
    )
    .await?;
    ids.task_options.extend(new_digests.into_iter().zip(made));
    Ok(())
}

/// The registry row of a task that exists before this registration.
#[derive(Debug, Clone, Copy)]
pub(super) struct StoredTask {
    pub task_name_id: i32,
    pub run_limit: TaskRunLimitBinding,
}

/// The rows of `tasks` that exist, by task name. One statement.
///
/// Errors: [`RegistrationError::Statement`].
pub(super) async fn read_stored_tasks(
    tx: &Transaction<'_>,
    tasks: &[&TaskDeclaration],
) -> Result<HashMap<String, StoredTask>, RegistrationError> {
    let names: Vec<&str> = tasks.iter().map(|task| task.name.as_str()).collect();
    let rows = tx
        .query(
            "SELECT name, task_name_id, run_limit_id, run_limit_scope \
             FROM perennial.perennial_task_names \
             WHERE name = ANY($1::text[]) \
             ORDER BY task_name_id \
             FOR NO KEY UPDATE",
            &[&names],
        )
        .await?;
    rows.iter()
        .map(|row| {
            let stored = StoredTask {
                task_name_id: row.try_get("task_name_id")?,
                run_limit: TaskRunLimitBinding {
                    limit_id: row.try_get("run_limit_id")?,
                    scope_code: row.try_get("run_limit_scope")?,
                },
            };
            Ok((row.try_get("name")?, stored))
        })
        .collect()
}

/// The values of one row of `perennial_task_names`, without its id.
pub(super) struct TaskRow<'a> {
    pub name: &'a str,
    pub options_id: i32,
    pub run_limit: TaskRunLimitBinding,
    pub queue_id: Option<i16>,
    pub(super) kind_code: i16,
    pub(super) mode_code: Option<i16>,
    pub retention_class_id: Option<i16>,
}

/// Writes `rows` with the worker of `ids` as their registrant, and keeps their
/// ids in `ids`: a task of `stored` keeps its row and its id, every other one
/// gets a new row. At most three statements.
///
/// Errors: as [`new_ids`].
pub(super) async fn write_task_rows(
    tx: &Transaction<'_>,
    rows: &[TaskRow<'_>],
    stored: &HashMap<String, StoredTask>,
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let (known, new): (Vec<&TaskRow<'_>>, Vec<&TaskRow<'_>>) =
        rows.iter().partition(|row| stored.contains_key(row.name));
    if !known.is_empty() {
        let known_ids: Vec<i32> = known
            .iter()
            .map(|row| stored[row.name].task_name_id)
            .collect();
        update_task_rows(tx, &known, &known_ids, ids.worker_id).await?;
        keep_task_ids(&known, known_ids, ids);
    }
    if !new.is_empty() {
        let made = new_ids(tx, "perennial_task_names", "task_name_id", new.len()).await?;
        insert_task_rows(tx, &new, &made, ids.worker_id).await?;
        keep_task_ids(&new, made, ids);
    }
    Ok(())
}

fn keep_task_ids(rows: &[&TaskRow<'_>], row_ids: Vec<i32>, ids: &mut RegisteredIds) {
    for (row, id) in rows.iter().zip(row_ids) {
        ids.task_names.insert(row.name.to_owned(), id);
    }
}

async fn update_task_rows(
    tx: &Transaction<'_>,
    rows: &[&TaskRow<'_>],
    row_ids: &[i32],
    worker_id: i32,
) -> Result<(), RegistrationError> {
    let options: Vec<i32> = rows.iter().map(|row| row.options_id).collect();
    let queues: Vec<Option<i16>> = rows.iter().map(|row| row.queue_id).collect();
    let kinds: Vec<i16> = rows.iter().map(|row| row.kind_code).collect();
    let modes: Vec<Option<i16>> = rows.iter().map(|row| row.mode_code).collect();
    let classes: Vec<Option<i16>> = rows.iter().map(|row| row.retention_class_id).collect();
    tx.execute(
        "UPDATE perennial.perennial_task_names AS t \
         SET options_id = declared.options_id, \
             registered_by = $7, \
             queue_id = declared.queue_id, \
             kind = declared.kind, \
             execution_mode = declared.execution_mode, \
             retention_class_id = declared.retention_class_id \
         FROM unnest($1::integer[], $2::integer[], $3::smallint[], $4::smallint[], \
                     $5::smallint[], $6::smallint[]) \
             AS declared (task_name_id, options_id, queue_id, kind, execution_mode, \
                          retention_class_id) \
         WHERE t.task_name_id = declared.task_name_id",
        &[
            &row_ids, &options, &queues, &kinds, &modes, &classes, &worker_id,
        ],
    )
    .await?;
    Ok(())
}

async fn insert_task_rows(
    tx: &Transaction<'_>,
    rows: &[&TaskRow<'_>],
    row_ids: &[i32],
    worker_id: i32,
) -> Result<(), RegistrationError> {
    let options: Vec<i32> = rows.iter().map(|row| row.options_id).collect();
    let limits: Vec<Option<i32>> = rows.iter().map(|row| row.run_limit.limit_id).collect();
    let queues: Vec<Option<i16>> = rows.iter().map(|row| row.queue_id).collect();
    let kinds: Vec<i16> = rows.iter().map(|row| row.kind_code).collect();
    let modes: Vec<Option<i16>> = rows.iter().map(|row| row.mode_code).collect();
    let scopes: Vec<Option<i16>> = rows.iter().map(|row| row.run_limit.scope_code).collect();
    let names: Vec<&str> = rows.iter().map(|row| row.name).collect();
    let classes: Vec<Option<i16>> = rows.iter().map(|row| row.retention_class_id).collect();
    tx.execute(
        "INSERT INTO perennial.perennial_task_names ( \
             task_name_id, options_id, registered_by, run_limit_id, \
             queue_id, kind, execution_mode, run_limit_scope, name, \
             retention_class_id \
         ) SELECT task_name_id, options_id, $9, run_limit_id, queue_id, kind, \
                  execution_mode, run_limit_scope, name, retention_class_id \
           FROM unnest($1::integer[], $2::integer[], $3::integer[], $4::smallint[], \
                       $5::smallint[], $6::smallint[], $7::smallint[], $8::text[], \
                       $10::smallint[]) \
               AS new (task_name_id, options_id, run_limit_id, queue_id, kind, \
                       execution_mode, run_limit_scope, name, retention_class_id)",
        &[
            &row_ids, &options, &limits, &queues, &kinds, &modes, &scopes, &names, &worker_id,
            &classes,
        ],
    )
    .await?;
    Ok(())
}

/// Makes sure that each attempt route of `wanted` exists, and keeps their ids in
/// `ids`. At most three statements.
///
/// Errors: as [`new_ids`]; [`RegistrationError::StoredCodeUnexpected`] for a
/// stored mode that is no mode.
pub(super) async fn ensure_attempt_routes(
    tx: &Transaction<'_>,
    wanted: &[(i16, ExecutionMode)],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    if wanted.is_empty() {
        return Ok(());
    }
    let queues: Vec<i16> = wanted.iter().map(|&(queue_id, _)| queue_id).collect();
    let rows = tx
        .query(super::ATTEMPT_ROUTES_OF_QUEUES_SQL, &[&queues])
        .await?;
    super::keep_attempt_routes(&rows, ids)?;
    let mut seen = HashSet::new();
    let missing: Vec<(i16, ExecutionMode)> = wanted
        .iter()
        .copied()
        .filter(|route| !ids.attempt_routes.contains_key(route) && seen.insert(*route))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let made = new_ids(tx, "perennial_claim_routes", "route_id", missing.len()).await?;
    let new_queues: Vec<i16> = missing.iter().map(|&(queue_id, _)| queue_id).collect();
    let new_modes: Vec<i16> = missing.iter().map(|&(_, mode)| mode.to_db_code()).collect();
    tx.execute(
        "INSERT INTO perennial.perennial_claim_routes \
             (route_id, workflow_version_id, queue_id, kind, execution_mode) \
         SELECT route_id, NULL, queue_id, 1, execution_mode \
         FROM unnest($1::integer[], $2::smallint[], $3::smallint[]) \
             AS new (route_id, queue_id, execution_mode)",
        &[&made, &new_queues, &new_modes],
    )
    .await?;
    ids.attempt_routes.extend(missing.into_iter().zip(made));
    Ok(())
}

/// Gives the route of every registered task the priority of its queue, when the route does not
/// have it. A send that names no priority has that one, and its statement does not look for it:
/// the digest of the registry, which the statement compares, says that it is there. So this step
/// comes before each write of the digest, and it covers the tasks of other declarations too: a
/// declaration can change the priority of a queue that they are on. One statement, which is not
/// prepared: one round trip.
///
/// The other route of a task, which it takes while it runs alone, gets no priority here: each
/// claim looks at every priority of a route.
///
/// Errors: [`RegistrationError::Statement`].
pub(super) async fn ensure_priorities_of_task_routes(
    tx: &Transaction<'_>,
) -> Result<(), RegistrationError> {
    tx.execute_typed(
        "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT DISTINCT r.route_id, q.priority \
         FROM perennial.perennial_task_names t \
         JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
         JOIN perennial.perennial_claim_routes r \
           ON r.kind = 1 AND r.queue_id = t.queue_id AND r.execution_mode = t.execution_mode \
         ORDER BY r.route_id \
         ON CONFLICT (route_id, priority) DO NOTHING",
        &[],
    )
    .await?;
    Ok(())
}

/// Stores the digest of the registry after a write of task rows alone, when it changed. A whole
/// declaration stores it with its settings. The caller holds the registry order lock, and the
/// digest is its last write of the registry. One statement, which is not prepared: one round
/// trip.
///
/// Errors: [`RegistrationError::Statement`].
pub(super) async fn store_registry_digest(tx: &Transaction<'_>) -> Result<(), RegistrationError> {
    tx.execute_typed(
        "UPDATE perennial.perennial_cluster_settings s \
         SET registry_digest = now_is.digest \
         FROM (SELECT perennial.perennial_registry_digest() AS digest) now_is \
         WHERE s.registry_digest <> now_is.digest",
        &[],
    )
    .await?;
    Ok(())
}

/// The ids of the wait targets of a declaration, by name: the tasks and the
/// workflows that the declaration registers, and those that only an earlier one
/// registered.
pub struct WaitTargetIds {
    earlier_tasks: HashMap<String, i32>,
    earlier_workflows: HashMap<String, i32>,
}

impl WaitTargetIds {
    /// Reads the targets of `versions` that `ids` does not hold. No statement
    /// when it holds them all, else one for each kind of target.
    ///
    /// Errors: [`RegistrationError::Statement`];
    /// [`RegistrationError::StoredCodeUnexpected`] for a stored kind or form
    /// that is none.
    pub async fn read(
        tx: &Transaction<'_>,
        versions: &[WorkflowVersionDeclaration],
        ids: &RegisteredIds,
    ) -> Result<Self, RegistrationError> {
        let mut tasks = BTreeSet::new();
        let mut workflows = BTreeSet::new();
        for edge in versions
            .iter()
            .flat_map(WorkflowVersionDeclaration::wait_edges)
        {
            match edge.target {
                WaitTarget::Task(name) if !ids.task_names.contains_key(&name) => {
                    tasks.insert(name);
                }
                WaitTarget::Workflow(name) if !ids.workflows.contains_key(&name) => {
                    workflows.insert(name);
                }
                WaitTarget::Task(_) | WaitTarget::Workflow(_) => {}
            }
        }
        Ok(Self {
            earlier_tasks: earlier_tasks(tx, tasks.into_iter().collect()).await?,
            earlier_workflows: earlier_workflows(tx, workflows.into_iter().collect()).await?,
        })
    }

    /// The id of `target`. Pure.
    ///
    /// Errors: [`RegistrationError::InvalidDeclaration`] for a target that no
    /// declaration registered.
    pub(super) fn id_of(
        &self,
        target: &WaitTarget,
        ids: &RegisteredIds,
    ) -> Result<i32, RegistrationError> {
        let (what, name, registered, earlier) = match target {
            WaitTarget::Task(name) => ("task", name, &ids.task_names, &self.earlier_tasks),
            WaitTarget::Workflow(name) => {
                ("workflow", name, &ids.workflows, &self.earlier_workflows)
            }
        };
        registered
            .get(name)
            .or_else(|| earlier.get(name))
            .copied()
            .ok_or_else(|| {
                RegistrationError::InvalidDeclaration(format!(
                    "referenced {what} `{name}` is not registered"
                ))
            })
    }
}

async fn earlier_tasks(
    tx: &Transaction<'_>,
    names: Vec<String>,
) -> Result<HashMap<String, i32>, RegistrationError> {
    if names.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = tx
        .query(
            "SELECT name, task_name_id, kind FROM perennial.perennial_task_names \
             WHERE name = ANY($1::text[])",
            &[&names],
        )
        .await?;
    rows.iter()
        .map(|row| {
            let _kind = TaskKind::from_i16(row.try_get("kind")?)?;
            Ok((row.try_get("name")?, row.try_get("task_name_id")?))
        })
        .collect()
}

async fn earlier_workflows(
    tx: &Transaction<'_>,
    names: Vec<String>,
) -> Result<HashMap<String, i32>, RegistrationError> {
    if names.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = tx
        .query(
            "SELECT name, workflow_id, form FROM perennial.perennial_workflows \
             WHERE name = ANY($1::text[])",
            &[&names],
        )
        .await?;
    rows.iter()
        .map(|row| {
            let _form = WorkflowForm::from_i16(row.try_get("form")?)?;
            Ok((row.try_get("name")?, row.try_get("workflow_id")?))
        })
        .collect()
}

/// The wait edges of the new versions of a declaration, one column for each
/// value of a row.
#[derive(Default)]
pub(super) struct NewWaitEdges {
    versions: Vec<i32>,
    targets: Vec<i32>,
    edge_kinds: Vec<i16>,
    target_kinds: Vec<i16>,
}

impl NewWaitEdges {
    /// Adds the edges `edges` of the new version `workflow_version_id`. Pure.
    ///
    /// Errors: as [`WaitTargetIds::id_of`].
    pub fn add(
        &mut self,
        workflow_version_id: i32,
        edges: &[WaitEdgeSpec],
        targets: &WaitTargetIds,
        ids: &RegisteredIds,
    ) -> Result<(), RegistrationError> {
        for edge in edges {
            self.versions.push(workflow_version_id);
            self.targets.push(targets.id_of(&edge.target, ids)?);
            self.edge_kinds.push(edge.edge_kind.as_i16());
            self.target_kinds.push(edge.target.target_kind());
        }
        Ok(())
    }

    /// Writes the edges. A step edge to a workflow stores the newest version of
    /// that workflow as its lowest target version. The rows of all versions of
    /// the declaration are written. No statement when there is no edge.
    ///
    /// Errors: [`RegistrationError::Statement`].
    pub async fn write(self, tx: &Transaction<'_>) -> Result<(), RegistrationError> {
        if self.versions.is_empty() {
            return Ok(());
        }
        tx.execute(
            "INSERT INTO perennial.perennial_workflow_version_waits ( \
                 workflow_version_id, target_id, edge_kind, target_kind, \
                 lowest_target_version \
             ) SELECT workflow_version_id, target_id, edge_kind, target_kind, \
                      CASE WHEN edge_kind = 1 AND target_kind = 2 THEN \
                          (SELECT COALESCE(MAX(v.version), 1::smallint) \
                           FROM perennial.perennial_workflow_versions v \
                           WHERE v.workflow_id = target_id) \
                      END \
               FROM unnest($1::integer[], $2::integer[], $3::smallint[], $4::smallint[]) \
                   AS new (workflow_version_id, target_id, edge_kind, target_kind)",
            &[
                &self.versions,
                &self.targets,
                &self.edge_kinds,
                &self.target_kinds,
            ],
        )
        .await?;
        Ok(())
    }
}

/// The stored wait edges of the versions `version_ids`, by version. A version with
/// no edge is absent. No statement for no version, else one.
///
/// Errors: [`RegistrationError::StoredCodeUnexpected`] for a stored kind outside
/// its closed set; [`RegistrationError::Statement`].
pub(super) async fn read_wait_edges(
    tx: &Transaction<'_>,
    version_ids: &[i32],
) -> Result<HashMap<i32, BTreeSet<WaitEdgeSpec>>, RegistrationError> {
    let mut edges: HashMap<i32, BTreeSet<WaitEdgeSpec>> = HashMap::new();
    if version_ids.is_empty() {
        return Ok(edges);
    }
    let rows = tx
        .query(READ_VERSION_WAIT_EDGES_SQL, &[&version_ids])
        .await?;
    for row in &rows {
        let edge = stored_wait_edge(
            row.try_get("edge_kind")?,
            row.try_get("target_kind")?,
            row.try_get("target")?,
        )?;
        edges
            .entry(row.try_get("workflow_version_id")?)
            .or_default()
            .insert(edge);
    }
    Ok(edges)
}

/// A wake-up route of a workflow version, with the priority that its entries take.
#[derive(Debug, Clone, Copy)]
pub(super) struct WakeUpRoute {
    pub queue_id: i16,
    pub workflow_version_id: i32,
    pub mode: ExecutionMode,
    pub priority: i16,
}

impl WakeUpRoute {
    fn key(self) -> (i16, i32, ExecutionMode) {
        (self.queue_id, self.workflow_version_id, self.mode)
    }
}

/// Makes sure that each route of `wanted` exists with its priority, and keeps
/// their ids in `ids`. The rows are written in the order of `wanted`. At most four
/// statements.
///
/// Errors: as [`new_ids`]; [`RegistrationError::StoredCodeUnexpected`] for a
/// stored mode that is no mode.
pub(super) async fn ensure_wake_up_routes(
    tx: &Transaction<'_>,
    wanted: &[WakeUpRoute],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    if wanted.is_empty() {
        return Ok(());
    }
    let versions: Vec<i32> = wanted
        .iter()
        .map(|route| route.workflow_version_id)
        .collect();
    let rows = tx
        .query(
            "SELECT queue_id, workflow_version_id, execution_mode, route_id \
             FROM perennial.perennial_claim_routes \
             WHERE kind = 2 AND workflow_version_id = ANY($1::integer[])",
            &[&versions],
        )
        .await?;
    let mut known: HashMap<(i16, i32, ExecutionMode), i32> = HashMap::new();
    for row in &rows {
        let mode = super::stored_execution_mode(row.try_get("execution_mode")?)?;
        let key = (
            row.try_get("queue_id")?,
            row.try_get("workflow_version_id")?,
            mode,
        );
        known.insert(key, row.try_get("route_id")?);
    }
    let mut seen = HashSet::new();
    let missing: Vec<WakeUpRoute> = wanted
        .iter()
        .copied()
        .filter(|route| !known.contains_key(&route.key()) && seen.insert(route.key()))
        .collect();
    if !missing.is_empty() {
        let made = new_ids(tx, "perennial_claim_routes", "route_id", missing.len()).await?;
        insert_wake_up_routes(tx, &missing, &made).await?;
        known.extend(missing.iter().map(|route| route.key()).zip(made));
    }
    let route_ids: Vec<i32> = wanted.iter().map(|route| known[&route.key()]).collect();
    let priorities: Vec<i16> = wanted.iter().map(|route| route.priority).collect();
    tx.execute(
        "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT route_id, priority FROM unnest($1::integer[], $2::smallint[]) \
             AS wanted (route_id, priority) \
         ON CONFLICT (route_id, priority) DO NOTHING",
        &[&route_ids, &priorities],
    )
    .await?;
    ids.wake_up_routes
        .extend(wanted.iter().map(|route| route.key()).zip(route_ids));
    Ok(())
}

async fn insert_wake_up_routes(
    tx: &Transaction<'_>,
    routes: &[WakeUpRoute],
    route_ids: &[i32],
) -> Result<(), RegistrationError> {
    let versions: Vec<i32> = routes
        .iter()
        .map(|route| route.workflow_version_id)
        .collect();
    let queues: Vec<i16> = routes.iter().map(|route| route.queue_id).collect();
    let modes: Vec<i16> = routes.iter().map(|route| route.mode.to_db_code()).collect();
    tx.execute(
        "INSERT INTO perennial.perennial_claim_routes \
             (route_id, workflow_version_id, queue_id, kind, execution_mode) \
         SELECT route_id, workflow_version_id, queue_id, 2, execution_mode \
         FROM unnest($1::integer[], $2::integer[], $3::smallint[], $4::smallint[]) \
             AS new (route_id, workflow_version_id, queue_id, execution_mode)",
        &[&route_ids, &versions, &queues, &modes],
    )
    .await?;
    Ok(())
}
