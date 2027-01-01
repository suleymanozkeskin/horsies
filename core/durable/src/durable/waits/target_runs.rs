//! The runs of a wait on many other runs, read in bulk at its call: one
//! statement for each leaf table finds the retention class of a run that is
//! named by its id only, and the definition of each run: its name, its form and
//! its registered id.
//!
//! The reads take the place of the reads of each member
//! ([`super::observe_members`] and [`super::store::resolve_stored_members`]), so
//! the count of round trips does not grow with the count of members. They change
//! no row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap, HashSet};

use uuid::Uuid;

use crate::durable::observed_definitions::{observed_ids_in, ObservedIds};
use crate::durable::recorded_calls::{LocatedWorkflowTarget, TaskRunTarget, WorkflowRunTarget};
use crate::durable::waits::{
    ChangeOfMemberRequest, StoredMember, WaitMemberRequest, WaitPlan, WatchedFactRequest,
};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::core::declarations::{RetentionFamily, WorkflowForm};
use perennial_core_store::broker::claims::load_retention_classes_in;
use perennial_core_store::broker::core_rows::{column, query_in, query_unnamed_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::history_reads::{
    load_candidate_classes_in, retention_family_of_task_run_id,
};
use perennial_core_store::broker::range_absence::{absence_in, range_absence_columns, RangeSeen};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::names::FIRST_TABLE_OF_A_DROP;
use perennial_core_store::history::partitions::range_of_id::range_of_id;
use perennial_core_store::history::reads::TaskAbsenceReason;
use perennial_core_store::workflow_engine::change_waiters::leaves::{
    groups_by_leaf, hold_leaves_in, LeafGroup,
};
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;

/// The two families of retention classes.
const FAMILIES: [RetentionFamily; 2] = [RetentionFamily::Task, RetentionFamily::Workflow];

/// What the call of a wait knows of its other runs before it resolves its
/// members one by one.
pub(super) enum OtherRuns {
    /// Nothing: each member reads its own run.
    NotRead,
    /// Every other run of the wait, from one bulk read.
    Read(Box<OtherRunRows>),
}

/// The other runs of a wait as the bulk read found them.
pub(super) struct OtherRunRows {
    workflow_runs: NamedRuns<WorkflowOfRun>,
    task_runs: NamedRuns<TaskOfRun>,
    observed: ObservedIds,
}

/// The runs of one table that a wait names, each with its definition.
struct NamedRuns<Definition> {
    /// The runs that have a row, by id.
    found: HashMap<Uuid, FoundRun<Definition>>,
    /// The runs that have no row, with the reason.
    absent: HashMap<Uuid, TaskAbsenceReason>,
}

/// One run row: its class and its definition.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FoundRun<Definition> {
    retention_class_id: i16,
    definition: Definition,
}

/// The workflow of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkflowOfRun {
    workflow_id: i32,
    name: String,
    form: WorkflowForm,
}

/// The task of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskOfRun {
    task_name_id: i32,
    name: String,
}

/// A definition that the bulk read takes from a run row.
trait DefinitionOfRow: Sized {
    const TABLE: RunTable;

    /// Errors: a column that does not decode, or a workflow form that the
    /// table does not have.
    fn of_row(row: &Row) -> Result<Self, RowDecodeError>;
}

impl DefinitionOfRow for WorkflowOfRun {
    const TABLE: RunTable = RunTable::WorkflowRuns;

    fn of_row(row: &Row) -> Result<Self, RowDecodeError> {
        let form: i16 = leaf_column(row, "form")?;
        Ok(Self {
            workflow_id: leaf_column(row, "definition_id")?,
            name: leaf_column(row, "definition_name")?,
            form: WorkflowForm::from_i16(form).map_err(|_unknown| RowDecodeError::Shape {
                statement: READ_RUNS_OF_LEAF,
                reason: format!("a workflow run has the form {form}"),
            })?,
        })
    }
}

impl DefinitionOfRow for TaskOfRun {
    const TABLE: RunTable = RunTable::TaskRuns;

    fn of_row(row: &Row) -> Result<Self, RowDecodeError> {
        Ok(Self {
            task_name_id: leaf_column(row, "definition_id")?,
            name: leaf_column(row, "definition_name")?,
        })
    }
}

/// What the bulk read found for one run.
pub enum RunLook<Run> {
    Found(Run),
    /// The run has no row.
    Absent(TaskAbsenceReason),
}

/// Whether the definition of a run is in the version's `observed_definitions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservedCheck {
    Listed,
    /// The definition is not in the list that the bulk read has, or nothing was
    /// read: the member needs a check of its own.
    Needed,
}

/// A workflow run that a member watches, with its definition.
pub struct WatchedWorkflowRun {
    pub at: WorkflowRunLocation,
    pub name: String,
    pub form: WorkflowForm,
    pub observed: ObservedCheck,
}

/// A task run that a member watches, with its definition.
pub struct WatchedTaskRun {
    pub at: TaskRunLocation,
    pub name: String,
    pub observed: ObservedCheck,
}

/// The check that a run of the definition `id` needs, from the list `listed`.
/// Pure.
fn observed_check(listed: &BTreeSet<i32>, id: i32) -> ObservedCheck {
    match listed.contains(&id) {
        true => ObservedCheck::Listed,
        false => ObservedCheck::Needed,
    }
}

/// The references of a wait to the runs of one table.
#[derive(Default)]
struct RunRefs {
    /// With the retention class of the run.
    known: Vec<(Uuid, i16)>,
    /// By the id of the run only.
    by_id: Vec<Uuid>,
}

impl OtherRuns {
    /// The place of the workflow run `id` that a member names by its id only;
    /// none when nothing was read for it. Pure.
    pub fn workflow_target(&self, id: Uuid) -> Option<LocatedWorkflowTarget> {
        let runs = match self {
            Self::NotRead => return None,
            Self::Read(rows) => &rows.workflow_runs,
        };
        match (runs.found.get(&id), runs.absent.get(&id)) {
            (Some(run), _) => Some(LocatedWorkflowTarget::Located(WorkflowRunLocation {
                workflow_run_id: id,
                retention_class_id: run.retention_class_id,
            })),
            (None, Some(reason)) => Some(LocatedWorkflowTarget::NotFoundAnywhere((*reason).into())),
            (None, None) => None,
        }
    }

    /// The watched workflow run `id` with its definition; none when nothing was
    /// read for it. Pure.
    pub fn workflow_run(&self, id: Uuid) -> Option<RunLook<WatchedWorkflowRun>> {
        let rows = match self {
            Self::NotRead => return None,
            Self::Read(rows) => rows,
        };
        let runs = &rows.workflow_runs;
        match (runs.found.get(&id), runs.absent.get(&id)) {
            (Some(run), _) => Some(RunLook::Found(WatchedWorkflowRun {
                at: WorkflowRunLocation {
                    workflow_run_id: id,
                    retention_class_id: run.retention_class_id,
                },
                name: run.definition.name.clone(),
                form: run.definition.form,
                observed: observed_check(&rows.observed.workflow_ids, run.definition.workflow_id),
            })),
            (None, Some(reason)) => Some(RunLook::Absent(*reason)),
            (None, None) => None,
        }
    }

    /// As [`Self::workflow_run`], for a task run. Pure.
    pub fn task_run(&self, id: Uuid) -> Option<RunLook<WatchedTaskRun>> {
        let rows = match self {
            Self::NotRead => return None,
            Self::Read(rows) => rows,
        };
        let runs = &rows.task_runs;
        match (runs.found.get(&id), runs.absent.get(&id)) {
            (Some(run), _) => Some(RunLook::Found(WatchedTaskRun {
                at: TaskRunLocation {
                    task_run_id: id,
                    retention_class_id: run.retention_class_id,
                },
                name: run.definition.name.clone(),
                observed: observed_check(&rows.observed.task_name_ids, run.definition.task_name_id),
            })),
            (None, Some(reason)) => Some(RunLook::Absent(*reason)),
            (None, None) => None,
        }
    }

    /// Whether `member` waits for no reply, or the receiver of its signal needs
    /// no check of its own against the version's `observed_definitions`: the
    /// bulk read found its definition in the list, or it found no row of the
    /// run (such a member records its refusal). Pure.
    pub(super) fn settles_receiver_of(&self, member: &StoredMember) -> bool {
        let sent = match member {
            StoredMember::Reply(sent) => sent,
            StoredMember::Observe { .. }
            | StoredMember::AbsentChange { .. }
            | StoredMember::Step { .. }
            | StoredMember::Signal { .. } => return true,
        };
        match self.workflow_run(sent.receiver.workflow_run_id) {
            Some(RunLook::Found(run)) => run.observed == ObservedCheck::Listed,
            Some(RunLook::Absent(_)) => true,
            None => false,
        }
    }
}

/// Reads every other run that `plan` names, and the `observed_definitions` of
/// the version `workflow_version_id`.
///
/// Errors: a failed statement; a run named with its class whose id names no
/// time.
pub(super) async fn read_other_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    plan: &WaitPlan,
    deadline: WorkDeadline,
) -> Result<OtherRuns, BrokerError> {
    let (workflow_refs, task_refs) = refs_of(plan);
    let workflow_runs = read_named_runs_in(tx, log, &workflow_refs, deadline).await?;
    let task_runs = read_named_runs_in(tx, log, &task_refs, deadline).await?;
    let observed = observed_ids_in(tx, log, workflow_version_id, deadline).await?;
    Ok(OtherRuns::Read(Box::new(OtherRunRows {
        workflow_runs,
        task_runs,
        observed,
    })))
}

/// The workflow runs and the task runs that the members of `plan` name. Pure.
fn refs_of(plan: &WaitPlan) -> (RunRefs, RunRefs) {
    let mut workflow_refs = RunRefs::default();
    let mut task_refs = RunRefs::default();
    for member in &plan.members {
        let workflow_run = match member {
            WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
                watched: WatchedFactRequest::WorkflowRun { run, .. },
                ..
            }) => *run,
            WaitMemberRequest::Change(ChangeOfMemberRequest::Reply { receiver, .. }) => *receiver,
            WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
                watched: WatchedFactRequest::TaskRun { run, .. },
                ..
            }) => {
                match run {
                    TaskRunTarget::Known(at) => {
                        task_refs
                            .known
                            .push((at.task_run_id, at.retention_class_id));
                    }
                    TaskRunTarget::NotKnown(id) => task_refs.by_id.push(*id),
                }
                continue;
            }
            WaitMemberRequest::Step(_) | WaitMemberRequest::Signal(_) => continue,
        };
        match workflow_run {
            WorkflowRunTarget::Known(at) => workflow_refs
                .known
                .push((at.workflow_run_id, at.retention_class_id)),
            WorkflowRunTarget::NotKnown(id) => workflow_refs.by_id.push(id),
        }
    }
    (workflow_refs, task_refs)
}

/// A table of run rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunTable {
    WorkflowRuns,
    TaskRuns,
}

impl RunTable {
    const fn name(self) -> &'static str {
        match self {
            Self::WorkflowRuns => "perennial_workflow_runs",
            Self::TaskRuns => "perennial_task_runs",
        }
    }

    /// The family of the classes that can hold the run `id`; none for an id
    /// that no run has. The id of a step task run or a hook task run names the
    /// family of its workflow run. Pure.
    fn family_of(self, id: Uuid) -> Option<RetentionFamily> {
        let family = retention_family_of_task_run_id(id)?;
        Some(match self {
            Self::WorkflowRuns => RetentionFamily::Workflow,
            Self::TaskRuns => family,
        })
    }

    /// The runs `$1` of the class `$2` in the leaf `leaf`, each with the id and
    /// the name of its workflow or its task, and the form of a workflow.
    fn rows_sql(self, leaf: &str) -> String {
        match self {
            Self::WorkflowRuns => format!(
                "SELECT w.id, w.form, v.workflow_id AS definition_id, wf.name AS definition_name \
                 FROM perennial.{leaf} w \
                 JOIN perennial.perennial_workflow_versions v \
                   ON v.workflow_version_id = w.workflow_version_id \
                 JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
                 WHERE w.id = ANY($1::uuid[]) AND w.retention_class_id = $2"
            ),
            Self::TaskRuns => format!(
                "SELECT r.id, r.task_name_id AS definition_id, tn.name AS definition_name \
                 FROM perennial.{leaf} r \
                 JOIN perennial.perennial_task_names tn ON tn.task_name_id = r.task_name_id \
                 WHERE r.id = ANY($1::uuid[]) AND r.retention_class_id = $2"
            ),
        }
    }
}

/// Reads the runs of `refs` in the table of `Definition`. A run named by its id
/// only is looked up in every class of its family.
async fn read_named_runs_in<Definition: DefinitionOfRow>(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    refs: &RunRefs,
    deadline: WorkDeadline,
) -> Result<NamedRuns<Definition>, BrokerError> {
    let table = Definition::TABLE;
    let class_ids: BTreeSet<i16> = refs.known.iter().map(|(_, class_id)| *class_id).collect();
    let class_ids: Vec<i16> = class_ids.into_iter().collect();
    let mut classes = load_retention_classes_in(tx, log, &class_ids, deadline).await?;
    let mut candidates = refs.known.clone();
    for family in FAMILIES {
        let ids = ids_of_family(table, family, &refs.by_id);
        if ids.is_empty() {
            continue;
        }
        for (class_id, meta) in load_candidate_classes_in(tx, log, family, None, deadline).await? {
            let _same_class = classes.insert(class_id, meta);
            candidates.extend(ids.iter().map(|id| (*id, class_id)));
        }
    }
    let groups = groups_by_leaf(table.name(), candidates, &classes)?;
    let leaves = leaves_to_hold(table, &groups, &classes)?;
    let present = hold_leaves_in(tx, log, &leaves, deadline).await?;
    let mut found: HashMap<Uuid, FoundRun<Definition>> = HashMap::new();
    let mut without_leaf: HashSet<(Uuid, i16)> = HashSet::new();
    for group in &groups {
        if present.contains(&group.leaf) {
            found.extend(read_leaf_in(tx, log, group, deadline).await?);
        } else {
            let class_id = group.retention_class_id;
            without_leaf.extend(group.ids.iter().map(|id| (*id, class_id)));
        }
    }
    let mut looked_in: HashMap<Uuid, ClassesOfLook> = HashMap::new();
    for (id, class_id) in &refs.known {
        let _other_ref = looked_in.insert(*id, ClassesOfLook::One(*class_id));
    }
    for id in &refs.by_id {
        let _other_ref = looked_in.insert(*id, ClassesOfLook::EachOfTheFamily);
    }
    looked_in.retain(|id, _classes| !found.contains_key(id));
    let absent = absence_reasons_in(tx, log, table, &looked_in, &without_leaf, deadline).await?;
    Ok(NamedRuns { found, absent })
}

/// The leaves that a read of `groups`, groups of `table`, holds, in the order of the hold:
/// for each group the leaf that the drop of its id range takes first, then its own leaf
/// when that is another one. Pure.
///
/// Errors: an id that names no time, so no leaf.
fn leaves_to_hold(
    table: RunTable,
    groups: &[LeafGroup],
    classes: &HashMap<i16, RetentionClassMeta>,
) -> Result<Vec<String>, BrokerError> {
    let own = groups.iter().map(|group| group.leaf.clone());
    match table {
        RunTable::TaskRuns => Ok(own.collect()),
        RunTable::WorkflowRuns => {
            let runs = groups.iter().filter_map(|group| {
                let id = group.ids.first()?;
                Some((*id, group.retention_class_id))
            });
            let first = groups_by_leaf(FIRST_TABLE_OF_A_DROP, runs, classes)?;
            Ok(first
                .into_iter()
                .map(|group| group.leaf)
                .chain(own)
                .collect())
        }
    }
}

/// The ids of `ids` whose run is in a class of `family`. Pure.
fn ids_of_family(table: RunTable, family: RetentionFamily, ids: &[Uuid]) -> Vec<Uuid> {
    ids.iter()
        .copied()
        .filter(|id| table.family_of(*id) == Some(family))
        .collect()
}

const READ_RUNS_OF_LEAF: &str = "durable_waits_read_runs_of_leaf";

/// The runs of `group` that have a row in its leaf.
async fn read_leaf_in<Definition: DefinitionOfRow>(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    group: &LeafGroup,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, FoundRun<Definition>>, BrokerError> {
    let sql = Definition::TABLE.rows_sql(&group.leaf);
    let rows = query_unnamed_in(
        tx,
        log,
        READ_RUNS_OF_LEAF,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&group.ids, &group.retention_class_id],
        deadline,
    )
    .await?;
    let mut found = HashMap::with_capacity(rows.len());
    for row in &rows {
        let run = FoundRun {
            retention_class_id: group.retention_class_id,
            definition: Definition::of_row(row)?,
        };
        let _one_row_for_each_id = found.insert(leaf_column(row, "id")?, run);
    }
    Ok(found)
}

fn leaf_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: READ_RUNS_OF_LEAF,
        column: name,
        cause,
    })
}

/// The id ranges of the period classes of the family `$1` that cover the ids
/// `$2`: the bulk form of the probe that classifies one absent run.
static COVERING_RANGES_OF_IDS: TypedStatement = TypedStatement::new(
    "durable_waits_covering_ranges_of_ids",
    concat!(
        "SELECT t.id, ",
        range_absence_columns!(),
        " \
     FROM pg_catalog.unnest($2::uuid[]) AS t(id) \
     CROSS JOIN perennial.perennial_retention_classes rc JOIN ",
        range_of_id!("rc.retention_class_id", "t.id"),
        " \
     WHERE rc.family = $1 AND rc.kind = 1"
    ),
    &[ParameterType::Int2, ParameterType::UuidArray],
);

/// The classes that the bulk read looked in for a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClassesOfLook {
    /// The class that its ref names.
    One(i16),
    EachOfTheFamily,
}

impl ClassesOfLook {
    const fn has(self, retention_class_id: i16) -> bool {
        match self {
            Self::One(class_id) => class_id == retention_class_id,
            Self::EachOfTheFamily => true,
        }
    }
}

/// Why each of the runs `looked_in` has no row in the classes of its look, from
/// the id ranges of those classes that cover it. `without_leaf` holds the runs whose leaf in a class does not
/// exist, with that class.
async fn absence_reasons_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    table: RunTable,
    looked_in: &HashMap<Uuid, ClassesOfLook>,
    without_leaf: &HashSet<(Uuid, i16)>,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, TaskAbsenceReason>, BrokerError> {
    let ids: Vec<Uuid> = looked_in.keys().copied().collect();
    let mut ranges: HashMap<Uuid, Vec<RangeSeen>> = HashMap::new();
    for family in FAMILIES {
        let of_family = ids_of_family(table, family, &ids);
        if of_family.is_empty() {
            continue;
        }
        let family_code = family.as_i16();
        let probe = COVERING_RANGES_OF_IDS
            .bind()
            .value(&family_code)
            .value(&of_family)
            .finish();
        for row in &query_in(tx, log, &probe, deadline).await? {
            let id: Uuid = column(row, &COVERING_RANGES_OF_IDS, "id")?;
            let retention_class_id: i16 =
                column(row, &COVERING_RANGES_OF_IDS, "retention_class_id")?;
            if !looked_in
                .get(&id)
                .is_some_and(|classes| classes.has(retention_class_id))
            {
                continue;
            }
            ranges.entry(id).or_default().push(RangeSeen::of_row(
                row,
                &COVERING_RANGES_OF_IDS,
                id,
                |class_id| without_leaf.contains(&(id, class_id)),
            )?);
        }
    }
    let mut reasons = HashMap::with_capacity(ids.len());
    for id in ids {
        let seen = ranges.get(&id).map(Vec::as_slice).unwrap_or_default();
        let reason = absence_in(tx, log, seen, deadline).await?;
        let _earlier: Option<TaskAbsenceReason> = reasons.insert(id, reason);
    }
    Ok(reasons)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durable::waits::many_runs_tests::{harness, WAITER};
    use perennial_core_db::db::{IsolationLevel, PooledConnection};
    use perennial_core_db::db_test_support::errors::test_deadline;
    use perennial_core_db::db_test_support::lock_waits::wait_for_a_lock_wait_on;
    use perennial_core_store::broker::core_rows::checkout_batch;

    static TEST_CHECKOUT: TypedStatement =
        TypedStatement::new("target_runs_tests_checkout", "SELECT 1", &[]);

    /// Reads the workflow run `run` and then a task run of its tree, as a wait does that
    /// names both.
    async fn read_both(conn: &mut PooledConnection, run: (Uuid, i16)) -> Result<(), BrokerError> {
        let refs = RunRefs {
            known: vec![run],
            by_id: Vec::new(),
        };
        let deadline = test_deadline();
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        let off = StatementLog::Off;
        let runs = read_named_runs_in::<WorkflowOfRun>(&mut tx, off, &refs, deadline).await?;
        assert!(runs.found.contains_key(&run.0), "the workflow run is there");
        let _tasks = read_named_runs_in::<TaskOfRun>(&mut tx, off, &refs, deadline).await?;
        tx.commit(deadline).await.map_err(BrokerError::from)
    }

    /// A drop that holds the first leaf of the range asks for the run leaf while the read
    /// runs: the read waits for the first leaf and holds no later one.
    #[tokio::test]
    async fn a_read_of_a_workflow_run_and_a_task_run_of_one_range_does_not_deadlock_with_a_drop() {
        let h = harness().await;
        let run = h.start_graph(WAITER, 1, b"{}").await;
        let class = h.workflow_class_id;
        let later: String =
            h.db.client()
                .query_one(
                    "SELECT c.relname::text FROM perennial.perennial_workflow_runs r \
                 JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
                    &[&run],
                )
                .await
                .expect("the leaf of the run")
                .get(0);
        let first = later.replace("perennial_workflow_runs", "perennial_task_runs");
        let dropper = h.db.connect().await;
        let watcher = h.db.connect().await;
        let take = |leaf: &str| format!("LOCK TABLE perennial.{leaf} IN ACCESS EXCLUSIVE MODE");
        dropper
            .batch_execute(&format!("BEGIN; {}", take(&first)))
            .await
            .expect("the drop takes its first leaf");
        let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, test_deadline())
            .await
            .expect("a connection");

        let (read, dropped) = tokio::join!(read_both(&mut conn, (run, class)), async {
            wait_for_a_lock_wait_on(&watcher, &first).await;
            dropper
                .batch_execute(&format!("{}; COMMIT", take(&later)))
                .await
        });

        dropped.expect("the drop takes its later leaf");
        read.expect("the read goes on after the drop");
        h.teardown().await;
    }
}
