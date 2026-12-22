//! The runs of a wait on many other runs, read in bulk at its call: one
//! statement for each leaf table finds the retention class of a run that is
//! named by its id only, and the definition of each run.
//!
//! The reads take the place of the reads of each member
//! ([`super::store::resolve_stored_members`] and the check of the version's
//! `observed_definitions`), so the count of round trips does not grow with the
//! count of members. They change no row.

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

use crate::broker::claims::load_retention_classes_in;
use crate::broker::core_rows::{column, query_in, query_unnamed_in, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::{load_candidate_classes_in, retention_family_of_task_run_id};
use crate::broker::registries::RetentionFamily;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::history::reads::{
    classify_covering_ranges, RangeAbsenceObservation, TaskAbsenceReason,
};
use crate::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::change_waiters::leaves::{
    groups_by_leaf, present_leaves_in, LeafGroup,
};
use crate::workflow_engine::change_waiters::{TaskRunLocation, WatchedFact};
use crate::workflow_engine::durable::observed_definitions::{observed_ids_in, ObservedIds};
use crate::workflow_engine::durable::recorded_calls::{
    LocatedTaskTarget, LocatedWorkflowTarget, TaskRunTarget, WorkflowRunTarget,
};
use crate::workflow_engine::durable::waits::{
    ChangeOfMemberRequest, StoredMember, WaitMemberRequest, WaitPlan, WatchedFactRequest,
};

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
    workflow_runs: NamedRuns,
    task_runs: NamedRuns,
    observed: ObservedIds,
}

/// The runs of one table that a wait names.
#[derive(Default)]
struct NamedRuns {
    /// The runs that have a row, by id.
    found: HashMap<Uuid, FoundRun>,
    /// The runs named by their id only that have a row in no class, with the
    /// reason.
    absent: HashMap<Uuid, TaskAbsenceReason>,
}

/// One run row: its class, and its workflow or its task name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FoundRun {
    retention_class_id: i16,
    definition_id: i32,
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
    pub(super) fn workflow_target(&self, id: Uuid) -> Option<LocatedWorkflowTarget> {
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

    /// As [`Self::workflow_target`], for a task run. Pure.
    pub(super) fn task_target(&self, id: Uuid) -> Option<LocatedTaskTarget> {
        let runs = match self {
            Self::NotRead => return None,
            Self::Read(rows) => &rows.task_runs,
        };
        match (runs.found.get(&id), runs.absent.get(&id)) {
            (Some(run), _) => Some(LocatedTaskTarget::Located(TaskRunLocation {
                task_run_id: id,
                retention_class_id: run.retention_class_id,
            })),
            (None, Some(reason)) => Some(LocatedTaskTarget::NotFoundAnywhere(*reason)),
            (None, None) => None,
        }
    }

    /// Whether `member` needs no check of its own against the version's
    /// `observed_definitions`: the bulk read found its definition in the list,
    /// or it found no row of its run (such a member records its refusal). Pure.
    pub(super) fn settles_definition_of(&self, member: &StoredMember) -> bool {
        let rows = match self {
            Self::NotRead => return false,
            Self::Read(rows) => rows,
        };
        let workflow_run = |id: Uuid| (&rows.workflow_runs, id, &rows.observed.workflow_ids);
        let (runs, id, listed) = match member {
            StoredMember::Observe {
                watched: WatchedFact::WorkflowRun { run, .. },
                ..
            } => workflow_run(run.workflow_run_id),
            StoredMember::Observe {
                watched: WatchedFact::TaskRun { run, .. },
                ..
            } => (
                &rows.task_runs,
                run.task_run_id,
                &rows.observed.task_name_ids,
            ),
            StoredMember::Reply(sent) => workflow_run(sent.receiver.workflow_run_id),
            StoredMember::AbsentChange { .. }
            | StoredMember::Step { .. }
            | StoredMember::Signal { .. } => return true,
        };
        runs.found
            .get(&id)
            .is_none_or(|run| listed.contains(&run.definition_id))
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
    let workflow_runs =
        read_named_runs_in(tx, log, RunTable::WorkflowRuns, &workflow_refs, deadline).await?;
    let task_runs = read_named_runs_in(tx, log, RunTable::TaskRuns, &task_refs, deadline).await?;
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
            Self::WorkflowRuns => "horsies_workflow_runs",
            Self::TaskRuns => "horsies_task_runs",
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

    /// The runs `$1` of the class `$2` in the leaf `leaf`, each with the id of
    /// its workflow or of its task name.
    fn rows_sql(self, leaf: &str) -> String {
        match self {
            Self::WorkflowRuns => format!(
                "SELECT w.id, v.workflow_id AS definition_id \
                 FROM horsies.{leaf} w \
                 JOIN horsies.horsies_workflow_versions v \
                   ON v.workflow_version_id = w.workflow_version_id \
                 WHERE w.id = ANY($1::uuid[]) AND w.retention_class_id = $2"
            ),
            Self::TaskRuns => format!(
                "SELECT r.id, r.task_name_id AS definition_id \
                 FROM horsies.{leaf} r \
                 WHERE r.id = ANY($1::uuid[]) AND r.retention_class_id = $2"
            ),
        }
    }
}

/// Reads the runs of `refs` in `table`. A run named by its id only is looked up
/// in every class of its family.
async fn read_named_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    table: RunTable,
    refs: &RunRefs,
    deadline: WorkDeadline,
) -> Result<NamedRuns, BrokerError> {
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
    let leaves: Vec<String> = groups.iter().map(|group| group.leaf.clone()).collect();
    let present = present_leaves_in(tx, log, &leaves, deadline).await?;
    let mut found: HashMap<Uuid, FoundRun> = HashMap::new();
    let mut without_leaf: HashSet<(Uuid, i16)> = HashSet::new();
    for group in &groups {
        if present.contains(&group.leaf) {
            found.extend(read_leaf_in(tx, log, table, group, deadline).await?);
        } else {
            let class_id = group.retention_class_id;
            without_leaf.extend(group.ids.iter().map(|id| (*id, class_id)));
        }
    }
    let nowhere: Vec<Uuid> = refs
        .by_id
        .iter()
        .copied()
        .filter(|id| !found.contains_key(id))
        .collect();
    let absent = absence_reasons_in(tx, log, table, &nowhere, &without_leaf, deadline).await?;
    Ok(NamedRuns { found, absent })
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
async fn read_leaf_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    table: RunTable,
    group: &LeafGroup,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, FoundRun>, BrokerError> {
    let sql = table.rows_sql(&group.leaf);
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
            definition_id: leaf_column(row, "definition_id")?,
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
    "SELECT t.id, p.retention_class_id, p.state, p.purged_at \
     FROM unnest($2::uuid[]) AS t(id) \
     JOIN horsies.horsies_partition_ranges p ON p.lower_id <= t.id AND p.upper_id > t.id \
     JOIN horsies.horsies_retention_classes rc \
       ON rc.retention_class_id = p.retention_class_id \
     WHERE rc.family = $1 AND rc.kind = 1",
    &[ParameterType::Int2, ParameterType::UuidArray],
);

/// Why each of the runs `ids` has a row in no class, from the id ranges that
/// cover it. `without_leaf` holds the runs whose leaf in a class does not
/// exist, with that class.
async fn absence_reasons_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    table: RunTable,
    ids: &[Uuid],
    without_leaf: &HashSet<(Uuid, i16)>,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, TaskAbsenceReason>, BrokerError> {
    let mut ranges: HashMap<Uuid, Vec<RangeAbsenceObservation>> = HashMap::new();
    for family in FAMILIES {
        let of_family = ids_of_family(table, family, ids);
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
            ranges.entry(id).or_default().push(RangeAbsenceObservation {
                retention_class_id,
                state: column(row, &COVERING_RANGES_OF_IDS, "state")?,
                purged_at: column(row, &COVERING_RANGES_OF_IDS, "purged_at")?,
                leaf_missing_42p01: without_leaf.contains(&(id, retention_class_id)),
            });
        }
    }
    Ok(ids
        .iter()
        .map(|id| {
            let observed = ranges.get(id).map(Vec::as_slice).unwrap_or_default();
            (*id, classify_covering_ranges(observed))
        })
        .collect())
}
