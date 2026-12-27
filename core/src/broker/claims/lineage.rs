//! The lineage facts of a claimed attempt: its rerun epoch, what made its
//! task run, and what made the top of its lineage.
//!
//! The pre-begin read of the claimed task runs selects the columns of
//! [`TASK_ORIGIN_COLUMNS`] and, for a task run that a workflow run owns, the
//! origin columns of the owner ([`owner_origin_columns`]). Those give the
//! rerun epoch and the origin of every run, and the root origin of a run that
//! is its own top (including a rerun, which starts a new tree) or whose owner
//! is the root of its workflow tree. A run whose top is another workflow run
//! reads that row once per distinct top ([`resolve_roots`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, HashMap, HashSet};

use uuid::Uuid;

use super::{
    decode_unnamed_col, is_undefined_table, leaf_key_of, leaf_name_of_key, registered_class,
    LeafKey, RetentionClassMeta, TaskRunInputReadOutcome,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{query_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::catalog::WorkflowOrigin;
use crate::core::history::identity::uuid7::uuid7_birth_at;
use crate::core::task::{AttemptLineage, AttemptOrigin, RerunEpoch, RootOrigin};
use crate::db::{ParameterType, PooledConnection, Row, WorkDeadline};
use crate::refusal::{RunId, TaskRunId, WorkflowRunId};
use crate::workflow_engine::durable::{HookSubject, OriginFacts, RunLineage, WorkflowRunOrigin};

/// The columns of a task run row (alias `t`) that its origin and its rerun
/// epoch read.
pub(super) const TASK_ORIGIN_COLUMNS: &str = "t.origin, t.rerun_of_task_run_id, \
     t.rerun_epoch, t.sent_by_workflow_run_id, t.sent_by_step_seq";

/// The origin columns of the owning workflow run (alias `w`), or the same
/// columns with no value when the read joins no owner.
pub(super) const fn owner_origin_columns(owned: bool) -> &'static str {
    match owned {
        true => {
            "w.origin AS owner_origin, \
             w.parent_workflow_run_id AS owner_parent_workflow_run_id, \
             w.parent_step_seq AS owner_parent_step_seq, \
             w.started_by_workflow_run_id AS owner_started_by_workflow_run_id, \
             w.started_by_step_seq AS owner_started_by_step_seq, \
             w.rerun_of_workflow_run_id AS owner_rerun_of_workflow_run_id, \
             w.hook_of_workflow_run_id AS owner_hook_of_workflow_run_id, \
             w.hook_of_step_seq AS owner_hook_of_step_seq, \
             (SELECT sn.name FROM horsies.horsies_schedule_names sn \
              WHERE sn.schedule_name_id = w.schedule_name_id) AS owner_schedule_name"
        }
        false => {
            "NULL::smallint AS owner_origin, \
             NULL::uuid AS owner_parent_workflow_run_id, \
             NULL::integer AS owner_parent_step_seq, \
             NULL::uuid AS owner_started_by_workflow_run_id, \
             NULL::integer AS owner_started_by_step_seq, \
             NULL::uuid AS owner_rerun_of_workflow_run_id, \
             NULL::uuid AS owner_hook_of_workflow_run_id, \
             NULL::integer AS owner_hook_of_step_seq, \
             NULL::text AS owner_schedule_name"
        }
    }
}

/// Where the root origin of an owned task run comes from.
enum OwnerRootResolution {
    /// The owner is the root of its workflow tree, so its origin is already known.
    Known(RootOrigin),
    /// The root of the workflow tree of the owner is another workflow run.
    WorkflowRoot(Uuid),
}

/// The lineage that a pre-begin read row holds, and the optional root workflow
/// run id that still has to be read when the owner is a nested child workflow.
pub(super) struct ReadLineage {
    pub(super) lineage: AttemptLineage,
    pub(super) pending_workflow_root: Option<Uuid>,
}

/// A fact that the CHECKs of the stored row require, and the row lacks.
fn missing_fact(task_run_id: Uuid, origin: i16, fact: &str) -> ContractBreach {
    ContractBreach::fact_missing(format!("task run {task_run_id} of origin {origin}"), fact)
}

fn column<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    decode_unnamed_col(row, name)
}

/// The lineage of the row `row` of the task run `task_run_id`.
///
/// Errors: a column that cannot be read; a row that breaks the CHECKs of its
/// origin (no schedule name for a fire, no workflow run for a step, a step
/// below 1, and the like); a stored rerun epoch outside its CHECK. Pure beyond
/// the reads of the row.
pub(super) fn read_lineage(
    row: &Row,
    task_run_id: Uuid,
    workflow_run_id: Option<Uuid>,
    step_seq: Option<i32>,
    schedule_name: Option<&str>,
    owner_root: Option<Uuid>,
) -> Result<ReadLineage, BrokerError> {
    let code: i16 = column(row, "origin")?;
    let rerun_of: Option<Uuid> = column(row, "rerun_of_task_run_id")?;
    let stored_epoch: Option<i32> = column(row, "rerun_epoch")?;
    let sent_by: Option<Uuid> = column(row, "sent_by_workflow_run_id")?;
    let sent_by_step: Option<i32> = column(row, "sent_by_step_seq")?;
    let rerun_epoch = RerunEpoch::of_stored(stored_epoch).map_err(|outside| {
        ContractBreach::does_not_decode(format!("task run {task_run_id}"), outside)
    })?;
    let facts = TaskOriginFacts {
        task_run_id,
        code,
        workflow_run_id,
        step_seq,
        schedule_name,
        rerun_of,
        sent_by,
        sent_by_step,
    };
    let origin = facts.origin()?;
    facts.check_owner_and_step()?;
    let (root_origin, pending_workflow_root) = match code {
        1 | 2 | 3 | 7 | 8 => (RootOrigin::Known(origin.clone()), None),
        4..=6 => match owner_root_of(row, task_run_id, code, workflow_run_id, owner_root)? {
            OwnerRootResolution::Known(known) => (known, None),
            OwnerRootResolution::WorkflowRoot(root) => (RootOrigin::NoLongerStored, Some(root)),
        },
        other => {
            return Err(ContractBreach::outside_its_set(
                format!("task run {task_run_id}"),
                "origin",
                other,
            )
            .into())
        }
    };
    Ok(ReadLineage {
        lineage: AttemptLineage::new(rerun_epoch, origin, root_origin),
        pending_workflow_root,
    })
}

/// The root origin of a task run that a workflow run owns: the origin of the
/// owner when the owner is the root of its tree, else the workflow run
/// `owner_root`.
fn owner_root_of(
    row: &Row,
    task_run_id: Uuid,
    code: i16,
    workflow_run_id: Option<Uuid>,
    owner_root: Option<Uuid>,
) -> Result<OwnerRootResolution, BrokerError> {
    let owner = workflow_run_id.ok_or_else(|| missing_fact(task_run_id, code, "owner"))?;
    let root = owner_root.ok_or_else(|| missing_fact(task_run_id, code, "owner root"))?;
    if root != owner {
        return Ok(OwnerRootResolution::WorkflowRoot(root));
    }
    let owner_code: i16 = column(row, "owner_origin")?;
    let Some(origin) = WorkflowOrigin::from_db_code(owner_code) else {
        return Err(ContractBreach::outside_its_set(
            format!("workflow run {owner}"),
            "origin",
            owner_code,
        )
        .into());
    };
    let schedule: Option<&str> = column(row, "owner_schedule_name")?;
    let facts = OriginFacts {
        run: owner,
        origin,
        schedule_name: schedule,
        parent_workflow_run_id: column(row, "owner_parent_workflow_run_id")?,
        lineage: RunLineage {
            parent_step_seq: column(row, "owner_parent_step_seq")?,
            started_by_workflow_run_id: column(row, "owner_started_by_workflow_run_id")?,
            started_by_step_seq: column(row, "owner_started_by_step_seq")?,
            rerun_of_workflow_run_id: column(row, "owner_rerun_of_workflow_run_id")?,
            hook_of_workflow_run_id: column(row, "owner_hook_of_workflow_run_id")?,
            hook_of_step_seq: column(row, "owner_hook_of_step_seq")?,
        },
    };
    Ok(OwnerRootResolution::Known(RootOrigin::Known(
        attempt_origin_of(facts.origin()?),
    )))
}

/// The stored facts that name what made a task run.
struct TaskOriginFacts<'a> {
    task_run_id: Uuid,
    code: i16,
    workflow_run_id: Option<Uuid>,
    step_seq: Option<i32>,
    schedule_name: Option<&'a str>,
    rerun_of: Option<Uuid>,
    sent_by: Option<Uuid>,
    sent_by_step: Option<i32>,
}

impl TaskOriginFacts<'_> {
    /// Checks the workflow run and the step that the row names: a step run and a
    /// step hook name both, a run hook names the run, and every other task run
    /// names none (`horsies_task_runs_owner_by_origin`,
    /// `horsies_task_runs_step_by_origin`). The first step has the number 1.
    /// Pure.
    ///
    /// Errors: the row names less or more than its origin has, or a step below 1.
    fn check_owner_and_step(&self) -> Result<(), ContractBreach> {
        match (self.code, self.workflow_run_id, self.step_seq) {
            (4 | 5, Some(_), Some(1..)) | (6, Some(_), None) | (1 | 2 | 3 | 7 | 8, None, None) => {
                Ok(())
            }
            (code, owner, step) => Err(ContractBreach::impossible(
                format!("task run {} of origin {code}", self.task_run_id),
                format!("it names the workflow run {owner:?} and the step {step:?}"),
            )),
        }
    }

    /// The origin of the task run.
    ///
    /// Errors: a fact that the CHECKs of the origin require and the row
    /// lacks, and an origin code outside 1 to 8.
    fn origin(&self) -> Result<AttemptOrigin, ContractBreach> {
        let (id, code) = (self.task_run_id, self.code);
        let missing = |fact: &str| missing_fact(id, code, fact);
        match code {
            1 => Ok(AttemptOrigin::SentByCaller),
            2 => Ok(AttemptOrigin::ScheduledFire {
                schedule: self
                    .schedule_name
                    .ok_or_else(|| missing("schedule name"))?
                    .to_owned(),
                fire_time: uuid7_birth_at(id).ok_or_else(|| missing("fire time in its id"))?,
            }),
            3 => Ok(AttemptOrigin::RerunOf {
                source: RunId::Task(TaskRunId::new(
                    self.rerun_of.ok_or_else(|| missing("rerun source"))?,
                )),
            }),
            4 => Ok(AttemptOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(
                    self.workflow_run_id.ok_or_else(|| missing("owner"))?,
                )),
                step: Some(self.step_seq.ok_or_else(|| missing("step"))?),
            }),
            5 => Ok(AttemptOrigin::EndHookOf {
                run: RunId::Workflow(WorkflowRunId::new(
                    self.workflow_run_id.ok_or_else(|| missing("owner"))?,
                )),
                step: Some(self.step_seq.ok_or_else(|| missing("step"))?),
            }),
            6 => Ok(AttemptOrigin::EndHookOf {
                run: RunId::Workflow(WorkflowRunId::new(
                    self.workflow_run_id.ok_or_else(|| missing("owner"))?,
                )),
                step: None,
            }),
            7 => Ok(AttemptOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(
                    self.sent_by.ok_or_else(|| missing("sender run"))?,
                )),
                step: Some(self.sent_by_step.ok_or_else(|| missing("sender step"))?),
            }),
            8 => Ok(AttemptOrigin::SentByRun {
                run: RunId::Task(TaskRunId::new(
                    self.sent_by.ok_or_else(|| missing("sender task run"))?,
                )),
                step: None,
            }),
            other => Err(ContractBreach::outside_its_set(
                format!("task run {id}"),
                "origin",
                other,
            )),
        }
    }
}

/// The attempt origin of the origin of a workflow run. Pure.
fn attempt_origin_of(origin: WorkflowRunOrigin) -> AttemptOrigin {
    match origin {
        WorkflowRunOrigin::SentByCaller => AttemptOrigin::SentByCaller,
        WorkflowRunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => AttemptOrigin::ScheduledFire {
            schedule,
            fire_time,
        },
        WorkflowRunOrigin::SentByRun { run, step } => AttemptOrigin::SentByRun {
            run,
            step: step.and_then(|s| i32::try_from(s).ok()),
        },
        WorkflowRunOrigin::RerunOf { source } => AttemptOrigin::RerunOf {
            source: RunId::Workflow(WorkflowRunId::new(source)),
        },
        WorkflowRunOrigin::EndHookOf { run, subject } => AttemptOrigin::EndHookOf {
            run: RunId::Workflow(WorkflowRunId::new(run)),
            step: match subject {
                HookSubject::RunEnd => None,
                HookSubject::StepEnd { step } => Some(step),
            },
        },
    }
}

/// Reads the workflow roots that the pre-begin read left open, batched once
/// per distinct workflow leaf, and sets the root origin of each matching run
/// of `outcome`.
///
/// Errors: a failed read, and a root row that breaks its origin CHECKs. A root
/// whose leaf is gone or whose row is absent stays [`RootOrigin::NoLongerStored`].
pub(super) async fn resolve_roots(
    conn: &mut PooledConnection,
    log: StatementLog,
    class_meta: &HashMap<i16, RetentionClassMeta>,
    pending: Vec<(Uuid, i16, Uuid)>,
    outcome: &mut TaskRunInputReadOutcome,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if pending.is_empty() {
        return Ok(());
    }
    let by_leaf = group_pending_roots_by_leaf(&pending, class_meta)?;
    let mut resolved: HashMap<(i16, Uuid), RootOrigin> = HashMap::with_capacity(pending.len());
    for (leaf_key, root_ids) in by_leaf {
        read_workflow_roots_of_leaf(conn, log, leaf_key, &root_ids, &mut resolved, deadline)
            .await?;
    }
    for (task_run_id, class, root) in pending {
        let Some(row) = outcome.found.get_mut(&task_run_id) else {
            continue;
        };
        if let Some(root_origin) = resolved.get(&(class, root)) {
            row.lineage = row.lineage.with_root_origin(root_origin.clone());
        }
    }
    Ok(())
}

/// Groups distinct `(class, root)` pairs by their workflow-runs [`LeafKey`] so
/// each leaf is queried once with `r.id = ANY($1)`. Pure.
fn group_pending_roots_by_leaf(
    pending: &[(Uuid, i16, Uuid)],
    class_meta: &HashMap<i16, RetentionClassMeta>,
) -> Result<BTreeMap<LeafKey, Vec<Uuid>>, BrokerError> {
    let mut seen: HashSet<(i16, Uuid)> = HashSet::with_capacity(pending.len());
    let mut by_leaf: BTreeMap<LeafKey, Vec<Uuid>> = BTreeMap::new();
    for &(_, class, root) in pending {
        if !seen.insert((class, root)) {
            continue;
        }
        let meta = registered_class(class_meta, class, format_args!("workflow run {root}"))?;
        let leaf_key = leaf_key_of("horsies_workflow_runs", root, class, meta)?;
        by_leaf.entry(leaf_key).or_default().push(root);
    }
    Ok(by_leaf)
}

const READ_WORKFLOW_ROOT: &str = "claims_read_workflow_root_origin";

/// Reads the origins of all workflow roots `root_ids` belonging to `leaf_key`
/// in one batched query.
async fn read_workflow_roots_of_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf_key: LeafKey,
    root_ids: &[Uuid],
    resolved: &mut HashMap<(i16, Uuid), RootOrigin>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let leaf = leaf_name_of_key("horsies_workflow_runs", leaf_key)?;
    let sql = format!(
        "SELECT r.id, r.origin, r.parent_workflow_run_id, r.parent_step_seq, \
                r.started_by_workflow_run_id, r.started_by_step_seq, \
                r.rerun_of_workflow_run_id, r.hook_of_workflow_run_id, r.hook_of_step_seq, \
                (SELECT sn.name FROM horsies.horsies_schedule_names sn \
                 WHERE sn.schedule_name_id = r.schedule_name_id) AS schedule_name \
         FROM horsies.{leaf} r WHERE r.id = ANY($1) AND r.retention_class_id = $2"
    );
    let class = leaf_key.retention_class_id;
    let result = query_unnamed_on(
        conn,
        log,
        READ_WORKFLOW_ROOT,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&root_ids, &class],
        deadline,
    )
    .await;
    let rows = match result {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => return Ok(()),
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    for row in &rows {
        let (root, origin) = decode_workflow_root_row(row)?;
        let _inserted = resolved.insert((class, root), origin);
    }
    Ok(())
}

fn decode_workflow_root_row(row: &Row) -> Result<(Uuid, RootOrigin), BrokerError> {
    let root: Uuid = decode_named(row, READ_WORKFLOW_ROOT, "id")?;
    let code: i16 = decode_named(row, READ_WORKFLOW_ROOT, "origin")?;
    let Some(origin) = WorkflowOrigin::from_db_code(code) else {
        return Err(ContractBreach::outside_its_set(
            format!("workflow run {root}"),
            "origin",
            code,
        )
        .into());
    };
    let schedule: Option<&str> = decode_named(row, READ_WORKFLOW_ROOT, "schedule_name")?;
    let facts = OriginFacts {
        run: root,
        origin,
        schedule_name: schedule,
        parent_workflow_run_id: decode_named(row, READ_WORKFLOW_ROOT, "parent_workflow_run_id")?,
        lineage: RunLineage {
            parent_step_seq: decode_named(row, READ_WORKFLOW_ROOT, "parent_step_seq")?,
            started_by_workflow_run_id: decode_named(
                row,
                READ_WORKFLOW_ROOT,
                "started_by_workflow_run_id",
            )?,
            started_by_step_seq: decode_named(row, READ_WORKFLOW_ROOT, "started_by_step_seq")?,
            rerun_of_workflow_run_id: decode_named(
                row,
                READ_WORKFLOW_ROOT,
                "rerun_of_workflow_run_id",
            )?,
            hook_of_workflow_run_id: decode_named(
                row,
                READ_WORKFLOW_ROOT,
                "hook_of_workflow_run_id",
            )?,
            hook_of_step_seq: decode_named(row, READ_WORKFLOW_ROOT, "hook_of_step_seq")?,
        },
    };
    Ok((root, RootOrigin::Known(attempt_origin_of(facts.origin()?))))
}

fn decode_named<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a Row,
    statement: &'static str,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::RowDecode(crate::broker::core_rows::RowDecodeError::Column {
            statement,
            column: name,
            cause,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::history::identity::uuid7::mint_task_id_at;

    const FIRE_MS: i64 = 1_800_000_000_000;

    fn facts(code: i16) -> TaskOriginFacts<'static> {
        TaskOriginFacts {
            task_run_id: Uuid::from_u128(1),
            code,
            workflow_run_id: Some(Uuid::from_u128(2)),
            step_seq: Some(3),
            schedule_name: Some("nightly"),
            rerun_of: Some(Uuid::from_u128(4)),
            sent_by: Some(Uuid::from_u128(5)),
            sent_by_step: Some(6),
        }
    }

    fn workflow(id: u128) -> RunId {
        RunId::Workflow(WorkflowRunId::new(Uuid::from_u128(id)))
    }

    #[test]
    fn each_origin_code_of_a_task_run_reads_into_its_origin() {
        assert_eq!(facts(1).origin().unwrap(), AttemptOrigin::SentByCaller);
        assert_eq!(
            facts(3).origin().unwrap(),
            AttemptOrigin::RerunOf {
                source: RunId::Task(TaskRunId::new(Uuid::from_u128(4)))
            }
        );
        assert_eq!(
            facts(4).origin().unwrap(),
            AttemptOrigin::SentByRun {
                run: workflow(2),
                step: Some(3)
            }
        );
        assert_eq!(
            facts(5).origin().unwrap(),
            AttemptOrigin::EndHookOf {
                run: workflow(2),
                step: Some(3)
            }
        );
        assert_eq!(
            facts(6).origin().unwrap(),
            AttemptOrigin::EndHookOf {
                run: workflow(2),
                step: None
            }
        );
        assert_eq!(
            facts(7).origin().unwrap(),
            AttemptOrigin::SentByRun {
                run: workflow(5),
                step: Some(6)
            }
        );
    }

    #[test]
    fn a_row_that_names_another_workflow_run_or_step_than_its_origin_has_is_refused() {
        let of = |code, workflow_run_id: Option<u128>, step_seq| TaskOriginFacts {
            workflow_run_id: workflow_run_id.map(Uuid::from_u128),
            step_seq,
            ..facts(code)
        };
        for whole in [
            of(1, None, None),
            of(4, Some(2), Some(1)),
            of(5, Some(2), Some(3)),
            of(6, Some(2), None),
            of(8, None, None),
        ] {
            assert_eq!(whole.check_owner_and_step(), Ok(()));
        }
        for broken in [
            of(4, Some(2), Some(0)),
            of(5, Some(2), Some(-1)),
            of(6, Some(2), Some(3)),
            of(1, Some(2), None),
            of(3, None, Some(3)),
        ] {
            let refused = broken
                .check_owner_and_step()
                .expect_err("the row does not fit its origin");
            assert_eq!(
                refused.subject(),
                format!("task run {} of origin {}", broken.task_run_id, broken.code)
            );
        }
    }

    #[test]
    fn a_scheduled_fire_reads_its_schedule_and_the_fire_time_of_its_id() {
        let id = mint_task_id_at(FIRE_MS).expect("a fire id");
        let fired = TaskOriginFacts {
            task_run_id: id,
            ..facts(2)
        };
        assert_eq!(
            fired.origin().unwrap(),
            AttemptOrigin::ScheduledFire {
                schedule: "nightly".to_owned(),
                fire_time: chrono::DateTime::from_timestamp_millis(FIRE_MS).expect("a time"),
            }
        );
    }

    fn missing_origin_cases() -> [(i16, TaskOriginFacts<'static>); 11] {
        [
            (
                2,
                TaskOriginFacts {
                    schedule_name: None,
                    ..facts(2)
                },
            ),
            (
                3,
                TaskOriginFacts {
                    rerun_of: None,
                    ..facts(3)
                },
            ),
            (
                4,
                TaskOriginFacts {
                    workflow_run_id: None,
                    ..facts(4)
                },
            ),
            (
                4,
                TaskOriginFacts {
                    step_seq: None,
                    ..facts(4)
                },
            ),
            (
                5,
                TaskOriginFacts {
                    step_seq: None,
                    ..facts(5)
                },
            ),
            (
                6,
                TaskOriginFacts {
                    workflow_run_id: None,
                    ..facts(6)
                },
            ),
            (
                7,
                TaskOriginFacts {
                    sent_by: None,
                    ..facts(7)
                },
            ),
            (
                7,
                TaskOriginFacts {
                    sent_by_step: None,
                    ..facts(7)
                },
            ),
            (
                8,
                TaskOriginFacts {
                    sent_by: None,
                    ..facts(8)
                },
            ),
            (0, facts(0)),
            (9, facts(9)),
        ]
    }

    #[test]
    fn a_row_that_lacks_a_fact_of_its_origin_or_has_a_code_outside_one_to_eight_is_refused() {
        for (code, broken) in missing_origin_cases() {
            let refused = broken.origin();
            assert!(
                matches!(&refused, Err(breach) if breach.to_string().contains(&format!("origin {code}"))),
                "{code}: {refused:?}"
            );
        }
    }

    #[test]
    fn the_origin_of_a_workflow_run_maps_onto_the_origin_of_an_attempt() {
        use crate::workflow_engine::durable::{HookSubject, WorkflowRunOrigin};
        let run = Uuid::from_u128(9);
        assert_eq!(
            attempt_origin_of(WorkflowRunOrigin::SentByRun {
                run: workflow(9),
                step: Some(2),
            }),
            AttemptOrigin::SentByRun {
                run: workflow(9),
                step: Some(2)
            }
        );
        assert_eq!(
            attempt_origin_of(WorkflowRunOrigin::RerunOf { source: run }),
            AttemptOrigin::RerunOf {
                source: workflow(9)
            }
        );
        assert_eq!(
            attempt_origin_of(WorkflowRunOrigin::EndHookOf {
                run,
                subject: HookSubject::RunEnd
            }),
            AttemptOrigin::EndHookOf {
                run: workflow(9),
                step: None
            }
        );
        assert_eq!(
            attempt_origin_of(WorkflowRunOrigin::EndHookOf {
                run,
                subject: HookSubject::StepEnd { step: 5 }
            }),
            AttemptOrigin::EndHookOf {
                run: workflow(9),
                step: Some(5)
            }
        );
        assert_eq!(
            attempt_origin_of(WorkflowRunOrigin::SentByCaller),
            AttemptOrigin::SentByCaller
        );
    }

    #[test]
    fn wk07_group_pending_roots_by_leaf_deduplicates_32_roots_into_one_leaf_batch() {
        let mut class_meta = HashMap::new();
        class_meta.insert(2, RetentionClassMeta::Period { leaf_days: 7 });
        let base_ms = 1_800_000_000_000_i64;
        let mut pending = Vec::new();
        for i in 0..32_i64 {
            let task = mint_task_id_at(base_ms + i * 1_000).expect("task id");
            let root = mint_task_id_at(base_ms + i * 2_000).expect("root id");
            pending.push((task, 2, root));
            // Duplicate reference to the same root from a second step.
            let task2 = mint_task_id_at(base_ms + (i + 100) * 1_000).expect("task2 id");
            pending.push((task2, 2, root));
        }

        let grouped = group_pending_roots_by_leaf(&pending, &class_meta).expect("group roots");
        assert_eq!(grouped.len(), 1, "all 32 roots belong to 1 leaf batch");
        let roots = grouped.values().next().expect("1 leaf");
        assert_eq!(roots.len(), 32, "duplicate root references deduplicated");
    }
}
