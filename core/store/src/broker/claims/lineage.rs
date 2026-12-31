//! The lineage facts of a claimed attempt: its rerun epoch, what made its
//! task run, and what made the top of its lineage.
//!
//! The pre-begin read of the claimed task runs selects the columns of
//! [`TASK_ORIGIN_COLUMNS`] and, for a task run that a workflow run owns, the
//! origin columns of the owner ([`owner_origin_columns`]). Those give the
//! rerun epoch and the origin of every run, and the root origin of a run that
//! is its own top (including a rerun, which starts a new tree) or whose owner
//! is the root of its workflow tree. A run whose top is another workflow run
//! gets it from one read of all such tops of its leaf ([`RootOrigins`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use uuid::Uuid;

use super::{decode_unnamed_col, is_undefined_table};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{read_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::history::identity::uuid7::uuid7_birth_at;
use crate::workflow_engine::run_origin::{HookSubject, OriginFacts, RunLineage, WorkflowRunOrigin};
use perennial_core_db::db::{ParameterType, PooledConnection, Row, StatementFailure, WorkDeadline};
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::task::{AttemptLineage, AttemptOrigin, RerunEpoch};
use perennial_core_model::refusal::{RunId, TaskRunId, WorkflowRunId};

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
             (SELECT sn.name FROM perennial.perennial_schedule_names sn \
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

/// Where the root origin of a task run is read from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PendingRoot {
    /// The read gave it.
    Known(AttemptOrigin),
    /// The root of the workflow tree of the owner is a row of another run:
    /// the workflow run `root`.
    WorkflowRoot { root: Uuid },
}

/// The lineage facts that a pre-begin read row holds, and where its root
/// origin is read from.
pub(super) struct ReadLineage {
    rerun_epoch: RerunEpoch,
    origin: AttemptOrigin,
    root: PendingRoot,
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
    let root = match code {
        1 | 2 | 3 | 7 | 8 => PendingRoot::Known(origin.clone()),
        4..=6 => owner_root_of(row, task_run_id, code, workflow_run_id, owner_root)?,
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
        rerun_epoch,
        origin,
        root,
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
) -> Result<PendingRoot, BrokerError> {
    let owner = workflow_run_id.ok_or_else(|| missing_fact(task_run_id, code, "owner"))?;
    let root = owner_root.ok_or_else(|| missing_fact(task_run_id, code, "owner root"))?;
    if root != owner {
        return Ok(PendingRoot::WorkflowRoot { root });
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
    let schedule: Option<String> = column(row, "owner_schedule_name")?;
    let facts = OriginFacts {
        run: owner,
        origin,
        schedule_name: schedule.as_deref(),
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
    Ok(PendingRoot::Known(attempt_origin_of(facts.origin()?)))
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
    /// names none (`perennial_task_runs_owner_by_origin`,
    /// `perennial_task_runs_step_by_origin`). The first step has the number 1.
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

/// The origins of the root runs that the rows of one leaf left open, read with
/// one statement.
///
/// `workflow_runs` is the leaf of the workflow runs that own the task runs. The
/// root of their tree is in it too: every run of a tree has the birth time and
/// the retention class of the root, and the retention keeps a tree whole while
/// one run or task run of it is open.
pub(super) struct RootOrigins {
    read: HashMap<Uuid, AttemptOrigin>,
}

impl RootOrigins {
    /// Reads the origin of each distinct root that `reads` left open. Sends no
    /// statement when the rows gave every root.
    ///
    /// Errors: a failed read; a root whose row or whose leaf is missing, which
    /// breaks the rule of the type ([`BrokerError::ReadContract`], which names
    /// the root).
    pub(super) async fn of_open_roots(
        conn: &mut PooledConnection,
        log: StatementLog,
        (workflow_runs, retention_class_id): (&str, i16),
        reads: impl Iterator<Item = &ReadLineage>,
        deadline: WorkDeadline,
    ) -> Result<Self, BrokerError> {
        let mut open: Vec<Uuid> = reads
            .filter_map(|read| match &read.root {
                PendingRoot::Known(_) => None,
                PendingRoot::WorkflowRoot { root } => Some(*root),
            })
            .collect();
        open.sort_unstable();
        open.dedup();
        let Some(first) = open.first() else {
            return Ok(Self {
                read: HashMap::new(),
            });
        };
        let leaf = (workflow_runs, retention_class_id);
        let rows = match query_roots(conn, log, leaf, &open, deadline).await {
            Ok(rows) => rows,
            Err(failure) if is_undefined_table(&failure) => {
                let root = root_run_text(*first);
                return Err(ContractBreach::partition_missing(root, workflow_runs).into());
            }
            Err(failure) => return Err(BrokerError::from(failure)),
        };
        let mut read = HashMap::with_capacity(open.len());
        for row in &rows {
            let (root, origin) = decode_root_row(row)?;
            let _first_row_of_the_key = read.insert(root, origin);
        }
        match open.iter().find(|root| !read.contains_key(*root)) {
            None => Ok(Self { read }),
            Some(missing) => {
                let place = format!("the partition {workflow_runs} of the task runs of its tree");
                Err(ContractBreach::row_missing(root_run_text(*missing), place).into())
            }
        }
    }

    /// The lineage of one of the rows that [`Self::of_open_roots`] was given. Pure.
    ///
    /// # Panics
    ///
    /// For a row that it was not given and whose root it did not read: a defect
    /// of the caller.
    pub(super) fn lineage_of(&self, read: ReadLineage) -> AttemptLineage {
        let root_origin = match read.root {
            PendingRoot::Known(known) => known,
            PendingRoot::WorkflowRoot { root } => self
                .read
                .get(&root)
                .expect("the root of each given row was read")
                .clone(),
        };
        AttemptLineage::new(read.rerun_epoch, read.origin, root_origin)
    }
}

/// The subject of a breach of the root run `root` of a claimed task run. Pure.
fn root_run_text(root: Uuid) -> String {
    format!("the root run {root} of a claimed task run")
}

const READ_WORKFLOW_ROOT: &str = "claims_read_workflow_root_origin";

/// The rows of the workflow runs `roots` in the leaf `leaf` of the class `class`.
async fn query_roots(
    conn: &mut PooledConnection,
    log: StatementLog,
    (leaf, class): (&str, i16),
    roots: &[Uuid],
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StatementFailure> {
    let sql = format!(
        "SELECT r.id, r.origin, r.parent_workflow_run_id, r.parent_step_seq, \
                r.started_by_workflow_run_id, r.started_by_step_seq, \
                r.rerun_of_workflow_run_id, r.hook_of_workflow_run_id, r.hook_of_step_seq, \
                (SELECT sn.name FROM perennial.perennial_schedule_names sn \
                 WHERE sn.schedule_name_id = r.schedule_name_id) AS schedule_name \
         FROM perennial.{leaf} r WHERE r.id = ANY($1) AND r.retention_class_id = $2"
    );
    read_unnamed_on(
        conn,
        log,
        READ_WORKFLOW_ROOT,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&roots, &class],
        deadline,
    )
    .await
}

/// The id of a root run and the origin that its row holds. Pure.
///
/// Errors: a column that does not decode, an origin outside its set, or an
/// origin that lacks one of its facts.
fn decode_root_row(row: &Row) -> Result<(Uuid, AttemptOrigin), BrokerError> {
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
    Ok((root, attempt_origin_of(facts.origin()?)))
}

fn decode_named<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a Row,
    statement: &'static str,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::RowDecode(perennial_core_db::db::row_decode::RowDecodeError::Column {
            statement,
            column: name,
            cause,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::identity::uuid7::mint_task_id_at;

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
        use crate::workflow_engine::run_origin::{HookSubject, WorkflowRunOrigin};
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
}
