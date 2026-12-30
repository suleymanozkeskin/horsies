//! The origin of a durable function run (`ctx.origin()`) and of the root of
//! its tree (`ctx.root_origin()`): who made the run. They record nothing:
//! they read the run row, whose origin, parent, schedule and lineage columns
//! never change; the fire time of a scheduled run is the time part of its
//! fixed id. A run that is not a root (a child, an end hook run) reads its
//! root's row from its own leaf: every run of a tree has the root's birth
//! time in its id and the root's retention class.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{first_row, read_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::history::identity::uuid7::uuid7_birth_at;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, PooledConnection, Row, WorkDeadline};
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::task::AttemptOrigin;
use perennial_core_model::refusal::{RunId, TaskRunId, WorkflowRunId};

/// Who made a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowRunOrigin {
    /// A caller outside any run started it (origin 1).
    SentByCaller,
    /// The schedule `schedule` fired it at `fire_time` (origin 2).
    ScheduledFire {
        schedule: String,
        fire_time: DateTime<Utc>,
    },
    /// The run `run` made it: a workflow run as its child step `step` (origin
    /// 3) or recorded start of step `step` (origin 5), or a task run whose
    /// attempt started it (origin 7, `step` is `None`).
    SentByRun { run: RunId, step: Option<u32> },
    /// A rerun made it from `source` (origin 4).
    RerunOf { source: Uuid },
    /// An end hook of the run `run` started it: of the run's end
    /// (`HookSubject::RunEnd`) or of its step's end (origin 6).
    EndHookOf { run: Uuid, subject: HookSubject },
}

impl WorkflowRunOrigin {
    /// The attempt origin of a task run that this run made, or the root
    /// origin of its lineage. Pure.
    pub(crate) fn attempt_origin(&self) -> AttemptOrigin {
        match self {
            Self::SentByCaller => AttemptOrigin::SentByCaller,
            Self::ScheduledFire {
                schedule,
                fire_time,
            } => AttemptOrigin::ScheduledFire {
                schedule: schedule.clone(),
                fire_time: *fire_time,
            },
            Self::SentByRun { run, step } => AttemptOrigin::SentByRun {
                run: *run,
                step: step.and_then(|s| i32::try_from(s).ok()),
            },
            Self::RerunOf { source } => AttemptOrigin::RerunOf {
                source: RunId::Workflow(WorkflowRunId::new(*source)),
            },
            Self::EndHookOf { run, subject } => AttemptOrigin::EndHookOf {
                run: RunId::Workflow(WorkflowRunId::new(*run)),
                step: match subject {
                    HookSubject::RunEnd => None,
                    HookSubject::StepEnd { step } => Some(*step),
                },
            },
        }
    }
}

/// The end that an end hook run was started for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookSubject {
    /// The end of the subject run.
    RunEnd,
    /// The end of the subject run's step `step`.
    StepEnd { step: i32 },
}

/// The lineage columns of a run row, beside its origin code, its parent and
/// its schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunLineage {
    pub(crate) parent_step_seq: Option<i32>,
    pub(crate) started_by_workflow_run_id: Option<Uuid>,
    pub(crate) started_by_step_seq: Option<i32>,
    pub(crate) rerun_of_workflow_run_id: Option<Uuid>,
    pub(crate) hook_of_workflow_run_id: Option<Uuid>,
    pub(crate) hook_of_step_seq: Option<i32>,
}

/// The select list of [`RunLineage`] over the run row alias `r`.
pub(crate) const LINEAGE_COLUMNS: &str = "r.parent_step_seq, r.started_by_workflow_run_id, \
     r.started_by_step_seq, r.rerun_of_workflow_run_id, r.hook_of_workflow_run_id, \
     r.hook_of_step_seq";

impl RunLineage {
    /// The lineage of a row that selects [`LINEAGE_COLUMNS`].
    pub(crate) fn of_row(row: &Row, statement: &'static str) -> Result<Self, RowDecodeError> {
        let value = |column: &'static str| (statement, column);
        Ok(Self {
            parent_step_seq: get(row, value("parent_step_seq"))?,
            started_by_workflow_run_id: get(row, value("started_by_workflow_run_id"))?,
            started_by_step_seq: get(row, value("started_by_step_seq"))?,
            rerun_of_workflow_run_id: get(row, value("rerun_of_workflow_run_id"))?,
            hook_of_workflow_run_id: get(row, value("hook_of_workflow_run_id"))?,
            hook_of_step_seq: get(row, value("hook_of_step_seq"))?,
        })
    }
}

fn get<'r, T: tokio_postgres::types::FromSql<'r>>(
    row: &'r Row,
    (statement, column): (&'static str, &'static str),
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement,
        column,
        cause,
    })
}

/// The stored facts that a run's origin reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OriginFacts<'a> {
    pub(crate) run: Uuid,
    pub(crate) origin: WorkflowOrigin,
    pub(crate) schedule_name: Option<&'a str>,
    pub(crate) parent_workflow_run_id: Option<Uuid>,
    pub(crate) lineage: RunLineage,
}

impl OriginFacts<'_> {
    /// The origin that the facts record. The CHECKs
    /// `perennial_workflow_runs_origin_shape` and `parent_shape` make each
    /// origin's columns present, a scheduled run's id is its fire id (a UUIDv7
    /// of the fire time), and its schedule name row is never deleted. Pure.
    ///
    /// Errors: a column that the origin needs is empty, or its step number is
    /// negative.
    pub(crate) fn origin(&self) -> Result<WorkflowRunOrigin, ContractBreach> {
        let lineage = &self.lineage;
        Ok(match self.origin {
            WorkflowOrigin::CallerStart => WorkflowRunOrigin::SentByCaller,
            WorkflowOrigin::ScheduleFire => WorkflowRunOrigin::ScheduledFire {
                schedule: self.needed("schedule name", self.schedule_name)?.to_owned(),
                fire_time: self.needed("fire time", uuid7_birth_at(self.run))?,
            },
            WorkflowOrigin::ChildStart => WorkflowRunOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(
                    self.needed("parent_workflow_run_id", self.parent_workflow_run_id)?,
                )),
                step: Some(self.step_number("parent_step_seq", lineage.parent_step_seq)?),
            },
            WorkflowOrigin::Rerun => WorkflowRunOrigin::RerunOf {
                source: self
                    .needed("rerun_of_workflow_run_id", lineage.rerun_of_workflow_run_id)?,
            },
            WorkflowOrigin::DurableStart => WorkflowRunOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(self.starter()?)),
                step: Some(self.step_number("started_by_step_seq", lineage.started_by_step_seq)?),
            },
            WorkflowOrigin::StartedByTaskRun => WorkflowRunOrigin::SentByRun {
                run: RunId::Task(TaskRunId::new(self.starter()?)),
                step: None,
            },
            WorkflowOrigin::EndHook => WorkflowRunOrigin::EndHookOf {
                run: self.needed("hook_of_workflow_run_id", lineage.hook_of_workflow_run_id)?,
                subject: match lineage.hook_of_step_seq {
                    Some(step) => HookSubject::StepEnd { step },
                    None => HookSubject::RunEnd,
                },
            },
        })
    }

    /// The run as the subject of a breach. Pure.
    fn run_text(&self) -> String {
        format!(
            "workflow run {} of origin {}",
            self.run,
            self.origin.as_str()
        )
    }

    /// The value of `column`, which the origin of the run needs. Pure.
    ///
    /// Errors: the column is empty.
    fn needed<T>(&self, column: &'static str, value: Option<T>) -> Result<T, ContractBreach> {
        value.ok_or_else(|| ContractBreach::fact_missing(self.run_text(), column))
    }

    /// The run that started this one (origins 5 and 7). Pure.
    fn starter(&self) -> Result<Uuid, ContractBreach> {
        self.needed(
            "started_by_workflow_run_id",
            self.lineage.started_by_workflow_run_id,
        )
    }

    /// The step number in `column`, which the origin of the run needs. Pure.
    ///
    /// Errors: the column is empty, or its number is negative.
    fn step_number(&self, column: &'static str, step: Option<i32>) -> Result<u32, ContractBreach> {
        let step = self.needed(column, step)?;
        u32::try_from(step)
            .map_err(|_negative| ContractBreach::outside_its_set(self.run_text(), column, step))
    }
}

const READ_ROOT_ORIGIN: &str = "durable_read_root_origin";

/// Reads the origin of the root run `root` of a run in the leaf `run_leaf`
/// of retention class `class`.
///
/// Errors: a failed statement; no root row, which breaks the rule that a
/// live run's root stays in its leaf, or a root row that breaks its CHECKs
/// ([`BrokerError::ReadContract`], which names the root).
pub(crate) async fn load_root_origin_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    run_leaf: &str,
    (root, class): (Uuid, i16),
    deadline: WorkDeadline,
) -> Result<WorkflowRunOrigin, BrokerError> {
    let sql = format!(
        "SELECT r.origin, r.parent_workflow_run_id, {LINEAGE_COLUMNS}, \
                (SELECT sn.name FROM perennial.perennial_schedule_names sn \
                 WHERE sn.schedule_name_id = r.schedule_name_id) AS schedule_name \
         FROM perennial.{run_leaf} r WHERE r.id = $1 AND r.retention_class_id = $2"
    );
    let rows = read_unnamed_on(
        conn,
        log,
        READ_ROOT_ORIGIN,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&root, &class],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        let subject = format!("the root run {root} of a live durable run");
        return Err(ContractBreach::row_missing(subject, format!("its leaf {run_leaf}")).into());
    };
    let code: i16 = get(&row, (READ_ROOT_ORIGIN, "origin"))?;
    let Some(origin) = WorkflowOrigin::from_db_code(code) else {
        let subject = format!("the root run {root}");
        return Err(ContractBreach::outside_its_set(subject, "origin", code).into());
    };
    let schedule_name: Option<String> = get(&row, (READ_ROOT_ORIGIN, "schedule_name"))?;
    let facts = OriginFacts {
        run: root,
        origin,
        schedule_name: schedule_name.as_deref(),
        parent_workflow_run_id: get(&row, (READ_ROOT_ORIGIN, "parent_workflow_run_id"))?,
        lineage: RunLineage::of_row(&row, READ_ROOT_ORIGIN)?,
    };
    Ok(facts.origin()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::identity::uuid7::mint_schedule_fire_id;

    fn facts(run: Uuid, origin: WorkflowOrigin, lineage: RunLineage) -> OriginFacts<'static> {
        OriginFacts {
            run,
            origin,
            schedule_name: Some("nightly"),
            parent_workflow_run_id: Some(Uuid::from_u128(1)),
            lineage,
        }
    }

    const NO_LINEAGE: RunLineage = RunLineage {
        parent_step_seq: None,
        started_by_workflow_run_id: None,
        started_by_step_seq: None,
        rerun_of_workflow_run_id: None,
        hook_of_workflow_run_id: None,
        hook_of_step_seq: None,
    };

    #[test]
    fn each_origin_reads_its_own_columns() {
        let fire_time = DateTime::from_timestamp(1_700_000_000, 0).expect("a time");
        let fired = mint_schedule_fire_id("nightly", fire_time);
        assert_eq!(
            facts(fired, WorkflowOrigin::ScheduleFire, NO_LINEAGE).origin(),
            Ok(WorkflowRunOrigin::ScheduledFire {
                schedule: "nightly".to_owned(),
                fire_time,
            })
        );
        let run = Uuid::from_u128(9);
        let child = RunLineage {
            parent_step_seq: Some(4),
            ..NO_LINEAGE
        };
        assert_eq!(
            facts(run, WorkflowOrigin::ChildStart, child).origin(),
            Ok(WorkflowRunOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(Uuid::from_u128(1))),
                step: Some(4)
            })
        );
        let started = RunLineage {
            started_by_workflow_run_id: Some(Uuid::from_u128(5)),
            started_by_step_seq: Some(2),
            ..NO_LINEAGE
        };
        assert_eq!(
            facts(run, WorkflowOrigin::DurableStart, started).origin(),
            Ok(WorkflowRunOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(Uuid::from_u128(5))),
                step: Some(2)
            })
        );
        let started_by_task = RunLineage {
            started_by_workflow_run_id: Some(Uuid::from_u128(8)),
            ..NO_LINEAGE
        };
        assert_eq!(
            facts(run, WorkflowOrigin::StartedByTaskRun, started_by_task).origin(),
            Ok(WorkflowRunOrigin::SentByRun {
                run: RunId::Task(TaskRunId::new(Uuid::from_u128(8))),
                step: None
            })
        );
        let rerun = RunLineage {
            rerun_of_workflow_run_id: Some(Uuid::from_u128(6)),
            ..NO_LINEAGE
        };
        assert_eq!(
            facts(run, WorkflowOrigin::Rerun, rerun).origin(),
            Ok(WorkflowRunOrigin::RerunOf {
                source: Uuid::from_u128(6)
            })
        );
        let hook = RunLineage {
            hook_of_workflow_run_id: Some(Uuid::from_u128(7)),
            hook_of_step_seq: Some(3),
            ..NO_LINEAGE
        };
        assert_eq!(
            facts(run, WorkflowOrigin::EndHook, hook).origin(),
            Ok(WorkflowRunOrigin::EndHookOf {
                run: Uuid::from_u128(7),
                subject: HookSubject::StepEnd { step: 3 }
            })
        );
        assert_eq!(
            facts(run, WorkflowOrigin::CallerStart, NO_LINEAGE).origin(),
            Ok(WorkflowRunOrigin::SentByCaller)
        );
    }

    /// A run row without the column that its origin needs, or with a step number
    /// that no step has, is refused with its run and its origin.
    #[test]
    fn a_run_row_that_breaks_the_shape_of_its_origin_is_refused_with_its_run() {
        let run = Uuid::from_u128(9);
        let negative = RunLineage {
            parent_step_seq: Some(-4),
            ..NO_LINEAGE
        };
        for (origin, lineage, what) in [
            (
                WorkflowOrigin::Rerun,
                NO_LINEAGE,
                "has no rerun_of_workflow_run_id",
            ),
            (
                WorkflowOrigin::ChildStart,
                negative,
                "has the parent_step_seq -4, outside its CHECK",
            ),
        ] {
            let refused = facts(run, origin, lineage)
                .origin()
                .expect_err("a broken origin");
            assert_eq!(
                refused.to_string(),
                format!("workflow run {run} of origin {} {what}", origin.as_str())
            );
        }
    }
}
