//! The recorded read of another run (step kind 11): its state or one
//! published value, read once in the frontier and recorded as a step written
//! ended. A replay reads the record and never reads the target again.
//!
//! The answer is the value (completed), or a recorded failure: the target is
//! gone, the run is of another definition than the caller's ref names, or the
//! value is not published. A workflow run target is read under its lock S.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::send_start::NewRecordedStep;
use super::{
    decode_record, encode_record, RecordedOutcome, RecordedRefusalCode, RecordedStepWrite,
    RECORDED_CALL_CHECKOUT,
};
use crate::broker::claims::{load_retention_classes_in, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_in, query_unnamed_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::catalog::{TaskRunStateCode, WorkflowRunState};
use crate::core::lifecycle::AttemptQueueState;
use crate::db::{IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use crate::worker::executor::protocol::WakeUpPhase;
use crate::workflow_engine::change_waiters::{
    read_change_fact_in_tx, ChangeMemberRefusal, MemberFactRead, ObservedFact, SeenToken,
    TaskRunLocation, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::frontier::{read_clock_and_limit_in, DurableContext};
use crate::workflow_engine::durable::observed_definitions::{
    require_observed_in, ObservedDefinition,
};
use crate::workflow_engine::durable::replay::{compute_durable_input_digest, ReplayDecision};
use crate::workflow_engine::durable::{DurableBodyError, DurableStepKind};
use crate::workflow_engine::signals::target_run::{
    read_target_run_facts_in, workflow_run_leaves_in, RunRowLock,
};
use crate::workflow_engine::signals::RunLockMode;

const TASK_READ: &str = "durable_recorded_read_task";

static LEAF_PRESENT: TypedStatement = TypedStatement::new(
    "durable_recorded_read_leaf_present",
    "SELECT to_regclass('horsies.' || $1) IS NOT NULL AS present",
    &[ParameterType::Text],
);

/// The run that a recorded read names, with the definition name of the caller's ref.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedReadTarget {
    WorkflowRun {
        run: WorkflowRunLocation,
        workflow_name: String,
    },
    TaskRun {
        run: TaskRunLocation,
        task_name: String,
    },
}

impl RecordedReadTarget {
    fn id(&self) -> Uuid {
        match self {
            Self::WorkflowRun { run, .. } => run.workflow_run_id,
            Self::TaskRun { run, .. } => run.task_run_id,
        }
    }

    /// The definition that the caller's ref names.
    fn observed_definition(&self) -> ObservedDefinition<'_> {
        match self {
            Self::WorkflowRun { workflow_name, .. } => ObservedDefinition::Workflow {
                name: workflow_name,
            },
            Self::TaskRun { task_name, .. } => ObservedDefinition::Task { name: task_name },
        }
    }
}

/// What a recorded read reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedReadWhat {
    State,
    /// One published value, by its registered name id.
    PublishedValue {
        value_name_id: i32,
    },
}

/// A recorded read that the target refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[expect(
    clippy::enum_variant_names,
    reason = "the variants carry the refusal names of the API: RunNotFound, RunDroppedByRetention, RunOfAnotherDefinition"
)]
pub enum RecordedReadRefusal {
    RunNotFound,
    /// No row, and the id range of the run is open: a start may still commit.
    RunNotFoundMayStillCommit,
    RunDroppedByRetention,
    /// The run is a run of another definition than the caller's ref names.
    RunOfAnotherDefinition,
}

/// The recorded answer of a read. Stored values stay in their stored form;
/// `codec_root` names their codec context (a task run is its own root).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedRead {
    WorkflowState {
        state: WorkflowRunState,
    },
    TaskState {
        state: TaskRunStateCode,
    },
    WorkflowPublished {
        step_seq: i32,
        stored_value: Vec<u8>,
        codec_root: Uuid,
    },
    TaskPublished {
        publish_count: i32,
        stored_value: Vec<u8>,
    },
    /// The run has published no value of this name.
    NotPublished,
    Refused(RecordedReadRefusal),
}

impl RecordedRead {
    /// How the step ends: completed with a value or a state; failed otherwise.
    fn outcome(&self) -> Result<RecordedOutcome, DurableBodyError> {
        let code = match self {
            Self::WorkflowState { .. }
            | Self::TaskState { .. }
            | Self::WorkflowPublished { .. }
            | Self::TaskPublished { .. } => {
                return Ok(RecordedOutcome::Completed(encode_record(self)?))
            }
            Self::NotPublished => RecordedRefusalCode::ValueNotPublished,
            Self::Refused(RecordedReadRefusal::RunNotFound) => RecordedRefusalCode::RunNotFound,
            Self::Refused(RecordedReadRefusal::RunNotFoundMayStillCommit) => {
                RecordedRefusalCode::RunNotFoundMayStillCommit
            }
            Self::Refused(RecordedReadRefusal::RunDroppedByRetention) => {
                RecordedRefusalCode::RunDroppedByRetention
            }
            Self::Refused(RecordedReadRefusal::RunOfAnotherDefinition) => {
                RecordedRefusalCode::RunOfAnotherDefinition
            }
        };
        Ok(RecordedOutcome::Refused {
            code,
            detail: encode_record(self)?,
        })
    }
}

#[derive(Serialize)]
struct ReadDigestForm<'a> {
    target: Uuid,
    definition: &'a str,
    what: RecordedReadWhat,
}

fn read_digest(
    target: &RecordedReadTarget,
    what: RecordedReadWhat,
) -> Result<Uuid, DurableBodyError> {
    let definition = match target {
        RecordedReadTarget::WorkflowRun { workflow_name, .. } => workflow_name.as_str(),
        RecordedReadTarget::TaskRun { task_name, .. } => task_name.as_str(),
    };
    let form = ReadDigestForm {
        target: target.id(),
        definition,
        what,
    };
    Ok(compute_durable_input_digest(
        DurableStepKind::RecordedRead,
        "read",
        &encode_record(&form)?,
    ))
}

impl DurableContext {
    /// Reads the state or one published value of another run as a recorded
    /// call (step kind 11).
    pub async fn read_other_run(
        &mut self,
        target: RecordedReadTarget,
        what: RecordedReadWhat,
    ) -> Result<RecordedRead, DurableBodyError> {
        let target_text = target.id().to_string();
        let digest = read_digest(&target, what)?;
        let step_seq = match self
            .recorded_call(DurableStepKind::RecordedRead, &target_text, digest)
            .await?
        {
            ReplayDecision::Replayed(row) => {
                return decode_record(row.step_seq, &self.replayed_record(&row)?)
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let step = NewRecordedStep {
            step_seq,
            kind: DurableStepKind::RecordedRead,
            input_digest: digest,
            target_text,
        };
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &RECORDED_CALL_CHECKOUT, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        let shared: Vec<(Uuid, RunLockMode)> = match &target {
            RecordedReadTarget::WorkflowRun { run, .. } => {
                vec![(run.workflow_run_id, RunLockMode::Shared)]
            }
            RecordedReadTarget::TaskRun { .. } => Vec::new(),
        };
        let _run = self
            .fence_with_run_locks(&mut tx, &shared, deadline)
            .await?;
        let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;
        require_observed_in(
            &mut tx,
            self.log,
            self.version_meta.workflow_version_id,
            step.step_seq,
            target.observed_definition(),
            deadline,
        )
        .await?;
        let recorded = match &target {
            RecordedReadTarget::WorkflowRun { run, workflow_name } => {
                read_workflow_run(&mut tx, self.log, *run, workflow_name, what, deadline).await?
            }
            RecordedReadTarget::TaskRun { run, task_name } => {
                read_task_run(&mut tx, self.log, *run, task_name, what, deadline).await?
            }
        };
        let write = RecordedStepWrite {
            step_seq: step.step_seq,
            kind: step.kind,
            task_run_id: None,
            target_workflow_run_id: None,
            input_digest: step.input_digest,
            target_text: step.target_text,
            now: db_now,
            outcome: recorded.outcome()?,
        };
        self.finish_recorded_call(tx, write, deadline).await?;
        Ok(recorded)
    }
}

/// The recorded refusal of a target that has no row: the state of the id
/// range that covers the id decides it.
async fn absent_target(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    absent_id: (Uuid, i16),
    leaf: LeafPresence,
    deadline: WorkDeadline,
) -> Result<RecordedRead, DurableBodyError> {
    let reason = classify_absent_run_in(tx, log, absent_id, leaf, deadline).await?;
    Ok(RecordedRead::Refused(match reason {
        WorkflowAbsenceReason::RunNotFound => RecordedReadRefusal::RunNotFound,
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            RecordedReadRefusal::RunNotFoundMayStillCommit
        }
        WorkflowAbsenceReason::RunDroppedByRetention => RecordedReadRefusal::RunDroppedByRetention,
    }))
}

async fn read_workflow_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    workflow_name: &str,
    what: RecordedReadWhat,
    deadline: WorkDeadline,
) -> Result<RecordedRead, DurableBodyError> {
    let absent_id = (run.workflow_run_id, run.retention_class_id);
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return absent_target(tx, log, absent_id, LeafPresence::Missing, deadline).await;
    };
    let facts =
        read_target_run_facts_in(tx, log, &leaves, run, RunRowLock::NoRowLock, deadline).await?;
    let Some(facts) = facts else {
        return absent_target(tx, log, absent_id, LeafPresence::Present, deadline).await;
    };
    if facts.workflow_name != workflow_name {
        return Ok(RecordedRead::Refused(
            RecordedReadRefusal::RunOfAnotherDefinition,
        ));
    }
    let value_name_id = match what {
        RecordedReadWhat::State => return Ok(RecordedRead::WorkflowState { state: facts.state }),
        RecordedReadWhat::PublishedValue { value_name_id } => value_name_id,
    };
    let watched = WatchedFact::WorkflowRun {
        run,
        fact: WorkflowRunFact::PublishedValue { value_name_id },
    };
    let read = read_change_fact_in_tx(tx, log, watched, SeenToken::NotSeenYet, deadline).await?;
    published_read(read)
}

/// A workflow run's published value, from the change fact read with no token.
fn published_read(read: MemberFactRead) -> Result<RecordedRead, DurableBodyError> {
    match read {
        MemberFactRead::Changed(ObservedFact::WorkflowPublished {
            step_seq,
            publish_count: _,
            stored_value,
            codec_root,
        }) => Ok(RecordedRead::WorkflowPublished {
            step_seq,
            stored_value,
            codec_root,
        }),
        MemberFactRead::Unchanged(_) => Ok(RecordedRead::NotPublished),
        MemberFactRead::Refused(ChangeMemberRefusal::RunNotFound) => {
            Ok(RecordedRead::Refused(RecordedReadRefusal::RunNotFound))
        }
        MemberFactRead::Refused(ChangeMemberRefusal::RunDroppedByRetention) => Ok(
            RecordedRead::Refused(RecordedReadRefusal::RunDroppedByRetention),
        ),
        MemberFactRead::Refused(ChangeMemberRefusal::RunNotFoundMayStillCommit) => Ok(
            RecordedRead::Refused(RecordedReadRefusal::RunNotFoundMayStillCommit),
        ),
        other @ (MemberFactRead::Changed(
            ObservedFact::WorkflowEnded { .. }
            | ObservedFact::WorkflowState { .. }
            | ObservedFact::TaskEnded { .. }
            | ObservedFact::TaskPublished { .. },
        )
        | MemberFactRead::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp)) => panic!(
            "a published value read of a workflow run answered {other:?}, which that read never \
             answers"
        ),
    }
}

/// The leaf tables of one task run's facts; `None`: its leaves are gone.
struct TaskLeaves {
    runs: String,
    ends: String,
    published: String,
}

async fn task_leaves_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: TaskRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<TaskLeaves>, BrokerError> {
    let class_id = run.retention_class_id;
    let classes = load_retention_classes_in(tx, log, &[class_id], deadline).await?;
    let Some(&meta) = classes.get(&class_id) else {
        return Ok(None);
    };
    let leaf = |table: &str| retention_leaf_name(table, run.task_run_id, class_id, meta);
    let leaves = TaskLeaves {
        runs: leaf("horsies_task_runs")?,
        ends: leaf("horsies_task_run_ends")?,
        published: leaf("horsies_task_run_published_values")?,
    };
    let rows = query_in(
        tx,
        log,
        &LEAF_PRESENT.bind().value(&leaves.runs).finish(),
        deadline,
    )
    .await?;
    let present = match first_row(rows) {
        Some(row) => column::<bool>(&row, &LEAF_PRESENT, "present")?,
        None => false,
    };
    Ok(present.then_some(leaves))
}

async fn read_task_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: TaskRunLocation,
    task_name: &str,
    what: RecordedReadWhat,
    deadline: WorkDeadline,
) -> Result<RecordedRead, DurableBodyError> {
    let absent_id = (run.task_run_id, run.retention_class_id);
    let Some(leaves) = task_leaves_in(tx, log, run, deadline).await? else {
        return absent_target(tx, log, absent_id, LeafPresence::Missing, deadline).await;
    };
    let sql = format!(
        "SELECT tn.name AS task_name, q.state AS entry_state, e.outcome AS end_outcome \
         FROM horsies.{runs} t \
         JOIN horsies.horsies_task_names tn ON tn.task_name_id = t.task_name_id \
         LEFT JOIN horsies.horsies_attempt_queue q ON q.task_run_id = t.id \
         LEFT JOIN horsies.{ends} e ON e.task_run_id = t.id AND e.retention_class_id = t.retention_class_id \
         WHERE t.id = $1 AND t.retention_class_id = $2",
        runs = leaves.runs,
        ends = leaves.ends
    );
    let rows = query_unnamed_in(
        tx,
        log,
        TASK_READ,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.task_run_id, &run.retention_class_id],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return absent_target(tx, log, absent_id, LeafPresence::Present, deadline).await;
    };
    if task_value::<String>(&row, "task_name")? != task_name {
        return Ok(RecordedRead::Refused(
            RecordedReadRefusal::RunOfAnotherDefinition,
        ));
    }
    match what {
        RecordedReadWhat::State => Ok(RecordedRead::TaskState {
            state: task_state(
                task_value(&row, "entry_state")?,
                task_value(&row, "end_outcome")?,
            )?,
        }),
        RecordedReadWhat::PublishedValue { value_name_id } => {
            read_task_published(tx, log, &leaves, run, value_name_id, deadline).await
        }
    }
}

/// The public state of a task run from its entry and its end row.
fn task_state(
    entry_state: Option<i16>,
    end_outcome: Option<i16>,
) -> Result<TaskRunStateCode, BrokerError> {
    if end_outcome.is_some() {
        return Ok(TaskRunStateCode::Ended);
    }
    let Some(code) = entry_state else {
        return Ok(TaskRunStateCode::Waiting);
    };
    let state = AttemptQueueState::from_db_code(code).ok_or_else(|| {
        BrokerError::HistoryReadContract(format!("attempt entry state {code} is unknown"))
    })?;
    Ok(match state {
        AttemptQueueState::Waiting
        | AttemptQueueState::WaitsForLimitPlace
        | AttemptQueueState::ArrivesWhenDue => TaskRunStateCode::Waiting,
        AttemptQueueState::Claimed => TaskRunStateCode::Claimed,
        AttemptQueueState::Begun => TaskRunStateCode::Running,
        AttemptQueueState::Parked => TaskRunStateCode::WaitsForWorkflowRun,
        AttemptQueueState::StopRequested => TaskRunStateCode::Cancelling,
    })
}

async fn read_task_published(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &TaskLeaves,
    run: TaskRunLocation,
    value_name_id: i32,
    deadline: WorkDeadline,
) -> Result<RecordedRead, DurableBodyError> {
    let sql = format!(
        "SELECT publish_count, value FROM horsies.{} \
         WHERE task_run_id = $1 AND value_name_id = $2 AND retention_class_id = $3",
        leaves.published
    );
    let rows = query_unnamed_in(
        tx,
        log,
        TASK_READ,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[&run.task_run_id, &value_name_id, &run.retention_class_id],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Ok(RecordedRead::NotPublished);
    };
    Ok(RecordedRead::TaskPublished {
        publish_count: task_value(&row, "publish_count")?,
        stored_value: task_value(&row, "value")?,
    })
}

fn task_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name)
        .map_err(|cause| RowDecodeError::Column {
            statement: TASK_READ,
            column: name,
            cause,
        })
        .map_err(BrokerError::from)
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn a_task_state_is_ended_with_an_end_row_and_follows_the_entry_otherwise() {
        assert_eq!(
            task_state(Some(3), Some(1)).expect("ended"),
            TaskRunStateCode::Ended
        );
        assert_eq!(
            task_state(Some(3), None).expect("begun"),
            TaskRunStateCode::Running
        );
        assert_eq!(
            task_state(Some(4), None).expect("parked"),
            TaskRunStateCode::WaitsForWorkflowRun
        );
        assert_eq!(
            task_state(Some(7), None).expect("arrives"),
            TaskRunStateCode::Waiting
        );
        assert_eq!(
            task_state(None, None).expect("no entry"),
            TaskRunStateCode::Waiting
        );
        assert!(task_state(Some(9), None).is_err());
    }
}
