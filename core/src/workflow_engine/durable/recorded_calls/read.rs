//! The recorded read of another run (step kind 11): its full public state or
//! one published value, read once in the frontier and recorded as a step
//! written ended (`HJR1` binary-framed envelope). A replay reads the record
//! and never reads the target again.
//!
//! The answer is the value (completed), or a recorded failure: the target is
//! gone, the run is of another definition than the caller's ref names, or the
//! value is not published. A workflow run target is read under its lock S. A
//! task run has no lock that holds back its purge: the definition of the run
//! and its published value come from one statement, and its state is read as
//! [`read_stored_task_run_state_in_tx`] says.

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
    encode_record, locate_task_target_in, locate_workflow_target_in, LocatedTaskTarget,
    LocatedWorkflowTarget, RecordedOutcome, RecordedRefusalCode, RecordedStepWrite, TaskRunTarget,
    WorkflowRunTarget, RECORDED_CALL_CHECKOUT,
};
use crate::broker::claims::{load_retention_classes_in, retention_leaf_name, RetentionClassMeta};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, first_row, query_unnamed_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::{read_stored_task_run_state_in_tx, tree_root_in};
use crate::broker::value_tree_root::TaskRunTreeFacts;
use crate::broker::workflow_reads::{
    classify_absent_run_in, hold_leaf_in, read_stored_workflow_run_state_in_tx, LeafPresence,
    WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::core::value_codec::{CodecRole, CodecRoot};
use crate::db::{IsolationLevel, ParameterType, Row, Transaction, WorkDeadline};
use crate::operations::reads::public_state::{PublicTaskRunState, PublicWorkflowRunState};
use crate::refusal::RegisteredName;
use crate::worker::executor::protocol::WakeUpPhase;
use crate::workflow_engine::change_waiters::{
    read_change_fact_in_tx, ChangeMemberRefusal, MemberFactRead, SeenToken, TaskRunLocation,
    WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::frontier::DurableContext;
use crate::workflow_engine::durable::journal_state::{StoredObservedFact, StoredRecordedRead};
use crate::workflow_engine::durable::observed_definitions::{
    require_observed_in, ObservedDefinition,
};
use crate::workflow_engine::durable::registry_cache::ValueNameOwner;
use crate::workflow_engine::durable::replay::{compute_durable_input_digest, ReplayDecision};
use crate::workflow_engine::durable::{DurableBodyError, DurableStepKind, InvalidDurableCall};
use crate::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use crate::workflow_engine::quarantine::{QuarantineDetail, UnreadableRecord};
use crate::workflow_engine::signals::target_run::{
    read_target_run_facts_in, workflow_run_leaves_in, RunRowLock,
};
use crate::workflow_engine::signals::RunLockMode;

const TASK_READ: &str = "durable_recorded_read_task";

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

/// A recorded read target whose retention class may be `not_known`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedReadTargetRequest {
    WorkflowRun {
        run: WorkflowRunTarget,
        workflow_name: String,
    },
    TaskRun {
        run: TaskRunTarget,
        task_name: String,
    },
}

impl From<RecordedReadTarget> for RecordedReadTargetRequest {
    fn from(target: RecordedReadTarget) -> Self {
        match target {
            RecordedReadTarget::WorkflowRun { run, workflow_name } => Self::WorkflowRun {
                run: WorkflowRunTarget::Known(run),
                workflow_name,
            },
            RecordedReadTarget::TaskRun { run, task_name } => Self::TaskRun {
                run: TaskRunTarget::Known(run),
                task_name,
            },
        }
    }
}

impl RecordedReadTargetRequest {
    fn id(&self) -> Uuid {
        match self {
            Self::WorkflowRun { run, .. } => run.workflow_run_id(),
            Self::TaskRun { run, .. } => run.task_run_id(),
        }
    }

    fn observed_definition(&self) -> ObservedDefinition<'_> {
        match self {
            Self::WorkflowRun { workflow_name, .. } => ObservedDefinition::Workflow {
                name: workflow_name,
            },
            Self::TaskRun { task_name, .. } => ObservedDefinition::Task { name: task_name },
        }
    }

    fn definition_name(&self) -> &str {
        match self {
            Self::WorkflowRun { workflow_name, .. } => workflow_name.as_str(),
            Self::TaskRun { task_name, .. } => task_name.as_str(),
        }
    }

    /// The definition that registers the published values of the target.
    fn value_name_owner(&self) -> ValueNameOwner {
        match self {
            Self::WorkflowRun { workflow_name, .. } => {
                ValueNameOwner::Workflow(workflow_name.clone())
            }
            Self::TaskRun { task_name, .. } => ValueNameOwner::Task(task_name.clone()),
        }
    }
}

/// What a recorded read reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum RecordedReadWhat {
    State,
    /// One published value, by its name. The digest of the call holds the name
    /// and not its registered id, so it is the same before and after a deploy
    /// that registers the name.
    PublishedValue {
        value_name: String,
    },
}

/// What a read reads, as the registry of the database knows it.
#[derive(Debug, Clone, Copy)]
enum RegisteredFact<'a> {
    State,
    PublishedValue {
        value_name_id: i32,
    },
    /// The definition that the caller's ref names registers no value of this
    /// name.
    ValueNotDeclared {
        value_name: &'a str,
    },
}

/// What a read reads of its target.
#[derive(Debug, Clone, Copy)]
enum ReadFact {
    State,
    PublishedValue { value_name_id: i32 },
}

/// A recorded read that the target refuses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedReadRefusal {
    RunNotFound,
    /// No row, and the id range of the run is open: a start may still commit.
    RunNotFoundMayStillCommit,
    RunDroppedByRetention,
    /// The run is a run of another definition than the caller's ref names;
    /// `found` is the definition that the run has.
    RunOfAnotherDefinition {
        found: RegisteredName,
    },
}

/// The recorded answer of a read. State reads return the full public state;
/// published values stay in their stored form with their codec root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedRead {
    WorkflowState {
        state: Box<PublicWorkflowRunState>,
    },
    TaskState {
        state: Box<PublicTaskRunState>,
    },
    WorkflowPublished {
        step_seq: i32,
        stored_value: Vec<u8>,
        /// The role that `stored_value` was encoded under: the kind of the step that published it decides it.
        codec_role: CodecRole,
        codec_root: Uuid,
    },
    TaskPublished {
        publish_count: i32,
        stored_value: Vec<u8>,
        /// The root of the tree of the task run, which can be another run.
        codec_root: CodecRoot,
    },
    /// The run has published no value of this name.
    NotPublished,
    Refused(RecordedReadRefusal),
}

fn stored_read_outcome(stored: &StoredRecordedRead) -> Result<RecordedOutcome, DurableBodyError> {
    let encoded = stored
        .encode()
        .map_err(|cause| ContractBreach::does_not_encode("the record of a read", cause))?;
    let code = match stored {
        StoredRecordedRead::WorkflowState { .. }
        | StoredRecordedRead::TaskState { .. }
        | StoredRecordedRead::WorkflowPublished { .. }
        | StoredRecordedRead::TaskPublished { .. } => {
            return Ok(RecordedOutcome::Completed(encoded))
        }
        StoredRecordedRead::NotPublished => RecordedRefusalCode::ValueNotPublished,
        StoredRecordedRead::ValueNotDeclared { .. } => RecordedRefusalCode::ValueNotDeclared,
        StoredRecordedRead::Refused(RecordedReadRefusal::RunNotFound) => {
            RecordedRefusalCode::RunNotFound
        }
        StoredRecordedRead::Refused(RecordedReadRefusal::RunNotFoundMayStillCommit) => {
            RecordedRefusalCode::RunNotFoundMayStillCommit
        }
        StoredRecordedRead::Refused(RecordedReadRefusal::RunDroppedByRetention) => {
            RecordedRefusalCode::RunDroppedByRetention
        }
        StoredRecordedRead::Refused(RecordedReadRefusal::RunOfAnotherDefinition { .. }) => {
            RecordedRefusalCode::RunOfAnotherDefinition
        }
    };
    Ok(RecordedOutcome::Refused {
        code,
        detail: encoded,
    })
}

/// The refusal of a read of a run whose definition is `found`.
///
/// Errors: a stored name that is no registered name is a broken contract of
/// the history read.
fn another_definition(found: &str) -> Result<StoredRecordedRead, DurableBodyError> {
    let found = RegisteredName::new(found.to_owned()).map_err(|cause| {
        ContractBreach::does_not_decode(
            format!("the stored definition name {found:?} of a read target"),
            cause,
        )
    })?;
    Ok(StoredRecordedRead::Refused(
        RecordedReadRefusal::RunOfAnotherDefinition { found },
    ))
}

fn unreadable_recorded_read(step_seq: i32, detail: &str) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
        UnreadableRecord::RecordedCall,
        &format!("recorded read step {step_seq}: {detail}"),
    ))
}

#[derive(Serialize)]
struct ReadDigestForm<'a> {
    target: Uuid,
    definition: &'a str,
    what: &'a RecordedReadWhat,
}

impl DurableContext {
    /// What the body gets for the recorded read `stored` of the step `step_seq`.
    ///
    /// Errors: [`InvalidDurableCall::PublishedValueNotDeclared`] for the
    /// recorded refusal of a value name; a record that does not read.
    fn answer_of_read(
        &self,
        step_seq: i32,
        target: &RecordedReadTargetRequest,
        stored: &StoredRecordedRead,
    ) -> Result<RecordedRead, DurableBodyError> {
        if let StoredRecordedRead::ValueNotDeclared { value_name } = stored {
            return Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::PublishedValueNotDeclared {
                    name: value_name.clone(),
                    workflow: target.definition_name().to_owned(),
                },
            ));
        }
        stored
            .decode_public(Some(self.codec.as_ref()))
            .map_err(|detail| unreadable_recorded_read(step_seq, &detail))
    }

    /// Looks `what` up in the registry. It uses a connection of its own, so it
    /// comes before the transaction of the step.
    async fn registered_fact<'a>(
        &self,
        target: &RecordedReadTargetRequest,
        what: &'a RecordedReadWhat,
    ) -> Result<RegisteredFact<'a>, DurableBodyError> {
        let value_name = match what {
            RecordedReadWhat::State => return Ok(RegisteredFact::State),
            RecordedReadWhat::PublishedValue { value_name } => value_name,
        };
        let owner = target.value_name_owner();
        let found = self
            .registry_cache
            .resolve_value_name_id(&self.pool, self.log, &owner, value_name)
            .await?;
        Ok(match found {
            Some(value_name_id) => RegisteredFact::PublishedValue { value_name_id },
            None => RegisteredFact::ValueNotDeclared { value_name },
        })
    }

    /// Reads the full public state or one published value of another run as a
    /// recorded call (step kind 11).
    pub async fn read_other_run(
        &mut self,
        target: RecordedReadTarget,
        what: RecordedReadWhat,
    ) -> Result<RecordedRead, DurableBodyError> {
        self.read_other_run_at_target(target.into(), what).await
    }

    /// Reads another run whose retention class may be `not_known`.
    /// Checks replay before locating the target; an absent target is a recorded answer.
    ///
    /// Errors: [`InvalidDurableCall::PublishedValueNotDeclared`] for a value
    /// name that the definition of the ref does not register. The step records
    /// that refusal, so a replay gives it again, also after a deploy that
    /// registers the name.
    pub async fn read_other_run_at_target(
        &mut self,
        target: RecordedReadTargetRequest,
        what: RecordedReadWhat,
    ) -> Result<RecordedRead, DurableBodyError> {
        let target_text = target.id().to_string();
        let digest = read_request_digest(&target, &what)?;
        let step_seq = match self
            .recorded_call(DurableStepKind::RecordedRead, &target_text, digest)
            .await?
        {
            ReplayDecision::Replayed(row) => {
                let stored = StoredRecordedRead::decode(&self.replayed_record(&row)?)
                    .map_err(|detail| unreadable_recorded_read(row.step_seq, &detail))?;
                return self.answer_of_read(row.step_seq, &target, &stored);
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
        let fact = self.registered_fact(&target, &what).await?;
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &RECORDED_CALL_CHECKOUT, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        let shared: Vec<(Uuid, RunLockMode)> = match &target {
            RecordedReadTargetRequest::WorkflowRun { run, .. } => {
                vec![(run.workflow_run_id(), RunLockMode::Shared)]
            }
            RecordedReadTargetRequest::TaskRun { .. } => Vec::new(),
        };
        let _run = self
            .fence_resolving_with_run_locks(&mut tx, &shared, deadline)
            .await?;
        let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
        require_observed_in(
            &mut tx,
            self.log,
            self.version_meta.workflow_version_id,
            step.step_seq,
            target.observed_definition(),
            deadline,
        )
        .await?;
        let stored = locate_and_read_target(&mut tx, self.log, &target, fact, deadline).await?;
        let write = RecordedStepWrite {
            step_seq: step.step_seq,
            kind: step.kind,
            task_run_id: None,
            target_workflow_run_id: None,
            input_digest: step.input_digest,
            target_text: step.target_text,
            now: db_now,
            outcome: stored_read_outcome(&stored)?,
        };
        self.finish_recorded_call(tx, write, super::NoticesOfCall::NoneOwed, deadline)
            .await?;
        self.answer_of_read(step.step_seq, &target, &stored)
    }
}

async fn locate_and_read_target(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    target: &RecordedReadTargetRequest,
    fact: RegisteredFact<'_>,
    deadline: WorkDeadline,
) -> Result<StoredRecordedRead, DurableBodyError> {
    let fact = match fact {
        RegisteredFact::State => ReadFact::State,
        RegisteredFact::PublishedValue { value_name_id } => {
            ReadFact::PublishedValue { value_name_id }
        }
        RegisteredFact::ValueNotDeclared { value_name } => {
            return Ok(StoredRecordedRead::ValueNotDeclared {
                value_name: value_name.to_owned(),
            })
        }
    };
    match target {
        RecordedReadTargetRequest::WorkflowRun { run, workflow_name } => {
            match locate_workflow_target_in(tx, log, *run, deadline).await? {
                LocatedWorkflowTarget::NotFoundAnywhere(reason) => Ok(StoredRecordedRead::Refused(
                    read_refusal_of_workflow_absence(reason),
                )),
                LocatedWorkflowTarget::Located(loc) => {
                    read_workflow_run(tx, log, loc, workflow_name, fact, deadline).await
                }
            }
        }
        RecordedReadTargetRequest::TaskRun { run, task_name } => {
            match locate_task_target_in(tx, log, *run, deadline).await? {
                LocatedTaskTarget::NotFoundAnywhere(reason) => Ok(StoredRecordedRead::Refused(
                    read_refusal_of_task_absence(reason),
                )),
                LocatedTaskTarget::Located(loc) => {
                    read_task_run(tx, log, loc, task_name, fact, deadline).await
                }
            }
        }
    }
}

fn read_refusal_of_workflow_absence(reason: WorkflowAbsenceReason) -> RecordedReadRefusal {
    match reason {
        WorkflowAbsenceReason::RunNotFound => RecordedReadRefusal::RunNotFound,
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            RecordedReadRefusal::RunNotFoundMayStillCommit
        }
        WorkflowAbsenceReason::RunDroppedByRetention => RecordedReadRefusal::RunDroppedByRetention,
    }
}

fn read_refusal_of_task_absence(
    reason: crate::core::history::reads::TaskAbsenceReason,
) -> RecordedReadRefusal {
    use crate::core::history::reads::TaskAbsenceReason;
    match reason {
        TaskAbsenceReason::RunNotFound => RecordedReadRefusal::RunNotFound,
        TaskAbsenceReason::RunNotFoundMayStillCommit => {
            RecordedReadRefusal::RunNotFoundMayStillCommit
        }
        TaskAbsenceReason::RunDroppedByRetention => RecordedReadRefusal::RunDroppedByRetention,
    }
}

fn read_request_digest(
    target: &RecordedReadTargetRequest,
    what: &RecordedReadWhat,
) -> Result<Uuid, DurableBodyError> {
    let form = ReadDigestForm {
        target: target.id(),
        definition: target.definition_name(),
        what,
    };
    Ok(compute_durable_input_digest(
        DurableStepKind::RecordedRead,
        "read",
        &encode_record(&form)?,
    ))
}

/// The recorded refusal of a target that has no row: the state of the id
/// range that covers the id decides it.
async fn absent_target(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    absent_id: (Uuid, i16),
    leaf: LeafPresence,
    deadline: WorkDeadline,
) -> Result<StoredRecordedRead, DurableBodyError> {
    let reason = classify_absent_run_in(tx, log, absent_id, leaf, deadline).await?;
    Ok(StoredRecordedRead::Refused(match reason {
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
    fact: ReadFact,
    deadline: WorkDeadline,
) -> Result<StoredRecordedRead, DurableBodyError> {
    let absent_id = (run.workflow_run_id, run.retention_class_id);
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return absent_target(tx, log, absent_id, LeafPresence::Missing, deadline).await;
    };
    let value_name_id = match fact {
        ReadFact::State => {
            let read =
                read_stored_workflow_run_state_in_tx(tx, log, &leaves, run, deadline).await?;
            let Some((stored, _)) = read else {
                return absent_target(tx, log, absent_id, LeafPresence::Present, deadline).await;
            };
            if stored.run.workflow_name != workflow_name {
                return another_definition(&stored.run.workflow_name);
            }
            return Ok(StoredRecordedRead::WorkflowState {
                state: Box::new(stored),
            });
        }
        ReadFact::PublishedValue { value_name_id } => value_name_id,
    };
    let facts =
        read_target_run_facts_in(tx, log, &leaves, run, RunRowLock::NoRowLock, deadline).await?;
    let Some(facts) = facts else {
        return absent_target(tx, log, absent_id, LeafPresence::Present, deadline).await;
    };
    if facts.workflow_name != workflow_name {
        return another_definition(&facts.workflow_name);
    }
    let watched = WatchedFact::WorkflowRun {
        run,
        fact: WorkflowRunFact::PublishedValue { value_name_id },
    };
    let read = read_change_fact_in_tx(tx, log, watched, SeenToken::NotSeenYet, deadline).await?;
    published_read(read)
}

/// A workflow run's published value, from the change fact read with no token.
fn published_read(read: MemberFactRead) -> Result<StoredRecordedRead, DurableBodyError> {
    match read {
        MemberFactRead::Changed(StoredObservedFact::WorkflowPublished {
            step_seq,
            publish_count: _,
            value_name_id: _,
            stored_value,
            codec_role,
            codec_root,
        }) => Ok(StoredRecordedRead::WorkflowPublished {
            step_seq,
            stored_value,
            codec_role,
            codec_root,
        }),
        MemberFactRead::Unchanged(_) => Ok(StoredRecordedRead::NotPublished),
        MemberFactRead::Refused(ChangeMemberRefusal::RunNotFound) => Ok(
            StoredRecordedRead::Refused(RecordedReadRefusal::RunNotFound),
        ),
        MemberFactRead::Refused(ChangeMemberRefusal::RunDroppedByRetention) => Ok(
            StoredRecordedRead::Refused(RecordedReadRefusal::RunDroppedByRetention),
        ),
        MemberFactRead::Refused(ChangeMemberRefusal::RunNotFoundMayStillCommit) => Ok(
            StoredRecordedRead::Refused(RecordedReadRefusal::RunNotFoundMayStillCommit),
        ),
        other @ (MemberFactRead::Changed(
            StoredObservedFact::WorkflowEnded { .. }
            | StoredObservedFact::WorkflowState { .. }
            | StoredObservedFact::TaskEnded { .. }
            | StoredObservedFact::TaskPublished { .. },
        )
        | MemberFactRead::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp)) => panic!(
            "a published value read of a workflow run answered {other:?}, which that read never \
             answers"
        ),
    }
}

/// The leaf tables of one task run's facts.
struct TaskLeaves {
    meta: RetentionClassMeta,
    runs: String,
    published: String,
}

/// The leaves of the task run `run`, whose run leaf `tx` holds from here on
/// ([`hold_leaf_in`]): no later read of `tx` finds one of them gone. `None`:
/// its class is not registered or its run leaf does not exist.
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
        meta,
        runs: leaf("horsies_task_runs")?,
        published: leaf("horsies_task_run_published_values")?,
    };
    match hold_leaf_in(tx, log, &leaves.runs, deadline).await? {
        LeafPresence::Present => Ok(Some(leaves)),
        LeafPresence::Missing => Ok(None),
    }
}

async fn read_task_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: TaskRunLocation,
    task_name: &str,
    fact: ReadFact,
    deadline: WorkDeadline,
) -> Result<StoredRecordedRead, DurableBodyError> {
    let absent_id = (run.task_run_id, run.retention_class_id);
    let Some(leaves) = task_leaves_in(tx, log, run, deadline).await? else {
        return absent_target(tx, log, absent_id, LeafPresence::Missing, deadline).await;
    };
    match fact {
        ReadFact::State => {
            let Some(stored) =
                read_stored_task_run_state_in_tx(tx, log, run, leaves.meta, deadline).await?
            else {
                return absent_target(tx, log, absent_id, LeafPresence::Present, deadline).await;
            };
            if stored.run.task_name != task_name {
                return another_definition(&stored.run.task_name);
            }
            Ok(StoredRecordedRead::TaskState {
                state: Box::new(stored),
            })
        }
        ReadFact::PublishedValue { value_name_id } => {
            let rows = query_unnamed_in(
                tx,
                log,
                TASK_READ,
                &task_published_sql(&leaves),
                &[
                    ParameterType::Uuid,
                    ParameterType::Int2,
                    ParameterType::Int4,
                ],
                &[&run.task_run_id, &run.retention_class_id, &value_name_id],
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
            let Some(row) = first_row(rows) else {
                return absent_target(tx, log, absent_id, LeafPresence::Present, deadline).await;
            };
            let found = task_value::<String>(&row, "task_name")?;
            if found != task_name {
                return another_definition(&found);
            }
            let Some((publish_count, stored_value)) = published_of_task_row(&row)? else {
                return Ok(StoredRecordedRead::NotPublished);
            };
            let (id, class_id) = absent_id;
            let facts = tree_facts_of_task_row(&row)?;
            Ok(StoredRecordedRead::TaskPublished {
                publish_count,
                stored_value,
                codec_root: tree_root_in(tx, log, id, class_id, leaves.meta, facts, deadline)
                    .await?,
            })
        }
    }
}

/// The definition name of a task run, the facts of its tree and its published value `$3`. One
/// snapshot shows every row of a run or none: the purge deletes them in one
/// transaction.
fn task_published_sql(leaves: &TaskLeaves) -> String {
    format!(
        "SELECT tn.name AS task_name, t.workflow_run_id, t.rerun_root_task_run_id, t.step_seq, \
                pv.publish_count, pv.value \
         FROM horsies.{runs} t \
         JOIN horsies.horsies_task_names tn ON tn.task_name_id = t.task_name_id \
         LEFT JOIN horsies.{published} pv \
           ON pv.task_run_id = t.id AND pv.value_name_id = $3 AND pv.retention_class_id = $2 \
         WHERE t.id = $1 AND t.retention_class_id = $2",
        runs = leaves.runs,
        published = leaves.published,
    )
}

/// The columns of `row` ([`task_published_sql`]) that decide the codec root of the task run.
fn tree_facts_of_task_row(row: &Row) -> Result<TaskRunTreeFacts, BrokerError> {
    Ok(TaskRunTreeFacts {
        workflow_run_id: task_value(row, "workflow_run_id")?,
        rerun_root_task_run_id: task_value(row, "rerun_root_task_run_id")?,
        step_seq: task_value(row, "step_seq")?,
    })
}

/// The publish count and the stored form of the published value of `row`
/// ([`task_published_sql`]): `None` when the run has no row of that name.
///
/// Errors: a value with no count, or a count with no value.
fn published_of_task_row(row: &Row) -> Result<Option<(i32, Vec<u8>)>, DurableBodyError> {
    let publish_count: Option<i32> = task_value(row, "publish_count")?;
    let stored_value: Option<Vec<u8>> = task_value(row, "value")?;
    match (publish_count, stored_value) {
        (Some(publish_count), Some(stored_value)) => Ok(Some((publish_count, stored_value))),
        (None, None) => Ok(None),
        (Some(_), None) | (None, Some(_)) => Err(BrokerError::from(RowDecodeError::Shape {
            statement: TASK_READ,
            reason: "a published value has only one of its count and its value".to_owned(),
        })
        .into()),
    }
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
