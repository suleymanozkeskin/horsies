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
use crate::durable::codec_failure::deferred_by_codec;
use crate::durable::frontier::DurableContext;
use crate::durable::journal_state::StoredRecordedRead;
use crate::durable::observed_definitions::{require_observed_in, ObservedDefinition};
use crate::durable::registry_cache::ValueNameOwner;
use crate::durable::replay::{compute_durable_input_digest, ReplayDecision};
use crate::durable::{DurableBodyError, InvalidDurableCall};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{IsolationLevel, ParameterType, Row, Transaction, WorkDeadline};
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot};
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::broker::claims::{load_retention_classes_in, retention_leaf_name};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{first_row, query_unnamed_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::history_reads::{read_stored_task_run_state_in_tx, tree_root_in};
use perennial_core_store::broker::public_state::{PublicTaskRunState, PublicWorkflowRunState};
use perennial_core_store::broker::value_tree_root::TaskRunTreeFacts;
use perennial_core_store::broker::workflow_reads::{
    classify_absent_run_in, hold_leaf_in, read_stored_workflow_run_state_in_tx, LeafPresence,
    WorkflowAbsenceReason, WorkflowRunLocation,
};
use perennial_core_store::workflow_engine::change_waiters::{
    read_change_fact_in_tx, ChangeMemberRefusal, MemberFactRead, SeenToken, TaskRunLocation,
    WatchedFact, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use perennial_core_store::workflow_engine::expected_run::{
    DefinitionFit, ExpectedWorkflowRun, RefDefinition,
};
use perennial_core_store::workflow_engine::quarantine::{QuarantineDetail, UnreadableRecord};
use perennial_core_store::workflow_engine::signals::target_run::{
    read_target_run_facts_in, workflow_run_leaves_in, RunRowLock,
};
use perennial_core_store::workflow_engine::signals::RunLockMode;
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;
use perennial_core_store::workflow_engine::stored_run::{
    StoredObservedFact, StoredValueNotDecoded,
};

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

/// A recorded read target as the ref of the call names it: its retention class
/// and its definition may be `not_known`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedReadTargetRequest {
    WorkflowRun {
        run: WorkflowRunTarget,
        expected: ExpectedWorkflowRun,
    },
    TaskRun {
        run: TaskRunTarget,
        expected: RefDefinition,
    },
}

impl From<RecordedReadTarget> for RecordedReadTargetRequest {
    fn from(target: RecordedReadTarget) -> Self {
        match target {
            RecordedReadTarget::WorkflowRun { run, workflow_name } => Self::WorkflowRun {
                run: WorkflowRunTarget::Known(run),
                expected: ExpectedWorkflowRun::named(workflow_name),
            },
            RecordedReadTarget::TaskRun { run, task_name } => Self::TaskRun {
                run: TaskRunTarget::Known(run),
                expected: RefDefinition::Named(task_name),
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

    fn definition(&self) -> &RefDefinition {
        match self {
            Self::WorkflowRun { expected, .. } => &expected.definition,
            Self::TaskRun { expected, .. } => expected,
        }
    }

    /// The definition `name` as one of the kind of this target. Pure.
    const fn observed<'a>(&self, name: &'a str) -> ObservedDefinition<'a> {
        match self {
            Self::WorkflowRun { .. } => ObservedDefinition::Workflow { name },
            Self::TaskRun { .. } => ObservedDefinition::Task { name },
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

/// A recorded read that the target refuses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedReadRefusal {
    RunNotFound,
    /// No row, and the id range of the run is open: a start may still commit.
    RunNotFoundMayStillCommit,
    RunDroppedByRetention,
    /// Something other than retention dropped the partition of the run.
    RunDroppedOutsideRetention,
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
        StoredRecordedRead::Refused(RecordedReadRefusal::RunDroppedOutsideRetention) => {
            RecordedRefusalCode::RunDroppedOutsideRetention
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

/// The recorded refusal of a read of a run of the definition `found`. Pure.
fn another_definition(found: RegisteredName) -> StoredRecordedRead {
    StoredRecordedRead::Refused(RecordedReadRefusal::RunOfAnotherDefinition { found })
}

fn unreadable_recorded_read(step_seq: i32, detail: &str) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
        UnreadableRecord::RecordedCall,
        &format!("recorded read step {step_seq}: {detail}"),
    ))
}

/// The input of a read for its digest: what the ref and the call name, and
/// nothing of what the database holds.
#[derive(Serialize)]
enum ReadDigestForm<'a> {
    WorkflowRun {
        target: Uuid,
        expected: &'a ExpectedWorkflowRun,
        what: &'a RecordedReadWhat,
    },
    TaskRun {
        target: Uuid,
        expected: &'a RefDefinition,
        what: &'a RecordedReadWhat,
    },
}

impl DurableContext {
    /// What the body gets for the recorded read `stored` of the step `step_seq`.
    ///
    /// Errors: [`InvalidDurableCall::PublishedValueNotDeclared`] for the
    /// recorded refusal of a value name; a record that does not read.
    fn answer_of_read(
        &self,
        step_seq: i32,
        stored: &StoredRecordedRead,
    ) -> Result<RecordedRead, DurableBodyError> {
        if let StoredRecordedRead::ValueNotDeclared {
            value_name,
            definition,
        } = stored
        {
            return Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::PublishedValueNotDeclared {
                    name: value_name.clone(),
                    workflow: definition.clone(),
                },
            ));
        }
        stored
            .decode_public(Some(self.codec.as_ref()))
            .map_err(|refused| match refused {
                StoredValueNotDecoded::CodecFailed(cause) => {
                    deferred_by_codec(step_seq, "the stored answer of a read", &cause)
                }
                StoredValueNotDecoded::Unreadable(detail) => {
                    unreadable_recorded_read(step_seq, &detail)
                }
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
                return self.answer_of_read(row.step_seq, &stored);
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let step = NewRecordedStep {
            step_seq,
            kind: DurableStepKind::RecordedRead,
            input_digest: digest,
            target_text,
        };
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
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
        let stored = self
            .read_target_in(&mut tx, step.step_seq, &target, &what, deadline)
            .await?;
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
        self.answer_of_read(step.step_seq, &stored)
    }

    /// Finds the target and reads it. A definition that the ref names is
    /// checked against the version's `other_targets` before the look, and the
    /// definition of the run is checked when the ref names none.
    async fn read_target_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        target: &RecordedReadTargetRequest,
        what: &RecordedReadWhat,
        deadline: WorkDeadline,
    ) -> Result<StoredRecordedRead, DurableBodyError> {
        if let RefDefinition::Named(name) = target.definition() {
            self.require_read_observed_in(tx, step_seq, target.observed(name), deadline)
                .await?;
        }
        match target {
            RecordedReadTargetRequest::WorkflowRun { run, expected } => {
                match locate_workflow_target_in(tx, self.log, *run, deadline).await? {
                    LocatedWorkflowTarget::NotFoundAnywhere(reason) => Ok(
                        StoredRecordedRead::Refused(read_refusal_of_workflow_absence(reason)),
                    ),
                    LocatedWorkflowTarget::Located(run) => {
                        let read = TargetRead {
                            run,
                            expected,
                            what,
                        };
                        self.read_workflow_run_in(tx, step_seq, read, deadline)
                            .await
                    }
                }
            }
            RecordedReadTargetRequest::TaskRun { run, expected } => {
                match locate_task_target_in(tx, self.log, *run, deadline).await? {
                    LocatedTaskTarget::NotFoundAnywhere(reason) => Ok(StoredRecordedRead::Refused(
                        read_refusal_of_task_absence(reason),
                    )),
                    LocatedTaskTarget::Located(run) => {
                        let read = TargetRead {
                            run,
                            expected,
                            what,
                        };
                        self.read_task_run_in(tx, step_seq, read, deadline).await
                    }
                }
            }
        }
    }

    async fn require_read_observed_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        definition: ObservedDefinition<'_>,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let version = self.version_meta.workflow_version_id;
        require_observed_in(tx, self.log, version, step_seq, definition, deadline).await
    }

    /// The registered id of the published value `value_name` of `owner`, or the
    /// recorded refusal of a name that the definition does not register.
    async fn value_to_read_in(
        &self,
        tx: &mut Transaction<'_>,
        owner: &ValueNameOwner,
        value_name: &str,
        deadline: WorkDeadline,
    ) -> Result<ValueToRead, DurableBodyError> {
        let found = self
            .registry_cache
            .resolve_value_name_id_in(tx, self.log, owner, value_name, deadline)
            .await?;
        Ok(match found {
            Some(value_name_id) => ValueToRead::Registered { value_name_id },
            None => ValueToRead::NotDeclared(StoredRecordedRead::ValueNotDeclared {
                value_name: value_name.to_owned(),
                definition: owner.name().to_owned(),
            }),
        })
    }
}

/// A located target of a read, with what its ref and its call name.
struct TargetRead<'a, Run, Expected> {
    run: Run,
    expected: &'a Expected,
    what: &'a RecordedReadWhat,
}

/// The published value that a read reads.
enum ValueToRead {
    Registered {
        value_name_id: i32,
    },
    /// The definition of the run registers no value of the name: the answer.
    NotDeclared(StoredRecordedRead),
}

fn read_refusal_of_workflow_absence(reason: WorkflowAbsenceReason) -> RecordedReadRefusal {
    match reason {
        WorkflowAbsenceReason::RunNotFound => RecordedReadRefusal::RunNotFound,
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            RecordedReadRefusal::RunNotFoundMayStillCommit
        }
        WorkflowAbsenceReason::RunDroppedByRetention => RecordedReadRefusal::RunDroppedByRetention,
        WorkflowAbsenceReason::RunDroppedOutsideRetention => {
            RecordedReadRefusal::RunDroppedOutsideRetention
        }
    }
}

fn read_refusal_of_task_absence(
    reason: perennial_core_store::history::reads::TaskAbsenceReason,
) -> RecordedReadRefusal {
    use perennial_core_store::history::reads::TaskAbsenceReason;
    match reason {
        TaskAbsenceReason::RunNotFound => RecordedReadRefusal::RunNotFound,
        TaskAbsenceReason::RunNotFoundMayStillCommit => {
            RecordedReadRefusal::RunNotFoundMayStillCommit
        }
        TaskAbsenceReason::RunDroppedByRetention => RecordedReadRefusal::RunDroppedByRetention,
        TaskAbsenceReason::RunDroppedOutsideRetention => {
            RecordedReadRefusal::RunDroppedOutsideRetention
        }
    }
}

fn read_request_digest(
    target: &RecordedReadTargetRequest,
    what: &RecordedReadWhat,
) -> Result<Uuid, DurableBodyError> {
    let target_id = target.id();
    let form = match target {
        RecordedReadTargetRequest::WorkflowRun { expected, .. } => ReadDigestForm::WorkflowRun {
            target: target_id,
            expected,
            what,
        },
        RecordedReadTargetRequest::TaskRun { expected, .. } => ReadDigestForm::TaskRun {
            target: target_id,
            expected,
            what,
        },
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
        WorkflowAbsenceReason::RunDroppedOutsideRetention => {
            RecordedReadRefusal::RunDroppedOutsideRetention
        }
    }))
}

impl DurableContext {
    async fn read_workflow_run_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        read: TargetRead<'_, WorkflowRunLocation, ExpectedWorkflowRun>,
        deadline: WorkDeadline,
    ) -> Result<StoredRecordedRead, DurableBodyError> {
        let (log, run) = (self.log, read.run);
        let absent_id = (run.workflow_run_id, run.retention_class_id);
        let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
            return absent_target(tx, log, absent_id, LeafPresence::Missing, deadline).await;
        };
        let value_name = match read.what {
            RecordedReadWhat::State => {
                let found =
                    read_stored_workflow_run_state_in_tx(tx, log, &leaves, run, deadline).await?;
                let Some((stored, _)) = found else {
                    return absent_target(tx, log, absent_id, LeafPresence::Present, deadline)
                        .await;
                };
                let name = &stored.run.workflow_name;
                match read.expected.fit(name, stored.run.form)? {
                    DefinitionFit::AnotherDefinition { found } => {
                        return Ok(another_definition(found))
                    }
                    DefinitionFit::Fits => {}
                }
                self.require_found_observed_in(
                    tx,
                    step_seq,
                    &read.expected.definition,
                    ObservedDefinition::Workflow { name },
                    deadline,
                )
                .await?;
                return Ok(StoredRecordedRead::WorkflowState {
                    state: Box::new(stored),
                });
            }
            RecordedReadWhat::PublishedValue { value_name } => value_name,
        };
        let facts =
            read_target_run_facts_in(tx, log, &leaves, run, RunRowLock::NoRowLock, deadline)
                .await?;
        let Some(facts) = facts else {
            return absent_target(tx, log, absent_id, LeafPresence::Present, deadline).await;
        };
        let name = facts.workflow_name;
        match read.expected.fit(&name, facts.form)? {
            DefinitionFit::AnotherDefinition { found } => return Ok(another_definition(found)),
            DefinitionFit::Fits => {}
        }
        self.require_found_observed_in(
            tx,
            step_seq,
            &read.expected.definition,
            ObservedDefinition::Workflow { name: &name },
            deadline,
        )
        .await?;
        let owner = ValueNameOwner::Workflow(name);
        let value_name_id = match self
            .value_to_read_in(tx, &owner, value_name, deadline)
            .await?
        {
            ValueToRead::Registered { value_name_id } => value_name_id,
            ValueToRead::NotDeclared(refused) => return Ok(refused),
        };
        let watched = WatchedFact::WorkflowRun {
            run,
            fact: WorkflowRunFact::PublishedValue { value_name_id },
        };
        let found =
            read_change_fact_in_tx(tx, log, watched, SeenToken::NotSeenYet, deadline).await?;
        published_read(found)
    }

    /// Checks the definition of a found run when the ref names none: a name of
    /// the ref was checked before the look.
    async fn require_found_observed_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        of_ref: &RefDefinition,
        found: ObservedDefinition<'_>,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        match of_ref {
            RefDefinition::Named(_) => Ok(()),
            RefDefinition::NotKnown => {
                self.require_read_observed_in(tx, step_seq, found, deadline)
                    .await
            }
        }
    }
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
        MemberFactRead::Refused(ChangeMemberRefusal::RunDroppedOutsideRetention) => Ok(
            StoredRecordedRead::Refused(RecordedReadRefusal::RunDroppedOutsideRetention),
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
        | MemberFactRead::Refused(
            ChangeMemberRefusal::WaitTargetRunsInsideWakeUp
            | ChangeMemberRefusal::RunOfAnotherDefinition { .. }
            | ChangeMemberRefusal::PublishedValueNotDeclared { .. }
            | ChangeMemberRefusal::TokenOfAnotherRun { .. },
        )) => panic!(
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
        runs: leaf("perennial_task_runs")?,
        published: leaf("perennial_task_run_published_values")?,
    };
    match hold_leaf_in(tx, log, &leaves.runs, deadline).await? {
        LeafPresence::Present => Ok(Some(leaves)),
        LeafPresence::Missing => Ok(None),
    }
}

impl DurableContext {
    async fn read_task_run_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        read: TargetRead<'_, TaskRunLocation, RefDefinition>,
        deadline: WorkDeadline,
    ) -> Result<StoredRecordedRead, DurableBodyError> {
        let (log, run) = (self.log, read.run);
        let absent_id = (run.task_run_id, run.retention_class_id);
        let Some(leaves) = task_leaves_in(tx, log, run, deadline).await? else {
            return absent_target(tx, log, absent_id, LeafPresence::Missing, deadline).await;
        };
        match read.what {
            RecordedReadWhat::State => {
                let found =
                    read_stored_task_run_state_in_tx(tx, log, run, leaves.meta, deadline).await?;
                let Some(stored) = found else {
                    return absent_target(tx, log, absent_id, LeafPresence::Present, deadline)
                        .await;
                };
                let name = &stored.run.task_name;
                match read.expected.fit_of_task(name)? {
                    DefinitionFit::AnotherDefinition { found } => {
                        return Ok(another_definition(found))
                    }
                    DefinitionFit::Fits => {}
                }
                let found = ObservedDefinition::Task { name };
                self.require_found_observed_in(tx, step_seq, read.expected, found, deadline)
                    .await?;
                Ok(StoredRecordedRead::TaskState {
                    state: Box::new(stored),
                })
            }
            RecordedReadWhat::PublishedValue { value_name } => {
                let found = read_task_published_in(tx, log, &leaves, run, value_name, deadline);
                let Some((name, published)) = found.await? else {
                    return absent_target(tx, log, absent_id, LeafPresence::Present, deadline)
                        .await;
                };
                match read.expected.fit_of_task(&name)? {
                    DefinitionFit::AnotherDefinition { found } => {
                        return Ok(another_definition(found))
                    }
                    DefinitionFit::Fits => {}
                }
                let found = ObservedDefinition::Task { name: &name };
                self.require_found_observed_in(tx, step_seq, read.expected, found, deadline)
                    .await?;
                match published {
                    TaskPublished::Value {
                        publish_count,
                        stored_value,
                        tree,
                    } => {
                        let (id, class_id) = absent_id;
                        let codec_root =
                            tree_root_in(tx, log, id, class_id, leaves.meta, tree, deadline)
                                .await?;
                        Ok(StoredRecordedRead::TaskPublished {
                            publish_count,
                            stored_value,
                            codec_root,
                        })
                    }
                    TaskPublished::NotPublished => Ok(StoredRecordedRead::NotPublished),
                    TaskPublished::NotDeclared => Ok(StoredRecordedRead::ValueNotDeclared {
                        value_name: value_name.clone(),
                        definition: name,
                    }),
                }
            }
        }
    }
}

/// What a task run published under one name.
enum TaskPublished {
    /// The value, with the facts of the run that decide its codec root.
    Value {
        publish_count: i32,
        stored_value: Vec<u8>,
        tree: TaskRunTreeFacts,
    },
    /// The run published no value of the name.
    NotPublished,
    /// The task registers no value of the name.
    NotDeclared,
}

/// The task name of the run `run` with its published value `value_name`, from
/// one statement: one snapshot shows every row of a run or none. `None`: the
/// run has no row.
///
/// Errors: a failed statement; a value with no count, or a count with no value.
async fn read_task_published_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &TaskLeaves,
    run: TaskRunLocation,
    value_name: &str,
    deadline: WorkDeadline,
) -> Result<Option<(String, TaskPublished)>, BrokerError> {
    let sql = format!(
        "SELECT tn.name AS task_name, t.workflow_run_id, t.rerun_root_task_run_id, t.step_seq, \
                vn.value_name_id, pv.publish_count, pv.value \
         FROM perennial.{runs} t \
         JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
         LEFT JOIN perennial.perennial_value_names vn \
           ON vn.owner_kind = 1 AND vn.task_name_id = t.task_name_id AND vn.name = $3 \
         LEFT JOIN perennial.{published} pv \
           ON pv.task_run_id = t.id AND pv.value_name_id = vn.value_name_id \
          AND pv.retention_class_id = $2 \
         WHERE t.id = $1 AND t.retention_class_id = $2",
        runs = leaves.runs,
        published = leaves.published,
    );
    let rows = query_unnamed_in(
        tx,
        log,
        TASK_READ,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Text,
        ],
        &[&run.task_run_id, &run.retention_class_id, &value_name],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let task_name: String = task_value(&row, "task_name")?;
    let value_name_id: Option<i32> = task_value(&row, "value_name_id")?;
    let published = match value_name_id {
        Some(_) => published_of_task_row(&row)?,
        None => TaskPublished::NotDeclared,
    };
    Ok(Some((task_name, published)))
}

/// The columns of `row` ([`task_published_sql`]) that decide the codec root of the task run.
fn tree_facts_of_task_row(row: &Row) -> Result<TaskRunTreeFacts, BrokerError> {
    Ok(TaskRunTreeFacts {
        workflow_run_id: task_value(row, "workflow_run_id")?,
        rerun_root_task_run_id: task_value(row, "rerun_root_task_run_id")?,
        step_seq: task_value(row, "step_seq")?,
    })
}

/// The published value of `row`: not published when the run has no value of the
/// name.
///
/// Errors: a value with no count, or a count with no value.
fn published_of_task_row(row: &Row) -> Result<TaskPublished, BrokerError> {
    let publish_count: Option<i32> = task_value(row, "publish_count")?;
    let stored_value: Option<Vec<u8>> = task_value(row, "value")?;
    match (publish_count, stored_value) {
        (Some(publish_count), Some(stored_value)) => Ok(TaskPublished::Value {
            publish_count,
            stored_value,
            tree: tree_facts_of_task_row(row)?,
        }),
        (None, None) => Ok(TaskPublished::NotPublished),
        (Some(_), None) | (None, Some(_)) => Err(RowDecodeError::Shape {
            statement: TASK_READ,
            reason: "a published value has only one of its count and its value".to_owned(),
        }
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
