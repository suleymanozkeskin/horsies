//! The wait calls of a durable function body: the replay of a recorded wait, the
//! frontier transaction that records a new wait (the order rule at the call),
//! and the answers that the body gets.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::workflow_engine::durable::context_database::UnnamedRead;
use crate::workflow_engine::durable::invalid_call::{InvalidDurableCall, StepHandleArgument};
use chrono::{DateTime, Utc};

use crate::broker::core_rows::{first_row, RowDecodeError};
use crate::broker::error::BrokerError;
use crate::broker::registries::RESERVED_END_REQUEST_SIGNAL;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::WorkflowRunState;
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, STORED_WRAPPER_MAXIMUM,
};
use crate::db::{IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use crate::worker::executor::protocol::WakeUpPhase;
use crate::workflow_engine::change_waiters::{
    register_change_waiters_in_tx, ChangeWaiterRegistration, SeenToken, WatchedFact,
    WorkflowRunFact,
};
use crate::workflow_engine::durable::codec_failure::{deferred_by_codec, end_of_codec_refusal};
use crate::workflow_engine::durable::frontier::{
    held_run_state, load_durable_run_row_in, DurableContext, DurableRunRow, FenceCall, HeldRunState,
};
use crate::workflow_engine::durable::journal_state::{StoredChangeAnswer, StoredValueNotDecoded};
use crate::workflow_engine::durable::observed_definitions::require_observed_receiver_in;
use crate::workflow_engine::durable::replay::{
    OutcomeNotDecoded, OutcomeSignal, RecordedStepOutcomeRow, RecordedStepRow, ReplayDecision,
    StoredSignal,
};
use crate::workflow_engine::durable::waits::answers::{
    AnswerInserts, AnswerSizes, AnsweredWait, MemberPosition, RecordRoom,
};
use crate::workflow_engine::durable::waits::observe_members::WaitingStep;
use crate::workflow_engine::durable::waits::store::{
    durable_step_kind, give_each_member_its_item_in_tx, hold_task_runs_of_members_in,
    insert_open_wait_step_in_tx, open_signal_wait, read_change_member_in_tx,
    resolve_stored_members, run_leaves, write_wait_answer_in_tx, ChangeMemberRead, OpenWaitStep,
    WaitAnswerWrite, WaitOutcomeValue,
};
use crate::workflow_engine::durable::waits::target_runs::{read_other_runs_in, OtherRuns};
use crate::workflow_engine::durable::waits::{
    ChangeOfMember, OtherMembers, OtherRunReads, ReceivedSignal, RecordedWaitAnswer, SignalArrival,
    StoredMember, StoredMembers, StoredWaitKind, WaitAllAnswer, WaitAllMemberAnswer,
    WaitAnswerDraft, WaitFirstAnswer, WaitMember, WaitPlan, WaitUntil,
};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableHandle, DurableReplayOp, DurableStepKind, DurableStepOutcome,
    DurableStepState, DurableSuspendReason, DurableSuspendSignal, HeldRunNotActive,
};
use crate::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use crate::workflow_engine::quarantine::{QuarantineDetail, UnreadableRecord};
use crate::workflow_engine::signals::matching::{
    read_matching_inputs_in_tx, FirstAnswer, WaitInboxItem,
};
use crate::workflow_engine::signals::{
    decode_end_request_payload, lock_runs_in_key_order_in, signal_match_key_digest, EndRequested,
    RunLockMode, SignalMatchKey,
};

static WAIT_CHECKOUT: TypedStatement =
    TypedStatement::new("durable_waits_checkout", "SELECT 1", &[]);

const RECEIVED_SIGNAL: &str = "durable_waits_read_received_signal";

/// How a recorded wait ended, before its answer maps to the call's answer type.
enum EndedWait {
    Signal {
        member: usize,
        signal: ReceivedSignal,
    },
    EndRequest {
        member: usize,
        requested: EndRequested,
    },
    Recorded(RecordedWaitAnswer),
}

/// What the frontier transaction of a new wait wrote.
struct RecordedWait {
    row: RecordedStepRow,
    outcome: Option<RecordedStepOutcomeRow>,
    open_steps: i32,
    next_ended_rank: i32,
}

/// The answer of a wait at its call, and the members that wait.
struct AnswerAtCall {
    answer: Option<RecordedWaitAnswer>,
    other_runs: OtherRunsAtCall,
    remaining_members: i32,
}

/// The work members of a wait at its call.
struct WorkAtCall {
    /// The position of the ended member with the lowest end rank.
    first_ended: Option<usize>,
    /// The count of members that did not end.
    unended: i32,
}

/// What the call knows of the other-run members of a wait that stays open.
enum OtherRunsAtCall {
    /// It read each fact under the lock of its target.
    Read {
        /// A wait for all: the members whose fact was past their token at the
        /// registration (their answers are stored).
        answered: Vec<(usize, StoredChangeAnswer)>,
        waiting: Vec<(usize, SeenToken)>,
    },
    /// It read none: the wake-ups after it do ([`OtherRunReads::ByTheWakeUps`]).
    NotRead,
}

impl OtherRunsAtCall {
    /// The facts of a wait that its call answers: nothing waits.
    const fn none_waits() -> Self {
        Self::Read {
            answered: Vec::new(),
            waiting: Vec::new(),
        }
    }
}

impl DurableContext {
    /// Waits for the first member that comes, or for `until`. It stops nothing.
    pub async fn wait_first(
        &mut self,
        members: &[WaitMember],
        until: WaitUntil,
    ) -> Result<WaitFirstAnswer, DurableBodyError> {
        let requests: Vec<super::WaitMemberRequest> =
            members.iter().cloned().map(Into::into).collect();
        self.wait_first_at_target(&requests, until, OtherMembers::LetRun)
            .await
    }

    /// Waits for the first member whose target retention classes may be `not_known`,
    /// and does `others` with the members that did not come first.
    ///
    /// [`OtherMembers::Stop`] records a `stop_steps` call of its own after the end of
    /// the wait: the wait can end in phase 1 of a wake-up, which has written before the
    /// answer is known, and a stop locks the limit keys of its task runs before its
    /// first write. The wait answers when the stop has its record and each stopped
    /// member has ended, so the body never goes on beside one. A wake-up that ends
    /// between the two records leaves the other members open and the body before the
    /// wait: the next wake-up replays the end of the wait and records the stop then.
    pub async fn wait_first_at_target(
        &mut self,
        members: &[super::WaitMemberRequest],
        until: WaitUntil,
        others: OtherMembers,
    ) -> Result<WaitFirstAnswer, DurableBodyError> {
        let plan = WaitPlan::first(members, until, others)?;
        let row = self.wait_step_row(&plan).await?;
        let answer = match self.ended_wait(&plan, &row).await? {
            Some(ended) => self.first_answer(&plan, ended)?,
            None => return Err(self.suspend_on_wait(&row)),
        };
        match others {
            OtherMembers::LetRun => {}
            OtherMembers::Stop => {
                let handles = other_steps(members, &answer);
                if !handles.is_empty() {
                    Box::pin(self.stop_steps(&handles)).await?;
                }
            }
        }
        Ok(answer)
    }

    /// Waits for every member, or for an early signal member, or for `until`.
    pub async fn wait_all(
        &mut self,
        members: &[WaitMember],
        early: &[SignalArrival],
        until: WaitUntil,
    ) -> Result<WaitAllAnswer, DurableBodyError> {
        let requests: Vec<super::WaitMemberRequest> =
            members.iter().cloned().map(Into::into).collect();
        self.wait_all_at_target(&requests, early, until).await
    }

    /// Waits for every member whose target retention classes may be `not_known`.
    pub async fn wait_all_at_target(
        &mut self,
        members: &[super::WaitMemberRequest],
        early: &[SignalArrival],
        until: WaitUntil,
    ) -> Result<WaitAllAnswer, DurableBodyError> {
        let plan = WaitPlan::new(StoredWaitKind::All, members, early, until)?;
        let row = self.wait_step_row(&plan).await?;
        match self.ended_wait(&plan, &row).await? {
            Some(ended) => self.all_answer(&plan, ended),
            None => Err(self.suspend_on_wait(&row)),
        }
    }

    fn suspend_on_wait(&mut self, row: &RecordedStepRow) -> DurableBodyError {
        let signal = DurableSuspendSignal {
            step_seq: row.step_seq,
            wake_up_generation: self.wake_up.generation(),
            reason: DurableSuspendReason::WaitingOnOpenWait,
            next_due_at: row.due_at,
        };
        self.cursor.arm_suspend(signal.clone());
        DurableBodyError::Suspend(signal)
    }

    fn validate_step_members(&self, plan: &WaitPlan) -> Result<(), DurableBodyError> {
        for member in &plan.members {
            let super::WaitMemberRequest::Step(handle) = member else {
                continue;
            };
            let kind = self.cursor.step(handle.step_seq).map(|step| step.kind);
            match kind {
                Some(DurableStepKind::QueuedTask | DurableStepKind::ChildWorkflow) => {}
                Some(_) | None => {
                    return Err(DurableBodyError::InvalidCall(
                        InvalidDurableCall::StepHandleNotInSegment {
                            step_seq: handle.step_seq,
                            argument: StepHandleArgument::Members,
                        },
                    ));
                }
            }
        }
        Ok(())
    }

    /// The wait's step row: replayed, or recorded by a new frontier transaction.
    async fn wait_step_row(
        &mut self,
        plan: &WaitPlan,
    ) -> Result<RecordedStepRow, DurableBodyError> {
        self.validate_step_members(plan)?;
        let op = match plan.kind {
            StoredWaitKind::First => DurableReplayOp::WaitFirst {
                input_digest: plan.input_digest,
            },
            StoredWaitKind::All => DurableReplayOp::WaitAll {
                input_digest: plan.input_digest,
            },
        };
        match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => Ok(*row),
            ReplayDecision::NewStep { step_seq } => self.record_new_wait(plan, step_seq).await,
        }
    }

    async fn record_new_wait(
        &mut self,
        plan: &WaitPlan,
        step_seq: i32,
    ) -> Result<RecordedStepRow, DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&WAIT_CHECKOUT, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let recorded = self
            .record_new_wait_in_tx(&mut tx, plan, step_seq, deadline)
            .await?;
        tx.commit(deadline).await.map_err(BrokerError::from)?;
        self.open_steps = recorded.open_steps;
        self.next_ended_rank = recorded.next_ended_rank;
        self.cursor
            .register_persisted_step(recorded.row.clone(), recorded.outcome);
        Ok(recorded.row)
    }

    pub(in crate::workflow_engine::durable) fn own_location(&self) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: self.wake_up.workflow_run_id(),
            retention_class_id: self.wake_up.retention_class_id(),
        }
    }

    /// The run row lock, then lock X of this run and lock S of the wait's
    /// workflow run targets in ascending key, then the wake-up fence.
    async fn fence_with_targets(
        &self,
        tx: &mut Transaction<'_>,
        targets: &[uuid::Uuid],
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        let shared: Vec<(uuid::Uuid, RunLockMode)> = targets
            .iter()
            .map(|id| (*id, RunLockMode::Shared))
            .collect();
        self.fence_resolving_with_run_locks(tx, &shared, deadline)
            .await
    }

    /// The run row lock, then lock X of this run with the other runs' locks in
    /// ascending key, then the wake-up fence of a new-work call: an active run
    /// and this claim; a paused or ending run is refused.
    pub(in crate::workflow_engine::durable) async fn fence_with_run_locks(
        &self,
        tx: &mut Transaction<'_>,
        others: &[(uuid::Uuid, RunLockMode)],
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        self.fence_with_run_locks_for(tx, others, FenceCall::StartsNewWork, deadline)
            .await
    }

    /// The same run locks and fence for a call that resolves while the run is
    /// paused: a paused run lets the call resolve, and an ending run refuses
    /// it with `RunNotActive { Ending }`.
    pub(in crate::workflow_engine::durable) async fn fence_resolving_with_run_locks(
        &self,
        tx: &mut Transaction<'_>,
        others: &[(uuid::Uuid, RunLockMode)],
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        self.fence_with_run_locks_for(tx, others, FenceCall::ResolvesWhilePaused, deadline)
            .await
    }

    async fn fence_with_run_locks_for(
        &self,
        tx: &mut Transaction<'_>,
        others: &[(uuid::Uuid, RunLockMode)],
        call: FenceCall,
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        let location = self.own_location();
        let run = load_durable_run_row_in(
            tx,
            self.log,
            &self.leaves.run_leaf,
            location.workflow_run_id,
            location.retention_class_id,
            true,
            deadline,
        )
        .await?
        .ok_or(DurableBodyError::RunAbsent)?;
        let mut locks = vec![(location.workflow_run_id, RunLockMode::Exclusive)];
        locks.extend_from_slice(others);
        lock_runs_in_key_order_in(tx, self.log, &locks, deadline).await?;
        let Some(fence) = self.wake_up.fence() else {
            return Err(DurableBodyError::LostClaim);
        };
        let holds_fence = run.wake_up_worker_id == Some(fence.worker_id)
            && run.wake_up_generation == Some(fence.claim_generation)
            && run_wake_up_is_begun(run.wake_up_state);
        if !holds_fence {
            return Err(DurableBodyError::LostClaim);
        }
        match held_run_state(location.workflow_run_id, fence.claim_generation, run.state)? {
            HeldRunState::Active => Ok(run),
            HeldRunState::Paused => match call {
                FenceCall::StartsNewWork => Err(DurableBodyError::RunNotActive {
                    state: HeldRunNotActive::Paused,
                }),
                FenceCall::ResolvesWhilePaused => Ok(run),
            },
            HeldRunState::Ending => Err(DurableBodyError::RunNotActive {
                state: HeldRunNotActive::Ending,
            }),
        }
    }

    /// Checks the receiver of the signal of a reply member against the
    /// version's `observed_definitions`. The run of an observe member was
    /// checked when it was found ([`super::observe_members`]), and the other
    /// members observe no run.
    async fn require_stored_member_observed_in(
        &self,
        tx: &mut Transaction<'_>,
        member: &StoredMember,
        step_seq: i32,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let version = self.version_meta.workflow_version_id;
        match member {
            StoredMember::Reply(sent) => {
                require_observed_receiver_in(
                    tx,
                    self.log,
                    version,
                    step_seq,
                    sent.receiver,
                    deadline,
                )
                .await
            }
            StoredMember::Observe { .. }
            | StoredMember::AbsentChange { .. }
            | StoredMember::Step { .. }
            | StoredMember::Signal { .. } => Ok(()),
        }
    }

    async fn record_new_wait_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        plan: &WaitPlan,
        step_seq: i32,
        deadline: WorkDeadline,
    ) -> Result<RecordedWait, DurableBodyError> {
        let targets = match plan.other_run_reads() {
            OtherRunReads::ByTheCall => plan.workflow_targets(),
            OtherRunReads::ByTheWakeUps => Vec::new(),
        };
        let run = self.fence_with_targets(tx, &targets, deadline).await?;
        let (db_now, _) = read_clock_and_stored_value_limit_in(tx, self.log, deadline).await?;
        let stored = self
            .resolve_observed_members_in(tx, plan, step_seq, deadline)
            .await?;
        let due_at = match plan.until {
            WaitUntil::NoTimeBound => None,
            WaitUntil::Bound(target) => Some(target.resolve_due_at(db_now)),
        };
        let mut at_call = self.answer_at_call(tx, &stored, deadline).await?;
        let remaining = match stored.kind {
            StoredWaitKind::All => Some(at_call.remaining_members),
            StoredWaitKind::First => None,
        };
        let open = OpenWaitStep {
            run: self.own_location(),
            step_seq,
            segment: self.cursor.segment(),
            input_digest: plan.input_digest,
            started_at: db_now,
            due_at,
            stored: &stored,
            remaining_members: remaining,
        };
        insert_open_wait_step_in_tx(tx, self.log, &self.leaves, &open, deadline).await?;
        let draft = match at_call.answer.take() {
            Some(answer) => Some(WaitAnswerDraft::Recorded(answer)),
            None => {
                self.answer_after_open(tx, &open, &at_call.other_runs, db_now, deadline)
                    .await?
            }
        };
        let recorded = WaitRecordFacts {
            open: &open,
            db_now,
            rank: run.next_ended_rank,
            open_steps: run.open_steps + 1,
        };
        match draft {
            Some(draft) => {
                self.finish_answered_wait(tx, &recorded, &draft, deadline)
                    .await
            }
            None => {
                self.finish_open_wait(tx, &recorded, &at_call.other_runs, deadline)
                    .await
            }
        }
    }

    /// The members of the wait with their targets located. Each target is
    /// checked against the definition that its ref names and against the
    /// version's `observed_definitions`, in member order
    /// ([`super::observe_members`]). A wait on more other runs than one
    /// transaction locks locates and checks them in bulk.
    ///
    /// Errors: a signal member that the workflow does not declare; the
    /// quarantine of the first member whose definition is not in the list; a
    /// failed statement.
    async fn resolve_observed_members_in(
        &self,
        tx: &mut Transaction<'_>,
        plan: &WaitPlan,
        step_seq: i32,
        deadline: WorkDeadline,
    ) -> Result<StoredMembers, DurableBodyError> {
        let version = &self.version_meta;
        let other_runs = match plan.other_run_reads() {
            OtherRunReads::ByTheCall => OtherRuns::NotRead,
            OtherRunReads::ByTheWakeUps => {
                let version_id = version.workflow_version_id;
                Box::pin(read_other_runs_in(tx, self.log, version_id, plan, deadline)).await?
            }
        };
        let of = WaitingStep {
            registry: &self.registry_cache,
            log: self.log,
            workflow_version_id: version.workflow_version_id,
            step_seq,
            other_runs: &other_runs,
        };
        let stored = resolve_stored_members(tx, of, version.workflow_id, plan, deadline).await?;
        for member in &stored.members {
            if other_runs.settles_receiver_of(member) {
                continue;
            }
            self.require_stored_member_observed_in(tx, member, step_seq, deadline)
                .await?;
        }
        Ok(stored)
    }

    /// The order rule's first part: an ended work member (lowest end rank), else
    /// an other-run member whose fact is past its token; for a wait for all,
    /// every member answered. A wait on more other runs than one transaction
    /// locks leaves its other-run members to the wake-ups after the call.
    async fn answer_at_call(
        &self,
        tx: &mut Transaction<'_>,
        stored: &StoredMembers,
        deadline: WorkDeadline,
    ) -> Result<AnswerAtCall, DurableBodyError> {
        let work = self.work_at_call(stored);
        if let (StoredWaitKind::First, Some(member)) = (stored.kind, work.first_ended) {
            return Ok(AnswerAtCall {
                answer: Some(RecordedWaitAnswer::StepEnded { member }),
                other_runs: OtherRunsAtCall::none_waits(),
                remaining_members: 0,
            });
        }
        match stored.other_run_reads() {
            OtherRunReads::ByTheCall => {
                self.read_other_runs_at_call(tx, stored, work.unended, deadline)
                    .await
            }
            OtherRunReads::ByTheWakeUps => {
                let other_runs = stored.members.iter().filter_map(StoredMember::other_run_id);
                let waiting = i32::try_from(other_runs.count()).unwrap_or(i32::MAX);
                Ok(AnswerAtCall {
                    answer: None,
                    other_runs: OtherRunsAtCall::NotRead,
                    remaining_members: work.unended.saturating_add(waiting),
                })
            }
        }
    }

    /// The work members of a wait, from the records of this wake-up. Pure.
    fn work_at_call(&self, stored: &StoredMembers) -> WorkAtCall {
        let mut first_ended: Option<(i32, usize)> = None;
        let mut unended = 0_i32;
        for (index, member) in stored.members.iter().enumerate() {
            let StoredMember::Step { step_seq } = member else {
                continue;
            };
            let ended_rank = self
                .cursor
                .step(*step_seq)
                .filter(|step| step.state.is_ended())
                .and_then(|step| step.ended_rank);
            match ended_rank {
                Some(rank) if first_ended.is_none_or(|(best, _)| rank < best) => {
                    first_ended = Some((rank, index));
                }
                Some(_) => {}
                None => unended += 1,
            }
        }
        WorkAtCall {
            first_ended: first_ended.map(|(_, member)| member),
            unended,
        }
    }

    /// Reads the fact of each other-run member. The caller holds the locks of
    /// their targets.
    async fn read_other_runs_at_call(
        &self,
        tx: &mut Transaction<'_>,
        stored: &StoredMembers,
        unended_work: i32,
        deadline: WorkDeadline,
    ) -> Result<AnswerAtCall, DurableBodyError> {
        let other_runs = stored.members.iter().filter_map(StoredMember::other_run_id);
        let room = RecordRoom::of(other_runs.count(), STORED_WRAPPER_MAXIMUM);
        let mut sizes = AnswerSizes::default();
        let mut answered: Vec<(usize, StoredChangeAnswer)> = Vec::new();
        let mut waiting: Vec<(usize, SeenToken)> = Vec::new();
        hold_task_runs_of_members_in(tx, self.log, stored.members.iter(), deadline).await?;
        for (index, member) in stored.members.iter().enumerate() {
            match read_change_member_in_tx(tx, self.log, member, deadline).await? {
                Some(ChangeMemberRead::Answered(answer)) => {
                    let answer = match stored.kind {
                        StoredWaitKind::First => answer,
                        StoredWaitKind::All => sizes.take(index, answer, room)?,
                    };
                    answered.push((index, answer));
                }
                Some(ChangeMemberRead::Waiting(token)) => waiting.push((index, token)),
                None => {}
            }
        }
        let remaining_members = unended_work + i32::try_from(waiting.len()).unwrap_or(i32::MAX);
        let (answer, answered) = match stored.kind {
            StoredWaitKind::First => (
                answered
                    .into_iter()
                    .next()
                    .map(|(member, answer)| RecordedWaitAnswer::Changed { member, answer }),
                Vec::new(),
            ),
            StoredWaitKind::All if remaining_members == 0 => (
                Some(RecordedWaitAnswer::AllEnded { changes: answered }),
                Vec::new(),
            ),
            StoredWaitKind::All => (None, answered),
        };
        Ok(AnswerAtCall {
            answer,
            other_runs: OtherRunsAtCall::Read { answered, waiting },
            remaining_members,
        })
    }

    /// The order rule's second and third parts, with the wait open: the signal
    /// that the wait takes, else the time when `until` passed. The end of a
    /// work member that waits in the inbox comes before both: the wait stays
    /// open, and phase 1 of the next wake-up records the end and answers with it.
    /// So does an other-run member that the call did not read.
    async fn answer_after_open(
        &self,
        tx: &mut Transaction<'_>,
        open: &OpenWaitStep<'_>,
        other_runs: &OtherRunsAtCall,
        db_now: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<Option<WaitAnswerDraft>, DurableBodyError> {
        let stored = open.stored;
        let leaves = run_leaves(&self.leaves);
        let inputs = read_matching_inputs_in_tx(tx, self.log, &leaves, open.run, deadline).await?;
        let wait = open_signal_wait(stored, open.step_seq, open.due_at, open.remaining_members)
            .map_err(BrokerError::RowDecode)?;
        let time_passed = open.due_at.is_some_and(|due| due <= db_now);
        let items = match other_runs {
            OtherRunsAtCall::Read { .. } => items_that_can_answer_at_open(inputs.items),
            OtherRunsAtCall::NotRead => items_with_one_of_each_member(inputs.items, stored),
        };
        Ok(match wait.first_answer(&inputs.signals, &items) {
            FirstAnswer::Signal(signal) => Some(WaitAnswerDraft::Signal {
                signal_seq: signal.signal_seq,
                signal_name_id: signal.name_id,
            }),
            FirstAnswer::NoAnswerYet if time_passed => {
                Some(WaitAnswerDraft::Recorded(RecordedWaitAnswer::TimeReached {
                    reached_at_micros: db_now.timestamp_micros(),
                }))
            }
            FirstAnswer::NoAnswerYet | FirstAnswer::Members => None,
        })
    }
}

/// The inbox items that can answer a wait in the transaction that opens it:
/// every item but the change and reply items. Each of those was written before
/// this transaction took lock X of the run, and the transaction read the fact of
/// every other-run member after that, so the item brings no change that the read
/// did not see.
fn items_that_can_answer_at_open(items: Vec<WaitInboxItem>) -> Vec<WaitInboxItem> {
    items
        .into_iter()
        .filter(|item| match item {
            WaitInboxItem::RunChanged { .. } => false,
            WaitInboxItem::StepEnded { .. }
            | WaitInboxItem::SignalArrived { .. }
            | WaitInboxItem::Command => true,
        })
        .collect()
}

/// The inbox items of a wait whose call reads no other run, as they are after
/// [`give_each_member_its_item_in_tx`]: no signal item, and at the end one
/// change item of each other-run member. Pure.
fn items_with_one_of_each_member(
    items: Vec<WaitInboxItem>,
    stored: &StoredMembers,
) -> Vec<WaitInboxItem> {
    let of_members = stored
        .members
        .iter()
        .filter_map(StoredMember::other_run_id)
        .map(|other_run_id| WaitInboxItem::RunChanged { other_run_id });
    items
        .into_iter()
        .filter(|item| match item {
            WaitInboxItem::SignalArrived { .. } => false,
            WaitInboxItem::StepEnded { .. }
            | WaitInboxItem::RunChanged { .. }
            | WaitInboxItem::Command => true,
        })
        .chain(of_members)
        .collect()
}

/// The facts of a wait that its frontier records.
struct WaitRecordFacts<'a> {
    open: &'a OpenWaitStep<'a>,
    db_now: DateTime<Utc>,
    rank: i32,
    open_steps: i32,
}

impl DurableContext {
    /// Records the wait that its call answers with `draft`.
    ///
    /// Errors: an answer that does not fit its record quarantines the run, and
    /// nothing of the answer is written; a failed statement.
    async fn finish_answered_wait(
        &self,
        tx: &mut Transaction<'_>,
        facts: &WaitRecordFacts<'_>,
        draft: &WaitAnswerDraft,
        deadline: WorkDeadline,
    ) -> Result<RecordedWait, DurableBodyError> {
        let all_members_answered = matches!(
            draft,
            WaitAnswerDraft::Recorded(RecordedWaitAnswer::AllEnded { .. })
        );
        let answer = WaitOutcomeValue::of(draft, facts.open.step_seq)
            .map_err(DurableBodyError::Quarantine)?;
        let write = WaitAnswerWrite {
            run: facts.open.run,
            wake_up_generation: self.wake_up.claimed_generation("answer an open wait"),
            kind: facts.open.stored.kind,
            step_seq: facts.open.step_seq,
            ended_at: facts.db_now,
            ended_rank: facts.rank,
            answer: &answer,
            all_members_answered,
        };
        write_wait_answer_in_tx(tx, self.log, &self.leaves, &write, deadline).await?;
        let open_steps = facts.open_steps - 1;
        let next_ended_rank = facts.rank + 1;
        self.update_run_counters(tx, open_steps, next_ended_rank, deadline)
            .await?;
        let (signal, envelope) = match answer {
            WaitOutcomeValue::TakenSignal { signal_seq } => {
                (Some(OutcomeSignal::Named { signal_seq }), None)
            }
            WaitOutcomeValue::Framed(envelope) => (None, Some(envelope)),
        };
        let mut row = wait_step_row(facts);
        row.state = DurableStepState::Succeeded;
        row.ended_at = Some(facts.db_now);
        row.ended_rank = Some(facts.rank);
        if all_members_answered {
            row.remaining_members = Some(0);
        }
        Ok(RecordedWait {
            outcome: Some(RecordedStepOutcomeRow {
                step_seq: facts.open.step_seq,
                outcome_kind: 1,
                error_code_id: None,
                error_code: None,
                envelope,
                signal,
            }),
            row,
            open_steps,
            next_ended_rank,
        })
    }

    /// Records that the wait stays open: the answers and the waiter rows of its
    /// other-run members, and an inbox item of each member that the call did not
    /// read.
    async fn finish_open_wait(
        &self,
        tx: &mut Transaction<'_>,
        facts: &WaitRecordFacts<'_>,
        other_runs: &OtherRunsAtCall,
        deadline: WorkDeadline,
    ) -> Result<RecordedWait, DurableBodyError> {
        let open = facts.open;
        let registrations = match other_runs {
            OtherRunsAtCall::Read { answered, waiting } => {
                let mut inserts = AnswerInserts::of(AnsweredWait {
                    workflow_run_id: open.run.workflow_run_id,
                    step_seq: open.step_seq,
                    answered_at: facts.db_now,
                });
                for (index, answer) in answered {
                    let member = MemberPosition::of_index(*index)?;
                    let _bytes = inserts
                        .add_in(tx, self.log, member, answer, deadline)
                        .await?;
                }
                inserts.finish_in(tx, self.log, deadline).await?;
                registrations_of_waiting(open, waiting)
            }
            OtherRunsAtCall::NotRead => {
                let run_id = open.run.workflow_run_id;
                give_each_member_its_item_in_tx(tx, self.log, run_id, open.stored, deadline)
                    .await?;
                registrations_of_unread(open)
            }
        };
        register_change_waiters_in_tx(tx, self.log, &registrations, deadline).await?;
        self.update_run_counters(tx, facts.open_steps, facts.rank, deadline)
            .await?;
        self.record_step_change_in(
            tx,
            durable_step_kind(open.stored.kind),
            facts.open.step_seq,
            DurableStepState::Started,
            facts.db_now,
            deadline,
        )
        .await?;
        Ok(RecordedWait {
            row: wait_step_row(facts),
            outcome: None,
            open_steps: facts.open_steps,
            next_ended_rank: facts.rank,
        })
    }

    pub(in crate::workflow_engine::durable) async fn update_run_counters(
        &self,
        tx: &mut Transaction<'_>,
        open_steps: i32,
        next_ended_rank: i32,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let sql = format!(
            "UPDATE horsies.{} SET open_steps = $3, next_ended_rank = $4 WHERE id = $1 AND retention_class_id = $2",
            self.leaves.run_leaf
        );
        crate::broker::core_rows::execute_unnamed_in(
            tx,
            self.log,
            "durable_waits_update_run_counters",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
                ParameterType::Int4,
            ],
            &[
                &self.wake_up.workflow_run_id(),
                &self.wake_up.retention_class_id(),
                &open_steps,
                &next_ended_rank,
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        Ok(())
    }
}

/// The step members of a wait for first that did not come first: every step
/// member when the time or a member with no step came. It reads the call and its
/// recorded answer only, so a replay names the same steps. Pure.
fn other_steps(
    members: &[super::WaitMemberRequest],
    answer: &WaitFirstAnswer,
) -> Vec<DurableHandle> {
    let first = match answer {
        WaitFirstAnswer::StepEnded { member, .. } => members.get(*member),
        WaitFirstAnswer::SignalReceived { .. }
        | WaitFirstAnswer::EndRequested { .. }
        | WaitFirstAnswer::Changed { .. }
        | WaitFirstAnswer::TimeReached { .. } => None,
    };
    let first_step = match first {
        Some(super::WaitMemberRequest::Step(handle)) => Some(handle.step_seq),
        Some(super::WaitMemberRequest::Signal(_) | super::WaitMemberRequest::Change(_)) | None => {
            None
        }
    };
    members
        .iter()
        .filter_map(|member| match member {
            super::WaitMemberRequest::Step(handle) => Some(*handle),
            super::WaitMemberRequest::Signal(_) | super::WaitMemberRequest::Change(_) => None,
        })
        .filter(|handle| Some(handle.step_seq) != first_step)
        .collect()
}

/// The waiter rows of the members of `open` that wait with the token of their
/// read. Pure.
fn registrations_of_waiting(
    open: &OpenWaitStep<'_>,
    waiting: &[(usize, SeenToken)],
) -> Vec<ChangeWaiterRegistration> {
    waiting
        .iter()
        .filter_map(|(index, token)| {
            registration_of(
                &open.stored.members[*index],
                *token,
                open.run,
                open.step_seq,
            )
        })
        .collect()
}

/// The waiter rows of every other-run member of `open`, each with the token that
/// the member was given. Pure.
fn registrations_of_unread(open: &OpenWaitStep<'_>) -> Vec<ChangeWaiterRegistration> {
    open.stored
        .members
        .iter()
        .filter_map(|member| {
            let token = match member {
                StoredMember::Observe { after, .. } => *after,
                StoredMember::Reply(_)
                | StoredMember::AbsentChange { .. }
                | StoredMember::Step { .. }
                | StoredMember::Signal { .. } => SeenToken::NotSeenYet,
            };
            registration_of(member, token, open.run, open.step_seq)
        })
        .collect()
}

/// The waiter row of one waiting other-run member.
pub(super) fn registration_of(
    member: &StoredMember,
    token: SeenToken,
    waiter: WorkflowRunLocation,
    waiter_step_seq: i32,
) -> Option<ChangeWaiterRegistration> {
    let watched = match member {
        StoredMember::Observe { watched, .. } => *watched,
        StoredMember::Reply(sent) => WatchedFact::WorkflowRun {
            run: sent.receiver,
            fact: WorkflowRunFact::End,
        },
        StoredMember::Step { .. }
        | StoredMember::Signal { .. }
        | StoredMember::AbsentChange { .. } => return None,
    };
    Some(ChangeWaiterRegistration {
        watched,
        token,
        waiter,
        waiter_step_seq,
    })
}

fn wait_step_row(facts: &WaitRecordFacts<'_>) -> RecordedStepRow {
    let open = facts.open;
    RecordedStepRow {
        step_seq: open.step_seq,
        kind: match open.stored.kind {
            StoredWaitKind::First => DurableStepKind::WaitFirst,
            StoredWaitKind::All => DurableStepKind::WaitAll,
        },
        state: DurableStepState::Started,
        segment: open.segment,
        task_run_id: None,
        child_workflow_run_id: None,
        input_digest: Some(open.input_digest),
        due_at: open.due_at,
        started_at: Some(open.started_at),
        ended_at: None,
        ended_rank: None,
        wait_member_step_seqs: Some(open.stored.work_members()).filter(|work| !work.is_empty()),
        remaining_members: open.remaining_members,
        inline_attempt_claimed_at: None,
        inline_attempt_began_at: None,
        inline_attempt_claim_generation: None,
        metadata: None,
    }
}

/// Whether a run row's wake-up state is "begun" (`wake_up_state` 2).
pub(super) fn run_wake_up_is_begun(code: i16) -> bool {
    match code {
        2 => true,
        _other_state => false,
    }
}

// ---------------------------------------------------------------------------
// The answer of an ended wait
// ---------------------------------------------------------------------------

impl DurableContext {
    async fn ended_wait(
        &self,
        plan: &WaitPlan,
        row: &RecordedStepRow,
    ) -> Result<Option<EndedWait>, DurableBodyError> {
        if !row.state.is_ended() {
            return Ok(None);
        }
        let raw = self
            .cursor
            .raw_outcome(row.step_seq)
            .ok_or_else(|| record_unreadable(row.step_seq, "has no outcome row"))?;
        match &raw.signal {
            Some(OutcomeSignal::Read(stored)) => {
                return self.decode_received(plan, stored).map(Some);
            }
            Some(OutcomeSignal::Named { signal_seq }) => {
                let stored = self.received_signal(*signal_seq).await?;
                return self.decode_received(plan, &stored).map(Some);
            }
            None => {}
        }
        let envelope = raw
            .envelope
            .as_deref()
            .ok_or_else(|| record_unreadable(row.step_seq, "has no answer"))?;
        let answer = RecordedWaitAnswer::decode(envelope)
            .map_err(|detail| record_unreadable(row.step_seq, &detail))?;
        Ok(Some(EndedWait::Recorded(answer)))
    }

    /// Reads the signal that a wait took from the buffer in this wake-up. The
    /// load of the record brings every signal that was taken before.
    async fn received_signal(&self, signal_seq: i64) -> Result<StoredSignal, DurableBodyError> {
        let deadline = self.database.work_deadline();
        let mut connection = self.database.for_a_read(&WAIT_CHECKOUT, deadline).await?;
        let sql = format!(
            "SELECT s.payload, s.match_key_text, s.match_key_digest, s.arrived_at, s.dedup_digest, n.name \
             FROM horsies.{} s JOIN horsies.horsies_signal_names n ON n.signal_name_id = s.signal_name_id \
             WHERE s.workflow_run_id = $1 AND s.signal_seq = $2 AND s.retention_class_id = $3",
            self.leaves.signals_leaf
        );
        let read = UnnamedRead {
            label: RECEIVED_SIGNAL,
            sql: &sql,
            types: &[
                ParameterType::Uuid,
                ParameterType::Int8,
                ParameterType::Int2,
            ],
            values: &[
                &self.wake_up.workflow_run_id(),
                &signal_seq,
                &self.wake_up.retention_class_id(),
            ],
        };
        let rows = connection
            .query_unnamed(self.log, read, deadline)
            .await
            .map_err(BrokerError::from)?;
        let row = first_row(rows)
            .ok_or_else(|| record_unreadable(0, "names a signal that has no row"))?;
        Ok(StoredSignal {
            signal_seq,
            name: received_value(&row, "name")?,
            payload: received_value(&row, "payload")?,
            match_key_text: received_value(&row, "match_key_text")?,
            match_key_digest: received_value(&row, "match_key_digest")?,
            arrived_at: received_value(&row, "arrived_at")?,
            dedup_digest: received_value(&row, "dedup_digest")?,
        })
    }

    fn decode_received(
        &self,
        plan: &WaitPlan,
        stored: &StoredSignal,
    ) -> Result<EndedWait, DurableBodyError> {
        let (signal_seq, name) = (stored.signal_seq, stored.name.as_str());
        let payload = self.decode_value(&stored.payload, CodecRole::SignalPayload)?;
        let member = signal_member_index(plan, name, stored.match_key_digest).ok_or_else(|| {
            record_unreadable(
                signal_seq.try_into().unwrap_or(0),
                "took a signal that no member names",
            )
        })?;
        if name == RESERVED_END_REQUEST_SIGNAL {
            let requested = decode_end_request_payload(&payload)
                .map_err(|detail| record_unreadable(0, &detail))?;
            return Ok(EndedWait::EndRequest { member, requested });
        }
        let match_key = match &stored.match_key_text {
            Some(text) => {
                let plain = self.decode_value(text, CodecRole::MatchKeyText)?;
                Some(
                    String::from_utf8(plain)
                        .map_err(|_| record_unreadable(0, "match key is not UTF-8"))?,
                )
            }
            None => None,
        };
        Ok(EndedWait::Signal {
            member,
            signal: ReceivedSignal {
                signal_seq,
                payload,
                match_key,
                sent_at: stored.arrived_at,
                dedup_digest: stored.dedup_digest,
            },
        })
    }

    fn decode_value(&self, stored: &[u8], role: CodecRole) -> Result<Vec<u8>, DurableBodyError> {
        let context = CodecContext {
            root: CodecRoot::workflow_run(self.root_workflow_run_id),
            role,
        };
        decode_stored_bytes(Some(self.codec.as_ref()), stored, &context).map_err(|cause| {
            let step_seq = self.cursor.next_seq().saturating_sub(1);
            let what = "the stored value of a signal";
            end_of_codec_refusal(step_seq, UnreadableRecord::WaitAnswer, what, &cause)
        })
    }

    /// The end of the wait whose stored answer holds a value that was not decoded:
    /// deferred when the codec failed, else the quarantine of the run.
    fn answer_not_decoded(&self, refused: StoredValueNotDecoded) -> DurableBodyError {
        match refused {
            StoredValueNotDecoded::CodecFailed(cause) => {
                let step_seq = self.cursor.next_seq().saturating_sub(1);
                deferred_by_codec(step_seq, "the stored answer of a wait", &cause)
            }
            StoredValueNotDecoded::Unreadable(detail) => record_unreadable(0, &detail),
        }
    }

    fn member_outcome(
        &self,
        plan: &WaitPlan,
        member: usize,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let Some(super::WaitMemberRequest::Step(handle)) = plan.members.get(member) else {
            return Err(record_unreadable(
                0,
                "names a step member that the call does not have",
            ));
        };
        self.cursor
            .decode_outcome(
                handle.step_seq,
                self.codec.as_ref(),
                self.root_workflow_run_id,
                CodecRole::Output,
            )
            .map_err(OutcomeNotDecoded::into_body_error)
    }

    fn first_answer(
        &self,
        plan: &WaitPlan,
        ended: EndedWait,
    ) -> Result<WaitFirstAnswer, DurableBodyError> {
        Ok(match ended {
            EndedWait::Signal { member, signal } => {
                WaitFirstAnswer::SignalReceived { member, signal }
            }
            EndedWait::EndRequest { member, requested } => {
                WaitFirstAnswer::EndRequested { member, requested }
            }
            EndedWait::Recorded(RecordedWaitAnswer::TimeReached { reached_at_micros }) => {
                WaitFirstAnswer::TimeReached {
                    reached_at: micros_to_time(reached_at_micros)?,
                }
            }
            EndedWait::Recorded(RecordedWaitAnswer::Changed { member, answer }) => {
                let decoded = answer
                    .decode_public(Some(self.codec.as_ref()))
                    .map_err(|refused| self.answer_not_decoded(refused))?;
                WaitFirstAnswer::Changed {
                    member,
                    answer: decoded,
                }
            }
            EndedWait::Recorded(RecordedWaitAnswer::StepEnded { member }) => {
                WaitFirstAnswer::StepEnded {
                    member,
                    outcome: self.member_outcome(plan, member)?,
                }
            }
            EndedWait::Recorded(RecordedWaitAnswer::AllEnded { .. }) => {
                return Err(record_unreadable(
                    0,
                    "a wait for first recorded a wait-for-all answer",
                ));
            }
        })
    }

    fn all_answer(
        &self,
        plan: &WaitPlan,
        ended: EndedWait,
    ) -> Result<WaitAllAnswer, DurableBodyError> {
        let early = |member: usize| {
            member
                .checked_sub(plan.main_members)
                .ok_or_else(|| record_unreadable(0, "a main member took a signal"))
        };
        Ok(match ended {
            EndedWait::Signal { member, signal } => WaitAllAnswer::EarlySignal {
                member: early(member)?,
                signal,
            },
            EndedWait::EndRequest { member, requested } => WaitAllAnswer::EarlyEndRequest {
                member: early(member)?,
                requested,
            },
            EndedWait::Recorded(RecordedWaitAnswer::TimeReached { reached_at_micros }) => {
                WaitAllAnswer::TimeReached {
                    reached_at: micros_to_time(reached_at_micros)?,
                }
            }
            EndedWait::Recorded(RecordedWaitAnswer::AllEnded { changes }) => {
                WaitAllAnswer::AllEnded {
                    members: self.all_member_answers(plan, changes)?,
                }
            }
            EndedWait::Recorded(
                RecordedWaitAnswer::StepEnded { .. } | RecordedWaitAnswer::Changed { .. },
            ) => {
                return Err(record_unreadable(
                    0,
                    "a wait for all recorded a wait-for-first answer",
                ));
            }
        })
    }

    fn all_member_answers(
        &self,
        plan: &WaitPlan,
        changes: Vec<(usize, StoredChangeAnswer)>,
    ) -> Result<Vec<WaitAllMemberAnswer>, DurableBodyError> {
        let mut by_member: std::collections::BTreeMap<usize, StoredChangeAnswer> =
            changes.into_iter().collect();
        let mut answers = Vec::with_capacity(plan.main_members);
        for (index, member) in plan.members.iter().take(plan.main_members).enumerate() {
            answers.push(match member {
                super::WaitMemberRequest::Step(_) => {
                    WaitAllMemberAnswer::Step(self.member_outcome(plan, index)?)
                }
                super::WaitMemberRequest::Change(_) => {
                    let stored = by_member
                        .remove(&index)
                        .ok_or_else(|| record_unreadable(0, "an other-run member has no answer"))?;
                    let decoded = stored
                        .decode_public(Some(self.codec.as_ref()))
                        .map_err(|refused| self.answer_not_decoded(refused))?;
                    WaitAllMemberAnswer::Change(decoded)
                }
                super::WaitMemberRequest::Signal(_) => {
                    return Err(record_unreadable(0, "a main member is a signal"))
                }
            });
        }
        Ok(answers)
    }
}

fn signal_member_index(
    plan: &WaitPlan,
    name: &str,
    key_digest: Option<uuid::Uuid>,
) -> Option<usize> {
    plan.members.iter().position(|member| match member {
        super::WaitMemberRequest::Signal(SignalArrival::EndRequest) => {
            name == RESERVED_END_REQUEST_SIGNAL
        }
        super::WaitMemberRequest::Signal(SignalArrival::Declared {
            name: member_name,
            match_key,
        }) => {
            let member_key = match match_key {
                SignalMatchKey::NoKey => None,
                SignalMatchKey::Key(text) => Some(signal_match_key_digest(text)),
            };
            member_name == name && member_key == key_digest
        }
        super::WaitMemberRequest::Step(_) | super::WaitMemberRequest::Change(_) => false,
    })
}

fn micros_to_time(micros: i64) -> Result<DateTime<Utc>, DurableBodyError> {
    DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(|| record_unreadable(0, "time is out of range"))
}

fn record_unreadable(step_seq: i32, detail: &str) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
        UnreadableRecord::WaitAnswer,
        &format!("wait step {step_seq}: {detail}"),
    ))
}

fn received_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, DurableBodyError> {
    row.try_get(name)
        .map_err(|cause| RowDecodeError::Column {
            statement: RECEIVED_SIGNAL,
            column: name,
            cause,
        })
        .map_err(|err| DurableBodyError::Broker(BrokerError::from(err)))
}
