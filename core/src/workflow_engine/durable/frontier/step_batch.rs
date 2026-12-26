//! The start of many queued steps of one task in one call
//! ([`DurableContext::start_tasks`]).
//!
//! The record holds no batch: each item has the step number, the row, the input digest
//! and the task run that [`DurableContext::start_task`] writes at its place. So a
//! replay compares item by item, and a loop of single starts and a batch are
//! interchangeable in a replay.
//!
//! New items are written in groups ([`groups_of`]), each in one transaction with set
//! statements: the number of statements does not depend on the number of items. A crash
//! between two groups leaves the items of the first one recorded, and the replay starts
//! the rest.
//!
//! A full run limit that refuses, a passed deadline and an input above the stored value
//! limit end the step of their item with that failure, as at a single start. The other
//! items start.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::ops::Range;

use super::step_batch_rows::{BatchPlace, PlacedStep, StepEntry};
use super::step_task::RegisteredStepTask;
use super::*;
use crate::broker::run_limits::{arrive_new_runs, NewRun, NewRunArrival, NewRunKind};
use crate::core::defaults::{BATCH_ITEM_MAXIMUM, START_STEPS_ITEM_MAXIMUM};
use crate::workflow_engine::durable::invalid_call::{
    step_input_not_encoded, StepInputNotStored, StepInputTooLarge,
};
use crate::workflow_engine::durable::step_deadline::ResolvedStepDeadline;
use crate::workflow_engine::durable::step_hooks::read_declared_step_hook_plans_in;
use crate::workflow_engine::hooks::model::EndHookList;
use crate::workflow_engine::limit_keying::TargetRunLimit;

/// A list of queued steps of one task, or one part of a list that its caller cut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableTaskBatch {
    pub task_name: String,
    /// 1 to [`BATCH_ITEM_MAXIMUM`] items.
    pub items: Vec<DurableTaskBatchItem>,
    /// The items of the same list that come in later calls: the segment must have room
    /// for them too, before the first item is written. Not recorded, and no part of the
    /// identity of a step. Together with `items`, at most [`START_STEPS_ITEM_MAXIMUM`].
    pub items_after: usize,
    /// The definitions that the call can start.
    pub candidates: CallCandidates,
}

/// One item of a [`DurableTaskBatch`], with the members of a [`DurableTaskRequest`]
/// that can differ between the steps of one task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableTaskBatchItem {
    pub plain_input: Vec<u8>,
    pub priority_override: Option<i16>,
    pub limit_key_json: Option<CanonicalKeyText>,
    pub end_hooks: Vec<HookTargetSpec>,
    pub deadline: Option<TaskSendDeadline>,
}

/// A step that the record does not hold yet, ready to be written.
pub(super) struct NewBatchStep {
    pub(super) step_seq: i32,
    pub(super) task_run_id: Uuid,
    pub(super) input_digest: Uuid,
    /// The input in its stored form; one above the limit fails its step alone.
    pub(super) input: Result<Vec<u8>, StepInputTooLarge>,
    pub(super) hooks: DeclaredEndHooks,
    priority_override: Option<i16>,
    limit_key_json: Option<CanonicalKeyText>,
    deadline: Option<TaskSendDeadline>,
}

/// What the transaction of one group knows before it writes.
struct GroupFacts<'a> {
    task: &'a RegisteredStepTask,
    /// The time of every row of the group.
    now: DateTime<Utc>,
    /// The rank of the first refused step.
    next_ended_rank: i32,
    deadline: WorkDeadline,
}

/// The groups of the items with the stored sizes `sizes`, in their order: each holds
/// items of at most `most_bytes` together, and at least one item. Pure.
fn groups_of(sizes: &[usize], most_bytes: usize) -> Vec<Range<usize>> {
    let mut groups = Vec::new();
    let (mut start, mut bytes) = (0, 0_usize);
    for (at, size) in sizes.iter().enumerate() {
        if at > start && bytes.saturating_add(*size) > most_bytes {
            groups.push(start..at);
            (start, bytes) = (at, 0);
        }
        bytes = bytes.saturating_add(*size);
    }
    if start < sizes.len() {
        groups.push(start..sizes.len());
    }
    groups
}

/// Errors: the batch has no item, or it or its whole list has too many. Pure.
fn check_count(batch: &DurableTaskBatch) -> Result<(), DurableBodyError> {
    let given = batch.items.len().saturating_add(batch.items_after);
    match (1..=BATCH_ITEM_MAXIMUM).contains(&batch.items.len()) && given <= START_STEPS_ITEM_MAXIMUM
    {
        true => Ok(()),
        false => Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::StartStepsCountOutOfRange { given },
        )),
    }
}

impl DurableContext {
    /// Starts the queued steps of `batch` and does not wait for them. Gives one handle
    /// for each item, in item order.
    ///
    /// Errors: as [`Self::start_task`]; [`InvalidDurableCall::StartStepsCountOutOfRange`];
    /// the quarantine `SEGMENT_FULL`, before anything is written, when the segment has no
    /// room for the items and those after them. An error after the first group leaves
    /// that group recorded.
    pub async fn start_tasks(
        &mut self,
        batch: DurableTaskBatch,
    ) -> Result<Vec<DurableHandle>, DurableBodyError> {
        check_count(&batch)?;
        let task_name = batch.task_name;
        let mut step_seqs = Vec::with_capacity(batch.items.len());
        let mut new_items = Vec::new();
        for item in batch.items {
            let input_digest = compute_durable_input_digest(
                DurableStepKind::QueuedTask,
                &task_name,
                &item.plain_input,
            );
            let op = DurableReplayOp::TaskStep {
                task_name: task_name.clone(),
                input_digest,
            };
            match self.advance_start(&op, &item.plain_input).await? {
                ReplayDecision::Replayed(row) => step_seqs.push(row.step_seq),
                ReplayDecision::NewStep { step_seq } => {
                    step_seqs.push(step_seq);
                    new_items.push((step_seq, input_digest, item));
                }
            }
        }
        if !new_items.is_empty() {
            self.cursor
                .check_room_for(batch.items_after)
                .map_err(|mismatch| self.replay_mismatch_error(mismatch))?;
            let steps = self.prepare_steps(new_items).await?;
            let sizes: Vec<usize> = steps
                .iter()
                .map(|step| step.input.as_ref().map_or(0, Vec::len))
                .collect();
            for group in groups_of(&sizes, self.stored_value_limit) {
                self.start_group(&task_name, &batch.candidates, &steps[group])
                    .await?;
            }
        }
        Ok(step_seqs
            .into_iter()
            .map(|step_seq| self.handle_of_started_task(step_seq))
            .collect())
    }

    /// The handle of the recorded task step `step_seq`.
    fn handle_of_started_task(&self, step_seq: i32) -> DurableHandle {
        DurableHandle {
            step_seq,
            kind: DurableStepKind::QueuedTask,
            task_run_id: self.cursor.step(step_seq).and_then(|step| step.task_run_id),
            child_workflow_run_id: None,
        }
    }

    /// Encodes the inputs of the new steps and resolves their end hooks, before the first
    /// group is written.
    ///
    /// Errors: as [`Self::start_task`] before its transaction.
    async fn prepare_steps(
        &mut self,
        items: Vec<(i32, Uuid, DurableTaskBatchItem)>,
    ) -> Result<Vec<NewBatchStep>, DurableBodyError> {
        let Some((first, _, _)) = items.first() else {
            return Ok(Vec::new());
        };
        let stop = StopCheck::WithTheLock { step_seq: *first };
        if items.iter().any(|(_, _, item)| !item.end_hooks.is_empty()) {
            if let Err(refused) = self.fence_new_work_before_side_effects(stop).await {
                return Err(self.with_its_suspend_armed(refused));
            }
        }
        let root = CodecRoot::workflow_run(self.root_workflow_run_id);
        let mut steps = Vec::with_capacity(items.len());
        for (step_seq, input_digest, item) in items {
            let encoded = encode_stored_bytes(
                Some(self.codec.as_ref()),
                &item.plain_input,
                &CodecContext {
                    root,
                    role: CodecRole::Input,
                },
                Some(self.stored_value_limit),
            );
            let input = match encoded {
                Ok(encoded) => Ok(encoded),
                Err(err) => match step_input_not_encoded(step_seq, &err) {
                    StepInputNotStored::TooLarge(too_large) => Err(too_large),
                    StepInputNotStored::CallEnds(end) => {
                        let end = self.refusal_on_an_active_run(end, stop).await;
                        return Err(self.with_its_suspend_armed(end));
                    }
                },
            };
            let hooks = self
                .step_end_hooks(step_seq, StepCallKind::RunStep, &item.end_hooks)
                .await?;
            steps.push(NewBatchStep {
                step_seq,
                task_run_id: mint_step_task_run_id(
                    self.root_workflow_run_id,
                    self.wake_up.workflow_run_id(),
                    step_seq,
                )?,
                input_digest,
                input,
                hooks,
                priority_override: item.priority_override,
                limit_key_json: item.limit_key_json,
                deadline: item.deadline,
            });
        }
        Ok(steps)
    }

    /// Writes the steps `steps` in one transaction, with the pending end of the step
    /// before them when there is one, and registers them in the replay cursor.
    ///
    /// Errors: as [`Self::start_task`] in its transaction. Nothing is written, or the
    /// result of the commit is unknown.
    async fn start_group(
        &mut self,
        task_name: &str,
        candidates: &CallCandidates,
        steps: &[NewBatchStep],
    ) -> Result<(), DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction_that_writes_the_pending_end(&LOCK_WORKFLOW_RUN_EXCL, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );
        let written = match self
            .write_group_in(&mut tx, task_name, candidates, steps, deadline)
            .await
        {
            Ok(written) => written,
            Err(err) => {
                let _rolled_back = tx.roll_back(deadline).await;
                return Err(self.with_its_suspend_armed(err));
            }
        };
        tx.commit(deadline).await.map_err(BrokerError::from)?;
        crash_site(CrashPoint::AfterFrontierCommit);
        if written.owes_notices {
            self.note_owed_notices();
        }
        self.open_steps += written.started;
        self.failed_steps += written.refused;
        self.next_ended_rank += written.refused;
        for (step, outcome) in written.record {
            self.cursor.register_persisted_step(step, outcome);
        }
        Ok(())
    }

    /// The writes of one group in `tx`. The registry rows need no lock of the run, so
    /// they are read before it, and a refusal of the registry waits for the fence, as at
    /// a single start.
    async fn write_group_in(
        &self,
        tx: &mut Transaction<'_>,
        task_name: &str,
        candidates: &CallCandidates,
        steps: &[NewBatchStep],
        deadline: WorkDeadline,
    ) -> Result<step_batch_rows::WrittenGroup, DurableBodyError> {
        let first = steps.first().map_or(0, |step| step.step_seq);
        let request = DurableTaskRequest {
            candidates: candidates.clone(),
            ..DurableTaskRequest::new(task_name, Vec::new())
        };
        let registered = match self
            .registered_step_task_in(tx, first, &request, deadline)
            .await
        {
            Ok(registered) => Ok(registered),
            Err(DurableBodyError::Quarantine(refusal)) => Err(refusal),
            Err(failed) => return Err(failed),
        };
        let stop = StopCheck::WithTheLock { step_seq: first };
        let run = self
            .lock_and_fence_new_step_in_tx(tx, stop, deadline)
            .await?;
        let (now, _) = read_clock_and_stored_value_limit_in(tx, self.log, deadline).await?;
        let task = registered.map_err(DurableBodyError::Quarantine)?;
        let facts = GroupFacts {
            task: &task,
            now,
            next_ended_rank: run.next_ended_rank,
            deadline,
        };
        let limit =
            TargetRunLimit::of_columns(&format!("task {task_name:?}"), task.limit_columns())?;
        let digests = self.limit_digests_of(limit, steps)?;
        let hook_plan = self.hook_plan_of_group_in(tx, limit, &facts, steps).await?;
        let mut limit_keys: Vec<(i32, Uuid)> = limit
            .iter()
            .flat_map(|limit| {
                digests
                    .iter()
                    .flatten()
                    .map(|digest| (limit.run_limit_id, *digest))
            })
            .collect();
        limit_keys.extend(hook_plan.iter().flat_map(StepHookPlan::limit_keys));
        lock_limit_key_pairs_in(tx, self.log, &limit_keys, deadline).await?;
        let placed = self
            .place_steps_in(tx, &facts, (task_name, limit, &digests), steps)
            .await?;
        self.write_placed_steps_in(
            tx,
            &task,
            (task_name, now),
            &placed,
            hook_plan.as_ref(),
            deadline,
        )
        .await
        .map_err(Into::into)
    }

    /// The limit key of each step; none for a task without a run limit.
    ///
    /// Errors: the limit is keyed by an input field, and an item has no key value.
    fn limit_digests_of(
        &self,
        limit: Option<TargetRunLimit<'_>>,
        steps: &[NewBatchStep],
    ) -> Result<Vec<Option<Uuid>>, DurableBodyError> {
        let creating_run = self.wake_up.workflow_run_id();
        steps
            .iter()
            .map(|step| {
                limit
                    .map(|limit| {
                        step_limit_key_digest(limit, creating_run, step.limit_key_json.as_ref())
                    })
                    .transpose()
            })
            .collect()
    }

    /// The hooks of the steps that this transaction can refuse; none when no step has a
    /// hook, or when nothing can refuse one.
    async fn hook_plan_of_group_in(
        &self,
        tx: &mut Transaction<'_>,
        limit: Option<TargetRunLimit<'_>>,
        facts: &GroupFacts<'_>,
        steps: &[NewBatchStep],
    ) -> Result<Option<StepHookPlan>, BrokerError> {
        let can_be_refused = |step: &NewBatchStep| {
            limit.is_some()
                || step.input.is_err()
                || resolve_step_deadline(step.deadline, facts.now).is_err()
        };
        let lists: BTreeMap<i32, EndHookList> = steps
            .iter()
            .filter(|step| can_be_refused(step))
            .filter_map(|step| match &step.hooks {
                DeclaredEndHooks::NoHooks => None,
                DeclaredEndHooks::Listed(list) => Some((step.step_seq, list.clone())),
            })
            .collect();
        if lists.is_empty() {
            return Ok(None);
        }
        let run = self.wake_up.location();
        read_declared_step_hook_plans_in(tx, self.log, run, lists, facts.deadline)
            .await
            .map(Some)
    }

    /// The runs that ask for a place of `limit`: the steps that nothing else refuses. Pure.
    fn runs_that_arrive(
        &self,
        limit: Option<TargetRunLimit<'_>>,
        steps: &[NewBatchStep],
        at_start: &[Result<ResolvedStepDeadline, DateTime<Utc>>],
        digests: &[Option<Uuid>],
    ) -> Vec<NewRun> {
        steps
            .iter()
            .zip(at_start)
            .zip(digests)
            .filter_map(|((step, resolved), digest)| {
                let (limit, digest) = (limit?, (*digest)?);
                (resolved.is_ok() && step.input.is_ok()).then_some(NewRun {
                    run_id: step.task_run_id,
                    retention_class_id: self.wake_up.retention_class_id(),
                    run_limit_id: limit.run_limit_id,
                    limit_key_digest: digest,
                })
            })
            .collect()
    }

    /// Decides for each step whether it starts, waits for a limit place or is refused, in
    /// item order.
    ///
    /// Errors: a deadline that no due time can meet ([`InvalidDurableCall`]), or a failed
    /// statement.
    async fn place_steps_in<'a>(
        &self,
        tx: &mut Transaction<'_>,
        facts: &GroupFacts<'_>,
        (task_name, limit, digests): (&str, Option<TargetRunLimit<'_>>, &[Option<Uuid>]),
        steps: &'a [NewBatchStep],
    ) -> Result<Vec<PlacedStep<'a>>, DurableBodyError> {
        let at_start = deadlines_at_start(steps, facts.now)?;
        let arriving = self.runs_that_arrive(limit, steps, &at_start, digests);
        let kind = NewRunKind::TaskRuns;
        let arrivals = arrive_new_runs(tx, self.log, kind, &arriving, facts.deadline).await?;
        let mut next_rank = facts.next_ended_rank;
        let mut placed = Vec::with_capacity(steps.len());
        for ((step, resolved), digest) in steps.iter().zip(at_start).zip(digests) {
            if let Err(too_large) = &step.input {
                let code = BuiltInCode::StepInputRefused.as_str();
                let place = BatchPlace::refused(code, &too_large.message(), &mut next_rank);
                placed.push(PlacedStep { step, place });
                continue;
            }
            let place = match (resolved, limit, digest) {
                (Err(passed), _, _) => BatchPlace::refused(
                    DeadlineCause::DeadlinePassedBeforeAttempt.as_str(),
                    &format!(
                        "the deadline {passed} of task step {task_name:?} passed before its start"
                    ),
                    &mut next_rank,
                ),
                (Ok(resolved), Some(limit), Some(digest)) => {
                    match arrivals.of(step.task_run_id).map_err(BrokerError::from)? {
                        NewRunArrival::Refused => BatchPlace::refused(
                            BuiltInCode::RunLimitFull.as_str(),
                            &format!(
                                "task step {task_name:?} refused because run limit {:?} is full",
                                limit.limit_name
                            ),
                            &mut next_rank,
                        ),
                        NewRunArrival::Held { from } => {
                            let due_at = from.max(facts.now);
                            BatchPlace::Starts(step.entry(
                                facts,
                                resolved,
                                (due_at, None),
                                Some(*digest),
                            ))
                        }
                        NewRunArrival::Waiting { wait_seq } => BatchPlace::Starts(step.entry(
                            facts,
                            resolved,
                            (facts.now, Some(wait_seq)),
                            Some(*digest),
                        )),
                    }
                }
                (Ok(resolved), _, _) => {
                    BatchPlace::Starts(step.entry(facts, resolved, (facts.now, None), None))
                }
            };
            placed.push(PlacedStep { step, place });
        }
        Ok(placed)
    }
}

/// The deadline of each step that is due at `now`, or the deadline that passed. Pure.
///
/// Errors: a length that no due time can meet
/// ([`InvalidDurableCall::StepDeadlineNotAfterDueTime`]), or one that ends
/// after the latest readable time
/// ([`InvalidDurableCall::StepDeadlineOverMaximum`]).
fn deadlines_at_start(
    steps: &[NewBatchStep],
    now: DateTime<Utc>,
) -> Result<Vec<Result<ResolvedStepDeadline, DateTime<Utc>>>, DurableBodyError> {
    steps
        .iter()
        .map(|step| match resolve_step_deadline(step.deadline, now) {
            Ok(resolved) => Ok(Ok(resolved)),
            Err(NoTimeToBegin::DeadlinePassed { deadline }) => Ok(Err(deadline)),
            Err(NoTimeToBegin::LengthGivesNoLaterTime { due_at }) => {
                Err(DurableBodyError::InvalidCall(
                    InvalidDurableCall::StepDeadlineNotAfterDueTime { due_at },
                ))
            }
            Err(NoTimeToBegin::LaterThanReadable { deadline }) => {
                Err(DurableBodyError::InvalidCall(
                    InvalidDurableCall::StepDeadlineOverMaximum { deadline },
                ))
            }
        })
        .collect()
}

impl NewBatchStep {
    /// The stored input of a step that starts. Pure.
    ///
    /// Panics (a defect): the input is above the limit, and such a step is refused.
    pub(super) fn input_of_a_start(&self) -> &[u8] {
        match &self.input {
            Ok(input) => input,
            Err(too_large) => panic!("step {} starts, but {}", self.step_seq, too_large.message()),
        }
    }

    /// The queue entry and the task run of a step that starts, due at `due_at`, or that
    /// waits for a limit place with the number `wait_seq`. Pure.
    fn entry(
        &self,
        facts: &GroupFacts<'_>,
        at_start: ResolvedStepDeadline,
        (due_at, wait_seq): (DateTime<Utc>, Option<i64>),
        limit_key_digest: Option<Uuid>,
    ) -> StepEntry {
        let (run_due_at, resolved) = step_timing(self.deadline, facts.now, at_start, due_at);
        let (deadline, deadline_scope) = resolved.columns();
        StepEntry {
            limit_key_digest,
            due_at,
            run_due_at,
            deadline,
            deadline_scope,
            limit_wait_seq: wait_seq,
            priority: self.priority_override.unwrap_or(facts.task.priority),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_ends_before_the_item_that_passes_its_bytes_and_holds_at_least_one() {
        assert_eq!(groups_of(&[4, 4, 4], 8), vec![0..2, 2..3]);
        assert_eq!(groups_of(&[9, 1, 9], 8), vec![0..1, 1..2, 2..3]);
        assert_eq!(groups_of(&[1; 1_000], 8_000), vec![0..1_000]);
        assert_eq!(groups_of(&[], 8), Vec::<Range<usize>>::new());
    }

    #[test]
    fn a_batch_and_its_whole_list_have_one_to_their_maximum_of_items() {
        let batch = |items: usize, items_after: usize| DurableTaskBatch {
            task_name: "t".to_owned(),
            items: vec![
                DurableTaskBatchItem {
                    plain_input: Vec::new(),
                    priority_override: None,
                    limit_key_json: None,
                    end_hooks: Vec::new(),
                    deadline: None,
                };
                items
            ],
            items_after,
            candidates: crate::workflow_engine::durable::CallCandidates::NotDeclared,
        };
        for (items, after) in [(1, 0), (1_000, 9_000), (1, 9_999)] {
            assert!(
                check_count(&batch(items, after)).is_ok(),
                "{items}, {after}"
            );
        }
        for (items, after) in [(0, 0), (1_001, 0), (1, 10_000)] {
            assert!(
                check_count(&batch(items, after)).is_err(),
                "{items}, {after}"
            );
        }
    }
}
