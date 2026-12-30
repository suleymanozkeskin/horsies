//! The drain of a durable run in its ending: its open steps end, are let go, or are
//! asked to stop, and the run ends when no step is open.
//!
//! The work of one drain transaction, in its order:
//! 1. The task runs whose attempt has not begun are cancelled. An ending that
//!    includes the running steps asks the begun attempts to stop.
//! 2. The open wait of the run is cancelled, and the run waits on no other run any
//!    more. The child runs that go on after the end of the run are released.
//! 3. The inline and database steps between two attempts end.
//! 4. The end hooks of the steps that ended start.
//!
//! The other child runs get the cancel after the commit. A child that goes on, and that
//! a pause of this run holds, gets the resume first: this drain releases no child and
//! sends the resume, and the next one, due at once, goes on.
//!
//! # The bound of a drain
//!
//! One drain transaction is one slice. It ends as many steps as it has room for
//! ([`PhaseRoom`]), in the order of the list above. When it leaves some, the run stays
//! in its ending, the wake-up yields, and the next one, due at once, goes on. The
//! children get the cancel from the drain that leaves no step. Between two drains the
//! run is in its ending with a part of its steps ended: no body runs, a worker that takes
//! a task run of such a run ends it without an attempt, and each step that ended has its
//! event and its hook runs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::deferred_call::{suspend_to_call_again, yield_at_once};
use super::task_stops::{
    BegunAttempts, StartedTaskStep, StopBound, StopRest, TaskStop, TaskStopper,
};
use super::*;
use crate::durable::child_cascade::children_held_by_the_parent_in;
use perennial_core_store::workflow_engine::slice_work::{PhaseRoom, SlicePiece};
use perennial_core_store::workflow_engine::step_events::record_released_children_in;

/// The wake-up that drains its run, and the deadline of its transaction.
#[derive(Clone, Copy)]
struct DrainingWakeUp<'a> {
    log: StatementLog,
    leaves: &'a LeafNames,
    begun: &'a BegunWakeUp,
    codec: &'a dyn ValueCodec,
    deadline: WorkDeadline,
}

impl DrainingWakeUp<'_> {
    const fn run(&self) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: self.begun.workflow_run_id,
            retention_class_id: self.begun.retention_class_id,
        }
    }
}

/// What the locked part of a drain found: the run gone, the claim lost (nothing
/// written in either), or the drain's facts for the end.
enum DrainLock {
    RunAbsent,
    LostClaim,
    Drained(DrainedRun),
}

/// What a drain transaction left for the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainRest {
    Nothing,
    /// Open steps that it had no room for.
    Steps,
    /// A task run's end leaf is not made yet: maintenance creates it and the
    /// run tries again after a delay.
    WaitForLeaf,
}

/// A run after one drain transaction, as its locked row shows it.
struct DrainedRun {
    rest: DrainRest,
    open_steps: i32,
    ending: EndingFacts,
    result_or_error: Option<Vec<u8>>,
    /// The cancel of the child runs that end with the run.
    cascades: ChildCascades,
    owes_notices: bool,
}

/// Drains the ending of the run of `begun`: ends or stops its open steps
/// by the ending's task policy, and ends the run with the ending's end and
/// stored result once no step is open. It yields the wake-up when one transaction had
/// no room for every step, and else suspends it. The end, the policy and the result
/// are the facts of the locked run row, never of a copy that the turn read earlier.
///
/// A run that is gone answers `RunAbsent` and a wake-up that lost its claim
/// answers `LostClaim`; both write nothing.
pub(super) async fn drive_ending_drain(
    pool: &CorePool,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
    steps: &[RecordedStepRow],
    codec: &dyn ValueCodec,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<DurableTurnOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let wake_up = DrainingWakeUp {
        log,
        leaves,
        begun,
        codec,
        deadline,
    };
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);
    let drained = match Box::pin(drain_in(&mut tx, &wake_up, steps)).await {
        Ok(DrainLock::Drained(drained)) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            drained
        }
        Ok(DrainLock::RunAbsent) => {
            roll_back(tx, deadline).await?;
            return Ok(DurableTurnOutcome::RunAbsent);
        }
        Ok(DrainLock::LostClaim) => {
            roll_back(tx, deadline).await?;
            return Ok(DurableTurnOutcome::LostClaim);
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            return Err(err);
        }
    };
    if !drained.cascades.is_empty() {
        let parent = leaves.parent_run(begun);
        let deliver = deliver_child_cascades(pool, &mut conn, log, parent, &drained.cascades);
        Box::pin(deliver).await?;
    }
    drop(conn);
    if drained.owes_notices || !drained.cascades.is_empty() {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
    }
    let leave = leave_drained_run(pool, log, begun, &drained, steps_recorded, notice_pump);
    Box::pin(leave).await
}

/// Ends the drained run when no step is open. It yields when the drain left steps that
/// the next one ends, and else suspends the wake-up: the ends of the open steps come to
/// the inbox.
async fn leave_drained_run(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    drained: &DrainedRun,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<DurableTurnOutcome, BrokerError> {
    match drained.rest {
        DrainRest::Steps => return yield_at_once(pool, log, begun, steps_recorded).await,
        DrainRest::WaitForLeaf => {
            return suspend_to_call_again(pool, log, begun, steps_recorded).await;
        }
        DrainRest::Nothing => {}
    }
    if drained.open_steps <= 0 {
        // The run went through its ending, whose event names the cause: the
        // end event is 'ended'.
        return finish_end_durable_run(
            pool,
            log,
            begun,
            drained.ending.intended_end().to_db_code(),
            drained.result_or_error.as_deref(),
            Some(drained.ending.task_policy().to_db_code()),
            WorkflowStateChangeCause::Ended.to_db_code(),
            steps_recorded,
            notice_pump,
        )
        .await;
    }
    let request = SuspendWakeUpRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        steps_recorded,
        next_due_at: None,
        next_route_id: None,
    };
    let released = suspend_wake_up(pool, log, &request).await?;
    let ending = DurableTurnOutcome::Ending {
        steps_recorded,
        open_steps_remaining: drained.open_steps,
    };
    turn_outcome_of_release(begun, released, ending)
}

/// Locks the run, and ends its open steps as far as the slice has room. `steps` are the
/// steps of its active segment as this wake-up holds them. It does not commit.
///
/// Errors: a statement failed, or a stored fact of the run broke its contract. The
/// caller rolls back.
async fn drain_in(
    tx: &mut Transaction<'_>,
    wake_up: &DrainingWakeUp<'_>,
    steps: &[RecordedStepRow],
) -> Result<DrainLock, BrokerError> {
    let DrainingWakeUp {
        log,
        leaves,
        begun,
        deadline,
        ..
    } = *wake_up;
    let load = load_ending_run_in(tx, log, &leaves.run_leaf, wake_up.run(), deadline);
    let loaded = match load.await? {
        LeafAnswer::Answered(Some(loaded)) => loaded,
        LeafAnswer::Answered(None) | LeafAnswer::LeafGone => return Ok(DrainLock::RunAbsent),
    };
    if !loaded.run.is_claimed_by(begun) {
        return Ok(DrainLock::LostClaim);
    }
    let lock = LOCK_WORKFLOW_RUN_EXCL
        .bind()
        .value(&LOCK_NS_WORKFLOW_RUN)
        .value(&begun.workflow_run_id)
        .finish();
    let _locked = query_in(tx, log, &lock, deadline).await?;
    let (at, _limit) = read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let drain = drain_locked_run_in(tx, wake_up, loaded, at, steps);
    Box::pin(drain).await
}

/// The statement that reads an [`EndingRun`].
const LOAD_ENDING_RUN: &str = "durable_drain_load_ending_run";

/// A durable run with its stored end, which the end of the run writes again.
struct EndingRun {
    run: DurableRunRow,
    result_or_error: Option<Vec<u8>>,
}

/// Reads and locks the durable run at `location` and its stored end from
/// `run_leaf`; `None` when the leaf has no row of it. A leaf that is gone is
/// [`LeafAnswer::LeafGone`]. A drain runs a few times for a run, so no connection
/// holds the statement prepared. It reads no input.
///
/// Errors: the statement failed, or the row does not decode.
async fn load_ending_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<EndingRun>>, BrokerError> {
    let sql = durable_run_select(run_leaf, "result_or_error", " FOR UPDATE");
    let rows = match query_unnamed_in(
        tx,
        log,
        LOAD_ENDING_RUN,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::from(err)),
    };
    let Some(row) = rows.first() else {
        return Ok(LeafAnswer::Answered(None));
    };
    Ok(LeafAnswer::Answered(Some(EndingRun {
        run: durable_run_row_of(row, LOAD_ENDING_RUN, location.workflow_run_id)?,
        result_or_error: get_col(row, LOAD_ENDING_RUN, "result_or_error")?,
    })))
}

/// Ends the open steps of the run `loaded`, which the caller locked and read in its ending `at`, as
/// far as the slice has room.
///
/// Errors: as [`drain_in`].
async fn drain_locked_run_in(
    tx: &mut Transaction<'_>,
    wake_up: &DrainingWakeUp<'_>,
    loaded: EndingRun,
    at: DateTime<Utc>,
    steps: &[RecordedStepRow],
) -> Result<DrainLock, BrokerError> {
    let EndingRun {
        run,
        result_or_error,
    } = loaded;
    let mut run = run.with_the_counters_of_now(steps);
    let (log, deadline) = (wake_up.log, wake_up.deadline);
    let location = wake_up.run();
    let steps_leaf = &wake_up.leaves.steps_leaf;
    let ending = EndingFacts::of_run(
        LOAD_ENDING_RUN,
        run.id,
        run.state,
        run.intended_end,
        run.ending_task_policy,
    )?;
    let mut open = OpenSteps::of(run.id, steps)?;
    let with_work = open_steps_with_work(steps);
    let read = read_step_hook_plan_in(tx, log, steps_leaf, location, &with_work, deadline);
    let hooks = read.await?;
    let stop = TaskStop {
        log,
        run: location,
        codec: wake_up.codec,
        stopper: TaskStopper::Ending,
        begun_attempts: match ending.task_policy() {
            EndingTaskPolicy::IncludeRunning => BegunAttempts::AskedToStop,
            EndingTaskPolicy::WaitingOrClaimedOnly => BegunAttempts::GoOn,
        },
        at,
        deadline,
    };
    let mut room = PhaseRoom::of(deadline);
    let hook_keys = hooks.limit_keys();
    let bound = StopBound::OneSlice {
        room: &mut room,
        hooks: &hooks,
    };
    let stopped = match Box::pin(stop.stop_in(tx, &open.tasks, &hook_keys, bound)).await? {
        LeafAnswer::Answered(stopped) => stopped,
        LeafAnswer::LeafGone => return Ok(DrainLock::RunAbsent),
    };
    let parent = wake_up.leaves.parent_run(wake_up.begun);
    let going_on: Vec<Uuid> = open
        .released_children
        .iter()
        .map(|(_, child)| *child)
        .collect();
    let held = children_held_by_the_parent_in(tx, log, parent, &going_on, deadline).await?;
    let before = match held.is_empty() {
        true => stopped.rest,
        false => StopRest::Steps,
    };
    let rest = open.keep_what_has_room(before, &mut room, &hooks);
    let end = end_steps_in(tx, wake_up, at, &mut run, &open, &stopped.cancelled);
    let ended = Box::pin(end).await?;
    write_drained_counters_in(tx, wake_up, &run).await?;
    let start_hooks = hooks.start_for_ended_in(tx, log, &ended, at, deadline);
    let _hook_reports = Box::pin(start_hooks).await?;
    Ok(DrainLock::Drained(DrainedRun {
        rest,
        open_steps: run.open_steps,
        ending,
        result_or_error,
        cascades: open.commands_of_children(rest, ending.task_policy(), &held),
        owes_notices: stopped.owes_notices || !open.between_attempts.is_empty(),
    }))
}

/// The open steps of a run in its ending, by what the drain does with them; each
/// list is in the order of the steps.
#[derive(Debug, Default)]
struct OpenSteps {
    /// The step of the call at which the body stands: a sleep or a wait.
    waits: Vec<(i32, DurableStepKind)>,
    tasks: Vec<StartedTaskStep>,
    /// Inline and database steps. Their attempts run inside a wake-up of this run,
    /// and this wake-up drains: no attempt is in flight.
    between_attempts: Vec<StepBetweenAttempts>,
    /// The child steps whose child run goes on after the end of the run.
    released_children: Vec<(i32, Uuid)>,
    /// The child runs that end with the run.
    cancelled_children: Vec<Uuid>,
}

impl OpenSteps {
    /// The open steps of `steps`, the active segment of durable run `run_id`. Pure.
    ///
    /// Errors: a started step names no work, or a child step says not what happens
    /// to its child at the end of the run.
    fn of(run_id: Uuid, steps: &[RecordedStepRow]) -> Result<Self, BrokerError> {
        let mut open = Self::default();
        for step in steps.iter().filter(|step| !step.state.is_ended()) {
            let task_run = || {
                step.task_run_id
                    .ok_or_else(|| started_step_without_work(run_id, step, "task_run_id"))
            };
            match step.kind {
                DurableStepKind::Sleep
                | DurableStepKind::StopSteps
                | DurableStepKind::WaitFirst
                | DurableStepKind::WaitAll => open.waits.push((step.step_seq, step.kind)),
                DurableStepKind::QueuedTask => open.tasks.push(StartedTaskStep {
                    step_seq: step.step_seq,
                    task_run_id: task_run()?,
                }),
                DurableStepKind::InlineTask | DurableStepKind::DatabaseTask => {
                    open.between_attempts.push(StepBetweenAttempts {
                        step_seq: step.step_seq,
                        task_run_id: task_run()?,
                    });
                }
                DurableStepKind::ChildWorkflow => open.add_child(run_id, step)?,
                // No open work of these kinds is ended by the drain.
                DurableStepKind::SignalWait
                | DurableStepKind::RecordedCommand
                | DurableStepKind::PublishedValue
                | DurableStepKind::RecordedValue
                | DurableStepKind::SignalReply
                | DurableStepKind::RecordedRead
                | DurableStepKind::SignalOrStart
                | DurableStepKind::Signal
                | DurableStepKind::JoinNode
                | DurableStepKind::Send
                | DurableStepKind::Start => {}
            }
        }
        Ok(open)
    }

    /// Adds the started child step `step`, by the policy of its child at the end of
    /// its parent. Pure.
    fn add_child(&mut self, run_id: Uuid, step: &RecordedStepRow) -> Result<(), BrokerError> {
        let child = step
            .child_workflow_run_id
            .ok_or_else(|| started_step_without_work(run_id, step, "child_workflow_run_id"))?;
        // `start_child` writes the metadata of every child step.
        let metadata = step.metadata.as_ref().ok_or_else(|| {
            ContractBreach::fact_missing(
                format!("child step {} of durable run {run_id}", step.step_seq),
                "metadata with its policy at the end of its parent",
            )
        })?;
        match metadata.when_parent_ends {
            ChildAtParentEnd::Cancel => self.cancelled_children.push(child),
            ChildAtParentEnd::KeepRunning => self.released_children.push((step.step_seq, child)),
        }
        Ok(())
    }

    /// The resume of the child runs `held`, which a pause of the run holds and which go
    /// on after it; and the cancel of the child runs that end with the run, from the drain
    /// that leaves no step (none from a drain that leaves some). Pure.
    fn commands_of_children(
        &self,
        rest: DrainRest,
        policy: EndingTaskPolicy,
        held: &[Uuid],
    ) -> ChildCascades {
        let mut cascades = ChildCascades::default();
        for child in held {
            cascades.send(*child, ChildCommand::Resume);
        }
        match rest {
            DrainRest::Steps | DrainRest::WaitForLeaf => {}
            DrainRest::Nothing => {
                for child in &self.cancelled_children {
                    cascades.send(*child, ChildCommand::Cancel(policy));
                }
            }
        }
        cascades
    }

    /// Keeps the kept children and then the steps between two attempts that the slice
    /// has `room` for, and answers whether the drain leaves a step. It keeps none of them
    /// when steps before them stay (`before`: the stop of the task steps left some, or a
    /// child waits for its resume): the steps get their end places in one order, however
    /// many drains end them. Reads the monotonic clock.
    fn keep_what_has_room(
        &mut self,
        before: StopRest,
        room: &mut PhaseRoom,
        hooks: &StepHookPlan,
    ) -> DrainRest {
        // A kept child has the event of its step and the one that names the child.
        let children = self.released_children.iter().map(|(step_seq, _child)| {
            SlicePiece::in_set_statements(2 + hooks.hook_count_of(*step_seq))
        });
        let steps = self
            .between_attempts
            .iter()
            .map(|step| SlicePiece::with_statements(hooks.hook_count_of(step.step_seq)));
        let kept = match before {
            StopRest::Steps | StopRest::LeafNotMade { .. } => 0,
            StopRest::Nothing => children
                .chain(steps)
                .take_while(|piece| room.take(*piece))
                .count(),
        };
        let (children, steps) = (self.released_children.len(), self.between_attempts.len());
        self.released_children.truncate(kept);
        self.between_attempts
            .truncate(kept.saturating_sub(children));
        match (before, kept == children + steps) {
            (StopRest::Nothing, true) => DrainRest::Nothing,
            (StopRest::Steps, _) | (StopRest::Nothing, false) => DrainRest::Steps,
            (StopRest::LeafNotMade { .. }, _) => DrainRest::WaitForLeaf,
        }
    }
}

/// Ends the open wait of the run and the steps of `cancelled_tasks`, whose task runs
/// ended cancelled at `at`, and releases the children that go on; then it ends the
/// steps between two attempts. The steps get their end places in this order. It gives
/// the steps that ended, and counts them in `run`.
///
/// Errors: a statement failed, or as [`write_step_ends_in`] and
/// [`end_step_between_attempts_in`].
async fn end_steps_in(
    tx: &mut Transaction<'_>,
    wake_up: &DrainingWakeUp<'_>,
    at: DateTime<Utc>,
    run: &mut DurableRunRow,
    open: &OpenSteps,
    cancelled_tasks: &[StartedTaskStep],
) -> Result<Vec<i32>, BrokerError> {
    let (log, leaves, deadline) = (wake_up.log, wake_up.leaves, wake_up.deadline);
    let scope = leaves.step_event_scope(wake_up.begun);
    cancel_waits_in(tx, wake_up, &open.waits).await?;
    let mut ends: Vec<StepEnd> = Vec::new();
    for (step_seq, kind) in &open.waits {
        ends.push(StepEnd {
            step_seq: *step_seq,
            kind: *kind,
            task_run_id: None,
            state: DurableStepState::Cancelled,
            ended_rank: run.count_step_end(),
            value: StepEndValue::NotOnTheStepRow,
        });
    }
    for step in cancelled_tasks {
        ends.push(step.cancelled_at(run.count_step_end()));
    }
    for (step_seq, _child) in &open.released_children {
        ends.push(StepEnd {
            step_seq: *step_seq,
            kind: DurableStepKind::ChildWorkflow,
            task_run_id: None,
            state: DurableStepState::KeptRunning,
            ended_rank: run.count_step_end(),
            value: StepEndValue::NotOnTheStepRow,
        });
    }
    write_step_ends_in(
        tx,
        log,
        leaves.step_end_leaves(),
        scope,
        &ends,
        at,
        deadline,
    )
    .await?;
    record_released_children_in(tx, log, scope, &open.released_children, at, deadline).await?;
    let mut ended: Vec<i32> = ends.iter().map(|end| end.step_seq).collect();
    for step in &open.between_attempts {
        let end = EndByWakeUp {
            run_locked_at: at,
            ended_rank: run.count_step_end(),
        };
        let steps_leaf = &leaves.steps_leaf;
        end_step_between_attempts_in(tx, log, wake_up.run(), steps_leaf, *step, end, deadline)
            .await?;
        ended.push(step.step_seq);
    }
    Ok(ended)
}

/// Deletes the open waits of `waits` with the answers that they hold, and every
/// waiter row of the run: an ending ends every wait.
///
/// Errors: a statement failed.
async fn cancel_waits_in(
    tx: &mut Transaction<'_>,
    wake_up: &DrainingWakeUp<'_>,
    waits: &[(i32, DurableStepKind)],
) -> Result<(), BrokerError> {
    let (log, deadline) = (wake_up.log, wake_up.deadline);
    let run_id = wake_up.begun.workflow_run_id;
    if !waits.is_empty() {
        let step_seqs: Vec<i32> = waits.iter().map(|(step_seq, _kind)| *step_seq).collect();
        let delete = DELETE_OPEN_WAITS
            .bind()
            .value(&run_id)
            .value(&step_seqs)
            .finish();
        let _deleted: u64 = execute_in(tx, log, &delete, deadline).await?;
        delete_member_answers_in_tx(tx, log, run_id, &step_seqs, deadline).await?;
    }
    let delete = DELETE_OWN_CHANGE_WAITERS.bind().value(&run_id).finish();
    let _deleted: u64 = execute_in(tx, log, &delete, deadline).await?;
    Ok(())
}

/// Writes the step counters of `run` to its row.
///
/// Errors: the statement failed.
async fn write_drained_counters_in(
    tx: &mut Transaction<'_>,
    wake_up: &DrainingWakeUp<'_>,
    run: &DurableRunRow,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE perennial.{} SET open_steps = $3, next_ended_rank = $4 \
         WHERE id = $1 AND retention_class_id = $2",
        wake_up.leaves.run_leaf
    );
    execute_unnamed_in(
        tx,
        wake_up.log,
        "durable_ending_update_run",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &wake_up.begun.workflow_run_id,
            &wake_up.begun.retention_class_id,
            &run.open_steps,
            &run.next_ended_rank,
        ],
        wake_up.deadline,
    )
    .await?;
    Ok(())
}
