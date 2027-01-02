//! The stop of started task steps of a durable run, in the transaction of its
//! caller. The call `stop_steps` and the drain of an ending stop a step the same
//! way:
//!
//! - A task run whose attempt has not begun is cancelled. The caller ends its step.
//! - A begun attempt is asked to stop, when the caller wants it. Its step stays
//!   open: the end of the attempt comes to the inbox of the run.
//! - A task run with no queue entry has ended. Its end is in the inbox already, and
//!   its step stays open for the next wake-up.
//!
//! `stop_steps` stops each step of its request in its one transaction. The drain stops
//! as many as its slice has room for ([`StopBound`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use perennial_core_model::core::defaults::END_BATCH_MAXIMUM;
use perennial_core_store::broker::terminalization::{
    lock_entries_of_several_ends, EndTaskRunItemOutcome,
};
use perennial_core_store::workflow_engine::slice_work::{PhaseRoom, SlicePiece};
use perennial_core_store::workflow_engine::stop_notices::{request_stops_in, StopRequestTime};

/// Who stops the steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStopper {
    /// The code of the run, with `stop_steps`.
    WorkflowCode,
    /// The ending of the run.
    Ending,
}

impl TaskStopper {
    /// The path that ends a cancelled task run. Pure.
    const fn ended_by(self) -> AttemptEndedBy {
        match self {
            Self::WorkflowCode => AttemptEndedBy::StoppedByWorkflowCode,
            Self::Ending => AttemptEndedBy::WorkflowRunEnding,
        }
    }

    /// The error code of a cancelled task run. Pure.
    const fn error_code(self) -> &'static str {
        match self {
            Self::WorkflowCode => ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
            Self::Ending => ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
        }
    }
}

/// What a stop does with an attempt that has begun.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BegunAttempts {
    /// It is asked to stop, with a notice to its worker.
    AskedToStop,
    /// It runs to its end.
    GoOn,
}

/// A started task step with its task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartedTaskStep {
    pub step_seq: i32,
    pub task_run_id: Uuid,
}

impl StartedTaskStep {
    /// The cancelled end of this step at the place `ended_rank`. Pure.
    pub(super) const fn cancelled_at(self, ended_rank: i32) -> StepEnd {
        StepEnd {
            step_seq: self.step_seq,
            kind: DurableStepKind::QueuedTask,
            task_run_id: Some(self.task_run_id),
            state: DurableStepState::Cancelled,
            ended_rank,
            value: StepEndValue::NotOnTheStepRow,
        }
    }
}

/// One stop: the run, its stopper, and the transaction's facts. The caller holds
/// the row of the run locked and lock X of the run.
pub(super) struct TaskStop<'a> {
    pub log: StatementLog,
    pub run: WorkflowRunLocation,
    pub codec: &'a dyn ValueCodec,
    pub stopper: TaskStopper,
    pub(super) begun_attempts: BegunAttempts,
    /// The time that the caller read under the lock of the run.
    pub at: DateTime<Utc>,
    pub deadline: WorkDeadline,
}

/// How many task runs one stop cancels.
pub(super) enum StopBound<'a> {
    /// The task run of each step. The caller names at most [`STOP_STEPS_MAXIMUM`]
    /// steps.
    EachStep,
    /// Those of the first steps that the slice has `room` for, under at most
    /// [`FRONTIER_TARGETS_MAXIMUM`] limit keys together: the lock budget of a seat
    /// (`perennial check --live`) counts this many.
    OneSlice {
        room: &'a mut PhaseRoom,
        hooks: &'a StepHookPlan,
    },
}

/// Whether a stop left steps whose attempt has not begun.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StopRest {
    #[default]
    Nothing,
    /// The slice had no room, or no limit key lock, for the first of them.
    Steps,
    /// A task run's end leaf is not made yet: maintenance creates it and the
    /// caller tries again after a delay.
    LeafNotMade { task_run_id: Uuid },
}

/// What a stop did.
#[derive(Debug, Default)]
pub(super) struct StoppedTaskSteps {
    /// The steps whose task run ended cancelled, in the order of the request. The
    /// caller writes their ends.
    pub cancelled: Vec<StartedTaskStep>,
    /// Whether the stop owes notices: the caller pokes the notice pump after its
    /// commit.
    pub owes_notices: bool,
    pub rest: StopRest,
}

/// A started task step whose attempt has not begun.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct NotBegunStep {
    step: StartedTaskStep,
    /// The limit key of its task run; `None` for one with no run limit.
    limit_key: Option<(i32, Uuid)>,
}

/// The first steps of `not_begun` that a stop with `bound` cancels, and whether it leaves
/// some. A step that stays ends the choice, so the steps end in their order, however many
/// stops end them. Reads the monotonic clock.
fn first_steps(
    mut not_begun: Vec<NotBegunStep>,
    bound: StopBound<'_>,
) -> (Vec<NotBegunStep>, StopRest) {
    let (room, hooks) = match bound {
        StopBound::EachStep => return (not_begun, StopRest::Nothing),
        StopBound::OneSlice { room, hooks } => (room, hooks),
    };
    let mut keys: BTreeSet<(i32, Uuid)> = BTreeSet::new();
    let with_a_lock = not_begun
        .iter()
        .take_while(|step| match step.limit_key {
            Some(key) if keys.len() < FRONTIER_TARGETS_MAXIMUM => {
                let _is_new = keys.insert(key);
                true
            }
            Some(key) => keys.contains(&key),
            None => true,
        })
        .count();
    let mut with_room = 0;
    for batch in not_begun[..with_a_lock].chunks(END_BATCH_MAXIMUM) {
        let hook_runs: usize = batch
            .iter()
            .map(|found| hooks.hook_count_of(found.step.step_seq))
            .sum();
        if !room.take(SlicePiece::with_statements(batch.len() + hook_runs)) {
            break;
        }
        with_room += batch.len();
    }
    let rest = match with_room == not_begun.len() {
        true => StopRest::Nothing,
        false => StopRest::Steps,
    };
    not_begun.truncate(with_room);
    (not_begun, rest)
}

/// The steps of a stop by the state of their queue entries.
#[derive(Debug, Default)]
struct FoundSteps {
    not_begun: Vec<NotBegunStep>,
    /// The task runs whose attempt runs.
    begun: Vec<Uuid>,
}

impl TaskStop<'_> {
    /// Stops `steps`: it cancels the task runs of those that `bound` allows, in their
    /// order, and asks every begun attempt. It locks the limit keys of the task runs
    /// that it cancels together with `hook_keys` (the keys of the end hooks that the
    /// caller starts), before it writes an in-flight row: the caller writes its own
    /// in-flight rows after this call.
    ///
    /// Effects: ends task runs, takes their items out of the inbox of the run, asks
    /// begun attempts to stop, and owes notices. It ends no step. It does not
    /// commit. [`LeafAnswer::LeafGone`]: an item's end leaf is gone from an
    /// uncovered window, so the caller rolls back and answers that the run is absent.
    ///
    /// Errors: a statement failed; the caller rolls back.
    pub(super) async fn stop_in(
        &self,
        tx: &mut Transaction<'_>,
        steps: &[StartedTaskStep],
        hook_keys: &[(i32, Uuid)],
        bound: StopBound<'_>,
    ) -> Result<LeafAnswer<StoppedTaskSteps>, BrokerError> {
        let FoundSteps { not_begun, begun } = self.find_in(tx, steps).await?;
        let (not_begun, slice_rest) = first_steps(not_begun, bound);
        if !not_begun.is_empty() {
            // The registration of the code can wait for another writer, so it comes
            // before the limit key locks.
            let code = self.stopper.error_code();
            let _code_id =
                lookup_engine_error_code_id_in(tx, self.log, code, self.deadline).await?;
        }
        let keys: Vec<(i32, Uuid)> = not_begun
            .iter()
            .filter_map(|not_begun| not_begun.limit_key)
            .chain(hook_keys.iter().copied())
            .collect();
        lock_limit_key_pairs_in(tx, self.log, &keys, self.deadline).await?;
        let to_ask = match self.begun_attempts {
            BegunAttempts::AskedToStop => begun,
            BegunAttempts::GoOn => Vec::new(),
        };
        if !not_begun.is_empty() && !to_ask.is_empty() {
            // The ends lock the names of tasks, and a registration locks entries that run
            // before names. So the entries of the ends and of the requests come first.
            let entries: Vec<Uuid> = not_begun
                .iter()
                .map(|found| found.step.task_run_id)
                .chain(to_ask.iter().copied())
                .collect();
            lock_entries_of_several_ends(tx, self.log, &entries, self.deadline).await?;
        }
        let mut stopped = match self.cancel_in(tx, &not_begun).await? {
            LeafAnswer::Answered(stopped) => stopped,
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        };
        if slice_rest == StopRest::Steps {
            stopped.rest = StopRest::Steps;
        }
        if !to_ask.is_empty() {
            self.ask_to_stop_in(tx, &to_ask).await?;
            stopped.owes_notices = true;
        }
        Ok(LeafAnswer::Answered(stopped))
    }

    /// Reads the queue entries of `steps`. Reads only.
    async fn find_in(
        &self,
        tx: &mut Transaction<'_>,
        steps: &[StartedTaskStep],
    ) -> Result<FoundSteps, BrokerError> {
        let mut found = FoundSteps::default();
        if steps.is_empty() {
            return Ok(found);
        }
        let task_runs: Vec<Uuid> = steps.iter().map(|step| step.task_run_id).collect();
        let peek = PEEK_OPEN_TASK_ATTEMPTS.bind().value(&task_runs).finish();
        let rows = query_in(tx, self.log, &peek, self.deadline).await?;
        let mut entries: HashMap<Uuid, (i16, Option<(i32, Uuid)>)> =
            HashMap::with_capacity(rows.len());
        for row in &rows {
            let task_run: Uuid = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "task_run_id")?;
            let state: i16 = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "state")?;
            let limit: Option<i32> = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "run_limit_id")?;
            let digest: Option<Uuid> = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "limit_key_digest")?;
            let _one_entry_each = entries.insert(task_run, (state, limit.zip(digest)));
        }
        for step in steps {
            match entries.get(&step.task_run_id) {
                // Waiting, claimed, parked, waiting for a limit place, or due later:
                // no attempt runs.
                Some((1 | 2 | 4 | 6 | 7, limit_key)) => found.not_begun.push(NotBegunStep {
                    step: *step,
                    limit_key: *limit_key,
                }),
                Some((3, _)) => found.begun.push(step.task_run_id),
                // Asked to stop already, or ended.
                Some(_) | None => {}
            }
        }
        Ok(found)
    }

    /// Cancels the task runs of `not_begun`, and deletes the inbox items that their
    /// ends wrote for the run: the caller ends the steps itself.
    async fn cancel_in(
        &self,
        tx: &mut Transaction<'_>,
        not_begun: &[NotBegunStep],
    ) -> Result<LeafAnswer<StoppedTaskSteps>, BrokerError> {
        if not_begun.is_empty() {
            return Ok(LeafAnswer::Answered(StoppedTaskSteps::default()));
        }
        let class_id = self.run.retention_class_id;
        let (ended_by, code) = (self.stopper.ended_by(), self.stopper.error_code());
        let items: Vec<EndTaskRunItem> = not_begun
            .iter()
            .map(|found| {
                EndTaskRunItem::cancelled(found.step.task_run_id, class_id, ended_by, code)
                    .with_key(perennial_core_store::broker::terminalization::RunKey::NoKey)
            })
            .collect();
        let options = EndBatchOptions::of_run_locked_at(self.at);
        let end = end_task_runs_in_tx(
            tx,
            self.log,
            Some(self.codec),
            &items,
            options,
            self.deadline,
        );
        let ended = end.await?;
        let mut applied: BTreeSet<Uuid> = BTreeSet::new();
        let mut leaf_not_made: Option<Uuid> = None;
        for (task_run, outcome) in ended.results {
            match outcome {
                EndTaskRunItemOutcome::Applied { .. }
                | EndTaskRunItemOutcome::AlreadyApplied { .. } => {
                    let _ = applied.insert(task_run);
                }
                EndTaskRunItemOutcome::LeafGone { .. } => return Ok(LeafAnswer::LeafGone),
                EndTaskRunItemOutcome::LeafNotMade { .. } => {
                    let _ = leaf_not_made.get_or_insert(task_run);
                }
                EndTaskRunItemOutcome::LostClaim { .. }
                | EndTaskRunItemOutcome::SourceStateConflict { .. }
                | EndTaskRunItemOutcome::TaskAbsent => {}
            }
        }
        let cancelled: Vec<StartedTaskStep> = not_begun
            .iter()
            .map(|found| found.step)
            .filter(|step| applied.contains(&step.task_run_id))
            .collect();
        if !cancelled.is_empty() {
            let step_seqs: Vec<i32> = cancelled.iter().map(|step| step.step_seq).collect();
            let delete = DELETE_INBOX_BY_STEPS
                .bind()
                .value(&self.run.workflow_run_id)
                .value(&step_seqs)
                .finish();
            let _deleted: u64 = execute_in(tx, self.log, &delete, self.deadline).await?;
        }
        let rest = match leaf_not_made {
            Some(task_run_id) => StopRest::LeafNotMade { task_run_id },
            None => StopRest::Nothing,
        };
        Ok(LeafAnswer::Answered(StoppedTaskSteps {
            cancelled,
            owes_notices: ended.emitted_notices,
            rest,
        }))
    }

    /// Asks the attempts of the task runs `begun` to stop, with a notice for each.
    async fn ask_to_stop_in(
        &self,
        tx: &mut Transaction<'_>,
        begun: &[Uuid],
    ) -> Result<(), BrokerError> {
        let _stopped = request_stops_in(
            tx,
            self.log,
            begun,
            self.stopper.ended_by(),
            StopRequestTime::RunLocked(self.at),
            self.deadline,
        )
        .await?;
        Ok(())
    }
}
