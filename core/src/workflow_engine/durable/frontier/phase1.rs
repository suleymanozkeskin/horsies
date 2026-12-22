//! Phase 1 of a durable wake-up: in one transaction, load the active
//! segment, recover the lost inline step attempts, consume the inbox, settle
//! the open wait, resolve the due sleeps and the open `stop_steps`, and write
//! the run counters. It does not commit the transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::broker::claims::load_retention_classes_in;
use crate::catalog::{CancelCause, DeadlineCause, RunEndKind};
use crate::db::Row;
use crate::workflow_engine::child_cascade::{
    keep_carried_items_in, write_change_by_parent_in, ChangeByParent,
};
use crate::workflow_engine::child_failure::{child_run_failure_in, ChildRunFailure, EndedChild};
use crate::workflow_engine::durable::waits::{LockedTargets, OpenWaitSettled};
use crate::workflow_engine::hooks::end_cause::{
    cancel_cause_of_stopper, read_run_ending_event_in, run_end_cause, ResolvedEndCause,
};
use crate::workflow_engine::signals::target_run::workflow_run_leaves_in;
use crate::workflow_engine::step_events::{
    record_duplicate_inbox_item_in, record_durable_step_change_in, DroppedInboxKind, StepEventScope,
};
use crate::workflow_engine::steps::owe_start_notices_on_routes_in;

/// What phase 1 found.
pub(super) enum Phase1Result {
    Ready(Box<Phase1Output>),
    LostClaim,
    RunAbsent,
}

/// Whether the wake-up of an active run has work for the body after phase 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BodyAfterPhase1 {
    Runs,
    /// The body stands at the open wait of the step `step_seq`, and the items of
    /// this wake-up gave that wait no answer. The body would replay up to the
    /// wait and suspend there again.
    StaysAtItsWait {
        step_seq: i32,
        reason: DurableSuspendReason,
        due_at: Option<DateTime<Utc>>,
    },
}

pub(super) struct Phase1Output {
    pub(super) run: DurableRunRow,
    pub(super) version_meta: VersionMeta,
    pub(super) stored_value_limit: usize,
    pub(super) steps: Vec<RecordedStepRow>,
    pub(super) outcomes: Vec<RecordedStepOutcomeRow>,
    pub(super) cancelled_step_causes: HashMap<i32, (Option<CancelCause>, Option<DeadlineCause>)>,
    pub(super) child_cascades: ChildCascades,
    pub(super) emitted_notices: bool,
    pub(super) quarantine_defect: Option<QuarantineDetail>,
    pub(super) body: BodyAfterPhase1,
    pub(super) phase1_steps_recorded: i32,
    /// The steps that were open with work when phase 1 read them, with their
    /// hooks; the hooks of those that phase 1 ended start before its commit.
    pub(super) step_hooks: StepHookPlan,
    pub(super) open_with_work: BTreeSet<i32>,
    /// The time that phase 1 read under the run lock: the time of every row of
    /// its transaction, the started hooks too.
    pub(super) reconciled_at: DateTime<Utc>,
}

/// The facts that phase 1 reads and does not change.
pub(super) struct Phase1Input<'a> {
    pub(super) log: StatementLog,
    pub(super) leaves: &'a LeafNames,
    pub(super) task_runs_leaf: &'a str,
    pub(super) sup_leaf: &'a str,
    pub(super) begun: &'a BegunWakeUp,
    /// What the wake-up read for the open wait before this transaction.
    pub(super) look: &'a EarlyLook,
    pub(super) deadline: WorkDeadline,
}

/// The facts of one phase 1 pass: the input and the database clock.
#[derive(Clone, Copy)]
struct Phase1Context<'a> {
    log: StatementLog,
    leaves: &'a LeafNames,
    begun: &'a BegunWakeUp,
    look: &'a EarlyLook,
    deadline: WorkDeadline,
    db_now: DateTime<Utc>,
}

/// The run and its steps as phase 1 changes them.
struct Phase1State {
    run: DurableRunRow,
    steps: Vec<RecordedStepRow>,
    step_index_by_seq: HashMap<i32, usize>,
    newly_ended_step_seqs: BTreeSet<i32>,
    phase1_steps_recorded: i32,
    child_cascades: ChildCascades,
    emitted_notices: bool,
    run_counters_dirty: bool,
}

/// The inbox of the run as the open wait reads it.
struct WaitInbox {
    /// The items in inbox order, but those of confirmed members, and then one
    /// change item of each run that the look at the time of the wait left.
    items: Vec<WaitInboxItem>,
    /// How many of `items`, from the first one, phase 1 consumed for the wait.
    /// The others stay in the inbox: the first of them is about a target that
    /// is not locked.
    settled: usize,
    /// The count of items that the inbox held.
    rows: usize,
}

/// What phase 1 read before it changes anything.
struct Phase1Loaded {
    state: Phase1State,
    locked_targets: LockedTargets,
    version_meta: VersionMeta,
    stored_value_limit: usize,
    db_now: DateTime<Utc>,
    step_hooks: StepHookPlan,
    open_with_work: BTreeSet<i32>,
}

/// The load of phase 1: its facts, or the end of phase 1.
enum Phase1Load {
    Loaded(Box<Phase1Loaded>),
    Ended(Phase1Result),
}

/// Starts the hooks of the steps that phase 1 ended, in its transaction.
pub(super) async fn start_phase1_step_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    phase1: &Phase1Result,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let out = match phase1 {
        Phase1Result::Ready(out) => out,
        Phase1Result::LostClaim | Phase1Result::RunAbsent => return Ok(()),
    };
    let ended = steps_ended_since(&out.open_with_work, &out.steps);
    if ended.is_empty() {
        return Ok(());
    }
    let _reports = out
        .step_hooks
        .start_for_ended_in(tx, log, &ended, out.reconciled_at, deadline)
        .await?;
    Ok(())
}

/// Runs phase 1 in `tx`: loads the active segment, recovers the lost inline
/// attempts, consumes the inbox, settles the waits and writes the run
/// counters. Writes in `tx`; it does not commit.
pub(super) async fn phase1_reconcile_in_tx(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
) -> Result<Phase1Result, BrokerError> {
    let mut loaded = match load_phase1(tx, input).await? {
        Phase1Load::Loaded(loaded) => loaded,
        Phase1Load::Ended(result) => return Ok(result),
    };
    let cx = Phase1Context {
        log: input.log,
        leaves: input.leaves,
        begun: input.begun,
        look: input.look,
        deadline: input.deadline,
        db_now: loaded.db_now,
    };
    let defect = recover_lost_inline_steps(tx, input, cx.db_now, &mut loaded.state).await?;
    if defect.is_some() {
        return finish_phase1(tx, &cx, *loaded, defect, BodyAfterPhase1::Runs).await;
    }
    loaded.state.step_index_by_seq = index_of(&loaded.state.steps);
    let inbox = consume_inbox(tx, &cx, &mut loaded.state, &loaded.locked_targets).await?;
    let not_storable = settle_waits(tx, &cx, &mut loaded.state, &inbox).await?;
    resolve_due_waits(tx, &cx, &mut loaded.state).await?;
    write_run_counters(tx, &cx, &loaded.state).await?;
    let body = body_after_phase1(&loaded.state, &inbox);
    finish_phase1(tx, &cx, *loaded, not_storable, body).await
}

/// Whether the body has work after phase 1.
///
/// It has none when the wake-up came for the members of the wait at which the
/// body stands, and the wait has no answer yet. A durable function makes one
/// call after the other, so an open wait is its last recorded step. The body
/// runs for a command all the same: the replay after a resume or an unblock
/// shows at once whether the record fits the code. It runs for a recorded
/// version move, which only a replay settles, and for a wake-up with an empty
/// inbox. Pure.
fn body_after_phase1(state: &Phase1State, inbox: &WaitInbox) -> BodyAfterPhase1 {
    let came_for_members = inbox.rows > 0 && !inbox.items.contains(&WaitInboxItem::Command);
    let last = state.steps.iter().max_by_key(|step| step.step_seq);
    let (Some(step), true, None) = (last, came_for_members, state.run.pending_version_id) else {
        return BodyAfterPhase1::Runs;
    };
    match (step.state.is_ended(), reason_of_open_wait(step.kind)) {
        (false, Some(reason)) => BodyAfterPhase1::StaysAtItsWait {
            step_seq: step.step_seq,
            reason,
            due_at: step.due_at,
        },
        (true, _) | (false, None) => BodyAfterPhase1::Runs,
    }
}

/// Why a body suspends at an open step of this kind, when the step waits for
/// members; none for a step that is work of its own. Pure.
fn reason_of_open_wait(kind: DurableStepKind) -> Option<DurableSuspendReason> {
    match kind {
        DurableStepKind::WaitFirst | DurableStepKind::WaitAll => {
            Some(DurableSuspendReason::WaitingOnOpenWait)
        }
        DurableStepKind::StopSteps => Some(DurableSuspendReason::WaitingOnStopSteps),
        DurableStepKind::QueuedTask
        | DurableStepKind::InlineTask
        | DurableStepKind::DatabaseTask
        | DurableStepKind::ChildWorkflow
        | DurableStepKind::Sleep
        | DurableStepKind::SignalWait
        | DurableStepKind::RecordedCommand
        | DurableStepKind::PublishedValue
        | DurableStepKind::RecordedValue
        | DurableStepKind::SignalReply
        | DurableStepKind::RecordedRead
        | DurableStepKind::SignalOrStart
        | DurableStepKind::Signal
        | DurableStepKind::JoinNode
        | DurableStepKind::Send
        | DurableStepKind::Start => None,
    }
}

/// The position of each step in `steps`, by step sequence. Pure.
fn index_of(steps: &[RecordedStepRow]) -> HashMap<i32, usize> {
    steps
        .iter()
        .enumerate()
        .map(|(i, s)| (s.step_seq, i))
        .collect()
}

/// Reads the run, its version, its active segment steps and the hook plan of
/// its open steps, under the fence of the wake-up.
async fn load_phase1(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
) -> Result<Phase1Load, BrokerError> {
    let Phase1Input {
        log,
        leaves,
        begun,
        look,
        deadline,
        ..
    } = *input;
    let Some(run) = load_durable_run_row_in(
        tx,
        log,
        &leaves.run_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        true,
        deadline,
    )
    .await?
    else {
        return Ok(Phase1Load::Ended(Phase1Result::RunAbsent));
    };
    let own_location = WorkflowRunLocation {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
    };
    let locked_targets =
        lock_open_wait_targets_in_phase1(tx, log, leaves, own_location, look, deadline).await?;
    if !run.is_claimed_by(begun) {
        return Ok(Phase1Load::Ended(Phase1Result::LostClaim));
    }
    let (db_now, stored_value_limit) =
        read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let Some(version_meta) = read_version_meta_of(tx, input, run.workflow_version_id).await? else {
        return Ok(Phase1Load::Ended(Phase1Result::RunAbsent));
    };
    let (steps, open_with_work, step_hooks) =
        load_steps_and_hook_plan(tx, input, &run, own_location).await?;
    Ok(Phase1Load::Loaded(Box::new(Phase1Loaded {
        state: Phase1State {
            run,
            steps,
            step_index_by_seq: HashMap::new(),
            newly_ended_step_seqs: BTreeSet::new(),
            phase1_steps_recorded: 0,
            child_cascades: ChildCascades::default(),
            emitted_notices: false,
            run_counters_dirty: false,
        },
        locked_targets,
        version_meta,
        stored_value_limit,
        db_now,
        step_hooks,
        open_with_work,
    })))
}

/// Loads the steps of the active segment and the hook plan of the steps that
/// phase 1 may end, and takes the limit key locks of their hooks before the
/// first in-flight write.
async fn load_steps_and_hook_plan(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
    run: &DurableRunRow,
    own_location: WorkflowRunLocation,
) -> Result<(Vec<RecordedStepRow>, BTreeSet<i32>, StepHookPlan), BrokerError> {
    let Phase1Input {
        log,
        leaves,
        begun,
        deadline,
        ..
    } = *input;
    // Load ONLY active-segment steps (`step_seq > segment_first_seq`) -> O(segment)!
    let steps = load_active_segment_steps_in(
        tx,
        log,
        &leaves.steps_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        run.segment_first_seq,
        deadline,
    )
    .await?;
    let open_with_work = open_steps_with_work(&steps);
    let step_hooks = read_step_hook_plan_in(
        tx,
        log,
        &leaves.steps_leaf,
        own_location,
        &open_with_work,
        deadline,
    )
    .await?;
    step_hooks.lock_limit_keys_in(tx, log, deadline).await?;
    Ok((steps, open_with_work, step_hooks))
}

/// The identity of version `workflow_version_id`, or none when its row is
/// gone.
async fn read_version_meta_of(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
    workflow_version_id: i32,
) -> Result<Option<VersionMeta>, BrokerError> {
    let ver_rows = query_in(
        tx,
        input.log,
        &LOAD_VERSION_META
            .bind()
            .value(&workflow_version_id)
            .finish(),
        input.deadline,
    )
    .await?;
    let Some(vrow) = ver_rows.first() else {
        return Ok(None);
    };
    Ok(Some(VersionMeta {
        workflow_id: column(vrow, &LOAD_VERSION_META, "workflow_id")?,
        workflow_version_id: column(vrow, &LOAD_VERSION_META, "workflow_version_id")?,
        workflow_name: column(vrow, &LOAD_VERSION_META, "workflow_name")?,
    }))
}

/// Recovers the stale inline step attempts (`ended_by = 2`), ended at
/// `db_now`. Gives the generation of a wake-up whose end was not recorded, when
/// one is found.
async fn recover_lost_inline_steps(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
    db_now: DateTime<Utc>,
    state: &mut Phase1State,
) -> Result<Option<QuarantineDetail>, BrokerError> {
    let Phase1Input {
        log,
        leaves,
        task_runs_leaf,
        sup_leaf,
        begun,
        deadline,
        ..
    } = *input;
    let lost_inline_run = LostInlineRun {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        current_claim_generation: begun.claim_generation,
        recovered_at: db_now,
        leaves: LostInlineLeaves {
            run: &leaves.run_leaf,
            steps: &leaves.steps_leaf,
            outcomes: &leaves.outcomes_leaf,
            wake_ups: &leaves.wake_ups_leaf,
            task_runs: task_runs_leaf,
            superseded: sup_leaf,
        },
    };
    let inline_recovery = reconcile_lost_inline_steps_in_tx(
        tx,
        log,
        &lost_inline_run,
        &mut RunStepCounters {
            next_ended_rank: &mut state.run.next_ended_rank,
            open_steps: &mut state.run.open_steps,
            failed_steps: &mut state.run.failed_steps,
        },
        &mut state.steps,
        deadline,
    )
    .await?;
    Ok(inline_recovery
        .wake_up_end_not_recorded_gen
        .map(|wake_up_generation| QuarantineDetail::WakeUpEndNotRecorded { wake_up_generation }))
}

/// The output of phase 1 with the step outcomes of the active segment.
async fn finish_phase1(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    loaded: Phase1Loaded,
    quarantine_defect: Option<QuarantineDetail>,
    body: BodyAfterPhase1,
) -> Result<Phase1Result, BrokerError> {
    let Phase1Loaded {
        state,
        version_meta,
        stored_value_limit,
        step_hooks,
        open_with_work,
        ..
    } = loaded;
    let outcomes = load_active_segment_outcomes_in(
        tx,
        cx.log,
        &cx.leaves.outcomes_leaf,
        cx.begun.workflow_run_id,
        cx.begun.retention_class_id,
        state.run.segment_first_seq,
        cx.deadline,
    )
    .await?;
    let cancelled_step_causes = resolve_cancelled_steps_causes_in(
        tx,
        cx.log,
        cx.begun.workflow_run_id,
        cx.begun.retention_class_id,
        &state.steps,
        cx.deadline,
    )
    .await?;
    Ok(Phase1Result::Ready(Box::new(Phase1Output {
        run: state.run,
        version_meta,
        stored_value_limit,
        steps: state.steps,
        outcomes,
        cancelled_step_causes,
        child_cascades: state.child_cascades,
        emitted_notices: state.emitted_notices,
        quarantine_defect,
        body,
        phase1_steps_recorded: state.phase1_steps_recorded,
        step_hooks,
        open_with_work,
        reconciled_at: cx.db_now,
    })))
}

/// One cancelled step whose cause is resolved.
pub(crate) struct CancelledStepSubject {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub step_seq: i32,
    pub kind: DurableStepKind,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
}

/// Resolves `(cancel_cause, deadline_cause)` for every cancelled step in `steps`.
/// Runs zero database queries when no step is cancelled.
pub(super) async fn resolve_cancelled_steps_causes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    steps: &[RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<HashMap<i32, (Option<CancelCause>, Option<DeadlineCause>)>, BrokerError> {
    let mut map = HashMap::new();
    for step in steps {
        if step.state != DurableStepState::Cancelled {
            continue;
        }
        let cause = resolve_step_cancel_cause_in(
            tx,
            log,
            CancelledStepSubject {
                workflow_run_id,
                retention_class_id,
                step_seq: step.step_seq,
                kind: step.kind,
                task_run_id: step.task_run_id,
                child_workflow_run_id: step.child_workflow_run_id,
            },
            deadline,
        )
        .await?;
        if cause.is_some() {
            map.insert(step.step_seq, (cause, None));
        }
    }
    Ok(map)
}

/// Resolves the [`CancelCause`] of one cancelled step from its task run end row
/// or child workflow ending event. A step kind with no cancel cause answers
/// `None`; a task or child step whose ending fact is missing is a contract
/// error, never a step with no cause.
pub(crate) async fn resolve_step_cancel_cause_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    subject: CancelledStepSubject,
    deadline: WorkDeadline,
) -> Result<Option<CancelCause>, BrokerError> {
    let step = &subject;
    match step.kind {
        DurableStepKind::QueuedTask
        | DurableStepKind::InlineTask
        | DurableStepKind::DatabaseTask => {
            let Some(tid) = step.task_run_id else {
                return Err(BrokerError::HistoryReadContract(format!(
                    "cancelled {} step {} of workflow run {} has no task_run_id",
                    step.kind.label(),
                    step.step_seq,
                    step.workflow_run_id
                )));
            };
            read_task_cancel_cause_in(
                tx,
                log,
                step.workflow_run_id,
                step.step_seq,
                tid,
                step.retention_class_id,
                deadline,
            )
            .await
            .map(Some)
        }
        DurableStepKind::ChildWorkflow => {
            let Some(cid) = step.child_workflow_run_id else {
                return Err(BrokerError::HistoryReadContract(format!(
                    "cancelled child workflow step {} of workflow run {} has no \
                     child_workflow_run_id",
                    step.step_seq, step.workflow_run_id
                )));
            };
            read_child_cancel_cause_in(
                tx,
                log,
                step.workflow_run_id,
                step.step_seq,
                cid,
                step.retention_class_id,
                deadline,
            )
            .await
            .map(Some)
        }
        DurableStepKind::Sleep => Ok(Some(CancelCause::StoppedByWorkflowCode)),
        DurableStepKind::SignalWait
        | DurableStepKind::RecordedCommand
        | DurableStepKind::PublishedValue
        | DurableStepKind::RecordedValue
        | DurableStepKind::SignalReply
        | DurableStepKind::RecordedRead
        | DurableStepKind::SignalOrStart
        | DurableStepKind::WaitFirst
        | DurableStepKind::WaitAll
        | DurableStepKind::StopSteps
        | DurableStepKind::Signal
        | DurableStepKind::JoinNode
        | DurableStepKind::Send
        | DurableStepKind::Start => Ok(None),
    }
}

async fn read_task_cancel_cause_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    step_seq: i32,
    task_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<CancelCause, BrokerError> {
    let classes = load_retention_classes_in(tx, log, &[retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&retention_class_id) else {
        return Err(BrokerError::HistoryReadContract(format!(
            "cancelled step {step_seq} of workflow run {workflow_run_id} has task run \
             {task_run_id} in retention class {retention_class_id}, which is not registered"
        )));
    };
    let ends_leaf = retention_leaf_name(
        "horsies_task_run_ends",
        task_run_id,
        retention_class_id,
        meta,
    )?;
    let sql = format!(
        "SELECT ended_by FROM horsies.{ends_leaf} \
         WHERE task_run_id = $1 AND retention_class_id = $2"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "durable_phase1_read_task_cancel_cause",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&task_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => {
            return Err(BrokerError::HistoryReadContract(format!(
                "cancelled step {step_seq} of workflow run {workflow_run_id} has task run \
                 {task_run_id}, but its task run ends leaf {ends_leaf} does not exist"
            )));
        }
        Err(err) => return Err(BrokerError::from(err)),
    };
    let Some(row) = rows.first() else {
        return Err(BrokerError::HistoryReadContract(format!(
            "cancelled step {step_seq} of workflow run {workflow_run_id} names task run \
             {task_run_id}, which has no end row"
        )));
    };
    let ended_by_raw: i16 = get_col(row, "durable_phase1_read_task_cancel_cause", "ended_by")?;
    let Some(ended_by) = AttemptEndedBy::from_db_code(ended_by_raw) else {
        return Err(RowDecodeError::Shape {
            statement: "durable_phase1_read_task_cancel_cause",
            reason: format!(
                "task run {task_run_id} of cancelled step {step_seq} of workflow run \
                 {workflow_run_id} has ended_by {ended_by_raw} (CHECK \
                 horsies_task_run_ends_ended_by_known)"
            ),
        }
        .into());
    };
    let Some(cause) = cancel_cause_of_stopper(ended_by) else {
        return Err(BrokerError::HistoryReadContract(format!(
            "task run {task_run_id} of cancelled step {step_seq} of workflow run \
             {workflow_run_id} ended cancelled by {}, which writes no cancel cause",
            ended_by.as_str()
        )));
    };
    Ok(cause)
}

async fn read_child_cancel_cause_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    step_seq: i32,
    child_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<CancelCause, BrokerError> {
    let child_loc = WorkflowRunLocation {
        workflow_run_id: child_run_id,
        retention_class_id,
    };
    let Some(leaves) = workflow_run_leaves_in(tx, log, child_loc, deadline).await? else {
        return Err(BrokerError::HistoryReadContract(format!(
            "cancelled child workflow step {step_seq} of workflow run {workflow_run_id} names \
             child run {child_run_id}, which has no leaves"
        )));
    };
    let event = read_run_ending_event_in(tx, log, &leaves.events, child_loc, deadline).await?;
    match run_end_cause(child_run_id, RunEndKind::Cancelled, event) {
        ResolvedEndCause::Cancel(cause) => Ok(cause),
        ResolvedEndCause::NoCause
        | ResolvedEndCause::StoredError
        | ResolvedEndCause::FailedByCommand { .. }
        | ResolvedEndCause::Deadline(_) => Err(BrokerError::HistoryReadContract(format!(
            "cancelled child workflow step {step_seq} of workflow run {workflow_run_id} names \
             child run {child_run_id}, whose cancelled end gives no cancel cause"
        ))),
    }
}

// ---------------------------------------------------------------------------
// The inbox
// ---------------------------------------------------------------------------

/// Consumes the inbox items (kind 1 step task ended, kind 3 child ended,
/// kind 4 commands, and the items that the open wait settles), deletes the
/// consumed ones, and gives the items for the open wait. A pause or a resume
/// that the run passes on to its children stays until their delivery deletes
/// it.
///
/// From the first change item of a target that is not locked, only the commands
/// are consumed: the wait takes its items in inbox order, and the items that
/// stay make the run due again at once. A command waits for no member.
async fn consume_inbox(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    locked_targets: &LockedTargets,
) -> Result<WaitInbox, BrokerError> {
    let inbox_rows = query_in(
        tx,
        cx.log,
        &LOAD_INBOX_ITEMS
            .bind()
            .value(&cx.begun.workflow_run_id)
            .finish(),
        cx.deadline,
    )
    .await?;
    let mut consumed_inbox_seqs: Vec<i64> = Vec::with_capacity(inbox_rows.len());
    let mut wait_items: Vec<WaitInboxItem> = Vec::with_capacity(inbox_rows.len());
    let mut first_left: Option<usize> = None;
    for row in &inbox_rows {
        let item = inbox_item_of(row)?;
        if cx.look.confirms(item.seq) {
            consumed_inbox_seqs.push(item.seq);
            continue;
        }
        let wait_item =
            WaitInboxItem::from_row(item.kind, item.step_seq, item.signal_seq, item.other_run_id)?;
        if first_left.is_none() && item_stays(&wait_item, locked_targets) {
            first_left = Some(wait_items.len());
        }
        wait_items.push(wait_item);
        if first_left.is_some() && wait_item != WaitInboxItem::Command {
            continue;
        }
        consumed_inbox_seqs.push(item.seq);
        apply_inbox_item(tx, cx, state, &item).await?;
    }
    consumed_inbox_seqs.retain(|seq| !state.child_cascades.carries(*seq));
    if !consumed_inbox_seqs.is_empty() {
        let _ = execute_in(
            tx,
            cx.log,
            &DELETE_INBOX_ITEMS
                .bind()
                .value(&cx.begun.workflow_run_id)
                .value(&consumed_inbox_seqs)
                .finish(),
            cx.deadline,
        )
        .await?;
    }
    keep_carried_items_in(
        tx,
        cx.log,
        cx.begun.workflow_run_id,
        &state.child_cascades,
        cx.deadline,
    )
    .await?;
    for other_run_id in cx.look.unsettled_runs().iter().copied() {
        let wait_item = WaitInboxItem::RunChanged { other_run_id };
        if first_left.is_none() && item_stays(&wait_item, locked_targets) {
            first_left = Some(wait_items.len());
        }
        wait_items.push(wait_item);
    }
    Ok(WaitInbox {
        settled: first_left.unwrap_or(wait_items.len()),
        items: wait_items,
        rows: inbox_rows.len(),
    })
}

/// The inbox item of a row of [`LOAD_INBOX_ITEMS`]. Pure.
fn inbox_item_of(row: &Row) -> Result<InboxItemRow, RowDecodeError> {
    Ok(InboxItemRow {
        seq: column(row, &LOAD_INBOX_ITEMS, "seq")?,
        kind: column(row, &LOAD_INBOX_ITEMS, "kind")?,
        step_seq: column(row, &LOAD_INBOX_ITEMS, "step_seq")?,
        outcome_kind: column(row, &LOAD_INBOX_ITEMS, "outcome_kind")?,
        command: column(row, &LOAD_INBOX_ITEMS, "command")?,
        ending_task_policy: column(row, &LOAD_INBOX_ITEMS, "ending_task_policy")?,
        signal_seq: column(row, &LOAD_INBOX_ITEMS, "signal_seq")?,
        other_run_id: column(row, &LOAD_INBOX_ITEMS, "other_run_id")?,
    })
}

/// Whether `item` is about a target of the open wait that phase 1 did not lock.
/// Pure.
fn item_stays(item: &WaitInboxItem, locked_targets: &LockedTargets) -> bool {
    match item {
        WaitInboxItem::RunChanged { other_run_id } => locked_targets.leaves_item_of(*other_run_id),
        WaitInboxItem::StepEnded { .. }
        | WaitInboxItem::SignalArrived { .. }
        | WaitInboxItem::Command => false,
    }
}

/// Applies one inbox item. A signal, change or reply item changes nothing
/// here: the open wait settles it, and an item that answers no wait leaves
/// its signal buffered.
async fn apply_inbox_item(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    item: &InboxItemRow,
) -> Result<(), BrokerError> {
    match item.kind {
        1 => apply_step_or_child_end(tx, cx, state, item, DroppedInboxKind::StepEnded).await,
        3 => apply_step_or_child_end(tx, cx, state, item, DroppedInboxKind::ChildEnded).await,
        4 => apply_command(tx, cx, state, item).await,
        2 | 5 | 6 => Ok(()),
        _ => Err(inbox_shape_defect(cx, item, "has no kind 1 to 6")),
    }
}

/// The defect of the inbox item `item` that breaks the CHECK
/// `horsies_workflow_run_inbox_shape_by_kind`: `what` says how. Pure.
fn inbox_shape_defect(cx: &Phase1Context<'_>, item: &InboxItemRow, what: &str) -> BrokerError {
    RowDecodeError::Shape {
        statement: LOAD_INBOX_ITEMS.name(),
        reason: format!(
            "inbox item {} (kind {}) of workflow run {} {what} (CHECK \
             horsies_workflow_run_inbox_shape_by_kind)",
            item.seq, item.kind, cx.begun.workflow_run_id
        ),
    }
    .into()
}

/// Ends the open step that a step task (kind 1) or a child (kind 3) ended.
async fn apply_step_or_child_end(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    item: &InboxItemRow,
    dropped: DroppedInboxKind,
) -> Result<(), BrokerError> {
    let (Some(sseq), Some(okind)) = (item.step_seq, item.outcome_kind) else {
        return Err(inbox_shape_defect(
            cx,
            item,
            "has no step or no outcome kind",
        ));
    };
    let Some(&idx) = state.step_index_by_seq.get(&sseq) else {
        if sseq <= state.run.segment_first_seq {
            // The step belongs to an earlier segment: a new segment opens only
            // after every step of the old one ended, so this end is a duplicate.
            return record_duplicate_inbox_item_in(
                tx,
                cx.log,
                cx.leaves.step_event_scope(cx.begun),
                sseq,
                dropped,
                cx.db_now,
                cx.deadline,
            )
            .await;
        }
        return Err(BrokerError::HistoryReadContract(format!(
            "inbox item {} (kind {}) of durable run {} names step {sseq} of the active segment, \
             which has no row",
            item.seq, item.kind, cx.begun.workflow_run_id
        )));
    };
    if state.steps[idx].state == DurableStepState::Released {
        // The run left the child of the step running: this is the first end of the
        // child, and no duplicate.
        return Ok(());
    }
    if state.steps[idx].state.is_ended() {
        return record_duplicate_inbox_item_in(
            tx,
            cx.log,
            cx.leaves.step_event_scope(cx.begun),
            sseq,
            dropped,
            cx.db_now,
            cx.deadline,
        )
        .await;
    }
    let new_state = match okind {
        1 => DurableStepState::Succeeded,
        2 => DurableStepState::Failed,
        3 => DurableStepState::Cancelled,
        _ => {
            return Err(inbox_shape_defect(
                cx,
                item,
                "has no outcome kind 1, 2 or 3",
            ))
        }
    };
    // For child workflow ended (kind = 3), mirror the child's
    // `result_or_error` into `horsies_workflow_run_step_outcomes_<leaf>`
    // on the parent so replay reads it directly.
    if item.kind == 3 {
        let step = &state.steps[idx];
        let Some(cid) = step.child_workflow_run_id else {
            return Err(started_step_without_work(
                cx.begun.workflow_run_id,
                step,
                "child_workflow_run_id",
            ));
        };
        mirror_child_outcome(tx, cx, cid, sseq, new_state).await?;
    }
    end_step_from_inbox(tx, cx, state, idx, new_state).await
}

/// Writes the outcome of the ended child `child_run_id` as the outcome of
/// step `step_seq` of the parent.
///
/// Errors: [`BrokerError`] for a statement that failed, and
/// [`BrokerError::HistoryReadContract`] for a child with no row: the end of
/// a child writes the parent's inbox item in its own transaction, and the
/// child's row is in the tree's range, which cannot close while the parent
/// runs.
async fn mirror_child_outcome(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    child_run_id: Uuid,
    step_seq: i32,
    new_state: DurableStepState,
) -> Result<(), BrokerError> {
    let Some(child_run) = load_child_run_row_in(
        tx,
        cx.log,
        &cx.leaves.run_leaf,
        child_run_id,
        cx.begun.retention_class_id,
        cx.deadline,
    )
    .await?
    else {
        return Err(BrokerError::HistoryReadContract(format!(
            "the child run {child_run_id} of step {step_seq} of durable run {} has ended and \
             has no row",
            cx.begun.workflow_run_id
        )));
    };
    match new_state {
        DurableStepState::Succeeded => {
            insert_child_success_outcome(tx, cx, step_seq, child_run).await
        }
        DurableStepState::Failed => insert_child_failed_outcome(tx, cx, step_seq, child_run).await,
        DurableStepState::Cancelled
        | DurableStepState::Pending
        | DurableStepState::Ready
        | DurableStepState::Started
        | DurableStepState::Skipped
        | DurableStepState::Released => Ok(()),
    }
}

/// Inserts the success outcome of a step that ended with its child's result.
async fn insert_child_success_outcome(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    step_seq: i32,
    child_run: ChildRunRow,
) -> Result<(), BrokerError> {
    let env = child_run
        .result_or_error
        .unwrap_or_else(crate::workflow_engine::args_merge::encode_plain_null_bytes);
    let ins_out_sql = format!(
        "INSERT INTO horsies.{} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, NULL, $3, NULL, 1::smallint, $4, $5) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING",
        cx.leaves.outcomes_leaf
    );
    execute_unnamed_in(
        tx,
        cx.log,
        "durable_phase1_insert_child_success_outcome",
        &ins_out_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &cx.begun.workflow_run_id,
            &cx.db_now,
            &step_seq,
            &cx.begun.retention_class_id,
            &env,
        ],
        cx.deadline,
    )
    .await?;
    Ok(())
}

/// Inserts the failed outcome of a step that ended with its child's failure.
async fn insert_child_failed_outcome(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    step_seq: i32,
    child_run: ChildRunRow,
) -> Result<(), BrokerError> {
    let ChildRunFailure {
        code: code_str,
        envelope: env,
    } = child_run_failure_in(
        tx,
        cx.log,
        EndedChild {
            run: WorkflowRunLocation {
                workflow_run_id: child_run.id,
                retention_class_id: cx.begun.retention_class_id,
            },
            state: child_run.state,
            stored: child_run.result_or_error.as_deref(),
        },
        cx.deadline,
    )
    .await?;
    let code = stored_error_code_of(&code_str)?;
    let err_id = lookup_error_code_id_in(tx, cx.log, &code, cx.deadline).await?;
    let ins_out_sql = format!(
        "INSERT INTO horsies.{} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, NULL, $3, $4, 2::smallint, $5, $6) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING",
        cx.leaves.outcomes_leaf
    );
    execute_unnamed_in(
        tx,
        cx.log,
        "durable_phase1_insert_child_failed_outcome",
        &ins_out_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &cx.begun.workflow_run_id,
            &cx.db_now,
            &step_seq,
            &err_id,
            &cx.begun.retention_class_id,
            &env,
        ],
        cx.deadline,
    )
    .await?;
    Ok(())
}

/// Ends the open step at `idx` in the state `new_state`: takes its end rank,
/// closes one open step and writes the step row.
async fn end_step_from_inbox(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    idx: usize,
    new_state: DurableStepState,
) -> Result<(), BrokerError> {
    let sseq = state.steps[idx].step_seq;
    let rank = state.run.next_ended_rank;
    state.run.next_ended_rank += 1;
    state.run.open_steps = (state.run.open_steps - 1).max(0);
    if new_state == DurableStepState::Failed {
        state.run.failed_steps += 1;
    }
    state.run_counters_dirty = true;
    let upd_step_sql = format!(
        "UPDATE horsies.{} \
         SET state = $4, ended_at = $5, ended_rank = $6 \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
           AND state = 3",
        cx.leaves.steps_leaf
    );
    execute_unnamed_in(
        tx,
        cx.log,
        "durable_phase1_apply_inbox_step_end",
        &upd_step_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4,
        ],
        &[
            &cx.begun.workflow_run_id,
            &sseq,
            &cx.begun.retention_class_id,
            &new_state.to_db_code(),
            &cx.db_now,
            &rank,
        ],
        cx.deadline,
    )
    .await?;
    record_durable_step_change_in(
        tx,
        cx.log,
        cx.leaves.step_event_scope(cx.begun),
        state.steps[idx].kind,
        sseq,
        new_state,
        cx.db_now,
        cx.deadline,
    )
    .await?;
    state.steps[idx].state = new_state;
    state.steps[idx].ended_at = Some(cx.db_now);
    state.steps[idx].ended_rank = Some(rank);
    state.newly_ended_step_seqs.insert(sseq);
    state.phase1_steps_recorded += 1;
    Ok(())
}

// ---------------------------------------------------------------------------
// Commands (inbox kind 4)
// ---------------------------------------------------------------------------

/// Applies a command item. Commands 1 to 5 are the follow-up of a command
/// whose compare-and-swap already changed the state
/// (`workflow_engine::lifecycle`), and 1 and 2 also of a parent's pause or
/// resume that an earlier wake-up applied (`workflow_engine::child_cascade`);
/// commands 7 and 8 are a parent's cascade, which this wake-up applies.
async fn apply_command(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    item: &InboxItemRow,
) -> Result<(), BrokerError> {
    match item.command {
        // The pause follow-up: park the waiting step tasks, pause the children.
        Some(1) if state.run.state == 2 => {
            park_waiting_step_tasks(tx, cx).await?;
            pass_on_to_started_children(cx, state, item, ChildCommand::Pause)?;
        }
        // The resume and unblock follow-up (the restore): unpark the step
        // tasks; a resume also resumes the children.
        Some(2) | Some(4) if state.run.state == 1 => {
            unpark_waiting_step_tasks(tx, cx, state).await?;
            if item.command == Some(2) {
                pass_on_to_started_children(cx, state, item, ChildCommand::Resume)?;
            }
        }
        Some(8) if state.run.state == 1 => {
            pause_run_by_parent(tx, cx, state).await?;
            pass_on_to_started_children(cx, state, item, ChildCommand::Pause)?;
        }
        Some(7) if state.run.state == 2 => {
            resume_run_by_parent(tx, cx, state).await?;
            pass_on_to_started_children(cx, state, item, ChildCommand::Resume)?;
        }
        Some(3) | Some(5) => enter_ending_by_command(tx, cx, state, item).await?,
        // A pause, a resume, an unblock or a parent's cascade that the run's
        // state does not take, and a pending version move (6), change nothing
        // here.
        Some(1 | 2 | 4 | 6 | 7 | 8) => {}
        Some(_) | None => return Err(inbox_shape_defect(cx, item, "has no command 1 to 8")),
    }
    Ok(())
}

/// Passes the pause or the resume of the inbox item `item` on, as `command`, to
/// each child that a started step waits on. Pure.
///
/// Errors: [`BrokerError::RowDecode`] for a started child step that names no
/// child run (see [`started_step_without_work`]).
fn pass_on_to_started_children(
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    item: &InboxItemRow,
    command: ChildCommand,
) -> Result<(), BrokerError> {
    let mut children = Vec::new();
    for step in &state.steps {
        if step.kind == DurableStepKind::ChildWorkflow && step.state == DurableStepState::Started {
            children.push(child_run_of_step(cx.begun.workflow_run_id, step)?);
        }
    }
    state.child_cascades.carry(item.seq, &children, command);
    Ok(())
}

/// The child run of the open child step `step` of run `workflow_run_id`. Pure.
///
/// Errors: [`BrokerError::RowDecode`] when the step names none (see
/// [`started_step_without_work`]).
fn child_run_of_step(workflow_run_id: Uuid, step: &RecordedStepRow) -> Result<Uuid, BrokerError> {
    step.child_workflow_run_id
        .ok_or_else(|| started_step_without_work(workflow_run_id, step, "child_workflow_run_id"))
}

/// Parks the step tasks that wait to be claimed.
async fn park_waiting_step_tasks(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
) -> Result<(), BrokerError> {
    let _parked_rows = execute_in(
        tx,
        cx.log,
        &PARK_WAITING_STEP_TASKS
            .bind()
            .value(&cx.begun.workflow_run_id)
            .value(&cx.db_now)
            .finish(),
        cx.deadline,
    )
    .await?;
    Ok(())
}

/// Unparks the step tasks and owes one notice on each distinct route.
async fn unpark_waiting_step_tasks(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
) -> Result<(), BrokerError> {
    let unparked = query_in(
        tx,
        cx.log,
        &UNPARK_WAITING_STEP_TASKS
            .bind()
            .value(&cx.begun.workflow_run_id)
            .finish(),
        cx.deadline,
    )
    .await?;
    let mut routes: Vec<i32> = Vec::with_capacity(unparked.len());
    for urow in &unparked {
        routes.push(column(urow, &UNPARK_WAITING_STEP_TASKS, "route_id")?);
    }
    if !routes.is_empty() {
        owe_start_notices_on_routes_in(tx, cx.log, &routes, cx.deadline).await?;
        state.emitted_notices = true;
    }
    Ok(())
}

/// Writes the state change of the run for its parent's pause or resume, and its
/// notices. The caller pokes the notice pump after the commit.
async fn change_state_by_parent(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    change: ChangeByParent,
) -> Result<(), BrokerError> {
    let run = WorkflowRunLocation {
        workflow_run_id: cx.begun.workflow_run_id,
        retention_class_id: cx.begun.retention_class_id,
    };
    Box::pin(write_change_by_parent_in(
        tx,
        cx.log,
        (cx.leaves.run_leaf.as_str(), run),
        change,
        cx.db_now,
        cx.deadline,
    ))
    .await?;
    state.emitted_notices = true;
    Ok(())
}

/// Pauses the run for its parent's pause: the state change and the parked step
/// tasks.
async fn pause_run_by_parent(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
) -> Result<(), BrokerError> {
    change_state_by_parent(tx, cx, state, ChangeByParent::Pause).await?;
    state.run.state = 2;
    park_waiting_step_tasks(tx, cx).await
}

/// Resumes the run for its parent's resume: the state change and the unparked
/// step tasks.
async fn resume_run_by_parent(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
) -> Result<(), BrokerError> {
    change_state_by_parent(tx, cx, state, ChangeByParent::Resume).await?;
    state.run.state = 1;
    unpark_waiting_step_tasks(tx, cx, state).await
}

/// Enters the ending of the run for a cancel (command 3) or an end request
/// (command 5), when the run's state allows it.
async fn enter_ending_by_command(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    item: &InboxItemRow,
) -> Result<(), BrokerError> {
    let intended: i16 = if item.command == Some(3) { 9 } else { 8 };
    let pol = ending_command_policy(
        LOAD_INBOX_ITEMS.name(),
        cx.begun.workflow_run_id,
        item.seq,
        item.ending_task_policy,
    )?
    .to_db_code();
    let cause: i16 = if item.command == Some(3) {
        if state.run.parent_workflow_run_id.is_some() {
            11
        } else {
            10
        }
    } else {
        9
    };
    let run = &mut state.run;
    if matches!(run.state, 1 | 2)
        || (run.state == 4 && pol == 2 && run.ending_task_policy == Some(1))
    {
        // Phase 1 holds the run row locked: its state decides the answer.
        let expected = match run.state == 4 {
            true => EnterEndingAnswer::PolicyWidened,
            false => EnterEndingAnswer::Entered,
        };
        let rows = query_in(
            tx,
            cx.log,
            &CALL_ENTER_WORKFLOW_ENDING
                .bind()
                .value(&cx.begun.workflow_run_id)
                .value(&cx.begun.retention_class_id)
                .value(&intended)
                .value(&pol)
                .value(&cause)
                .value(&None::<Vec<u8>>)
                .value(&None::<String>)
                .value(&None::<Vec<u8>>)
                .value(&cx.db_now)
                .finish(),
            cx.deadline,
        )
        .await?;
        EnterEndingAnswer::of_rows(rows, &CALL_ENTER_WORKFLOW_ENDING, cx.begun.workflow_run_id)?
            .require(
                expected,
                CALL_ENTER_WORKFLOW_ENDING.name(),
                cx.begun.workflow_run_id,
            )?;
        run.state = 4;
        // `horsies_enter_workflow_ending` keeps the end of a run that is
        // already ending and only widens its policy.
        if run.intended_end.is_none() {
            run.intended_end = Some(intended);
        }
        run.ending_task_policy = Some(match run.ending_task_policy {
            Some(current) => pol.max(current),
            None => pol,
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The open wait, the end window, the due sleeps and `stop_steps`
// ---------------------------------------------------------------------------

/// Settles the open wait for first or wait for all (its answer in inbox
/// order, then its time), and enters the ending of a run whose end window
/// has passed. Gives the defect that quarantines the run when the answer does
/// not fit its record; none for a run that is ending, whose drain ends the
/// open wait with no answer.
async fn settle_waits(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    inbox: &WaitInbox,
) -> Result<Option<QuarantineDetail>, BrokerError> {
    let own_location = WorkflowRunLocation {
        workflow_run_id: cx.begun.workflow_run_id,
        retention_class_id: cx.begun.retention_class_id,
    };
    let mut wait_counters = Phase1Counters {
        open_steps: state.run.open_steps,
        next_ended_rank: state.run.next_ended_rank,
    };
    let settled = settle_open_wait_in_phase1(
        tx,
        cx.log,
        &Phase1Wait {
            run: own_location,
            leaves: cx.leaves,
            wake_up_generation: cx.begun.claim_generation,
            db_now: cx.db_now,
            items: &inbox.items,
            settled_items: inbox.settled,
            look: cx.look,
        },
        &mut state.steps,
        &mut wait_counters,
        cx.deadline,
    )
    .await?;
    let not_storable = match settled {
        OpenWaitSettled::Answered => {
            state.run.open_steps = wait_counters.open_steps;
            state.run.next_ended_rank = wait_counters.next_ended_rank;
            state.run_counters_dirty = true;
            state.phase1_steps_recorded += 1;
            None
        }
        OpenWaitSettled::NoAnswerYet => None,
        OpenWaitSettled::AnswerNotStorable(detail) => Some(detail),
    };
    if end_window_is_due(state.run.state, state.run.end_window_ends_at, cx.db_now) {
        enter_ending_at_end_window(tx, cx, state).await?;
    }
    let ending = state.run.state == WorkflowRunState::Ending.to_db_code();
    Ok(not_storable.filter(|_| !ending))
}

/// The end window is due: the run enters its ending, cancelled with the
/// cause of the end window. The ending drain runs in this wake-up, and the
/// function's code does not.
async fn enter_ending_at_end_window(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
) -> Result<(), BrokerError> {
    let intended_end = WorkflowRunState::Cancelled;
    let cause = WorkflowStateChangeCause::EndingByEndWindow;
    // Phase 1 holds the run row locked, active or paused (`end_window_is_due`):
    // the run enters its ending.
    let rows = query_in(
        tx,
        cx.log,
        &CALL_ENTER_WORKFLOW_ENDING
            .bind()
            .value(&cx.begun.workflow_run_id)
            .value(&cx.begun.retention_class_id)
            .value(&intended_end.to_db_code())
            .value(&EndingTaskPolicy::IncludeRunning.to_db_code())
            .value(&cause.to_db_code())
            .value(&None::<Vec<u8>>)
            .value(&None::<String>)
            .value(&None::<Vec<u8>>)
            .value(&cx.db_now)
            .finish(),
        cx.deadline,
    )
    .await?;
    EnterEndingAnswer::of_rows(rows, &CALL_ENTER_WORKFLOW_ENDING, cx.begun.workflow_run_id)?
        .require(
            EnterEndingAnswer::Entered,
            CALL_ENTER_WORKFLOW_ENDING.name(),
            cx.begun.workflow_run_id,
        )?;
    state.run.state = WorkflowRunState::Ending.to_db_code();
    state.run.intended_end = Some(intended_end.to_db_code());
    state.run.ending_task_policy = Some(EndingTaskPolicy::IncludeRunning.to_db_code());
    Ok(())
}

/// Resolves the due sleeps (`kind = 5`) and the open `stop_steps`
/// (`kind = 15`), then deletes the open waits that it closed.
async fn resolve_due_waits(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
) -> Result<(), BrokerError> {
    let open_wait_rows = query_in(
        tx,
        cx.log,
        &LOAD_OPEN_WAITS
            .bind()
            .value(&cx.begun.workflow_run_id)
            .finish(),
        cx.deadline,
    )
    .await?;
    let mut closed_wait_seqs: Vec<i32> = Vec::new();
    for wrow in &open_wait_rows {
        let wseq: i32 = column(wrow, &LOAD_OPEN_WAITS, "step_seq")?;
        let wkind: i16 = column(wrow, &LOAD_OPEN_WAITS, "kind")?;
        let wdue: Option<DateTime<Utc>> = column(wrow, &LOAD_OPEN_WAITS, "due_at")?;
        let closed = match (wkind, wdue) {
            (5, Some(due_at)) if due_at <= cx.db_now => {
                complete_due_sleep(tx, cx, state, wseq).await?
            }
            (15, _) => resolve_stop_steps(tx, cx, state, wseq).await?,
            _ => false,
        };
        if closed {
            closed_wait_seqs.push(wseq);
        }
    }
    if !closed_wait_seqs.is_empty() {
        let _ = execute_in(
            tx,
            cx.log,
            &DELETE_OPEN_WAITS
                .bind()
                .value(&cx.begun.workflow_run_id)
                .value(&closed_wait_seqs)
                .finish(),
            cx.deadline,
        )
        .await?;
    }
    Ok(())
}

/// Completes the due sleep step `wseq` when it is still open. Gives whether
/// it closed the wait.
async fn complete_due_sleep(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    wseq: i32,
) -> Result<bool, BrokerError> {
    let Some(&idx) = state.step_index_by_seq.get(&wseq) else {
        return Err(BrokerError::HistoryReadContract(format!(
            "open sleep wait {wseq} of durable run {} names a step outside the active segment, \
             which has no row",
            cx.begun.workflow_run_id
        )));
    };
    if state.steps[idx].state.is_ended() {
        return Ok(false);
    }
    let rank = state.run.next_ended_rank;
    state.run.next_ended_rank += 1;
    state.run.open_steps = (state.run.open_steps - 1).max(0);
    state.run_counters_dirty = true;
    let upd_sql = format!(
        "UPDATE horsies.{} SET state = 4::smallint, ended_at = $4, ended_rank = $5 \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
           AND state = 3",
        cx.leaves.steps_leaf
    );
    execute_unnamed_in(
        tx,
        cx.log,
        "durable_phase1_complete_due_sleep",
        &upd_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4,
        ],
        &[
            &cx.begun.workflow_run_id,
            &wseq,
            &cx.begun.retention_class_id,
            &cx.db_now,
            &rank,
        ],
        cx.deadline,
    )
    .await?;
    record_durable_step_change_in(
        tx,
        cx.log,
        cx.leaves.step_event_scope(cx.begun),
        DurableStepKind::Sleep,
        wseq,
        DurableStepState::Succeeded,
        cx.db_now,
        cx.deadline,
    )
    .await?;
    state.steps[idx].state = DurableStepState::Succeeded;
    state.steps[idx].ended_at = Some(cx.db_now);
    state.steps[idx].ended_rank = Some(rank);
    state.newly_ended_step_seqs.insert(wseq);
    state.phase1_steps_recorded += 1;
    Ok(true)
}

fn stop_steps_remaining(
    run_id: Uuid,
    step_seq: i32,
    still_open: usize,
) -> Result<i32, BrokerError> {
    i32::try_from(still_open).map_err(|_| {
        BrokerError::HistoryReadContract(format!(
            "open stop_steps wait {step_seq} of durable run {run_id} has {still_open} open \
             members, above i32::MAX"
        ))
    })
}

/// Resolves the open `stop_steps` step `wseq`: completes it when every member
/// ended, else updates its count of members left and sends each open child
/// member its cancel again, so a cancel whose delivery did not commit arrives.
/// Gives whether it closed the wait.
async fn resolve_stop_steps(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    wseq: i32,
) -> Result<bool, BrokerError> {
    let Some(&idx) = state.step_index_by_seq.get(&wseq) else {
        return Err(BrokerError::HistoryReadContract(format!(
            "open stop_steps wait {wseq} of durable run {} names a step outside the active \
             segment, which has no row",
            cx.begun.workflow_run_id
        )));
    };
    if state.steps[idx].state.is_ended() {
        return Ok(false);
    }
    let members = state.steps[idx]
        .wait_member_step_seqs
        .clone()
        .unwrap_or_default();
    let still_open: Vec<usize> = members
        .iter()
        .filter_map(|mseq| state.step_index_by_seq.get(mseq).copied())
        .filter(|&member| !state.steps[member].state.is_ended())
        .collect();
    let rem = stop_steps_remaining(
        cx.begun.workflow_run_id,
        state.steps[idx].step_seq,
        still_open.len(),
    )?;
    if rem == 0 {
        complete_stop_steps(tx, cx, state, idx).await?;
        return Ok(true);
    }
    for member in still_open {
        let step = &state.steps[member];
        if step.kind == DurableStepKind::ChildWorkflow {
            let child = child_run_of_step(cx.begun.workflow_run_id, step)?;
            let cancel = ChildCommand::Cancel(EndingTaskPolicy::IncludeRunning);
            state.child_cascades.send(child, cancel);
        }
    }
    if state.steps[idx].remaining_members != Some(rem) {
        update_stop_steps_remaining(tx, cx, state, idx, rem).await?;
    }
    Ok(false)
}

/// Completes the `stop_steps` step at `idx`, whose members all ended.
async fn complete_stop_steps(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    idx: usize,
) -> Result<(), BrokerError> {
    let wseq = state.steps[idx].step_seq;
    let rank = state.run.next_ended_rank;
    state.run.next_ended_rank += 1;
    state.run.open_steps = (state.run.open_steps - 1).max(0);
    state.run_counters_dirty = true;
    let upd_sql = format!(
        "UPDATE horsies.{} \
         SET state = 4::smallint, remaining_members = 0, ended_at = $4, ended_rank = $5 \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
           AND state = 3",
        cx.leaves.steps_leaf
    );
    execute_unnamed_in(
        tx,
        cx.log,
        "durable_phase1_complete_stop_steps",
        &upd_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4,
        ],
        &[
            &cx.begun.workflow_run_id,
            &wseq,
            &cx.begun.retention_class_id,
            &cx.db_now,
            &rank,
        ],
        cx.deadline,
    )
    .await?;
    record_durable_step_change_in(
        tx,
        cx.log,
        cx.leaves.step_event_scope(cx.begun),
        DurableStepKind::StopSteps,
        wseq,
        DurableStepState::Succeeded,
        cx.db_now,
        cx.deadline,
    )
    .await?;
    state.steps[idx].state = DurableStepState::Succeeded;
    state.steps[idx].remaining_members = Some(0);
    state.steps[idx].ended_at = Some(cx.db_now);
    state.steps[idx].ended_rank = Some(rank);
    state.phase1_steps_recorded += 1;
    Ok(())
}

/// Writes the count `rem` of members that the `stop_steps` step at `idx`
/// still waits for.
async fn update_stop_steps_remaining(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    idx: usize,
    rem: i32,
) -> Result<(), BrokerError> {
    let wseq = state.steps[idx].step_seq;
    let upd_rem_sql = format!(
        "UPDATE horsies.{} SET remaining_members = $4 \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
        cx.leaves.steps_leaf
    );
    execute_unnamed_in(
        tx,
        cx.log,
        "durable_phase1_update_stop_steps_rem",
        &upd_rem_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &cx.begun.workflow_run_id,
            &wseq,
            &cx.begun.retention_class_id,
            &rem,
        ],
        cx.deadline,
    )
    .await?;
    state.steps[idx].remaining_members = Some(rem);
    Ok(())
}

/// Writes the run counters when phase 1 changed them.
async fn write_run_counters(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &Phase1State,
) -> Result<(), BrokerError> {
    if !state.run_counters_dirty {
        return Ok(());
    }
    let upd_run_sql = format!(
        "UPDATE horsies.{} \
         SET open_steps = $3, failed_steps = $4, next_ended_rank = $5 \
         WHERE id = $1 AND retention_class_id = $2",
        cx.leaves.run_leaf
    );
    execute_unnamed_in(
        tx,
        cx.log,
        "durable_phase1_update_run_counters",
        &upd_run_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &cx.begun.workflow_run_id,
            &cx.begun.retention_class_id,
            &state.run.open_steps,
            &state.run.failed_steps,
            &state.run.next_ended_rank,
        ],
        cx.deadline,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::stop_steps_remaining;
    use crate::broker::error::BrokerError;

    #[test]
    fn stop_steps_remaining_returns_an_error_above_i32_max_instead_of_panicking() {
        assert_eq!(
            stop_steps_remaining(uuid::Uuid::nil(), 7, 3).expect("fits i32"),
            3
        );
        let above = usize::try_from(i64::from(i32::MAX) + 1).expect("a 64-bit usize");
        let err = stop_steps_remaining(uuid::Uuid::nil(), 7, above)
            .expect_err("above i32::MAX returns an error");
        assert!(
            matches!(err, BrokerError::HistoryReadContract(_)),
            "{err:?}"
        );
    }
}
