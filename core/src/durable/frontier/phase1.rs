//! Phase 1 of a durable wake-up: in one transaction, load the active
//! segment, recover the lost inline step attempts, consume the inbox, settle
//! the open wait, resolve the due sleeps and the open `stop_steps`, and write
//! the run counters. It does not commit the transaction.
//!
//! # The bound of phase 1
//!
//! Phase 1 is one slice of the work that waits in the inbox. It takes the items in
//! their order while the slice has room for them ([`InboxSlice`]), and the other
//! phases send a fixed number of statements. A phase 1 that left items for want of
//! room writes what it took and nothing more: no due time, no drain and no run of the
//! body, because an item that it left can change each of them. The wake-up yields, and
//! the next one goes on. So every state that it commits is one that an earlier wake-up
//! with fewer items could have committed. An answer of the open wait that comes from
//! the items that it took is final: the items that it left came later.
//!
//! # The commit that does not wait for the disk
//!
//! The first body of a segment needs the step limit of the segment in the row of the run.
//! When phase 1 writes that limit and nothing else, its commit does not wait for the disk
//! ([`StepLimitCommit::DoesNotWait`]). A crash of the server can then lose the limit, and the
//! next wake-up writes it again. It cannot lose the limit of a segment that has a recorded
//! step: the server brings back its log from the beginning up to one point, and the limit is
//! in the log before the step.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::after_phase1::EndAfterPhase1;
use super::cancel_causes::causes_of_cancelled_steps_in;
use super::inbox_slice::{InboxRest, InboxSlice, WaitInbox};
use super::kept_front::{ended_through, KeptFront};
use super::phase1_reads::ReadsBehindTheLock;
use super::*;
use crate::durable::child_cascade::{
    is_pause_of_the_parent, keep_carried_items_in, write_change_by_parent_in, ChangeByParent,
};
use crate::durable::waits::{LockedTargets, OpenWait, OpenWaitSettled, Phase1Locked};
use crate::workflow_engine::args_merge::encode_plain_null_bytes;
use crate::workflow_engine::child_failure::{
    child_ended_with_its_parent, child_run_failure_in, ChildRunFailure, EndedChild,
};
use crate::workflow_engine::slice_work::SlicePiece;
use crate::workflow_engine::started_entries::owe_start_notices_on_routes_in;
use crate::workflow_engine::step_events::{
    record_duplicate_inbox_item_in, record_durable_step_change_in, DroppedInboxKind,
};
use perennial_core_db::db::Row;
use perennial_core_model::catalog::{CancelCause, DeadlineCause, PauseReason};

/// The statement that copies the outputs of completed child runs to their steps.
const MIRROR_COMPLETED_CHILDREN: &str = "durable_phase1_mirror_completed_children";

/// What phase 1 found.
pub(super) enum Phase1Result {
    Ready(Box<Phase1Output>),
    LostClaim,
    /// The run or its version has no row, or a leaf of the run is gone. The
    /// caller rolls back: a leaf that is gone aborted the transaction.
    RunAbsent,
}

/// What the wake-up does after the commit of phase 1.
pub(super) enum AfterPhase1 {
    /// It runs the body over this journal.
    RunsTheBody(BodyJournal),
    /// It ends with no run of the body.
    Ends(EndAfterPhase1),
}

/// The stored facts of the active segment that a replay reads beside the steps. A
/// stored value can be large, and a run can have many: phase 1 reads them only when
/// the body runs.
pub(super) struct BodyJournal {
    pub(super) outcomes: Vec<RecordedStepOutcomeRow>,
    pub(super) cancelled_step_causes: HashMap<i32, (Option<CancelCause>, Option<DeadlineCause>)>,
}

pub(super) struct Phase1Output {
    pub(super) run: DurableRunRow,
    /// The input of `run`, for the body.
    pub(super) input: LoadedRunInput,
    pub(super) version_meta: VersionMeta,
    pub(super) stored_value_limit: usize,
    pub(super) steps: Vec<RecordedStepRow>,
    pub(super) child_cascades: ChildCascades,
    pub(super) emitted_notices: bool,
    pub(super) after: AfterPhase1,
    pub(super) phase1_steps_recorded: i32,
    /// The steps that were open with work when phase 1 read them, with their
    /// hooks; the hooks of those that phase 1 ended start before its commit.
    pub(super) step_hooks: StepHookPlan,
    pub(super) open_with_work: BTreeSet<i32>,
    /// The last step before the first one that was open when phase 1 read the steps.
    pub(super) ended_through: i32,
    /// The time that phase 1 read under the run lock: the time of every row of
    /// its transaction, the started hooks too.
    pub(super) reconciled_at: DateTime<Utc>,
    /// What phase 1 left unwritten: then it wrote nothing at all.
    pub(super) unwritten_end: Option<UnwrittenEnd>,
}

/// Whether the turn may let its body run before it writes the end of the awaited step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EndCanWait {
    /// A later turn of a wake-up that lingers.
    Yes,
    /// The first turn of a wake-up, or one that does not linger: phase 1 writes.
    No,
}

/// The end of the awaited step that phase 1 read and did not write, with what its write
/// needs. It is all that phase 1 found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct UnwrittenEnd {
    pub(super) end: StepEnd,
    /// The time of the end that the body sees.
    pub(super) ended_at: DateTime<Utc>,
    /// The inbox item of the end. It is named and not bounded: another item can take a
    /// lower `seq` and commit later.
    pub(super) inbox_seq: i64,
    /// The counters of the run after the end.
    pub(super) open_steps: i32,
    pub(super) failed_steps: i32,
}

/// The facts that phase 1 reads and does not change.
pub(super) struct Phase1Input<'a> {
    /// Whether the end of the awaited step may stay unwritten ([`UnwrittenEnd`]).
    pub(super) end_can_wait: EndCanWait,
    pub(super) log: StatementLog,
    pub(super) leaves: &'a LeafNames,
    pub(super) task_runs_leaf: &'a str,
    pub(super) sup_leaf: &'a str,
    pub(super) begun: &'a BegunWakeUp,
    /// What the wake-up read for the open wait before this transaction.
    pub(super) look: &'a EarlyLook,
    /// The step limit of a segment that this build declares.
    pub(super) declared_step_limit: i16,
    /// The ended steps that an earlier turn of the wake-up read.
    pub(super) kept_front: &'a KeptFront,
    pub(super) deadline: WorkDeadline,
}

/// The facts of one phase 1 pass: the input and the database clock.
#[derive(Clone, Copy)]
struct Phase1Context<'a> {
    end_can_wait: EndCanWait,
    log: StatementLog,
    leaves: &'a LeafNames,
    begun: &'a BegunWakeUp,
    look: &'a EarlyLook,
    declared_step_limit: i16,
    kept_front: &'a KeptFront,
    deadline: WorkDeadline,
    db_now: DateTime<Utc>,
}

/// The run and its steps as phase 1 changes them.
struct Phase1State {
    run: DurableRunRow,
    steps: Vec<RecordedStepRow>,
    step_index_by_seq: HashMap<i32, usize>,
    phase1_steps_recorded: i32,
    child_cascades: ChildCascades,
    emitted_notices: bool,
    run_counters_dirty: bool,
    unwritten_end: Option<UnwrittenEnd>,
    /// The ends of `steps` that the step rows do not have yet.
    unwritten: UnwrittenEnds,
}

/// The step ends that phase 1 took from the inbox and holds in memory:
/// [`write_ends_in`] writes them with set statements.
#[derive(Debug, Default)]
struct UnwrittenEnds {
    ends: Vec<StepEnd>,
    /// The child step and the child run of each end whose child completed: the
    /// output of the child becomes the outcome of the step.
    completed_children: Vec<(i32, Uuid)>,
}

/// What phase 1 read before it changes anything.
struct Phase1Loaded {
    state: Phase1State,
    run_input: LoadedRunInput,
    locked_targets: LockedTargets,
    open_wait: Option<OpenWait>,
    version_meta: VersionMeta,
    stored_value_limit: usize,
    db_now: DateTime<Utc>,
    step_hooks: StepHookPlan,
    open_with_work: BTreeSet<i32>,
    ended_through: i32,
}

/// The steps of the active segment, and what phase 1 needs to end the open ones.
struct SegmentSteps {
    steps: Vec<RecordedStepRow>,
    open_with_work: BTreeSet<i32>,
    step_hooks: StepHookPlan,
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
///
/// [`Phase1Result::RunAbsent`] is the one answer for every leaf of the run that
/// is gone and that a read or the write of an outcome names: of the run row, the steps,
/// the outcomes, the signals, the wake-up records, the task runs, the superseded
/// attempts, the task run ends, and the events with the cause of an end. `tx` can hold
/// writes then, so the caller rolls it back.
///
/// Errors: a statement failed, or a stored fact broke its contract. The caller
/// rolls back. A statement that writes an event names the table of the feed too, so its
/// 42P01 is an error here: the entry of the engine reads then whether a leaf is gone
/// ([`end_of_failed_unit`]).
pub(super) async fn phase1_reconcile_in_tx(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
) -> Result<Phase1Result, BrokerError> {
    let mut loaded = match load_phase1(tx, input).await? {
        Phase1Load::Loaded(loaded) => loaded,
        Phase1Load::Ended(result) => return Ok(result),
    };
    let cx = Phase1Context {
        end_can_wait: input.end_can_wait,
        log: input.log,
        leaves: input.leaves,
        begun: input.begun,
        look: input.look,
        declared_step_limit: input.declared_step_limit,
        kept_front: input.kept_front,
        deadline: input.deadline,
        db_now: loaded.db_now,
    };
    let recovered = recover_lost_inline_steps(tx, input, cx.db_now, &mut loaded.state).await?;
    let defect = match recovered {
        LeafAnswer::Answered(defect) => defect,
        LeafAnswer::LeafGone => return Ok(Phase1Result::RunAbsent),
    };
    if let Some(detail) = defect {
        let end = EndAfterPhase1::Quarantine(Box::new(detail));
        return Ok(output_of(&cx, *loaded, AfterPhase1::Ends(end)));
    }
    loaded.state.step_index_by_seq = index_of(&loaded.state.steps);
    let LeafAnswer::Answered(inbox) = consume_inbox(tx, &cx, &mut loaded).await? else {
        return Ok(Phase1Result::RunAbsent);
    };
    let settle = settle_wait(
        tx,
        &cx,
        &mut loaded.state,
        loaded.open_wait.as_ref(),
        &inbox,
    );
    let LeafAnswer::Answered(not_storable) = settle.await? else {
        return Ok(Phase1Result::RunAbsent);
    };
    match inbox.rest {
        // An item that stays came before the due times.
        InboxRest::Items => {}
        InboxRest::NoneForWantOfRoom => {
            apply_end_window(tx, &cx, &mut loaded.state).await?;
            resolve_due_waits(tx, &cx, &mut loaded.state).await?;
        }
    }
    write_run_counters(tx, &cx, &loaded.state).await?;
    let after = match end_with_no_body(&cx, &loaded.state, &inbox, not_storable)? {
        Some(end) => AfterPhase1::Ends(end),
        None => match read_body_journal_in(tx, &cx, &mut loaded.state, &inbox).await? {
            LeafAnswer::Answered(journal) => AfterPhase1::RunsTheBody(journal),
            LeafAnswer::LeafGone => return Ok(Phase1Result::RunAbsent),
        },
    };
    Ok(output_of(&cx, *loaded, after))
}

/// How the wake-up ends when the body does not run after phase 1; none when it runs.
/// `not_storable` is the defect of an open wait whose answer does not fit its record.
/// Pure.
///
/// Errors: as [`held_run_state`].
fn end_with_no_body(
    cx: &Phase1Context<'_>,
    state: &Phase1State,
    inbox: &WaitInbox,
    not_storable: Option<QuarantineDetail>,
) -> Result<Option<EndAfterPhase1>, BrokerError> {
    let run_id = cx.begun.workflow_run_id;
    let held = held_run_state(run_id, cx.begun.claim_generation, state.run.state)?;
    Ok(end_by_run_state(held, inbox.rest, not_storable)
        .or_else(|| stay_at_the_open_wait(state, inbox)))
}

/// The end of the wake-up that the state `held` of the run decides; none for an active
/// run that phase 1 left with nothing to do before its body.
///
/// The defect `not_storable` comes before the items that phase 1 left: phase 1 consumed
/// the item that gave the answer, so the next wake-up would not find the defect. A run in
/// its ending has no such defect: its drain ends the wait with no answer. Pure.
fn end_by_run_state(
    held: HeldRunState,
    rest: InboxRest,
    not_storable: Option<QuarantineDetail>,
) -> Option<EndAfterPhase1> {
    match (held, rest, not_storable) {
        (HeldRunState::Active | HeldRunState::Paused, _, Some(detail)) => {
            Some(EndAfterPhase1::Quarantine(Box::new(detail)))
        }
        (HeldRunState::Active | HeldRunState::Paused, InboxRest::Items, None)
        | (HeldRunState::Ending, InboxRest::Items, _) => Some(EndAfterPhase1::ItemsLeft),
        (HeldRunState::Ending, InboxRest::NoneForWantOfRoom, _) => Some(EndAfterPhase1::Ending),
        (HeldRunState::Paused, InboxRest::NoneForWantOfRoom, None) => Some(EndAfterPhase1::Paused),
        (HeldRunState::Active, InboxRest::NoneForWantOfRoom, None) => None,
    }
}

/// The end of a wake-up of an active run whose body has no work after phase 1; none
/// when the body has work.
///
/// It has none when the wake-up came for the members of the wait at which the
/// body stands, and the wait has no answer yet. A durable function makes one
/// call after the other, so an open wait is its last recorded step. The body
/// runs for a command all the same: the replay after a resume or an unblock
/// shows at once whether the record fits the code. It runs for a recorded
/// version move, which only a replay settles, and for a wake-up with an empty
/// inbox. Pure.
fn stay_at_the_open_wait(state: &Phase1State, inbox: &WaitInbox) -> Option<EndAfterPhase1> {
    let came_for_members = inbox.rows > 0 && !inbox.items.contains(&WaitInboxItem::Command);
    let last = state.steps.iter().max_by_key(|step| step.step_seq);
    let (Some(step), true, None) = (last, came_for_members, state.run.pending_version_id) else {
        return None;
    };
    match (step.state.is_ended(), reason_of_open_wait(step.kind)) {
        (false, Some(reason)) => Some(EndAfterPhase1::StaysAtItsWait {
            step_seq: step.step_seq,
            reason,
            due_at: step.due_at,
        }),
        (true, _) | (false, None) => None,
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

/// The location of the run of the wake-up `begun`. Pure.
const fn own_location_of(begun: &BegunWakeUp) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
    }
}

/// Reads and locks the run of the wake-up with its input, or with the input that an
/// earlier turn kept.
///
/// Errors: as [`load_durable_run_row_in`].
async fn load_own_run(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
) -> Result<LeafAnswer<Option<DurableRunWithInput>>, BrokerError> {
    load_durable_run_row_in(
        tx,
        input.log,
        &input.leaves.run_leaf,
        own_location_of(input.begun),
        input.kept_front.input(),
        true,
        input.deadline,
    )
    .await
}

/// Reads the run, its version, its active segment steps and the hook plan of
/// its open steps, under the fence of the wake-up. A leaf that is gone ends
/// phase 1 as a run with no row does.
async fn load_phase1(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
) -> Result<Phase1Load, BrokerError> {
    let Phase1Input {
        log,
        begun,
        deadline,
        ..
    } = *input;
    let own_location = own_location_of(begun);
    let DurableRunWithInput {
        run,
        input: run_input,
    } = match load_own_run(tx, input).await? {
        LeafAnswer::Answered(Some(loaded)) => loaded,
        LeafAnswer::Answered(None) | LeafAnswer::LeafGone => {
            return Ok(Phase1Load::Ended(Phase1Result::RunAbsent))
        }
    };
    let lock = lock_targets_and_read_on(tx, input, &run, own_location);
    let LeafAnswer::Answered(Phase1Locked {
        targets: locked_targets,
        open_wait,
    }) = lock.await?
    else {
        return Ok(Phase1Load::Ended(Phase1Result::RunAbsent));
    };
    if !run.is_claimed_by(begun) {
        return Ok(Phase1Load::Ended(Phase1Result::LostClaim));
    }
    let (db_now, stored_value_limit) =
        read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let Some(version_meta) = read_version_meta_of(tx, input, run.workflow_version_id).await? else {
        return Ok(Phase1Load::Ended(Phase1Result::RunAbsent));
    };
    let load = load_steps_and_hook_plan(tx, input, &run, own_location);
    let LeafAnswer::Answered(segment) = load.await? else {
        return Ok(Phase1Load::Ended(Phase1Result::RunAbsent));
    };
    let SegmentSteps {
        steps,
        open_with_work,
        step_hooks,
    } = segment;
    let ended_through = ended_through(run.segment_first_seq, &steps);
    Ok(Phase1Load::Loaded(Box::new(Phase1Loaded {
        state: Phase1State {
            run,
            steps,
            step_index_by_seq: HashMap::new(),
            phase1_steps_recorded: 0,
            child_cascades: ChildCascades::default(),
            emitted_notices: false,
            run_counters_dirty: false,
            unwritten_end: None,
            unwritten: UnwrittenEnds::default(),
        },
        run_input,
        locked_targets,
        open_wait,
        version_meta,
        stored_value_limit,
        db_now,
        step_hooks,
        open_with_work,
        ended_through,
    })))
}

/// Takes the locks of `run` and of the targets of its open wait, and sends the reads that
/// phase 1 does next right behind them ([`ReadsBehindTheLock`]).
///
/// Errors: as [`lock_open_wait_targets_in_phase1`].
async fn lock_targets_and_read_on(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
    run: &DurableRunRow,
    own_location: WorkflowRunLocation,
) -> Result<LeafAnswer<Phase1Locked>, BrokerError> {
    let Phase1Input {
        log,
        leaves,
        look,
        kept_front,
        deadline,
        ..
    } = *input;
    let behind = ReadsBehindTheLock::of(
        own_location,
        leaves,
        run.workflow_version_id,
        kept_front.through(run.segment_first_seq),
    );
    lock_open_wait_targets_in_phase1(
        tx,
        log,
        leaves,
        own_location,
        look,
        behind.reads(),
        deadline,
    )
    .await
}

/// Loads the steps of the active segment and the hook plan of the steps that
/// phase 1 may end, and takes the limit key locks of their hooks before the
/// first in-flight write. [`LeafAnswer::LeafGone`]: the leaf of the steps is
/// gone.
///
/// Errors: a statement failed, or a step row does not decode.
async fn load_steps_and_hook_plan(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
    run: &DurableRunRow,
    own_location: WorkflowRunLocation,
) -> Result<LeafAnswer<SegmentSteps>, BrokerError> {
    let Phase1Input {
        log,
        leaves,
        begun,
        kept_front,
        deadline,
        ..
    } = *input;
    // Only the steps of the active segment, and of these only the ones after the ended
    // front that an earlier turn of this wake-up read.
    let load = load_active_segment_steps_in(
        tx,
        log,
        &leaves.steps_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        kept_front.through(run.segment_first_seq),
        deadline,
    );
    let LeafAnswer::Answered(later) = load.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let steps = kept_front.steps_with(run.segment_first_seq, later);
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
    Ok(LeafAnswer::Answered(SegmentSteps {
        steps,
        open_with_work,
        step_hooks,
    }))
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
/// one is found. [`LeafAnswer::LeafGone`]: as [`reconcile_lost_inline_steps_in_tx`], and
/// `state` is used no more.
///
/// Errors: as [`reconcile_lost_inline_steps_in_tx`].
async fn recover_lost_inline_steps(
    tx: &mut Transaction<'_>,
    input: &Phase1Input<'_>,
    db_now: DateTime<Utc>,
    state: &mut Phase1State,
) -> Result<LeafAnswer<Option<QuarantineDetail>>, BrokerError> {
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
    let recovered = reconcile_lost_inline_steps_in_tx(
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
    let report = match recovered {
        LeafAnswer::Answered(report) => report,
        LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let defect = report
        .wake_up_end_not_recorded_gen
        .map(|wake_up_generation| QuarantineDetail::WakeUpEndNotRecorded { wake_up_generation });
    Ok(LeafAnswer::Answered(defect))
}

/// Reads the stored facts that the replay of the body needs beside the steps. An
/// empty segment has none; the first body of a segment stores the step limit of
/// the segment in their place, and `inbox` says how phase 1 then commits
/// ([`StepLimitCommit::of`]). [`LeafAnswer::LeafGone`]: the leaf of the outcomes
/// is gone, or as [`causes_of_cancelled_steps_in`].
///
/// Errors: a statement failed, or a cancelled step has no cause.
async fn read_body_journal_in(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    inbox: &WaitInbox,
) -> Result<LeafAnswer<BodyJournal>, BrokerError> {
    if state.steps.is_empty() {
        if state.run.segment_step_limit.is_none() {
            store_segment_step_limit_in(tx, cx, StepLimitCommit::of(inbox.rows)).await?;
            state.run.segment_step_limit = Some(cx.declared_step_limit);
        }
        return Ok(LeafAnswer::Answered(BodyJournal {
            outcomes: Vec::new(),
            cancelled_step_causes: HashMap::new(),
        }));
    }
    let run = WorkflowRunLocation {
        workflow_run_id: cx.begun.workflow_run_id,
        retention_class_id: cx.begun.retention_class_id,
    };
    let first_seq = state.run.segment_first_seq;
    let load = load_active_segment_outcomes_in(
        tx,
        cx.log,
        cx.leaves,
        run.workflow_run_id,
        run.retention_class_id,
        cx.kept_front.through(first_seq),
        cx.deadline,
    );
    let LeafAnswer::Answered(later) = load.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let outcomes = cx.kept_front.outcomes_with(first_seq, later);
    let read = causes_of_cancelled_steps_in(tx, cx.log, run, &state.steps, cx.deadline);
    let LeafAnswer::Answered(cancelled_step_causes) = read.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    Ok(LeafAnswer::Answered(BodyJournal {
        outcomes,
        cancelled_step_causes,
    }))
}

/// Whether the commit of a phase 1 that stores the step limit of a segment waits until its
/// log is on the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepLimitCommit {
    /// As the session commits: phase 1 can hold another write.
    AsTheSession,
    /// Phase 1 wrote the step limit and nothing else.
    DoesNotWait,
}

impl StepLimitCommit {
    /// The commit of a phase 1 whose inbox held `inbox_rows` items, for a segment with no
    /// recorded step and a run whose body runs next.
    ///
    /// Each other write of phase 1 needs one of three things: a recorded step of the segment
    /// (a lost attempt, a wait, a sleep, an open `stop_steps`, a counter, a hook), an item of
    /// the inbox, or an end window that is due, after which no body runs. Pure.
    fn of(inbox_rows: usize) -> Self {
        match inbox_rows {
            0 => Self::DoesNotWait,
            _ => Self::AsTheSession,
        }
    }

    /// Whether the statement switches the wait off for its transaction. Pure.
    fn switches_the_wait_off(self) -> bool {
        match self {
            Self::AsTheSession => false,
            Self::DoesNotWait => true,
        }
    }
}

/// Stores the declared step limit as the one of the active segment, and sets how `tx`
/// commits. The caller holds the row of the run. The setting ends with `tx`.
async fn store_segment_step_limit_in(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    commit: StepLimitCommit,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE perennial.{} SET segment_step_limit = $3 \
         WHERE id = $1 AND retention_class_id = $2 \
         RETURNING CASE WHEN $4 THEN set_config('synchronous_commit', 'off', true) END",
        cx.leaves.run_leaf
    );
    execute_leaf_in(
        tx,
        cx.log,
        "durable_phase1_store_segment_step_limit",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bool,
        ],
        &[
            &cx.begun.workflow_run_id,
            &cx.begun.retention_class_id,
            &cx.declared_step_limit,
            &commit.switches_the_wait_off(),
        ],
        cx.deadline,
    )
    .await?;
    Ok(())
}

/// The output of phase 1, after which the wake-up goes on as `after` says. Pure.
fn output_of(cx: &Phase1Context<'_>, loaded: Phase1Loaded, after: AfterPhase1) -> Phase1Result {
    let Phase1Loaded {
        state,
        run_input,
        version_meta,
        stored_value_limit,
        step_hooks,
        open_with_work,
        ended_through,
        ..
    } = loaded;
    Phase1Result::Ready(Box::new(Phase1Output {
        run: state.run,
        input: run_input,
        version_meta,
        stored_value_limit,
        steps: state.steps,
        child_cascades: state.child_cascades,
        emitted_notices: state.emitted_notices,
        after,
        phase1_steps_recorded: state.phase1_steps_recorded,
        step_hooks,
        open_with_work,
        ended_through,
        reconciled_at: cx.db_now,
        unwritten_end: state.unwritten_end,
    }))
}

// ---------------------------------------------------------------------------
// The inbox
// ---------------------------------------------------------------------------

/// Consumes the inbox items (kind 1 step task ended, kind 3 child ended,
/// kind 4 commands, and the items that the open wait settles) that the slice has
/// room for ([`InboxSlice`]), deletes them, and gives the items for the open wait. A
/// pause or a resume that the run passes on to its children stays until their
/// delivery deletes it. [`LeafAnswer::LeafGone`]: the end of a child needs the leaf of
/// the outcomes, which is gone, and `loaded` is used no more.
///
/// Errors: a statement failed, or an item breaks its contract.
async fn consume_inbox(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    loaded: &mut Phase1Loaded,
) -> Result<LeafAnswer<WaitInbox>, BrokerError> {
    let Phase1Loaded {
        state,
        locked_targets,
        step_hooks,
        ..
    } = loaded;
    let load = LOAD_INBOX_ITEMS
        .bind()
        .value(&cx.begun.workflow_run_id)
        .finish();
    let inbox_rows = query_in(tx, cx.log, &load, cx.deadline).await?;
    let items: Vec<InboxItemRow> = inbox_rows
        .iter()
        .map(inbox_item_of)
        .collect::<Result<_, _>>()?;
    let end_that_can_wait = task_end_that_can_wait(cx, &items, state, step_hooks);
    let mut consumed_inbox_seqs: Vec<i64> = Vec::with_capacity(items.len());
    let mut slice = InboxSlice::of(locked_targets, cx.deadline);
    for item in &items {
        if cx.look.confirms(item.seq) {
            consumed_inbox_seqs.push(item.seq);
            continue;
        }
        let wait_item =
            WaitInboxItem::from_row(item.kind, item.step_seq, item.signal_seq, item.other_run_id)?;
        if !slice.takes(wait_item, cost_of(state, step_hooks, item)) {
            continue;
        }
        consumed_inbox_seqs.push(item.seq);
        if wait_item == WaitInboxItem::Command {
            // A command comes after the ends before it, in the rows and in the events.
            let LeafAnswer::Answered(()) = write_ends_in(tx, cx, state).await? else {
                return Ok(LeafAnswer::LeafGone);
            };
        }
        let LeafAnswer::Answered(()) = apply_inbox_item(tx, cx, state, item).await? else {
            return Ok(LeafAnswer::LeafGone);
        };
    }
    match end_that_can_wait {
        Some(seq) if consumed_inbox_seqs.contains(&seq) => leave_the_end_unwritten(cx, state, seq),
        Some(_) | None => {
            let LeafAnswer::Answered(()) = write_ends_in(tx, cx, state).await? else {
                return Ok(LeafAnswer::LeafGone);
            };
            delete_consumed_items_in(tx, cx, state, consumed_inbox_seqs).await?;
        }
    }
    for other_run_id in cx.look.unsettled_runs().iter().copied() {
        slice.add_run_of_the_look(other_run_id);
    }
    Ok(LeafAnswer::Answered(slice.into_wait_inbox(items.len())))
}

/// The `seq` of the one item of `items`, when it is the end of the task of an open step
/// and the write of that end can wait until the body made its next call; none when
/// phase 1 must write.
///
/// The end can wait only when phase 1 has nothing else to do: the run is active, no
/// version move and no end window is pending, no step has an end hook, and no other step
/// is open, so no wait and no due time. Pure.
fn task_end_that_can_wait(
    cx: &Phase1Context<'_>,
    items: &[InboxItemRow],
    state: &Phase1State,
    hooks: &StepHookPlan,
) -> Option<i64> {
    let ([item], EndCanWait::Yes) = (items, cx.end_can_wait) else {
        return None;
    };
    let ended = state.step_index_by_seq.get(&item.step_seq?)?;
    let only_open_step = state
        .steps
        .iter()
        .enumerate()
        .all(|(idx, step)| step.state.is_ended() != (idx == *ended));
    let nothing_else = only_open_step
        && state.steps[*ended].kind == DurableStepKind::QueuedTask
        && WorkflowRunState::from_db_code(state.run.state) == Some(WorkflowRunState::Active)
        && state.run.pending_version_id.is_none()
        && state.run.end_window_ends_at.is_none()
        && state.phase1_steps_recorded == 0
        && hooks.has_no_hooks();
    (item.kind == 1 && nothing_else).then_some(item.seq)
}

/// Keeps the one end that phase 1 took from the inbox item `inbox_seq` for a later
/// transaction, in place of its write.
///
/// # Panics
///
/// When phase 1 took another number of ends: [`task_end_that_can_wait`] lets one wait.
fn leave_the_end_unwritten(cx: &Phase1Context<'_>, state: &mut Phase1State, inbox_seq: i64) {
    let ends = std::mem::take(&mut state.unwritten).ends;
    let [end] = ends.as_slice() else {
        panic!(
            "workflow run {}: phase 1 took {} ends from one inbox item",
            cx.begun.workflow_run_id,
            ends.len()
        );
    };
    state.run_counters_dirty = false;
    state.unwritten_end = Some(UnwrittenEnd {
        end: *end,
        ended_at: cx.db_now,
        inbox_seq,
        open_steps: state.run.open_steps,
        failed_steps: state.run.failed_steps,
    });
}

/// What the inbox item `item` costs the slice beside a read of the open wait.
///
/// - The end of an open step is a row of the set statements, with one row for each end
///   hook. A child step has an event of its own too.
/// - A failed child, a command, and the event of a repeated end need statements of
///   their own.
/// - A signal or a change costs nothing here: the open wait settles it. An item of no
///   known kind ends phase 1 with its defect. Pure.
fn cost_of(state: &Phase1State, hooks: &StepHookPlan, item: &InboxItemRow) -> SlicePiece {
    let step = item
        .step_seq
        .and_then(|step_seq| state.step_index_by_seq.get(&step_seq))
        .map(|&idx| &state.steps[idx]);
    let hook_runs = item
        .step_seq
        .map_or(0, |step_seq| hooks.hook_count_of(step_seq));
    let is_open = step.is_some_and(|step| !step.state.is_ended());
    match (item.kind, item.outcome_kind) {
        (1, _) if is_open => SlicePiece::in_set_statements(hook_runs),
        (3, Some(1)) if is_open => SlicePiece::in_set_statements(1 + hook_runs),
        (3, _) if is_open => SlicePiece::with_statements(1 + hook_runs),
        (1 | 3 | 4, _) => SlicePiece::with_statements(0),
        _ => SlicePiece::in_set_statements(0),
    }
}

/// Deletes the inbox items `consumed`, but those that a cascade to the child runs
/// carries, and keeps the carried ones for the delivery.
///
/// Errors: a statement failed.
async fn delete_consumed_items_in(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &Phase1State,
    mut consumed: Vec<i64>,
) -> Result<(), BrokerError> {
    let run_id = cx.begun.workflow_run_id;
    consumed.retain(|seq| !state.child_cascades.carries(*seq));
    if !consumed.is_empty() {
        let delete = DELETE_INBOX_ITEMS
            .bind()
            .value(&run_id)
            .value(&consumed)
            .finish();
        let _deleted: u64 = execute_in(tx, cx.log, &delete, cx.deadline).await?;
    }
    keep_carried_items_in(tx, cx.log, run_id, &state.child_cascades, cx.deadline).await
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

/// Applies one inbox item. A signal, change or reply item changes nothing
/// here: the open wait settles it, and an item that answers no wait leaves
/// its signal buffered. [`LeafAnswer::LeafGone`]: as [`apply_step_or_child_end`].
async fn apply_inbox_item(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    item: &InboxItemRow,
) -> Result<LeafAnswer<()>, BrokerError> {
    match item.kind {
        1 => apply_step_or_child_end(tx, cx, state, item, DroppedInboxKind::StepEnded).await,
        3 => apply_step_or_child_end(tx, cx, state, item, DroppedInboxKind::ChildEnded).await,
        4 => apply_command(tx, cx, state, item)
            .await
            .map(LeafAnswer::Answered),
        2 | 5 | 6 => Ok(LeafAnswer::Answered(())),
        _ => Err(inbox_shape_defect(cx, item, "has no kind 1 to 6")),
    }
}

/// The defect of the inbox item `item` that breaks the CHECK
/// `perennial_workflow_run_inbox_shape_by_kind`: `what` says how. Pure.
fn inbox_shape_defect(cx: &Phase1Context<'_>, item: &InboxItemRow, what: &str) -> BrokerError {
    RowDecodeError::Shape {
        statement: LOAD_INBOX_ITEMS.name(),
        reason: format!(
            "inbox item {} (kind {}) of workflow run {} {what} (CHECK \
             perennial_workflow_run_inbox_shape_by_kind)",
            item.seq, item.kind, cx.begun.workflow_run_id
        ),
    }
    .into()
}

/// Ends the open step that a step task (kind 1) or a child (kind 3) ended, in
/// memory: [`write_ends_in`] writes the end. The failure of a child is written
/// here, because its cause needs reads of its own. [`LeafAnswer::LeafGone`]: as
/// [`mirror_failed_child`].
async fn apply_step_or_child_end(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    item: &InboxItemRow,
    dropped: DroppedInboxKind,
) -> Result<LeafAnswer<()>, BrokerError> {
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
            .await
            .map(LeafAnswer::Answered);
        }
        let named_by = format!("inbox item {} (kind {})", item.seq, item.kind);
        return Err(named_step_without_row(cx, sseq, &named_by).into());
    };
    if state.steps[idx].state == DurableStepState::KeptRunning {
        // The run left the child of the step running: this is the first end of the
        // child, and no duplicate.
        return Ok(LeafAnswer::Answered(()));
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
        .await
        .map(LeafAnswer::Answered);
    }
    let reported = match okind {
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
    let new_state = match item.kind {
        3 => match take_outcome_of_child(tx, cx, state, idx, reported).await? {
            LeafAnswer::Answered(new_state) => new_state,
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        },
        _ => reported,
    };
    end_step_in_memory(state, idx, new_state, cx.db_now);
    Ok(LeafAnswer::Answered(()))
}

/// Takes the outcome of the ended child of the open step at `idx` as the outcome of
/// the step, so the replay reads one leaf. `reported` is the end that the inbox item
/// names. Gives the state in which the step ends: a child that ended with this run
/// ([`child_ended_with_its_parent`]) cancels its step. [`LeafAnswer::LeafGone`]: as
/// [`mirror_failed_child`].
///
/// Errors: the step names no child, or as [`mirror_failed_child`].
async fn take_outcome_of_child(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    idx: usize,
    reported: DurableStepState,
) -> Result<LeafAnswer<DurableStepState>, BrokerError> {
    let step_seq = state.steps[idx].step_seq;
    let child = child_run_of_step(cx.begun.workflow_run_id, &state.steps[idx])?;
    Ok(LeafAnswer::Answered(match reported {
        DurableStepState::Succeeded => {
            state.unwritten.completed_children.push((step_seq, child));
            reported
        }
        DurableStepState::Failed => {
            let mirror = mirror_failed_child(tx, cx, step_seq, child);
            let LeafAnswer::Answered(child_state) = mirror.await? else {
                return Ok(LeafAnswer::LeafGone);
            };
            match child_ended_with_its_parent(child_state, state.run.state) {
                true => DurableStepState::Cancelled,
                false => DurableStepState::Failed,
            }
        }
        DurableStepState::Cancelled
        | DurableStepState::Pending
        | DurableStepState::Ready
        | DurableStepState::Started
        | DurableStepState::Skipped
        | DurableStepState::KeptRunning => reported,
    }))
}

/// The defect of a child step whose ended child has no row: the end of a child
/// writes the parent's inbox item in its own transaction, and the child's row is in
/// the tree's range, which cannot close while the parent runs. Pure.
fn ended_child_without_row(
    cx: &Phase1Context<'_>,
    step_seq: i32,
    child_run_id: Uuid,
) -> ContractBreach {
    let child = format!(
        "the child run {child_run_id} of step {step_seq} of durable run {}, which has ended,",
        cx.begun.workflow_run_id
    );
    ContractBreach::row_missing(child, "perennial_workflow_runs")
}

/// The breach of the step `step_seq` that `named_by` (an inbox item or an open
/// wait) names, and that the active segment does not hold. Pure.
fn named_step_without_row(cx: &Phase1Context<'_>, step_seq: i32, named_by: &str) -> ContractBreach {
    let step = format!(
        "step {step_seq} of durable run {}, which {named_by} names,",
        cx.begun.workflow_run_id
    );
    ContractBreach::row_missing(step, "the active segment")
}

/// Writes the outputs of the completed child runs of `children` (step, child run)
/// as the outcomes of their steps, in one statement: the outputs do not leave the
/// database. [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone. The statement
/// names the leaf of the run too, which the row lock of the run holds.
///
/// Errors: a statement failed, or a child has no row ([`ended_child_without_row`]).
async fn mirror_completed_children_in(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    children: &[(i32, Uuid)],
) -> Result<LeafAnswer<()>, BrokerError> {
    if children.is_empty() {
        return Ok(LeafAnswer::Answered(()));
    }
    let step_seqs: Vec<i32> = children
        .iter()
        .map(|(step_seq, _child)| *step_seq)
        .collect();
    let child_ids: Vec<Uuid> = children.iter().map(|(_step_seq, child)| *child).collect();
    let sql = format!(
        "WITH child AS ( \
             SELECT u.step_seq, u.child_run_id, r.id, r.result_or_error \
             FROM unnest($4::int4[], $5::uuid[]) AS u(step_seq, child_run_id) \
             LEFT JOIN LATERAL ( \
                 SELECT c.id, c.result_or_error FROM perennial.{} AS c \
                 WHERE c.id = u.child_run_id AND c.retention_class_id = $2 \
                 OFFSET 0 \
             ) AS r ON true \
         ), mirrored AS ( \
             INSERT INTO perennial.{} ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, \
                 error_code_id, outcome_kind, retention_class_id, envelope \
             ) \
             SELECT $1, $3, NULL, step_seq, NULL, 1::smallint, $2, coalesce(result_or_error, $6) \
             FROM child WHERE id IS NOT NULL \
             ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING \
         ) \
         SELECT step_seq, child_run_id FROM child WHERE id IS NULL ORDER BY step_seq LIMIT 1",
        cx.leaves.run_leaf, cx.leaves.outcomes_leaf
    );
    let without_row = match query_unnamed_in(
        tx,
        cx.log,
        MIRROR_COMPLETED_CHILDREN,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4Array,
            ParameterType::UuidArray,
            ParameterType::Bytea,
        ],
        &[
            &cx.begun.workflow_run_id,
            &cx.begun.retention_class_id,
            &cx.db_now,
            &step_seqs,
            &child_ids,
            &encode_plain_null_bytes(),
        ],
        cx.deadline,
    )
    .await
    {
        Ok(rows) => rows,
        // The leaf of the outcomes is gone: no output of a child is stored.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    match without_row.first() {
        None => Ok(LeafAnswer::Answered(())),
        Some(row) => Err(ended_child_without_row(
            cx,
            get_col(row, MIRROR_COMPLETED_CHILDREN, "step_seq")?,
            get_col(row, MIRROR_COMPLETED_CHILDREN, "child_run_id")?,
        )
        .into()),
    }
}

/// Writes the failure of the ended child run `child_run_id` as the outcome of the
/// step `step_seq`. Gives the state in which the child ended. [`LeafAnswer::LeafGone`]:
/// as [`insert_child_failed_outcome`].
///
/// Errors: a statement failed, the child has no row ([`ended_child_without_row`]),
/// or as [`child_run_failure_in`].
async fn mirror_failed_child(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    step_seq: i32,
    child_run_id: Uuid,
) -> Result<LeafAnswer<i16>, BrokerError> {
    let run_leaf = &cx.leaves.run_leaf;
    let class = cx.begun.retention_class_id;
    let child =
        load_child_run_row_in(tx, cx.log, run_leaf, child_run_id, class, cx.deadline).await?;
    let Some(child) = child else {
        return Err(ended_child_without_row(cx, step_seq, child_run_id).into());
    };
    let ended_in = child.state;
    let insert = insert_child_failed_outcome(tx, cx, step_seq, child);
    Ok(match insert.await? {
        LeafAnswer::Answered(()) => LeafAnswer::Answered(ended_in),
        LeafAnswer::LeafGone => LeafAnswer::LeafGone,
    })
}

/// Inserts the failed outcome of a step that ended with its child's failure.
/// [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone, or as
/// [`child_run_failure_in`].
///
/// Errors: a statement failed, or as [`child_run_failure_in`].
async fn insert_child_failed_outcome(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    step_seq: i32,
    child_run: ChildRunRow,
) -> Result<LeafAnswer<()>, BrokerError> {
    let failure = child_run_failure_in(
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
    );
    let LeafAnswer::Answered(ChildRunFailure {
        code: code_str,
        envelope: env,
    }) = failure.await?
    else {
        return Ok(LeafAnswer::LeafGone);
    };
    let code = stored_error_code_of(&code_str, &format!("child run {}", child_run.id))?;
    let err_id = lookup_error_code_id_in(tx, cx.log, &code, cx.deadline).await?;
    let ins_out_sql = format!(
        "INSERT INTO perennial.{} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, NULL, $3, $4, 2::smallint, $5, $6) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING",
        cx.leaves.outcomes_leaf
    );
    let inserted = execute_unnamed_in(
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
    .await;
    match inserted {
        Ok(()) => Ok(LeafAnswer::Answered(())),
        // The leaf of the outcomes is gone: the failure of the child is not stored.
        Err(err) if is_undefined_table(&err) => Ok(LeafAnswer::LeafGone),
        Err(err) => Err(BrokerError::Statement(err)),
    }
}

/// Ends the open step at `idx` in the state `new_state` at `ended_at`, in memory:
/// the step, the counters of the run, and the end that [`write_ends_in`] writes.
fn end_step_in_memory(
    state: &mut Phase1State,
    idx: usize,
    new_state: DurableStepState,
    ended_at: DateTime<Utc>,
) {
    let ended_rank = state.run.count_step_end();
    if new_state == DurableStepState::Failed {
        state.run.failed_steps += 1;
    }
    state.run_counters_dirty = true;
    state.phase1_steps_recorded += 1;
    let step = &mut state.steps[idx];
    step.state = new_state;
    step.ended_at = Some(ended_at);
    step.ended_rank = Some(ended_rank);
    state.unwritten.ends.push(StepEnd {
        step_seq: step.step_seq,
        kind: step.kind,
        task_run_id: step.task_run_id,
        state: new_state,
        ended_rank,
    });
}

/// Writes the step ends that phase 1 holds in memory, with the outputs of the
/// completed children; nothing when it holds none. [`LeafAnswer::LeafGone`]: as
/// [`mirror_completed_children_in`]. The transaction holds the leaf of the steps since
/// its read of the open wait.
///
/// Errors: as [`mirror_completed_children_in`] and [`write_step_ends_in`].
async fn write_ends_in(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
) -> Result<LeafAnswer<()>, BrokerError> {
    let unwritten = std::mem::take(&mut state.unwritten);
    let mirror = mirror_completed_children_in(tx, cx, &unwritten.completed_children);
    let LeafAnswer::Answered(()) = mirror.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    write_step_ends_in(
        tx,
        cx.log,
        &cx.leaves.steps_leaf,
        cx.leaves.step_event_scope(cx.begun),
        &unwritten.ends,
        cx.db_now,
        cx.deadline,
    )
    .await
    .map(LeafAnswer::Answered)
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
        Some(7) if state.run.state == 2 && is_pause_of_the_parent(state.run.pause_reason) => {
            resume_run_by_parent(tx, cx, state).await?;
            pass_on_to_started_children(cx, state, item, ChildCommand::Resume)?;
        }
        Some(3) | Some(5) => enter_ending_by_command(tx, cx, state, item).await?,
        // A pause, a resume, an unblock or a parent's cascade that the run's
        // state does not take, a parent's resume of a run that another command paused, and a pending version move (6), change nothing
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
    state.run.pause_reason = Some(PauseReason::Parent.to_db_code());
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
    state.run.pause_reason = None;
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
        // `perennial_enter_workflow_ending` keeps the end of a run that is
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

/// Settles the open wait for first or wait for all: its answer in inbox order, then
/// its time. Its time answers only when no item for its members stays in the inbox.
/// Gives the defect of an answer that does not fit its record.
/// [`LeafAnswer::LeafGone`]: the leaf of the signals or of the outcomes is gone.
async fn settle_wait(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
    open_wait: Option<&OpenWait>,
    inbox: &WaitInbox,
) -> Result<LeafAnswer<Option<QuarantineDetail>>, BrokerError> {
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
        open_wait,
        &mut state.steps,
        &mut wait_counters,
        cx.deadline,
    )
    .await?;
    match settled {
        OpenWaitSettled::Answered => {
            state.run.open_steps = wait_counters.open_steps;
            state.run.next_ended_rank = wait_counters.next_ended_rank;
            state.run_counters_dirty = true;
            state.phase1_steps_recorded += 1;
            Ok(LeafAnswer::Answered(None))
        }
        OpenWaitSettled::NoAnswerYet => Ok(LeafAnswer::Answered(None)),
        OpenWaitSettled::AnswerNotStorable(detail) => Ok(LeafAnswer::Answered(Some(detail))),
        OpenWaitSettled::LeafGone => Ok(LeafAnswer::LeafGone),
    }
}

/// Enters the ending of a run whose end window has passed.
async fn apply_end_window(
    tx: &mut Transaction<'_>,
    cx: &Phase1Context<'_>,
    state: &mut Phase1State,
) -> Result<(), BrokerError> {
    if end_window_is_due(state.run.state, state.run.end_window_ends_at, cx.db_now) {
        enter_ending_at_end_window(tx, cx, state).await?;
    }
    Ok(())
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
        return Err(named_step_without_row(cx, wseq, "an open sleep wait").into());
    };
    if state.steps[idx].state.is_ended() {
        return Ok(false);
    }
    let rank = state.run.next_ended_rank;
    state.run.next_ended_rank += 1;
    state.run.open_steps = (state.run.open_steps - 1).max(0);
    state.run_counters_dirty = true;
    let upd_sql = format!(
        "UPDATE perennial.{} SET state = 4::smallint, ended_at = $4, ended_rank = $5 \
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
    state.phase1_steps_recorded += 1;
    Ok(true)
}

/// The stored count of the `still_open` members of the wait `step_seq`. Pure.
///
/// Errors: the count does not fit its column.
fn stop_steps_remaining(
    run_id: Uuid,
    step_seq: i32,
    still_open: usize,
) -> Result<i32, ContractBreach> {
    i32::try_from(still_open).map_err(|_| {
        ContractBreach::does_not_encode(
            format!("the open stop_steps wait {step_seq} of durable run {run_id}"),
            format!("its {still_open} open members are above i32::MAX"),
        )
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
        return Err(named_step_without_row(cx, wseq, "an open stop_steps wait").into());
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
        "UPDATE perennial.{} \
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
        "UPDATE perennial.{} SET remaining_members = $4 \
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
    let counters = [
        state.run.open_steps,
        state.run.failed_steps,
        state.run.next_ended_rank,
    ];
    write_counters_in(tx, cx.log, cx.leaves, cx.begun, counters, cx.deadline).await
}

/// Writes the counters of the run: its open steps, its failed steps and its next rank.
///
/// Errors: the statement failed.
pub(super) async fn write_counters_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
    [open_steps, failed_steps, next_ended_rank]: [i32; 3],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE perennial.{} \
         SET open_steps = $3, failed_steps = $4, next_ended_rank = $5 \
         WHERE id = $1 AND retention_class_id = $2",
        leaves.run_leaf
    );
    execute_leaf_in(
        tx,
        log,
        "durable_phase1_update_run_counters",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &begun.workflow_run_id,
            &begun.retention_class_id,
            &open_steps,
            &failed_steps,
            &next_ended_rank,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_steps_remaining_returns_an_error_above_i32_max_instead_of_panicking() {
        assert_eq!(
            stop_steps_remaining(uuid::Uuid::nil(), 7, 3).expect("fits i32"),
            3
        );
        let above = usize::try_from(i64::from(i32::MAX) + 1).expect("a 64-bit usize");
        let refused = stop_steps_remaining(uuid::Uuid::nil(), 7, above)
            .expect_err("above i32::MAX returns an error");
        assert_eq!(
            refused.subject(),
            format!(
                "the open stop_steps wait 7 of durable run {}",
                uuid::Uuid::nil()
            )
        );
    }

    const HELD: [HeldRunState; 3] = [
        HeldRunState::Active,
        HeldRunState::Paused,
        HeldRunState::Ending,
    ];

    fn not_storable() -> Option<QuarantineDetail> {
        Some(QuarantineDetail::WakeUpEndNotRecorded {
            wake_up_generation: 1,
        })
    }

    /// The next wake-up does not find the defect: the item that gave the answer is
    /// consumed.
    #[test]
    fn a_defect_of_the_open_wait_comes_before_the_items_that_phase_1_left() {
        for rest in [InboxRest::Items, InboxRest::NoneForWantOfRoom] {
            for held in [HeldRunState::Active, HeldRunState::Paused] {
                let end = end_by_run_state(held, rest, not_storable());
                assert!(
                    matches!(end, Some(EndAfterPhase1::Quarantine(_))),
                    "{held:?}, {rest:?}: {end:?}"
                );
            }
        }
    }

    #[test]
    fn the_drain_of_an_ending_takes_no_defect_of_the_open_wait() {
        let end = end_by_run_state(
            HeldRunState::Ending,
            InboxRest::NoneForWantOfRoom,
            not_storable(),
        );
        assert!(matches!(end, Some(EndAfterPhase1::Ending)), "{end:?}");
    }

    /// An item that stays can change the drain, the next timer and the body.
    #[test]
    fn a_wake_up_that_left_items_does_nothing_more_in_any_state_of_its_run() {
        for held in HELD {
            let end = end_by_run_state(held, InboxRest::Items, None);
            assert!(
                matches!(end, Some(EndAfterPhase1::ItemsLeft)),
                "{held:?}: {end:?}"
            );
        }
    }

    #[test]
    fn a_wake_up_that_left_nothing_ends_as_the_state_of_its_run_says() {
        let [active, paused, ending] =
            HELD.map(|held| end_by_run_state(held, InboxRest::NoneForWantOfRoom, None));
        assert!(active.is_none(), "the body decides: {active:?}");
        assert!(matches!(paused, Some(EndAfterPhase1::Paused)), "{paused:?}");
        assert!(matches!(ending, Some(EndAfterPhase1::Ending)), "{ending:?}");
    }
}
