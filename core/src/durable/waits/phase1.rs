//! Phase 1 of a durable wake-up for the run's one open wait: its lock S on the
//! wait's workflow run targets (taken with lock X of the run, in ascending key),
//! and its answer from the inbox in inbox order, then from its time.
//!
//! The rule of `signals::matching` says whether the members or a signal come
//! first; the sender of that signal was answered by the same rule. The items
//! before the wait's signal are read for the members:
//! - For a wait for first, the first item that ends a work member or carries a
//!   change past an other-run member's token answers.
//! - For a wait for all, each change item answers the other-run members on its
//!   run whose fact is past their token, and each such answer is stored when it
//!   arrives (a member with a stored answer is never read again, so a change
//!   that a later change undoes is not lost). The wait answers when every work
//!   member ended and every other-run member has its answer. Otherwise its
//!   remaining count is written.
//!
//! When the members give no answer, the wait takes the oldest unconsumed signal
//! that it accepts, with or without an item in this inbox. Its time answers
//! only when no such signal is left.
//!
//! The lock order: the open wait is read with no lock (only the wake-up that
//! holds the claim changes it), then lock X of the run and lock S of the wait's
//! workflow run targets are taken in ascending key, then the open wait is read
//! again. A difference is a defect: it fails loud.
//!
//! A wait on more other runs than one transaction locks ([`OtherRunReads`]) is
//! settled in groups. Phase 1 locks the targets of the first change items
//! ([`LockedTargets`]) and settles the inbox up to the first item of another
//! target. The items after it stay, so the run is due again at once. While an
//! item of a member is left, neither a signal that came after it nor the time
//! of the wait answers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::durable::frontier::LeafNames;
use crate::durable::journal_state::StoredRecordedWaitAnswer as RecordedWaitAnswer;
use crate::durable::replay::RecordedStepRow;
use crate::durable::waits::answers::{
    load_answer_sizes_in_tx, load_member_answers_in_tx, AnswerInserts, AnswerSizes, AnsweredWait,
    MemberPosition, RecordRoom,
};
use crate::durable::waits::confirmed::{read_change_items_in, EarlyLook};
use crate::durable::waits::frontier_record::registration_of;
use crate::durable::waits::reply_members::ReplyMembers;
use crate::durable::waits::store::{
    answer_not_storable, hold_task_runs_of_members_in, open_signal_wait, read_change_member_in_tx,
    write_wait_answer_in_tx, ChangeMemberRead, ReplyMemberRead, WaitAnswerWrite, WaitOutcomeValue,
};
use crate::durable::waits::{
    OtherRunReads, StoredMember, StoredMembers, StoredWaitKind, WaitAnswerDraft,
};
use perennial_core_db::db::read_ahead::AheadRead;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, PooledConnection, Row, Transaction, WorkDeadline};
use perennial_core_model::core::defaults::FRONTIER_TARGETS_MAXIMUM;
use perennial_core_model::core::value_codec::STORED_WRAPPER_MAXIMUM;
use perennial_core_store::broker::claims::is_undefined_table;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    first_row, query_leaf_in, query_unnamed_in, read_leaf_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::change_waiters::{
    register_change_waiters_in_tx, ChangeWaiterRegistration,
};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::quarantine::QuarantineDetail;
use perennial_core_store::workflow_engine::signals::matching::{
    read_oldest_signals_in_tx, FirstAnswer, OpenSignalWait, UnconsumedSignal, WaitInboxItem,
};
use perennial_core_store::workflow_engine::signals::{
    lock_runs_and_read_on_in, LeftInDatabase, RunLockMode,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepState;

const LOAD_OPEN_WAIT: &str = "durable_waits_load_open_wait";

/// The inputs of phase 1 for the open wait.
pub(in crate::durable) struct Phase1Wait<'a> {
    pub run: WorkflowRunLocation,
    pub leaves: &'a LeafNames,
    /// The claim generation of the wake-up that settles the wait.
    pub wake_up_generation: i64,
    pub db_now: DateTime<Utc>,
    /// The inbox items of the run in inbox order, but those of confirmed
    /// members. At the end one change item of each run that the look at the
    /// time of the wait left to this read ([`EarlyLook::unsettled_runs`]).
    pub items: &'a [WaitInboxItem],
    /// How many of `items`, from the first one, this phase 1 settles. The next
    /// one, if there is one, is about a target that is not locked: it stays in
    /// the inbox for the next wake-up.
    pub settled_items: usize,
    /// What the wake-up read for the wait before phase 1.
    pub look: &'a EarlyLook,
}

/// The run counters that phase 1 keeps and writes once.
pub(in crate::durable) struct Phase1Counters {
    pub open_steps: i32,
    pub next_ended_rank: i32,
}

/// What phase 1 made of the run's open wait.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::durable) enum OpenWaitSettled {
    /// The run has no open wait, or nothing answers it yet.
    NoAnswerYet,
    /// The answer is recorded: the wait step ended.
    Answered,
    /// The answer does not fit its record: nothing of it is written, and the
    /// wait stays open. The detail names the step and the bound.
    AnswerNotStorable(QuarantineDetail),
    /// The leaf of the signals or of the outcomes is gone, and the transaction is
    /// aborted: phase 1 ends, and nothing of it is written.
    LeafGone,
}

/// The open wait of the run with its stored members.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::durable) struct OpenWait {
    pub(super) step_seq: i32,
    pub(super) stored: StoredMembers,
    due_at: Option<DateTime<Utc>>,
    remaining_members: Option<i32>,
}

/// The targets locked by phase 1 together with the open wait already verified
/// under lock X of the run, so settlement does not query the open wait again.
pub(in crate::durable) struct Phase1Locked {
    pub(in crate::durable) targets: LockedTargets,
    pub(in crate::durable) open_wait: Option<OpenWait>,
}

/// The open wait for first or for all of the run `$1` of the class `$2`.
fn open_wait_sql(leaves: &LeafNames) -> String {
    format!(
        "SELECT s.step_seq, s.static_input, s.due_at, s.remaining_members \
         FROM perennial.perennial_workflow_run_open_waits ow \
         JOIN perennial.{} s ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
          AND s.retention_class_id = $2 \
         WHERE ow.workflow_run_id = $1 AND ow.kind IN (13, 14)",
        leaves.steps_leaf
    )
}

/// The parameters of [`open_wait_sql`].
const OPEN_WAIT_PARAMETERS: [ParameterType; 2] = [ParameterType::Uuid, ParameterType::Int2];

/// The read of the open wait of `run`, for a transaction that reads it ahead.
pub(in crate::durable) fn open_wait_read<'v>(
    leaves: &LeafNames,
    run: &'v WorkflowRunLocation,
) -> AheadRead<'v> {
    AheadRead::of_leaf(
        LOAD_OPEN_WAIT,
        open_wait_sql(leaves),
        &OPEN_WAIT_PARAMETERS,
        vec![&run.workflow_run_id, &run.retention_class_id],
    )
}

async fn load_open_wait(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<OpenWait>, BrokerError> {
    let sql = open_wait_sql(leaves);
    let rows = query_leaf_in(
        tx,
        log,
        LOAD_OPEN_WAIT,
        &sql,
        &OPEN_WAIT_PARAMETERS,
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    open_wait_of(rows)
}

/// As [`load_open_wait`], in autocommit on `conn`. [`LeafAnswer::LeafGone`]: the
/// leaf of the steps is gone.
///
/// Errors: the statement failed, or the open wait does not decode.
pub(super) async fn load_open_wait_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaves: &LeafNames,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<OpenWait>>, BrokerError> {
    let sql = open_wait_sql(leaves);
    let rows = match read_leaf_on(
        conn,
        log,
        LOAD_OPEN_WAIT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => return Ok(LeafAnswer::LeafGone),
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    open_wait_of(rows).map(LeafAnswer::Answered)
}

/// The open wait of the rows of [`open_wait_sql`]. Pure.
///
/// Errors: a column that does not decode, or a step with no readable members.
fn open_wait_of(rows: Vec<Row>) -> Result<Option<OpenWait>, BrokerError> {
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let step_seq: i32 = value(&row, "step_seq")?;
    let raw: Option<Vec<u8>> = value(&row, "static_input")?;
    let members = format!("the member list of the open wait step {step_seq}");
    let raw = raw.ok_or_else(|| ContractBreach::fact_missing(&members, "stored bytes"))?;
    let stored = StoredMembers::decode(&raw)
        .map_err(|cause| ContractBreach::does_not_decode(&members, cause))?;
    Ok(Some(OpenWait {
        step_seq,
        stored,
        due_at: value(&row, "due_at")?,
        remaining_members: value(&row, "remaining_members")?,
    }))
}

/// The targets of the open wait that phase 1 holds locked.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::durable) enum LockedTargets {
    /// Every target, in `read`; none for a run with no open wait for first or for
    /// all.
    Every { read: BTreeSet<Uuid> },
    /// The targets of the first change items of a wait on more other runs than
    /// one transaction locks, in `read`. `left` holds its other targets.
    First {
        read: BTreeSet<Uuid>,
        left: BTreeSet<Uuid>,
    },
    /// None: the members of the wait cannot answer it
    /// ([`EarlyLook::one_run_is_open`]), so no fact is read and no item stays.
    NoneToRead,
}

impl LockedTargets {
    /// Whether a change item of the run `other_run_id` stays in the inbox: the
    /// run is a target that is not locked. Pure.
    pub(in crate::durable) fn leaves_item_of(&self, other_run_id: Uuid) -> bool {
        match self {
            Self::Every { .. } | Self::NoneToRead => false,
            Self::First { left, .. } => left.contains(&other_run_id),
        }
    }

    /// Whether phase 1 reads the facts of the run `other_run_id` for the open wait
    /// when the run changed. Pure.
    pub(in crate::durable) fn reads(&self, other_run_id: Uuid) -> bool {
        match self {
            Self::Every { read } | Self::First { read, .. } => read.contains(&other_run_id),
            Self::NoneToRead => false,
        }
    }
}

/// Takes lock X of the run and lock S of the open wait's workflow run targets,
/// in ascending key, before phase 1 writes any in-flight row. A wait on more
/// other runs than one transaction locks gets the locks of the targets of its
/// first change items that `look` does not confirm, and then of the runs that
/// `look` leaves to this read.
///
/// Its first statement is the first one of phase 1 that names the leaf of the
/// steps. [`LeafAnswer::LeafGone`]: that leaf is gone. A statement that ran on
/// the leaf holds it until the transaction ends, so no later statement of
/// phase 1 finds it gone.
///
/// The reads `then` of phase 1 go to the server right behind the locks, and their calls take
/// the answers ([`lock_runs_and_read_on_in`]).
///
/// Errors: a statement failed, or the open wait does not decode.
pub(in crate::durable) async fn lock_open_wait_targets_in_phase1(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    run: WorkflowRunLocation,
    look: &EarlyLook,
    then: Vec<AheadRead<'_>>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Phase1Locked>, BrokerError> {
    let unlocked = match load_open_wait(tx, log, leaves, run, deadline).await {
        Ok(open) => open,
        Err(BrokerError::Statement(failure)) if is_undefined_table(&failure) => {
            return Ok(LeafAnswer::LeafGone)
        }
        Err(error) => return Err(error),
    };
    let targets = match &unlocked {
        Some(open) => targets_to_lock(tx, log, run, &open.stored, look, deadline).await?,
        None => TargetsToLock {
            workflow_runs: BTreeSet::new(),
            locked: LockedTargets::Every {
                read: BTreeSet::new(),
            },
        },
    };
    let mut locks = vec![(run.workflow_run_id, RunLockMode::Exclusive)];
    locks.extend(
        targets
            .workflow_runs
            .iter()
            .map(|target| (*target, RunLockMode::Shared)),
    );
    lock_runs_and_read_on_in(tx, log, &locks, then, deadline).await?;
    let locked = load_open_wait(tx, log, leaves, run, deadline).await?;
    assert_open_wait_unchanged(run, unlocked.as_ref(), locked.as_ref());
    Ok(LeafAnswer::Answered(Phase1Locked {
        targets: targets.locked,
        open_wait: locked,
    }))
}

/// The workflow runs that phase 1 locks for its open wait, and what that says
/// about all targets of the wait.
struct TargetsToLock {
    workflow_runs: BTreeSet<Uuid>,
    locked: LockedTargets,
}

async fn targets_to_lock(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    stored: &StoredMembers,
    look: &EarlyLook,
    deadline: WorkDeadline,
) -> Result<TargetsToLock, BrokerError> {
    if look.one_run_is_open() {
        return Ok(TargetsToLock {
            workflow_runs: BTreeSet::new(),
            locked: LockedTargets::NoneToRead,
        });
    }
    let mut workflow_runs = stored.workflow_targets();
    let other_runs = stored.members.iter().filter_map(StoredMember::other_run_id);
    match stored.other_run_reads() {
        OtherRunReads::ByTheCall => Ok(TargetsToLock {
            workflow_runs,
            locked: LockedTargets::Every {
                read: other_runs.collect(),
            },
        }),
        OtherRunReads::ByTheWakeUps => {
            let items = read_change_items_in(tx, log, run.workflow_run_id, deadline).await?;
            let changed_runs = items
                .iter()
                .filter(|item| !look.confirms(item.seq))
                .map(|item| item.other_run_id)
                .chain(look.unsettled_runs().iter().copied());
            let first = first_targets(stored, changed_runs);
            workflow_runs.retain(|target| first.contains(target));
            let left = other_runs
                .filter(|target| !first.contains(target))
                .collect();
            Ok(TargetsToLock {
                workflow_runs,
                locked: LockedTargets::First { read: first, left },
            })
        }
    }
}

/// The targets of the first change items that together have at most
/// `FRONTIER_TARGETS_MAXIMUM` members: one read for each member bounds the time
/// of the transaction, and one lock for each target its locks. A first target
/// with more members than that is alone. `changed_runs` are the runs of the
/// items in inbox order. Pure.
pub(super) fn first_targets(
    stored: &StoredMembers,
    changed_runs: impl Iterator<Item = Uuid>,
) -> BTreeSet<Uuid> {
    let mut members_of_run: BTreeMap<Uuid, usize> = BTreeMap::new();
    for run in stored.members.iter().filter_map(StoredMember::other_run_id) {
        *members_of_run.entry(run).or_default() += 1;
    }
    let mut first: BTreeSet<Uuid> = BTreeSet::new();
    let mut members = 0_usize;
    for run in changed_runs {
        let Some(members_of_this) = members_of_run.get(&run) else {
            continue;
        };
        if first.contains(&run) {
            continue;
        }
        if !first.is_empty() && members + members_of_this > FRONTIER_TARGETS_MAXIMUM {
            break;
        }
        members += members_of_this;
        first.insert(run);
    }
    first
}

/// The open wait read before the locks and the one read under them are the
/// same: only the wake-up that holds the claim changes the open wait, and this
/// wake-up holds it. A difference is a defect, not a catalog outcome: it fails
/// loud with the run and both reads.
fn assert_open_wait_unchanged(
    run: WorkflowRunLocation,
    unlocked: Option<&OpenWait>,
    locked: Option<&OpenWait>,
) {
    assert!(
        unlocked == locked,
        "defect: the open wait of workflow run {} changed while phase 1 took its locks; \
         read with no lock: {unlocked:?}; read under lock X of the run and lock S of its \
         targets: {locked:?}",
        run.workflow_run_id
    );
}

/// Answers the run's open wait from the inbox items and its time, and writes
/// the answer.
pub(in crate::durable) async fn settle_open_wait_in_phase1(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open_wait: Option<&OpenWait>,
    steps: &mut [RecordedStepRow],
    counters: &mut Phase1Counters,
    deadline: WorkDeadline,
) -> Result<OpenWaitSettled, BrokerError> {
    let Some(open) = open_wait else {
        return Ok(OpenWaitSettled::NoAnswerYet);
    };
    // The time of a wait on other runs answers only after a last look at them,
    // which the wake-up takes when that time had passed at its start. Else the
    // timer of the wait makes the run due again at once.
    let time_answers = match open.stored.waits_on_other_runs() {
        true => wait.look.is_taken_at_its_time(),
        false => open.due_at.is_some_and(|due| due <= wait.db_now),
    };
    let draft = match answer_in_inbox_order(tx, log, wait, open, steps, deadline).await? {
        InboxAnswer::Answered(draft) => draft,
        InboxAnswer::NotStorable(detail) => return Ok(OpenWaitSettled::AnswerNotStorable(detail)),
        InboxAnswer::NoAnswer if time_answers => {
            WaitAnswerDraft::Recorded(RecordedWaitAnswer::TimeReached {
                reached_at_micros: wait.db_now.timestamp_micros(),
            })
        }
        InboxAnswer::NoAnswer | InboxAnswer::MembersLeft => {
            return Ok(OpenWaitSettled::NoAnswerYet)
        }
        InboxAnswer::LeafGone => return Ok(OpenWaitSettled::LeafGone),
    };
    let answer = match WaitOutcomeValue::of(&draft, open.step_seq) {
        Ok(answer) => answer,
        Err(detail) => return Ok(OpenWaitSettled::AnswerNotStorable(detail)),
    };
    let all_members_answered = matches!(
        draft,
        WaitAnswerDraft::Recorded(RecordedWaitAnswer::AllEnded { .. })
    );
    let write = WaitAnswerWrite {
        run: wait.run,
        wake_up_generation: wait.wake_up_generation,
        kind: open.stored.kind,
        step_seq: open.step_seq,
        ended_at: wait.db_now,
        ended_rank: counters.next_ended_rank,
        answer: &answer,
        all_members_answered,
    };
    // the load of the record, after this, reads the taken signal with its outcome
    let written = write_wait_answer_in_tx(tx, log, wait.leaves, &write, deadline);
    let LeafAnswer::Answered(_taken) = written.await? else {
        return Ok(OpenWaitSettled::LeafGone);
    };
    if let Some(step) = steps.iter_mut().find(|step| step.step_seq == open.step_seq) {
        step.state = DurableStepState::Succeeded;
        step.ended_at = Some(wait.db_now);
        step.ended_rank = Some(counters.next_ended_rank);
        if all_members_answered {
            step.remaining_members = Some(0);
        }
    }
    counters.next_ended_rank += 1;
    counters.open_steps = (counters.open_steps - 1).max(0);
    Ok(OpenWaitSettled::Answered)
}

/// What the inbox gives the open wait.
enum InboxAnswer {
    /// Its members or its signal answer it.
    Answered(WaitAnswerDraft),
    /// All its members answered, and their answers do not fit in one record.
    NotStorable(QuarantineDetail),
    /// Nothing answers it: its time can.
    NoAnswer,
    /// Nothing answers it yet, and items of its members stay in the inbox. They
    /// come before a signal and before its time.
    MembersLeft,
    /// The leaf of the signals is gone, and the transaction is aborted.
    LeafGone,
}

/// The members or the signal that answer the open wait: whichever comes first
/// in inbox order ([`OpenSignalWait::first_answer`]).
///
/// A signal that comes first answers with no read of the members, so a signal
/// that its sender was told is delivered always reaches the wait. When the
/// members come first, their facts decide: a change that a member's token has
/// seen answers nothing, and the wait then takes its signal.
/// [`InboxAnswer::LeafGone`]: the leaf of the signals is gone.
async fn answer_in_inbox_order(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    steps: &mut [RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<InboxAnswer, BrokerError> {
    let signal_wait = open_signal_wait(
        &open.stored,
        open.step_seq,
        open.due_at,
        open.remaining_members,
    )?;
    let read = signals_of_wait(tx, log, wait, &signal_wait, deadline);
    let LeafAnswer::Answered(signals) = read.await? else {
        return Ok(InboxAnswer::LeafGone);
    };
    match signal_wait.first_answer(&signals, wait.items) {
        FirstAnswer::Signal(signal) => Ok(InboxAnswer::Answered(signal_draft(signal))),
        FirstAnswer::Members | FirstAnswer::NoAnswerYet if wait.look.one_run_is_open() => {
            Ok(signal_or_none(&signal_wait, &signals))
        }
        FirstAnswer::Members | FirstAnswer::NoAnswerYet => {
            let of_members = signal_wait.items_before_its_signal(&signals, wait.items);
            let settled = of_members.len().min(wait.settled_items);
            let members_left = settled < of_members.len();
            let before_its_signal = Phase1Wait {
                items: &of_members[..settled],
                ..*wait
            };
            // Boxed: the members read the facts of other runs, so these futures
            // are large, and a debug build keeps a stack slot for them in the
            // frame of every caller of the wake-up.
            let answer = match open.stored.kind {
                StoredWaitKind::First => {
                    Box::pin(first_from_items(
                        tx,
                        log,
                        &before_its_signal,
                        open,
                        steps,
                        deadline,
                    ))
                    .await?
                }
                StoredWaitKind::All => {
                    Box::pin(all_from_items(
                        tx,
                        log,
                        &before_its_signal,
                        open,
                        steps,
                        deadline,
                    ))
                    .await?
                }
            };
            Ok(match answer {
                InboxAnswer::NoAnswer if members_left => InboxAnswer::MembersLeft,
                InboxAnswer::NoAnswer => signal_or_none(&signal_wait, &signals),
                InboxAnswer::Answered(_)
                | InboxAnswer::NotStorable(_)
                | InboxAnswer::MembersLeft
                | InboxAnswer::LeafGone => answer,
            })
        }
    }
}

/// The oldest unconsumed signal that each signal member of the open wait
/// accepts; none, with no read, for a wait with no signal member.
/// [`LeafAnswer::LeafGone`]: the leaf of the signals is gone.
async fn signals_of_wait(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    signal_wait: &OpenSignalWait,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Vec<UnconsumedSignal>>, BrokerError> {
    if signal_wait.signal_members.is_empty() {
        return Ok(LeafAnswer::Answered(Vec::new()));
    }
    read_oldest_signals_in_tx(
        tx,
        log,
        &wait.leaves.signals_leaf,
        wait.run,
        signal_wait,
        deadline,
    )
    .await
}

/// The answer of a wait whose members do not answer it: the oldest signal that
/// it accepts, or none. Pure.
fn signal_or_none(signal_wait: &OpenSignalWait, signals: &[UnconsumedSignal]) -> InboxAnswer {
    match signal_wait.oldest_accepted(signals) {
        Some(signal) => InboxAnswer::Answered(signal_draft(signal)),
        None => InboxAnswer::NoAnswer,
    }
}

fn signal_draft(signal: UnconsumedSignal) -> WaitAnswerDraft {
    WaitAnswerDraft::Signal {
        signal_seq: signal.signal_seq,
        signal_name_id: signal.name_id,
    }
}

/// Whether step `step_seq` in `steps` (sorted ascending by `step_seq`) is ended.
fn step_ended(steps: &[RecordedStepRow], step_seq: i32) -> bool {
    steps
        .binary_search_by_key(&step_seq, |step| {
            #[cfg(any(test, feature = "test-support"))]
            STEP_ENDED_COMPARISONS.with(|count| count.set(count.get() + 1));
            step.step_seq
        })
        .ok()
        .is_some_and(|index| steps[index].state.is_ended())
}

/// The first inbox item that ends or answers a member of a wait for first. Its
/// targets are locked, so one read of each run is enough for all its items.
async fn first_from_items(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    steps: &[RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<InboxAnswer, BrokerError> {
    let changed = changed_runs_of(wait);
    let members = open.stored.members.iter();
    let read = members.filter(|member| is_on_one_of(member, &changed));
    hold_task_runs_of_members_in(tx, log, read, deadline).await?;
    let mut read_runs: BTreeSet<Uuid> = BTreeSet::new();
    for item in wait.items {
        let answer = match *item {
            WaitInboxItem::StepEnded { step_seq } => work_member_index(open, step_seq)
                .filter(|_| step_ended(steps, step_seq))
                .map(|member| WaitAnswerDraft::Recorded(RecordedWaitAnswer::StepEnded { member })),
            WaitInboxItem::RunChanged { other_run_id } => match read_runs.insert(other_run_id) {
                true => changed_member(tx, log, wait, open, other_run_id, deadline).await?,
                false => None,
            },
            WaitInboxItem::SignalArrived { .. } | WaitInboxItem::Command => None,
        };
        if let Some(draft) = answer {
            return Ok(InboxAnswer::Answered(draft));
        }
    }
    Ok(InboxAnswer::NoAnswer)
}

/// The change items answer the other-run members of a wait for all on their
/// runs (each answer stored when it arrives), and the wait answers when every
/// member answered; otherwise its remaining count is written.
async fn all_from_items(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    steps: &mut [RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<InboxAnswer, BrokerError> {
    let mut answered =
        load_answer_sizes_in_tx(tx, log, wait.run.workflow_run_id, open.step_seq, deadline).await?;
    store_arrived_answers(tx, log, wait, open, &mut answered, deadline).await?;
    let unended_work = open
        .stored
        .work_members()
        .into_iter()
        .filter(|step_seq| !step_ended(steps, *step_seq))
        .count();
    let waiting = change_members(open)
        .filter(|index| !answered.contains(*index))
        .count();
    let remaining = i32::try_from(unended_work + waiting).unwrap_or(i32::MAX);
    if remaining == 0 {
        return all_answered(tx, log, wait, open, &answered, deadline).await;
    }
    if open.remaining_members != Some(remaining) {
        write_remaining(tx, log, wait, open.step_seq, remaining, deadline).await?;
        if let Ok(index) = steps.binary_search_by_key(&open.step_seq, |step| step.step_seq) {
            steps[index].remaining_members = Some(remaining);
        }
    }
    Ok(InboxAnswer::NoAnswer)
}

/// The answer of a wait for all whose every member answered. The values of the
/// stored answers are read here only: a wake-up that does not complete the wait
/// reads their sizes.
async fn all_answered(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    answered: &AnswerSizes,
    deadline: WorkDeadline,
) -> Result<InboxAnswer, BrokerError> {
    if let Err(cause) = answered.fit_in_one_record() {
        return Ok(InboxAnswer::NotStorable(answer_not_storable(
            open.step_seq,
            &cause,
        )));
    }
    let changes = match answered.is_empty() {
        true => Vec::new(),
        false => {
            load_member_answers_in_tx(tx, log, wait.run.workflow_run_id, open.step_seq, deadline)
                .await?
                .into_iter()
                .collect()
        }
    };
    Ok(InboxAnswer::Answered(WaitAnswerDraft::Recorded(
        RecordedWaitAnswer::AllEnded { changes },
    )))
}

/// The positions of the other-run members among the members of a wait for all
/// (the early signal members come after them).
fn change_members(open: &OpenWait) -> impl Iterator<Item = usize> + '_ {
    open.stored
        .members
        .iter()
        .enumerate()
        .take(open.stored.main_members)
        .filter(|(_, member)| member.other_run_id().is_some())
        .map(|(index, _)| index)
}

/// For each change or reply item, the members on its run with no stored answer
/// read their fact once: an answer is stored now; no change past the token (a
/// change and a change back) registers the member again.
async fn store_arrived_answers(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    answered: &mut AnswerSizes,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let arrived = arrived_members(wait, open, answered);
    let members = arrived.iter().map(|(_, member)| *member);
    hold_task_runs_of_members_in(tx, log, members, deadline).await?;
    let step = AnsweredWait {
        workflow_run_id: wait.run.workflow_run_id,
        step_seq: open.step_seq,
        answered_at: wait.db_now,
    };
    let mut reads = ArrivedReads {
        waiter: wait.run,
        open,
        answered,
        room: RecordRoom::of(change_members(open).count(), STORED_WRAPPER_MAXIMUM),
        inserts: AnswerInserts::of(step),
        waiting: Vec::new(),
    };
    for members in ReplyMembers::by_receiver(arrived.iter().copied()) {
        let stored = members.store_in(tx, log, step, deadline).await?;
        for (index, stored_bytes) in stored.replied {
            reads.answered.insert(index, stored_bytes);
        }
        for (index, read) in stored.no_reply {
            reads.take_in(tx, log, index, read, deadline).await?;
        }
    }
    for (index, member) in arrived {
        // The replies were read together.
        if matches!(member, StoredMember::Reply(_)) {
            continue;
        }
        if let Some(read) = read_change_member_in_tx(tx, log, member, deadline).await? {
            reads.take_in(tx, log, index, read, deadline).await?;
        }
    }
    let ArrivedReads {
        inserts, waiting, ..
    } = reads;
    inserts.finish_in(tx, log, deadline).await?;
    register_change_waiters_in_tx(tx, log, &waiting, deadline).await
}

/// The other-run members of a wait for all with no stored answer whose run has an
/// item in `wait`, each with its position. Pure.
fn arrived_members<'open>(
    wait: &Phase1Wait<'_>,
    open: &'open OpenWait,
    answered: &AnswerSizes,
) -> Vec<(usize, &'open StoredMember)> {
    let changed_runs = changed_runs_of(wait);
    change_members(open)
        .filter(|index| !answered.contains(*index))
        .map(|index| (index, &open.stored.members[index]))
        .filter(|(_, member)| is_on_one_of(member, &changed_runs))
        .collect()
}

/// The other runs that have a change item in `wait`. Pure.
fn changed_runs_of(wait: &Phase1Wait<'_>) -> BTreeSet<Uuid> {
    wait.items
        .iter()
        .filter_map(|item| match *item {
            WaitInboxItem::RunChanged { other_run_id } => Some(other_run_id),
            WaitInboxItem::StepEnded { .. }
            | WaitInboxItem::SignalArrived { .. }
            | WaitInboxItem::Command => None,
        })
        .collect()
}

/// Whether `member` waits for one of the other runs `runs`. Pure.
fn is_on_one_of(member: &StoredMember, runs: &BTreeSet<Uuid>) -> bool {
    member.other_run_id().is_some_and(|run| runs.contains(&run))
}

/// What the reads of the arrived members of one wait for all gave.
struct ArrivedReads<'a> {
    waiter: WorkflowRunLocation,
    open: &'a OpenWait,
    /// The members with a stored answer, and those with an answer in `inserts`.
    answered: &'a mut AnswerSizes,
    /// The room of the record of the wait for answers with their values.
    room: RecordRoom,
    inserts: AnswerInserts,
    /// The members that wait again.
    waiting: Vec<ChangeWaiterRegistration>,
}

impl ArrivedReads<'_> {
    /// Takes `read`, the read of the member at `index`: an answer goes to the inserts,
    /// and a member that waits to the registrations.
    ///
    /// Errors: as [`AnswerInserts::add_in`].
    async fn take_in(
        &mut self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        index: usize,
        read: ChangeMemberRead,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        match read {
            ChangeMemberRead::Answered(answer) => {
                let (_answer, encoded) = self.answered.take_encoded(index, answer, self.room)?;
                let member = MemberPosition::of_index(index)?;
                let _stored_bytes = self
                    .inserts
                    .add_encoded_in(tx, log, member, encoded, deadline)
                    .await?;
            }
            ChangeMemberRead::Waiting(token) => {
                let member = &self.open.stored.members[index];
                let step_seq = self.open.step_seq;
                self.waiting
                    .extend(registration_of(member, token, self.waiter, step_seq));
            }
        }
        Ok(())
    }
}

async fn write_remaining(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    step_seq: i32,
    remaining: i32,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE perennial.{} SET remaining_members = $4 \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 AND state = 3",
        wait.leaves.steps_leaf
    );
    query_unnamed_in(
        tx,
        log,
        "durable_waits_write_remaining",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &wait.run.workflow_run_id,
            &step_seq,
            &wait.run.retention_class_id,
            &remaining,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

fn work_member_index(open: &OpenWait, step_seq: i32) -> Option<usize> {
    open.stored.members.iter().position(
        |member| matches!(member, StoredMember::Step { step_seq: seq } if *seq == step_seq),
    )
}

/// A change or reply item: the members on that run read their facts again, in
/// member order; the first that answered wins, and the others wait again.
async fn changed_member(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    other_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<WaitAnswerDraft>, BrokerError> {
    let on_the_run: Vec<(usize, &StoredMember)> = open
        .stored
        .members
        .iter()
        .enumerate()
        .filter(|(_, member)| member.other_run_id() == Some(other_run_id))
        .collect();
    let mut replies: BTreeMap<usize, ReplyMemberRead<LeftInDatabase>> = BTreeMap::new();
    for members in ReplyMembers::by_receiver(on_the_run.iter().copied()) {
        replies.extend(members.read_in(tx, log, deadline).await?);
    }
    let mut waiting: Vec<ChangeWaiterRegistration> = Vec::new();
    for (member, stored) in on_the_run {
        let read = match replies.remove(&member) {
            Some(ReplyMemberRead::NoReply(read)) => Some(read),
            // A member with a reply answers the wait: its own read takes the value.
            Some(ReplyMemberRead::Replied { .. }) | None => {
                read_change_member_in_tx(tx, log, stored, deadline).await?
            }
        };
        match read {
            Some(ChangeMemberRead::Answered(answer)) => {
                return Ok(Some(WaitAnswerDraft::Recorded(
                    RecordedWaitAnswer::Changed { member, answer },
                )));
            }
            Some(ChangeMemberRead::Waiting(token)) => {
                waiting.extend(registration_of(stored, token, wait.run, open.step_seq));
            }
            None => {}
        }
    }
    register_change_waiters_in_tx(tx, log, &waiting, deadline).await?;
    Ok(None)
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: LOAD_OPEN_WAIT,
        column: name,
        cause,
    })
}

#[cfg(test)]
mod signal_read_tests;

#[cfg(test)]
mod pure_tests {
    use super::*;
    use perennial_core_store::workflow_engine::change_waiters::{
        SeenToken, WatchedFact, WorkflowRunFact,
    };

    fn open_wait(step_seq: i32) -> OpenWait {
        OpenWait {
            step_seq,
            stored: StoredMembers {
                kind: StoredWaitKind::All,
                members: vec![StoredMember::Step { step_seq: 1 }],
                main_members: 1,
            },
            due_at: None,
            remaining_members: Some(1),
        }
    }

    fn run() -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: Uuid::from_u128(77),
            retention_class_id: 2,
        }
    }

    fn end_of(run: u128) -> StoredMember {
        StoredMember::Observe {
            watched: WatchedFact::WorkflowRun {
                run: WorkflowRunLocation {
                    workflow_run_id: Uuid::from_u128(run),
                    retention_class_id: 2,
                },
                fact: WorkflowRunFact::End,
            },
            after: SeenToken::NotSeenYet,
        }
    }

    fn members_on(runs: impl Iterator<Item = u128>) -> StoredMembers {
        let members: Vec<StoredMember> = runs.map(end_of).collect();
        StoredMembers {
            kind: StoredWaitKind::All,
            main_members: members.len(),
            members,
        }
    }

    #[test]
    fn the_first_targets_are_those_of_the_first_items_with_at_most_64_members() {
        let stored = members_on((1..=100).chain([2, 2]));
        // The items of run 500, which is no target, and of run 3 a second time.
        let items = [500, 3, 2, 3].into_iter().chain(4..=100);
        let first = first_targets(&stored, items.map(Uuid::from_u128));
        let expected: BTreeSet<Uuid> = (2..=63).map(Uuid::from_u128).collect();
        assert_eq!(
            first, expected,
            "61 runs with one member and run 2 with three"
        );
    }

    #[test]
    fn a_first_target_with_more_members_than_one_transaction_reads_is_alone() {
        let stored = members_on(std::iter::repeat_n(1, 65).chain([2]));
        let first = first_targets(&stored, [1, 2].into_iter().map(Uuid::from_u128));
        assert_eq!(first, BTreeSet::from([Uuid::from_u128(1)]));
    }

    #[test]
    fn phase_one_goes_on_when_the_open_wait_read_under_its_locks_is_the_same() {
        assert_open_wait_unchanged(run(), Some(&open_wait(3)), Some(&open_wait(3)));
        assert_open_wait_unchanged(run(), None, None);
    }

    #[test]
    #[should_panic(expected = "changed while phase 1 took its locks")]
    fn phase_one_fails_loud_when_the_open_wait_changed_while_it_took_its_locks() {
        assert_open_wait_unchanged(run(), Some(&open_wait(3)), Some(&open_wait(4)));
    }

    /// Checking whether a step is ended across 1,000 sorted active-segment steps
    /// uses binary search (at most 10 comparisons per lookup, not a 1,000-step
    /// linear scan).
    #[test]
    fn step_ended_uses_binary_search_over_1000_sorted_steps() {
        use perennial_core_store::workflow_engine::stored_run::{
            DurableStepKind, DurableStepState,
        };

        let steps: Vec<RecordedStepRow> = (1..=1_000_i32)
            .map(|step_seq| RecordedStepRow {
                step_seq,
                kind: DurableStepKind::QueuedTask,
                state: if step_seq % 2 == 0 {
                    DurableStepState::Succeeded
                } else {
                    DurableStepState::Started
                },
                segment: 1,
                task_run_id: None,
                child_workflow_run_id: None,
                input_digest: None,
                due_at: None,
                started_at: None,
                ended_at: None,
                ended_rank: None,
                wait_member_step_seqs: None,
                remaining_members: None,
                inline_attempt_claimed_at: None,
                inline_attempt_began_at: None,
                inline_attempt_claim_generation: None,
                metadata: None,
            })
            .collect();

        STEP_ENDED_COMPARISONS.with(|c| c.set(0));
        let mut ended_count = 0_usize;
        for seq in 1..=1_000_i32 {
            if step_ended(&steps, seq) {
                ended_count += 1;
            }
        }
        let comparisons = STEP_ENDED_COMPARISONS.with(std::cell::Cell::get);

        assert_eq!(ended_count, 500);
        // Rust's branchless binary search over 1,000 items takes ceil(log2(1000)) + 1 = 11
        // comparisons per lookup (11,000 total) vs 500,500 for linear scan.
        assert!(
            comparisons <= 12_000,
            "1,000 lookups took {comparisons} comparisons; expected <= 12,000"
        );
    }
}

#[cfg(any(test, feature = "test-support"))]
std::thread_local! {
    static STEP_ENDED_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
