//! Phase 1 of a durable wake-up for the run's one open wait: its lock S on the
//! wait's workflow run targets (taken with lock X of the run, in ascending key),
//! and its answer from the inbox in inbox order, then from its time.
//!
//! For a wait for first, the first item that ends a work member, delivers a
//! matched signal, or carries a change past an other-run member's token answers.
//! For a wait for all, a signal that came before the last member item answers;
//! else each change item answers the other-run members on its run whose fact is
//! past their token, and each such answer is stored when it arrives (a member
//! with a stored answer is never read again, so a change that a later change
//! undoes is not lost); the wait answers when every work member ended and every
//! other-run member has its answer. A signal that came after the last member
//! item stays in the buffer, as its sender read. When a change item was no
//! answer, the wait is still open and takes that signal; with no signal its
//! remaining count is written.
//!
//! The lock order: the open wait is read with no lock (only the wake-up that
//! holds the claim changes it), then lock X of the run and lock S of the wait's
//! workflow run targets are taken in ascending key, then the open wait is read
//! again. A difference is a defect: it fails loud.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{first_row, query_unnamed_in, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::db::{ParameterType, Row, Transaction, WorkDeadline};
use crate::workflow_engine::change_waiters::register_change_waiter_in_tx;
use crate::workflow_engine::durable::frontier::LeafNames;
use crate::workflow_engine::durable::replay::RecordedStepRow;
use crate::workflow_engine::durable::waits::answers::{
    insert_member_answer_in_tx, load_member_answers_in_tx, AnsweredMembers, MemberAnswerRow,
    MemberPosition,
};
use crate::workflow_engine::durable::waits::frontier_record::registration_of;
use crate::workflow_engine::durable::waits::store::{
    open_signal_wait, read_change_member_in_tx, read_signal_facts_in_tx, write_wait_answer_in_tx,
    ChangeMemberRead, WaitAnswerWrite,
};
use crate::workflow_engine::durable::waits::{
    RecordedWaitAnswer, StoredMember, StoredMembers, StoredWaitKind, WaitAnswerDraft,
};
use crate::workflow_engine::durable::DurableStepState;
use crate::workflow_engine::signals::matching::{UnconsumedInboxItem, UnconsumedSignal};
use crate::workflow_engine::signals::{lock_runs_in_key_order_in, RunLockMode};

const LOAD_OPEN_WAIT: &str = "durable_waits_load_open_wait";

/// One inbox item, as the open wait of phase 1 sees it. Made from the row by
/// [`WaitInboxItem::from_row`]; the inbox CHECK fixes the columns of each kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) enum WaitInboxItem {
    /// Kind 1 (a step ended) or 3 (a child ended).
    StepEnded { step_seq: i32 },
    /// Kind 2: a signal arrived.
    SignalArrived { signal_seq: i64 },
    /// Kind 5 (another run changed) or 6 (a reply arrived).
    RunChanged { other_run_id: Uuid },
    /// Kind 4: a command; it answers no wait.
    Command,
}

impl WaitInboxItem {
    /// Parses one inbox row. A kind outside 1 to 6, or a kind without its
    /// columns, is a defect of the row (the inbox CHECK refuses both).
    pub(in crate::workflow_engine::durable) fn from_row(
        kind: i16,
        step_seq: Option<i32>,
        signal_seq: Option<i64>,
        other_run_id: Option<Uuid>,
    ) -> Result<Self, BrokerError> {
        match (kind, step_seq, signal_seq, other_run_id) {
            (1 | 3, Some(step_seq), _, _) => Ok(Self::StepEnded { step_seq }),
            (2, _, Some(signal_seq), _) => Ok(Self::SignalArrived { signal_seq }),
            (5 | 6, _, _, Some(other_run_id)) => Ok(Self::RunChanged { other_run_id }),
            (4, _, _, _) => Ok(Self::Command),
            (other, _, _, _) => Err(BrokerError::HistoryReadContract(format!(
                "inbox item kind {other} has no wait form (or lacks the columns of its kind)"
            ))),
        }
    }
}

/// The inputs of phase 1 for the open wait.
pub(in crate::workflow_engine::durable) struct Phase1Wait<'a> {
    pub run: WorkflowRunLocation,
    pub leaves: &'a LeafNames,
    /// The claim generation of the wake-up that settles the wait.
    pub wake_up_generation: i64,
    pub db_now: DateTime<Utc>,
    pub items: &'a [WaitInboxItem],
}

/// The run counters that phase 1 keeps and writes once.
pub(in crate::workflow_engine::durable) struct Phase1Counters {
    pub open_steps: i32,
    pub next_ended_rank: i32,
}

/// The open wait of the run with its stored members.
#[derive(Debug, Clone, PartialEq, Eq)]
struct OpenWait {
    step_seq: i32,
    stored: StoredMembers,
    due_at: Option<DateTime<Utc>>,
    remaining_members: Option<i32>,
}

async fn load_open_wait(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<OpenWait>, BrokerError> {
    let sql = format!(
        "SELECT s.step_seq, s.static_input, s.due_at, s.remaining_members \
         FROM horsies.horsies_workflow_run_open_waits ow \
         JOIN horsies.{} s ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
          AND s.retention_class_id = $2 \
         WHERE ow.workflow_run_id = $1 AND ow.kind IN (13, 14)",
        leaves.steps_leaf
    );
    let rows = query_unnamed_in(
        tx,
        log,
        LOAD_OPEN_WAIT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let raw: Option<Vec<u8>> = value(&row, "static_input")?;
    let stored = raw
        .as_deref()
        .map(StoredMembers::decode)
        .transpose()
        .map_err(BrokerError::HistoryReadContract)?
        .ok_or_else(|| {
            BrokerError::HistoryReadContract("an open wait step has no members".to_owned())
        })?;
    Ok(Some(OpenWait {
        step_seq: value(&row, "step_seq")?,
        stored,
        due_at: value(&row, "due_at")?,
        remaining_members: value(&row, "remaining_members")?,
    }))
}

/// Takes lock X of the run and lock S of the open wait's workflow run targets,
/// in ascending key, before phase 1 writes any in-flight row.
pub(in crate::workflow_engine::durable) async fn lock_open_wait_targets_in_phase1(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let unlocked = load_open_wait(tx, log, leaves, run, deadline).await?;
    let mut locks = vec![(run.workflow_run_id, RunLockMode::Exclusive)];
    if let Some(open) = &unlocked {
        for member in &open.stored.members {
            let target = match member {
                StoredMember::Observe { watched, .. } => watched.workflow_run(),
                StoredMember::Reply(sent) => Some(sent.receiver),
                StoredMember::Step { .. }
                | StoredMember::Signal { .. }
                | StoredMember::AbsentChange { .. } => None,
            };
            if let Some(location) = target {
                locks.push((location.workflow_run_id, RunLockMode::Shared));
            }
        }
    }
    lock_runs_in_key_order_in(tx, log, &locks, deadline).await?;
    let locked = load_open_wait(tx, log, leaves, run, deadline).await?;
    assert_open_wait_unchanged(run, unlocked.as_ref(), locked.as_ref());
    Ok(())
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
/// the answer. Returns the count of steps that it recorded (0 or 1).
pub(in crate::workflow_engine::durable) async fn settle_open_wait_in_phase1(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    steps: &mut [RecordedStepRow],
    counters: &mut Phase1Counters,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    let Some(open) = load_open_wait(tx, log, wait.leaves, wait.run, deadline).await? else {
        return Ok(0);
    };
    let answered = match open.stored.kind {
        StoredWaitKind::First => first_from_items(tx, log, wait, &open, steps, deadline).await?,
        StoredWaitKind::All => all_from_items(tx, log, wait, &open, steps, deadline).await?,
    };
    let time_passed = open.due_at.is_some_and(|due| due <= wait.db_now);
    let draft = match answered {
        Some(draft) => draft,
        None if time_passed => WaitAnswerDraft::Recorded(RecordedWaitAnswer::TimeReached {
            reached_at_micros: wait.db_now.timestamp_micros(),
        }),
        None => return Ok(0),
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
        answer: &draft,
        all_members_answered,
    };
    write_wait_answer_in_tx(tx, log, wait.leaves, &write, deadline).await?;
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
    Ok(1)
}

fn step_ended(steps: &[RecordedStepRow], step_seq: i32) -> bool {
    steps
        .iter()
        .any(|step| step.step_seq == step_seq && step.state.is_ended())
}

/// The first inbox item that answers a wait for first.
async fn first_from_items(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    steps: &[RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<Option<WaitAnswerDraft>, BrokerError> {
    for item in wait.items {
        let answer = match *item {
            WaitInboxItem::StepEnded { step_seq } => work_member_index(open, step_seq)
                .filter(|_| step_ended(steps, step_seq))
                .map(|member| WaitAnswerDraft::Recorded(RecordedWaitAnswer::StepEnded { member })),
            WaitInboxItem::SignalArrived { signal_seq } => {
                taken_signal(tx, log, wait, open, signal_seq, deadline).await?
            }
            WaitInboxItem::RunChanged { other_run_id } => {
                changed_member(tx, log, wait, open, other_run_id, deadline).await?
            }
            WaitInboxItem::Command => None,
        };
        if answer.is_some() {
            return Ok(answer);
        }
    }
    Ok(None)
}

/// The first signal that an open wait for all accepts, by its place among the
/// member items: the question that its sender asked under the run lock
/// ([`answered_first`](crate::workflow_engine::signals::matching::OpenSignalWait::answered_first)).
enum EarlySignal {
    /// The items before it do not complete the members: it answers the wait.
    BeforeTheLastMember(WaitAnswerDraft),
    /// The items before it are enough for the open members: it stays in the
    /// buffer. It answers only a wait that those items leave open, because one
    /// of them was no answer (a change that is not past the member's token).
    AfterTheLastMember(WaitAnswerDraft),
    NoSignal,
}

/// Finds the [`EarlySignal`] of the open wait among the inbox items. Reads
/// only.
async fn early_signal_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    deadline: WorkDeadline,
) -> Result<EarlySignal, BrokerError> {
    let matcher = open_signal_wait(
        &open.stored,
        open.step_seq,
        open.due_at,
        open.remaining_members,
    )?;
    let mut member_items: Vec<UnconsumedInboxItem> = Vec::with_capacity(wait.items.len());
    for item in wait.items {
        match *item {
            WaitInboxItem::StepEnded { step_seq } => {
                member_items.push(UnconsumedInboxItem::MemberEnded { step_seq });
            }
            WaitInboxItem::RunChanged { other_run_id } => {
                member_items.push(UnconsumedInboxItem::OtherRunChanged { other_run_id });
            }
            WaitInboxItem::Command => {}
            WaitInboxItem::SignalArrived { signal_seq } => {
                let taken = taken_signal(tx, log, wait, open, signal_seq, deadline).await?;
                if let Some(answer) = taken {
                    return Ok(if matcher.answered_first(&member_items) {
                        EarlySignal::AfterTheLastMember(answer)
                    } else {
                        EarlySignal::BeforeTheLastMember(answer)
                    });
                }
            }
        }
    }
    Ok(EarlySignal::NoSignal)
}

/// A signal that came before the last member item answers a wait for all; else
/// the change items answer the other-run members on their runs (each answer
/// stored when it arrives), and the wait answers when every member answered; a
/// wait that stays open takes a later signal, or its remaining count is
/// written.
async fn all_from_items(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    steps: &mut [RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<Option<WaitAnswerDraft>, BrokerError> {
    let later_signal = match early_signal_in(tx, log, wait, open, deadline).await? {
        EarlySignal::BeforeTheLastMember(answer) => return Ok(Some(answer)),
        EarlySignal::AfterTheLastMember(answer) => Some(answer),
        EarlySignal::NoSignal => None,
    };
    let mut answered =
        load_member_answers_in_tx(tx, log, wait.run.workflow_run_id, open.step_seq, deadline)
            .await?;
    store_arrived_answers(tx, log, wait, open, &mut answered, deadline).await?;
    let unended_work = open
        .stored
        .work_members()
        .into_iter()
        .filter(|step_seq| !step_ended(steps, *step_seq))
        .count();
    let waiting = change_members(open)
        .filter(|index| !answered.contains_key(index))
        .count();
    let remaining = i32::try_from(unended_work + waiting).unwrap_or(i32::MAX);
    if remaining == 0 {
        return Ok(Some(WaitAnswerDraft::Recorded(
            RecordedWaitAnswer::AllEnded {
                changes: answered.into_iter().collect(),
            },
        )));
    }
    if later_signal.is_some() {
        return Ok(later_signal);
    }
    if open.remaining_members != Some(remaining) {
        write_remaining(tx, log, wait, open.step_seq, remaining, deadline).await?;
        if let Some(step) = steps.iter_mut().find(|step| step.step_seq == open.step_seq) {
            step.remaining_members = Some(remaining);
        }
    }
    Ok(None)
}

/// The positions of the other-run members among the members of a wait for all
/// (the early signal members come after them).
fn change_members(open: &OpenWait) -> impl Iterator<Item = usize> + '_ {
    open.stored
        .members
        .iter()
        .enumerate()
        .take(open.stored.main_members)
        .filter(|(_, member)| match member {
            StoredMember::Observe { .. } | StoredMember::Reply(_) => true,
            StoredMember::Step { .. }
            | StoredMember::Signal { .. }
            | StoredMember::AbsentChange { .. } => false,
        })
        .map(|(index, _)| index)
}

/// The run that an other-run member waits on.
fn member_run(member: &StoredMember) -> Option<Uuid> {
    match member {
        StoredMember::Observe { watched, .. } => Some(watched.target_id()),
        StoredMember::Reply(sent) => Some(sent.receiver.workflow_run_id),
        StoredMember::Step { .. }
        | StoredMember::Signal { .. }
        | StoredMember::AbsentChange { .. } => None,
    }
}

/// For each change or reply item, the members on its run with no stored answer
/// read their fact once: an answer is stored now; no change past the token (a
/// change and a change back) registers the member again.
async fn store_arrived_answers(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    answered: &mut AnsweredMembers,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let changed_runs: Vec<Uuid> = wait
        .items
        .iter()
        .filter_map(|item| match *item {
            WaitInboxItem::RunChanged { other_run_id } => Some(other_run_id),
            WaitInboxItem::StepEnded { .. }
            | WaitInboxItem::SignalArrived { .. }
            | WaitInboxItem::Command => None,
        })
        .collect();
    let arrived: Vec<usize> = change_members(open)
        .filter(|index| !answered.contains_key(index))
        .filter(|index| {
            member_run(&open.stored.members[*index]).is_some_and(|run| changed_runs.contains(&run))
        })
        .collect();
    for index in arrived {
        let member = &open.stored.members[index];
        match read_change_member_in_tx(tx, log, member, deadline).await? {
            Some(ChangeMemberRead::Answered(answer)) => {
                let row = MemberAnswerRow {
                    workflow_run_id: wait.run.workflow_run_id,
                    step_seq: open.step_seq,
                    member: MemberPosition::of_index(index)?,
                    answered_at: wait.db_now,
                    answer: &answer,
                };
                insert_member_answer_in_tx(tx, log, &row, deadline).await?;
                let _first = answered.insert(index, answer);
            }
            Some(ChangeMemberRead::Waiting(token)) => {
                if let Some(registration) = registration_of(member, token, wait.run, open.step_seq)
                {
                    register_change_waiter_in_tx(tx, log, &registration, deadline).await?;
                }
            }
            None => {}
        }
    }
    Ok(())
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
        "UPDATE horsies.{} SET remaining_members = $4 \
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

/// The signal of a 'signal arrived' item, when the open wait accepts it.
async fn taken_signal(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    signal_seq: i64,
    deadline: WorkDeadline,
) -> Result<Option<WaitAnswerDraft>, BrokerError> {
    let Some(facts) =
        read_signal_facts_in_tx(tx, log, wait.leaves, wait.run, signal_seq, deadline).await?
    else {
        return Ok(None);
    };
    if facts.consumed {
        return Ok(None);
    }
    let matcher = open_signal_wait(
        &open.stored,
        open.step_seq,
        open.due_at,
        open.remaining_members,
    )?;
    let candidate = UnconsumedSignal {
        signal_seq,
        name_id: facts.signal_name_id,
        match_key_digest: facts.match_key_digest,
        arrived_at: facts.arrived_at,
    };
    Ok(matcher
        .accepts(&candidate)
        .then_some(WaitAnswerDraft::Signal {
            signal_seq,
            signal_name_id: facts.signal_name_id,
        }))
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
    for (member, stored) in open.stored.members.iter().enumerate() {
        if member_run(stored) != Some(other_run_id) {
            continue;
        }
        match read_change_member_in_tx(tx, log, stored, deadline).await? {
            Some(ChangeMemberRead::Answered(answer)) => {
                return Ok(Some(WaitAnswerDraft::Recorded(
                    RecordedWaitAnswer::Changed { member, answer },
                )));
            }
            Some(ChangeMemberRead::Waiting(token)) => {
                if let Some(registration) = registration_of(stored, token, wait.run, open.step_seq)
                {
                    register_change_waiter_in_tx(tx, log, &registration, deadline).await?;
                }
            }
            None => {}
        }
    }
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
mod pure_tests {
    use super::*;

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
}
