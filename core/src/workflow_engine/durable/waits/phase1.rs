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
    open_signal_wait, read_change_member_in_tx, write_wait_answer_in_tx, ChangeMemberRead,
    WaitAnswerWrite,
};
use crate::workflow_engine::durable::waits::{
    RecordedWaitAnswer, StoredMember, StoredMembers, StoredWaitKind, WaitAnswerDraft,
};
use crate::workflow_engine::durable::DurableStepState;
use crate::workflow_engine::signals::matching::{
    read_oldest_signals_in_tx, FirstAnswer, OpenSignalWait, UnconsumedSignal, WaitInboxItem,
};
use crate::workflow_engine::signals::{lock_runs_in_key_order_in, RunLockMode};

const LOAD_OPEN_WAIT: &str = "durable_waits_load_open_wait";

/// The inputs of phase 1 for the open wait.
pub(in crate::workflow_engine::durable) struct Phase1Wait<'a> {
    pub run: WorkflowRunLocation,
    pub leaves: &'a LeafNames,
    /// The claim generation of the wake-up that settles the wait.
    pub wake_up_generation: i64,
    pub db_now: DateTime<Utc>,
    /// The inbox items that this phase 1 consumed, in inbox order.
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
    let answered = answer_in_inbox_order(tx, log, wait, &open, steps, deadline).await?;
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

/// The members or the signal that answer the open wait: whichever comes first
/// in inbox order ([`OpenSignalWait::first_answer`]). `None`: neither does.
///
/// A signal that comes first answers with no read of the members, so a signal
/// that its sender was told is delivered always reaches the wait. When the
/// members come first, their facts decide: a change that a member's token has
/// seen answers nothing, and the wait then takes its signal.
async fn answer_in_inbox_order(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    steps: &mut [RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<Option<WaitAnswerDraft>, BrokerError> {
    let signal_wait = open_signal_wait(
        &open.stored,
        open.step_seq,
        open.due_at,
        open.remaining_members,
    )?;
    let signals = signals_of_wait(tx, log, wait, &signal_wait, deadline).await?;
    match signal_wait.first_answer(&signals, wait.items) {
        FirstAnswer::Signal(signal) => Ok(Some(signal_draft(signal))),
        FirstAnswer::Members | FirstAnswer::NoAnswerYet => {
            let before_its_signal = Phase1Wait {
                items: signal_wait.items_before_its_signal(&signals, wait.items),
                ..*wait
            };
            // Boxed: the members read the facts of other runs, so these futures
            // are large, and a debug build keeps a stack slot for them in the
            // frame of every caller of the wake-up.
            let of_members = match open.stored.kind {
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
            Ok(of_members.or_else(|| signal_wait.oldest_accepted(&signals).map(signal_draft)))
        }
    }
}

/// The oldest unconsumed signal that each signal member of the open wait
/// accepts; none, with no read, for a wait with no signal member.
async fn signals_of_wait(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    signal_wait: &OpenSignalWait,
    deadline: WorkDeadline,
) -> Result<Vec<UnconsumedSignal>, BrokerError> {
    if signal_wait.signal_members.is_empty() {
        return Ok(Vec::new());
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

fn signal_draft(signal: UnconsumedSignal) -> WaitAnswerDraft {
    WaitAnswerDraft::Signal {
        signal_seq: signal.signal_seq,
        signal_name_id: signal.name_id,
    }
}

fn step_ended(steps: &[RecordedStepRow], step_seq: i32) -> bool {
    steps
        .iter()
        .any(|step| step.step_seq == step_seq && step.state.is_ended())
}

/// The first inbox item that ends or answers a member of a wait for first.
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
            WaitInboxItem::RunChanged { other_run_id } => {
                changed_member(tx, log, wait, open, other_run_id, deadline).await?
            }
            WaitInboxItem::SignalArrived { .. } | WaitInboxItem::Command => None,
        };
        if answer.is_some() {
            return Ok(answer);
        }
    }
    Ok(None)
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
) -> Result<Option<WaitAnswerDraft>, BrokerError> {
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
mod signal_read_tests;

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
