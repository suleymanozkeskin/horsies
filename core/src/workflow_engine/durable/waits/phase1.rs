//! Phase 1 of a durable wake-up for the run's one open wait: its lock S on the
//! wait's workflow run targets (taken with lock X of the run, in ascending key),
//! and its answer from the inbox in inbox order, then from its time.
//!
//! For a wait for first, the first item that ends a work member, delivers a
//! matched signal, or carries a change past an other-run member's token answers.
//! For a wait for all, an early signal answers; else the wait answers when
//! every work member ended and every other-run member's fact is past its token,
//! and otherwise its remaining count is written and its waiters registered again.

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
use crate::workflow_engine::change_waiters::{register_change_waiter_in_tx, ChangeTarget};
use crate::workflow_engine::durable::frontier::LeafNames;
use crate::workflow_engine::durable::replay::RecordedStepRow;
use crate::workflow_engine::durable::waits::frontier_record::registration_of;
use crate::workflow_engine::durable::waits::store::{
    open_signal_wait, read_change_member_in_tx, read_signal_facts_in_tx, write_wait_answer_in_tx,
    ChangeMemberRead, WaitAnswerWrite,
};
use crate::workflow_engine::durable::waits::{
    ChangeAnswer, RecordedWaitAnswer, StoredMember, StoredMembers, StoredWaitKind, WaitAnswerDraft,
};
use crate::workflow_engine::durable::DurableStepState;
use crate::workflow_engine::signals::matching::UnconsumedSignal;
use crate::workflow_engine::signals::{lock_runs_in_key_order_in, RunLockMode};

const LOAD_OPEN_WAIT: &str = "durable_waits_load_open_wait";

/// One inbox item, as phase 1 read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct WaitInboxItem {
    pub seq: i64,
    pub kind: i16,
    pub step_seq: Option<i32>,
    pub signal_seq: Option<i64>,
    pub other_run_id: Option<Uuid>,
    pub fact_kind: Option<i16>,
}

/// The inputs of phase 1 for the open wait.
pub(in crate::workflow_engine::durable) struct Phase1Wait<'a> {
    pub run: WorkflowRunLocation,
    pub leaves: &'a LeafNames,
    pub db_now: DateTime<Utc>,
    pub items: &'a [WaitInboxItem],
}

/// The run counters that phase 1 keeps and writes once.
pub(in crate::workflow_engine::durable) struct Phase1Counters {
    pub open_steps: i32,
    pub next_ended_rank: i32,
}

/// The open wait of the run with its stored members.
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
         FROM horsies_workflow_run_open_waits ow \
         JOIN {} s ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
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
    let mut locks = vec![(run.workflow_run_id, RunLockMode::Exclusive)];
    if let Some(open) = load_open_wait(tx, log, leaves, run, deadline).await? {
        for member in &open.stored.members {
            match member {
                StoredMember::Observe {
                    target: ChangeTarget::WorkflowRun(location),
                    ..
                } => locks.push((location.workflow_run_id, RunLockMode::Shared)),
                StoredMember::Reply(sent) => {
                    locks.push((sent.receiver.workflow_run_id, RunLockMode::Shared));
                }
                StoredMember::Observe {
                    target: ChangeTarget::TaskRun(_),
                    ..
                }
                | StoredMember::Step { .. }
                | StoredMember::Signal { .. } => {}
            }
        }
    }
    lock_runs_in_key_order_in(tx, log, &locks, deadline).await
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
        let answer = match (item.kind, item.step_seq, item.signal_seq, item.other_run_id) {
            (1 | 3, Some(step_seq), _, _) => work_member_index(open, step_seq)
                .filter(|_| step_ended(steps, step_seq))
                .map(|member| WaitAnswerDraft::Recorded(RecordedWaitAnswer::StepEnded { member })),
            (2, _, Some(signal_seq), _) => {
                taken_signal(tx, log, wait, open, signal_seq, deadline).await?
            }
            (5 | 6, _, _, Some(other_run_id)) => {
                changed_member(tx, log, wait, open, other_run_id, deadline).await?
            }
            _not_a_wait_item => None,
        };
        if answer.is_some() {
            return Ok(answer);
        }
    }
    Ok(None)
}

/// An early signal answers a wait for all; else the wait answers when every
/// member answered, and otherwise its remaining count and waiters are written.
async fn all_from_items(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    open: &OpenWait,
    steps: &mut [RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<Option<WaitAnswerDraft>, BrokerError> {
    for item in wait.items {
        if let (2, Some(signal_seq)) = (item.kind, item.signal_seq) {
            if let Some(answer) = taken_signal(tx, log, wait, open, signal_seq, deadline).await? {
                return Ok(Some(answer));
            }
        }
    }
    let unended_work = open
        .stored
        .work_members()
        .into_iter()
        .filter(|step_seq| !step_ended(steps, *step_seq))
        .count();
    let mut answered: Vec<(usize, ChangeAnswer)> = Vec::new();
    let mut waiting = 0_usize;
    for (index, member) in open
        .stored
        .members
        .iter()
        .enumerate()
        .take(open.stored.main_members)
    {
        match read_change_member_in_tx(tx, log, member, deadline).await? {
            Some(ChangeMemberRead::Answered(answer)) => answered.push((index, answer)),
            Some(ChangeMemberRead::Waiting(token)) => {
                waiting += 1;
                if let Some(registration) = registration_of(member, token, wait.run, open.step_seq)
                {
                    register_change_waiter_in_tx(tx, log, &registration, deadline).await?;
                }
            }
            None => {}
        }
    }
    let remaining = i32::try_from(unended_work + waiting).unwrap_or(i32::MAX);
    if remaining == 0 {
        return Ok(Some(WaitAnswerDraft::Recorded(
            RecordedWaitAnswer::AllEnded { changes: answered },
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

async fn write_remaining(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: &Phase1Wait<'_>,
    step_seq: i32,
    remaining: i32,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE {} SET remaining_members = $4 \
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
    );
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
        let on_run = match stored {
            StoredMember::Observe { target, .. } => target.id() == other_run_id,
            StoredMember::Reply(sent) => sent.receiver.workflow_run_id == other_run_id,
            StoredMember::Step { .. } | StoredMember::Signal { .. } => false,
        };
        if !on_run {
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
