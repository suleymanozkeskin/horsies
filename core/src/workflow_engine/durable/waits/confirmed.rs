//! What a wake-up reads for its open wait before phase 1, in autocommit and with
//! no lock that waits ([`EarlyLook`]):
//!
//! - The change items of a wait on many other runs whose targets have not
//!   changed. Phase 1 consumes such an item with no read of its members, so a
//!   wait on 10,000 runs that all go on is settled by some statements in one
//!   wake-up.
//! - When the time of the wait has passed: the other runs that can have changed
//!   with no item. The change-waiter pass writes the item of a change after the
//!   change, so a run can have ended before the time of the wait while its item
//!   is not there yet. Phase 1 reads these runs before the time answers. A
//!   change after the time that this read sees answers too, as the end of a
//!   step does.
//!
//! The items are read before the targets are confirmed, and only these items
//! can be dropped. A change after the confirmation writes a later item, which
//! phase 1 or a later wake-up reads. A waiter row that the change-waiter pass
//! deletes between the two reads leaves such a later item too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use uuid::Uuid;

use crate::broker::core_rows::{column, query_in, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::db::{ParameterType, PooledConnection, Row, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::change_waiters::confirm::{confirm_unchanged_targets_on, WaitedFact};
use crate::workflow_engine::durable::frontier::LeafNames;
use crate::workflow_engine::durable::waits::answers::{load_answer_sizes_on, AnswerSizes};
use crate::workflow_engine::durable::waits::phase1::{first_targets, load_open_wait_on};
use crate::workflow_engine::durable::waits::{
    OtherRunReads, StoredMember, StoredMembers, StoredWaitKind,
};
use crate::workflow_engine::leaf_answer::LeafAnswer;

static READ_CHANGE_ITEMS: TypedStatement = TypedStatement::new(
    "durable_waits_read_change_items",
    "SELECT seq, kind, other_run_id FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 AND kind IN (5, 6) ORDER BY seq",
    &[ParameterType::Uuid],
);

/// One inbox item that another run caused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ChangeItem {
    pub seq: i64,
    pub kind: ChangeItemKind,
    pub other_run_id: Uuid,
}

/// What another run did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChangeItemKind {
    /// Inbox kind 5: the run changed, or nobody read it since the wait opened.
    Changed,
    /// Inbox kind 6: the run replied to a signal.
    Replied,
}

/// Reads the change and reply items of the run, in inbox order.
///
/// Errors: a failed statement.
pub(super) async fn read_change_items_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Vec<ChangeItem>, BrokerError> {
    let statement = READ_CHANGE_ITEMS.bind().value(&workflow_run_id).finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    Ok(change_items_of(&rows)?)
}

fn change_items_of(rows: &[Row]) -> Result<Vec<ChangeItem>, RowDecodeError> {
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let kind = match column::<i16>(row, &READ_CHANGE_ITEMS, "kind")? {
            5 => ChangeItemKind::Changed,
            6 => ChangeItemKind::Replied,
            other => {
                return Err(RowDecodeError::Shape {
                    statement: READ_CHANGE_ITEMS.name(),
                    reason: format!("no other run causes an inbox item of kind {other}"),
                });
            }
        };
        items.push(ChangeItem {
            seq: column(row, &READ_CHANGE_ITEMS, "seq")?,
            kind,
            other_run_id: column(row, &READ_CHANGE_ITEMS, "other_run_id")?,
        });
    }
    Ok(items)
}

/// Why a wake-up looks at its open wait before phase 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct EarlyLookCause {
    /// The inbox holds more change items than phase 1 settles at once.
    pub many_changes: bool,
    /// The time of the open wait has passed.
    pub time_passed: bool,
}

/// What the wake-up read for its open wait before phase 1; nothing, when no
/// cause asked for it.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct EarlyLook {
    /// The change items, by their `seq`, that phase 1 consumes with no read of
    /// their members: no fact of their targets changed past a token, and each
    /// waiter row is there.
    confirmed: BTreeSet<i64>,
    at_its_time: LookAtItsTime,
}

/// The last look at the other runs of a wait whose time has passed.
#[derive(Debug, Default, PartialEq, Eq)]
enum LookAtItsTime {
    /// The time had not passed when the wake-up began.
    #[default]
    NotTaken,
    /// Phase 1 reads the runs of `unsettled` before the time answers. No other
    /// run of the wait can make its answer.
    Taken { unsettled: Vec<Uuid> },
    /// A wait for all with a run that is open after the time: its members cannot
    /// give every answer. Phase 1 reads none of them, and no item of a member
    /// holds back a signal or the time.
    OneRunIsOpen,
}

impl EarlyLook {
    /// Whether phase 1 consumes the change item `seq` with no read. Pure.
    pub(in crate::workflow_engine::durable) fn confirms(&self, seq: i64) -> bool {
        self.confirmed.contains(&seq)
    }

    /// The runs that phase 1 reads as if each had a change item, after the items
    /// of the inbox. Pure.
    pub(in crate::workflow_engine::durable) fn unsettled_runs(&self) -> &[Uuid] {
        match &self.at_its_time {
            LookAtItsTime::NotTaken | LookAtItsTime::OneRunIsOpen => &[],
            LookAtItsTime::Taken { unsettled } => unsettled,
        }
    }

    /// Whether the members of a wait for all cannot answer it, because one of
    /// its runs is open after its time. Pure.
    pub(in crate::workflow_engine::durable) fn one_run_is_open(&self) -> bool {
        match self.at_its_time {
            LookAtItsTime::NotTaken | LookAtItsTime::Taken { .. } => false,
            LookAtItsTime::OneRunIsOpen => true,
        }
    }

    /// Whether the other runs were looked at after the time of the wait. Pure.
    pub(in crate::workflow_engine::durable) fn is_taken_at_its_time(&self) -> bool {
        match self.at_its_time {
            LookAtItsTime::NotTaken => false,
            LookAtItsTime::Taken { .. } | LookAtItsTime::OneRunIsOpen => true,
        }
    }
}

/// Looks at the open wait of `run` for `cause`. It runs in autocommit and
/// changes no row. [`LeafAnswer::LeafGone`]: the leaf of the steps is gone, so the
/// run is absent, and nothing more is read.
///
/// Errors: a failed statement, or an open wait whose members do not decode.
pub(in crate::workflow_engine::durable) async fn look_before_phase1_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaves: &LeafNames,
    run: WorkflowRunLocation,
    cause: EarlyLookCause,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<EarlyLook>, BrokerError> {
    let open = match load_open_wait_on(conn, log, leaves, run, deadline).await? {
        LeafAnswer::Answered(Some(open)) => open,
        LeafAnswer::Answered(None) => return Ok(LeafAnswer::Answered(EarlyLook::default())),
        LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let stored = &open.stored;
    let confirms = match stored.other_run_reads() {
        OtherRunReads::ByTheCall => false,
        OtherRunReads::ByTheWakeUps => cause.many_changes,
    };
    if !stored.waits_on_other_runs() || !(confirms || cause.time_passed) {
        return Ok(LeafAnswer::Answered(EarlyLook::default()));
    }
    let run_id = run.workflow_run_id;
    let statement = READ_CHANGE_ITEMS.bind().value(&run_id).finish();
    let items = change_items_of(&query_on(conn, log, &statement, deadline).await?)?;
    let answered = match (cause.time_passed, stored.kind) {
        (true, StoredWaitKind::All) => {
            load_answer_sizes_on(conn, log, run_id, open.step_seq, deadline).await?
        }
        (true | false, StoredWaitKind::First) | (false, StoredWaitKind::All) => {
            AnswerSizes::default()
        }
    };
    let facts = match cause.time_passed {
        true => facts_to_confirm(stored, |member, _| !answered.contains(member)),
        false => {
            let with_an_item: BTreeSet<Uuid> = items.iter().map(|item| item.other_run_id).collect();
            facts_to_confirm(stored, |_, target| with_an_item.contains(&target))
        }
    };
    let unchanged = confirm_unchanged_targets_on(conn, log, run_id, &facts, deadline).await?;
    let confirmed = items
        .iter()
        .filter(|item| {
            item.kind == ChangeItemKind::Changed && unchanged.contains(&item.other_run_id)
        })
        .map(|item| item.seq)
        .collect();
    let at_its_time = match cause.time_passed {
        true => look_at_its_time(stored, &answered, &unchanged),
        false => LookAtItsTime::NotTaken,
    };
    Ok(LeafAnswer::Answered(EarlyLook {
        confirmed,
        at_its_time,
    }))
}

/// The runs whose reply a member of `stored` waits for. Pure.
fn replying_runs(stored: &StoredMembers) -> BTreeSet<Uuid> {
    stored
        .members
        .iter()
        .filter_map(|member| match member {
            StoredMember::Reply(sent) => Some(sent.receiver.workflow_run_id),
            StoredMember::Observe { .. }
            | StoredMember::AbsentChange { .. }
            | StoredMember::Step { .. }
            | StoredMember::Signal { .. } => None,
        })
        .collect()
}

/// The runs of the members of `stored` that have a refusal as their answer. Pure.
fn refused_runs(stored: &StoredMembers) -> BTreeSet<Uuid> {
    stored
        .members
        .iter()
        .filter_map(|member| match member {
            StoredMember::AbsentChange { target_id, .. } => Some(*target_id),
            StoredMember::Observe { .. }
            | StoredMember::Reply(_)
            | StoredMember::Step { .. }
            | StoredMember::Signal { .. } => None,
        })
        .collect()
}

/// The facts of the members that `asks` for, by the position of the member and
/// its target. Two kinds of targets are left out:
/// - a target whose reply a member waits for: its run row does not show the reply;
/// - a target of a member that was refused at the call, as for the token of another
///   value: phase 1 must read the item of the run to record that refusal, also
///   when another member waits on the same run.
///
/// Pure.
fn facts_to_confirm(stored: &StoredMembers, asks: impl Fn(usize, Uuid) -> bool) -> Vec<WaitedFact> {
    let mut left_out = replying_runs(stored);
    left_out.extend(refused_runs(stored));
    stored
        .members
        .iter()
        .enumerate()
        .filter_map(|(index, member)| match member {
            StoredMember::Observe { watched, after } => Some((
                index,
                WaitedFact {
                    watched: *watched,
                    token: *after,
                },
            )),
            StoredMember::Reply(_)
            | StoredMember::AbsentChange { .. }
            | StoredMember::Step { .. }
            | StoredMember::Signal { .. } => None,
        })
        .filter(|(index, fact)| {
            let target = fact.watched.target_id();
            asks(*index, target) && !left_out.contains(&target)
        })
        .map(|(_, fact)| fact)
        .collect()
}

/// What the time of the wait asks of phase 1, from the runs that are
/// `unchanged` after it. The runs to read are those of the members with no
/// stored answer that are not among the `unchanged` ones. A refused member has its
/// item, or its answer.
///
/// First come the runs whose facts the look can confirm: a read settles each of
/// them, so the next look asks for fewer. After them come the runs of a
/// published value or a reply, which no look confirms: as many as one phase 1
/// reads ([`first_targets`]), so the looks at a wait end. Pure.
fn look_at_its_time(
    stored: &StoredMembers,
    answered: &AnswerSizes,
    unchanged: &BTreeSet<Uuid>,
) -> LookAtItsTime {
    let mut never_confirmed = replying_runs(stored);
    let mut open_runs: Vec<Uuid> = Vec::new();
    for (index, member) in stored.members.iter().enumerate() {
        let target = match member {
            StoredMember::Observe { watched, after } => {
                let fact = WaitedFact {
                    watched: *watched,
                    token: *after,
                };
                if !fact.is_in_the_locked_row() {
                    never_confirmed.insert(watched.target_id());
                }
                watched.target_id()
            }
            StoredMember::Reply(sent) => sent.receiver.workflow_run_id,
            StoredMember::AbsentChange { .. }
            | StoredMember::Step { .. }
            | StoredMember::Signal { .. } => continue,
        };
        if !answered.contains(index) {
            open_runs.push(target);
        }
    }
    let one_is_open = open_runs.iter().any(|run| unchanged.contains(run));
    if stored.kind == StoredWaitKind::All && one_is_open {
        return LookAtItsTime::OneRunIsOpen;
    }
    let mut seen: BTreeSet<Uuid> = BTreeSet::new();
    open_runs.retain(|run| !unchanged.contains(run) && seen.insert(*run));
    let (last, mut unsettled): (Vec<Uuid>, Vec<Uuid>) = open_runs
        .into_iter()
        .partition(|run| never_confirmed.contains(run));
    let read_at_once = first_targets(stored, last.iter().copied());
    unsettled.extend(last.into_iter().filter(|run| read_at_once.contains(run)));
    LookAtItsTime::Taken { unsettled }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow_engine::change_waiters::{
        ChangeMemberRefusal, SeenToken, WatchedFact, WorkflowRunFact,
    };
    use crate::workflow_engine::signals::SentSignalRef;

    fn run(id: u128) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: Uuid::from_u128(id),
            retention_class_id: 2,
        }
    }

    fn end_of(id: u128) -> StoredMember {
        StoredMember::Observe {
            watched: WatchedFact::WorkflowRun {
                run: run(id),
                fact: WorkflowRunFact::End,
            },
            after: SeenToken::NotSeenYet,
        }
    }

    #[test]
    fn a_target_is_confirmed_only_with_an_item_and_with_no_member_that_waits_for_its_reply() {
        let stored = StoredMembers {
            kind: StoredWaitKind::All,
            members: vec![
                end_of(1),
                end_of(2),
                StoredMember::Reply(SentSignalRef {
                    receiver: run(2),
                    dedup_digest: Uuid::from_u128(9),
                }),
                end_of(3),
            ],
            main_members: 4,
        };
        let with_an_item = [Uuid::from_u128(1), Uuid::from_u128(2)];
        let facts = facts_to_confirm(&stored, |_, target| with_an_item.contains(&target));
        let targets: Vec<Uuid> = facts.iter().map(|fact| fact.watched.target_id()).collect();
        assert_eq!(targets, vec![Uuid::from_u128(1)]);
    }

    /// Two members name one run, and the call refused one of them. An unchanged run
    /// does not settle the item of the refused member.
    #[test]
    fn a_target_is_not_confirmed_while_a_member_of_the_same_run_has_a_refusal() {
        let refused = StoredMember::AbsentChange {
            target_id: Uuid::from_u128(1),
            fact_code: 1,
            value_name_id: 0,
            reason: ChangeMemberRefusal::RunNotFound,
        };
        let stored = StoredMembers {
            kind: StoredWaitKind::All,
            members: vec![end_of(1), refused, end_of(2)],
            main_members: 3,
        };
        let facts = facts_to_confirm(&stored, |_, _| true);
        let targets: Vec<Uuid> = facts.iter().map(|fact| fact.watched.target_id()).collect();
        assert_eq!(targets, vec![Uuid::from_u128(2)]);
    }

    fn published_by(id: u128) -> StoredMember {
        StoredMember::Observe {
            watched: WatchedFact::WorkflowRun {
                run: run(id),
                fact: WorkflowRunFact::PublishedValue { value_name_id: 4 },
            },
            after: SeenToken::NotSeenYet,
        }
    }

    fn reads(runs: impl IntoIterator<Item = u128>) -> LookAtItsTime {
        LookAtItsTime::Taken {
            unsettled: runs.into_iter().map(Uuid::from_u128).collect(),
        }
    }

    #[test]
    fn a_wait_for_first_at_its_time_reads_each_run_that_the_look_did_not_confirm() {
        let stored = StoredMembers {
            kind: StoredWaitKind::First,
            members: vec![published_by(1), end_of(2), end_of(3), end_of(4), end_of(4)],
            main_members: 5,
        };
        let unchanged = BTreeSet::from([Uuid::from_u128(3)]);
        let look = look_at_its_time(&stored, &AnswerSizes::default(), &unchanged);
        assert_eq!(look, reads([2, 4, 1]), "each once, a published value last");
    }

    #[test]
    fn a_wait_for_all_at_its_time_reads_no_run_while_one_is_open() {
        let stored = StoredMembers {
            kind: StoredWaitKind::All,
            members: vec![end_of(1), end_of(2), end_of(3)],
            main_members: 3,
        };
        let mut answered = AnswerSizes::default();
        answered.insert(0, 10);
        let one_open = BTreeSet::from([Uuid::from_u128(2)]);
        let look = look_at_its_time(&stored, &answered, &one_open);
        assert_eq!(look, LookAtItsTime::OneRunIsOpen);
        let look = look_at_its_time(&stored, &answered, &BTreeSet::new());
        assert_eq!(look, reads([2, 3]), "member 1 has its answer");
    }

    #[test]
    fn the_runs_that_no_look_confirms_are_at_most_those_of_one_phase_one() {
        let stored = StoredMembers {
            kind: StoredWaitKind::First,
            members: (1..=100).map(published_by).chain([end_of(200)]).collect(),
            main_members: 101,
        };
        let look = look_at_its_time(&stored, &AnswerSizes::default(), &BTreeSet::new());
        assert_eq!(look, reads([200].into_iter().chain(1..=64)));
    }
}
