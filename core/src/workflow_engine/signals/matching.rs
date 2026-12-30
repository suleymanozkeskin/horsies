//! What answers the open waits of a run that take signals: one rule for the
//! sender of a signal, for the transaction that opens a wait, and for phase 1
//! of a wake-up.
//!
//! One open wait gets its first answer in inbox order
//! ([`OpenSignalWait::first_answer`]):
//! 1. The inbox items before the first signal that the wait accepts end or
//!    answer its members. One such item answers a wait for first. Such items
//!    answer a wait for all when they reach its remaining members. The wait
//!    then takes no signal.
//! 2. Else the wait takes the oldest unconsumed signal that it accepts. It
//!    accepts a signal of its name and match key that arrived before its due
//!    time.
//!
//! A signal with no item in the inbox comes after every item: an earlier
//! wake-up consumed its item and left it buffered, or its sender did not write
//! its item yet.
//!
//! The open waits take their answers in `step_seq` order, each from the signals
//! that the waits before it left ([`match_signals`]). A signal that no wait
//! takes stays buffered.
//!
//! A sender matches its signal last, before it writes the signal's item. What
//! arrives later gets a later item, so the answer of the wait stays the same
//! until phase 1 reads the inbox: the wait takes each signal that was answered
//! 'delivered'.
//!
//! The sender and the opening of a wait read every unconsumed signal of the run
//! ([`read_matching_inputs_in_tx`]). Phase 1 reads only the oldest one that each
//! signal member accepts ([`read_oldest_signals_in_tx`]). The younger ones of a
//! member do not change what comes first:
//! - The wait takes the oldest one, and the item of a younger one comes after
//!   the item of the older one.
//! - An older one with no item was in the buffer when the wait opened. The wait
//!   stayed open beside it only because the inbox held items that reach its
//!   members. Those items come before the item of each later signal too.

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

use crate::broker::claims::is_undefined_table;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::leaf_answer::LeafAnswer;
use crate::workflow_engine::signals::target_run::WorkflowRunLeaves;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, WorkDeadline};

const MATCHING_INPUTS_STATEMENT: &str = "signals_read_matching_inputs";
const OLDEST_SIGNALS_STATEMENT: &str = "signals_read_oldest_of_members";

/// The kind of an open wait that takes signals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenWaitKind {
    /// A graph signal wait node (step kind 6): one signal member, no work members.
    GraphSignalWait,
    /// A durable wait for first (step kind 13).
    WaitFirst,
    /// A durable wait for all (step kind 14) with early signal members.
    WaitAll { remaining_members: usize },
}

/// One signal member of a wait: a name and its match key digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SignalMember {
    pub name_id: i32,
    pub match_key_digest: Option<Uuid>,
}

/// One open wait of a run that takes signals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OpenSignalWait {
    pub step_seq: i32,
    pub kind: OpenWaitKind,
    /// The deadline of a graph signal wait or the `until` of a durable wait.
    pub due_at: Option<DateTime<Utc>>,
    pub signal_members: Vec<SignalMember>,
    /// The step of each work member (a step that two members name is here twice).
    pub work_members: Vec<i32>,
    /// The other run of each other-run member (a run of two members is here twice).
    pub change_targets: Vec<Uuid>,
}

/// One signal that no wait consumed yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnconsumedSignal {
    pub signal_seq: i64,
    pub name_id: i32,
    pub match_key_digest: Option<Uuid>,
    pub arrived_at: DateTime<Utc>,
}

/// One unconsumed inbox item, as an open wait reads it. Made from the row by
/// [`WaitInboxItem::from_row`]; the inbox CHECK fixes the columns of each kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitInboxItem {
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
    /// Parses one inbox row. Pure.
    ///
    /// Errors: a kind outside 1 to 6, or a kind without its columns: the inbox
    /// CHECK refuses both.
    pub(crate) fn from_row(
        kind: i16,
        step_seq: Option<i32>,
        signal_seq: Option<i64>,
        other_run_id: Option<Uuid>,
    ) -> Result<Self, ContractBreach> {
        match (kind, step_seq, signal_seq, other_run_id) {
            (1 | 3, Some(step_seq), _, _) => Ok(Self::StepEnded { step_seq }),
            (2, _, Some(signal_seq), _) => Ok(Self::SignalArrived { signal_seq }),
            (5 | 6, _, _, Some(other_run_id)) => Ok(Self::RunChanged { other_run_id }),
            (4, _, _, _) => Ok(Self::Command),
            (other, _, _, _) => Err(ContractBreach::impossible(
                format!("an inbox item of the kind {other}"),
                "no wait reads this kind, or the item lacks the columns of its kind",
            )),
        }
    }
}

/// What answers an open wait first ([`OpenSignalWait::first_answer`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FirstAnswer {
    /// Its members: the inbox items before its signal reach enough of them.
    Members,
    /// The signal that it takes.
    Signal(UnconsumedSignal),
    /// Neither: too few items came, and no signal that the wait accepts.
    NoAnswerYet,
}

impl OpenSignalWait {
    /// Whether a member of this wait has the name and the match key of
    /// `signal`, and the signal arrived before the wait's due time (a signal of
    /// that very time leaves the wait to its time).
    pub(crate) fn accepts(&self, signal: &UnconsumedSignal) -> bool {
        let in_time = self.due_at.is_none_or(|due| signal.arrived_at < due);
        in_time
            && self.signal_members.iter().any(|member| {
                member.name_id == signal.name_id
                    && member.match_key_digest == signal.match_key_digest
            })
    }

    /// The oldest of the unconsumed `signals` that this wait accepts.
    pub(crate) fn oldest_accepted(&self, signals: &[UnconsumedSignal]) -> Option<UnconsumedSignal> {
        signals
            .iter()
            .filter(|signal| self.accepts(signal))
            .min_by_key(|signal| signal.signal_seq)
            .copied()
    }

    /// The part of `items` (in inbox order) before the first item of a signal
    /// that this wait accepts; all of `items` when no such signal has an item.
    pub(crate) fn items_before_its_signal<'i>(
        &self,
        signals: &[UnconsumedSignal],
        items: &'i [WaitInboxItem],
    ) -> &'i [WaitInboxItem] {
        let accepted: BTreeSet<i64> = signals
            .iter()
            .filter(|signal| self.accepts(signal))
            .map(|signal| signal.signal_seq)
            .collect();
        let of_its_signal = items.iter().position(|item| match item {
            WaitInboxItem::SignalArrived { signal_seq } => accepted.contains(signal_seq),
            WaitInboxItem::StepEnded { .. }
            | WaitInboxItem::RunChanged { .. }
            | WaitInboxItem::Command => false,
        });
        match of_its_signal {
            Some(position) => &items[..position],
            None => items,
        }
    }

    /// The count of this wait's members that `items` reach. The end of a step
    /// reaches every member that names the step. A change or a reply item
    /// reaches one member on its run: it does not say which one, or whether
    /// the change is past the member's token. Only phase 1 reads that fact.
    fn members_reached_by(&self, items: &[WaitInboxItem]) -> usize {
        let mut ended_steps: BTreeSet<i32> = BTreeSet::new();
        let mut changes_of_run: BTreeMap<Uuid, usize> = BTreeMap::new();
        for item in items {
            match item {
                WaitInboxItem::StepEnded { step_seq } => {
                    ended_steps.insert(*step_seq);
                }
                WaitInboxItem::RunChanged { other_run_id } => {
                    *changes_of_run.entry(*other_run_id).or_default() += 1;
                }
                WaitInboxItem::SignalArrived { .. } | WaitInboxItem::Command => {}
            }
        }
        let mut members_of_run: BTreeMap<Uuid, usize> = BTreeMap::new();
        for target in &self.change_targets {
            *members_of_run.entry(*target).or_default() += 1;
        }
        let work = self
            .work_members
            .iter()
            .filter(|step_seq| ended_steps.contains(*step_seq))
            .count();
        let changed: usize = members_of_run
            .iter()
            .map(|(run, members)| {
                changes_of_run
                    .get(run)
                    .map_or(0, |changes| (*changes).min(*members))
            })
            .sum();
        work + changed
    }

    /// Whether `items` reach enough members to answer this wait.
    fn answered_by_members(&self, items: &[WaitInboxItem]) -> bool {
        match self.kind {
            OpenWaitKind::GraphSignalWait => false,
            OpenWaitKind::WaitFirst => self.members_reached_by(items) > 0,
            OpenWaitKind::WaitAll { remaining_members } => {
                remaining_members > 0 && self.members_reached_by(items) >= remaining_members
            }
        }
    }

    /// What answers this wait first: the unconsumed `signals` of its run (in
    /// any order) and its unconsumed inbox `items` (in inbox order), by the
    /// rule of this module. Pure.
    ///
    /// [`FirstAnswer::Members`] is a forecast, because an item can answer
    /// nothing: a change that the member's token has seen, or a second end item
    /// of a step that ended before. The wait then takes its signal, so a signal
    /// that was answered 'buffered' can go to the wait that was open; one that
    /// was answered 'delivered' always does.
    pub(crate) fn first_answer(
        &self,
        signals: &[UnconsumedSignal],
        items: &[WaitInboxItem],
    ) -> FirstAnswer {
        if self.answered_by_members(self.items_before_its_signal(signals, items)) {
            return FirstAnswer::Members;
        }
        match self.oldest_accepted(signals) {
            Some(signal) => FirstAnswer::Signal(signal),
            None => FirstAnswer::NoAnswerYet,
        }
    }
}

/// Gives the open `waits`, in `step_seq` order, the unconsumed `signals` that
/// answer them first. Pure.
///
/// Returns the step number that each matched signal gets, by `signal_seq`.
pub(crate) fn match_signals(
    waits: &[OpenSignalWait],
    signals: &[UnconsumedSignal],
    items: &[WaitInboxItem],
) -> BTreeMap<i64, i32> {
    let mut in_step_order: Vec<&OpenSignalWait> = waits.iter().collect();
    in_step_order.sort_by_key(|wait| wait.step_seq);
    let mut left: Vec<UnconsumedSignal> = signals.to_vec();
    let mut matched: BTreeMap<i64, i32> = BTreeMap::new();
    for wait in in_step_order {
        match wait.first_answer(&left, items) {
            FirstAnswer::Signal(taken) => {
                matched.insert(taken.signal_seq, wait.step_seq);
                left.retain(|signal| signal.signal_seq != taken.signal_seq);
            }
            FirstAnswer::Members | FirstAnswer::NoAnswerYet => {}
        }
    }
    matched
}

/// The rows that the matching reads, from one statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MatchingInputs {
    pub waits: Vec<OpenSignalWait>,
    pub signals: Vec<UnconsumedSignal>,
    /// In inbox order; empty for a run whose open waits have no members.
    pub items: Vec<WaitInboxItem>,
}

/// Reads, in one statement, the open waits that take signals, the unconsumed
/// signals, and (for a run whose open wait has members) its inbox items but
/// the commands. The caller holds the run's lock X.
pub(crate) async fn read_matching_inputs_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<MatchingInputs, BrokerError> {
    let sql = matching_inputs_sql(leaves);
    let rows = query_unnamed_in(
        tx,
        log,
        MATCHING_INPUTS_STATEMENT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await?;
    let mut inputs = MatchingInputs::default();
    for row in &rows {
        let source: i16 = value(row, MATCHING_INPUTS_STATEMENT, "source")?;
        match source {
            1 => inputs.waits.push(decode_wait(row)?),
            2 => inputs
                .signals
                .push(decode_signal(row, MATCHING_INPUTS_STATEMENT)?),
            3 => inputs.items.push(decode_item(row)?),
            other => return Err(shape(format!("unknown matching source {other}")).into()),
        }
    }
    Ok(inputs)
}

fn matching_inputs_sql(leaves: &WorkflowRunLeaves) -> String {
    format!(
        "SELECT 1::smallint AS source, ow.step_seq::bigint AS seq, ow.kind, ow.due_at AS at, \
                s.signal_name_ids AS name_ids, s.signal_match_key_digests AS key_digests, \
                s.wait_member_step_seqs AS members, s.change_target_ids AS targets, \
                s.remaining_members AS remaining, NULL::integer AS name_id, \
                NULL::uuid AS key_digest, NULL::uuid AS other_run_id, \
                NULL::bigint AS item_signal_seq \
         FROM perennial.perennial_workflow_run_open_waits ow \
         JOIN perennial.{steps} s \
           ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
          AND s.retention_class_id = $2 \
         WHERE ow.workflow_run_id = $1 AND ow.kind IN (6, 13, 14) \
           AND s.signal_name_ids IS NOT NULL \
         UNION ALL \
         SELECT 2::smallint, sg.signal_seq, NULL, sg.arrived_at, NULL, NULL, NULL, NULL, NULL, \
                sg.signal_name_id, sg.match_key_digest, NULL, NULL \
         FROM perennial.{signals} sg \
         WHERE sg.workflow_run_id = $1 AND sg.retention_class_id = $2 \
           AND sg.consumed_by_step_seq IS NULL \
         UNION ALL \
         SELECT 3::smallint, i.seq, i.kind, NULL, NULL, NULL, NULL, NULL, NULL, i.step_seq, NULL, \
                i.other_run_id, i.signal_seq \
         FROM perennial.perennial_workflow_run_inbox i \
         WHERE i.workflow_run_id = $1 AND i.kind IN (1, 2, 3, 5, 6) \
           AND EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_open_waits w \
                       WHERE w.workflow_run_id = $1 AND w.kind IN (13, 14)) \
         ORDER BY source, seq",
        steps = leaves.steps,
        signals = leaves.signals,
    )
}

/// Reads, for each signal member of `wait`, the oldest unconsumed signal of the
/// run that the member accepts ([`OpenSignalWait::accepts`]): at most one signal
/// for each member, in no order. The caller holds the run's lock X. A leaf that is gone
/// is [`LeafAnswer::LeafGone`], never a run with no signal.
///
/// Errors: the statement failed, or a row does not decode.
pub(crate) async fn read_oldest_signals_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    location: WorkflowRunLocation,
    wait: &OpenSignalWait,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Vec<UnconsumedSignal>>, BrokerError> {
    let (name_ids, key_digests): (Vec<i32>, Vec<Option<Uuid>>) = wait
        .signal_members
        .iter()
        .map(|member| (member.name_id, member.match_key_digest))
        .unzip();
    let sql = oldest_signals_sql(signals_leaf);
    let read = query_unnamed_in(
        tx,
        log,
        OLDEST_SIGNALS_STATEMENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4Array,
            ParameterType::UuidArray,
            ParameterType::Timestamptz,
        ],
        &[
            &location.workflow_run_id,
            &location.retention_class_id,
            &name_ids,
            &key_digests,
            &wait.due_at,
        ],
        deadline,
    )
    .await;
    let rows = match read {
        Ok(rows) => rows,
        // The leaf of the signals is gone.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let signals = rows
        .iter()
        .map(|row| decode_signal(row, OLDEST_SIGNALS_STATEMENT))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(LeafAnswer::Answered(signals))
}

/// The statement of [`read_oldest_signals_in_tx`]: for each member one probe of
/// the index `perennial_workflow_run_signals_buffered`, which holds the unconsumed
/// signals of a run by name, match key and `signal_seq`.
///
/// - The probe is a `LATERAL` subquery with a `LIMIT`, which the planner cannot
///   flatten into a join. A read of all the names in one scan, ordered by
///   `signal_seq` alone, can take the primary key: it then reads every signal
///   that the run received, the consumed ones too.
/// - A match key is compared with `=`, and its absence with `IS NULL`. Both are
///   conditions of the index, and `match_key_digest, signal_seq` is the order of
///   the index for both.
/// - The time of the wait is a condition of the probe, not a check of its row.
///   The arrival times grow with `signal_seq` only while the clock of the server
///   does not step back. After a step back, a younger signal that was answered
///   'delivered' can be in time when an older one is not.
///
/// The signals that a probe passes over arrived at or after the time of the
/// wait. No wait consumed them, so the buffer limit of the name bounds them.
fn oldest_signals_sql(signals_leaf: &str) -> String {
    let probe = |match_key: &str| {
        format!(
            "(SELECT sg.signal_seq, sg.arrived_at \
              FROM perennial.{signals_leaf} sg \
              WHERE sg.workflow_run_id = $1 AND sg.retention_class_id = $2 \
                AND sg.signal_name_id = member.name_id AND {match_key} \
                AND sg.consumed_by_step_seq IS NULL \
                AND ($5::timestamptz IS NULL OR sg.arrived_at < $5) \
              ORDER BY sg.match_key_digest, sg.signal_seq \
              LIMIT 1)"
        )
    };
    let with_key = probe("sg.match_key_digest = member.key_digest");
    let with_no_key = probe("sg.match_key_digest IS NULL AND member.key_digest IS NULL");
    format!(
        "SELECT oldest.signal_seq AS seq, member.name_id, member.key_digest, \
                oldest.arrived_at AS at \
         FROM unnest($3::integer[], $4::uuid[]) AS member (name_id, key_digest) \
         CROSS JOIN LATERAL ({with_key} UNION ALL {with_no_key}) AS oldest"
    )
}

/// The open wait kind of a stored step kind code and remaining member count.
/// Pure.
///
/// Errors: [`RowDecodeError::Shape`] for a negative remaining count, a wait
/// for all without a remaining count, or a kind code that takes no signal.
pub(crate) fn open_wait_kind(
    statement: &'static str,
    kind_code: i16,
    remaining: Option<i32>,
) -> Result<OpenWaitKind, RowDecodeError> {
    let shape_of = |reason: String| RowDecodeError::Shape { statement, reason };
    match (kind_code, remaining) {
        (6, _) => Ok(OpenWaitKind::GraphSignalWait),
        (13, _) => Ok(OpenWaitKind::WaitFirst),
        (14, Some(remaining_members)) => Ok(OpenWaitKind::WaitAll {
            remaining_members: usize::try_from(remaining_members).map_err(|_| {
                shape_of(format!(
                    "a wait for all has {remaining_members} remaining members, a count below zero"
                ))
            })?,
        }),
        (14, None) => Err(shape_of(
            "a wait for all has no remaining_members".to_owned(),
        )),
        (other, _) => Err(shape_of(format!("open wait kind {other} takes no signal"))),
    }
}

fn decode_wait(row: &Row) -> Result<OpenSignalWait, RowDecodeError> {
    let statement = MATCHING_INPUTS_STATEMENT;
    let seq: i64 = value(row, statement, "seq")?;
    let kind_code: i16 = value(row, statement, "kind")?;
    let remaining: Option<i32> = value(row, statement, "remaining")?;
    let kind = open_wait_kind(statement, kind_code, remaining)?;
    let name_ids: Vec<i32> = value(row, statement, "name_ids")?;
    let key_digests: Option<Vec<Option<Uuid>>> = value(row, statement, "key_digests")?;
    let keys = key_digests.unwrap_or_else(|| vec![None; name_ids.len()]);
    if keys.len() != name_ids.len() {
        return Err(shape(
            "signal names and match keys differ in length".to_owned(),
        ));
    }
    let signal_members = name_ids
        .iter()
        .zip(keys)
        .map(|(&name_id, match_key_digest)| SignalMember {
            name_id,
            match_key_digest,
        })
        .collect();
    Ok(OpenSignalWait {
        step_seq: i32::try_from(seq).map_err(|_| shape(format!("step_seq {seq} overflows")))?,
        kind,
        due_at: value(row, statement, "at")?,
        signal_members,
        work_members: value::<Option<Vec<i32>>>(row, statement, "members")?.unwrap_or_default(),
        change_targets: value::<Option<Vec<Uuid>>>(row, statement, "targets")?.unwrap_or_default(),
    })
}

fn decode_signal(row: &Row, statement: &'static str) -> Result<UnconsumedSignal, RowDecodeError> {
    Ok(UnconsumedSignal {
        signal_seq: value(row, statement, "seq")?,
        name_id: value(row, statement, "name_id")?,
        match_key_digest: value(row, statement, "key_digest")?,
        arrived_at: value(row, statement, "at")?,
    })
}

fn decode_item(row: &Row) -> Result<WaitInboxItem, BrokerError> {
    let statement = MATCHING_INPUTS_STATEMENT;
    Ok(WaitInboxItem::from_row(
        value(row, statement, "kind")?,
        value(row, statement, "name_id")?,
        value(row, statement, "item_signal_seq")?,
        value(row, statement, "other_run_id")?,
    )?)
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement,
        column: name,
        cause,
    })
}

fn shape(reason: String) -> RowDecodeError {
    RowDecodeError::Shape {
        statement: MATCHING_INPUTS_STATEMENT,
        reason,
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn at(second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, second)
            .single()
            .expect("valid time")
    }

    fn signal(signal_seq: i64, name_id: i32, key: Option<Uuid>, second: u32) -> UnconsumedSignal {
        UnconsumedSignal {
            signal_seq,
            name_id,
            match_key_digest: key,
            arrived_at: at(second),
        }
    }

    fn wait(step_seq: i32, kind: OpenWaitKind, members: &[(i32, Option<Uuid>)]) -> OpenSignalWait {
        OpenSignalWait {
            step_seq,
            kind,
            due_at: None,
            signal_members: members
                .iter()
                .map(|&(name_id, match_key_digest)| SignalMember {
                    name_id,
                    match_key_digest,
                })
                .collect(),
            work_members: vec![1],
            change_targets: vec![],
        }
    }

    #[test]
    fn signals_go_oldest_first_to_waits_in_step_order_and_each_wait_takes_one() {
        let waits = vec![
            wait(5, OpenWaitKind::GraphSignalWait, &[(7, None)]),
            wait(3, OpenWaitKind::GraphSignalWait, &[(7, None)]),
        ];
        let signals = vec![
            signal(12, 7, None, 2),
            signal(10, 7, None, 1),
            signal(14, 7, None, 3),
        ];
        let matched = match_signals(&waits, &signals, &[]);
        assert_eq!(matched, BTreeMap::from([(10, 3), (12, 5)]));
    }

    /// The waits choose in step order, each its oldest signal. The signals could
    /// choose instead, oldest first, each its first free wait. The pairs are the
    /// same, because every wait ranks the signals alike and every signal ranks
    /// the waits alike.
    #[test]
    fn two_waits_with_one_common_name_take_the_pairs_that_the_signals_would_take() {
        let (common, only_first) = (7, 8);
        let waits = vec![
            wait(
                3,
                OpenWaitKind::GraphSignalWait,
                &[(common, None), (only_first, None)],
            ),
            wait(5, OpenWaitKind::GraphSignalWait, &[(common, None)]),
        ];
        let common_last = [signal(1, only_first, None, 1), signal(2, common, None, 2)];
        assert_eq!(
            match_signals(&waits, &common_last, &[]),
            BTreeMap::from([(1, 3), (2, 5)])
        );
        let common_first = [signal(1, common, None, 1), signal(2, only_first, None, 2)];
        assert_eq!(
            match_signals(&waits, &common_first, &[]),
            BTreeMap::from([(1, 3)]),
            "the wait that accepts the second signal has the first one"
        );
    }

    #[test]
    fn a_match_key_reaches_only_the_same_key_and_no_key_reaches_only_no_key() {
        let key = Some(Uuid::from_u128(9));
        let waits = vec![
            wait(2, OpenWaitKind::GraphSignalWait, &[(7, key)]),
            wait(4, OpenWaitKind::GraphSignalWait, &[(7, None)]),
        ];
        let signals = vec![
            signal(1, 7, None, 1),
            signal(2, 7, key, 2),
            signal(3, 7, Some(Uuid::from_u128(8)), 3),
        ];
        let matched = match_signals(&waits, &signals, &[]);
        assert_eq!(matched, BTreeMap::from([(1, 4), (2, 2)]));
    }

    #[test]
    fn a_signal_that_arrived_at_or_after_the_due_time_is_not_matched() {
        let mut timed = wait(2, OpenWaitKind::GraphSignalWait, &[(7, None)]);
        timed.due_at = Some(at(5));
        let matched = match_signals(&[timed], &[signal(1, 7, None, 5)], &[]);
        assert!(matched.is_empty());
    }

    #[test]
    fn an_unconsumed_member_end_answers_a_wait_for_first_before_any_signal() {
        let waits = vec![wait(2, OpenWaitKind::WaitFirst, &[(7, None)])];
        let items = [WaitInboxItem::StepEnded { step_seq: 1 }];
        assert!(match_signals(&waits, &[signal(1, 7, None, 1)], &items).is_empty());
        let other_items = [WaitInboxItem::StepEnded { step_seq: 9 }];
        assert_eq!(
            match_signals(&waits, &[signal(1, 7, None, 1)], &other_items),
            BTreeMap::from([(1, 2)])
        );
    }

    #[test]
    fn a_wait_for_all_is_answered_first_only_when_member_items_reach_its_remaining_members() {
        let mut all = wait(
            2,
            OpenWaitKind::WaitAll {
                remaining_members: 2,
            },
            &[(7, None)],
        );
        all.work_members = vec![1, 3];
        let one_item = [WaitInboxItem::StepEnded { step_seq: 1 }];
        assert_eq!(
            match_signals(
                std::slice::from_ref(&all),
                &[signal(1, 7, None, 1)],
                &one_item
            ),
            BTreeMap::from([(1, 2)])
        );
        let both_items = [
            WaitInboxItem::StepEnded { step_seq: 1 },
            WaitInboxItem::StepEnded { step_seq: 3 },
        ];
        assert!(match_signals(&[all], &[signal(1, 7, None, 1)], &both_items).is_empty());
    }

    #[test]
    fn a_member_end_that_comes_after_the_signal_of_a_wait_leaves_the_wait_to_the_signal() {
        let waits = [wait(2, OpenWaitKind::WaitFirst, &[(7, None)])];
        let (first, second) = (signal(1, 7, None, 1), signal(2, 7, None, 3));
        let signal_first = [
            WaitInboxItem::SignalArrived { signal_seq: 1 },
            WaitInboxItem::StepEnded { step_seq: 1 },
        ];
        assert_eq!(
            match_signals(&waits, &[first, second], &signal_first),
            BTreeMap::from([(1, 2)]),
            "the second signal alone stays buffered"
        );
        let end_first = [
            WaitInboxItem::StepEnded { step_seq: 1 },
            WaitInboxItem::SignalArrived { signal_seq: 1 },
        ];
        assert!(match_signals(&waits, &[first, second], &end_first).is_empty());
    }

    #[test]
    fn a_wait_takes_its_oldest_signal_when_a_younger_one_has_the_first_item() {
        let open = wait(2, OpenWaitKind::WaitFirst, &[(7, None)]);
        let (buffered, younger) = (signal(1, 7, None, 1), signal(2, 7, None, 3));
        let items = [
            WaitInboxItem::SignalArrived { signal_seq: 2 },
            WaitInboxItem::StepEnded { step_seq: 1 },
        ];
        assert_eq!(
            open.first_answer(&[younger, buffered], &items),
            FirstAnswer::Signal(buffered)
        );
    }

    #[test]
    fn the_end_of_a_step_reaches_each_member_that_names_it_and_a_change_reaches_one_member() {
        let other_run = Uuid::from_u128(40);
        let mut all = wait(
            2,
            OpenWaitKind::WaitAll {
                remaining_members: 2,
            },
            &[(7, None)],
        );
        let arrived = signal(1, 7, None, 1);
        all.work_members = vec![1, 1];
        let end = [WaitInboxItem::StepEnded { step_seq: 1 }];
        assert_eq!(all.first_answer(&[arrived], &end), FirstAnswer::Members);

        all.work_members = vec![1];
        all.change_targets = vec![other_run];
        let change = WaitInboxItem::RunChanged {
            other_run_id: other_run,
        };
        assert_eq!(
            all.first_answer(&[arrived], &[change, change]),
            FirstAnswer::Signal(arrived),
            "two changes of one run reach its one member"
        );
        assert_eq!(
            all.first_answer(&[arrived], &[change, end[0]]),
            FirstAnswer::Members
        );
    }

    #[test]
    fn a_wait_with_no_signal_and_too_few_items_has_no_answer_yet() {
        let open = wait(2, OpenWaitKind::WaitFirst, &[(7, None)]);
        let items = [
            WaitInboxItem::Command,
            WaitInboxItem::SignalArrived { signal_seq: 1 },
        ];
        assert_eq!(
            open.first_answer(&[signal(1, 8, None, 1)], &items),
            FirstAnswer::NoAnswerYet
        );
    }

    /// The name that the wait of the arrival test takes, and one that it does not take.
    const ITS_NAME: i32 = 7;
    const OTHER_NAME: i32 = 8;
    /// The other run of the arrival test.
    const OTHER_RUN: Uuid = Uuid::from_u128(40);
    /// The longest sequences of arrivals before and after the signal. Three
    /// arrivals reach every member of the widest wait of the test; longer
    /// sequences only repeat them.
    const ARRIVALS_BEFORE: usize = 3;
    const ARRIVALS_AFTER: usize = 2;

    /// What can arrive for the run of an open wait.
    #[derive(Debug, Clone, Copy)]
    enum Arrival {
        FirstStepEnd,
        SecondStepEnd,
        OtherRunChange,
        ItsSignal,
        OtherSignal,
    }

    const ARRIVALS: &[Arrival] = &[
        Arrival::FirstStepEnd,
        Arrival::SecondStepEnd,
        Arrival::OtherRunChange,
        Arrival::ItsSignal,
        Arrival::OtherSignal,
    ];

    /// Every sequence of at most `longest` arrivals.
    fn sequences(longest: usize) -> Vec<Vec<Arrival>> {
        let mut all: Vec<Vec<Arrival>> = vec![Vec::new()];
        let mut of_last_length = all.clone();
        for _length in 0..longest {
            of_last_length = of_last_length
                .iter()
                .flat_map(|sequence| {
                    ARRIVALS
                        .iter()
                        .map(move |arrival| [sequence.as_slice(), &[*arrival]].concat())
                })
                .collect();
            all.extend(of_last_length.iter().cloned());
        }
        all
    }

    /// The unconsumed signals and inbox items of a run, in the order in which they arrived.
    #[derive(Debug, Clone, Default)]
    struct Arrived {
        signals: Vec<UnconsumedSignal>,
        items: Vec<WaitInboxItem>,
    }

    impl Arrived {
        fn add(&mut self, arrival: Arrival) {
            let item = match arrival {
                Arrival::FirstStepEnd => WaitInboxItem::StepEnded { step_seq: 1 },
                Arrival::SecondStepEnd => WaitInboxItem::StepEnded { step_seq: 2 },
                Arrival::OtherRunChange => WaitInboxItem::RunChanged {
                    other_run_id: OTHER_RUN,
                },
                Arrival::ItsSignal => self.add_signal(ITS_NAME),
                Arrival::OtherSignal => self.add_signal(OTHER_NAME),
            };
            self.items.push(item);
        }

        /// Adds a signal and gives its inbox item, which the caller adds.
        fn add_signal(&mut self, name_id: i32) -> WaitInboxItem {
            let signal_seq = i64::try_from(self.signals.len()).expect("a short sequence");
            self.signals.push(signal(signal_seq, name_id, None, 1));
            WaitInboxItem::SignalArrived { signal_seq }
        }
    }

    /// The sender of a signal and phase 1 give the same answer of a wait: what
    /// arrives between them changes nothing. So the wait takes each signal
    /// that its sender was told is delivered, and no signal takes the wait
    /// from the members that came before it.
    #[test]
    fn the_answer_of_a_wait_at_the_send_of_its_signal_stays_the_answer_whatever_arrives_later() {
        let kinds = [
            OpenWaitKind::WaitFirst,
            OpenWaitKind::WaitAll {
                remaining_members: 2,
            },
            OpenWaitKind::WaitAll {
                remaining_members: 3,
            },
        ];
        for kind in kinds {
            let mut open = wait(4, kind, &[(ITS_NAME, None)]);
            open.work_members = vec![1, 2];
            open.change_targets = vec![OTHER_RUN];
            for before in sequences(ARRIVALS_BEFORE) {
                let mut arrived = Arrived::default();
                for arrival in &before {
                    arrived.add(*arrival);
                }
                let its_item = arrived.add_signal(ITS_NAME);
                let at_the_send = open.first_answer(&arrived.signals, &arrived.items);
                arrived.items.push(its_item);
                for after in sequences(ARRIVALS_AFTER) {
                    let mut at_phase_one = arrived.clone();
                    for arrival in &after {
                        at_phase_one.add(*arrival);
                    }
                    assert_eq!(
                        open.first_answer(&at_phase_one.signals, &at_phase_one.items),
                        at_the_send,
                        "{kind:?}: {before:?}, then the signal, then {after:?}"
                    );
                }
            }
        }
    }

    /// The signals of a run whose items an earlier wake-up consumed, by name.
    const LEFT_BY_AN_EARLIER_WAKE_UP: &[&[i32]] = &[
        &[],
        &[ITS_NAME],
        &[OTHER_NAME],
        &[ITS_NAME, ITS_NAME],
        &[ITS_NAME, OTHER_NAME],
        &[OTHER_NAME, ITS_NAME],
    ];
    /// The longest sequences of arrivals before and after the opening of a wait.
    const ARRIVALS_BY_OPENING: usize = 2;

    /// The signals that phase 1 reads for `open`, whose members have the two
    /// names: the oldest one of each name.
    fn oldest_of_each_name(
        open: &OpenSignalWait,
        signals: &[UnconsumedSignal],
    ) -> Vec<UnconsumedSignal> {
        [ITS_NAME, OTHER_NAME]
            .iter()
            .filter_map(|name_id| {
                let of_name: Vec<UnconsumedSignal> = signals
                    .iter()
                    .filter(|signal| signal.name_id == *name_id)
                    .copied()
                    .collect();
                open.oldest_accepted(&of_name)
            })
            .collect()
    }

    /// The younger signals of a member do not change what comes first for a
    /// wait that stayed open at its opening, so phase 1 does not read them.
    #[test]
    fn the_oldest_signal_of_each_member_gives_the_same_first_answer_as_every_signal() {
        let kinds = [
            OpenWaitKind::WaitFirst,
            OpenWaitKind::WaitAll {
                remaining_members: 1,
            },
            OpenWaitKind::WaitAll {
                remaining_members: 3,
            },
        ];
        for kind in kinds {
            let mut open = wait(4, kind, &[(ITS_NAME, None), (OTHER_NAME, None)]);
            open.work_members = vec![1, 2];
            open.change_targets = vec![OTHER_RUN];
            for left in LEFT_BY_AN_EARLIER_WAKE_UP {
                for before in sequences(ARRIVALS_BY_OPENING) {
                    let mut arrived = Arrived::default();
                    for name_id in *left {
                        let _consumed_item = arrived.add_signal(*name_id);
                    }
                    for arrival in &before {
                        arrived.add(*arrival);
                    }
                    let without_changes: Vec<WaitInboxItem> = arrived
                        .items
                        .iter()
                        .filter(|item| !matches!(item, WaitInboxItem::RunChanged { .. }))
                        .copied()
                        .collect();
                    let at_the_opening = open.first_answer(&arrived.signals, &without_changes);
                    if matches!(at_the_opening, FirstAnswer::Signal(_)) {
                        // The wait takes this signal when it opens.
                        continue;
                    }
                    for after in sequences(ARRIVALS_BY_OPENING) {
                        let mut at_phase_one = arrived.clone();
                        for arrival in &after {
                            at_phase_one.add(*arrival);
                        }
                        let oldest = oldest_of_each_name(&open, &at_phase_one.signals);
                        assert_eq!(
                            open.first_answer(&oldest, &at_phase_one.items),
                            open.first_answer(&at_phase_one.signals, &at_phase_one.items),
                            "{kind:?}: {left:?} left, {before:?}, the opening, then {after:?}"
                        );
                    }
                }
            }
        }
    }
}
