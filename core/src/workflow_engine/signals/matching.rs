//! The matching of signals to open waits: one rule for the sender, the wake-up
//! and the move to ending.
//!
//! 1. Take the unconsumed signals of the run in `signal_seq` order.
//! 2. Give each signal to the first open wait that takes signals, in
//!    `step_seq` order, that accepts its name and match key, that no earlier
//!    signal of this matching took, and whose due time is absent or after the
//!    signal's arrival. An open wait takes no signal while an unconsumed inbox
//!    item answers it first.
//! 3. A signal that gets no wait stays buffered.
//!
//! The matching of a prefix of signals does not depend on later signals, so a
//! sender computes the answer of its own signal by matching it last.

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

use crate::broker::core_rows::{query_unnamed_in, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::db::{ParameterType, Row, Transaction, WorkDeadline};
use crate::workflow_engine::signals::target_run::WorkflowRunLeaves;

const MATCHING_INPUTS_STATEMENT: &str = "signals_read_matching_inputs";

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
    pub work_members: Vec<i32>,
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

/// One unconsumed inbox item that can answer a wait before a signal does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnconsumedInboxItem {
    /// A 'step ended' or 'child ended' item of a work member.
    MemberEnded { step_seq: i32 },
    /// A change item or a reply item of an other-run member.
    OtherRunChanged { other_run_id: Uuid },
}

impl OpenSignalWait {
    pub(crate) fn accepts(&self, signal: &UnconsumedSignal) -> bool {
        let in_time = self.due_at.is_none_or(|due| signal.arrived_at < due);
        in_time
            && self.signal_members.iter().any(|member| {
                member.name_id == signal.name_id
                    && member.match_key_digest == signal.match_key_digest
            })
    }

    /// The items of this wait's members among `items`.
    fn member_item_count(&self, items: &[UnconsumedInboxItem]) -> usize {
        items
            .iter()
            .filter(|item| match item {
                UnconsumedInboxItem::MemberEnded { step_seq } => {
                    self.work_members.contains(step_seq)
                }
                UnconsumedInboxItem::OtherRunChanged { other_run_id } => {
                    self.change_targets.contains(other_run_id)
                }
            })
            .count()
    }

    /// Whether an unconsumed inbox item answers this wait before any signal.
    pub(crate) fn answered_first(&self, items: &[UnconsumedInboxItem]) -> bool {
        match self.kind {
            OpenWaitKind::GraphSignalWait => false,
            OpenWaitKind::WaitFirst => self.member_item_count(items) > 0,
            OpenWaitKind::WaitAll { remaining_members } => {
                remaining_members > 0 && self.member_item_count(items) >= remaining_members
            }
        }
    }
}

/// Matches unconsumed signals (in any order) to open waits. Pure.
///
/// Returns the step number that each matched signal gets, by `signal_seq`.
pub(crate) fn match_signals(
    waits: &[OpenSignalWait],
    signals: &[UnconsumedSignal],
    items: &[UnconsumedInboxItem],
) -> BTreeMap<i64, i32> {
    let mut open: Vec<&OpenSignalWait> = waits
        .iter()
        .filter(|wait| !wait.answered_first(items))
        .collect();
    open.sort_by_key(|wait| wait.step_seq);
    let mut ordered: Vec<&UnconsumedSignal> = signals.iter().collect();
    ordered.sort_by_key(|signal| signal.signal_seq);
    let mut taken: BTreeSet<i32> = BTreeSet::new();
    let mut matched: BTreeMap<i64, i32> = BTreeMap::new();
    for signal in ordered {
        let receiver = open
            .iter()
            .find(|wait| !taken.contains(&wait.step_seq) && wait.accepts(signal));
        if let Some(wait) = receiver {
            taken.insert(wait.step_seq);
            matched.insert(signal.signal_seq, wait.step_seq);
        }
    }
    matched
}

/// The rows that the matching reads, from one statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MatchingInputs {
    pub waits: Vec<OpenSignalWait>,
    pub signals: Vec<UnconsumedSignal>,
    pub items: Vec<UnconsumedInboxItem>,
}

/// Reads, in one statement, the open waits that take signals, the unconsumed
/// signals, and (for a run whose open wait has members) its inbox items that
/// can answer a wait first. The caller holds the run's lock X.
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
        let source: i16 = value(row, "source")?;
        match source {
            1 => inputs.waits.push(decode_wait(row)?),
            2 => inputs.signals.push(decode_signal(row)?),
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
                NULL::uuid AS key_digest, NULL::uuid AS other_run_id \
         FROM horsies.horsies_workflow_run_open_waits ow \
         JOIN horsies.{steps} s \
           ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
          AND s.retention_class_id = $2 \
         WHERE ow.workflow_run_id = $1 AND ow.kind IN (6, 13, 14) \
           AND s.signal_name_ids IS NOT NULL \
         UNION ALL \
         SELECT 2::smallint, sg.signal_seq, NULL, sg.arrived_at, NULL, NULL, NULL, NULL, NULL, \
                sg.signal_name_id, sg.match_key_digest, NULL \
         FROM horsies.{signals} sg \
         WHERE sg.workflow_run_id = $1 AND sg.retention_class_id = $2 \
           AND sg.consumed_by_step_seq IS NULL \
         UNION ALL \
         SELECT 3::smallint, i.seq, i.kind, NULL, NULL, NULL, NULL, NULL, NULL, i.step_seq, NULL, \
                i.other_run_id \
         FROM horsies.horsies_workflow_run_inbox i \
         WHERE i.workflow_run_id = $1 AND i.kind IN (1, 3, 5, 6) \
           AND EXISTS (SELECT 1 FROM horsies.horsies_workflow_run_open_waits w \
                       WHERE w.workflow_run_id = $1 AND w.kind IN (13, 14))",
        steps = leaves.steps,
        signals = leaves.signals,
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
    let seq: i64 = value(row, "seq")?;
    let kind_code: i16 = value(row, "kind")?;
    let remaining: Option<i32> = value(row, "remaining")?;
    let kind = open_wait_kind(MATCHING_INPUTS_STATEMENT, kind_code, remaining)?;
    let name_ids: Vec<i32> = value(row, "name_ids")?;
    let key_digests: Option<Vec<Option<Uuid>>> = value(row, "key_digests")?;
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
        due_at: value(row, "at")?,
        signal_members,
        work_members: value::<Option<Vec<i32>>>(row, "members")?.unwrap_or_default(),
        change_targets: value::<Option<Vec<Uuid>>>(row, "targets")?.unwrap_or_default(),
    })
}

fn decode_signal(row: &Row) -> Result<UnconsumedSignal, RowDecodeError> {
    Ok(UnconsumedSignal {
        signal_seq: value(row, "seq")?,
        name_id: value(row, "name_id")?,
        match_key_digest: value(row, "key_digest")?,
        arrived_at: value(row, "at")?,
    })
}

fn decode_item(row: &Row) -> Result<UnconsumedInboxItem, RowDecodeError> {
    let kind: i16 = value(row, "kind")?;
    let step_seq: Option<i32> = value(row, "name_id")?;
    let other_run_id: Option<Uuid> = value(row, "other_run_id")?;
    match (kind, step_seq, other_run_id) {
        (1 | 3, Some(step_seq), _) => Ok(UnconsumedInboxItem::MemberEnded { step_seq }),
        (5 | 6, _, Some(other_run_id)) => Ok(UnconsumedInboxItem::OtherRunChanged { other_run_id }),
        (other, _, _) => Err(shape(format!(
            "inbox item kind {other} lacks its member column"
        ))),
    }
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: MATCHING_INPUTS_STATEMENT,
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
        let items = [UnconsumedInboxItem::MemberEnded { step_seq: 1 }];
        assert!(match_signals(&waits, &[signal(1, 7, None, 1)], &items).is_empty());
        let other_items = [UnconsumedInboxItem::MemberEnded { step_seq: 9 }];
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
        let one_item = [UnconsumedInboxItem::MemberEnded { step_seq: 1 }];
        assert_eq!(
            match_signals(
                std::slice::from_ref(&all),
                &[signal(1, 7, None, 1)],
                &one_item
            ),
            BTreeMap::from([(1, 2)])
        );
        let both_items = [
            UnconsumedInboxItem::MemberEnded { step_seq: 1 },
            UnconsumedInboxItem::MemberEnded { step_seq: 3 },
        ];
        assert!(match_signals(&[all], &[signal(1, 7, None, 1)], &both_items).is_empty());
    }
}
