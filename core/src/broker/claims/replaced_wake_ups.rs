//! The stored fact of the wake-ups that a claimed wake-up replaces: the
//! records of the run's last begun wake-ups, newest first, read before the
//! begin.
//!
//! The fresh-process rule of a wake-up lost in a reused child (seat end 16)
//! is its record: any worker that begins the next wake-up of the run reads
//! it, so the rule holds after a restart of the worker that saw the loss,
//! as the stored seat ends of replaced attempts do for task runs. The probe
//! walks back over the worker losses (seat end 10) at most
//! [`FRESH_RULE_PROBE_DEPTH`] records (`fresh_rule_walk`).
//!
//! - Inputs: the claimed wake-ups (their runs and retention classes).
//! - Outcome: per run whose row it read, its [`ReplacedWakeUp`].
//! - Effects: reads only (one retention class read, one statement per pair
//!   of leaves); it takes no lock and writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use uuid::Uuid;

use super::fresh_rule_walk::{walk_back, FreshRuleWalk, OlderRows, FRESH_RULE_PROBE_DEPTH};
use super::{
    is_undefined_table, load_retention_classes_on, retention_leaf_name, RetentionClassMeta,
    LOAD_RETENTION_CLASSES,
};
use crate::broker::core_rows::{checkout_batch, query_unnamed_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::catalog::SeatEndCode;
use crate::db::{CorePool, ParameterType, PooledConnection, WorkDeadline};

/// The name of the probe statement in logs and decode errors.
const PROBE_STATEMENT: &str = "claims_read_replaced_wake_ups_leaf";

/// The wake-ups that a claimed wake-up replaces, as the records of the
/// run's last begun wake-ups store them, walked back over the worker losses
/// (seat end 10), newest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacedWakeUp {
    /// The run has begun no wake-up before.
    FirstWakeUp,
    /// The newest record of the run that is not a worker loss holds
    /// `seat_end`.
    Ended { seat_end: SeatEndCode },
    /// Every record of the run is a worker loss: none gives a verdict on a
    /// child process.
    OnlyWorkerLosses,
    /// The probe read [`FRESH_RULE_PROBE_DEPTH`] records, all worker
    /// losses, and older records may remain: the rule fails closed.
    ProbeBoundReached,
    /// The last begun wake-up of the run has no record: it still runs (a
    /// repeated begin of this claim), or its end was never recorded (the
    /// begin records it with seat end 15).
    NoRecord,
}

impl ReplacedWakeUp {
    /// Whether the next wake-up runs alone in a fresh isolated child as a
    /// fresh-process confirmation: the walk found a wake-up lost in a
    /// reused child process that held only it (seat end 16), or it reached
    /// its bound with worker losses only. Pure.
    pub fn needs_fresh_process_confirmation(self) -> bool {
        match self {
            Self::FirstWakeUp | Self::OnlyWorkerLosses | Self::NoRecord => false,
            Self::Ended { seat_end } => seat_end == SeatEndCode::LostInReusedChildProcess,
            Self::ProbeBoundReached => true,
        }
    }

    /// The replaced wake-ups of `workflow_run_id`, from the generation of
    /// its last begun wake-up and the records that the probe read at or
    /// below it, newest first: their generations and their seat ends
    /// (`None`: no record).
    ///
    /// # Panics
    ///
    /// When the stored facts break their invariants, a defect: a record
    /// with no begun wake-up, more records than the bound, an empty
    /// aggregate, or a seat end outside the CHECK of the wake-up records.
    fn of_probe(
        workflow_run_id: Uuid,
        last_generation: Option<i64>,
        generations: Option<Vec<i64>>,
        seat_ends: Option<Vec<i16>>,
    ) -> Self {
        let records = probed_records(workflow_run_id, generations, seat_ends);
        match (last_generation, records) {
            (None, None) => Self::FirstWakeUp,
            (None, Some(records)) => panic!(
                "workflow run {workflow_run_id} has no begun wake-up and wake-up records \
                 {records:?}"
            ),
            (Some(_), None) => Self::NoRecord,
            (Some(last), Some(records)) => match records.first() {
                Some((newest, _)) if *newest == last => Self::walked(workflow_run_id, &records),
                Some(_) => Self::NoRecord,
                None => panic!(
                    "the probe of the wake-up records of workflow run {workflow_run_id} gave an \
                     empty aggregate, which no row gives"
                ),
            },
        }
    }

    /// The walk back over `records` of `workflow_run_id`, newest first,
    /// whose newest is the record of its last begun wake-up.
    ///
    /// # Panics
    ///
    /// As [`Self::of_probe`].
    fn walked(workflow_run_id: Uuid, records: &[(i64, i16)]) -> Self {
        let depth = usize::try_from(FRESH_RULE_PROBE_DEPTH).unwrap_or(usize::MAX);
        let older = match records.len().cmp(&depth) {
            std::cmp::Ordering::Less => OlderRows::NoneLeft,
            std::cmp::Ordering::Equal => OlderRows::MayRemain,
            std::cmp::Ordering::Greater => panic!(
                "the probe of workflow run {workflow_run_id} read {} wake-up records, over its \
                 bound {FRESH_RULE_PROBE_DEPTH}",
                records.len()
            ),
        };
        let seat_ends: Vec<SeatEndCode> = records
            .iter()
            .map(
                |(generation, code)| match SeatEndCode::from_db_code(*code) {
                    Some(seat_end) => seat_end,
                    None => panic!(
                        "the wake-up record of generation {generation} of workflow run \
                     {workflow_run_id} has seat end {code}, outside its CHECK"
                    ),
                },
            )
            .collect();
        match walk_back(&seat_ends, older) {
            FreshRuleWalk::Decided { seat_end } => Self::Ended { seat_end },
            FreshRuleWalk::OnlyWorkerLosses => Self::OnlyWorkerLosses,
            FreshRuleWalk::BoundReached => Self::ProbeBoundReached,
        }
    }
}

/// The records of the probe of `workflow_run_id`: each generation with its
/// stored seat end, newest first (`None`: no record).
///
/// # Panics
///
/// When the two aggregates of one probe disagree, a defect of the probe
/// statement: both come from the same rows.
fn probed_records(
    workflow_run_id: Uuid,
    generations: Option<Vec<i64>>,
    seat_ends: Option<Vec<i16>>,
) -> Option<Vec<(i64, i16)>> {
    match (generations, seat_ends) {
        (None, None) => None,
        (Some(generations), Some(seat_ends)) if generations.len() == seat_ends.len() => {
            Some(generations.into_iter().zip(seat_ends).collect())
        }
        (generations, seat_ends) => panic!(
            "the probe of the wake-up records of workflow run {workflow_run_id} gave \
             generations {generations:?} and seat ends {seat_ends:?}, which come from the same \
             rows"
        ),
    }
}

/// The key of the probe of one claimed wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplacedWakeUpKey {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
}

/// What the probe of the claimed wake-ups read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplacedWakeUpRead {
    /// The replaced wake-up of each run whose row the probe read. A run of a
    /// missing leaf (`42P01`) or with no row has no entry: its begin finds
    /// no run and answers so.
    pub found: HashMap<Uuid, ReplacedWakeUp>,
}

/// The two leaves that the probe of one retention class and period names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ProbeLeaf {
    retention_class_id: i16,
    runs: String,
    wake_ups: String,
}

/// Reads, for each claimed wake-up of `keys`, the records of the run's last
/// begun wake-ups: one statement per pair of leaves (the workflow runs leaf
/// by `id = ANY`, the wake-up records leaf by a backward range of its
/// primary key, at most [`FRESH_RULE_PROBE_DEPTH`] records, once per run,
/// with no sort). Reads only; takes no lock.
///
/// Errors: the checkout, the retention class read or a probe statement
/// failed ([`BrokerError`]); nothing was written. A retention class that is
/// not registered is a [`BrokerError::HistoryReadContract`].
///
/// # Panics
///
/// As [`ReplacedWakeUp`] when a stored record breaks its invariants.
pub async fn read_replaced_wake_ups(
    pool: &CorePool,
    log: StatementLog,
    keys: &[ReplacedWakeUpKey],
) -> Result<ReplacedWakeUpRead, BrokerError> {
    let mut read = ReplacedWakeUpRead::default();
    if keys.is_empty() {
        return Ok(read);
    }
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_RETENTION_CLASSES, deadline).await?;
    let classes: Vec<i16> = keys
        .iter()
        .map(|key| key.retention_class_id)
        .collect::<BTreeSet<i16>>()
        .into_iter()
        .collect();
    let class_meta = load_retention_classes_on(&mut conn, log, &classes, deadline).await?;
    for (leaf, group) in keys_by_leaf(keys, &class_meta)? {
        probe_leaf(&mut conn, log, &leaf, &group, deadline, &mut read).await?;
    }
    Ok(read)
}

/// `keys` grouped by the leaves of their runs. Pure.
fn keys_by_leaf(
    keys: &[ReplacedWakeUpKey],
    class_meta: &HashMap<i16, RetentionClassMeta>,
) -> Result<BTreeMap<ProbeLeaf, Vec<Uuid>>, BrokerError> {
    let mut by_leaf: BTreeMap<ProbeLeaf, Vec<Uuid>> = BTreeMap::new();
    for key in keys {
        let (run, class) = (key.workflow_run_id, key.retention_class_id);
        let meta = class_meta.get(&class).copied().ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "retention_class_id {class} of workflow run {run} is not registered in \
                 horsies_retention_classes"
            ))
        })?;
        let leaf = ProbeLeaf {
            retention_class_id: class,
            runs: retention_leaf_name("horsies_workflow_runs", run, class, meta)?,
            wake_ups: retention_leaf_name("horsies_workflow_run_wake_ups", run, class, meta)?,
        };
        by_leaf.entry(leaf).or_default().push(run);
    }
    Ok(by_leaf)
}

/// Probes the runs `runs` of one `leaf` into `read`.
async fn probe_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf: &ProbeLeaf,
    runs: &[Uuid],
    deadline: WorkDeadline,
    read: &mut ReplacedWakeUpRead,
) -> Result<(), BrokerError> {
    let sql = format!(
        "SELECT r.id, r.wake_up_generation, p.generations, p.seat_ends \
         FROM horsies.{runs_leaf} r \
         LEFT JOIN LATERAL ( \
             SELECT array_agg(w.wake_up_generation ORDER BY w.wake_up_generation DESC) \
                        AS generations, \
                    array_agg(w.ended_how ORDER BY w.wake_up_generation DESC) AS seat_ends \
             FROM (SELECT w.wake_up_generation, w.ended_how FROM horsies.{wake_ups_leaf} w \
                   WHERE w.workflow_run_id = r.id AND w.retention_class_id = $2 \
                     AND w.wake_up_generation <= r.wake_up_generation \
                   ORDER BY w.wake_up_generation DESC LIMIT $3) w \
         ) p ON true \
         WHERE r.id = ANY($1::uuid[]) \
           AND r.retention_class_id = $2",
        runs_leaf = leaf.runs,
        wake_ups_leaf = leaf.wake_ups,
    );
    let ids: Vec<Uuid> = runs.to_vec();
    let result = query_unnamed_on(
        conn,
        log,
        PROBE_STATEMENT,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int2,
        ],
        &[&ids, &leaf.retention_class_id, &FRESH_RULE_PROBE_DEPTH],
        deadline,
    )
    .await;
    let rows = match result {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => return Ok(()),
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    for row in &rows {
        let run: Uuid = decoded(row, "id")?;
        let last_generation: Option<i64> = decoded(row, "wake_up_generation")?;
        let generations: Option<Vec<i64>> = decoded(row, "generations")?;
        let seat_ends: Option<Vec<i16>> = decoded(row, "seat_ends")?;
        let replaced = ReplacedWakeUp::of_probe(run, last_generation, generations, seat_ends);
        let _earlier = read.found.insert(run, replaced);
    }
    Ok(())
}

/// The column `column` of a probe row.
fn decoded<'a, T>(row: &'a crate::db::Row, column: &'static str) -> Result<T, BrokerError>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(column).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement: PROBE_STATEMENT,
            column,
            cause,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: Uuid = Uuid::from_u128(7);

    fn probe(last: Option<i64>, records: &[(i64, i16)]) -> ReplacedWakeUp {
        let (generations, seat_ends) = match records.is_empty() {
            true => (None, None),
            false => (
                Some(records.iter().map(|(generation, _)| *generation).collect()),
                Some(records.iter().map(|(_, code)| *code).collect()),
            ),
        };
        ReplacedWakeUp::of_probe(RUN, last, generations, seat_ends)
    }

    #[test]
    fn a_run_with_no_begun_wake_up_is_at_its_first_wake_up() {
        assert_eq!(probe(None, &[]), ReplacedWakeUp::FirstWakeUp);
    }

    #[test]
    fn a_last_begun_wake_up_with_no_record_has_no_record() {
        assert_eq!(probe(Some(40), &[]), ReplacedWakeUp::NoRecord);
        assert_eq!(probe(Some(40), &[(30, 16)]), ReplacedWakeUp::NoRecord);
    }

    #[test]
    fn the_walk_passes_the_worker_losses_to_the_record_that_decides() {
        let behind = probe(Some(40), &[(40, 10), (35, 10), (30, 16)]);
        assert_eq!(
            behind,
            ReplacedWakeUp::Ended {
                seat_end: SeatEndCode::LostInReusedChildProcess
            }
        );
        assert!(behind.needs_fresh_process_confirmation());
        let settled = probe(Some(40), &[(40, 10), (35, 8), (30, 16)]);
        assert!(!settled.needs_fresh_process_confirmation());
    }

    #[test]
    fn worker_losses_under_the_bound_give_no_verdict_and_at_the_bound_fail_closed() {
        let under = probe(Some(40), &[(40, 10), (35, 10)]);
        assert_eq!(under, ReplacedWakeUp::OnlyWorkerLosses);
        assert!(!under.needs_fresh_process_confirmation());
        let full: Vec<(i64, i16)> = (0..FRESH_RULE_PROBE_DEPTH)
            .map(|back| (40 - i64::from(back), 10))
            .collect();
        let at_the_bound = probe(Some(40), &full);
        assert_eq!(at_the_bound, ReplacedWakeUp::ProbeBoundReached);
        assert!(at_the_bound.needs_fresh_process_confirmation());
    }

    #[test]
    #[should_panic(expected = "has no begun wake-up and wake-up records")]
    fn a_record_with_no_begun_wake_up_fails_loud() {
        let _replaced = probe(None, &[(30, 1)]);
    }

    #[test]
    #[should_panic(expected = "has seat end 99, outside its CHECK")]
    fn a_record_with_a_seat_end_outside_its_check_fails_loud() {
        let _replaced = probe(Some(30), &[(30, 99)]);
    }
}
