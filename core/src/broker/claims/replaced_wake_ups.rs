//! The stored fact of the wake-up that a claimed wake-up replaces: the
//! record of the run's last begun wake-up, read before the begin.
//!
//! The fresh-process rule of a wake-up lost in a reused child (seat end 16)
//! is that record: any worker that begins the next wake-up of the run reads
//! it, so the rule holds after a restart of the worker that saw the loss,
//! as the stored seat end of a replaced attempt does for task runs.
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

/// The wake-up that a claimed wake-up replaces, as the record of the run's
/// last begun wake-up stores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacedWakeUp {
    /// The run has begun no wake-up before.
    FirstWakeUp,
    /// The last begun wake-up of the run ended on its seat with `seat_end`.
    Ended { seat_end: SeatEndCode },
    /// The last begun wake-up of the run has no record: it still runs (a
    /// repeated begin of this claim), or its end was never recorded (the
    /// begin records it with seat end 15).
    NoRecord,
}

impl ReplacedWakeUp {
    /// Whether the replaced wake-up was lost in a reused child process that
    /// held only it (seat end 16): the next wake-up is its fresh-process
    /// confirmation and runs alone in a fresh isolated child. Pure.
    pub fn was_lost_in_a_reused_child(self) -> bool {
        match self {
            Self::FirstWakeUp | Self::NoRecord => false,
            Self::Ended { seat_end } => seat_end == SeatEndCode::LostInReusedChildProcess,
        }
    }

    /// The replaced wake-up of `workflow_run_id`, from the generation of its
    /// last begun wake-up and the seat end of the record of that generation
    /// (`None`: no record).
    ///
    /// # Panics
    ///
    /// When the stored facts break their invariants, a defect: a record
    /// with no begun wake-up, or a seat end outside the CHECK of the
    /// wake-up records.
    fn of_probe(
        workflow_run_id: Uuid,
        last_generation: Option<i64>,
        ended_how: Option<i16>,
    ) -> Self {
        match (last_generation, ended_how) {
            (None, None) => Self::FirstWakeUp,
            (None, Some(code)) => panic!(
                "workflow run {workflow_run_id} has no begun wake-up and a wake-up record with \
                 seat end {code}"
            ),
            (Some(_), None) => Self::NoRecord,
            (Some(generation), Some(code)) => match SeatEndCode::from_db_code(code) {
                Some(seat_end) => Self::Ended { seat_end },
                None => panic!(
                    "the wake-up record of generation {generation} of workflow run \
                     {workflow_run_id} has seat end {code}, outside its CHECK"
                ),
            },
        }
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

/// Reads, for each claimed wake-up of `keys`, the record of the run's last
/// begun wake-up: one statement per pair of leaves (the workflow runs leaf
/// by `id = ANY`, the wake-up records leaf by its whole primary key, once
/// per run). Reads only; takes no lock.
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
        "SELECT r.id, r.wake_up_generation, w.ended_how \
         FROM horsies.{runs_leaf} r \
         LEFT JOIN horsies.{wake_ups_leaf} w ON w.workflow_run_id = r.id \
             AND w.wake_up_generation = r.wake_up_generation \
             AND w.retention_class_id = $2 \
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
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&ids, &leaf.retention_class_id],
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
        let ended_how: Option<i16> = decoded(row, "ended_how")?;
        let replaced = ReplacedWakeUp::of_probe(run, last_generation, ended_how);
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
