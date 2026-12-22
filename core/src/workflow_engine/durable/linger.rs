//! The linger of a durable wake-up: a wake-up whose body suspends at an
//! awaited step keeps its claim and its seat, for up to its linger time,
//! while every awaited step's entry is claimed, begun, or waiting and due.
//! It holds no database connection while it lingers. The end of an awaited
//! step arms the claimed wake-up entry, which owes a notice on the entry's
//! route; the worker routes that notice to the seat that holds the wake-up,
//! and the seat runs the engine again in the same wake-up. A lost notice
//! costs at most the linger time: the suspend at its end tests the inbox.
//!
//! A due waiting entry lingers because a worker with a free seat of the
//! step's mode claims it at the doorbell of its send. The worker decides
//! the rest: when the claim of the step's route finds no free seat in its
//! budget, the worker sends `suspend_linger_now` to the wake-ups on the
//! seats of that budget, so a lingering wake-up never holds the seat that
//! its own step needs. A lost signal costs at most the linger time.
//!
//! At a suspend, the engine reads one statement ([`read_linger`]):
//! - the inbox of the run holds an item: an awaited end (or a signal, or a
//!   command) arrived; the wake-up goes on at once, as a wake-up whose last
//!   transaction finds new inbox items does;
//! - every open awaited step is a queued task step whose entry is claimed,
//!   begun, stop-requested, or waiting and due: the wake-up keeps its claim
//!   and lingers;
//! - otherwise (an entry that waits for a later due time, is parked, waits
//!   for a limit place or arrives when due; an awaited step with no entry:
//!   a child, a sleep, an inline retry; a wait with no step member): the
//!   wake-up suspends.
//!
//! The host opens the window ([`LingerWindow`]) only while the wake-up's
//! time slice has time left and its linger time is above zero, so the
//! wake-up's time limit stays above its time slice and its linger time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Instant;

use crate::broker::claims::is_undefined_table;
use crate::broker::core_rows::{checkout_batch, query_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::core::lifecycle::AttemptQueueState;
use crate::db::{CorePool, ParameterType, Row, TypedStatement};
use crate::workflow_engine::durable::{DurableStepKind, DurableStepState};
use crate::workflow_engine::wake_up::BegunWakeUp;

/// Until when the host lets a turn of a wake-up linger at its suspend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LingerWindow {
    /// The linger time of the wake-up is above zero, and its time slice ends at
    /// this time: a suspend before it, at awaited steps in flight, keeps the
    /// claim. The engine compares the time at the suspend, and not at the start of
    /// the body: a long step of the body, or the wait for work that it left, can
    /// take the rest of the slice.
    OpenUntil(Instant),
    /// The linger time is zero: every suspend commits.
    Closed,
}

impl LingerWindow {
    /// Whether a suspend at the time `now` may keep the claim. Pure.
    pub(crate) fn is_open_at(self, now: Instant) -> bool {
        match self {
            Self::OpenUntil(slice_ends_at) => now < slice_ends_at,
            Self::Closed => false,
        }
    }

    /// A window that is open for `time` from now.
    #[cfg(test)]
    pub(crate) fn open_for(time: std::time::Duration) -> Self {
        Self::OpenUntil(Instant::now() + time)
    }
}

/// What a wake-up that keeps its claim at a suspend waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LingerWait {
    /// Every awaited step's entry is claimed, begun, or waiting and due:
    /// the seat waits for the wake that the worker routes, up to the linger
    /// time.
    AwaitedInFlight,
    /// The inbox of the run holds an item: the seat runs the engine again
    /// at once.
    InboxHasItems,
}

/// The reading of the linger statement at a suspend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LingerReading {
    /// The wake-up keeps its claim, and waits for `LingerWait`.
    Linger(LingerWait),
    /// The wake-up suspends: its last transaction commits now.
    Suspend,
}

/// The statement name of the linger reading.
const READ_LINGER: &str = "durable_read_linger";

/// Statement used only for the checkout of a connection by name: the
/// reading itself names the steps leaf of the run.
static READ_LINGER_CHECKOUT: TypedStatement = TypedStatement::new(READ_LINGER, "SELECT 1", &[]);

/// The linger statement over the steps leaf `steps_leaf`. Parameters: the
/// run, its class, the step the body suspended at, the kinds whose members
/// are the awaited steps (the waits and stop steps), the started step
/// state, the queued task step kind, the entry states in flight, the
/// waiting entry state (in flight once due).
fn read_linger_sql(steps_leaf: &str) -> String {
    format!(
        "WITH waiter AS ( \
             SELECT kind, step_seq, wait_member_step_seqs FROM horsies.{steps_leaf} \
             WHERE workflow_run_id = $1 AND retention_class_id = $2 AND step_seq = $3), \
         awaited AS ( \
             SELECT member AS step_seq \
             FROM waiter CROSS JOIN LATERAL unnest(waiter.wait_member_step_seqs) AS member \
             WHERE waiter.kind = ANY ($4) \
             UNION ALL \
             SELECT step_seq FROM waiter WHERE NOT (waiter.kind = ANY ($4))), \
         open_awaited AS ( \
             SELECT s.kind, q.state AS entry_state, q.due_at \
             FROM awaited a \
             JOIN horsies.{steps_leaf} s ON s.workflow_run_id = $1 AND s.retention_class_id = $2 \
                                AND s.step_seq = a.step_seq \
             LEFT JOIN horsies.horsies_attempt_queue q ON q.task_run_id = s.task_run_id \
             WHERE s.state = $5) \
         SELECT EXISTS (SELECT 1 FROM horsies.horsies_workflow_run_inbox WHERE workflow_run_id = $1) \
                    AS has_inbox_items, \
                (SELECT count(*) FROM open_awaited) AS open_awaited, \
                (SELECT count(*) FROM open_awaited \
                 WHERE kind = $6 \
                   AND (entry_state = ANY ($7) \
                        OR (entry_state = $8 AND due_at <= horsies.horsies_now()))) AS in_flight"
    )
}

/// The step kinds whose members are the awaited steps of a suspend.
const MEMBER_KINDS: [DurableStepKind; 3] = [
    DurableStepKind::WaitFirst,
    DurableStepKind::WaitAll,
    DurableStepKind::StopSteps,
];

/// The entry states of an awaited step whose end may arrive while the
/// wake-up lingers. A waiting entry is in flight too once it is due
/// ([`DUE_WAITING_STATE`]): a worker with a free seat of its mode claims it
/// at the doorbell of its send.
const IN_FLIGHT_STATES: [AttemptQueueState; 3] = [
    AttemptQueueState::Claimed,
    AttemptQueueState::Begun,
    AttemptQueueState::StopRequested,
];

/// The entry state of an awaited step that is in flight once its due time
/// passed.
const DUE_WAITING_STATE: AttemptQueueState = AttemptQueueState::Waiting;

/// Reads, after the body of `begun` suspended at step `awaited_step_seq`,
/// whether the wake-up keeps its claim. One statement on one pooled
/// connection, which goes back to the pool before the wake-up lingers.
///
/// Errors: [`BrokerError`] of the checkout or the statement; nothing was
/// written. A steps leaf that does not exist reads as a suspend.
pub(super) async fn read_linger(
    pool: &CorePool,
    log: StatementLog,
    steps_leaf: &str,
    begun: &BegunWakeUp,
    awaited_step_seq: i32,
) -> Result<LingerReading, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &READ_LINGER_CHECKOUT, deadline).await?;
    let member_kinds: Vec<i16> = MEMBER_KINDS.iter().map(|kind| kind.to_db_code()).collect();
    let in_flight_states: Vec<i16> = IN_FLIGHT_STATES
        .iter()
        .map(|state| state.to_db_code())
        .collect();
    let started = DurableStepState::Started.to_db_code();
    let queued_task = DurableStepKind::QueuedTask.to_db_code();
    let due_waiting = DUE_WAITING_STATE.to_db_code();
    let rows = match query_unnamed_on(
        &mut conn,
        log,
        READ_LINGER,
        &read_linger_sql(steps_leaf),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int2Array,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2Array,
            ParameterType::Int2,
        ],
        &[
            &begun.workflow_run_id,
            &begun.retention_class_id,
            &awaited_step_seq,
            &member_kinds,
            &started,
            &queued_task,
            &in_flight_states,
            &due_waiting,
        ],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => return Ok(LingerReading::Suspend),
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    let Some(row) = rows.first() else {
        return Err(BrokerError::HistoryReadContract(format!(
            "the linger reading of workflow run {} returned no row",
            begun.workflow_run_id
        )));
    };
    reading_of_row(row)
}

/// The linger reading of the one row of the linger statement.
///
/// Errors: [`BrokerError::HistoryReadContract`] for a column that is not
/// readable.
fn reading_of_row(row: &Row) -> Result<LingerReading, BrokerError> {
    let read = |column: &'static str| -> Result<i64, BrokerError> {
        row.try_get(column).map_err(|cause| {
            BrokerError::HistoryReadContract(format!(
                "{READ_LINGER}: column {column} is not readable: {cause}"
            ))
        })
    };
    let has_inbox_items: bool = row.try_get("has_inbox_items").map_err(|cause| {
        BrokerError::HistoryReadContract(format!(
            "{READ_LINGER}: column has_inbox_items is not readable: {cause}"
        ))
    })?;
    Ok(linger_of(
        has_inbox_items,
        read("open_awaited")?,
        read("in_flight")?,
    ))
}

/// The linger reading of the statement's facts. Pure.
fn linger_of(has_inbox_items: bool, open_awaited: i64, in_flight: i64) -> LingerReading {
    match (
        has_inbox_items,
        open_awaited > 0 && in_flight == open_awaited,
    ) {
        (true, _) => LingerReading::Linger(LingerWait::InboxHasItems),
        (false, true) => LingerReading::Linger(LingerWait::AwaitedInFlight),
        (false, false) => LingerReading::Suspend,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An item in the inbox runs the engine again; awaited entries that are
    /// all in flight linger; any other mix, or no open awaited step,
    /// suspends.
    #[test]
    fn the_linger_reading_follows_the_inbox_and_the_awaited_entries() {
        assert_eq!(
            linger_of(true, 0, 0),
            LingerReading::Linger(LingerWait::InboxHasItems)
        );
        assert_eq!(
            linger_of(false, 2, 2),
            LingerReading::Linger(LingerWait::AwaitedInFlight)
        );
        assert_eq!(linger_of(false, 2, 1), LingerReading::Suspend);
        assert_eq!(linger_of(false, 0, 0), LingerReading::Suspend);
    }
}
