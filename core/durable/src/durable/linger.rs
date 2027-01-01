//! The linger of a durable wake-up: a wake-up whose body suspends at an
//! awaited step keeps its claim and its seat, for up to its linger time,
//! while everything that it awaits can answer in that time: a queued step or a
//! child run whose entry is claimed, begun, or waiting and due, and a signal.
//! It holds no database connection while it lingers. The end of an awaited
//! step or a signal arms the claimed wake-up entry, which owes a notice on the entry's
//! route; the worker routes that notice to the seat that holds the wake-up,
//! and the seat runs the engine again in the same wake-up. A lost notice
//! costs at most the linger time: the suspend at its end tests the inbox.
//!
//! A due waiting entry lingers because a worker with a free seat of the
//! step's mode claims it at the doorbell of its send. The worker decides
//! the rest: when the claim of the step's route finds no free seat in its
//! budget, the worker sends `suspend_linger_now` to the wake-ups on the
//! seats of that budget. It does the same for a due wake-up that finds no free
//! seat, so a lingering wake-up never holds the seat that its own step or its
//! child needs. A lost doorbell costs at most the linger time.
//!
//! What ends a linger, whichever comes first:
//! - a wake: an awaited end, a signal or a command arrived. The seat runs
//!   the engine again in the same wake-up;
//! - a suspend-now of the worker, a cancel, or a control channel that
//!   closed: the suspend commits at once;
//! - the linger time, or the time left before the wake-up's time limit: the
//!   suspend commits;
//! - the next due time of the run ([`NextDue`]): the suspend commits. Its
//!   release sends the notice of the run's route, and the claim takes the
//!   due run. The seat does not run the engine again by itself at that
//!   time: only the claim, which compares with the database clock, says
//!   that a time has come.
//!
//! At a suspend, the engine reads one statement ([`read_linger`]):
//! - the inbox of the run holds an item: an awaited end (or a signal, or a
//!   command) arrived; the wake-up goes on at once, as a wake-up whose last
//!   transaction finds new inbox items does;
//! - every open awaited step is in flight, and the wait has such a step or a
//!   signal member: the wake-up keeps its claim and lingers. In flight is a
//!   queued task step whose entry is claimed, begun, stop-requested, or waiting
//!   and due, and a child step whose run has a claimed wake-up or a waiting one
//!   that is due;
//! - otherwise (an entry that waits for a later due time, is parked, waits
//!   for a limit place or arrives when due; an awaited step with no entry:
//!   a sleep, an inline retry; a wait for other runs alone): the wake-up
//!   suspends.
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

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_postgres::types::FromSql;

use crate::durable::frontier::LeafNames;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::catalog::WakeUpQueueState;
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_store::broker::claims::is_undefined_table;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{checkout_batch, read_leaf_on, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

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
    #[cfg(any(test, feature = "test-support"))]
    pub fn open_for(time: Duration) -> Self {
        Self::OpenUntil(crate::host::running_body::wake_up_host::now_of_the_timers() + time)
    }
}

/// When the run is due by itself, seen at the suspend: the earliest of the
/// due time of the suspend (the `until` bound of its wait), the end window
/// of the run and its deadline. These are the times at which the release of
/// the suspend makes the run due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextDue {
    /// The run has no due time: only an end, a signal or a command wakes
    /// it.
    NoDueTime,
    /// The run is due in this time, by the database clock of the linger
    /// statement; zero when it is due already.
    DueIn(Duration),
}

impl NextDue {
    /// The due time `due_at` seen at the database time `db_now`. Pure.
    fn seen_at(db_now: DateTime<Utc>, due_at: Option<DateTime<Utc>>) -> Self {
        match due_at {
            None => Self::NoDueTime,
            // A time that has passed gives no standard duration: due already.
            Some(due_at) => Self::DueIn((due_at - db_now).to_std().unwrap_or(Duration::ZERO)),
        }
    }
}

/// What a wake-up that keeps its claim at a suspend waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LingerWait {
    /// Everything that the wait awaits can answer now: each awaited step is in
    /// flight, and a signal can always come. The seat waits for the wake that the worker routes, up to the linger
    /// time and never past the next due time of the run.
    AwaitedInFlight { next_due: NextDue },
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
pub(super) const READ_LINGER: &str = "durable_read_linger";

/// Statement used only for the checkout of a connection by name: the
/// reading itself names the steps leaf of the run.
static READ_LINGER_CHECKOUT: TypedStatement = TypedStatement::new(READ_LINGER, "SELECT 1", &[]);

/// The linger statement over the run leaf `run_leaf` and the steps leaf
/// `steps_leaf` of one run.
/// Parameters: the run, its class, the step the body suspended at, the kinds
/// whose members are the awaited steps (the waits and stop steps), the
/// started step state, the queued task step kind, the entry states in
/// flight, the waiting entry state (in flight once due), the due time of
/// the suspend, the child step kind, the claimed and the waiting state of a
/// wake-up entry.
///
/// The release of a suspend drops the deadline and the end window of a run
/// that is ending. This statement does not read the state of the run. A
/// command can set the run to ending while its body runs, but the same
/// transaction leaves an item in the inbox, and an item in the inbox wins
/// over every due time ([`linger_of`]).
///
/// An awaited step, its entry in the attempt queue and the wake-up entry of
/// its child run are each read by a whole primary key, in a subquery of its
/// own with `LIMIT 1`. At most one row has the key, so the limit changes no
/// result. The planner keeps such a subquery apart from the joins around it,
/// so each of the three reads is a condition on its index in every plan. A
/// join with `=` lets a plan that was made for a small queue read the whole
/// queue for each awaited step, and a connection keeps the plan of this
/// statement.
fn read_linger_sql(run_leaf: &str, steps_leaf: &str) -> String {
    format!(
        "WITH waiter AS ( \
             SELECT kind, step_seq, wait_member_step_seqs, signal_name_ids \
             FROM perennial.{steps_leaf} \
             WHERE workflow_run_id = $1 AND retention_class_id = $2 AND step_seq = $3), \
         awaited AS ( \
             SELECT member AS step_seq \
             FROM waiter CROSS JOIN LATERAL pg_catalog.unnest(waiter.wait_member_step_seqs) AS member \
             WHERE waiter.kind = ANY ($4) \
             UNION ALL \
             SELECT step_seq FROM waiter WHERE NOT (waiter.kind = ANY ($4))), \
         open_awaited AS ( \
             SELECT (s.kind = $6 \
                     AND (q.state = ANY ($7) \
                          OR (q.state = $8 AND q.due_at <= perennial.perennial_now()))) \
                 OR (s.kind = $10 \
                     AND (w.state = $11 \
                          OR (w.state = $12 AND w.due_at <= perennial.perennial_now()))) \
                    AS in_flight \
             FROM awaited a \
             CROSS JOIN LATERAL ( \
                 SELECT st.kind, st.task_run_id, st.child_workflow_run_id \
                 FROM perennial.{steps_leaf} st \
                 WHERE st.workflow_run_id = $1 AND st.retention_class_id = $2 \
                   AND st.step_seq = a.step_seq AND st.state = $5 \
                 LIMIT 1) s \
             LEFT JOIN LATERAL ( \
                 SELECT e.state, e.due_at FROM perennial.perennial_attempt_queue e \
                 WHERE e.task_run_id = s.task_run_id \
                 LIMIT 1) q ON true \
             LEFT JOIN LATERAL ( \
                 SELECT e.state, e.due_at FROM perennial.perennial_wake_up_queue e \
                 WHERE e.workflow_run_id = s.child_workflow_run_id \
                 LIMIT 1) w ON true) \
         SELECT EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1) \
                    AS has_inbox_items, \
                (SELECT count(*) FROM open_awaited) AS open_awaited, \
                (SELECT count(*) FROM open_awaited WHERE in_flight) AS in_flight, \
                coalesce((SELECT pg_catalog.cardinality(signal_name_ids) > 0 FROM waiter), false) \
                    AS awaits_a_signal, \
                perennial.perennial_now() AS db_now, \
                least($9, (SELECT least(deadline, end_window_ends_at) FROM perennial.{run_leaf} \
                           WHERE id = $1 AND retention_class_id = $2)) AS next_due_at"
    )
}

/// The step kinds whose members are the awaited steps of a suspend.
const MEMBER_KIND_CODES: &[i16] = &[
    DurableStepKind::WaitFirst.to_db_code(),
    DurableStepKind::WaitAll.to_db_code(),
    DurableStepKind::StopSteps.to_db_code(),
];

/// The entry states of an awaited step whose end may arrive while the
/// wake-up lingers. A waiting entry is in flight too once it is due
/// ([`DUE_WAITING_STATE`]): a worker with a free seat of its mode claims it
/// at the doorbell of its send.
const IN_FLIGHT_STATE_CODES: &[i16] = &[
    AttemptQueueState::Claimed.to_db_code(),
    AttemptQueueState::Begun.to_db_code(),
    AttemptQueueState::StopRequested.to_db_code(),
];

/// The entry state of an awaited step that is in flight once its due time
/// passed.
const DUE_WAITING_STATE: AttemptQueueState = AttemptQueueState::Waiting;

/// Reads, after the body of `begun` suspended at step `awaited_step_seq`
/// with the due time `suspend_due_at`, whether the wake-up keeps its claim,
/// and until when at most. One statement on one pooled connection, which
/// goes back to the pool before the wake-up lingers. The read runs at each
/// suspend, so the connection holds it prepared for the leaves of the run
/// ([`query_leaf_on`]).
///
/// Errors: [`BrokerError`] of the checkout or the statement; nothing was
/// written. A leaf that does not exist reads as a suspend.
pub(super) async fn read_linger(
    pool: &CorePool,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
    awaited_step_seq: i32,
    suspend_due_at: Option<DateTime<Utc>>,
) -> Result<LingerReading, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &READ_LINGER_CHECKOUT, deadline).await?;
    let member_kinds: &[i16] = MEMBER_KIND_CODES;
    let in_flight_states: &[i16] = IN_FLIGHT_STATE_CODES;
    let started = DurableStepState::Started.to_db_code();
    let queued_task = DurableStepKind::QueuedTask.to_db_code();
    let due_waiting = DUE_WAITING_STATE.to_db_code();
    let child = DurableStepKind::ChildWorkflow.to_db_code();
    let wake_up_claimed = WakeUpQueueState::Claimed.to_db_code();
    let wake_up_waiting = WakeUpQueueState::Waiting.to_db_code();
    let rows = match read_leaf_on(
        &mut conn,
        log,
        READ_LINGER,
        &read_linger_sql(&leaves.run_leaf, &leaves.steps_leaf),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int2Array,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2Array,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int2,
            ParameterType::Int2,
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
            &suspend_due_at,
            &child,
            &wake_up_claimed,
            &wake_up_waiting,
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
        return Err(ContractBreach::impossible(
            format!(
                "the linger reading of workflow run {}",
                begun.workflow_run_id
            ),
            "it answered no row",
        )
        .into());
    };
    Ok(reading_of_row(row)?)
}

/// The linger reading of the one row of the linger statement. Pure.
///
/// Errors: a column does not decode.
fn reading_of_row(row: &Row) -> Result<LingerReading, RowDecodeError> {
    let awaited = Awaited {
        open_steps: column_of(row, "open_awaited")?,
        in_flight: column_of(row, "in_flight")?,
        a_signal: column_of(row, "awaits_a_signal")?,
    };
    Ok(linger_of(
        column_of(row, "has_inbox_items")?,
        awaited,
        NextDue::seen_at(column_of(row, "db_now")?, column_of(row, "next_due_at")?),
    ))
}

/// The column `column` of the row of the linger statement. Pure.
///
/// Errors: the column does not decode.
fn column_of<'row, T: FromSql<'row>>(
    row: &'row Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: READ_LINGER,
        column,
        cause,
    })
}

/// What the wait of a suspend awaits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Awaited {
    /// The awaited steps that did not end.
    open_steps: i64,
    /// How many of them are in flight.
    in_flight: i64,
    /// Whether a signal answers the wait too.
    a_signal: bool,
}

impl Awaited {
    /// Whether everything that the wait awaits can answer now. Pure.
    const fn can_answer_now(self) -> bool {
        self.in_flight == self.open_steps && (self.open_steps > 0 || self.a_signal)
    }
}

/// The linger reading of the statement's facts. Pure.
fn linger_of(has_inbox_items: bool, awaited: Awaited, next_due: NextDue) -> LingerReading {
    match (has_inbox_items, awaited.can_answer_now()) {
        (true, _) => LingerReading::Linger(LingerWait::InboxHasItems),
        (false, true) => LingerReading::Linger(LingerWait::AwaitedInFlight { next_due }),
        (false, false) => LingerReading::Suspend,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn awaited(open_steps: i64, in_flight: i64, a_signal: bool) -> Awaited {
        Awaited {
            open_steps,
            in_flight,
            a_signal,
        }
    }

    /// An item in the inbox runs the engine again; awaited steps that are all in
    /// flight linger, and so does a wait for a signal alone; a step that is not in
    /// flight, or nothing that can answer, suspends.
    #[test]
    fn the_linger_reading_follows_the_inbox_and_the_awaited_entries() {
        let next_due = NextDue::DueIn(Duration::from_secs(3));
        assert_eq!(
            linger_of(true, awaited(0, 0, false), next_due),
            LingerReading::Linger(LingerWait::InboxHasItems)
        );
        for in_time in [
            awaited(2, 2, false),
            awaited(0, 0, true),
            awaited(1, 1, true),
        ] {
            assert_eq!(
                linger_of(false, in_time, next_due),
                LingerReading::Linger(LingerWait::AwaitedInFlight { next_due }),
                "{in_time:?}"
            );
        }
        for later in [
            awaited(2, 1, false),
            awaited(0, 0, false),
            awaited(2, 1, true),
        ] {
            assert_eq!(
                linger_of(false, later, next_due),
                LingerReading::Suspend,
                "{later:?}"
            );
        }
    }

    /// A due time gives the time left by the clock of the statement; one
    /// that has come, or has passed, gives zero; none gives no due time.
    #[test]
    fn the_next_due_time_is_the_time_left_by_the_clock_of_the_statement() {
        let db_now = DateTime::from_timestamp(1_800_000_000, 0).expect("a valid time");
        let at = |seconds: i64| Some(db_now + chrono::Duration::seconds(seconds));
        assert_eq!(
            NextDue::seen_at(db_now, at(3)),
            NextDue::DueIn(Duration::from_secs(3))
        );
        assert_eq!(
            NextDue::seen_at(db_now, at(0)),
            NextDue::DueIn(Duration::ZERO)
        );
        assert_eq!(
            NextDue::seen_at(db_now, at(-3)),
            NextDue::DueIn(Duration::ZERO)
        );
        assert_eq!(NextDue::seen_at(db_now, None), NextDue::NoDueTime);
    }

    /// A connection holds the linger read prepared, and the server keeps the
    /// plan that it made at the first read of the connection: perhaps when
    /// the steps leaf of the run was empty. The plan for any values reads no
    /// relation as a whole, and it finds the rows of each join by an index,
    /// in each state: an empty steps leaf with no statistics, and a filled
    /// attempt queue with statistics of every relation that the statement
    /// reads.
    #[tokio::test]
    async fn the_kept_plan_of_the_linger_read_reads_no_relation_as_a_whole() {
        use perennial_core_store::test_support::queue_plans::{
            fill_attempt_queue, plan_in_a_core_session,
        };

        let fx = super::super::tests::DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let client = fx.db.connect().await;
        let run_leaf: String = client
            .query_one(
                "SELECT c.relname::text FROM perennial.perennial_workflow_runs r \
                 JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
                &[&run],
            )
            .await
            .expect("the leaf of the run")
            .get(0);
        // The leaves of one run differ only in the name of their table.
        let steps_leaf =
            run_leaf.replace("perennial_workflow_runs", "perennial_workflow_run_steps");
        let steps: i64 = client
            .query_one(&format!("SELECT count(*) FROM perennial.{steps_leaf}"), &[])
            .await
            .expect("the steps leaf of the run")
            .get(0);
        assert_eq!(steps, 0, "the body of the run did not run yet");
        let sql = read_linger_sql(&run_leaf, &steps_leaf);

        let plan = plan_in_a_core_session(&client, &sql).await;
        assert_each_row_is_found_by_an_index(&plan, "an empty steps leaf with no statistics");

        fill_attempt_queue(&client).await;
        client
            .batch_execute(&format!(
                "ANALYZE perennial.{run_leaf}; ANALYZE perennial.{steps_leaf}; \
                 ANALYZE perennial.perennial_wake_up_queue; \
                 ANALYZE perennial.perennial_workflow_run_inbox"
            ))
            .await
            .expect("the statistics of the relations of the statement");
        let plan = plan_in_a_core_session(&client, &sql).await;
        assert_each_row_is_found_by_an_index(&plan, "a filled attempt queue and statistics");
    }

    /// Asserts that `plan`, made in the state `state`, reads no relation as a
    /// whole and joins no rows by a filter.
    fn assert_each_row_is_found_by_an_index(plan: &[String], state: &str) {
        use perennial_core_store::test_support::queue_plans::{join_filters, whole_relation_reads};

        assert_eq!(
            whole_relation_reads(plan),
            Vec::<&str>::new(),
            "{state}: a relation is read as a whole: {plan:#?}"
        );
        assert_eq!(
            join_filters(plan),
            Vec::<&str>::new(),
            "{state}: a join compares its rows with no index: {plan:#?}"
        );
    }
}
