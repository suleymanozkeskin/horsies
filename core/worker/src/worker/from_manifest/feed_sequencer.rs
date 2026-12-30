//! The feed sequencer service loop of a worker.
//!
//! Each worker runs this loop. Each turn looks at the pending feed groups
//! with one read. When groups are pending (or the read failed), it moves them
//! into the feed with sequencer transactions and counts what moved; when none
//! is, it makes no transaction more. Only the worker that
//! takes the sequencer lock of a transaction moves groups in it, so the sum
//! of the counts over the workers counts each event once; a worker that
//! finds the lock held counts nothing and moves nothing.
//!
//! - The next look comes at the next poke of the notice pump of the worker: a
//!   write of the worker, or a turn of its claim loop, which each doorbell of
//!   a new task or workflow run starts. It comes also when a child process
//!   says that a wake-up committed ([`FeedBell`]). A write that nothing of
//!   these follows (of a process outside the worker that rings no doorbell)
//!   waits for the look that comes [`PENDING_READ_INTERVAL`] after the last
//!   one. Two looks are at
//!   least `FEED_SEQUENCE_INTERVAL_MS` apart, and after a turn that moved
//!   groups or failed the next look comes at that distance.
//! - A transaction here is the sequencer transaction of
//!   `perennial_core_store::feed::sequencer` with one more read before its commit: the last
//!   position of the feed. The positions of the groups that the transaction
//!   moved are the `groups` positions that end at it, and no other
//!   sequencer can move a group before the commit. The count of the kinds
//!   reads those positions after the commit; a failed read loses that count
//!   and never the groups. The read gives the kinds and, from the same fixed
//!   heads, the ends of runs, the quarantines by reason and the end hooks
//!   that started no run.
//! - A pass that fails leaves every group pending (after
//!   `SequencerError::OutcomeUnknown`, maybe moved): the next turn runs
//!   again, with half the batch. A batch that is too large for the deadline of
//!   a pass so becomes small enough, and it doubles after each pass that ends.
//! - A pass looks from the place that the last one left on. The first pass of
//!   the loop, and one each [`FEED_WHOLE_TABLE_INTERVAL_SECS`], looks at every
//!   row (`SequenceScope::WholeTable`).
//! - The loop never waits for the database longer than the worker parent
//!   deadline of its statements, and returns at the stop between two turns.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::supervision::on_own_task;
use crate::worker::executor::supervisor::notice_route::FeedBell;
use crate::worker::telemetry::{FeedHeadRow, FeedHeaderCounts, WorkerTelemetry};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use perennial_core_model::core::defaults::{
    FEED_SEQUENCE_INTERVAL_MS, FEED_WHOLE_TABLE_INTERVAL_SECS,
};
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::core_rows::{column, count_column, read_on, StatementLog};
use perennial_core_store::broker::owed_notices::PumpPool;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::feed::health::{
    decide_sequencer_stall, read_pending, PendingSnapshot, SequencerStall,
};
use perennial_core_store::feed::sequencer::{
    sequence_once, GroupsLeft, SequenceBatch, SequenceScope, SequencerOutcome,
};

/// The most sequencer transactions of one turn. A turn that reaches it
/// starts the next turn at once, so the loop sees its stop between turns.
const PASSES_PER_TURN: u32 = 32;

/// The longest time between two looks at the pending groups. A look counts at
/// most `PENDING_COUNT_CAP` rows of `perennial_core_store::feed::health`. Engine tuning: a
/// longer time makes an idle worker read less, and a group that no poke
/// follows reaches the feed later. Every group reaches it with any value.
const PENDING_READ_INTERVAL: Duration = Duration::from_secs(1);

/// The heads of the events of the last `$2` groups that end at position
/// `$1`, grouped by kind, code, detail and trailer state. The walk reads the
/// fixed head of each packed event: kind (bytes 0 to 1), code (34 to 35),
/// detail (36 to 37), the data length at byte 54, the reason length after the
/// data, and steps over the event (58 bytes and the two lengths). It reads no
/// payload. The code is kept for the kinds that name a fact in it (1 task run
/// sent and 4 workflow run started: the origin; 2 task run ended; 8 workflow
/// run event), and the detail for a workflow run event. The trailer state is
/// the last byte of the data of a workflow run event (its trailer is the last
/// 6 bytes).
static COUNT_HEADS: TypedStatement = TypedStatement::new(
    "feed_loop_count_heads",
    "WITH RECURSIVE g AS MATERIALIZED ( \
         SELECT e.events AS bytes, e.event_count AS remaining \
         FROM perennial.perennial_feed_events e \
         WHERE e.position > $1 - $2 AND e.position <= $1), \
     w(bytes, remaining, at, data_length) AS ( \
         SELECT g.bytes, g.remaining::int4, 0, \
                get_byte(g.bytes, 54) * 256 + get_byte(g.bytes, 55) \
         FROM g \
         UNION ALL \
         SELECT w.bytes, w.remaining - 1, n.at, \
                get_byte(w.bytes, n.at + 54) * 256 + get_byte(w.bytes, n.at + 55) \
         FROM w, LATERAL (SELECT w.at + 58 + w.data_length \
                                 + get_byte(w.bytes, w.at + 56 + w.data_length) * 256 \
                                 + get_byte(w.bytes, w.at + 57 + w.data_length) AS at) n \
         WHERE w.remaining > 1), \
     h AS ( \
         SELECT get_byte(bytes, at) * 256 + get_byte(bytes, at + 1) AS kind, \
                get_byte(bytes, at + 34) * 256 + get_byte(bytes, at + 35) AS code, \
                get_byte(bytes, at + 36) * 256 + get_byte(bytes, at + 37) AS detail, \
                CASE WHEN get_byte(bytes, at) * 256 + get_byte(bytes, at + 1) = 8 \
                          AND data_length >= 6 \
                     THEN get_byte(bytes, at + 55 + data_length) ELSE 0 END AS state_after \
         FROM w) \
     SELECT kind::int2 AS kind, \
            (CASE WHEN kind IN (1, 2, 4, 8) THEN code ELSE 0 END)::int2 AS code, \
            (CASE WHEN kind = 8 THEN detail ELSE 0 END)::int2 AS detail, \
            state_after::int2 AS state_after, \
            count(*)::int8 AS events \
     FROM h GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4",
    &[ParameterType::Int8, ParameterType::Int8],
);

/// Why the heads of the moved events could not be counted. The groups are
/// moved; only the count is lost.
#[derive(Debug, thiserror::Error)]
pub(super) enum HeadCountError {
    #[error("the heads of the moved feed events were not read: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] RowDecodeError),
    #[error("the kind code {code} is no kind of the feed")]
    UnknownKind { code: i16 },
}

/// The counts of the events by head of the `groups` groups that end at
/// `last_position`.
///
/// Errors: [`HeadCountError`]. A read has no effect.
pub(super) async fn count_heads(
    pool: &CorePool,
    log: StatementLog,
    groups: u32,
    last_position: i64,
) -> Result<FeedHeaderCounts, HeadCountError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            HeadCountError::Statement(StatementFailure::NotSent {
                statement: COUNT_HEADS.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let groups = i64::from(groups);
    let rows = read_on(
        &mut connection,
        log,
        &COUNT_HEADS
            .bind()
            .value(&last_position)
            .value(&groups)
            .finish(),
        deadline,
    )
    .await
    .map_err(HeadCountError::Statement)?;
    let mut heads = Vec::with_capacity(rows.len());
    for row in &rows {
        let code: i16 = column(row, &COUNT_HEADS, "kind")?;
        let events: i64 = column(row, &COUNT_HEADS, "events")?;
        let kind = FeedEventKind::from_db_code(code).ok_or(HeadCountError::UnknownKind { code })?;
        heads.push(FeedHeadRow {
            kind,
            code: column(row, &COUNT_HEADS, "code")?,
            detail: column(row, &COUNT_HEADS, "detail")?,
            state_after: column(row, &COUNT_HEADS, "state_after")?,
            events: count_column(COUNT_HEADS.name(), "events", events)?,
        });
    }
    Ok(FeedHeaderCounts::of(&heads))
}

/// The time that the oldest pending group has waited without moving, from
/// two reads of the pending groups.
#[derive(Debug)]
pub(super) struct StallClock {
    last: PendingSnapshot,
    unchanged_since: Instant,
}

impl StallClock {
    /// A clock that starts at `first`, read at `now`.
    pub fn start(first: PendingSnapshot, now: Instant) -> Self {
        Self {
            last: first,
            unchanged_since: now,
        }
    }

    /// Takes the read `after`, made at `now`: the time since the oldest
    /// pending group of the last read first stood still, or zero when
    /// nothing was pending or that group moved.
    pub fn read(&mut self, after: PendingSnapshot, now: Instant) -> Duration {
        let stall = decide_sequencer_stall(&self.last, &after);
        let stalled_for = match stall {
            SequencerStall::Stalled => now.saturating_duration_since(self.unchanged_since),
            SequencerStall::NothingPending | SequencerStall::Moving => {
                self.unchanged_since = now;
                Duration::ZERO
            }
        };
        self.last = after;
        stalled_for
    }
}

/// A child tells the worker that it committed: the loop looks at the pending
/// groups soon. The child drains the notices of its writes itself.
impl FeedBell for OpenPools {
    fn ring(&self) {
        self.pump().note_write_elsewhere();
    }
}

/// What a look at the pending groups found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Look {
    NothingPending,
    GroupsPending,
    /// The read failed: groups may be pending.
    Failed,
}

/// The feed sequencer loop of a worker.
#[derive(Clone)]
pub(super) struct FeedSequencerLoop {
    pub pool: Arc<CorePool>,
    pub log: StatementLog,
    pub pump: Arc<OpenPools>,
    pub telemetry: WorkerTelemetry,
}

/// What the passes of a loop remember from one to the next.
#[derive(Debug, Clone, Copy)]
pub(super) struct PassPlan {
    batch: SequenceBatch,
    whole_table_due: Instant,
}

impl PassPlan {
    /// The plan of the first pass: the batch of the design, over the whole table.
    pub fn first(now: Instant) -> Self {
        Self {
            batch: SequenceBatch::DESIGN,
            whole_table_due: now,
        }
    }

    pub fn batch(&self) -> SequenceBatch {
        self.batch
    }

    /// Where a pass at `now` looks. Pure.
    pub fn scope(&self, now: Instant) -> SequenceScope {
        match now >= self.whole_table_due {
            true => SequenceScope::WholeTable,
            false => SequenceScope::FromTheLastPass,
        }
    }

    /// The plan after a pass of `scope` at `now` that committed. Pure.
    pub fn after_a_commit(self, scope: SequenceScope, now: Instant) -> Self {
        Self {
            batch: self.batch.doubled(),
            whole_table_due: match scope {
                SequenceScope::WholeTable => {
                    now + Duration::from_secs(FEED_WHOLE_TABLE_INTERVAL_SECS)
                }
                SequenceScope::FromTheLastPass => self.whole_table_due,
            },
        }
    }

    /// The plan after a pass of `scope` at `now` that failed: half the batch. A failed look at the
    /// whole table waits for its next time, so the other passes go on. Pure.
    pub fn after_a_failure(self, scope: SequenceScope, now: Instant) -> Self {
        Self {
            batch: self.batch.halved(),
            ..self.after_a_commit(scope, now)
        }
    }
}

/// How a turn of the loop ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TurnEnd {
    /// No group was pending, another sequencer runs, or the counter row is
    /// missing: this turn moved nothing.
    MovedNothing,
    /// Groups moved, and the last transaction took every group it saw.
    MovedAll,
    /// [`PASSES_PER_TURN`] transactions ran and groups still moved.
    PassBoundReached,
    /// A transaction failed; the loop logged it.
    Failed,
}

impl FeedSequencerLoop {
    /// Runs turns until `stop`: each turn looks at the pending groups, and
    /// moves and counts them when there are any. Returns at the stop, between
    /// two turns.
    pub async fn run(&self, stop: &CancellationToken) {
        let looped = self.clone();
        let stop = stop.clone();
        on_own_task(async move {
            #[cfg(any(test, feature = "test-support"))]
            super::loop_tasks::unit_runs(super::supervision::ServiceLoop::FeedSequencer);
            looped.run_turns(stop).await;
        })
        .await;
    }

    /// The turns of the loop, on its own task: [`FeedSequencerLoop::run`]
    /// waits for this future from the serve chain, so the work of a turn
    /// never adds the frames of the serve chain to its stack.
    pub(super) async fn run_turns(self, stop: CancellationToken) {
        let mut clock: Option<StallClock> = None;
        let mut plan = PassPlan::first(Instant::now());
        while !stop.is_cancelled() {
            let turn = match (self.look(&mut clock).await, plan.scope(Instant::now())) {
                (Look::NothingPending, SequenceScope::FromTheLastPass) => TurnEnd::MovedNothing,
                (Look::NothingPending, SequenceScope::WholeTable)
                | (Look::GroupsPending | Look::Failed, _) => self.turn(&mut plan).await,
            };
            tokio::select! {
                () = stop.cancelled() => {}
                () = self.wait_after(turn) => {}
            }
        }
    }

    /// Waits until the next look is due after a turn that ended with `turn`.
    async fn wait_after(&self, turn: TurnEnd) {
        let shortest = Duration::from_millis(FEED_SEQUENCE_INTERVAL_MS);
        match turn {
            TurnEnd::PassBoundReached => tokio::task::yield_now().await,
            TurnEnd::MovedAll | TurnEnd::Failed => tokio::time::sleep(shortest).await,
            TurnEnd::MovedNothing => {
                tokio::time::sleep(shortest).await;
                tokio::select! {
                    () = self.pump.pump().next_poke() => {}
                    () = tokio::time::sleep(PENDING_READ_INTERVAL.saturating_sub(shortest)) => {}
                }
            }
        }
    }

    /// Up to [`PASSES_PER_TURN`] sequencer transactions, each counted. The turn
    /// ends with a transaction that took every group of its snapshot.
    async fn turn(&self, plan: &mut PassPlan) -> TurnEnd {
        for _ in 0..PASSES_PER_TURN {
            let scope = plan.scope(Instant::now());
            let pass =
                sequence_once(&self.pool, self.log, plan.batch(), scope, Some(&self.pump)).await;
            *plan = match pass {
                Ok(_) => plan.after_a_commit(scope, Instant::now()),
                Err(_) => plan.after_a_failure(scope, Instant::now()),
            };
            match pass {
                Ok(SequencerOutcome::Moved {
                    groups,
                    last_position,
                    left,
                }) => {
                    self.count_moved(groups, last_position).await;
                    match left {
                        GroupsLeft::None => return TurnEnd::MovedAll,
                        GroupsLeft::Possible => {}
                    }
                }
                Ok(SequencerOutcome::NothingInThisPart) => {}
                Ok(SequencerOutcome::CounterRowMissing) => {
                    tracing::warn!(
                        "the feed counter row does not exist; pending feed groups stay pending \
                         until the install seeds it"
                    );
                    return TurnEnd::MovedNothing;
                }
                Ok(SequencerOutcome::NothingPending | SequencerOutcome::AnotherSequencerRuns) => {
                    return TurnEnd::MovedNothing
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "a feed sequencer transaction failed ({error}); the next turn runs again"
                    );
                    return TurnEnd::Failed;
                }
            }
        }
        TurnEnd::PassBoundReached
    }

    /// Counts the groups of one moved pass, and their kinds. Without telemetry
    /// nobody takes the counts, so it reads nothing.
    async fn count_moved(&self, groups: u32, last_position: i64) {
        match &self.telemetry {
            WorkerTelemetry::Off => return,
            WorkerTelemetry::On(_) => {}
        }
        let counts = match count_heads(&self.pool, self.log, groups, last_position).await {
            Ok(counts) => counts,
            Err(error) => {
                tracing::warn!(
                    %error,
                    groups,
                    last_position,
                    "the heads of {groups} moved feed groups were not counted ({error}); the \
                     groups are in the feed"
                );
                FeedHeaderCounts::default()
            }
        };
        self.telemetry.feed_moved(u64::from(groups), &counts);
    }

    /// Reads the pending groups and gives them, with the stall time, to the
    /// telemetry. A failed read is logged and leaves the gauges.
    async fn look(&self, clock: &mut Option<StallClock>) -> Look {
        match read_pending(&self.pool, self.log).await {
            Ok(snapshot) => {
                let now = Instant::now();
                let groups = snapshot.groups;
                let oldest = snapshot.oldest_pending_xact_id;
                let stalled_for = match clock {
                    Some(clock) => clock.read(snapshot, now),
                    None => {
                        *clock = Some(StallClock::start(snapshot, now));
                        Duration::ZERO
                    }
                };
                self.telemetry.feed_pending_read(groups, stalled_for);
                match oldest {
                    Some(_) => Look::GroupsPending,
                    None => Look::NothingPending,
                }
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    "the pending feed groups were not read ({error}); the feed gauges keep their \
                     last values"
                );
                Look::Failed
            }
        }
    }
}
