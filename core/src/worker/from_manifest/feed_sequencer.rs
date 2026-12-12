//! The feed sequencer service loop of a worker.
//!
//! Each worker runs this loop. Each turn moves the pending feed groups into
//! the feed with sequencer transactions, counts what moved, and, once per
//! [`PENDING_READ_INTERVAL`], reads the pending groups. Only the worker that
//! takes the sequencer lock of a transaction moves groups in it, so the sum
//! of the counts over the workers counts each event once; a worker that
//! finds the lock held counts nothing and moves nothing.
//!
//! - A transaction here is the sequencer transaction of
//!   `crate::feed::sequencer` with one more read before its commit: the last
//!   position of the feed. The positions of the groups that the transaction
//!   moved are the `groups` positions that end at it, and no other
//!   sequencer can move a group before the commit. The count of the kinds
//!   reads those positions after the commit; a failed read loses that count
//!   and never the groups.
//! - A pass that fails leaves every group pending (after
//!   `SequencerError::OutcomeUnknown`, maybe moved): the next turn runs
//!   again.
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

use crate::broker::core_rows::{column, query_on, RowDecodeError, StatementLog};
use crate::broker::pools::OpenPools;
use crate::core::defaults::FEED_SEQUENCE_INTERVAL_MS;
use crate::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use crate::feed::health::{decide_sequencer_stall, read_pending, PendingSnapshot, SequencerStall};
use crate::feed::packed::FeedEventKind;
use crate::feed::sequencer::{sequence_once, SequenceBatch, SequencerOutcome};
use crate::telemetry::worker::{FeedKindCounts, WorkerTelemetry};

/// The most sequencer transactions of one turn. A turn that reaches it
/// starts the next turn at once, so the loop sees its stop between turns.
const PASSES_PER_TURN: u32 = 32;

/// The time between two reads of the pending groups. The read counts at most
/// `PENDING_COUNT_CAP` rows of `crate::feed::health`.
const PENDING_READ_INTERVAL: Duration = Duration::from_secs(1);

/// The kinds of the events of the last `$2` groups that end at position
/// `$1`. The walk reads the head of each packed event: kind (2 bytes), the
/// data length at byte 54, the reason length after the data, and steps over
/// the event (58 bytes and the two lengths). It reads no payload.
static COUNT_KINDS: TypedStatement = TypedStatement::new(
    "feed_loop_count_kinds",
    "WITH RECURSIVE g AS MATERIALIZED ( \
         SELECT e.events AS bytes, e.event_count AS remaining \
         FROM horsies.horsies_feed_events e \
         WHERE e.position > $1 - $2 AND e.position <= $1), \
     w(bytes, remaining, kind, next_at) AS ( \
         SELECT g.bytes, g.remaining::int4, \
                get_byte(g.bytes, 0) * 256 + get_byte(g.bytes, 1), \
                58 + d.data_length + get_byte(g.bytes, 56 + d.data_length) * 256 \
                   + get_byte(g.bytes, 57 + d.data_length) \
         FROM g, LATERAL (SELECT get_byte(g.bytes, 54) * 256 + get_byte(g.bytes, 55) \
                          AS data_length) d \
         UNION ALL \
         SELECT w.bytes, w.remaining - 1, \
                get_byte(w.bytes, w.next_at) * 256 + get_byte(w.bytes, w.next_at + 1), \
                w.next_at + 58 + d.data_length \
                   + get_byte(w.bytes, w.next_at + 56 + d.data_length) * 256 \
                   + get_byte(w.bytes, w.next_at + 57 + d.data_length) \
         FROM w, LATERAL (SELECT get_byte(w.bytes, w.next_at + 54) * 256 \
                                 + get_byte(w.bytes, w.next_at + 55) AS data_length) d \
         WHERE w.remaining > 1) \
     SELECT kind::int2 AS kind, count(*)::int8 AS events FROM w GROUP BY kind ORDER BY kind",
    &[ParameterType::Int8, ParameterType::Int8],
);

/// Why the kinds of the moved events could not be counted. The groups are
/// moved; only the count is lost.
#[derive(Debug, thiserror::Error)]
pub(super) enum KindCountError {
    #[error("the kinds of the moved feed events were not read: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] RowDecodeError),
    #[error("the kind code {code} is no kind of the feed")]
    UnknownKind { code: i16 },
}

/// The count of the events by kind of the `groups` groups that end at
/// `last_position`.
///
/// Errors: [`KindCountError`]. A read has no effect.
pub(super) async fn count_kinds(
    pool: &CorePool,
    log: StatementLog,
    groups: u32,
    last_position: i64,
) -> Result<FeedKindCounts, KindCountError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            KindCountError::Statement(StatementFailure::NotSent {
                statement: COUNT_KINDS.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let groups = i64::from(groups);
    let rows = query_on(
        &mut connection,
        log,
        &COUNT_KINDS
            .bind()
            .value(&last_position)
            .value(&groups)
            .finish(),
        deadline,
    )
    .await
    .map_err(KindCountError::Statement)?;
    let mut counted = Vec::with_capacity(rows.len());
    for row in &rows {
        let code: i16 = column(row, &COUNT_KINDS, "kind")?;
        let events: i64 = column(row, &COUNT_KINDS, "events")?;
        let kind = FeedEventKind::from_db_code(code).ok_or(KindCountError::UnknownKind { code })?;
        counted.push((kind, u64::try_from(events).unwrap_or(0)));
    }
    Ok(FeedKindCounts::of(counted))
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
    pub(super) fn start(first: PendingSnapshot, now: Instant) -> Self {
        Self {
            last: first,
            unchanged_since: now,
        }
    }

    /// Takes the read `after`, made at `now`: the time since the oldest
    /// pending group of the last read first stood still, or zero when
    /// nothing was pending or that group moved.
    pub(super) fn read(&mut self, after: PendingSnapshot, now: Instant) -> Duration {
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

/// The feed sequencer loop of a worker.
pub(super) struct FeedSequencerLoop {
    pub(super) pool: Arc<CorePool>,
    pub(super) log: StatementLog,
    pub(super) pump: Arc<OpenPools>,
    pub(super) telemetry: WorkerTelemetry,
}

/// How a turn of the loop ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TurnEnd {
    /// The sequencer found nothing to move, or another sequencer runs.
    Idle,
    /// [`PASSES_PER_TURN`] transactions ran and groups still moved.
    PassBoundReached,
    /// A transaction failed; the loop logged it.
    Failed,
}

impl FeedSequencerLoop {
    /// Runs turns until `stop`: each turn moves and counts, and the loop
    /// reads the pending groups once per [`PENDING_READ_INTERVAL`]. Returns
    /// at the stop, between two turns.
    pub(super) async fn run(&self, stop: &CancellationToken) {
        let mut clock: Option<StallClock> = None;
        let mut last_pending_read: Option<Instant> = None;
        while !stop.is_cancelled() {
            let turn = self.turn().await;
            if last_pending_read.is_none_or(|at| at.elapsed() >= PENDING_READ_INTERVAL) {
                self.read_pending(&mut clock).await;
                last_pending_read = Some(Instant::now());
            }
            match turn {
                TurnEnd::PassBoundReached => tokio::task::yield_now().await,
                TurnEnd::Idle | TurnEnd::Failed => {
                    tokio::select! {
                        () = stop.cancelled() => {}
                        () = tokio::time::sleep(Duration::from_millis(FEED_SEQUENCE_INTERVAL_MS)) => {}
                    }
                }
            }
        }
    }

    /// Up to [`PASSES_PER_TURN`] sequencer transactions, each counted.
    async fn turn(&self) -> TurnEnd {
        for _ in 0..PASSES_PER_TURN {
            let pass = sequence_once(
                &self.pool,
                self.log,
                SequenceBatch::DESIGN,
                Some(&self.pump),
            )
            .await;
            match pass {
                Ok(SequencerOutcome::Moved {
                    groups,
                    last_position,
                }) => self.count_moved(groups, last_position).await,
                Ok(SequencerOutcome::CounterRowMissing) => {
                    tracing::warn!(
                        "the feed counter row does not exist; pending feed groups stay pending \
                         until the install seeds it"
                    );
                    return TurnEnd::Idle;
                }
                Ok(SequencerOutcome::NothingPending | SequencerOutcome::AnotherSequencerRuns) => {
                    return TurnEnd::Idle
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

    /// Counts the groups of one moved pass, and their kinds.
    async fn count_moved(&self, groups: u32, last_position: i64) {
        let kinds = match count_kinds(&self.pool, self.log, groups, last_position).await {
            Ok(kinds) => kinds,
            Err(error) => {
                tracing::warn!(
                    %error,
                    groups,
                    last_position,
                    "the kinds of {groups} moved feed groups were not counted ({error}); the \
                     groups are in the feed"
                );
                FeedKindCounts::default()
            }
        };
        self.telemetry.feed_moved(u64::from(groups), &kinds);
    }

    /// Reads the pending groups and gives them, with the stall time, to the
    /// telemetry. A failed read is logged and leaves the gauges.
    async fn read_pending(&self, clock: &mut Option<StallClock>) {
        match read_pending(&self.pool, self.log).await {
            Ok(snapshot) => {
                let now = Instant::now();
                let stalled_for = match clock {
                    Some(clock) => clock.read(snapshot, now),
                    None => {
                        *clock = Some(StallClock::start(snapshot, now));
                        Duration::ZERO
                    }
                };
                self.telemetry
                    .feed_pending_read(snapshot.groups, stalled_for);
            }
            Err(error) => tracing::warn!(
                %error,
                "the pending feed groups were not read ({error}); the feed gauges keep their \
                 last values"
            ),
        }
    }
}
