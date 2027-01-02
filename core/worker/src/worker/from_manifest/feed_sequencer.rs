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
//! - A pass looks from the place that the last one left on. One worker of the
//!   cluster looks at every row each `FEED_WHOLE_TABLE_INTERVAL_SECS`: the
//!   counter row holds the time, and [`claim_whole_look`] gives it to one.
//! - After a turn that moved groups, and at most once each `FEED_SUMMARY_INTERVAL_MS`, the loop
//!   summarises the new pages ([`summarise_pages`]). So a pass reads few pages of moved groups,
//!   also when no vacuum runs.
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
use perennial_core_model::core::defaults::{FEED_SEQUENCE_INTERVAL_MS, FEED_SUMMARY_INTERVAL_MS};
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::core_rows::{column, count_column, read_on, StatementLog};
use perennial_core_store::broker::owed_notices::PumpPool;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::feed::health::{read_pending, PendingAge};
use perennial_core_store::feed::sequencer::{
    claim_whole_look, sequence_once, summarise_pages, GroupsLeft, PageSummary, SequenceBatch,
    SequenceScope, SequencerOutcome, WholeLookClaim,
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

/// The most groups whose heads one read counts. Engine tuning: a smaller value makes more reads
/// for a pass, and a failed read then loses the kinds of fewer groups. Every group is counted with
/// any value.
const GROUPS_PER_HEAD_READ: u32 = 10_000;

/// The parts in which the heads of a pass of `groups` groups, which ends at `last_position`, are
/// read: the groups of each part and its last position, in the order of the positions. Pure.
pub(super) fn parts_of_a_pass(groups: u32, last_position: i64) -> impl Iterator<Item = (u32, i64)> {
    let before = last_position - i64::from(groups);
    (0..groups)
        .step_by(GROUPS_PER_HEAD_READ as usize)
        .map(move |done| {
            let part = GROUPS_PER_HEAD_READ.min(groups - done);
            (part, before + i64::from(done + part))
        })
}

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

/// A child tells the worker that it committed: the loop looks at the pending
/// groups soon. The child drains the notices of its writes itself.
impl FeedBell for OpenPools {
    fn ring(&self) {
        self.pump().note_write_elsewhere();
    }
}

/// Whether groups are pending, by one look.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pending {
    Nothing,
    Groups,
    /// The read failed: groups may be pending.
    NotRead,
}

/// What a look at the pending groups found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Look {
    pending: Pending,
    /// Whether the cluster is due a look at the whole table. A failed read says no.
    whole_look_due: bool,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PassPlan {
    pub batch: SequenceBatch,
    pub scope: SequenceScope,
}

impl PassPlan {
    /// The plan of the first pass: the batch of the design, from the place of the last pass.
    pub const FIRST: PassPlan = PassPlan {
        batch: SequenceBatch::DESIGN,
        scope: SequenceScope::FromTheLastPass,
    };

    /// The plan after a pass that ended with `outcome`. A look at the whole table that found
    /// another sequencer running is still to be made. Pure.
    pub fn after(self, outcome: SequencerOutcome) -> Self {
        let scope = match outcome {
            SequencerOutcome::Moved {
                left: GroupsLeft::WithIdsOfAnotherServer,
                ..
            } => SequenceScope::WholeTable,
            SequencerOutcome::AnotherSequencerRuns => self.scope,
            SequencerOutcome::Moved {
                left: GroupsLeft::None | GroupsLeft::AfterItsPlace,
                ..
            }
            | SequencerOutcome::NothingPending
            | SequencerOutcome::CounterRowMissing => SequenceScope::FromTheLastPass,
        };
        Self {
            batch: self.batch.doubled(),
            scope,
        }
    }

    /// The plan after a pass that failed: half the batch, from the place of the last pass. A look
    /// at the whole table that failed comes again with the next claim of the cluster, so it does
    /// not hold the other passes back. Pure.
    pub fn after_a_failure(self) -> Self {
        Self {
            batch: self.batch.halved(),
            scope: SequenceScope::FromTheLastPass,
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

impl TurnEnd {
    /// Whether this turn left pages whose groups are moved. Pure.
    fn moved_groups(self) -> bool {
        match self {
            Self::MovedAll | Self::PassBoundReached => true,
            Self::MovedNothing | Self::Failed => false,
        }
    }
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
        let mut age = PendingAge::default();
        let mut plan = PassPlan::FIRST;
        let mut summary_due = Instant::now();
        while !stop.is_cancelled() {
            let look = self.look(&mut age).await;
            if look.whole_look_due {
                self.claim_whole_look(&mut plan).await;
            }
            let turn = match (look.pending, plan.scope) {
                (Pending::Nothing, SequenceScope::FromTheLastPass) => TurnEnd::MovedNothing,
                (Pending::Nothing, SequenceScope::WholeTable)
                | (Pending::Groups | Pending::NotRead, _) => self.turn(&mut plan).await,
            };
            if turn.moved_groups() && Instant::now() >= summary_due {
                self.summarise().await;
                summary_due = Instant::now() + Duration::from_millis(FEED_SUMMARY_INTERVAL_MS);
            }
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
            let pass = sequence_once(
                &self.pool,
                self.log,
                plan.batch,
                plan.scope,
                Some(&self.pump),
            )
            .await;
            *plan = match &pass {
                Ok(outcome) => plan.after(*outcome),
                Err(_) => plan.after_a_failure(),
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
                        GroupsLeft::AfterItsPlace | GroupsLeft::WithIdsOfAnotherServer => {}
                    }
                }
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

    /// Counts the groups of one moved pass, and their kinds, [`GROUPS_PER_HEAD_READ`] at a time: a
    /// read that fails loses the kinds of its own groups. Without telemetry nobody takes the
    /// counts, so it reads nothing.
    async fn count_moved(&self, groups: u32, last_position: i64) {
        match &self.telemetry {
            WorkerTelemetry::Off => return,
            WorkerTelemetry::On(_) => {}
        }
        for (part, last) in parts_of_a_pass(groups, last_position) {
            let counts = match count_heads(&self.pool, self.log, part, last).await {
                Ok(counts) => counts,
                Err(error) => {
                    tracing::warn!(
                        %error,
                        groups = part,
                        last_position = last,
                        "the heads of {part} moved feed groups were not counted ({error}); the \
                         groups are in the feed"
                    );
                    FeedHeaderCounts::default()
                }
            };
            self.telemetry.feed_moved(u64::from(part), &counts);
        }
    }

    /// Summarises the pages that this loop has emptied. When a vacuum or another worker holds the
    /// lock, or it fails, the next passes read those pages, and a later summary follows.
    async fn summarise(&self) {
        match summarise_pages(&self.pool, self.log).await {
            Ok(PageSummary::Made | PageSummary::LockHeld) => {}
            Err(error) => tracing::warn!(
                %error,
                "the new pages of the pending feed groups got no summary ({error}); a later one \
                 follows"
            ),
        }
    }

    /// Takes the due look at the whole table for this loop, when no other worker has it. A claim
    /// that fails is logged; the look comes with a later claim.
    async fn claim_whole_look(&self, plan: &mut PassPlan) {
        match claim_whole_look(&self.pool, self.log).await {
            Ok(WholeLookClaim::Given) => plan.scope = SequenceScope::WholeTable,
            Ok(WholeLookClaim::NotGiven) => {}
            Err(error) => tracing::warn!(
                %error,
                "the look at all pending feed groups was not claimed ({error}); a later one \
                 follows"
            ),
        }
    }

    /// Reads the pending groups and gives them, with the time that one has
    /// waited, to the telemetry. A failed read is logged and leaves the gauges.
    async fn look(&self, age: &mut PendingAge) -> Look {
        match read_pending(&self.pool, self.log).await {
            Ok(snapshot) => {
                let waited = age.observe(&snapshot, Instant::now().into_std());
                self.telemetry.feed_pending_read(snapshot.groups, waited);
                Look {
                    pending: match snapshot.oldest_pending_xact_id {
                        Some(_) => Pending::Groups,
                        None => Pending::Nothing,
                    },
                    whole_look_due: snapshot.whole_look_due,
                }
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    "the pending feed groups were not read ({error}); the feed gauges keep their \
                     last values"
                );
                Look {
                    pending: Pending::NotRead,
                    whole_look_due: false,
                }
            }
        }
    }
}
