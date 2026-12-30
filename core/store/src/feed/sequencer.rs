//! The feed sequencer: one engine transaction that moves the pending group
//! rows of whole writing transactions into `perennial_feed_events`, with dense
//! positions (design 2.14).
//!
//! The statement is `perennial_feed_sequence`. It takes the tried sequencer
//! lock, so a second sequencer answers "another sequencer runs" and writes
//! nothing; it takes no lock that a writer takes, so it never makes a writer
//! wait and a writer never makes it wait. The transaction commits
//! synchronously: every row a reader sees, and the WAL of every writer the row
//! names, is on disk before the reader acts on it.
//!
//! When groups moved, the same transaction owes one notice on the feed
//! doorbell ([`FEED_DOORBELL_CHANNEL`]), once per transaction and never once
//! per event; the notice goes out after the commit, with the other owed
//! notices.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::broker::core_rows::{column, execute_in, one_row, query_in, StatementLog};
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use perennial_core_db::db::{
    CheckoutClass, CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::FEED_DOORBELL_CHANNEL;
use perennial_core_model::core::defaults::{FEED_SEQUENCE_BATCH, FEED_SEQUENCE_BYTES};

/// The most pending transactions that one sequencer call takes.
///
/// 1 to [`FEED_SEQUENCE_BATCH`]: the upper bound is the design's batch
/// (one transaction holds at most that many groups of locks and WAL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequenceBatch(i32);

#[cfg(any(test, feature = "test-support"))]
/// A batch outside 1 to [`FEED_SEQUENCE_BATCH`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a sequencer batch is 1 to {FEED_SEQUENCE_BATCH} writing transactions, not {requested}")]
pub struct SequenceBatchOutOfRange {
    pub requested: usize,
}

impl SequenceBatch {
    /// The batch of the design.
    pub const DESIGN: SequenceBatch = SequenceBatch(FEED_SEQUENCE_BATCH as i32);

    #[cfg(any(test, feature = "test-support"))]
    /// A batch of `requested` writing transactions. Pure.
    pub fn new(requested: usize) -> Result<SequenceBatch, SequenceBatchOutOfRange> {
        match i32::try_from(requested) {
            Ok(batch) if (1..=FEED_SEQUENCE_BATCH as i32).contains(&batch) => {
                Ok(SequenceBatch(batch))
            }
            Ok(_) | Err(_) => Err(SequenceBatchOutOfRange { requested }),
        }
    }

    /// Half of this batch, and at least one writing transaction: for the pass after one that did
    /// not end before its deadline. Pure.
    #[must_use]
    pub fn halved(self) -> SequenceBatch {
        SequenceBatch((self.0 / 2).max(1))
    }

    /// Two times this batch, and at most the batch of the design. Pure.
    #[must_use]
    pub fn doubled(self) -> SequenceBatch {
        SequenceBatch(self.0.saturating_mul(2).min(Self::DESIGN.0))
    }

    fn get(self) -> i32 {
        self.0
    }
}

/// Where a sequencer transaction looks for pending groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceScope {
    /// From the place that the last pass left on.
    FromTheLastPass,
    /// Every row. It also finds a group whose transaction id is below that place: a group that was
    /// written after the database was restored on a server with lower transaction ids.
    WholeTable,
}

/// Whether a group that a pass saw can still be pending after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupsLeft {
    /// The pass took every group of its snapshot.
    None,
    /// The pass reached a bound: the next one runs at once.
    Possible,
}

/// What one sequencer transaction did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequencerOutcome {
    /// `groups` group rows moved, with the next dense positions. The last of
    /// them has position `last_position`, read in the same transaction.
    Moved {
        groups: u32,
        last_position: i64,
        left: GroupsLeft,
    },
    /// No group stood in the part of the table that the pass looked at, and later parts are not
    /// looked at yet. The next pass begins after this part.
    NothingInThisPart,
    /// No group was pending. Nothing was written.
    NothingPending,
    /// Another sequencer holds the lock. Nothing was written.
    AnotherSequencerRuns,
    /// The counter row does not exist yet (no registration seeded it). Nothing
    /// was written: every pending group stays pending.
    CounterRowMissing,
}

/// The answer of `perennial_feed_sequence` is outside its list (-2, -1, 0, n).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("perennial_feed_sequence answered {answer}; its answers are -2, -1, 0 and the count of moved groups")]
pub struct SequencerAnswerOutsideCatalog {
    pub answer: i32,
}

/// The answer of `perennial_feed_sequence`, before the transaction reads the
/// last position of a pass that moved groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequencerAnswer {
    Moved { groups: u32, left: GroupsLeft },
    NothingInThisPart,
    NothingPending,
    AnotherSequencerRuns,
    CounterRowMissing,
}

impl SequencerAnswer {
    /// The answer of a stored value. Pure.
    pub fn from_stored(
        answer: i32,
        rows_left: bool,
    ) -> Result<SequencerAnswer, SequencerAnswerOutsideCatalog> {
        let left = match rows_left {
            true => GroupsLeft::Possible,
            false => GroupsLeft::None,
        };
        match answer {
            -2 => Ok(SequencerAnswer::CounterRowMissing),
            -1 => Ok(SequencerAnswer::AnotherSequencerRuns),
            0 => Ok(match left {
                GroupsLeft::Possible => SequencerAnswer::NothingInThisPart,
                GroupsLeft::None => SequencerAnswer::NothingPending,
            }),
            groups => u32::try_from(groups)
                .map(|groups| SequencerAnswer::Moved { groups, left })
                .map_err(|_| SequencerAnswerOutsideCatalog { answer }),
        }
    }
}

/// Why a sequencer transaction did not finish with an answer.
///
/// After every variant but [`SequencerError::OutcomeUnknown`], nothing
/// committed and every group stays pending: the next sequencer moves it.
#[derive(Debug, thiserror::Error)]
pub enum SequencerError {
    /// A statement or the commit failed; nothing committed. A missing feed
    /// leaf is this variant (the statement fails and rolls back).
    #[error("the feed sequencer did not commit: {0}")]
    NotCommitted(#[source] StatementFailure),
    /// The reply to the commit was lost: the groups may have moved. Reading
    /// the feed position tells.
    #[error("the commit of the feed sequencer has an unknown outcome: {0}")]
    OutcomeUnknown(#[source] StatementFailure),
    /// The statement answered a value outside its list. A schema of another
    /// build.
    #[error(transparent)]
    AnswerOutsideCatalog(#[from] SequencerAnswerOutsideCatalog),
    /// The answer row has no readable first column.
    #[error(transparent)]
    AnswerUnreadable(#[from] perennial_core_db::db::row_decode::RowDecodeError),
}

static SET_SYNCHRONOUS_COMMIT: TypedStatement = TypedStatement::new(
    "feed_sequencer_set_synchronous_commit",
    "SET LOCAL synchronous_commit = on",
    &[],
);

static SEQUENCE: TypedStatement = TypedStatement::new(
    "feed_sequencer_sequence",
    "SELECT moved, rows_left FROM perennial.perennial_feed_sequence($1, $2, $3)",
    &[
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Bool,
    ],
);

static RING_DOORBELL: TypedStatement = TypedStatement::new(
    "feed_sequencer_ring_doorbell",
    "WITH pos AS ( \
         SELECT coalesce((SELECT next_position - 1 FROM perennial.perennial_feed_counter), 0) AS last \
     ) \
     SELECT pos.last, perennial.perennial_owe_notice($1, pos.last::text) FROM pos",
    &[ParameterType::Text],
);

/// Owes the doorbell notice of a pass that moved groups, and reads the last
/// position of the feed, in one SQL statement inside the transaction of the pass.
///
/// Errors: [`SequencerError`]; the transaction stays open for its caller to
/// roll back.
async fn ring_and_read_last(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<i64, SequencerError> {
    let rows = query_in(
        transaction,
        log,
        &RING_DOORBELL.bind().value(&FEED_DOORBELL_CHANNEL).finish(),
        deadline,
    )
    .await
    .map_err(SequencerError::NotCommitted)?;
    Ok(column(
        &one_row(rows, &RING_DOORBELL)?,
        &RING_DOORBELL,
        "last",
    )?)
}

/// Runs one sequencer transaction and commits it synchronously.
///
/// Effects: moves at most `batch` writing transactions of pending groups that `scope` holds, and
/// takes none more once their packed events have [`FEED_SEQUENCE_BYTES`];
/// when groups moved, owes one notice on [`FEED_DOORBELL_CHANNEL`] and reads
/// the last position of the feed in the same transaction, and pokes the notice pump of `notice_pump` after the
/// commit. It does not loop, never retries and takes no lock that a writer
/// takes.
///
/// Errors: [`SequencerError`]. After a refusal or a failed commit, every group
/// stays pending.
pub async fn sequence_once(
    pool: &CorePool,
    log: StatementLog,
    batch: SequenceBatch,
    scope: SequenceScope,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<SequencerOutcome, SequencerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            SequencerError::NotCommitted(StatementFailure::NotSent {
                statement: SEQUENCE.name(),
                cause: perennial_core_db::db::NotSentCause::Checkout(cause),
            })
        })?;
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(SequencerError::NotCommitted)?;
    let _set = execute_in(
        &mut transaction,
        log,
        &SET_SYNCHRONOUS_COMMIT.bind().finish(),
        deadline,
    )
    .await
    .map_err(SequencerError::NotCommitted)?;
    let rows = query_in(
        &mut transaction,
        log,
        &SEQUENCE
            .bind()
            .value(&batch.get())
            .value(&(FEED_SEQUENCE_BYTES as i64))
            .value(&matches!(scope, SequenceScope::WholeTable))
            .finish(),
        deadline,
    )
    .await
    .map_err(SequencerError::NotCommitted)?;
    let row = one_row(rows, &SEQUENCE)?;
    let answer: i32 = column(&row, &SEQUENCE, "moved")?;
    let rows_left: bool = column(&row, &SEQUENCE, "rows_left")?;
    let outcome = match SequencerAnswer::from_stored(answer, rows_left)? {
        SequencerAnswer::Moved { groups, left } => SequencerOutcome::Moved {
            groups,
            left,
            last_position: ring_and_read_last(&mut transaction, log, deadline).await?,
        },
        SequencerAnswer::NothingInThisPart => SequencerOutcome::NothingInThisPart,
        SequencerAnswer::NothingPending => SequencerOutcome::NothingPending,
        SequencerAnswer::AnotherSequencerRuns => SequencerOutcome::AnotherSequencerRuns,
        SequencerAnswer::CounterRowMissing => SequencerOutcome::CounterRowMissing,
    };
    transaction.commit(deadline).await.map_err(|failure| {
        match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => SequencerError::OutcomeUnknown(failure),
            FailedTransactionOutcome::NotCommitted => SequencerError::NotCommitted(failure),
        }
    })?;
    if let (SequencerOutcome::Moved { .. }, Some(open_pools)) = (outcome, notice_pump) {
        NoticePump::poke(open_pools);
    }
    Ok(outcome)
}

#[cfg(any(test, feature = "test-support"))]
/// The most sequencer transactions that [`sequence_until_idle`] runs.
pub(crate) const SEQUENCE_PASS_LIMIT: u32 = 10_000;

#[cfg(any(test, feature = "test-support"))]
/// Why [`sequence_until_idle`] stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleStop {
    NothingPending,
    AnotherSequencerRuns,
    CounterRowMissing,
    /// [`SEQUENCE_PASS_LIMIT`] passes ran and groups were still moving.
    PassLimitReached,
}

#[cfg(any(test, feature = "test-support"))]
/// What [`sequence_until_idle`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UntilIdle {
    pub passes: u32,
    pub groups_moved: u64,
    pub stopped_by: IdleStop,
}

#[cfg(any(test, feature = "test-support"))]
/// Runs sequencer transactions until no group is pending, another sequencer
/// holds the lock, the counter row is missing, or [`SEQUENCE_PASS_LIMIT`]
/// passes ran.
///
/// Errors: the first [`SequencerError`]; the passes before it stay committed.
pub async fn sequence_until_idle(
    pool: &CorePool,
    log: StatementLog,
    batch: SequenceBatch,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<UntilIdle, SequencerError> {
    let mut passes = 0_u32;
    let mut groups_moved = 0_u64;
    while passes < SEQUENCE_PASS_LIMIT {
        passes += 1;
        let stopped_by = match sequence_once(
            pool,
            log,
            batch,
            SequenceScope::FromTheLastPass,
            notice_pump,
        )
        .await?
        {
            SequencerOutcome::Moved { groups, .. } => {
                groups_moved += u64::from(groups);
                continue;
            }
            SequencerOutcome::NothingInThisPart => continue,
            SequencerOutcome::NothingPending => IdleStop::NothingPending,
            SequencerOutcome::AnotherSequencerRuns => IdleStop::AnotherSequencerRuns,
            SequencerOutcome::CounterRowMissing => IdleStop::CounterRowMissing,
        };
        return Ok(UntilIdle {
            passes,
            groups_moved,
            stopped_by,
        });
    }
    Ok(UntilIdle {
        passes,
        groups_moved,
        stopped_by: IdleStop::PassLimitReached,
    })
}
