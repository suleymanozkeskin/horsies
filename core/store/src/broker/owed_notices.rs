//! The drain of the owed notices (`perennial_send_owed_notices`) and the watch of the
//! commits of the caller's transactions.
//!
//! A write owes its notices in `perennial_notice_outbox` (`perennial_owe_notice`)
//! in its own transaction. A drain (`perennial_send_owed_notices`) sends the
//! committed ones in a transaction of its own that commits with
//! `synchronous_commit` off, so it holds PostgreSQL's notify lock for its
//! queue insert and its commit record only, never across a WAL flush or a
//! wait for the synchronous standbys. A drain of any process sends every
//! committed owed notice, its own or another process's.
//!
//! The pump of a handle ([`NoticePump`]) runs at most one drain run at a
//! time. A poke starts a run when none runs. A poke during a run makes the
//! run drain once more after its current drain, so the rows of a write that
//! committed after that drain read the outbox go out with the next one. Each
//! write of the core that can owe a notice pokes the pump of its pools after its
//! commit, a worker pokes it once in each claim poll interval, and the pump itself
//! when a watched caller's transaction commits. The close of
//! a handle lets the run that drains end, and starts no other one, before its pools
//! close ([`NoticePump::finish_runs`]). When its pump was poked, it drains once more.
//!
//! A write that is one statement sent alone can tell its notice itself, with a
//! `pg_notify` that follows it on the same connection. It owes no row and starts no drain
//! ([`crate::broker::enqueue_task::NoticeDrain::told_by_the_write`]). When its process dies between
//! the two, the claim poll of a worker finds the entry.
//!
//! The watch of a caller's transaction: a send or rerun in the caller's
//! transaction owes its notices in that transaction, which the core does not
//! commit. The pump reads the status of each watched transaction
//! (`pg_xact_status`): the first read at once, each next one after twice the
//! last delay, the first delay being the duration of the first read (one
//! round trip, at least [`COMMIT_WATCH_SHORTEST_DELAY`]). A commit pokes a
//! drain and ends the watch; an abort, an unknown status, or a delay that
//! reaches [`COMMIT_WATCH_SPAN`] ends it with no drain: then the notices go
//! out with the next drain of any process, and a listener's own poll reads
//! the state in the meantime.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::broker::core_rows::column;
use crate::broker::pools::OpenPools;
use crate::history::rerun::caller::CallerTransactionId;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CheckoutClass, CorePool, ParameterType, StatementFailure, TypedStatement, WorkDeadline,
};
use perennial_core_db::process_runtime::spawn_on_process_runtime;
use perennial_core_model::caught_future::{caught, Panicked};
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;

/// The most bytes that the notices of one drain hold in the backend's
/// memory until its commit.
pub(crate) const DRAIN_MEMORY_BOUND_BYTES: usize = 8 * 1024 * 1024;

/// pg_notify refuses a payload of 8000 bytes or more.
const NOTICE_PAYLOAD_LIMIT_BYTES: usize = 8_000;

/// The owed rows that one drain takes: [`DRAIN_MEMORY_BOUND_BYTES`] of
/// notices of the largest payload.
pub const DRAIN_ROW_LIMIT: i32 = (DRAIN_MEMORY_BOUND_BYTES / NOTICE_PAYLOAD_LIMIT_BYTES) as i32;

/// The most owed rows (the bound of `perennial_owe_notice`).
pub(crate) const OUTBOX_ROW_BOUND: u32 = 65_536;

/// The drains of one run: the outbox bound over [`DRAIN_ROW_LIMIT`],
/// rounded up, and one more for the overflowed channels. A run that reaches
/// it ends; the next poke starts a new run.
pub(crate) const DRAINS_PER_RUN: u32 = OUTBOX_ROW_BOUND.div_ceil(DRAIN_ROW_LIMIT as u32) + 1;

/// The longest the pump watches one caller's transaction: the claim poll of
/// a worker that reads no doorbell ([`CLAIM_POLL_INTERVAL`]).
pub const COMMIT_WATCH_SPAN: Duration = CLAIM_POLL_INTERVAL;

/// The shortest delay between two reads of a watched transaction.
pub(crate) const COMMIT_WATCH_SHORTEST_DELAY: Duration = Duration::from_millis(1);

/// The most caller's transactions that one pump watches at once. One read
/// carries every due id. A transaction above the bound is not watched.
pub(crate) const MAX_WATCHED_COMMITS: usize = 1_024;

/// The drain: `$1` the most rows to take.
static SEND_OWED_NOTICES: TypedStatement = TypedStatement::new(
    "send_owed_notices",
    "SELECT notices_sent, gap_rows_taken FROM perennial.perennial_send_owed_notices($1)",
    &[ParameterType::Int4],
);

/// The status of each watched transaction: `$1` the ids, as `bigint`.
static CALLER_TRANSACTION_STATUS: TypedStatement = TypedStatement::new(
    "caller_transaction_status",
    "SELECT u.id, pg_xact_status(u.id::text::xid8) AS status \
     FROM pg_catalog.unnest($1::bigint[]) AS u(id)",
    &[ParameterType::Int8Array],
);

/// What one drain took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DrainTaken {
    pub notices: u32,
    pub(crate) gap_rows: u32,
}

impl DrainTaken {
    /// Whether the drain took as many rows as it may, so more can be left.
    fn took_the_limit(self) -> bool {
        let limit = DRAIN_ROW_LIMIT as u32;
        self.notices == limit || self.gap_rows == limit
    }
}

/// Why a drain sent nothing.
#[derive(Debug, thiserror::Error)]
pub enum DrainError {
    /// The statement failed: nothing was sent, or (`OutcomeUnknown`) the
    /// drain may have committed. Rows that it did not delete stay owed.
    #[error("the drain of the owed notices failed: {0}")]
    Statement(#[from] StatementFailure),
    /// The drain committed, but its row is outside the contract of
    /// `perennial_send_owed_notices`.
    #[error("the drain of the owed notices answered a row outside its contract: {0}")]
    Row(#[from] RowDecodeError),
}

/// One drain on `pool` within `deadline`: at most [`DRAIN_ROW_LIMIT`] owed
/// rows and [`DRAIN_ROW_LIMIT`] overflow rows. It sends their notices at its
/// commit.
///
/// Errors: [`DrainError`]; the rows that it did not take stay owed.
pub(crate) async fn drain_once(
    pool: &CorePool,
    deadline: WorkDeadline,
) -> Result<DrainTaken, DrainError> {
    let limit = DRAIN_ROW_LIMIT;
    let statement = &SEND_OWED_NOTICES;
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &statement.bind().value(&limit).finish(),
            deadline,
        )
        .await?;
    let shape = |reason: String| RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    };
    let [row] = rows.as_slice() else {
        return Err(shape(format!("{} rows; the function returns one", rows.len())).into());
    };
    let count = |name: &'static str| -> Result<u32, DrainError> {
        let value: i32 = column(row, statement, name)?;
        u32::try_from(value).map_err(|_negative| shape(format!("{name} is {value}")).into())
    };
    Ok(DrainTaken {
        notices: count("notices_sent")?,
        gap_rows: count("gap_rows_taken")?,
    })
}

/// How a drain run ended.
#[derive(Debug)]
pub enum DrainRunEnd {
    /// The last drain took less than its limit: no committed owed row was
    /// left when it read the outbox.
    Emptied { drains: u32 },
    /// [`DRAINS_PER_RUN`] drains each took their limit; rows may be left.
    DrainBoundReached,
    /// A drain failed after `drains` drains; its rows stay owed.
    Failed { drains: u32, error: DrainError },
}

/// The deadline of the drains of one run.
#[derive(Clone, Copy, Debug)]
pub enum RunDeadline {
    /// Each drain within the caller-work deadline of the pool from its
    /// start.
    EachDrain,
    /// Every drain within this one deadline (the final drain of a close).
    Shared(WorkDeadline),
}

/// Drains on `pool` until a drain takes less than its limit, at most
/// [`DRAINS_PER_RUN`] times, each within `deadline`.
pub async fn drain_run(pool: &CorePool, deadline: RunDeadline) -> DrainRunEnd {
    let mut drains: u32 = 0;
    while drains < DRAINS_PER_RUN {
        let drain_deadline = match deadline {
            RunDeadline::EachDrain => pool.caller_work_deadline(),
            RunDeadline::Shared(shared) => shared,
        };
        match drain_once(pool, drain_deadline).await {
            Ok(taken) => {
                drains += 1;
                if !taken.took_the_limit() {
                    return DrainRunEnd::Emptied { drains };
                }
            }
            Err(error) => return DrainRunEnd::Failed { drains, error },
        }
    }
    DrainRunEnd::DrainBoundReached
}

/// Logs the end of a run that left owed rows: they wait for the next drain
/// of any process.
pub(crate) fn log_drain_run_end(end: &DrainRunEnd) {
    match end {
        DrainRunEnd::Emptied { .. } => {}
        DrainRunEnd::DrainBoundReached => tracing::warn!(
            drains = DRAINS_PER_RUN,
            "the drain of the owed notices took its limit {DRAINS_PER_RUN} times; the rows left \
             wait for the next drain",
        ),
        DrainRunEnd::Failed { drains, error } => tracing::warn!(
            drains,
            error = %error,
            "the drain of the owed notices failed: {error}; the rows left wait for the next drain",
        ),
    }
}

/// The stage of the drain runs of a pump.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunStage {
    /// No run.
    Idle,
    /// A run drains; `poked` records a poke since its current drain started.
    Running { poked: bool },
    /// The handle closes: this run is the last one. `poked` as for `Running`: a poke
    /// before its end still gets its drain.
    LastRun { poked: bool },
    /// The handle closed: no run starts.
    Closed,
}

impl RunStage {
    const fn is_running(self) -> bool {
        match self {
            Self::Running { .. } | Self::LastRun { .. } => true,
            Self::Idle | Self::Closed => false,
        }
    }

    /// The stage after a run stopped. Pure.
    const fn after_the_run(self) -> Self {
        match self {
            Self::Idle | Self::Running { .. } => Self::Idle,
            Self::LastRun { .. } | Self::Closed => Self::Closed,
        }
    }
}

/// The status of a watched transaction, as `pg_xact_status` reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransactionStatus {
    Committed,
    Aborted,
    InProgress,
    /// NULL: the transaction is too old for the server to know its status.
    Unknown,
}

/// One watched transaction.
#[derive(Clone, Copy, Debug)]
struct WatchedCommit {
    transaction: CallerTransactionId,
    /// When the watch ends with no read that saw the commit.
    ends_at: Instant,
    /// The delay before the next read: `None` before the first read.
    delay: Option<Duration>,
    next_read_at: Instant,
}

/// The watched transactions of a pump and whether its watch task runs.
#[derive(Default)]
struct WatchList {
    entries: Vec<WatchedCommit>,
    task_running: bool,
    /// The close of the handle stopped the watch: no new watch starts.
    closed: bool,
}

/// What a request to watch a caller's transaction did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchStart {
    /// The transaction is watched.
    Watching,
    /// The statement wrote no task: nothing to watch.
    NothingOwed,
    /// The handle has no open pools: nothing is watched.
    HandleIdle,
    /// [`MAX_WATCHED_COMMITS`] transactions are watched: this one is not.
    ListFull,
    /// The runtime of the process refused the watch task (a fork without
    /// exec after its start): nothing is watched.
    RuntimeRefused,
}

/// The counts of a pump since it was built.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PumpCounts {
    /// Pokes: writes that ended, turns of a claim loop, watched commits.
    pub pokes: u64,
    /// Drain runs that ended.
    pub runs: u64,
    /// Drains that committed.
    pub drains: u64,
    /// Reads of the watched transactions.
    pub(crate) watch_reads: u64,
    /// Watches that saw their commit.
    pub(crate) watches_committed: u64,
    /// Watches that ended at an abort, an unknown status or the end of
    /// their span.
    pub(crate) watches_ended_without_commit: u64,
}

/// The counters behind [`PumpCounts`].
#[derive(Default)]
struct PumpCounters {
    pokes: AtomicU64,
    runs: AtomicU64,
    drains: AtomicU64,
    watch_reads: AtomicU64,
    watches_committed: AtomicU64,
    watches_ended_without_commit: AtomicU64,
}

/// Adds `by` to `counter`.
fn add(counter: &AtomicU64, by: u64) {
    let _previous = counter.fetch_add(by, Ordering::Relaxed);
}

/// What the watch task does next.
enum WatchStep {
    /// No transaction is watched: the task ends.
    Done,
    /// No read is due before this time.
    SleepUntil(Instant),
    /// Read these transactions now.
    Read(Vec<CallerTransactionId>),
}

/// The drain runs and the commit watch of one handle's open pools.
pub struct NoticePump {
    stage: Mutex<RunStage>,
    watch: Mutex<WatchList>,
    /// Stops the watch task at the close of the handle.
    watch_stop: CancellationToken,
    /// Holds one permit after a poke, for [`NoticePump::next_poke`].
    poked: Notify,
    /// Wakes [`NoticePump::stop_watch`] when the watch task ends.
    watch_done: Notify,
    /// Wakes [`NoticePump::finish_runs`] when the last run ends.
    last_run_done: Notify,
    counters: PumpCounters,
    death: PumpDeath,
    /// A test makes the next drain run panic.
    #[cfg(any(test, feature = "test-support"))]
    panic_at_next_run: std::sync::atomic::AtomicBool,
}

/// The first panic of a task of a pump: its text, and the signal that it
/// raised. A worker that serves reads it, and stops with the pump named.
#[derive(Default)]
struct PumpDeath {
    cause: Mutex<Option<String>>,
    raised: CancellationToken,
}

/// Locks a mutex of the pump. A poisoned lock means a panic while it was
/// held, which already crashed its thread loudly; every critical section
/// leaves the value whole, so the value is used as it is.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The pool that a pump drains and reads on.
pub trait PumpPool: Send + Sync + 'static {
    fn pump(&self) -> &NoticePump;
    fn pool(&self) -> &CorePool;
}

impl Default for NoticePump {
    fn default() -> NoticePump {
        NoticePump::new()
    }
}

impl NoticePump {
    pub fn new() -> NoticePump {
        NoticePump {
            stage: Mutex::new(RunStage::Idle),
            watch: Mutex::new(WatchList::default()),
            watch_stop: CancellationToken::new(),
            poked: Notify::new(),
            watch_done: Notify::new(),
            last_run_done: Notify::new(),
            counters: PumpCounters::default(),
            death: PumpDeath::default(),
            #[cfg(any(test, feature = "test-support"))]
            panic_at_next_run: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Wakes the waiter of [`NoticePump::next_poke`] and starts no drain: for
    /// a write whose process drains its own notices.
    pub fn note_write_elsewhere(&self) {
        self.poked.notify_one();
    }

    /// Resolves at the next poke, or at once when a poke came since the last
    /// call returned: several pokes between two calls are one. One task waits
    /// here at a time: a poke wakes one waiter.
    pub async fn next_poke(&self) {
        self.poked.notified().await;
    }

    /// Resolves with the text of the panic when a task of this pump
    /// panicked. A task that panics leaves its stage free, so a later poke
    /// starts a new run; the panic is reported here and logged once.
    pub async fn died(&self) -> String {
        self.death.raised.cancelled().await;
        lock(&self.death.cause)
            .clone()
            .unwrap_or_else(|| "the pump panicked".to_owned())
    }

    /// Notes the panic `text` of a task of this pump.
    fn record_death(&self, text: String) {
        tracing::error!(
            cause = %text,
            "a task of the notice pump panicked ({text}); its owed notices wait for the next drain"
        );
        let mut cause = lock(&self.death.cause);
        if cause.is_none() {
            *cause = Some(text);
        }
        drop(cause);
        self.death.raised.cancel();
    }

    /// Panics when a test asked the next drain run to panic.
    #[cfg(any(test, feature = "test-support"))]
    fn panic_if_a_test_asks(&self) {
        if self
            .panic_at_next_run
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            std::panic::resume_unwind(Box::new("the drain run was made to panic by a test"));
        }
    }

    /// A production build never panics at a drain run.
    #[cfg(not(any(test, feature = "test-support")))]
    fn panic_if_a_test_asks(&self) {}

    /// Makes the next drain run of this pump panic.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn panic_at_next_run_for_test(&self) {
        self.panic_at_next_run
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The counts since the pump was built.
    pub fn counts(&self) -> PumpCounts {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        PumpCounts {
            pokes: read(&self.counters.pokes),
            runs: read(&self.counters.runs),
            drains: read(&self.counters.drains),
            watch_reads: read(&self.counters.watch_reads),
            watches_committed: read(&self.counters.watches_committed),
            watches_ended_without_commit: read(&self.counters.watches_ended_without_commit),
        }
    }

    /// Holds the pump: it counts pokes and never drains, so a test that reads the
    /// notices a write owes finds them in the outbox.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn hold_for_test(&self) {
        *lock(&self.stage) = RunStage::Running { poked: false };
    }

    /// Whether a drain run runs or the watch task watches a transaction.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn is_busy(&self) -> bool {
        lock(&self.stage).is_running() || lock(&self.watch).task_running
    }

    /// Starts a drain run of `owner`'s pump when none runs; otherwise makes
    /// the running one drain once more. After [`NoticePump::finish_runs`] it does
    /// nothing: the rows wait for the next drain of any process. Never waits.
    ///
    /// It takes the one owner of the product, and not each [`PumpPool`]: each crate that
    /// calls a generic function compiles the whole drain again.
    pub fn poke(owner: &Arc<OpenPools>) {
        Self::poke_owner(owner);
    }

    /// [`NoticePump::poke`] for each owner.
    fn poke_owner<P: PumpPool>(owner: &Arc<P>) {
        add(&owner.pump().counters.pokes, 1);
        owner.pump().poked.notify_one();
        let start = {
            let mut stage = lock(&owner.pump().stage);
            match *stage {
                RunStage::Idle => {
                    *stage = RunStage::Running { poked: false };
                    true
                }
                RunStage::Running { .. } => {
                    *stage = RunStage::Running { poked: true };
                    false
                }
                RunStage::LastRun { .. } => {
                    *stage = RunStage::LastRun { poked: true };
                    false
                }
                RunStage::Closed => false,
            }
        };
        if !start {
            return;
        }
        let task = spawn_on_process_runtime(Self::run_caught(Arc::clone(owner)));
        match task {
            Ok(_detached) => {}
            Err(refusal) => {
                owner.pump().end_run();
                tracing::warn!(
                    error = %refusal,
                    "the drain of the owed notices did not start: {refusal}; the owed notices \
                     wait for the next drain",
                );
            }
        }
    }

    /// [`NoticePump::run`], with its panic caught: the stage is freed and
    /// the panic is the death of the pump.
    async fn run_caught<P: PumpPool>(owner: Arc<P>) {
        if let Err(Panicked(text)) = caught(Self::run(Arc::clone(&owner))).await {
            owner.pump().end_run();
            owner.pump().record_death(text);
        }
    }

    /// [`NoticePump::watch_task`], with its panic caught: the watch list is
    /// emptied and the panic is the death of the pump.
    async fn watch_caught<P: PumpPool>(owner: Arc<P>) {
        if let Err(Panicked(text)) = caught(Self::watch_task(Arc::clone(&owner))).await {
            let mut list = lock(&owner.pump().watch);
            list.entries.clear();
            list.task_running = false;
            drop(list);
            owner.pump().watch_done.notify_one();
            owner.pump().record_death(text);
        }
    }

    /// Drain runs until no poke came during the last one.
    async fn run<P: PumpPool>(owner: Arc<P>) {
        owner.pump().panic_if_a_test_asks();
        loop {
            let end = drain_run(owner.pool(), RunDeadline::EachDrain).await;
            log_drain_run_end(&end);
            let counters = &owner.pump().counters;
            add(&counters.runs, 1);
            add(
                &counters.drains,
                u64::from(match end {
                    DrainRunEnd::Emptied { drains } | DrainRunEnd::Failed { drains, .. } => drains,
                    DrainRunEnd::DrainBoundReached => DRAINS_PER_RUN,
                }),
            );
            let mut stage = lock(&owner.pump().stage);
            match *stage {
                RunStage::Running { poked: true } => *stage = RunStage::Running { poked: false },
                RunStage::LastRun { poked: true } => *stage = RunStage::LastRun { poked: false },
                RunStage::Running { poked: false }
                | RunStage::LastRun { poked: false }
                | RunStage::Idle
                | RunStage::Closed => {
                    drop(stage);
                    owner.pump().end_run();
                    return;
                }
            }
        }
    }

    /// Marks the run as stopped, and wakes [`NoticePump::finish_runs`].
    fn end_run(&self) {
        let mut stage = lock(&self.stage);
        *stage = stage.after_the_run();
        drop(stage);
        self.last_run_done.notify_one();
    }

    /// Lets the run that drains end, and starts no other one: the close of a handle
    /// calls this before its pools close, so no drain fails on a closed pool. The
    /// caller bounds the wait. Cancel-safe: the run stays the last one.
    pub(crate) async fn finish_runs(&self) {
        {
            let mut stage = lock(&self.stage);
            *stage = match *stage {
                RunStage::Idle | RunStage::Closed => RunStage::Closed,
                RunStage::Running { poked } | RunStage::LastRun { poked } => {
                    RunStage::LastRun { poked }
                }
            };
        }
        while lock(&self.stage).is_running() {
            self.last_run_done.notified().await;
        }
    }

    /// Watches the caller's transaction `transaction` on `owner`'s pool: a
    /// commit pokes a drain. Never waits.
    pub fn watch<P: PumpPool>(owner: &Arc<P>, transaction: CallerTransactionId) -> WatchStart {
        let now = Instant::now();
        let start_task = {
            let mut list = lock(&owner.pump().watch);
            if list.closed {
                return WatchStart::HandleIdle;
            }
            if list.entries.len() >= MAX_WATCHED_COMMITS {
                return WatchStart::ListFull;
            }
            list.entries.push(WatchedCommit {
                transaction,
                ends_at: now + COMMIT_WATCH_SPAN,
                delay: None,
                next_read_at: now,
            });
            match list.task_running {
                true => false,
                false => {
                    list.task_running = true;
                    true
                }
            }
        };
        if !start_task {
            return WatchStart::Watching;
        }
        match spawn_on_process_runtime(Self::watch_caught(Arc::clone(owner))) {
            Ok(_detached) => WatchStart::Watching,
            Err(refusal) => {
                let mut list = lock(&owner.pump().watch);
                list.entries.clear();
                list.task_running = false;
                tracing::warn!(
                    error = %refusal,
                    "the watch of the caller's commit did not start: {refusal}; its notices wait \
                     for the next drain",
                );
                WatchStart::RuntimeRefused
            }
        }
    }

    /// Stops the watch task and waits for it to end: the close of a handle
    /// calls this before its pools close, so no read of a watch and no
    /// warning of a failed read follows the close. A watch requested after
    /// the stop gets [`WatchStart::HandleIdle`].
    pub(crate) async fn stop_watch(&self) {
        {
            let mut list = lock(&self.watch);
            list.closed = true;
            list.entries.clear();
        }
        self.watch_stop.cancel();
        loop {
            if !lock(&self.watch).task_running {
                return;
            }
            self.watch_done.notified().await;
        }
    }

    /// Marks the watch task as ended after a stop and wakes
    /// [`NoticePump::stop_watch`]. The closed list accepts no new watch, so
    /// no other task can start while this runs.
    fn finish_stopped_watch(&self) {
        let mut list = lock(&self.watch);
        list.entries.clear();
        list.task_running = false;
        drop(list);
        self.watch_done.notify_one();
    }

    /// Reads the due watched transactions until none is watched. Each
    /// watch ends within [`COMMIT_WATCH_SPAN`], so the task ends that long
    /// after the last watch started. The stop cancels a sleep or a read
    /// before it settles, so a stopped watch logs nothing.
    async fn watch_task<P: PumpPool>(owner: Arc<P>) {
        loop {
            let due = match owner.pump().next_watch_step() {
                WatchStep::Done => {
                    owner.pump().watch_done.notify_one();
                    return;
                }
                WatchStep::SleepUntil(next) => {
                    tokio::select! {
                        () = owner.pump().watch_stop.cancelled() => {
                            owner.pump().finish_stopped_watch();
                            return;
                        }
                        () = tokio::time::sleep_until(next) => {}
                    }
                    continue;
                }
                WatchStep::Read(due) => due,
            };
            let started = Instant::now();
            let statuses = tokio::select! {
                () = owner.pump().watch_stop.cancelled() => {
                    owner.pump().finish_stopped_watch();
                    return;
                }
                statuses = read_statuses(owner.pool(), &due) => statuses,
            };
            if owner.pump().watch_stop.is_cancelled() {
                owner.pump().finish_stopped_watch();
                return;
            }
            add(&owner.pump().counters.watch_reads, 1);
            if matches!(&statuses, Err(StatusReadError::Statement(failure)) if failure.pool_is_closed())
            {
                owner.pump().end_watches_on_closed_pool();
                return;
            }
            let read_took = started.elapsed();
            let committed = owner.pump().settle_watch(&due, statuses, read_took);
            if committed {
                Self::poke_owner(&owner);
            }
        }
    }

    /// Ends every watch because the pool of the pump is closed: no later
    /// read can see a commit, so the watch task ends and a later watch starts
    /// a new task. Each ended watch counts as ended without a commit.
    fn end_watches_on_closed_pool(&self) {
        let mut list = lock(&self.watch);
        let ended = u64::try_from(list.entries.len()).unwrap_or(u64::MAX);
        list.entries.clear();
        list.task_running = false;
        add(&self.counters.watches_ended_without_commit, ended);
    }

    /// The next step of the watch task. An empty list ends the task here,
    /// under the lock, so a watch that starts later starts a new task.
    fn next_watch_step(&self) -> WatchStep {
        let mut list = lock(&self.watch);
        let now = Instant::now();
        let Some(next) = list.entries.iter().map(|entry| entry.next_read_at).min() else {
            list.task_running = false;
            return WatchStep::Done;
        };
        match next <= now {
            false => WatchStep::SleepUntil(next),
            true => WatchStep::Read(
                list.entries
                    .iter()
                    .filter(|entry| entry.next_read_at <= now)
                    .map(|entry| entry.transaction)
                    .collect(),
            ),
        }
    }

    /// Applies one read of `due` to the watch list: a commit, an abort or an
    /// unknown status ends the watch of its transaction, and so does a
    /// delay that reaches [`COMMIT_WATCH_SPAN`] or the end of its span; a
    /// failed read counts as `InProgress` for each. Returns whether a
    /// transaction committed.
    fn settle_watch(
        &self,
        due: &[CallerTransactionId],
        statuses: Result<HashMap<CallerTransactionId, TransactionStatus>, StatusReadError>,
        read_took: Duration,
    ) -> bool {
        let statuses: HashMap<CallerTransactionId, TransactionStatus> = match statuses {
            Ok(statuses) => statuses,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "the read of the watched caller's transactions failed: {error}; the next \
                     read follows after the next delay",
                );
                due.iter()
                    .map(|transaction| (*transaction, TransactionStatus::InProgress))
                    .collect()
            }
        };
        let now = Instant::now();
        let mut committed = false;
        let mut list = lock(&self.watch);
        list.entries.retain_mut(|entry| {
            #[cfg(any(test, feature = "test-support"))]
            SETTLE_WATCH_LOOKUPS.with(|count| count.set(count.get() + 1));
            let Some(status) = statuses.get(&entry.transaction) else {
                return true;
            };
            match status {
                TransactionStatus::Committed => {
                    committed = true;
                    add(&self.counters.watches_committed, 1);
                    false
                }
                TransactionStatus::Aborted | TransactionStatus::Unknown => {
                    add(&self.counters.watches_ended_without_commit, 1);
                    false
                }
                TransactionStatus::InProgress => {
                    let delay = entry
                        .delay
                        .map_or(read_took.max(COMMIT_WATCH_SHORTEST_DELAY), |delay| {
                            delay.saturating_mul(2)
                        });
                    let next_read_at = now + delay;
                    match delay >= COMMIT_WATCH_SPAN || next_read_at > entry.ends_at {
                        true => {
                            add(&self.counters.watches_ended_without_commit, 1);
                            false
                        }
                        false => {
                            entry.delay = Some(delay);
                            entry.next_read_at = next_read_at;
                            true
                        }
                    }
                }
            }
        });
        committed
    }
}

/// Why a read of the watched transactions failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StatusReadError {
    #[error("{0}")]
    Statement(#[from] StatementFailure),
    #[error("{0}")]
    Row(#[from] RowDecodeError),
}

/// The status of each of `transactions`, in one statement on `pool` within
/// its caller-work deadline.
///
/// Errors: [`StatusReadError`] for a failed statement, or a row outside the
/// contract of `pg_xact_status` (an id that was not asked, or a status that
/// it does not give).
async fn read_statuses(
    pool: &CorePool,
    transactions: &[CallerTransactionId],
) -> Result<HashMap<CallerTransactionId, TransactionStatus>, StatusReadError> {
    let statement = &CALLER_TRANSACTION_STATUS;
    let mut asked: HashMap<i64, CallerTransactionId> = HashMap::with_capacity(transactions.len());
    let mut ids = Vec::with_capacity(transactions.len());
    for transaction in transactions {
        let id = transaction.as_i64();
        asked.insert(id, *transaction);
        ids.push(id);
    }
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &statement.bind().value(&ids).finish(),
            pool.caller_work_deadline(),
        )
        .await?;
    let shape = |reason: String| RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    };
    let mut statuses = HashMap::with_capacity(rows.len());
    for row in &rows {
        let id: i64 = column(row, statement, "id")?;
        let status: Option<&str> = column(row, statement, "status")?;
        let transaction = asked
            .get(&id)
            .copied()
            .ok_or_else(|| shape(format!("the transaction {id} was not asked")))?;
        let status = match status {
            Some("committed") => TransactionStatus::Committed,
            Some("aborted") => TransactionStatus::Aborted,
            Some("in progress") => TransactionStatus::InProgress,
            None => TransactionStatus::Unknown,
            Some(other) => return Err(shape(format!("the status {other:?}")).into()),
        };
        statuses.insert(transaction, status);
    }
    Ok(statuses)
}

#[cfg(any(test, feature = "test-support"))]
std::thread_local! {
    static SETTLE_WATCH_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests;
