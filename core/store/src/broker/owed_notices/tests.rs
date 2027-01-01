//! The drain runs, the pump and the commit watch.
//!
//! - The drain and pump tests owe notices with plain SQL on the database of
//!   the test and drain on a core pool of it.
//! - The watch tests owe a notice in an open transaction of a direct
//!   connection and watch its id; a listener connection reads what goes out.
//! - The settle tests run on a pump with no pool, under a paused clock.

use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::broker::pools::core_pool_for_test_url;
use crate::test_support::owed_notices::pump_until_idle;
use crate::test_support::sql::{self, TestPool};
use crate::test_support::{connect, core_handle, listening_connection, migrated_pool};

/// The channel of the owed notices of these tests.
const CHANNEL: &str = "owed_notices_test";

/// Owe `$2` notices on the channel `$1`, with the payloads 1 to `$2`.
const OWE_SERIES_SQL: &str =
    "SELECT perennial.perennial_owe_notice($1, g::text) FROM generate_series(1, $2) AS g";

/// Owed rows with the ids 1 to `$1`, inserted as earlier writes left them.
const OUTBOX_SERIES_SQL: &str = "
    INSERT INTO perennial.perennial_notice_outbox (id, channel, payload)
    SELECT g, 'owed_notices_test', g::text FROM generate_series(1, $1) AS g
";

/// The owed rows.
const OUTBOX_ROWS_SQL: &str = "SELECT count(*) FROM perennial.perennial_notice_outbox";

/// Holds the outbox against every drain and every owing write.
const LOCK_OUTBOX_SQL: &str =
    "BEGIN; LOCK TABLE perennial.perennial_notice_outbox IN ACCESS EXCLUSIVE MODE";

/// The id of the open transaction, which the statement before gave one.
const TRANSACTION_ID_SQL: &str = "SELECT pg_current_xact_id()::text::bigint";

/// The longest a test waits for a notice that a drain sends.
const NOTICE_BOUND: Duration = Duration::from_secs(2);

/// The bound of a watched commit's notice: well within the poll of a
/// listener that reads no notice ([`COMMIT_WATCH_SPAN`]).
const WATCHED_NOTICE_BOUND: Duration = Duration::from_secs(1);

/// The longest wait for a drain that went on past its deadline: it ends within milliseconds
/// after its lock is free, also on a loaded host.
const LATE_DRAIN_BOUND: Duration = Duration::from_secs(30);

/// The deadline of a drain that the held outbox blocks.
const BLOCKED_DRAIN_DEADLINE: Duration = Duration::from_millis(300);

/// A pump and the pool it drains on.
struct Owner {
    pump: NoticePump,
    pool: CorePool,
}

impl PumpPool for Owner {
    fn pump(&self) -> &NoticePump {
        &self.pump
    }

    fn pool(&self) -> &CorePool {
        &self.pool
    }
}

fn owner(pool: &TestPool) -> Arc<Owner> {
    Arc::new(Owner {
        pump: NoticePump::new(),
        pool: core_pool_for_test_url(pool.url()),
    })
}

/// Owes `count` notices on [`CHANNEL`] in one committed statement.
async fn owe(pool: &TestPool, count: i32) {
    let _owed = sql::query(OWE_SERIES_SQL)
        .bind(CHANNEL)
        .bind(count)
        .execute(pool)
        .await
        .expect("owe the notices");
}

async fn outbox_rows(pool: &TestPool) -> i64 {
    sql::query_scalar(OUTBOX_ROWS_SQL)
        .fetch_one(pool)
        .await
        .expect("count the owed rows")
}

/// The next notice on `receiver` within `bound`.
async fn next_notice(
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
    bound: Duration,
) -> Option<(String, String)> {
    tokio::time::timeout(bound, receiver.recv())
        .await
        .ok()
        .flatten()
}

fn notice(payload: &str) -> Option<(String, String)> {
    Some((CHANNEL.to_owned(), payload.to_owned()))
}

/// A connection that holds the outbox in an open transaction.
async fn hold_the_outbox(pool: &TestPool) -> tokio_postgres::Client {
    let holder = connect(pool.url()).await;
    holder
        .batch_execute(LOCK_OUTBOX_SQL)
        .await
        .expect("hold the outbox");
    holder
}

// ---------------------------------------------------------------------------
// The drain and the drain run
// ---------------------------------------------------------------------------

#[tokio::test]
async fn one_drain_answers_the_rows_it_took() {
    let pool = migrated_pool().await;
    owe(&pool, 3).await;
    let core = core_pool_for_test_url(pool.url());
    let taken = drain_once(&core, core.caller_work_deadline())
        .await
        .expect("the drain commits");
    assert_eq!(
        taken,
        DrainTaken {
            notices: 3,
            gap_rows: 0
        }
    );
    assert_eq!(outbox_rows(&pool).await, 0);
}

/// A drain that takes its limit is followed by another; the run ends at the
/// first drain that takes less.
#[tokio::test]
async fn a_drain_run_drains_until_a_drain_takes_less_than_its_limit() {
    let pool = migrated_pool().await;
    owe(&pool, DRAIN_ROW_LIMIT + 1).await;
    let core = core_pool_for_test_url(pool.url());
    assert!(matches!(
        drain_run(&core, RunDeadline::EachDrain).await,
        DrainRunEnd::Emptied { drains: 2 }
    ));
    assert_eq!(outbox_rows(&pool).await, 0);
}

/// A run whose every drain takes its limit ends after [`DRAINS_PER_RUN`]
/// drains and leaves the rest owed.
#[tokio::test]
async fn a_drain_run_ends_at_its_drain_bound() {
    let pool = migrated_pool().await;
    let rows = i64::from(DRAINS_PER_RUN) * i64::from(DRAIN_ROW_LIMIT) + 1;
    let _inserted = sql::query(OUTBOX_SERIES_SQL)
        .bind(rows)
        .execute(&pool)
        .await
        .expect("insert the owed rows");
    let core = core_pool_for_test_url(pool.url());
    assert!(matches!(
        drain_run(&core, RunDeadline::EachDrain).await,
        DrainRunEnd::DrainBoundReached
    ));
    assert_eq!(outbox_rows(&pool).await, 1);
}

/// A drain that waits for a lock past its deadline fails for its caller, and its rows stay
/// owed while it waits. No cancel ends it: when the lock is free, it takes them.
#[tokio::test]
async fn a_drain_past_its_deadline_fails_and_takes_its_rows_when_the_lock_is_free() {
    let pool = migrated_pool().await;
    owe(&pool, 3).await;
    let holder = hold_the_outbox(&pool).await;
    let core = core_pool_for_test_url(pool.url());
    let end = drain_run(
        &core,
        RunDeadline::Shared(WorkDeadline::caller_work(BLOCKED_DRAIN_DEADLINE)),
    )
    .await;
    assert!(
        matches!(end, DrainRunEnd::Failed { drains: 0, .. }),
        "{end:?}"
    );
    let owed: i64 = holder
        .query_one(OUTBOX_ROWS_SQL, &[])
        .await
        .expect("count the owed rows in the session that holds them")
        .get(0);
    assert_eq!(owed, 3);
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("release the outbox");
    tokio::time::timeout(LATE_DRAIN_BOUND, async {
        while outbox_rows(&pool).await != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the late drain takes the rows");
}

// ---------------------------------------------------------------------------
// The pump
// ---------------------------------------------------------------------------

/// A poke starts a run that sends the committed owed notices, in order.
#[tokio::test]
async fn a_poke_starts_a_run_that_sends_the_owed_notices() {
    let pool = migrated_pool().await;
    let (_listener, mut receiver) = listening_connection(pool.url(), &[CHANNEL]).await;
    owe(&pool, 2).await;
    let owner = owner(&pool);
    NoticePump::poke_owner(&owner);
    assert_eq!(next_notice(&mut receiver, NOTICE_BOUND).await, notice("1"));
    assert_eq!(next_notice(&mut receiver, NOTICE_BOUND).await, notice("2"));
    pump_until_idle(&owner.pump).await;
    assert_eq!(owner.pump.counts().runs, 1);
}

/// A drain run that panics is the death of the pump: the pump reports the
/// panic text, frees its stage, and the next poke sends the owed notices.
#[tokio::test]
async fn a_drain_run_that_panics_is_the_death_of_the_pump_and_the_next_poke_drains() {
    let pool = migrated_pool().await;
    let (_listener, mut receiver) = listening_connection(pool.url(), &[CHANNEL]).await;
    owe(&pool, 1).await;
    let owner = owner(&pool);
    owner.pump.panic_at_next_run_for_test();
    NoticePump::poke_owner(&owner);
    let cause = tokio::time::timeout(NOTICE_BOUND, owner.pump.died())
        .await
        .expect("the pump reports its death");
    assert_eq!(cause, "the drain run was made to panic by a test");
    assert_eq!(*lock(&owner.pump.stage), RunStage::Idle);
    NoticePump::poke_owner(&owner);
    assert_eq!(next_notice(&mut receiver, NOTICE_BOUND).await, notice("1"));
}

/// Pokes during a run make it drain once more, once: two runs in all.
#[tokio::test]
async fn pokes_during_a_run_make_it_drain_once_more() {
    let pool = migrated_pool().await;
    let holder = hold_the_outbox(&pool).await;
    let owner = owner(&pool);
    NoticePump::poke_owner(&owner);
    NoticePump::poke_owner(&owner);
    NoticePump::poke_owner(&owner);
    assert_eq!(*lock(&owner.pump.stage), RunStage::Running { poked: true });
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("release the outbox");
    pump_until_idle(&owner.pump).await;
    assert_eq!(owner.pump.counts().runs, 2);
}

/// A poke of the pump of a handle: the notices that the database owes go out
/// with no other drain.
#[tokio::test]
async fn a_poke_of_the_pump_of_a_handle_sends_the_owed_notices() {
    let pool = migrated_pool().await;
    let (_listener, mut receiver) = listening_connection(pool.url(), &[CHANNEL]).await;
    owe(&pool, 1).await;
    let handle = core_handle(pool.url());
    let open = handle.pools().expect("the pools open");
    NoticePump::poke(&open);
    assert_eq!(next_notice(&mut receiver, NOTICE_BOUND).await, notice("1"));
    pump_until_idle(open.notices()).await;
    let _closed = handle.close().await;
}

/// The close of a handle whose pump was poked drains once more before its
/// pools close.
#[tokio::test]
async fn the_close_of_a_handle_drains_the_owed_notices() {
    let pool = migrated_pool().await;
    let handle = core_handle(pool.url());
    let open = handle.pools().expect("the pools open");
    NoticePump::poke(&open);
    pump_until_idle(open.notices()).await;
    owe(&pool, 2).await;
    assert_eq!(outbox_rows(&pool).await, 2);
    let _closed = handle.close().await;
    assert_eq!(outbox_rows(&pool).await, 0);
}

/// The close waits for the drain that runs in the background: the pools close after
/// it, so it does not fail on a closed pool. The close starts no other run, and a poke
/// after it starts none.
#[tokio::test]
async fn the_close_of_a_handle_lets_the_running_drain_end_and_starts_no_other() {
    let pool = migrated_pool().await;
    let handle = Arc::new(core_handle(pool.url()));
    let open = handle.pools().expect("the pools open");
    open.notices().hold_for_test();
    let closing = tokio::spawn({
        let handle = Arc::clone(&handle);
        async move { handle.close().await }
    });
    tokio::time::sleep(BLOCKED_DRAIN_DEADLINE).await;
    assert!(!closing.is_finished(), "the close waits for the run");

    open.notices().end_run();
    let closed = tokio::time::timeout(NOTICE_BOUND, closing)
        .await
        .expect("the close goes on after the run")
        .expect("the close does not panic");
    assert!(matches!(closed, crate::broker::pools::CloseOutcome::Closed));

    NoticePump::poke(&open);
    assert!(!open.notices().is_busy(), "a poke after the close");
}

/// The close of a handle on which no write ended and no commit was watched
/// does not drain: its pools owe nothing, and a read-only role could not.
#[tokio::test]
async fn the_close_of_a_handle_that_wrote_nothing_does_not_drain() {
    let pool = migrated_pool().await;
    let handle = core_handle(pool.url());
    let open = handle.pools().expect("the pools open");
    owe(&pool, 2).await;
    let _closed = handle.close().await;
    assert_eq!(open.notices().counts().pokes, 0);
    assert_eq!(outbox_rows(&pool).await, 2);
}

/// An `Idle` handle (closed) has no pump: a poke opens no pool, and a
/// watch watches nothing.
#[tokio::test]
async fn an_idle_handle_pokes_and_watches_nothing() {
    let pool = migrated_pool().await;
    let handle = core_handle(pool.url());
    let _closed = handle.close().await;
    handle.poke_notices();
    assert_eq!(
        handle.watch_commit(CallerTransactionId::for_test(1)),
        WatchStart::HandleIdle
    );
    assert!(matches!(
        handle.close().await,
        crate::broker::pools::CloseOutcome::AlreadyIdle
    ));
}

/// The close of a handle stops the watch of a caller's transaction: the
/// wait is bounded, the pump is not busy after the close, and no watch
/// read follows it (a read against the closed pool would log a warning).
#[tokio::test]
async fn the_close_of_a_handle_stops_the_watch_of_a_caller_transaction() {
    let pool = migrated_pool().await;
    let caller = connect(pool.url()).await;
    let transaction = owe_in_open_transaction(&caller).await;
    let handle = core_handle(pool.url());
    let open = handle.pools().expect("the pools open");
    assert_eq!(handle.watch_commit(transaction), WatchStart::Watching);
    let closed = tokio::time::timeout(WATCHED_NOTICE_BOUND, handle.close())
        .await
        .expect("the close waits for the watcher");
    assert!(matches!(closed, crate::broker::pools::CloseOutcome::Closed));
    assert!(
        !open.notices().is_busy(),
        "the watcher runs after the close"
    );
    let reads = open.notices().counts().watch_reads;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        open.notices().counts().watch_reads,
        reads,
        "the watcher read after the close"
    );
    caller.batch_execute("ROLLBACK").await.expect("roll back");
}

// ---------------------------------------------------------------------------
// The watch of a caller's transaction
// ---------------------------------------------------------------------------

/// Owes one notice in an open transaction of `caller` and answers its id.
async fn owe_in_open_transaction(caller: &tokio_postgres::Client) -> CallerTransactionId {
    caller
        .batch_execute(&format!(
            "BEGIN; SELECT perennial.perennial_owe_notice('{CHANNEL}', 'watched')"
        ))
        .await
        .expect("owe a notice in an open transaction");
    let id: i64 = caller
        .query_one(TRANSACTION_ID_SQL, &[])
        .await
        .expect("read the transaction id")
        .get(0);
    CallerTransactionId::for_test(id)
}

/// The commit of a watched transaction pokes a drain: its notice goes out
/// well within the poll of a listener.
#[tokio::test]
async fn a_watched_commit_sends_its_notices_well_within_the_listener_poll() {
    let pool = migrated_pool().await;
    let (_listener, mut receiver) = listening_connection(pool.url(), &[CHANNEL]).await;
    let caller = connect(pool.url()).await;
    let transaction = owe_in_open_transaction(&caller).await;
    let owner = owner(&pool);
    assert_eq!(NoticePump::watch(&owner, transaction), WatchStart::Watching);
    tokio::time::sleep(Duration::from_millis(50)).await;
    caller.batch_execute("COMMIT").await.expect("commit");
    let committed = tokio::time::Instant::now();
    assert_eq!(
        next_notice(&mut receiver, WATCHED_NOTICE_BOUND).await,
        notice("watched")
    );
    assert!(committed.elapsed() < WATCHED_NOTICE_BOUND);
    pump_until_idle(&owner.pump).await;
    let counts = owner.pump.counts();
    assert_eq!(counts.watches_committed, 1, "{counts:?}");
    assert_eq!(counts.runs, 1, "{counts:?}");
}

/// The abort of a watched transaction ends the watch with no drain.
#[tokio::test]
async fn an_aborted_watch_ends_with_no_drain() {
    let pool = migrated_pool().await;
    let caller = connect(pool.url()).await;
    let transaction = owe_in_open_transaction(&caller).await;
    let owner = owner(&pool);
    assert_eq!(NoticePump::watch(&owner, transaction), WatchStart::Watching);
    caller.batch_execute("ROLLBACK").await.expect("roll back");
    pump_until_idle(&owner.pump).await;
    let counts = owner.pump.counts();
    assert_eq!(counts.watches_ended_without_commit, 1, "{counts:?}");
    assert_eq!(counts.watches_committed, 0, "{counts:?}");
    assert_eq!((counts.runs, counts.drains), (0, 0), "{counts:?}");
}

/// A full watch list watches no more transactions.
#[tokio::test]
async fn a_full_watch_list_watches_no_more() {
    let pool = migrated_pool().await;
    let owner = owner(&pool);
    let now = Instant::now();
    lock(&owner.pump.watch).entries = (0..MAX_WATCHED_COMMITS)
        .map(|index| watched(i64::try_from(index).expect("a small index"), now))
        .collect();
    assert_eq!(
        NoticePump::watch(&owner, CallerTransactionId::for_test(-1)),
        WatchStart::ListFull
    );
    assert_eq!(lock(&owner.pump.watch).entries.len(), MAX_WATCHED_COMMITS);
}

// ---------------------------------------------------------------------------
// The settle of a read (no database, paused clock)
// ---------------------------------------------------------------------------

/// A watch of the id `id` that started at `now`, before its first read.
fn watched(id: i64, now: Instant) -> WatchedCommit {
    WatchedCommit {
        transaction: CallerTransactionId::for_test(id),
        ends_at: now + COMMIT_WATCH_SPAN,
        delay: None,
        next_read_at: now,
    }
}

/// A pump that watches the ids 1 to 5.
fn pump_watching_five() -> (NoticePump, Vec<CallerTransactionId>) {
    let pump = NoticePump::new();
    let now = Instant::now();
    lock(&pump.watch).entries = (1..=5).map(|id| watched(id, now)).collect();
    let ids = (1..=5).map(CallerTransactionId::for_test).collect();
    (pump, ids)
}

/// A commit ends its watch and asks for a drain; an abort and an unknown
/// status end theirs with no drain; an open transaction stays watched with
/// the duration of the read as its first delay.
#[tokio::test(start_paused = true)]
async fn each_status_settles_its_watch() {
    let (pump, ids) = pump_watching_five();
    let read_took = Duration::from_millis(3);
    let statuses = HashMap::from([
        (ids[0], TransactionStatus::Committed),
        (ids[1], TransactionStatus::Aborted),
        (ids[2], TransactionStatus::Unknown),
        (ids[3], TransactionStatus::InProgress),
    ]);
    assert!(pump.settle_watch(&ids, Ok(statuses), read_took));
    let list = lock(&pump.watch);
    let kept: Vec<(CallerTransactionId, Option<Duration>)> = list
        .entries
        .iter()
        .map(|entry| (entry.transaction, entry.delay))
        .collect();
    assert_eq!(
        kept,
        [(ids[3], Some(read_took)), (ids[4], None)],
        "the open one and the one with no row stay"
    );
    drop(list);
    let counts = pump.counts();
    assert_eq!(counts.watches_committed, 1);
    assert_eq!(counts.watches_ended_without_commit, 2);
}

/// A failed read keeps every watch, each with its next delay; no drain.
#[tokio::test(start_paused = true)]
async fn a_failed_read_keeps_every_watch() {
    let (pump, ids) = pump_watching_five();
    let failed = Err(StatusReadError::Row(RowDecodeError::Shape {
        statement: "caller_transaction_status",
        reason: "a test failure".to_owned(),
    }));
    assert!(!pump.settle_watch(&ids, failed, Duration::ZERO));
    let list = lock(&pump.watch);
    assert_eq!(list.entries.len(), 5);
    assert!(list
        .entries
        .iter()
        .all(|entry| entry.delay == Some(COMMIT_WATCH_SHORTEST_DELAY)));
}

/// The delay doubles from the duration of the first read; a transaction
/// that stays open ends its watch within [`COMMIT_WATCH_SPAN`]: reads at
/// 0, 1, 3, ... 4095 ms, 13 in all, then the next read would pass the span.
#[tokio::test(start_paused = true)]
async fn a_watch_that_sees_no_commit_ends_within_its_span() {
    let pump = NoticePump::new();
    let started = Instant::now();
    lock(&pump.watch).entries = vec![watched(1, started)];
    let mut reads: u32 = 0;
    let read_bound = 64;
    loop {
        assert!(reads < read_bound, "the watch did not end");
        match pump.next_watch_step() {
            WatchStep::Done => break,
            WatchStep::SleepUntil(next) => tokio::time::advance(next - Instant::now()).await,
            WatchStep::Read(due) => {
                reads += 1;
                let statuses: HashMap<_, _> = due
                    .iter()
                    .map(|transaction| (*transaction, TransactionStatus::InProgress))
                    .collect();
                assert!(!pump.settle_watch(&due, Ok(statuses), COMMIT_WATCH_SHORTEST_DELAY));
            }
        }
    }
    assert_eq!(reads, 13);
    assert!(started.elapsed() < COMMIT_WATCH_SPAN);
    assert_eq!(pump.counts().watches_ended_without_commit, 1);
    assert!(!lock(&pump.watch).task_running);
}

/// A closed pool ends the watches of its pump at once: the watch task leaves
/// no entry behind and no warning retry waits for the span to pass.
#[tokio::test]
async fn a_closed_pool_ends_the_watches_of_its_pump_at_once() {
    let pool = migrated_pool().await;
    let owner = owner(&pool);
    owner.pool.close();
    let transaction = CallerTransactionId::for_test(42);
    assert_eq!(NoticePump::watch(&owner, transaction), WatchStart::Watching);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        {
            let list = lock(&owner.pump.watch);
            if list.entries.is_empty() && !list.task_running {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the watch of a closed pool did not end"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let counts = owner.pump.counts();
    assert_eq!(counts.watches_ended_without_commit, 1, "{counts:?}");
    assert_eq!(counts.watches_committed, 0, "{counts:?}");
}

/// Settling 512 watched transactions performs one O(1) map lookup per entry
/// (512 lookups total, rather than an O(N^2) linear scan).
#[tokio::test(start_paused = true)]
async fn settle_watch_512_entries_performs_one_lookup_per_entry() {
    let pump = NoticePump::new();
    let now = Instant::now();
    let count = 512_i64;
    let mut ids = Vec::with_capacity(count as usize);
    let mut entries = Vec::with_capacity(count as usize);
    let mut statuses = HashMap::with_capacity(count as usize);
    for id in 1..=count {
        let tx = CallerTransactionId::for_test(id);
        ids.push(tx);
        entries.push(watched(id, now));
        let status = if id % 2 == 0 {
            TransactionStatus::Committed
        } else {
            TransactionStatus::InProgress
        };
        statuses.insert(tx, status);
    }
    lock(&pump.watch).entries = entries;

    SETTLE_WATCH_LOOKUPS.with(|c| c.set(0));
    let committed = pump.settle_watch(&ids, Ok(statuses), Duration::from_millis(2));
    let lookups = SETTLE_WATCH_LOOKUPS.with(std::cell::Cell::get);

    assert!(committed);
    assert_eq!(lookups, 512, "each watched entry must do one O(1) lookup");
    assert_eq!(pump.counts().watches_committed, 256);
    assert_eq!(lock(&pump.watch).entries.len(), 256);
}
