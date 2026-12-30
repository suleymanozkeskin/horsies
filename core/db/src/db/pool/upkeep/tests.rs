//! The close of idle connections: exact counts at the pool and at the server, every order of two
//! checkouts and a close pass, and passes beside busy threads.
//!
//! A pass takes the time as a value, so no test waits for a bound. Only
//! [`the_task_of_a_pool_closes_its_idle_connections`] uses the task and the clock.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use super::super::{
    ConnectionAge, CorePool, IdlePing, PoolSizing, PooledConnection, Reserve, StatementProtocol,
};
use super::*;
use crate::db::{
    parse_connection_url, CheckoutClass, ConnectPlan, ConnectPurpose, ConnectionEnvironment,
    TypedStatement,
};
use crate::db_test_support::databases::TestDatabase;
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

const BOUND: Duration = Duration::from_secs(600);
const CHECKOUT_WAIT: Duration = Duration::from_secs(10);
/// How long the server may take to end the sessions of closed connections, and the task to run.
const SETTLE_WAIT: Duration = Duration::from_secs(20);
const SETTLE_POLL: Duration = Duration::from_millis(20);

static BACKEND_PID: TypedStatement =
    TypedStatement::new("upkeep_test_backend_pid", "SELECT pg_backend_pid()", &[]);

fn kept(count: u32) -> KeptOpen {
    match NonZeroU32::new(count) {
        None => KeptOpen::NoConnections,
        Some(count) => KeptOpen::Connections(count),
    }
}

/// A pool of `size` connections on `database` with no ping and no age limit.
fn pool_on(database: &TestDatabase, size: u32, idle_close: IdleClose) -> CorePool {
    let environment = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(database.url(), &environment).expect("a test URL");
    let connect = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("the connection plan of a test URL");
    let plan = PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(size, Reserve::NoReserve).expect("a pool size"),
        checkout_wait: CHECKOUT_WAIT,
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::new(plan, Arc::new(connect))
}

async fn checkout(pool: &CorePool) -> PooledConnection {
    pool.checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout")
}

/// The server process of `connection`: the read proves that the connection works.
async fn backend(pool: &CorePool, connection: &mut PooledConnection) -> i32 {
    let rows = connection
        .query(&BACKEND_PID.bind().finish(), pool.caller_work_deadline())
        .await
        .expect("a pooled connection answers");
    rows.first().expect("one row").get(0)
}

/// Opens `count` connections and returns them in the order of the given processes: the first one
/// waits the longest.
async fn warm(pool: &CorePool, count: usize) -> Vec<i32> {
    let mut held = Vec::with_capacity(count);
    for _ in 0..count {
        held.push(checkout(pool).await);
    }
    let mut backends = Vec::with_capacity(count);
    for connection in &mut held {
        backends.push(backend(pool, connection).await);
    }
    for connection in held {
        drop(connection);
    }
    backends
}

/// The processes of the server that serve `database`, without the one that reads them, once
/// there are `expected` of them.
async fn sessions(database: &TestDatabase, expected: usize) -> Vec<i32> {
    let client = database.client();
    let read = async {
        loop {
            let rows = client
                .query(
                    "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
                     AND pid <> pg_backend_pid() AND backend_type = 'client backend' ORDER BY pid",
                    &[],
                )
                .await
                .expect("read the sessions");
            if rows.len() == expected {
                return rows.iter().map(|row| row.get(0)).collect();
            }
            tokio::time::sleep(SETTLE_POLL).await;
        }
    };
    tokio::time::timeout(SETTLE_WAIT, read)
        .await
        .expect("the server ends the sessions of closed connections")
}

fn after_the_bound() -> Instant {
    Instant::now() + BOUND
}

#[tokio::test]
async fn an_idle_period_closes_every_connection_of_a_pool_that_keeps_none() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, 4, IdleClose::Never);
    let _backends = warm(&pool, 4).await;

    let early = close_idle(&pool.pool, kept(0), BOUND, Instant::now());
    assert_eq!(early.closed, 0, "no connection waited for the bound");
    assert!(early.next_after <= BOUND);
    assert_eq!((pool.status().open, pool.status().idle), (4, 4));
    let _all = sessions(&database, 4).await;

    let pass = close_idle(&pool.pool, kept(0), BOUND, after_the_bound());
    assert_eq!(pass.closed, 4);
    assert_eq!(pass.next_after, BOUND, "no connection waits any more");
    assert_eq!((pool.status().open, pool.status().idle), (0, 0));
    let _none = sessions(&database, 0).await;

    let mut again = checkout(&pool).await;
    let _works = backend(&pool, &mut again).await;
    assert_eq!(pool.status().open, 1);
    drop(again);
    pool.close();
    database.drop().await;
}

/// The connections that stay are the ones that returned last: the next checkouts take them.
#[tokio::test]
async fn a_pass_leaves_the_kept_connections_and_closes_the_longest_wait_first() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, 5, IdleClose::Never);
    let backends = warm(&pool, 5).await;

    let pass = close_idle(&pool.pool, kept(2), BOUND, after_the_bound());
    assert_eq!(pass.closed, 3);
    assert_eq!((pool.status().open, pool.status().idle), (2, 2));
    let mut expected = backends[3..].to_vec();
    expected.sort_unstable();
    assert_eq!(sessions(&database, 2).await, expected);

    let second = close_idle(&pool.pool, kept(2), BOUND, after_the_bound());
    assert_eq!(second.closed, 0, "the kept connections stay");
    pool.close();
    database.drop().await;
}

/// A pass beside a pool in use closes nothing that a checkout holds or returned within the bound,
/// and sends no statement.
#[tokio::test]
async fn a_pass_changes_nothing_for_connections_in_use() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, 3, IdleClose::Never);
    let backends = warm(&pool, 3).await;
    let mut held = checkout(&pool).await;
    let sent = pool.statements_sent();

    let while_fresh = close_idle(&pool.pool, kept(0), BOUND, Instant::now());
    assert_eq!(while_fresh.closed, 0);
    let all_waited = close_idle(&pool.pool, kept(0), BOUND, after_the_bound());
    assert_eq!(all_waited.closed, 2, "the two that no checkout holds");
    assert_eq!(pool.statements_sent(), sent, "a pass sends no statement");
    assert_eq!((pool.status().open, pool.status().idle), (1, 0));

    assert_eq!(backend(&pool, &mut held).await, backends[2]);
    drop(held);
    let mut same = checkout(&pool).await;
    assert_eq!(backend(&pool, &mut same).await, backends[2]);
    drop(same);
    pool.close();
    database.drop().await;
}

/// One step of the order walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// The next step of the caller: its checkout, then its return.
    First,
    Second,
    ClosePass,
}

/// Every order of `left` of each step. Pure.
fn orders(left: [(Step, usize); 3]) -> Vec<Vec<Step>> {
    if left.iter().all(|(_, count)| *count == 0) {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for index in 0..left.len() {
        if left[index].1 == 0 {
            continue;
        }
        let mut rest = left;
        rest[index].1 -= 1;
        for tail in orders(rest) {
            let mut order = vec![left[index].0];
            order.extend(tail);
            all.push(order);
        }
    }
    all
}

/// The caller's checkout, or its return when it holds a connection.
async fn caller_step(pool: &CorePool, slot: &mut Option<PooledConnection>) {
    match slot.take() {
        Some(connection) => drop(connection),
        None => {
            let mut connection = checkout(pool).await;
            let _works = backend(pool, &mut connection).await;
            *slot = Some(connection);
        }
    }
}

/// Every order of two callers (a checkout and a return each) and two close passes that meet
/// them, for a pool that keeps no connection and for one that keeps one. Each checkout gets a
/// connection that answers, a pass takes no held one, and the pool and the server count alike.
#[tokio::test]
async fn every_order_of_two_checkouts_and_two_close_passes_hands_out_live_connections() {
    let database = TestDatabase::create_empty().await;
    let walks = orders([(Step::First, 2), (Step::Second, 2), (Step::ClosePass, 2)]);
    assert_eq!(walks.len(), 90, "6! / (2! * 2! * 2!)");
    for keeps in [0_usize, 1] {
        for order in &walks {
            let pool = pool_on(&database, 2, IdleClose::Never);
            let _backends = warm(&pool, 2).await;
            let (mut first, mut second) = (None, None);
            let mut idle = 2_usize;
            for step in order {
                match step {
                    Step::First | Step::Second => {
                        let slot = match step {
                            Step::First => &mut first,
                            Step::Second | Step::ClosePass => &mut second,
                        };
                        let returns = slot.is_some();
                        caller_step(&pool, slot).await;
                        idle = match returns {
                            true => idle + 1,
                            false => idle.saturating_sub(1),
                        };
                    }
                    Step::ClosePass => {
                        let held = usize::from(first.is_some()) + usize::from(second.is_some());
                        let closable = (idle + held).saturating_sub(keeps).min(idle);
                        let count = u32::try_from(keeps).expect("a small count");
                        let pass = close_idle(&pool.pool, kept(count), BOUND, after_the_bound());
                        assert_eq!(pass.closed, closable, "{order:?} at {step:?}");
                        idle -= closable;
                    }
                }
                let held = usize::from(first.is_some()) + usize::from(second.is_some());
                let status = pool.status();
                assert_eq!(
                    (status.open, status.idle),
                    (idle + held, idle),
                    "{order:?} after {step:?}, keeps {keeps}"
                );
            }
            assert_eq!(sessions(&database, idle).await.len(), idle, "{order:?}");
            pool.close();
            drop(pool);
            let _ended = sessions(&database, 0).await;
        }
    }
    database.drop().await;
}

/// Passes run without a pause while four tasks on four threads check out: no checkout fails,
/// each connection answers, and nothing stays open that the pool does not count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_passes_beside_busy_threads_break_no_checkout() {
    const CALLERS: usize = 4;
    const CHECKOUTS_OF_A_CALLER: usize = 150;
    let database = TestDatabase::create_empty().await;
    let pool = Arc::new(pool_on(&database, 3, IdleClose::Never));
    let done = Arc::new(AtomicBool::new(false));
    let passes = tokio::task::spawn_blocking({
        let (pool, done) = (Arc::clone(&pool), Arc::clone(&done));
        move || {
            let mut closed = 0_usize;
            while !done.load(Ordering::Acquire) {
                closed += close_idle(&pool.pool, kept(0), BOUND, after_the_bound()).closed;
                std::thread::yield_now();
            }
            closed
        }
    });
    let callers: Vec<_> = (0..CALLERS)
        .map(|_| {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move {
                for _ in 0..CHECKOUTS_OF_A_CALLER {
                    let mut connection = checkout(&pool).await;
                    let _works = backend(&pool, &mut connection).await;
                }
            })
        })
        .collect();
    for caller in callers {
        caller.await.expect("every checkout of the caller works");
    }
    done.store(true, Ordering::Release);
    let closed = passes.await.expect("the passes");
    assert!(closed > 0, "at least one pass met an idle connection");

    let _last = close_idle(&pool.pool, kept(0), BOUND, after_the_bound());
    assert_eq!((pool.status().open, pool.status().idle), (0, 0));
    let _none = sessions(&database, 0).await;
    pool.close();
    assert_eq!(
        close_idle(&pool.pool, kept(0), BOUND, after_the_bound()).closed,
        0,
        "a closed pool holds no connection"
    );
    database.drop().await;
}

/// The task closes the connections of a pool that nobody uses, with no checkout in between.
#[tokio::test]
async fn the_task_of_a_pool_closes_its_idle_connections() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, 3, IdleClose::After(Duration::from_millis(200)));
    let _backends = warm(&pool, 3).await;

    let _none = sessions(&database, 0).await;
    assert_eq!((pool.status().open, pool.status().idle), (0, 0));
    pool.close();
    database.drop().await;
}
