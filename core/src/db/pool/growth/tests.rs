//! The places of a pool that grows by need, without a server and with the test clock, and the same
//! pool at a server with exact counts of its connections.

use std::sync::Arc;

use super::*;
use crate::db::pool::{
    CheckoutClass, ConnectionAge, CorePool, IdleClose, IdlePing, PoolPlan, PoolRole,
    PooledConnection, Reserve, StatementProtocol,
};
use crate::db::{
    parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionEnvironment,
    DEFAULT_SOCKET_SETTINGS,
};
use crate::test_support::TestDatabase;

const PATIENCE: Duration = Duration::from_millis(5);

fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("a test count is above zero")
}

fn by_need(size: u32, free_size: u32) -> PoolSizing {
    PoolSizing::new(size, Reserve::NoReserve)
        .expect("a pool size")
        .growing(Growth::ByNeed {
            free_size: count(free_size),
            patience: PATIENCE,
        })
}

fn counted(places: &Places) -> &Arc<CountedPlaces> {
    match places {
        Places::Counted(counted) => counted,
        Places::NotCounted => panic!("the places of a pool that grows by need are counted"),
    }
}

/// The places of the pool now and the free ones.
fn numbers(places: &Places) -> (u32, usize) {
    let counted = counted(places);
    let present = *counted.present();
    (present, counted.free.available_permits())
}

async fn take(places: &Places) -> Place {
    places.take().await.expect("the pool is open")
}

#[tokio::test(start_paused = true)]
async fn places_up_to_the_free_size_are_taken_at_once() {
    let places = Places::of(by_need(4, 2));
    let began = tokio::time::Instant::now();
    let _held = [take(&places).await, take(&places).await];
    assert_eq!(began.elapsed(), Duration::ZERO);
    assert_eq!(numbers(&places), (2, 0));
}

#[tokio::test(start_paused = true)]
async fn a_place_that_comes_back_inside_the_patience_does_not_grow_the_pool() {
    let places = Places::of(by_need(4, 2));
    let first = take(&places).await;
    let _second = take(&places).await;
    let give_back = async move {
        tokio::time::sleep(PATIENCE / 2).await;
        drop(first);
    };
    let (_third, ()) = tokio::join!(take(&places), give_back);
    assert_eq!(numbers(&places), (2, 0));
}

#[tokio::test(start_paused = true)]
async fn after_the_patience_the_pool_grows_by_one_for_the_call_that_waited() {
    let places = Places::of(by_need(4, 2));
    let _held = [take(&places).await, take(&places).await];
    let began = tokio::time::Instant::now();
    let third = take(&places).await;
    assert!(began.elapsed() >= PATIENCE && began.elapsed() < PATIENCE * 2);
    assert_eq!(numbers(&places), (3, 0));

    drop(third);
    let again = tokio::time::Instant::now();
    let _fourth = take(&places).await;
    assert_eq!(again.elapsed(), Duration::ZERO, "a free place has no wait");
    assert_eq!(numbers(&places), (3, 0));
}

#[tokio::test(start_paused = true)]
async fn a_pool_at_its_size_waits_and_does_not_grow() {
    let places = Places::of(by_need(2, 1));
    let first = take(&places).await;
    let _second = take(&places).await;
    assert_eq!(numbers(&places), (2, 0));
    let waited = PATIENCE * 100;
    let give_back = async move {
        tokio::time::sleep(waited).await;
        drop(first);
    };
    let began = tokio::time::Instant::now();
    let (_third, ()) = tokio::join!(take(&places), give_back);
    assert!(began.elapsed() >= waited);
    assert_eq!(numbers(&places), (2, 0));
}

#[tokio::test(start_paused = true)]
async fn a_settle_takes_the_free_places_back_and_leaves_the_held_ones() {
    let places = Places::of(by_need(5, 1));
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(take(&places).await);
    }
    assert_eq!(numbers(&places), (4, 0));
    places.settle(0);
    assert_eq!(numbers(&places), (4, 0), "each place is held");

    held.truncate(2);
    places.settle(3);
    assert_eq!(numbers(&places), (3, 1), "three connections are open");
    places.settle(0);
    assert_eq!(numbers(&places), (2, 0));
    held.clear();
    places.settle(0);
    assert_eq!(numbers(&places), (1, 1), "the free size stays");
}

#[tokio::test(start_paused = true)]
async fn a_close_ends_the_waits_and_refuses_each_later_call() {
    let places = Places::of(by_need(1, 1));
    assert!(
        matches!(places, Places::NotCounted),
        "a free size that is the size grows at once"
    );
    let places = Places::of(by_need(2, 1));
    let _held = [take(&places).await, take(&places).await];
    let close = async {
        tokio::time::sleep(PATIENCE * 3).await;
        places.close();
    };
    let (refused, ()) = tokio::join!(places.take(), close);
    assert!(matches!(refused, Err(PlacesClosed)));
    assert!(matches!(places.take().await, Err(PlacesClosed)));
}

#[tokio::test(start_paused = true)]
async fn a_call_that_is_dropped_while_it_waits_holds_no_place() {
    let places = Places::of(by_need(3, 1));
    let held = take(&places).await;
    let cut = tokio::time::timeout(PATIENCE / 2, places.take()).await;
    assert!(cut.is_err());
    drop(held);
    assert_eq!(numbers(&places), (1, 1));
}

/// One step of the order walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Take,
    /// The oldest held place comes back; nothing when none is held.
    GiveBack,
    /// A close pass that finds as many open connections as places are held.
    Settle,
}

/// Every order of `length` steps. The count is three to the power of `length`. Pure.
fn orders(length: usize) -> Vec<Vec<Step>> {
    (0..length).fold(vec![Vec::new()], |shorter, _| {
        shorter
            .iter()
            .flat_map(|order| {
                [Step::Take, Step::GiveBack, Step::Settle].map(|step| {
                    let mut longer = order.clone();
                    longer.push(step);
                    longer
                })
            })
            .collect()
    })
}

/// In every order of six steps the places are the held and the free ones, from the free size to the
/// size of the pool, and no place is lost.
#[tokio::test(start_paused = true)]
async fn every_order_of_takes_returns_and_close_passes_keeps_the_count() {
    const SIZE: usize = 3;
    for order in orders(6) {
        let places = Places::of(by_need(3, 1));
        let mut held = std::collections::VecDeque::new();
        for step in &order {
            match step {
                Step::Take if held.len() == SIZE => {}
                Step::Take => held.push_back(take(&places).await),
                Step::GiveBack => drop(held.pop_front()),
                Step::Settle => places.settle(held.len()),
            }
            let (present, free) = numbers(&places);
            let present = usize_of_u32(present);
            assert_eq!(present, held.len() + free, "{order:?} at {step:?}");
            assert!((1..=SIZE).contains(&present), "{order:?} at {step:?}");
            if *step == Step::Settle {
                assert_eq!(present, held.len().max(1), "{order:?}");
            }
        }
    }
}

/// A connection that the pool keeps open has its place from the start.
#[test]
fn the_kept_connections_have_places() {
    let sizing = by_need(6, 2)
        .keeping_open(KeptOpen::Connections(count(4)))
        .expect("four of six");
    assert_eq!(numbers(&Places::of(sizing)), (4, 4));
}

fn pool_on(database: &TestDatabase, sizing: PoolSizing) -> CorePool {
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
        sizing,
        checkout_wait: Duration::from_secs(10),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::new(plan, Arc::new(connect))
}

async fn checkout(pool: &CorePool) -> PooledConnection {
    pool.checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout")
}

/// Connections that come back at once serve many calls: the pool opens its free size only, and
/// one that grows at once opens its size for the same calls.
#[tokio::test]
async fn short_calls_beside_each_other_open_the_free_size_only() {
    const CALLS: usize = 12;
    let database = TestDatabase::create_empty().await;
    let sizes = [
        (by_need(10, 2).growing(Growth::AtOnce), 10),
        (
            by_need(10, 2).growing(Growth::ByNeed {
                free_size: count(2),
                patience: Duration::from_secs(5),
            }),
            2,
        ),
    ];
    for (sizing, expected) in sizes {
        let pool = pool_on(&database, sizing);
        let calls = (0..CALLS).map(|_| async {
            let connection = checkout(&pool).await;
            tokio::task::yield_now().await;
            drop(connection);
        });
        let _all = futures::future::join_all(calls).await;
        assert_eq!(pool.status().open, expected, "{:?}", sizing.growth());
        pool.close();
    }
    database.drop().await;
}

/// A held connection for each call: the pool grows to its size and never above it, and the count at
/// the pool falls with a close of the idle ones.
#[tokio::test]
async fn calls_that_hold_their_connections_grow_the_pool_to_its_size() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, by_need(4, 2));
    let mut held = Vec::new();
    for expected in 1..=4 {
        held.push(checkout(&pool).await);
        assert_eq!(pool.status().open, expected);
    }
    let refused = pool
        .checkout_within(CheckoutClass::Batch, PATIENCE * 4)
        .await;
    assert!(refused.is_err(), "the pool has its size");
    assert_eq!(pool.status().open, 4);
    assert_eq!(numbers(&pool.places), (4, 0));

    held.clear();
    assert_eq!(numbers(&pool.places), (4, 4));
    pool.places.settle(0);
    assert_eq!(numbers(&pool.places), (2, 2));
    pool.close();
    database.drop().await;
}
