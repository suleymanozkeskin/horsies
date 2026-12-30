//! The places of a pool that grows by need, without a server and with the test clock, and the same
//! pool at a server with exact counts of its connections.

use std::sync::Arc;

use super::*;
use crate::db::pool::{
    CheckoutClass, ConnectionAge, CorePool, IdlePing, PoolPlan, PoolRole, PooledConnection,
    Reserve, StatementProtocol,
};
use crate::db::{parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionEnvironment};
use crate::db_test_support::databases::TestDatabase;
use perennial_core_model::core::config::idle_close::IdleClose;
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

const LINE: StayingLine = StayingLine {
    target: Duration::from_millis(5),
    interval: Duration::from_millis(100),
};
/// A call that waits this long has seen the target and one interval, and not two.
const ONE_GROWTH: Duration = Duration::from_millis(106);

fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("a test count is above zero")
}

fn by_need(size: u32, free_size: u32) -> PoolSizing {
    PoolSizing::new(size, Reserve::NoReserve)
        .expect("a pool size")
        .growing(Growth::ByNeed {
            free_size: count(free_size),
            line: LINE,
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
    let present = counted.state().present;
    (present, counted.free.available_permits())
}

async fn take(places: &Places) -> Place {
    places.take().await.expect("the pool is open")
}

#[tokio::test(start_paused = true)]
async fn places_up_to_the_free_size_are_taken_at_once() {
    let places = Places::of(by_need(4, 2));
    let began = Instant::now();
    let _held = [take(&places).await, take(&places).await];
    assert_eq!(began.elapsed(), Duration::ZERO);
    assert_eq!(numbers(&places), (2, 0));
}

/// Holds `place` for `time`.
async fn hold(place: Place, time: Duration) {
    tokio::time::sleep(time).await;
    drop(place);
}

/// Waits for a place, holds it for `time`, and gives the wait.
async fn use_place(places: &Places, time: Duration) -> Duration {
    let asked = Instant::now();
    let place = take(places).await;
    let waited = asked.elapsed();
    hold(place, time).await;
    waited
}

#[tokio::test(start_paused = true)]
async fn one_long_wait_does_not_grow_the_pool() {
    let places = Places::of(by_need(4, 1));
    let first = take(&places).await;
    let time = LINE.interval - Duration::from_millis(1);
    let (waited, ()) = tokio::join!(use_place(&places, Duration::ZERO), hold(first, time));
    assert_eq!(waited, time);
    assert_eq!(numbers(&places), (1, 1));
}

#[tokio::test(start_paused = true)]
async fn a_line_that_stays_for_one_interval_grows_the_pool_by_one() {
    let places = Places::of(by_need(4, 2));
    let _held = [take(&places).await, take(&places).await];
    let began = Instant::now();
    let third = take(&places).await;
    assert!(began.elapsed() >= LINE.target + LINE.interval && began.elapsed() < ONE_GROWTH);
    assert_eq!(numbers(&places), (3, 0));

    drop(third);
    let again = Instant::now();
    let _fourth = take(&places).await;
    assert_eq!(again.elapsed(), Duration::ZERO, "a free place has no wait");
    assert_eq!(numbers(&places), (3, 0));
}

/// Many calls that wait beside each other add one place for each interval, not one for each call,
/// and the calls get the places in their order.
#[tokio::test(start_paused = true)]
async fn many_waiting_calls_add_one_place_for_each_interval() {
    let places = Places::of(by_need(4, 1));
    let _held = take(&places).await;
    let calls = (0..3).map(|_| async {
        let asked = Instant::now();
        (take(&places).await, asked.elapsed().as_millis() / 100)
    });
    let served = futures::future::join_all(calls).await;
    let intervals: Vec<u128> = served.iter().map(|(_, intervals)| *intervals).collect();
    assert_eq!(intervals, [1, 2, 3]);
    assert_eq!(numbers(&places), (4, 0));
}

/// Somebody waits the whole time, but the call that asks after 78 ms is served after 3 ms. That ends
/// the stay which began at 5 ms, so no interval is full when the last call gets its place.
#[tokio::test(start_paused = true)]
async fn a_quick_call_ends_the_stay_of_a_line_that_is_never_empty() {
    let ms = Duration::from_millis;
    let places = Places::of(by_need(4, 1));
    let first = take(&places).await;
    let ask_after = |start: Duration, time: Duration| {
        let places = &places;
        async move {
            tokio::time::sleep(start).await;
            use_place(places, time).await
        }
    };
    let (slow, quick, last, ()) = tokio::join!(
        ask_after(ms(0), ms(1)),
        ask_after(ms(78), ms(100)),
        ask_after(ms(79), ms(0)),
        hold(first, ms(80)),
    );
    assert_eq!(slow, ms(80));
    assert!(quick <= LINE.target, "{quick:?}");
    assert!(last >= ms(100), "{last:?}");
    assert_eq!(numbers(&places), (1, 1));
}

/// A line whose calls are served one after the other, each too late, grows the pool although no
/// single call waits for an interval.
#[tokio::test(start_paused = true)]
async fn a_line_that_moves_too_slowly_grows_the_pool() {
    let places = Places::of(by_need(2, 1));
    let first = take(&places).await;
    let busy = Duration::from_millis(20);
    let caller = || async {
        let mut longest = Duration::ZERO;
        for _ in 0..4 {
            longest = longest.max(use_place(&places, busy).await);
        }
        longest
    };
    let (one, other, third, ()) = tokio::join!(caller(), caller(), caller(), hold(first, busy));
    assert!(one.max(other).max(third) < LINE.interval);
    assert_eq!(numbers(&places).0, 2);
}

/// The stay ends with the last call of the line: a later call begins a new one.
#[tokio::test(start_paused = true)]
async fn an_old_stay_does_not_count_for_a_later_call() {
    let places = Places::of(by_need(3, 1));
    let _held = take(&places).await;
    for _ in 0..3 {
        let cut = tokio::time::timeout(LINE.interval, places.take()).await;
        assert!(cut.is_err());
        tokio::time::sleep(LINE.interval * 3).await;
        assert_eq!(counted(&places).state().pace, Pace::Moves);
    }
    assert_eq!(numbers(&places), (1, 0));
}

/// An open in progress is capacity on the way. After its end a whole interval runs again.
#[tokio::test(start_paused = true)]
async fn a_pool_does_not_grow_while_a_connection_opens() {
    let places = Places::of(by_need(3, 1));
    let _held = take(&places).await;
    let opening = places
        .opening()
        .expect("a pool that grows by need counts its opens");
    let open_took = LINE.interval * 5;
    let opens = async {
        tokio::time::sleep(open_took).await;
        assert_eq!(numbers(&places), (1, 0));
        drop(opening);
    };
    let (waited, ()) = tokio::join!(use_place(&places, Duration::ZERO), opens);
    assert!(waited >= open_took + LINE.interval, "{waited:?}");
    assert!(waited < open_took + LINE.interval * 2, "{waited:?}");
    assert_eq!(counted(&places).state().opening, 0);
}

#[tokio::test(start_paused = true)]
async fn a_pool_at_its_size_waits_and_does_not_grow() {
    let places = Places::of(by_need(2, 1));
    let first = take(&places).await;
    let _second = take(&places).await;
    assert_eq!(numbers(&places), (2, 0));
    let waited = LINE.interval * 10;
    let give_back = async move {
        tokio::time::sleep(waited).await;
        drop(first);
    };
    let began = Instant::now();
    let (_third, ()) = tokio::join!(take(&places), give_back);
    assert_eq!(began.elapsed(), waited);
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
        tokio::time::sleep(LINE.interval * 3).await;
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
    let cut = tokio::time::timeout(LINE.target * 2, places.take()).await;
    assert!(cut.is_err());
    assert_eq!(counted(&places).state().waiting, 0);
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
                line: LINE,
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
        .checkout_within(CheckoutClass::Batch, LINE.interval * 2)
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
