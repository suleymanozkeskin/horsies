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

/// It grows when calls waited for more than 50 ms of 100, and gets smaller after two intervals with
/// less than 25 ms in which every place was held.
const RULE: NeedRule = NeedRule {
    interval: Duration::from_millis(100),
    grows_above: IntervalShare {
        parts: NonZeroU32::new(2).expect("above 0"),
    },
    shrinks_below: IntervalShare {
        parts: NonZeroU32::new(4).expect("above 0"),
    },
    intervals_before_shrink: NonZeroU32::new(2).expect("above 0"),
};

const fn ms(count: u64) -> Duration {
    Duration::from_millis(count)
}

fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("a test count is above zero")
}

fn by_rule(size: u32, free_size: u32, rule: NeedRule) -> PoolSizing {
    PoolSizing::new(size, Reserve::NoReserve)
        .expect("a pool size")
        .growing(Growth::ByNeed {
            free_size: count(free_size),
            rule,
        })
}

fn by_need(size: u32, free_size: u32) -> PoolSizing {
    by_rule(size, free_size, RULE)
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

/// Lets a call wait for `time` and gives up. The places must all be held.
async fn wait_in_vain(places: &Places, time: Duration) {
    let cut = tokio::time::timeout(time, places.take()).await;
    assert!(cut.is_err(), "every place is held");
}

/// Goes to the end of the running interval and judges it.
async fn end_interval(places: &Places) -> NextJudgement {
    let NextJudgement::At(end) = places.judge(Instant::now()) else {
        panic!("an interval runs");
    };
    tokio::time::sleep_until(end).await;
    places.judge(end)
}

/// Judges at each end of an interval, as the upkeep does, until it is dropped.
async fn judge_for_ever(places: &Places) {
    loop {
        match places.judge(Instant::now()) {
            NextJudgement::At(at) => tokio::time::sleep_until(at).await,
            NextJudgement::AfterALineBegan => places.line_began().await,
            NextJudgement::Never => panic!("a pool that grows by need is judged"),
        }
    }
}

/// A pool of `size` with one free place, grown to `present` places that are all held.
async fn grown(size: u32, present: u32) -> (Places, Vec<Place>) {
    let places = Places::of(by_need(size, 1));
    let mut held = vec![take(&places).await];
    while numbers(&places).0 < present {
        wait_in_vain(&places, ms(80)).await;
        let _next = end_interval(&places).await;
        held.push(take(&places).await);
    }
    assert_eq!(numbers(&places), (present, 0));
    (places, held)
}

#[tokio::test(start_paused = true)]
async fn places_up_to_the_free_size_are_taken_at_once() {
    let places = Places::of(by_need(4, 2));
    let began = Instant::now();
    let _held = [take(&places).await, take(&places).await];
    assert_eq!(began.elapsed(), Duration::ZERO);
    assert_eq!(numbers(&places), (2, 0));
    assert_eq!(places.judge(Instant::now()), NextJudgement::AfterALineBegan);
}

/// The share of the interval in which a call waited decides, and exactly the half is not above it.
#[tokio::test(start_paused = true)]
async fn a_pool_grows_when_calls_waited_during_more_than_the_grow_share() {
    for (waited, present) in [(1, 1), (50, 1), (51, 2), (100, 2)] {
        let places = Places::of(by_need(4, 1));
        let _held = take(&places).await;
        wait_in_vain(&places, ms(waited)).await;
        let next = end_interval(&places).await;
        assert_eq!(numbers(&places).0, present, "{waited} ms of 100");
        assert!(matches!(next, NextJudgement::At(_)));
    }
}

/// Three callers share two places for 1 ms each time. No call waits long, but one always waits.
#[tokio::test(start_paused = true)]
async fn a_line_that_stays_grows_the_pool_although_it_moves_fast() {
    let places = Places::of(by_need(3, 2));
    let caller = || async {
        loop {
            let place = take(&places).await;
            tokio::time::sleep(ms(1)).await;
            drop(place);
        }
    };
    let work = async { tokio::join!(caller(), caller(), caller(), judge_for_ever(&places)) };
    let _cut = tokio::time::timeout(ms(110), work).await;
    assert_eq!(numbers(&places).0, 3);
}

/// Many calls that wait beside each other add one place for each interval, not one for each call,
/// and the calls get the places in their order.
#[tokio::test(start_paused = true)]
async fn many_waiting_calls_add_one_place_for_each_interval() {
    let places = Places::of(by_need(4, 1));
    let _held = take(&places).await;
    let calls = futures::future::join_all((0..3).map(|_| async {
        let asked = Instant::now();
        (take(&places).await, asked.elapsed().as_millis() / 100)
    }));
    let served = tokio::select! {
        served = calls => served,
        () = judge_for_ever(&places) => unreachable!("the judge has no end"),
    };
    let intervals: Vec<u128> = served.iter().map(|(_, intervals)| *intervals).collect();
    assert_eq!(intervals, [1, 2, 3]);
    assert_eq!(numbers(&places), (4, 0));
}

#[tokio::test(start_paused = true)]
async fn a_pool_at_its_size_does_not_grow() {
    let (places, _held) = grown(2, 2).await;
    for _ in 0..3 {
        wait_in_vain(&places, ms(90)).await;
        let _next = end_interval(&places).await;
        assert_eq!(numbers(&places), (2, 0));
    }
}

/// A judge that comes late compares with the time that it measured, not with one interval.
#[tokio::test(start_paused = true)]
async fn a_late_judgement_compares_with_the_whole_time() {
    let places = Places::of(by_need(4, 1));
    let _held = take(&places).await;
    wait_in_vain(&places, ms(80)).await;
    tokio::time::sleep(ms(400)).await;
    let _next = places.judge(Instant::now());
    assert_eq!(numbers(&places).0, 1, "80 ms of 480");
}

/// An open in progress is capacity on the way. After its end a whole interval runs again.
#[tokio::test(start_paused = true)]
async fn a_pool_does_not_grow_while_a_connection_opens() {
    let places = Places::of(by_need(3, 1));
    let _held = take(&places).await;
    let opening = places
        .opening()
        .expect("a pool that grows by need counts its opens");
    wait_in_vain(&places, ms(90)).await;
    let _next = end_interval(&places).await;
    assert_eq!(numbers(&places), (1, 0));

    wait_in_vain(&places, ms(60)).await;
    let open_ended = Instant::now();
    drop(opening);
    assert_eq!(
        places.judge(open_ended),
        NextJudgement::At(open_ended + RULE.interval)
    );
    let _next = end_interval(&places).await;
    assert_eq!(numbers(&places), (1, 0), "the wait was before the interval");
    assert_eq!(counted(&places).state().opening, 0);
}

/// The way back under load: calls go on, but they seldom hold every place.
#[tokio::test(start_paused = true)]
async fn a_pool_that_is_seldom_full_gets_smaller_by_one_after_the_intervals_in_a_row() {
    let (places, mut held) = grown(4, 4).await;
    held.truncate(1);
    let mut sizes = Vec::new();
    for _ in 0..5 {
        let _next = end_interval(&places).await;
        drop(take(&places).await);
        sizes.push(numbers(&places).0);
    }
    assert_eq!(sizes, [4, 3, 3, 2, 2]);
    // The one held place is all that the pool needs now. No call waits, so no interval runs.
    assert_eq!(end_interval(&places).await, NextJudgement::AfterALineBegan);
    assert_eq!(numbers(&places), (1, 0));
}

/// An interval in which every place was held for the shrink share begins the count again.
#[tokio::test(start_paused = true)]
async fn an_interval_that_is_not_seldom_full_begins_the_count_again() {
    for (full, present) in [(24, 2), (25, 3)] {
        let (places, mut held) = grown(3, 3).await;
        held.pop();
        let _first_seldom_full = end_interval(&places).await;
        let third = take(&places).await;
        tokio::time::sleep(ms(full)).await;
        drop(third);
        let _next = end_interval(&places).await;
        assert_eq!(numbers(&places).0, present, "full for {full} ms of 100");
    }
}

/// A held place is never taken back. The next judgement that finds a free one takes it.
#[tokio::test(start_paused = true)]
async fn a_pool_gets_smaller_only_by_a_free_place() {
    let (places, mut held) = grown(2, 2).await;
    held.pop();
    let _first_seldom_full = end_interval(&places).await;
    tokio::time::sleep(ms(90)).await;
    let second = take(&places).await;
    let _next = end_interval(&places).await;
    assert_eq!(numbers(&places), (2, 0));
    drop(second);
    let _next = end_interval(&places).await;
    assert_eq!(numbers(&places), (1, 0));
}

/// With its least places and no waiting call the pool has no interval: its upkeep sleeps. The next
/// call that waits wakes it, and the interval begins with that call.
#[tokio::test(start_paused = true)]
async fn a_pool_at_rest_is_judged_again_after_a_call_waits() {
    let places = Places::of(by_need(3, 1));
    let _held = take(&places).await;
    tokio::time::sleep(RULE.interval * 9).await;
    assert_eq!(places.judge(Instant::now()), NextJudgement::AfterALineBegan);

    let asked = Instant::now();
    wait_in_vain(&places, ms(10)).await;
    places.line_began().await;
    assert_eq!(asked.elapsed(), ms(10), "the wake is kept for the upkeep");
    let end = asked + RULE.interval;
    assert_eq!(places.judge(Instant::now()), NextJudgement::At(end));
    let _next = end_interval(&places).await;
    assert_eq!(end_interval(&places).await, NextJudgement::AfterALineBegan);
    assert_eq!(numbers(&places), (1, 0));
}

#[tokio::test(start_paused = true)]
async fn a_close_ends_the_waits_and_refuses_each_later_call() {
    let places = Places::of(by_need(1, 1));
    assert!(
        matches!(places, Places::NotCounted),
        "a free size that is the size grows at once"
    );
    assert_eq!(places.judge(Instant::now()), NextJudgement::Never);
    let (places, _held) = grown(2, 2).await;
    let close = async {
        tokio::time::sleep(RULE.interval * 3).await;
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
    wait_in_vain(&places, ms(10)).await;
    assert_eq!(counted(&places).state().waiting, 0);
    drop(held);
    assert_eq!(numbers(&places), (1, 1));
}

/// One step of the order walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// A call takes a free place, or waits for most of an interval and gives up.
    Call,
    /// The oldest held place comes back; nothing when none is held.
    GiveBack,
    EndInterval,
}

/// Every order of `length` steps. The count is three to the power of `length`. Pure.
fn orders(length: usize) -> Vec<Vec<Step>> {
    (0..length).fold(vec![Vec::new()], |shorter, _| {
        shorter
            .iter()
            .flat_map(|order| {
                [Step::Call, Step::GiveBack, Step::EndInterval].map(|step| {
                    let mut longer = order.clone();
                    longer.push(step);
                    longer
                })
            })
            .collect()
    })
}

/// In every order of seven steps the places are the held and the free ones, from the free size to the
/// size of the pool, and no place is lost.
#[tokio::test(start_paused = true)]
async fn every_order_of_calls_returns_and_intervals_keeps_the_count() {
    const SIZE: usize = 3;
    for order in orders(7) {
        let places = Places::of(by_need(3, 1));
        let mut held = std::collections::VecDeque::new();
        for step in &order {
            match step {
                Step::Call => {
                    if let Ok(place) = tokio::time::timeout(ms(80), places.take()).await {
                        held.push_back(place.expect("the pool is open"));
                    }
                }
                Step::GiveBack => drop(held.pop_front()),
                Step::EndInterval => {
                    tokio::time::sleep(RULE.interval).await;
                    let _next = places.judge(Instant::now());
                }
            }
            let (present, free) = numbers(&places);
            let present = usize_of_u32(present);
            assert_eq!(present, held.len() + free, "{order:?} at {step:?}");
            assert!((1..=SIZE).contains(&present), "{order:?} at {step:?}");
            let state = counted(&places).state();
            assert_eq!(usize_of_u32(state.held), held.len(), "{order:?}");
            assert_eq!(state.every_place_held.runs(), free == 0, "{order:?}");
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
    // No interval ends in the test, so the opens of a slow server grow nothing.
    let rule = NeedRule {
        interval: Duration::from_secs(3_600),
        ..RULE
    };
    let sizes = [
        (by_rule(10, 2, rule).growing(Growth::AtOnce), 10),
        (by_rule(10, 2, rule), 2),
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

/// Waits until `pool` has `open` connections, for at most ten seconds: a hundred intervals.
async fn until_open(pool: &CorePool, open: usize) {
    let reached = tokio::time::timeout(Duration::from_secs(10), async {
        while pool.status().open != open {
            tokio::time::sleep(ms(5)).await;
        }
    });
    assert!(
        reached.await.is_ok(),
        "{} open, not {open}",
        pool.status().open
    );
}

/// The upkeep of the pool at a server: a held connection for each call grows the pool to its size and
/// never above it. One call after the other then needs one connection, and the pool closes the others
/// down to its free size, although it closes no idle connection.
#[tokio::test]
async fn a_pool_at_a_server_follows_the_need_of_its_calls_in_both_directions() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, by_need(4, 2));
    let mut held = Vec::new();
    for expected in 1..=4 {
        held.push(checkout(&pool).await);
        assert_eq!(pool.status().open, expected);
    }
    let refused = pool
        .checkout_within(CheckoutClass::Batch, RULE.interval * 3)
        .await;
    assert!(refused.is_err(), "the pool has its size");
    assert_eq!(pool.status().open, 4);

    held.clear();
    let calls = async {
        loop {
            drop(checkout(&pool).await);
            tokio::time::sleep(ms(1)).await;
        }
    };
    tokio::select! {
        () = until_open(&pool, 2) => {}
        () = calls => unreachable!("the calls have no end"),
    }
    assert_eq!(numbers(&pool.places).0, 2);
    pool.close();
    database.drop().await;
}
