//! The attempt relay under load, on PostgreSQL: 200 seats that call at once
//! cannot take the connections that a `begin` needs, a call that waits for its
//! place never runs after the end of its run, and the measurement of the two
//! constants of the relay.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::json;
use uuid::Uuid;

use super::relay::{Accepted, Admissions, AttemptRoute, ChannelRelay, ReplyLine, ReplyNotSent};
use super::{AttemptCalls, WorkerAttemptCalls};
use crate::worker::executor::protocol::{
    AttemptCallFrame, AttemptCallId, AttemptOccupant, AttemptReply, AttemptReplyFrame,
    ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT,
};
use perennial_core_db::db::{CheckoutClass, ConnectionEnvironment};
use perennial_core_model::core::config::child_sizing::ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER;
use perennial_core_model::core::config::worker_profile::WorkerProfile;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_operations::operations::QueuedAttempt;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::pools::{CoreHandle, OpenPools};
use perennial_core_store::broker::PoolProfile;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The seats of the load test.
const SEATS: u64 = 200;
/// The connections of the worker pool of the load test: the relay calls may
/// hold all but the reserve of it.
const POOL_CONNECTIONS: u32 = 12;
/// The longest that a `begin` of the load test may wait for its connection.
const BEGIN_BOUND: Duration = Duration::from_millis(500);
/// The wait of a checkout of the load test, in seconds.
const DEFAULT_CHECKOUT_WAIT_SECONDS: u32 = 30;
/// The wait of a checkout of the default pool test, in seconds: shorter than
/// the two lock windows of the test together.
const SHORT_CHECKOUT_WAIT_SECONDS: u32 = 2;
/// The time that the value names of the default pool test are locked, and the
/// time that the published values are locked after them: the two windows
/// together are longer than the checkout wait, one window is shorter.
const LOCK_WINDOW: Duration = Duration::from_millis(1200);
/// The places of a worker on the default pool of 5 connections: the 5
/// connections less the 2 that batch work leaves free.
const DEFAULT_POOL_PLACES: usize = 3;
/// The calls of the default pool test: the most that a worker relays at once.
const DEFAULT_POOL_CALLS: u64 = ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER as u64;
/// The connections of a worker pool that gives the relayed calls one place: that
/// one and the 2 that batch work leaves free.
const ONE_PLACE_CONNECTIONS: u32 = 3;
/// The name of the value that the load reads.
const VALUE_NAME: &str = "progress";

/// A line that counts the replies and keeps the call numbers of the answers.
#[derive(Clone, Default)]
struct CountingLine {
    replies: Arc<Mutex<Vec<AttemptReplyFrame>>>,
    gone: Arc<AtomicBool>,
}

impl CountingLine {
    fn count(&self) -> usize {
        self.replies
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

impl ReplyLine for CountingLine {
    fn send(
        &self,
        frame: AttemptReplyFrame,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ReplyNotSent>> + Send + '_>>
    {
        Box::pin(async move {
            match self.gone.load(Ordering::SeqCst) {
                true => Err(ReplyNotSent::ChannelGone),
                false => {
                    self.replies
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(frame);
                    Ok(())
                }
            }
        })
    }
}

/// An attempt that the worker of the fixture began, with a declared value.
struct LoadFixture {
    fixture: TaskSendFixture,
    attempt: QueuedAttempt,
    run_json: serde_json::Value,
}

async fn load_fixture() -> LoadFixture {
    let fixture = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fixture.period_14d_class, b"{}".to_vec());
    let sent = send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send"),
        SendMode::Fresh,
    )
    .await
    .expect("the send commits");
    let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
        panic!("the send created a new run");
    };
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue SET state = 3, worker_id = $2, \
         claim_generation = nextval('perennial.perennial_claim_generation'), \
         claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
         lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 AND state = 1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fixture.ids.worker_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("the attempt begins");
    let value_name_id: i32 = sql::query_scalar(
        "SELECT coalesce(max(value_name_id), 0) + 1 FROM perennial.perennial_value_names",
    )
    .fetch_one(&fixture.pool)
    .await
    .expect("an id");
    sql::query(
        "INSERT INTO perennial.perennial_value_names \
         (value_name_id, workflow_id, task_name_id, owner_kind, name) VALUES ($1, NULL, $2, 1, $3)",
    )
    .bind(value_name_id)
    .bind(fixture.ids.task_names["plain_task"])
    .bind(VALUE_NAME)
    .execute(&fixture.pool)
    .await
    .expect("the name is declared");
    let fence = AttemptFence::new(task_run_id, generation, fixture.ids.worker_id, 1)
        .expect("a valid fence");
    LoadFixture {
        attempt: QueuedAttempt::of_own_root(fence),
        run_json: json!({
            "id": task_run_id.to_string(),
            "retention_class": fixture.period_14d_class,
        }),
        fixture,
    }
}

/// The pools of a worker of `connections` connections on the test database.
fn worker_pools(url: &str, connections: u32) -> Arc<OpenPools> {
    worker_pools_waiting(url, connections, DEFAULT_CHECKOUT_WAIT_SECONDS)
}

/// The pools of a worker of `connections` connections whose checkout waits
/// at most `checkout_wait_seconds`.
fn worker_pools_waiting(url: &str, connections: u32, checkout_wait_seconds: u32) -> Arc<OpenPools> {
    let mut config = perennial_core_model::core::PostgresConfig::from_database_url(url);
    config.pool_size = connections;
    config.pool_timeout =
        perennial_core_model::manifest::WholeMicroseconds::from_secs(checkout_wait_seconds);
    config.max_overflow = 0;
    CoreHandle::open_with_environment(
        &config,
        PoolProfile::Worker,
        ConnectionEnvironment::isolated(),
    )
    .expect("the settings of a test worker pool are accepted")
    .pools()
    .expect("the pools open")
}

fn read_call(fixture: &LoadFixture) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(&json!({
            "op": "read_published_from_attempt",
            "args": {"run": fixture.run_json, "name": VALUE_NAME},
        }))
        .expect("the call writes"),
        values: Vec::new(),
    }
}

fn frame(fixture: &LoadFixture, number: u64, occupant: AttemptOccupant) -> AttemptCallFrame {
    AttemptCallFrame::new(
        AttemptCallId::new(number).expect("a number"),
        occupant,
        &read_call(fixture),
    )
    .expect("a call")
}

fn seat(index: u64) -> AttemptOccupant {
    AttemptOccupant::Shared {
        dispatch: DispatchNumber::new(index).expect("a dispatch"),
        task_id: Uuid::from_u128(u128::from(index)),
    }
}

/// How many sessions of the test database wait for a lock now.
async fn lock_waiters(client: &tokio_postgres::Client) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
            &[],
        )
        .await
        .expect("read the activity")
        .get(0)
}

/// The relay of a worker whose 200 seats are admitted for the attempt of
/// `load`, on a worker pool of `POOL_CONNECTIONS` connections.
struct Flood {
    pools: Arc<OpenPools>,
    runner: Arc<WorkerAttemptCalls>,
    relay: ChannelRelay<CountingLine>,
    line: CountingLine,
    _held: Vec<super::relay::Admission>,
}

fn flood_of(load: &LoadFixture) -> Flood {
    let pools = worker_pools(load.fixture.pool.url(), POOL_CONNECTIONS);
    flood_on(load, pools, POOL_CONNECTIONS)
}

/// The relay of `flood_of` on `pools`, whose main pool has `connections`
/// connections.
fn flood_on(load: &LoadFixture, pools: Arc<OpenPools>, connections: u32) -> Flood {
    let connected = Arc::new(Connected::new(
        ConnectedScope::WorkerParent {
            pools: Arc::clone(&pools),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    ));
    let runner = Arc::new(WorkerAttemptCalls::new(
        connected,
        connections,
        perennial_core_model::core::client_family::ClientFamily::Rust,
        FaultSeam::Production,
        perennial_core_operations::client_calls::attempt::AttemptApp::NoClient,
    ));
    let admissions = Admissions::default();
    let line = CountingLine::default();
    let relay = ChannelRelay::new(
        AttemptRoute::Served(Arc::clone(&runner) as Arc<dyn AttemptCalls>),
        admissions.clone(),
        line.clone(),
        4242,
    );
    let held: Vec<_> = (1..=SEATS)
        .map(|index| admissions.admit(seat(index), load.attempt))
        .collect();
    Flood {
        pools,
        runner,
        relay,
        line,
        _held: held,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_hundred_seats_that_call_at_once_leave_the_connection_that_a_begin_needs() {
    let load = load_fixture().await;
    let Flood {
        pools,
        runner,
        relay,
        line,
        _held,
    } = flood_of(&load);

    // The value names are locked: each call that starts waits for the lock
    // on its connection, so the calls that run hold connections.
    let locker = perennial_core_store::test_support::connect(load.fixture.pool.url()).await;
    locker
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_value_names IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("lock the value names");
    let watcher = perennial_core_store::test_support::connect(load.fixture.pool.url()).await;

    let calls_per_seat = ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT as u64;
    for index in 1..=SEATS {
        for number in 1..=calls_per_seat {
            assert_eq!(
                relay.accept(frame(&load, number, seat(index))),
                Accepted::Started
            );
        }
    }
    let waiting_for = i64::try_from(ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER).expect("a small count");
    tokio::time::timeout(Duration::from_secs(20), async {
        while lock_waiters(&watcher).await < waiting_for {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the calls that run hold their connections");
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(
        runner.free_places(),
        0,
        "every place of the worker is taken"
    );
    assert_eq!(
        lock_waiters(&watcher).await,
        waiting_for,
        "only the calls that hold a place run: the other calls wait for a place"
    );
    let began = Instant::now();
    let begin_connection = pools
        .main()
        .checkout_within(CheckoutClass::Reserved, BEGIN_BOUND)
        .await
        .expect("a begin gets its connection while the calls wait");
    let waited = began.elapsed();
    drop(begin_connection);
    assert!(
        waited < BEGIN_BOUND,
        "the begin waited {waited:?} for its connection"
    );

    locker.batch_execute("COMMIT").await.expect("unlock");
    let total = (SEATS * calls_per_seat) as usize;
    tokio::time::timeout(Duration::from_secs(60), async {
        while line.count() < total {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("every call is answered once the lock is gone");
    assert_eq!(line.count(), total);
}

/// Two sessions that hold the value names and the published values locked in
/// `ACCESS EXCLUSIVE` mode, the first for the names and the second for the
/// values.
async fn lock_names_and_values(url: &str) -> (tokio_postgres::Client, tokio_postgres::Client) {
    let names = perennial_core_store::test_support::connect(url).await;
    names
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_value_names IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("lock the value names");
    let values = perennial_core_store::test_support::connect(url).await;
    values
        .batch_execute(
            "BEGIN; LOCK TABLE perennial.perennial_task_run_published_values IN ACCESS EXCLUSIVE MODE",
        )
        .await
        .expect("lock the published values");
    (names, values)
}

/// The replies of `line` that are not answers of their operation.
fn replies_that_are_not_answers(line: &CountingLine) -> Vec<AttemptReply> {
    line.replies
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .cloned()
        .map(AttemptReplyFrame::into_reply)
        .filter(|reply| !matches!(reply, AttemptReply::Reply(WireReply::Answered { .. })))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_with_the_default_pool_relays_eight_calls_at_once_and_fails_none() {
    let connections = WorkerProfile::default().resolved_parent_pool().get();
    let load = load_fixture().await;
    let pools = worker_pools_waiting(
        load.fixture.pool.url(),
        connections,
        SHORT_CHECKOUT_WAIT_SECONDS,
    );
    let Flood {
        runner,
        relay,
        line,
        _held,
        ..
    } = flood_on(&load, pools, connections);

    // A call reads the value names, then the published values. The value
    // names are locked for one window and the published values for two, so a
    // call holds its place through both windows, longer than a checkout may
    // wait, and each statement waits less than the statement bound. The
    // worker has 3 places for 8 calls: the 5 calls above the places wait for
    // a place, and every call is answered.
    let (names_locker, values_locker) = lock_names_and_values(load.fixture.pool.url()).await;
    for index in 1..=DEFAULT_POOL_CALLS {
        assert_eq!(
            relay.accept(frame(&load, 1, seat(index))),
            Accepted::Started
        );
    }
    tokio::time::sleep(LOCK_WINDOW).await;
    assert_eq!(
        runner.free_places(),
        0,
        "every place of the worker is taken, and the calls above the places wait for a place"
    );
    names_locker
        .batch_execute("COMMIT")
        .await
        .expect("unlock the value names");
    tokio::time::sleep(LOCK_WINDOW).await;
    values_locker
        .batch_execute("COMMIT")
        .await
        .expect("unlock the published values");

    let total = usize::try_from(DEFAULT_POOL_CALLS).expect("a small count");
    tokio::time::timeout(Duration::from_secs(60), async {
        while line.count() < total {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("every call is answered once the lock is gone");
    assert_eq!(
        runner.free_places(),
        DEFAULT_POOL_PLACES,
        "the worker has the places of its pool, and each is free again"
    );
    let unanswered = replies_that_are_not_answers(&line);
    assert!(
        unanswered.is_empty(),
        "no call fails on the default pool: {unanswered:?}"
    );
}

/// The write of one output chunk by the attempt of `load`, from the seat
/// `occupant`.
fn output_frame(load: &LoadFixture, occupant: AttemptOccupant) -> AttemptCallFrame {
    let chunk = b"written by a relayed call";
    let call = WireCall {
        meta: serde_json::to_vec(&json!({
            "op": "write_output",
            "args": {
                "run": load.run_json,
                "chunk": {"offset": 0, "length": chunk.len()},
            },
        }))
        .expect("the call writes"),
        values: chunk.to_vec(),
    };
    AttemptCallFrame::new(AttemptCallId::new(1).expect("a number"), occupant, &call)
        .expect("a call")
}

/// How many output chunks the run of `load` has.
async fn output_chunks(load: &LoadFixture) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_run_output WHERE task_run_id = $1",
    )
    .bind(load.attempt.fence.task_run_id)
    .fetch_one(&load.fixture.pool)
    .await
    .expect("read the output of the run")
}

/// Waits until `line` has `count` replies.
async fn until_replies(line: &CountingLine, count: usize) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while line.count() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the calls are answered");
}

/// A run can end while its call waits for a place: its deadline killed its
/// child, or an operator cancelled it. The call never runs, so it writes
/// nothing after the end of its run, and it gets a parent defect as its reply.
///
/// The one place goes to the calls in their order: the read of seat 1 holds it
/// and waits for a lock, the write of seat 2 waits next, and the read of seat 3
/// behind it. So the call of seat 2 is over once seat 3 has its reply.
#[tokio::test]
async fn a_call_whose_run_ended_while_it_waited_for_its_place_never_runs() {
    let load = load_fixture().await;
    let pools = worker_pools(load.fixture.pool.url(), POOL_CONNECTIONS);
    let Flood {
        runner,
        relay,
        line,
        _held: mut held,
        ..
    } = flood_on(&load, pools, ONE_PLACE_CONNECTIONS);
    let locker = perennial_core_store::test_support::connect(load.fixture.pool.url()).await;
    locker
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_value_names IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("lock the value names");
    let watcher = perennial_core_store::test_support::connect(load.fixture.pool.url()).await;

    assert_eq!(
        relay.accept(frame(&load, 1, seat(1))),
        Accepted::Started,
        "seat 1"
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        while lock_waiters(&watcher).await < 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the read of seat 1 waits for the lock");
    assert_eq!(runner.free_places(), 0, "seat 1 holds the one place");
    for waiting in [output_frame(&load, seat(2)), frame(&load, 1, seat(3))] {
        assert_eq!(relay.accept(waiting), Accepted::Started);
    }
    assert_eq!(lock_waiters(&watcher).await, 1, "the two calls wait");

    drop(held.remove(1));
    locker.batch_execute("COMMIT").await.expect("unlock");
    until_replies(&line, 3).await;
    assert_eq!(
        output_chunks(&load).await,
        0,
        "the call of the run that ended did not run"
    );
    assert_eq!(
        replies_that_are_not_answers(&line),
        vec![AttemptReply::ParentDefect],
        "the call of the run that ended has its reply, and the two reads have answers"
    );

    assert_eq!(
        relay.accept(output_frame(&load, seat(4))),
        Accepted::Started
    );
    until_replies(&line, 4).await;
    assert_eq!(
        output_chunks(&load).await,
        1,
        "the same call of a run that goes on writes"
    );
}

/// The calls per second of `calls` read calls of the one attempt, with
/// `occupants` occupants that each keep `per_occupant` calls in flight, on a
/// worker pool of `connections` connections and a worker semaphore of
/// `places` places. Not a test of a rule: the measurement that sets the two
/// constants.
async fn measured(
    load: &LoadFixture,
    (occupants, per_occupant): (u64, usize),
    (connections, places): (u32, usize),
    calls: u64,
) -> (f64, Duration) {
    let pools = worker_pools(load.fixture.pool.url(), connections);
    let connected = Arc::new(Connected::new(
        ConnectedScope::WorkerParent {
            pools,
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    ));
    let permits = Arc::new(tokio::sync::Semaphore::new(places));
    let handle = perennial_core_operations::client_calls::attempt::AttemptHandle::direct(
        perennial_core_operations::operations::CallOrigin::Attempt(load.attempt),
        connected,
        FaultSeam::Production,
    );
    let per_task = calls / occupants;
    let started = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..occupants {
        let handle = handle.clone();
        let permits = Arc::clone(&permits);
        let call = read_call(load);
        tasks.push(tokio::spawn(async move {
            let in_flight = Arc::new(tokio::sync::Semaphore::new(per_occupant));
            let mut done = Vec::new();
            let mut slowest = Duration::ZERO;
            for _ in 0..per_task {
                let place = Arc::clone(&in_flight)
                    .acquire_owned()
                    .await
                    .expect("a place of the occupant");
                let handle = handle.clone();
                let permits = Arc::clone(&permits);
                let call = call.clone();
                done.push(tokio::spawn(async move {
                    let _worker_place = permits.acquire().await.expect("a place of the worker");
                    let began = Instant::now();
                    let reply = handle
                        .run_wire(
                            call,
                            perennial_core_model::core::client_family::ClientFamily::Rust,
                        )
                        .await;
                    drop(place);
                    (began.elapsed(), reply)
                }));
            }
            for task in done {
                let (took, _reply) = task.await.expect("a call ends");
                slowest = slowest.max(took);
            }
            slowest
        }));
    }
    let mut slowest = Duration::ZERO;
    for task in tasks {
        slowest = slowest.max(task.await.expect("an occupant ends"));
    }
    (
        f64::from(u32::try_from(per_task * occupants).unwrap_or(u32::MAX))
            / started.elapsed().as_secs_f64(),
        slowest,
    )
}

/// Prints the measurement that sets [`ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER`]
/// and [`ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT`]. Run it by name with
/// `--ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the measurement that sets the constants of the relay; run by name"]
async fn the_measurement_of_the_relay_constants() {
    let load = load_fixture().await;
    println!("MEASURE worker places (200 occupants, 4 calls in flight each, pool 24)");
    for places in [1_usize, 2, 4, 6, 8, 12, 16, 22] {
        let (rate, slowest) = measured(&load, (200, 4), (24, places), 4_000).await;
        println!("MEASURE places={places} calls_per_second={rate:.0} slowest_call={slowest:?}");
    }
    println!("MEASURE calls in flight of one occupant (1 occupant, pool 24, 22 places)");
    for per_occupant in [1_usize, 2, 4, 8, 16] {
        let (rate, slowest) = measured(&load, (1, per_occupant), (24, 22), 2_000).await;
        println!(
            "MEASURE per_occupant={per_occupant} calls_per_second={rate:.0} slowest_call={slowest:?}"
        );
    }
}

const _: () = assert!(
    ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT >= 1
        && ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT <= ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER,
    "one occupant never holds more places than the worker has"
);
