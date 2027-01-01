//! Sends that wait for a connection together: which of them go in one statement, and what
//! each call hears. The tests count statements by name. A test holds every connection of its
//! pool, so all sends stand in the line before the first connection comes.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use futures::future::join_all;
use tokio::task::unconstrained;
use uuid::Uuid;

use super::*;
use crate::broker::core_rows::checkout_batch;
use crate::broker::enqueue_task::send_task;
use crate::broker::pools::{
    transaction_mode_core_pool_for_test_url, worker_core_pool_for_test_url, CloseOutcome,
    CoreHandle, PoolProfile,
};
use crate::broker::repeat::first_copy::{first_copy_of_call, FirstCopy, UnsettledFirstCopy};
use crate::broker::repeat::{repeat_task_send, RepeatOutcome, RepeatWrite};
use crate::broker::round_trip_ceilings::{
    SEND_OF_A_GROUP, SEND_OF_A_GROUP_STATEMENTS, SEND_OF_ONE_ITEM_STATEMENTS,
};
use crate::broker::send_in_one_statement::NotWritten;
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use crate::test_support::route_doorbells::RouteDoorbells;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::{ConnectionEnvironment, TypedStatement, UnknownOutcomeCause};
use perennial_core_model::core::config::child_sizing::WORKER_RESERVED_CONNECTIONS;
use perennial_core_model::core::defaults::LOCK_NS_CALL;
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::manifest::WholeMicroseconds;

const LOG: StatementLog = StatementLog::Off;

const SEND_ALONE: &str = SEND_OF_ONE_ITEM_STATEMENTS[0];
const SEND_TOGETHER: &str = SEND_OF_A_GROUP_STATEMENTS[0];
const RING_OF_A_GROUP: &str = SEND_OF_A_GROUP_STATEMENTS[1];

/// The looks at the server before a test gives up on a state that must come. Test tuning: the
/// state comes in milliseconds, and the bound only ends a broken test.
const LOOKS: u32 = 3_000;
const BETWEEN_LOOKS: Duration = Duration::from_millis(10);

/// A client on `config` with its open pools. Their pump runs: a close waits for it, and a held
/// pump would make each close wait up to its bound.
fn client_on(config: &PostgresConfig) -> (CoreHandle, Arc<OpenPools>) {
    let handle = CoreHandle::open_with_environment(
        config,
        PoolProfile::Producer,
        ConnectionEnvironment::isolated(),
    )
    .expect("the settings of a test client are accepted");
    let pools = handle.pools().expect("the pools of a test client open");
    (handle, pools)
}

/// The open pools of a client on `config`. Their pump never drains, so a test reads the notices
/// that a send owes.
fn pools_on(config: &PostgresConfig) -> Arc<OpenPools> {
    let (_handle, pools) = client_on(config);
    pools.hold_the_pump_for_test();
    pools
}

fn config_of(url: &str, connections: u32) -> PostgresConfig {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = connections;
    config.max_overflow = 0;
    config
}

/// The pools of a client with `connections` connections that made one send, so its pool
/// knows the retention class of the plain task.
async fn warm_pools(fx: &TaskSendFixture, connections: u32) -> Arc<OpenPools> {
    let pools = pools_on(&config_of(fx.pool.url(), connections));
    warm(fx, &pools).await;
    pools
}

async fn warm(fx: &TaskSendFixture, pools: &OpenPools) {
    let drain = NoticeDrain::LeaveInOutbox;
    let _sent = send_task(pools.main(), LOG, drain, &plain(fx), SendMode::Fresh)
        .await
        .expect("the transaction sends");
}

fn prepared(item: &TaskSendItem) -> Arc<PreparedTaskSend> {
    Arc::new(prepare_task_send(item, &PrepareSendConfig::default()).expect("a valid send"))
}

fn send_of(fx: &TaskSendFixture, task: &str, input: &[u8]) -> Arc<PreparedTaskSend> {
    prepared(&TaskSendItem::new(
        task,
        fx.period_14d_class,
        input.to_vec(),
    ))
}

fn plain(fx: &TaskSendFixture) -> Arc<PreparedTaskSend> {
    send_of(fx, "plain_task", b"1")
}

/// A plain send with an input of `bytes` bytes.
fn plain_of(fx: &TaskSendFixture, bytes: usize) -> Arc<PreparedTaskSend> {
    let text = format!("\"{}\"", "v".repeat(bytes - 2));
    send_of(fx, "plain_task", text.as_bytes())
}

type Answer = Result<OneStatementSend, SendOfOneItemError>;

/// The send of `item` by a call of its own.
async fn call(pools: &Arc<OpenPools>, item: &Arc<PreparedTaskSend>) -> Answer {
    let send = SendOfOneItem {
        item,
        made_with: None,
        lineage: None,
    };
    send_one_item(pools, LOG, send).await
}

/// `item` as a member of a group.
fn member_of(pools: &OpenPools, item: &Arc<PreparedTaskSend>) -> GroupMember {
    let send = SendOfOneItem {
        item,
        made_with: None,
        lineage: None,
    };
    GroupMember::of(pools.main(), &send).expect("a plain send can go together")
}

/// Polls `future` once. No budget of the runtime cuts the poll, so each call inside it runs up
/// to its first wait.
async fn starts<F: Future>(future: Pin<&mut F>) {
    let first_poll = futures::poll!(unconstrained(future));
    assert!(first_poll.is_pending(), "each call waits");
}

/// The runner of the line of `pools`, which the test polls itself. So the test knows when the
/// runner stands in the line of the pool. A send that joins starts no other runner.
fn runner_of_the_test(pools: &Arc<OpenPools>) -> Pin<Box<impl Future<Output = ()>>> {
    pools.waiting_sends().lock().runner = Runner::Waits;
    Box::pin(run_caught(Arc::clone(pools)))
}

/// Sends `items` at once while the test holds every connection of `pools`, and gives the
/// connections back when all of them wait.
async fn sent_after_a_wait(
    pools: &Arc<OpenPools>,
    connections: u32,
    items: &[Arc<PreparedTaskSend>],
) -> Vec<Answer> {
    let held = hold(pools, connections).await;
    let mut calls = Box::pin(join_all(items.iter().map(|item| call(pools, item))));
    starts(calls.as_mut()).await;
    assert_eq!(waiting(pools), items.len(), "every send waits in the line");
    drop(held);
    calls.await
}

async fn hold(pools: &OpenPools, connections: u32) -> Vec<PooledConnection> {
    let mut held = Vec::new();
    for _ in 0..connections {
        let connection = pools.main().checkout(CheckoutClass::Batch).await;
        held.push(connection.expect("a free connection"));
    }
    held
}

fn waiting(pools: &OpenPools) -> usize {
    pools.waiting_sends().lock().sends.len()
}

/// The run that `answer` says is written.
fn written(answer: &Answer) -> Uuid {
    match answer {
        Ok(OneStatementSend::Sent(sent)) => match sent.items.as_slice() {
            [one] => one.task_run_id(),
            other => panic!("one send has one answer: {other:?}"),
        },
        other => panic!("the send is written: {other:?}"),
    }
}

fn ids_of(items: &[Arc<PreparedTaskSend>]) -> Vec<Uuid> {
    items.iter().map(|item| item.task_run_id).collect()
}

/// The statements of sends that `pools` ran since `before`, each with its count.
struct Statements<'a> {
    pools: &'a OpenPools,
    before: BTreeMap<&'static str, u64>,
}

impl<'a> Statements<'a> {
    fn from_now(pools: &'a OpenPools) -> Self {
        let before = pools.main().sent_by_name().so_far();
        Self { pools, before }
    }

    /// The runs of the statement `name`.
    fn of(&self, name: &str) -> u64 {
        let sent = self.pools.main().sent_by_name().since(&self.before);
        sent.get(name).copied().unwrap_or(0)
    }
}

/// How many of the runs `ids` have a run row and a waiting entry.
async fn stored(fx: &TaskSendFixture, ids: &[Uuid]) -> (i64, i64) {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let row = client
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY ($1)), \
                    (SELECT count(*) FROM perennial.perennial_attempt_queue \
                     WHERE task_run_id = ANY ($1) AND state = 1)",
            &[&ids],
        )
        .await
        .expect("count the rows");
    (row.get(0), row.get(1))
}

/// 64 sends at once on one connection. The first one finds the connection and goes alone.
/// The others wait, and go in two statements: 32 sends, the bound of a group, and 31.
#[tokio::test]
async fn sixty_four_sends_on_one_connection_take_three_send_statements() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items: Vec<_> = (0..64).map(|_| plain(&fx)).collect();
    let statements = Statements::from_now(&pools);

    let mut calls = Box::pin(join_all(items.iter().map(|item| call(&pools, item))));
    starts(calls.as_mut()).await;
    let in_the_line = waiting(&pools);
    let answers = calls.await;

    assert_eq!(in_the_line, 63, "one send found the connection");
    let runs: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(runs, ids_of(&items), "each call hears of its own run");
    assert_eq!(stored(&fx, &runs).await, (64, 64));
    assert_eq!(statements.of(SEND_ALONE), 1);
    assert_eq!(statements.of(SEND_TOGETHER), 2);
    assert_eq!(statements.of(RING_OF_A_GROUP), 2);
}

/// Two sends at once on a pool of two connections: each one finds a connection, or the pool
/// opens one for it. None of them waits, so no group is made.
#[tokio::test]
async fn a_send_that_finds_a_connection_goes_alone() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 2).await;
    let items = [plain(&fx), plain(&fx)];
    let statements = Statements::from_now(&pools);

    let answers = join_all(items.iter().map(|item| call(&pools, item))).await;

    let runs: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(runs, ids_of(&items));
    assert_eq!(statements.of(SEND_ALONE), 2);
    assert_eq!(statements.of(SEND_TOGETHER), 0);
}

/// One send of a group names a task that nobody registered. The group writes nothing, and
/// each send goes alone: the others are written, and that one gets the answer that it gets
/// alone.
#[tokio::test]
async fn a_send_that_the_server_does_not_write_stops_no_other_send_of_its_group() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let mut items: Vec<_> = (0..4).map(|_| plain(&fx)).collect();
    items.insert(2, send_of(&fx, "no_such_task", b"1"));
    let statements = Statements::from_now(&pools);

    let mut answers = sent_after_a_wait(&pools, 1, &items).await;

    let unknown = answers.remove(2);
    let nothing = OneStatementSend::NotWritten(NotWritten::AtTheServer);
    assert_eq!(unknown.expect("the statement answers"), nothing);
    items.remove(2);
    let runs: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(runs, ids_of(&items));
    assert_eq!(stored(&fx, &runs).await, (4, 4));
    assert_eq!(statements.of(SEND_TOGETHER), 1);
    assert_eq!(statements.of(SEND_ALONE), 5);
}

/// The value limit of the fixture is 1 MiB. Three values of 400,000 bytes are together above
/// it, and each one is below it: the group writes them, because each is the value of a call of
/// its own.
#[tokio::test]
async fn the_value_limit_holds_for_each_send_of_a_group_and_not_for_their_sum() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items: Vec<_> = (0..3).map(|_| plain_of(&fx, 400_000)).collect();
    let statements = Statements::from_now(&pools);

    let answers = sent_after_a_wait(&pools, 1, &items).await;

    let runs: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(runs, ids_of(&items));
    assert_eq!(statements.of(SEND_TOGETHER), 1);
    assert_eq!(statements.of(SEND_ALONE), 0);
}

/// A value above the limit beside two small ones: the small ones are written, and the large
/// one is refused as it is alone.
#[tokio::test]
async fn a_value_above_the_limit_stops_only_its_own_send() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items = [plain(&fx), plain_of(&fx, 1_048_600), plain(&fx)];

    let answers = sent_after_a_wait(&pools, 1, &items).await;

    assert_eq!(written(&answers[0]), items[0].task_run_id);
    assert_eq!(written(&answers[2]), items[2].task_run_id);
    let nothing = OneStatementSend::NotWritten(NotWritten::AtTheServer);
    assert!(
        matches!(&answers[1], Ok(answer) if *answer == nothing),
        "{:?}",
        answers[1]
    );
}

/// Eight values of 1,000,000 bytes: four of them stay within the bytes of a group, and the
/// others go in the next one.
#[tokio::test]
async fn a_group_stays_within_its_bytes() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items: Vec<_> = (0..8).map(|_| plain_of(&fx, 1_000_000)).collect();
    let statements = Statements::from_now(&pools);

    let answers = sent_after_a_wait(&pools, 1, &items).await;

    let runs: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(runs, ids_of(&items));
    assert_eq!(statements.of(SEND_TOGETHER), 2);
}

/// A call makes its deadline before it joins the line, so a call that joined later can have the
/// earlier one. The statement of a group gets the latest of all.
#[tokio::test]
async fn a_group_has_the_latest_deadline_of_its_sends() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let line = pools.waiting_sends();
    let early = WorkDeadline::caller_work(Duration::from_secs(10));
    let late = WorkDeadline::caller_work(Duration::from_secs(20));

    let _calls = [early, late, early]
        .map(|deadline| line.join(member_of(&pools, &plain(&fx)), LOG, deadline));

    let Taken::Last(NextSends::Together(group)) = line.take() else {
        panic!("three small sends go in one group");
    };
    assert_eq!(group.members.len(), 3);
    assert_eq!(group.deadline, late);
}

/// The statement of a group of two still waits in the server when the deadline of the first call
/// passes. That call waits no longer, and hears that its send may be written. The statement goes
/// on, because the other call has time left, and that call gets its answer.
#[tokio::test]
async fn a_call_stops_at_its_own_deadline_and_its_group_goes_on() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items = [(); 2].map(|()| plain_with_the_held_priority(&fx));
    let held = HeldPriority::take(&fx).await;
    let connection = hold(&pools, 1).await;
    let own = Duration::from_secs(3);
    let wait = |item, deadline| wait_in_the_line(&pools, LOG, member_of(&pools, item), deadline);
    let mut first = Box::pin(wait(&items[0], WorkDeadline::caller_work(own)));
    let mut second = Box::pin(wait(&items[1], pools.main().caller_work_deadline()));
    starts(first.as_mut()).await;
    starts(second.as_mut()).await;
    drop(connection);
    let _call_locks = held.call_locks_of_the_waiting_statement().await;

    let GroupAnswer::ReplyLost(failure) = first.await else {
        panic!("the first call stops while its group waits in the server");
    };
    held.release().await;
    let GroupAnswer::Sent(sent) = second.await else {
        panic!("the group goes on for the second call");
    };

    assert!(
        matches!(
            &*failure,
            StatementFailure::OutcomeUnknown {
                cause: UnknownOutcomeCause::CommitNotAnswered { bound },
                ..
            } if *bound == own
        ),
        "{failure}"
    );
    assert_eq!(sent.task_run_id(), items[1].task_run_id);
    assert_eq!(stored(&fx, &ids_of(&items)).await, (2, 2));
}

/// Six sends of two tasks on two queues have three routes. Their group rings each route once,
/// and its commit owes no notice.
#[tokio::test]
async fn a_group_rings_each_of_its_routes_once_and_owes_no_notice() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let elsewhere = || {
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"1".to_vec());
        item.queue_override = Some("secondary".to_owned());
        prepared(&item)
    };
    let shared = || send_of(&fx, "shared_task", b"1");
    let items = [
        plain(&fx),
        elsewhere(),
        shared(),
        plain(&fx),
        elsewhere(),
        shared(),
    ];
    crate::test_support::owed_notices::send_every_owed_notice(&fx.pool).await;
    let mut doorbells = RouteDoorbells::listen(fx.pool.url()).await;
    let statements = Statements::from_now(&pools);

    let answers = sent_after_a_wait(&pools, 1, &items).await;

    let runs: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(runs, ids_of(&items));
    assert_eq!(statements.of(SEND_TOGETHER), 1);
    let rung = doorbells.rung().await;
    let mut channels: Vec<&str> = rung.iter().map(|(channel, _)| channel.as_str()).collect();
    channels.sort_unstable();
    channels.dedup();
    assert_eq!((rung.len(), channels.len()), (3, 3), "{rung:?}");
    assert_eq!(owed_notices(&fx).await, 0);
}

async fn owed_notices(fx: &TaskSendFixture) -> i64 {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let row = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox",
            &[],
        )
        .await;
    row.expect("count the owed notices").get(0)
}

/// A group is one round trip on a connection that rang the doorbells of a group before: the
/// two statements go together. The first group of a connection prepares the second statement
/// after the answer of the first one, so it takes two.
#[tokio::test]
async fn a_group_takes_one_round_trip_on_a_connection_that_sent_one_before() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    for expected in [SEND_OF_A_GROUP + 1, SEND_OF_A_GROUP, SEND_OF_A_GROUP] {
        let items: Vec<_> = (0..32).map(|_| plain(&fx)).collect();
        let before = pools.main().statements_sent();

        let answers = sent_after_a_wait(&pools, 1, &items).await;

        assert_eq!(answers.iter().map(written).count(), 32);
        assert_eq!(pools.main().statements_sent() - before, expected);
    }
}

/// One send waits with no other: when the connection comes, it goes with the statement for one
/// item.
#[tokio::test]
async fn a_send_that_waits_with_no_other_goes_alone() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items = [plain(&fx)];
    let statements = Statements::from_now(&pools);

    let answers = sent_after_a_wait(&pools, 1, &items).await;

    assert_eq!(written(&answers[0]), items[0].task_run_id);
    assert_eq!(statements.of(SEND_ALONE), 1);
    assert_eq!(statements.of(SEND_TOGETHER), 0);
}

/// One send waits with no other, and behind it another user of the pool waits for a connection.
/// The send goes on the connection that came for it: its run is stored before the other user
/// gets a connection.
#[tokio::test]
async fn a_send_that_waited_with_no_other_goes_before_a_checkout_that_waits_behind_it() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let item = plain(&fx);
    let held = hold(&pools, 1).await;
    let mut runner = runner_of_the_test(&pools);
    let mut sending = Box::pin(call(&pools, &item));
    starts(sending.as_mut()).await;
    starts(runner.as_mut()).await;
    let mut other_user = Box::pin(pools.main().checkout(CheckoutClass::Batch));
    starts(other_user.as_mut()).await;
    assert_eq!(pools.main().status().waiting, 2, "first the runner");

    drop(held);
    let stored_before = async {
        let _connection = other_user.await.expect("a connection comes");
        stored(&fx, &[item.task_run_id]).await
    };
    let (answer, (), stored_before) = tokio::join!(sending, runner, stored_before);

    assert_eq!(stored_before, (1, 1), "the send went first");
    assert_eq!(written(&answer), item.task_run_id);
}

/// The server does not write the one send that waited: nobody registered its task. The call
/// hears that after one statement, as alone, and the connection is free for what it does next.
#[tokio::test]
async fn a_send_that_waited_alone_and_is_not_written_gives_its_connection_back() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items = [send_of(&fx, "no_such_task", b"1")];
    let statements = Statements::from_now(&pools);

    let mut answers = sent_after_a_wait(&pools, 1, &items).await;

    let nothing = OneStatementSend::NotWritten(NotWritten::AtTheServer);
    assert_eq!(answers.remove(0).expect("the statement answers"), nothing);
    assert_eq!(statements.of(SEND_ALONE), 1);
    assert!(pools.main().has_room(CheckoutClass::Batch));
}

/// A call goes away with the connection that the runner gave it, or just before the runner
/// gives it one. The connection goes back to the pool both times, and nothing is written.
#[tokio::test]
async fn the_connection_of_a_call_that_goes_away_goes_back_to_the_pool() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let batch = CheckoutClass::Batch;
    let gone = plain(&fx);
    let held = hold(&pools, 1).await;
    let runner = runner_of_the_test(&pools);
    let mut call_that_goes = Box::pin(call(&pools, &gone));
    starts(call_that_goes.as_mut()).await;
    drop(held);
    runner.await;
    assert!(!pools.main().has_room(batch), "the call has the connection");

    drop(call_that_goes);

    assert!(pools.main().has_room(batch));
    assert_eq!(stored(&fx, &[gone.task_run_id]).await, (0, 0));
    let connection = hold(&pools, 1).await.pop().expect("the only connection");
    let (to_the_call, answer) = oneshot::channel();
    drop(answer);
    hand_over(connection, to_the_call);
    assert!(pools.main().has_room(batch));
}

/// A call goes away while no connection comes. The line keeps nothing of its send: its place is
/// free at once, and nothing in the line holds its input.
#[tokio::test]
async fn a_call_that_goes_away_leaves_nothing_in_the_line() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let item = plain(&fx);
    let _held = hold(&pools, 1).await;
    let mut call_that_goes = Box::pin(call(&pools, &item));
    starts(call_that_goes.as_mut()).await;
    assert_eq!((waiting(&pools), Arc::strong_count(&item)), (1, 2));

    drop(call_that_goes);

    assert_eq!((waiting(&pools), Arc::strong_count(&item)), (0, 1));
}

/// The call that waits longest, and started the runner, goes away. Its send is not written,
/// and the sends behind it go together.
#[tokio::test]
async fn a_call_that_goes_away_leaves_its_send_out_and_the_others_go_on() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let (gone, items) = (plain(&fx), [plain(&fx), plain(&fx)]);
    let statements = Statements::from_now(&pools);
    let held = hold(&pools, 1).await;
    let mut first = Box::pin(call(&pools, &gone));
    starts(first.as_mut()).await;
    let mut others = Box::pin(join_all(items.iter().map(|item| call(&pools, item))));
    starts(others.as_mut()).await;

    drop(first);
    drop(held);
    let answers = others.await;

    let runs: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(runs, ids_of(&items));
    assert_eq!(stored(&fx, &[gone.task_run_id]).await, (0, 0));
    assert_eq!(statements.of(SEND_TOGETHER), 1);
    assert_eq!(statements.of(SEND_ALONE), 0);
}

/// Every call has gone before a connection comes: nothing is written, the runner ends, and
/// the next send goes as before.
#[tokio::test]
async fn the_runner_ends_when_every_call_has_gone() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let (gone, next) = (plain(&fx), plain(&fx));
    let held = hold(&pools, 1).await;
    let mut call_that_goes = Box::pin(call(&pools, &gone));
    starts(call_that_goes.as_mut()).await;

    drop(call_that_goes);
    drop(held);
    until_no_runner_waits(&pools).await;

    assert_eq!(waiting(&pools), 0);
    assert_eq!(stored(&fx, &[gone.task_run_id]).await, (0, 0));
    assert_eq!(written(&call(&pools, &next).await), next.task_run_id);
}

/// Every call has gone while no connection comes. The runner still waits for one, and no send is
/// left: a close of the handle finds no write in flight.
#[tokio::test]
async fn a_close_finds_no_write_when_every_call_has_gone() {
    let fx = TaskSendFixture::new().await;
    let (handle, pools) = client_on(&config_of(fx.pool.url(), 1));
    warm(&fx, &pools).await;
    let gone = plain(&fx);
    let _held = hold(&pools, 1).await;
    let mut call_that_goes = Box::pin(call(&pools, &gone));
    starts(call_that_goes.as_mut()).await;
    drop(call_that_goes);
    until_the_runner_waits_for_a_connection(&pools).await;
    assert_eq!(pools.waiting_sends().lock().runner, Runner::Waits);

    assert_eq!(handle.close().await, CloseOutcome::Closed);
}

/// The calls of a group go away while its statement runs in the server. A close of the handle
/// waits for the statement, and the group is written.
#[tokio::test]
async fn a_close_waits_for_a_group_whose_calls_have_gone() {
    let fx = TaskSendFixture::new().await;
    let (handle, pools) = client_on(&config_of(fx.pool.url(), 1));
    warm(&fx, &pools).await;
    let items = [(); 3].map(|()| plain_with_the_held_priority(&fx));
    let priority = HeldPriority::take(&fx).await;
    let held = hold(&pools, 1).await;
    let mut calls = Box::pin(join_all(items.iter().map(|item| call(&pools, item))));
    starts(calls.as_mut()).await;
    drop(held);
    let _the_statement_runs = priority.call_locks_of_the_waiting_statement().await;
    drop(calls);

    let mut closing = Box::pin(handle.close());
    let ended_early = tokio::time::timeout(10 * BETWEEN_LOOKS, closing.as_mut()).await;
    priority.release().await;

    assert!(ended_early.is_err(), "the close waits: {ended_early:?}");
    assert_eq!(closing.await, CloseOutcome::Closed);
    assert_eq!(stored(&fx, &ids_of(&items)).await, (3, 3));
}

/// Waits until the runner of the line stands in the line of the pool. The runner is a task of its
/// own, so it can begin later than the call that started it.
async fn until_the_runner_waits_for_a_connection(pools: &OpenPools) {
    for _ in 0..LOOKS {
        if pools.main().status().waiting > 0 {
            return;
        }
        tokio::time::sleep(BETWEEN_LOOKS).await;
    }
    panic!("the runner does not wait for a connection");
}

async fn until_no_runner_waits(pools: &OpenPools) {
    for _ in 0..LOOKS {
        if pools.waiting_sends().lock().runner == Runner::None {
            return;
        }
        tokio::time::sleep(BETWEEN_LOOKS).await;
    }
    panic!("the runner still waits, and no call does");
}

/// No connection comes within the checkout wait of the pool. Each call has the failure that
/// it has alone: nothing was sent.
#[tokio::test]
async fn a_send_that_gets_no_connection_in_time_was_not_sent() {
    let fx = TaskSendFixture::new().await;
    let mut config = config_of(fx.pool.url(), 1);
    config.pool_timeout = WholeMicroseconds::from_secs(1);
    let pools = pools_on(&config);
    warm(&fx, &pools).await;
    let items = [plain(&fx), plain(&fx)];
    let held = hold(&pools, 1).await;

    let answers = join_all(items.iter().map(|item| call(&pools, item))).await;

    drop(held);
    for answer in &answers {
        assert!(
            matches!(
                answer,
                Err(SendOfOneItemError::Send(SendTaskError::Broker(
                    BrokerError::Statement(StatementFailure::NotSent { .. })
                )))
            ),
            "{answer:?}"
        );
    }
    until_no_runner_waits(&pools).await;
    assert_eq!(stored(&fx, &ids_of(&items)).await, (0, 0));
}

/// The server commits a group of three, and its reply is lost. Each call hears that its send
/// may be written, and the repeat of each one finds its own run.
#[tokio::test]
async fn a_lost_reply_tells_each_call_of_the_group_and_each_repeat_finds_its_own_run() {
    let fx = TaskSendFixture::new().await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let pools = pools_on(&config_of(&proxy.plaintext_url_for(fx.pool.url()), 1));
    warm(&fx, &pools).await;
    let items = [plain(&fx), plain(&fx), plain(&fx)];
    // The end of the reply of a statement that gave three rows.
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(b"SELECT 3\0"));

    let answers = sent_after_a_wait(&pools, 1, &items).await;

    for answer in &answers {
        assert!(
            matches!(answer, Err(SendOfOneItemError::GroupReplyLost(_))),
            "{answer:?}"
        );
    }
    assert_each_repeat_finds_its_own_run(&fx, &items).await;
}

/// Each of `items` was written by its first copy, and the repeat of each send finds its run.
async fn assert_each_repeat_finds_its_own_run(
    fx: &TaskSendFixture,
    items: &[Arc<PreparedTaskSend>],
) {
    let all = i64::try_from(items.len()).expect("a small group");
    assert_eq!(stored(fx, &ids_of(items)).await, (all, all));
    for item in items {
        let drain = NoticeDrain::LeaveInOutbox;
        let repeated = repeat_task_send(&fx.core, LOG, drain, item, RepeatWrite::Allowed)
            .await
            .expect("the repeat answers");
        match repeated {
            RepeatOutcome::Repaired {
                first_call_committed: true,
                answer,
            } => assert_eq!(answer.item.task_run_id(), item.task_run_id),
            other @ (RepeatOutcome::Repaired { .. }
            | RepeatOutcome::RefusedFirstCallNotCommitted { .. }
            | RepeatOutcome::OutcomeUnknowable { .. }) => {
                panic!("the first copy committed: {other:?}")
            }
        }
    }
}

/// The task that sends a group panics after the group committed. Each call of the group hears
/// that its send may be written, and none of them panics. The log has the panic, and the
/// connection is free for the next send.
#[tokio::test]
async fn a_group_that_panics_tells_each_of_its_calls_that_its_send_may_be_written() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items = [plain(&fx), plain(&fx), plain(&fx)];
    let log = crate::test_support::LogCapture::new();
    let _installed = log.set_default();
    let held = hold(&pools, 1).await;
    let runner = runner_of_the_test(&pools);
    let mut calls = Box::pin(join_all(items.iter().map(|item| call(&pools, item))));
    starts(calls.as_mut()).await;
    pools.waiting_sends().make_the_next_group_panic();

    drop(held);
    let ((), answers) = tokio::join!(runner, calls);

    for answer in &answers {
        let Err(SendOfOneItemError::GroupReplyLost(failure)) = answer else {
            panic!("the group panicked: {answer:?}");
        };
        let no_answer = UnknownOutcomeCause::WorkEndedWithNoAnswer.to_string();
        assert!(failure.to_string().contains(&no_answer), "{failure}");
    }
    let logged = log.events();
    let panics = logged
        .iter()
        .filter(|event| event.field("cause") == Some("the group was made to panic by a test"));
    assert_eq!(panics.count(), 1, "{logged:?}");
    assert_each_repeat_finds_its_own_run(&fx, &items).await;
    let next = plain(&fx);
    assert_eq!(written(&call(&pools, &next).await), next.task_run_id);
}

/// The last group of a runner is still in the server when new sends come, so they have a runner
/// of their own. The group panics. Its calls hear that their sends may be written, and the new
/// sends stay in the line and go together.
#[tokio::test]
async fn a_panic_of_a_group_does_not_touch_the_sends_that_wait_after_it() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let first = [(); 2].map(|()| plain_with_the_held_priority(&fx));
    let after = [(); 3].map(|()| plain(&fx));
    let held = HeldPriority::take(&fx).await;
    let statements = Statements::from_now(&pools);
    let sending = tokio::spawn({
        let (pools, first) = (Arc::clone(&pools), first.clone());
        async move { sent_after_a_wait(&pools, 1, &first).await }
    });
    let _call_locks = held.call_locks_of_the_waiting_statement().await;
    let mut calls = Box::pin(join_all(after.iter().map(|item| call(&pools, item))));
    starts(calls.as_mut()).await;
    assert_eq!(waiting(&pools), 3, "the first group is out of the line");
    pools.waiting_sends().make_the_next_group_panic();

    held.release().await;
    let (panicked, answers) = tokio::join!(sending, calls);

    for answer in panicked.expect("no call panics") {
        assert!(
            matches!(answer, Err(SendOfOneItemError::GroupReplyLost(_))),
            "{answer:?}"
        );
    }
    assert_each_repeat_finds_its_own_run(&fx, &first).await;
    let written: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(written, ids_of(&after));
    assert_eq!(statements.of(SEND_TOGETHER), 2, "one for each group");
    assert_eq!(statements.of(SEND_ALONE), 0, "no send went alone");
}

/// The priority of the sends that a [`HeldPriority`] stops.
const HELD_PRIORITY: i16 = 77;

/// A plain send with the priority [`HELD_PRIORITY`].
fn plain_with_the_held_priority(fx: &TaskSendFixture) -> Arc<PreparedTaskSend> {
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"1".to_vec());
    item.priority = HELD_PRIORITY;
    prepared(&item)
}

/// A session that has written the priority [`HELD_PRIORITY`] of each route and not ended. The
/// list statement of a send with that priority waits for it in the server. It took its call
/// locks before that step, so it holds them while it waits.
struct HeldPriority {
    session: tokio_postgres::Client,
}

impl HeldPriority {
    async fn take(fx: &TaskSendFixture) -> Self {
        let session = crate::test_support::connect(fx.pool.url()).await;
        session
            .batch_execute(&format!(
                "BEGIN; INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
                 SELECT route_id, {HELD_PRIORITY} FROM perennial.perennial_claim_routes \
                 WHERE kind = 1"
            ))
            .await
            .expect("write the priority of each route");
        Self { session }
    }

    /// Waits until a statement waits for this session, and gives the call locks that are held
    /// in the database then.
    async fn call_locks_of_the_waiting_statement(&self) -> i64 {
        for _ in 0..LOOKS {
            let row = self
                .session
                .query_one(
                    "SELECT (SELECT count(*) FROM pg_stat_activity \
                             WHERE pg_backend_pid() = ANY (pg_blocking_pids(pid))), \
                            (SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database \
                             WHERE d.datname = current_database() AND l.granted \
                               AND l.locktype = 'advisory' AND l.classid = $1::int8::oid)",
                    &[&i64::from(LOCK_NS_CALL)],
                )
                .await
                .expect("read the locks");
            let (waits, call_locks): (i64, i64) = (row.get(0), row.get(1));
            if waits > 0 {
                return call_locks;
            }
            tokio::time::sleep(BETWEEN_LOOKS).await;
        }
        panic!("no statement waits for the priority");
    }

    async fn release(self) {
        self.session
            .batch_execute("ROLLBACK")
            .await
            .expect("release the priority");
    }
}

/// What a repeat of the send of `id` hears of the first copy.
async fn first_copy_of(fx: &TaskSendFixture, id: Uuid) -> FirstCopy {
    static NOTHING: TypedStatement = TypedStatement::new("nothing", "SELECT 1", &[]);
    let deadline = fx.core.caller_work_deadline();
    let mut connection = checkout_batch(&fx.core, &NOTHING, deadline)
        .await
        .expect("a connection");
    first_copy_of_call(&mut connection, LOG, &[id], deadline)
        .await
        .expect("the look answers")
}

/// A group runs in the server. It holds the call lock of each of its sends, so a repeat of any
/// of them hears that the first copy still runs. When the group has ended, no repeat hears it.
#[tokio::test]
async fn a_repeat_of_each_send_of_a_running_group_hears_that_the_first_copy_runs() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let items = [(); 3].map(|()| plain_with_the_held_priority(&fx));
    let held = HeldPriority::take(&fx).await;
    let sending = tokio::spawn({
        let (pools, items) = (Arc::clone(&pools), items.clone());
        async move { sent_after_a_wait(&pools, 1, &items).await }
    });

    let call_locks = held.call_locks_of_the_waiting_statement().await;

    assert_eq!(call_locks, 3, "one lock for each send");
    let runs = FirstCopy::Unsettled(UnsettledFirstCopy::StillRuns);
    for item in &items {
        assert_eq!(first_copy_of(&fx, item.task_run_id).await, runs);
    }
    held.release().await;
    let answers = sending.await.expect("the calls end");
    let written: Vec<Uuid> = answers.iter().map(written).collect();
    assert_eq!(written, ids_of(&items));
    for item in &items {
        assert_ne!(first_copy_of(&fx, item.task_run_id).await, runs);
    }
}

/// A batch is one call: its statement holds the lock of its first id only, and its commit owes
/// the notice of its route.
#[tokio::test]
async fn a_batch_takes_one_call_lock_and_owes_its_notice() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    crate::test_support::owed_notices::send_every_owed_notice(&fx.pool).await;
    let items = [(); 3].map(|()| (*plain_with_the_held_priority(&fx)).clone());
    let held = HeldPriority::take(&fx).await;
    let sending = tokio::spawn({
        let pools = Arc::clone(&pools);
        async move {
            let request = OneStatementRequest {
                items: &items,
                made_with: None,
                lineage: None,
                mode: SendMode::Fresh,
                form: StatementForm::ByCount,
            };
            send_in_one_statement(pools.main(), LOG, NoticeDrain::LeaveInOutbox, request).await
        }
    });

    let call_locks = held.call_locks_of_the_waiting_statement().await;

    assert_eq!(call_locks, 1, "the lock of the first id");
    held.release().await;
    let sent = sending
        .await
        .expect("the call ends")
        .expect("the batch is sent");
    assert!(matches!(sent, OneStatementSend::Sent(answer) if answer.items.len() == 3));
    assert_eq!(owed_notices(&fx).await, 1);
}

/// A pool has room for a checkout while a connection is free or may be opened. A worker keeps
/// its reserved connections from batch work, so its pool has no room for a send earlier.
#[tokio::test]
async fn a_pool_has_room_while_a_checkout_of_the_class_would_not_wait() {
    let fx = TaskSendFixture::new().await;
    let batch = CheckoutClass::Batch;
    let main = pools_on(&config_of(fx.pool.url(), 2));
    let first = hold(&main, 1).await;
    assert!(main.main().has_room(batch), "the pool may open one more");
    let second = hold(&main, 1).await;
    assert!(!main.main().has_room(batch));
    drop(first);
    assert!(main.main().has_room(batch), "one came back");
    drop(second);

    let reserved = WORKER_RESERVED_CONNECTIONS.get();
    let worker = worker_core_pool_for_test_url(fx.pool.url(), reserved + 1);
    let _of_batch_work = worker
        .checkout(batch)
        .await
        .expect("the one for batch work");
    assert!(!worker.has_room(batch));
    assert!(worker.has_room(CheckoutClass::Reserved));
    worker.close();
    assert!(!worker.has_room(CheckoutClass::Reserved), "a closed pool");
}

/// A pool for a transaction pooler has no connection for a send: the send waits alone. A
/// direct pool in the same state puts it in the line.
#[tokio::test]
async fn a_pool_for_a_transaction_pooler_makes_no_groups() {
    let fx = TaskSendFixture::new().await;
    let pooled = transaction_mode_core_pool_for_test_url(fx.pool.url(), 1);
    let direct = pools_on(&config_of(fx.pool.url(), 1));
    let item = plain(&fx);
    let send = SendOfOneItem {
        item: &item,
        made_with: None,
        lineage: None,
    };
    let mut held = Vec::new();
    for pool in [&pooled, direct.main()] {
        let drain = NoticeDrain::LeaveInOutbox;
        let _knows_the_class = send_task(pool, LOG, drain, &plain(&fx), SendMode::Fresh)
            .await
            .expect("the transaction sends");
        let connection = pool.checkout(CheckoutClass::Batch).await;
        held.push(connection.expect("the only connection"));
        assert!(!pool.has_room(CheckoutClass::Batch));
    }

    assert!(matches!(way_of(&pooled, &send), Way::Alone));
    assert!(matches!(way_of(direct.main(), &send), Way::InTheLine(_)));
    pooled.close();
}

/// A keyed send waits for a connection alone: the insert of its key can wait for another
/// transaction, and a group would wait with it.
#[tokio::test]
async fn a_keyed_send_waits_alone() {
    let fx = TaskSendFixture::new().await;
    let pools = warm_pools(&fx, 1).await;
    let mut keyed = TaskSendItem::new("plain_task", fx.period_14d_class, b"1".to_vec());
    keyed.once = Some(perennial_core_model::core::SendOnce::new("one", 60).expect("a key"));
    let item = prepared(&keyed);
    let send = SendOfOneItem {
        item: &item,
        made_with: None,
        lineage: None,
    };
    let _held = hold(&pools, 1).await;

    assert!(matches!(way_of(pools.main(), &send), Way::Alone));
}
