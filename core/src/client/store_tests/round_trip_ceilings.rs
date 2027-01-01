//! The tests of `broker::round_trip_ceilings` that use the layer core.

use crate::client::operation_tests::wire_sends_test_support as wire;
use perennial_core_db::db::CorePool;
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_durable::durable_test_support::round_trip_ceilings::{
    graph_harness, pool_for_a_transaction_pooler, rows_and_entries, send_one_with_the_statement,
    start_with_the_statement,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::declarations::RetentionKind;
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_operations::operations::attempts::tests::support::{
    plain_codec, started_attempt,
};
use perennial_core_operations::operations::caller::test_adapter::{
    TestCallerTransaction, TestDriverError,
};
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::owed_notices::PumpPool;
use perennial_core_store::broker::pools::transaction_mode_core_pool_for_test_url;
use perennial_core_store::broker::round_trip_ceilings::{
    RoundTrips, FIRST_SEND_OF_A_CLIENT, FIRST_SEND_OF_A_ROUTE_PRIORITY, FIRST_START_OF_A_CLIENT,
    SEND_AFTER_A_DEPLOY, SEND_IN_A_CALLER_TRANSACTION, SEND_OF_AN_ATTEMPT, SEND_OF_A_WARM_CLIENT,
    SEND_WHOSE_KEY_EXISTS, START_AFTER_A_DEPLOY, START_OF_A_WARM_CLIENT,
    START_OF_ONE_RUN_STATEMENTS, WORKFLOW_START_ONE_RUN,
};
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::rerun::{CallerResult, CallerStatement, CallerTransaction};
use perennial_core_store::test_support::round_trip_ceilings::{counted, counted_named, LOG};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};
use serde_json::json;
use std::collections::BTreeMap;
use std::future::Future;

/// A send of one item starts a drain of the owed notices exactly when its commit owes
/// one: through a transaction pooler it pokes the pump of its process, and on a pool that
/// keeps its sessions it does not.
#[tokio::test]
async fn a_send_of_one_item_starts_a_drain_only_when_its_commit_owes() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let client = wire::client_on(fx.pool.url());
    // The first send reads the options of the task, and its pool then knows the class.
    for _warm in 0..2 {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
        });
        let opened = wire::call(&client, "send_task", args, b"1").await;
        assert!(matches!(opened, WireReply::Answered { .. }));
    }
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let pooled = pool_for_a_transaction_pooler(&fx, &item).await;
    perennial_core_store::test_support::owed_notices::send_every_owed_notice(&fx.pool).await;
    perennial_core_store::test_support::owed_notices::pump_until_idle(pools.pump()).await;

    let before = pools.pump().counts();
    let _rung = send_one_with_the_statement(pools.main(), NoticeDrain::Pump(&pools), &item).await;
    let after_the_pair = pools.pump().counts();
    assert_eq!(
        (after_the_pair.pokes, after_the_pair.runs),
        (before.pokes, before.runs),
        "a send that rings its doorbell starts no drain"
    );

    let _owed = send_one_with_the_statement(&pooled, NoticeDrain::Pump(&pools), &item).await;
    assert_eq!(pools.pump().counts().pokes, before.pokes + 1);
    perennial_core_store::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    let after_the_drain = pools.pump().counts();
    assert!(
        after_the_drain.drains > before.drains,
        "{after_the_drain:?}"
    );
    let reader = perennial_core_store::test_support::connect(fx.pool.url()).await;
    assert_eq!(
        rows_and_entries(&reader, "perennial_notice_outbox").await.0,
        0
    );
    pooled.close();
}

/// The sends of a client, with the read of the defaults: each send is one round trip, and
/// no drain of owed notices follows it. A send that silently took the transaction would
/// show as 11 more round trips and one drain.
#[tokio::test]
async fn a_warm_client_sends_with_one_round_trip_and_no_drain() {
    const SENDS: RoundTrips = 20;
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    let send = || async {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
        });
        match wire::call(&client, "send_task", args, b"1").await {
            WireReply::Answered { .. } => {}
            WireReply::Refused { meta } => {
                panic!("the send answers: {}", String::from_utf8_lossy(&meta))
            }
        }
    };
    // The first send reads the options of the task.
    send().await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    perennial_core_store::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    // The first send by the statement prepares the statement of the doorbell on its
    // connection. The pool gives the connection that came back last, so each later send has
    // that connection.
    for _warm in 0..2 {
        send().await;
    }
    let pump_before = pools.pump().counts();
    let (count, ()) = counted(pools.main(), async {
        for _send in 0..SENDS {
            send().await;
        }
    })
    .await;
    let pump_after = pools.pump().counts();
    eprintln!("ROUND_TRIPS sends of a warm client = {count} for {SENDS} sends");
    assert_eq!(count, SENDS, "one round trip for each send");
    assert_eq!(
        (pump_after.runs, pump_after.drains),
        (pump_before.runs, pump_before.drains),
        "no drain follows a send of one item"
    );
}

/// One send of `plain_task` by `client` that names no priority and no retention.
async fn send_with_left_out_options(client: &crate::client::ClientCore) {
    let args = json!({
        "task": wire::task("plain_task"),
        "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
    });
    match wire::call(client, "send_task", args, b"1").await {
        WireReply::Answered { .. } => {}
        WireReply::Refused { meta } => {
            panic!("the send answers: {}", String::from_utf8_lossy(&meta))
        }
    }
}

/// One send of `plain_task` by `client` with the priority `priority`.
async fn send_with_priority(client: &crate::client::ClientCore, priority: i16) {
    let args = json!({
        "task": wire::task("plain_task"),
        "item": { "input": wire::whole(b"1"), "due": { "kind": "now" }, "priority": priority },
    });
    match wire::call(client, "send_task", args, b"1").await {
        WireReply::Answered { .. } => {}
        WireReply::Refused { meta } => {
            panic!("the send answers: {}", String::from_utf8_lossy(&meta))
        }
    }
}

/// The priority of the queue of `plain_task` in the registry.
async fn queue_priority_of_the_plain_task(fx: &TaskSendFixture) -> i16 {
    let reader = perennial_core_store::test_support::connect(fx.pool.url()).await;
    reader
        .query_one(
            "SELECT q.priority FROM perennial.perennial_task_names t \
             JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
             WHERE t.name = 'plain_task'",
            &[],
        )
        .await
        .expect("the queue of the task")
        .get(0)
}

/// A new client on `url` that made one call, the read of the state of a queue. So it is connected,
/// and it has read neither the options of a task nor a retention class: the next send or start
/// is its first one.
async fn connected_client(url: &str) -> crate::client::ClientCore {
    let client = wire::client_on(url);
    let _any_answer = wire::call(
        &client,
        "read_queue_state",
        json!({ "name": "default" }),
        &[],
    )
    .await;
    client
}

/// The first send of a new client after the registration of its task is the read of the
/// options, and then the statements of each later send. No transaction goes, and no read of the
/// retention class.
#[tokio::test]
async fn the_first_send_of_a_new_client_reads_the_options_and_is_then_as_each_later_one() {
    let fx = TaskSendFixture::new().await;
    let client = connected_client(fx.pool.url()).await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let send = || send_with_left_out_options(&client);

    let (first, ()) =
        statements_of_a_send("first send of a new client", pools.main(), send()).await;
    let (next, ()) = statements_of_a_send("next send", pools.main(), send()).await;

    assert_eq!(first, BTreeMap::from(FIRST_SEND_OF_A_CLIENT));
    assert_eq!(next, BTreeMap::from(SEND_OF_A_WARM_CLIENT));
}

/// A first send that names its retention reads that class too, in one statement more.
#[tokio::test]
async fn the_first_send_that_names_its_retention_reads_the_class_and_takes_no_transaction() {
    let fx = TaskSendFixture::new().await;
    let client = connected_client(fx.pool.url()).await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let send = || async {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": {
                "input": wire::whole(b"1"),
                "due": { "kind": "now" },
                "retention": { "kind": "days", "days": 30 },
            },
        });
        let reply = wire::call(&client, "send_task", args, b"1").await;
        assert!(matches!(reply, WireReply::Answered { .. }), "{reply:?}");
    };

    let (first, ()) = statements_of_a_send("first send in a class", pools.main(), send()).await;

    let mut expected = BTreeMap::from(FIRST_SEND_OF_A_CLIENT);
    assert_eq!(expected.insert("wire_retention_period_class", 1), None);
    assert_eq!(first, expected);
}

/// The first send of a route with a new priority takes the statement, which writes nothing,
/// one read of the registry and the transaction, which writes the row of the route and the
/// priority. The next send with that priority takes one statement.
#[tokio::test]
async fn the_first_send_of_a_route_priority_takes_the_transaction_once() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    for _warm in 0..2 {
        send_with_left_out_options(&client).await;
    }
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let send = || send_with_priority(&client, 7);

    let (first, ()) = statements_of_a_send("first send of a priority", pools.main(), send()).await;
    let (next, ()) = statements_of_a_send("next send", pools.main(), send()).await;

    assert_eq!(first, BTreeMap::from(FIRST_SEND_OF_A_ROUTE_PRIORITY));
    assert_eq!(next, BTreeMap::from(SEND_OF_A_WARM_CLIENT));
}

/// The statement that drains the owed notices of a pool, by its name. The drain of a
/// send runs in a task of its own beside the sends: one counted send can show its own
/// drain and the one of the send before it. So the statements of a send leave it out.
const NOTICE_DRAIN_STATEMENT: &str = "send_owed_notices";

/// Runs `work`, the send `path`, and gives the statements that `pool` sent meanwhile,
/// each with its count, without the drains of owed notices ([`NOTICE_DRAIN_STATEMENT`]),
/// and the answer of `work`. Prints the statements for the report.
async fn statements_of_a_send<T, F: Future<Output = T>>(
    path: &str,
    pool: &CorePool,
    work: F,
) -> (BTreeMap<&'static str, RoundTrips>, T) {
    let before = pool.sent_by_name().so_far();
    let answer = work.await;
    let mut sent = pool.sent_by_name().since(&before);
    let _drains: Option<RoundTrips> = sent.remove(NOTICE_DRAIN_STATEMENT);
    eprintln!("STATEMENTS_BY_NAME {path} = {sent:?}");
    (sent, answer)
}

/// A deploy changes an option that the pool of a client remembers. The first send after
/// it asks the statement, which writes nothing. A read of the registry shows the other
/// option, so the call builds the send again with a read of the registry, and the
/// statement writes that send. No statement of a transaction goes. The next send takes
/// one statement: the pool remembers the options of the registry again.
#[tokio::test]
async fn the_first_send_of_a_client_after_a_deploy_builds_again_and_the_next_takes_one_statement() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    for _warm in 0..2 {
        send_with_left_out_options(&client).await;
    }
    // The route has sent with the priority of the deploy before, so the statement finds its row.
    let deployed_priority = queue_priority_of_the_plain_task(&fx).await + 1;
    send_with_priority(&client, deployed_priority).await;
    let deployed = perennial_core_store::test_support::sql::query(
        "UPDATE perennial.perennial_queues SET priority = priority + 1",
    )
    .execute(&fx.pool)
    .await
    .expect("the deploy of the priority");
    assert!(deployed.rows_affected() >= 1, "the deploy changed a queue");
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let send = || send_with_left_out_options(&client);

    let (after_the_deploy, ()) =
        statements_of_a_send("first send after a deploy", pools.main(), send()).await;
    let (next, ()) = statements_of_a_send("next send", pools.main(), send()).await;

    assert_eq!(after_the_deploy, BTreeMap::from(SEND_AFTER_A_DEPLOY));
    assert_eq!(next, BTreeMap::from(SEND_OF_A_WARM_CLIENT));
}

/// A deploy that gives the plain task other stored options with the same attempts: a copy
/// of its options row with another id. The priority of its queue and its retention class
/// stay.
const OTHER_STORED_OPTIONS_OF_THE_PLAIN_TASK: &str = "\
    WITH copy AS ( \
        INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
        SELECT (SELECT max(options_id) + 1 FROM perennial.perennial_task_options), \
               gen_random_uuid(), o.options \
        FROM perennial.perennial_task_options o \
        JOIN perennial.perennial_task_names t ON t.options_id = o.options_id \
        WHERE t.name = 'plain_task' \
        RETURNING options_id \
    ) \
    UPDATE perennial.perennial_task_names t SET options_id = copy.options_id \
    FROM copy WHERE t.name = 'plain_task'";

/// The first send of a client after a deploy gave the task other stored options, with the
/// same attempts, priority and class. The statement compares the id of the stored options
/// and writes nothing. The read shows another id, so the call builds its send again and
/// one statement writes it: the statements of [`SEND_AFTER_A_DEPLOY`], and no transaction.
/// The next send takes one statement.
#[tokio::test]
async fn the_first_send_after_a_deploy_of_other_stored_options_builds_again_with_no_transaction() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    for _warm in 0..2 {
        send_with_left_out_options(&client).await;
    }
    let deployed =
        perennial_core_store::test_support::sql::query(OTHER_STORED_OPTIONS_OF_THE_PLAIN_TASK)
            .execute(&fx.pool)
            .await
            .expect("the deploy of the stored options");
    assert_eq!(
        deployed.rows_affected(),
        1,
        "the deploy gave the task other stored options"
    );
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let send = || send_with_left_out_options(&client);

    let (after_the_deploy, ()) = statements_of_a_send(
        "first send after a deploy of other stored options",
        pools.main(),
        send(),
    )
    .await;
    let (next, ()) = statements_of_a_send("next send", pools.main(), send()).await;

    assert_eq!(after_the_deploy, BTreeMap::from(SEND_AFTER_A_DEPLOY));
    assert_eq!(next, BTreeMap::from(SEND_OF_A_WARM_CLIENT));
}

/// A send of a client whose key exists. The statement writes nothing. A read of the
/// registry shows that it still gives the remembered options, so the transaction of the
/// same send answers with the run of the key. The call builds no second send: the
/// statement of the send and the read of the defaults go once each, and every statement
/// of the send is in the pinned list.
#[tokio::test]
async fn a_send_of_a_client_whose_key_exists_takes_one_statement_before_its_transaction() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    for _warm in 0..2 {
        send_with_left_out_options(&client).await;
    }
    let keyed = || async {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": {
                "input": wire::whole(b"1"),
                "due": { "kind": "now" },
                "key": wire::key("order-1"),
            },
        });
        match wire::call(&client, "send_task", args, b"1").await {
            WireReply::Answered { meta, .. } => {
                let document: serde_json::Value =
                    serde_json::from_slice(&meta).expect("the answer is JSON");
                document["answer"]["item"]["kind"].clone()
            }
            WireReply::Refused { meta } => {
                panic!("the send answers: {}", String::from_utf8_lossy(&meta))
            }
        }
    };
    assert_eq!(keyed().await, json!("sent"));
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");

    let (sent, kind) = statements_of_a_send("send whose key exists", pools.main(), keyed()).await;

    assert_eq!(kind, json!("replayed"));
    assert_eq!(sent, BTreeMap::from(SEND_WHOSE_KEY_EXISTS));
}

/// A caller's transaction that keeps the names of the statements that ran on it.
struct Named {
    inner: TestCallerTransaction,
    names: Vec<&'static str>,
}

impl CallerTransaction for Named {
    type Error = TestDriverError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, TestDriverError> {
        self.names.push(statement.name());
        self.inner.run(statement).await
    }

    fn sql_state(error: &TestDriverError) -> SqlStateOf {
        TestCallerTransaction::sql_state(error)
    }
}

/// One send of `plain_task` by `client` in a transaction of its caller, which commits: the
/// statements on the connection of the caller, and those on the own pool with their counts.
async fn sent_in_a_caller_transaction(
    client: &crate::client::ClientCore,
    pool: &CorePool,
    url: &str,
) -> (Vec<&'static str>, BTreeMap<&'static str, RoundTrips>) {
    let mut caller = Named {
        inner: TestCallerTransaction::begin(url).await,
        names: Vec::new(),
    };
    let args = json!({
        "database": { "kind": "engine" },
        "call": {
            "task": wire::task("plain_task"),
            "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
        },
    });
    let sent = wire::call_in(client, "send_task_in_caller", args, b"1", &mut caller);
    let (own, reply) = statements_of_a_send("send in a caller transaction", pool, sent).await;
    assert!(
        matches!(reply, WireReply::Answered { .. }),
        "the send answers"
    );
    caller.inner.commit().await;
    (caller.names, own)
}

/// A send of a warm client in the transaction of its caller is one statement on the connection
/// of the caller, and none on the own pool. The commit of the caller owes a notice, so a task
/// beside the send watches it: its reads are no part of the send, and the first one can come
/// before or after the counts.
#[tokio::test]
async fn a_warm_client_sends_in_a_caller_transaction_with_one_statement() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    send_with_left_out_options(&client).await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");

    let (on_the_caller, mut on_the_pool) =
        sent_in_a_caller_transaction(&client, pools.main(), fx.pool.url()).await;

    let _reads_of_the_watch = on_the_pool.remove("caller_transaction_status");
    assert_eq!(on_the_caller, SEND_IN_A_CALLER_TRANSACTION);
    assert_eq!(on_the_pool, BTreeMap::new());
}

/// A send of a queued attempt is the read of the options and one call of the function. No
/// statement of a transaction goes, and no statement of its own holds the claim.
#[tokio::test]
async fn a_send_of_an_attempt_takes_two_statements() {
    let attempt = started_attempt("counted", plain_codec()).await;
    let client = wire::client_on(attempt.fixture.pool.url());
    let handle = attempt.handle().serving_app(client.attempt_app());
    let send = || async {
        let call = WireCall {
            meta: serde_json::to_vec(&json!({
                "op": "send_task",
                "args": {
                    "task": wire::task("plain_task"),
                    "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
                },
            }))
            .expect("the call writes"),
            values: b"1".to_vec(),
        };
        let reply = handle.run_wire(call, ClientFamily::Rust).await;
        assert!(matches!(reply, WireReply::Answered { .. }), "{reply:?}");
    };
    send().await;
    let pools = attempt.connected.open_pools().expect("the pools");

    let (sent, ()) = statements_of_a_send("send of an attempt", pools.main(), send()).await;

    assert_eq!(sent, BTreeMap::from(SEND_OF_AN_ATTEMPT));
}

/// The starts of a client that names no retention: each start is one round trip, and no
/// drain of owed notices follows it. A start that silently took the transaction would show
/// as 9 more round trips and one drain.
#[tokio::test]
async fn a_warm_client_starts_runs_with_one_round_trip_each_and_no_drain() {
    const STARTS: RoundTrips = 20;
    let h = graph_harness().await;
    let client = wire::client_on(h.db.url());
    let start = || start_with_retention(&client, serde_json::Value::Null);
    // The first start reads the retention class of the version.
    start().await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    perennial_core_store::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    // The first start by the statement prepares the statement of the doorbell on its
    // connection. The pool gives the connection that came back last, so each later start has
    // that connection.
    for _warm in 0..2 {
        start().await;
    }
    let pump_before = pools.pump().counts();
    let (count, ()) = counted(pools.main(), async {
        for _start in 0..STARTS {
            start().await;
        }
    })
    .await;
    let pump_after = pools.pump().counts();
    assert_eq!(count, STARTS, "one round trip for each start");
    assert_eq!(
        (pump_after.runs, pump_after.drains),
        (pump_before.runs, pump_before.drains),
        "no drain follows a start of one run"
    );
    h.teardown().await;
}

/// Through a transaction pooler a start of one run is its first statement alone, in one round
/// trip. Its commit owes the notice, and it pokes the pump of its process, which sends it. A
/// start on a pool that keeps its sessions pokes nothing.
#[tokio::test]
async fn a_start_of_one_run_starts_a_drain_only_when_its_commit_owes() {
    let h = graph_harness().await;
    let client = wire::client_on(h.db.url());
    for _warm in 0..2 {
        start_with_retention(&client, serde_json::Value::Null).await;
    }
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let pooled = transaction_mode_core_pool_for_test_url(h.db.url(), 2);
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("prepare");
    let drain = NoticeDrain::Pump(&pools);
    let _knows_the_class = start_workflow(&pooled, LOG, drain, &prepared, StartMode::Fresh)
        .await
        .expect("a start by the transaction");
    perennial_core_store::test_support::owed_notices::pump_until_idle(pools.pump()).await;

    let before = pools.pump().counts();
    let _rung = start_with_the_statement(&h, pools.main(), drain).await;
    let after_the_pair = pools.pump().counts();
    assert_eq!(
        (after_the_pair.pokes, after_the_pair.runs),
        (before.pokes, before.runs),
        "a start that rings its doorbell starts no drain"
    );

    let (round_trips, statements, _run) =
        counted_named(&pooled, start_with_the_statement(&h, &pooled, drain)).await;
    assert_eq!(statements, [START_OF_ONE_RUN_STATEMENTS[0]]);
    assert_eq!(round_trips, WORKFLOW_START_ONE_RUN);
    assert_eq!(pools.pump().counts().pokes, before.pokes + 1);
    perennial_core_store::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    let reader = perennial_core_store::test_support::connect(h.db.url()).await;
    assert_eq!(
        rows_and_entries(&reader, "perennial_notice_outbox").await.0,
        0
    );
    drop(reader);
    pooled.close();
    h.teardown().await;
}

/// One start of `wf.main` by `client` whose retention is `retention`; `Null` names none.
async fn start_with_retention(client: &crate::client::ClientCore, retention: serde_json::Value) {
    let mut item = wire::workflow_item(wire::whole(b"{\"n\":1}"));
    item["retention"] = retention;
    let args = json!({
        "workflow": { "name": "wf.main", "version": 1, "form": { "kind": "graph" } },
        "item": item,
    });
    match wire::call(client, "start_workflow", args, b"{\"n\":1}").await {
        WireReply::Answered { .. } => {}
        WireReply::Refused { meta } => {
            panic!("the start answers: {}", String::from_utf8_lossy(&meta))
        }
    }
}

/// The statements of the start `path`: as [`statements_of_a_send`], for a start that
/// gives no answer to the test. The drain of the notice of a start has the same statement
/// ([`NOTICE_DRAIN_STATEMENT`]).
async fn statements_of_a_start(
    path: &str,
    pool: &CorePool,
    work: impl Future<Output = ()>,
) -> BTreeMap<&'static str, RoundTrips> {
    let (sent, ()) = statements_of_a_send(path, pool, work).await;
    sent
}

/// A start that names no retention, by a client whose pool remembers the class of the
/// version: the one statement and its doorbell, with no read of the class and no
/// transaction.
#[tokio::test]
async fn a_warm_client_starts_a_run_that_names_no_retention_with_one_statement() {
    let h = graph_harness().await;
    let client = wire::client_on(h.db.url());
    let start = || start_with_retention(&client, serde_json::Value::Null);
    for _warm in 0..2 {
        start().await;
    }
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");

    let sent = statements_of_a_start("start of a warm client", pools.main(), start()).await;

    assert_eq!(sent, BTreeMap::from(START_OF_A_WARM_CLIENT));
    h.teardown().await;
}

/// The first start of a new client is the read of the retention class of the version, and then
/// the statements of each later start. No transaction goes.
#[tokio::test]
async fn the_first_start_of_a_new_client_reads_the_class_and_is_then_as_each_later_one() {
    let h = graph_harness().await;
    let client = connected_client(h.db.url()).await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let start = || start_with_retention(&client, serde_json::Value::Null);

    let first = statements_of_a_start("first start of a new client", pools.main(), start()).await;
    let next = statements_of_a_start("next start", pools.main(), start()).await;

    assert_eq!(first, BTreeMap::from(FIRST_START_OF_A_CLIENT));
    assert_eq!(next, BTreeMap::from(START_OF_A_WARM_CLIENT));
    h.teardown().await;
}

/// A deploy changes the retention class of the version that the pool of a client
/// remembers. The first start after it asks the statement, which writes nothing. A read
/// shows the other class, so the call builds the start again with a read of the registry,
/// and the statement writes that start. No statement of a transaction goes, although the pool
/// has never read the new class. The next start takes one statement.
#[tokio::test]
async fn the_first_start_of_a_client_after_a_deploy_builds_again_and_the_next_takes_one_statement()
{
    const DAYS_OF_THE_DEPLOY: i16 = 30;
    let config = HarnessConfig::default().with_workflow_class_below(RetentionKind::Period {
        days: DAYS_OF_THE_DEPLOY,
    });
    let h = GraphTestHarness::new(config).await;
    let client = wire::client_on(h.db.url());
    let start = || start_with_retention(&client, serde_json::Value::Null);
    for _warm in 0..2 {
        start().await;
    }
    let deployed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_versions \
                 SET retention_class_id = ( \
                     SELECT retention_class_id FROM perennial.perennial_retention_classes \
                     WHERE family = 2 AND retention_class_id <> $1)",
                &[&h.workflow_class_id],
            )
            .await
            .expect("the deploy of the class");
    assert!(deployed >= 1, "the deploy changed a version");
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");

    let after_the_deploy =
        statements_of_a_start("first start after a deploy", pools.main(), start()).await;
    let next = statements_of_a_start("next start", pools.main(), start()).await;

    assert_eq!(after_the_deploy, BTreeMap::from(START_AFTER_A_DEPLOY));
    assert_eq!(next, BTreeMap::from(START_OF_A_WARM_CLIENT));
    h.teardown().await;
}
