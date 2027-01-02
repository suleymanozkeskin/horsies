//! Tests of the task sends, the task reruns, the key reads and the call
//! answer on the wire: each through `run_wire`, from the request on the wire
//! to the answer JSON read back.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::FutureExt;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::operation_tests::wire_sends_test_support::{
    assert_batch_item_refused, call, class_code_field, client_on, client_on_the_database_clock,
    client_with, failed_task_run, key, refused_item_members, run_of, slot, task, task_item,
    task_runs_of, whole, with_members, DUE_MICROS,
};
use crate::client::operation_tests::wire_support::{answered, refused, slot_bytes};
use perennial_core_db::db::{CorePool, IsolationLevel};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseName, OutboxSchema, RelayWake, SeparateAppDatabase,
};
use perennial_core_model::core::defaults::{
    BATCH_ITEM_MAXIMUM, OPERATOR_REASON_MAXIMUM, TRACE_CARRIER_MAXIMUM,
};
use perennial_core_operations::operations::commands::test_kit::{
    defect_of, seam_of, LostReplyHooks,
};
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::{
    ensure_app_outbox_schema, outbox_send_in_tx, AppOutbox, FIXTURE_RETENTION,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::keys::task_key_digest;
use perennial_core_store::history::identity::placement_group::PlacementGroup;
use perennial_core_store::test_support::registry_reads::end_the_deploy;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::task_send_fixture::RETRYING_TASK;
use perennial_core_store::test_support::TestDatabase;

fn assert_refused(record: &Value, class: &str, code: &str, field: &str) {
    let (got_class, got_code, got_field) = class_code_field(record);
    assert_eq!(
        (got_class.as_str(), got_code.as_str(), got_field.as_str()),
        (class, code, field),
        "{record}"
    );
}

fn send_args(item: Value) -> Value {
    let mut args = json!({ "task": task("plain_task") });
    args["item"] = item;
    args
}

#[tokio::test]
async fn a_wire_send_answers_sent_and_its_input_slot_is_stored_as_written() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{\"n\":7}";
    let reply = call(
        &client,
        "send_task",
        send_args(task_item(whole(input))),
        input,
    )
    .await;
    let (answer, _) = answered(reply);
    assert_eq!(answer["item"]["kind"], "sent");
    assert_eq!(answer["item"]["limit"]["kind"], "unlimited");
    assert!(answer["item"]["deadline"].is_null());
    let run = run_of(&answer["item"]);
    let read = call(
        &client,
        "read_task_input",
        json!({ "run": run.to_string(), "expected": null }),
        &[],
    )
    .await;
    let (stored, values) = answered(read);
    assert_eq!(slot_bytes(&stored, &values), input);
}

#[tokio::test]
async fn a_wire_send_with_a_priority_above_its_bound_is_refused_on_the_priority() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item = task_item(whole(input));
    item["priority"] = json!(101);
    let record = refused(call(&client, "send_task", send_args(item), input).await);
    assert_refused(&record, "InvalidCall", "COUNT_OUT_OF_RANGE", "priority");
}

#[tokio::test]
async fn an_input_slot_that_is_not_json_is_refused_input_not_json_on_the_input() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{not json";
    let record = refused(
        call(
            &client,
            "send_task",
            send_args(task_item(whole(input))),
            input,
        )
        .await,
    );
    assert_refused(&record, "InvalidCall", "INPUT_NOT_JSON", "input");
}

#[tokio::test]
async fn an_engine_key_in_an_input_is_refused_input_refused_on_the_input() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{\"a\":{\"__perennial_kind\":1}}";
    let record = refused(
        call(
            &client,
            "send_task",
            send_args(task_item(whole(input))),
            input,
        )
        .await,
    );
    assert_refused(&record, "InvalidCall", "INPUT_REFUSED", "input");
}

#[tokio::test]
async fn a_wire_send_with_a_retention_that_no_worker_registered_is_refused_as_a_deploy_error() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item = task_item(whole(input));
    item["retention"] = json!({ "kind": "days", "days": 7 });
    let record = refused(call(&client, "send_task", send_args(item), input).await);
    assert_eq!(record["class"], "Deploy");
    assert_eq!(record["code"], "RETENTION_CLASS_NOT_REGISTERED");
}

#[tokio::test]
async fn a_wire_send_with_the_forever_retention_answers_sent_in_the_forever_class() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item = task_item(whole(input));
    item["retention"] = json!({ "kind": "forever" });
    let (answer, _) = answered(call(&client, "send_task", send_args(item), input).await);
    let run = run_of(&answer["item"]);
    let class: i16 = sql::query_scalar(
        "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(run)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the class of the run");
    assert_eq!(class, fixture.forever_class);
}

#[tokio::test]
async fn a_keyed_wire_send_made_twice_answers_replayed_with_the_first_run() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{\"k\":1}";
    let mut item = task_item(whole(input));
    item["key"] = key("order-1");
    let (first, _) = answered(call(&client, "send_task", send_args(item.clone()), input).await);
    let (second, _) = answered(call(&client, "send_task", send_args(item), input).await);
    assert_eq!(first["item"]["kind"], "sent");
    assert_eq!(second["item"]["kind"], "replayed");
    assert_eq!(run_of(&first["item"]), run_of(&second["item"]));
    assert!(second["item"]["end"].is_null());
}

/// The caller left the priority and the retention out, so they are no part of
/// its request: the same call after a deploy that changed both is the same
/// request. An option that the caller gives is a part of it.
#[tokio::test]
async fn a_keyed_wire_send_made_again_after_a_deploy_that_changed_its_defaults_is_the_same_request()
{
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{\"k\":1}";
    let mut item = task_item(whole(input));
    item["key"] = key("order-1");
    item["priority"] = Value::Null;
    item["retention"] = Value::Null;
    let (first, _) = answered(call(&client, "send_task", send_args(item.clone()), input).await);
    for deploy in [
        "UPDATE perennial.perennial_queues SET priority = priority + 1",
        "UPDATE perennial.perennial_task_names SET retention_class_id = $1 WHERE name = 'plain_task'",
    ] {
        let statement = sql::query(deploy);
        let statement = if deploy.contains("$1") {
            statement.bind(fixture.forever_class)
        } else {
            statement
        };
        let _changed = statement.execute(&fixture.pool).await.expect("deploy");
        end_the_deploy(&fixture.pool).await;
    }
    let (again, _) = answered(call(&client, "send_task", send_args(item.clone()), input).await);
    assert_eq!(again["item"]["kind"], "replayed", "{again}");
    assert_eq!(run_of(&first["item"]), run_of(&again["item"]));
    item["priority"] = json!(7);
    let other = refused(call(&client, "send_task", send_args(item), input).await);
    assert_eq!(other["class"], "KeyConflict", "{other}");
}

#[tokio::test]
async fn a_subsecond_key_window_in_microseconds_is_accepted_and_stored() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item = task_item(whole(input));
    item["key"] = json!({ "key": "k-subsec", "keep": { "kind": "window", "keep": 1_500_000 } });
    let (answer, _) = answered(call(&client, "send_task", send_args(item), input).await);
    let run_id = run_of(&answer["item"]);
    let stored_micros: i64 = sql::query_scalar(
        "SELECT (EXTRACT(EPOCH FROM keep) * 1000000)::bigint \
         FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
    )
    .bind(run_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the stored keep interval");
    assert_eq!(stored_micros, 1_500_000);
}

#[tokio::test]
async fn a_trace_carrier_is_read_from_its_raw_slot_and_stored_with_the_run() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let carrier = b"{\"traceparent\":\"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01\"}";
    let mut values = input.to_vec();
    values.extend_from_slice(carrier);
    let mut args = send_args(task_item(whole(input)));
    args["trace"] = json!({
        "trace_id": Uuid::from_u128(7).to_string(),
        "carrier": slot(input.len(), carrier.len()),
    });
    let (answer, _) = answered(call(&client, "send_task", args, &values).await);
    let stored: String =
        sql::query_scalar("SELECT trace_carrier FROM perennial.perennial_task_runs WHERE id = $1")
            .bind(run_of(&answer["item"]))
            .fetch_one(&fixture.pool)
            .await
            .expect("read the carrier");
    assert_eq!(stored.as_bytes(), carrier);
}

/// A trace never refuses a send: the caller sees the same answer as with no
/// span, and the row has neither the carrier nor the trace id.
#[tokio::test]
async fn a_send_with_a_trace_carrier_above_its_bound_is_stored_with_no_trace() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut values = input.to_vec();
    values.extend(std::iter::repeat_n(b'x', TRACE_CARRIER_MAXIMUM + 1));
    let mut args = send_args(task_item(whole(input)));
    args["trace"] = json!({
        "trace_id": Uuid::from_u128(7).to_string(),
        "carrier": slot(input.len(), TRACE_CARRIER_MAXIMUM + 1),
    });
    let (answer, _) = answered(call(&client, "send_task", args, &values).await);
    assert_eq!(answer["item"]["kind"], "sent");
    let stored: (Option<String>, Option<Uuid>) = sql::query_as(
        "SELECT trace_carrier, trace_id FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(run_of(&answer["item"]))
    .fetch_one(&fixture.pool)
    .await
    .expect("read the trace of the row");
    assert_eq!(stored, (None, None));
}

#[tokio::test]
async fn a_wire_send_batch_answers_one_sent_item_for_each_item_in_order() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let values = b"{\"i\":0}{\"i\":1}{\"i\":2}";
    let items: Vec<Value> = (0..3).map(|index| task_item(slot(index * 7, 7))).collect();
    let args = json!({ "task": task("plain_task"), "items": items });
    let (answer, _) = answered(call(&client, "send_task_batch", args, values).await);
    let answers = answer["items"].as_array().expect("the items");
    assert_eq!(answers.len(), 3);
    for (index, item) in answers.iter().enumerate() {
        assert_eq!(item["kind"], "sent");
        let input: Vec<u8> =
            sql::query_scalar("SELECT input FROM perennial.perennial_task_runs WHERE id = $1")
                .bind(run_of(item))
                .fetch_one(&fixture.pool)
                .await
                .expect("read the input");
        assert!(input.ends_with(format!("{{\"i\":{index}}}").as_bytes()));
    }
}

#[tokio::test]
async fn a_wire_send_batch_above_the_batch_maximum_is_refused_on_the_items() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let items: Vec<Value> = (0..=BATCH_ITEM_MAXIMUM)
        .map(|_| task_item(whole(input)))
        .collect();
    let args = json!({ "task": task("plain_task"), "items": items });
    let record = refused(call(&client, "send_task_batch", args, input).await);
    assert_refused(&record, "InvalidCall", "COUNT_OUT_OF_RANGE", "items");
}

#[tokio::test]
async fn a_wire_send_batch_with_a_refused_item_names_the_item_and_its_check_and_writes_nothing() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let deadline = json!({ "kind": "at", "at": DUE_MICROS, "scope": "first_attempt" });
    for (members, code, field) in refused_item_members(&deadline, "start_by") {
        let good = task_item(whole(input));
        let bad = with_members(good.clone(), &members);
        let args = json!({ "task": task("plain_task"), "items": [good, bad] });
        let record = refused(call(&client, "send_task_batch", args, input).await);
        assert_batch_item_refused(&record, 1, code, field);
    }
    let runs: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fixture.pool)
        .await
        .expect("count the runs");
    assert_eq!(runs, 0);
}

fn rerun_args(source: Uuid) -> Value {
    json!({
        "source": source.to_string(),
        "reason": "the fix is deployed",
    })
}

/// Enters at the wire call, above the id source: a keyed send takes the group
/// of its key and a rerun the group of its source, on the wall clock (the
/// prepare step mints the id) and on the database clock (the build step mints
/// it).
#[tokio::test]
async fn a_keyed_wire_send_and_a_wire_rerun_take_their_groups_on_both_clocks() {
    let fixture = TaskSendFixture::new().await;
    let input = b"{\"k\":1}";
    let clients = [
        ("inv-42", client_on(fixture.pool.url())),
        ("inv-43", client_on_the_database_clock(fixture.pool.url())),
    ];
    for (text, client) in clients {
        let mut item = task_item(whole(input));
        item["key"] = key(text);
        let (sent, _) = answered(call(&client, "send_task", send_args(item), input).await);
        assert_eq!(
            PlacementGroup::of_id(run_of(&sent["item"])),
            PlacementGroup::of_key_digest(task_key_digest("plain_task", text)),
            "the run of key {text}"
        );
        let source = failed_task_run(&fixture).await;
        let (rerun, _) = answered(call(&client, "rerun_task_run", rerun_args(source), &[]).await);
        assert_eq!(
            PlacementGroup::of_id(run_of(&rerun)),
            PlacementGroup::of_id(source),
            "the rerun of {source}"
        );
    }
}

#[tokio::test]
async fn a_wire_rerun_of_a_failed_task_run_answers_enqueued_from_its_source() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    let (answer, _) = answered(call(&client, "rerun_task_run", rerun_args(source), &[]).await);
    assert_eq!(answer["kind"], "enqueued");
    assert_eq!(answer["source"], source.to_string());
    assert_eq!(task_runs_of(&fixture, run_of(&answer)).await, 1);
}

#[tokio::test]
async fn a_wire_rerun_that_names_another_task_is_refused_and_names_the_task_of_its_source() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    let mut args = rerun_args(source);
    args["task"] = json!("another_task");
    let record = refused(call(&client, "rerun_task_run", args, &[]).await);
    assert_eq!(record["class"], "RunOfAnotherDefinition", "{record}");
    assert_eq!(record["found"]["name"], "plain_task", "{record}");
    let mut args = rerun_args(source);
    args["task"] = json!("plain_task");
    let (answer, _) = answered(call(&client, "rerun_task_run", args, &[]).await);
    assert_eq!(answer["kind"], "enqueued", "{answer}");
}

#[tokio::test]
async fn a_wire_rerun_with_a_reason_above_its_bound_is_refused_on_the_reason() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let mut args = rerun_args(Uuid::from_u128(1));
    args["reason"] = json!("r".repeat(OPERATOR_REASON_MAXIMUM + 1));
    let record = refused(call(&client, "rerun_task_run", args, &[]).await);
    assert_refused(&record, "InvalidCall", "TEXT_SIZE_OUT_OF_RANGE", "reason");
}

/// PostgreSQL stores no U+0000 in a text, so the call is refused before a
/// statement meets it.
#[tokio::test]
async fn a_wire_rerun_with_a_nul_in_its_reason_is_refused_on_the_reason() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let mut args = rerun_args(failed_task_run(&fixture).await);
    args["reason"] = json!("import failed: \u{0}");
    let record = refused(call(&client, "rerun_task_run", args, &[]).await);
    assert_refused(&record, "InvalidCall", "TEXT_HAS_NUL", "reason");
}

#[tokio::test]
async fn a_wire_key_read_answers_the_run_of_the_key_and_no_key_row_for_another_key() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item = task_item(whole(input));
    item["key"] = key("invoice-9");
    let (sent, _) = answered(call(&client, "send_task", send_args(item), input).await);
    let lookup = |text: &str| json!({ "task": "plain_task", "key": text });
    let (found, _) = answered(call(&client, "task_run_for_key", lookup("invoice-9"), &[]).await);
    assert_eq!(found["kind"], "found");
    assert_eq!(run_of(&found), run_of(&sent["item"]));
    let (absent, _) = answered(call(&client, "task_run_for_key", lookup("invoice-8"), &[]).await);
    assert_eq!(absent["kind"], "no_key_row");
}

#[tokio::test]
async fn a_wire_key_read_with_a_key_above_its_bound_is_refused_on_the_key() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let args = json!({ "task": "plain_task", "key": "k".repeat(256) });
    let record = refused(call(&client, "task_run_for_key", args, &[]).await);
    assert_refused(&record, "InvalidCall", "TEXT_SIZE_OUT_OF_RANGE", "key");
}

#[tokio::test]
async fn a_wire_call_answer_of_a_text_that_is_not_a_deferred_call_is_refused_on_the_call() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let args = json!({ "call": "dc_not-a-call" });
    let record = refused(call(&client, "call_answer", args, &[]).await);
    assert_eq!(record["class"], "InvalidCall");
    assert_eq!(record["field"], "call");
}

static TEST_CHECKOUT: perennial_core_db::db::TypedStatement =
    perennial_core_db::db::TypedStatement::new("sends_wire_tests_checkout", "SELECT 1", &[]);

/// The app databases of a client that declares `orders` as a separate
/// database at `url`.
fn orders_declared_at(
    url: &str,
) -> perennial_core_model::core::config::app_databases::AppDatabasesManifest {
    use perennial_core_model::core::config::app_databases::{
        AppDatabaseManifest, AppDatabasesManifest,
    };
    let entry: AppDatabaseManifest = serde_json::from_value(json!({
        "kind": "SEPARATE",
        "database_url": url,
        "schema": "public",
        "relay_wake": { "kind": "LISTEN_ON_DATABASE_URL" },
    }))
    .expect("an entry of a separate database");
    AppDatabasesManifest::try_from(std::collections::BTreeMap::from([(
        "orders".to_owned(),
        entry,
    )]))
    .expect("one separate database is a valid set")
}

/// A committed send that the outbox of the separate app database `orders`
/// holds, and that no relay applied.
struct SendHeldInOrders {
    fixture: TaskSendFixture,
    app: TestDatabase,
    app_pool: CorePool,
    /// The text of the call, as `call_answer` takes it.
    call_text: String,
}

impl SendHeldInOrders {
    /// Installs the outbox in a new app database and holds one send there.
    async fn new() -> Self {
        let fixture = TaskSendFixture::new().await;
        let app = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app.url(), 2);
        let declared = SeparateAppDatabase::new(
            app.url(),
            OutboxSchema::public(),
            RelayWake::ListenOnDatabaseUrl,
        );
        let outbox =
            AppOutbox::of_declaration(AppDatabaseName::parse("orders").expect("a name"), &declared);
        ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
            .await
            .expect("install the outbox");
        let item = TaskSendItem::new("plain_task", fixture.period_14d_class, b"{}".to_vec());
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let deadline = app_pool.caller_work_deadline();
        let mut connection = checkout_batch(&app_pool, &TEST_CHECKOUT, deadline)
            .await
            .expect("checkout");
        let mut transaction = connection
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let record = outbox_send_in_tx(
            &mut transaction,
            StatementLog::Off,
            &outbox,
            &prepared,
            FIXTURE_RETENTION,
            deadline,
        )
        .await
        .expect("the held send");
        transaction.commit(deadline).await.expect("commit");
        drop(connection);
        Self {
            call_text: record.to_text().expect("the record writes"),
            fixture,
            app,
            app_pool,
        }
    }

    /// The `args` of `call_answer` for the held send.
    fn answer_args(&self) -> Value {
        json!({ "call": self.call_text })
    }

    async fn drop(self) {
        self.app_pool.close();
        self.app.drop().await;
    }
}

#[tokio::test]
async fn a_wire_call_answer_of_a_call_held_in_a_separate_app_database_reads_that_database() {
    let held = SendHeldInOrders::new().await;
    let client = client_with(held.fixture.pool.url(), orders_declared_at(held.app.url()));
    let (state, _values) = answered(call(&client, "call_answer", held.answer_args(), &[]).await);
    assert_eq!(state["kind"], "not_yet_applied", "{state}");

    let undeclared = client_on(held.fixture.pool.url());
    let refusal = refused(call(&undeclared, "call_answer", held.answer_args(), &[]).await);
    assert_refused(
        &refusal,
        "InvalidCall",
        "APP_DATABASE_NOT_IN_CONFIG",
        "database",
    );
    held.drop().await;
}

/// The first read of the answer loses its reply, so the call reads again: the
/// first read leaves nothing closed for the second one.
#[tokio::test]
async fn a_wire_call_answer_of_a_separate_app_database_reads_again_after_a_lost_reply() {
    use crate::client::operation_tests::wire_sends_test_support::client_with_faults;
    let held = SendHeldInOrders::new().await;
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::HeldAnswer);
    let client = client_with_faults(
        held.fixture.pool.url(),
        orders_declared_at(held.app.url()),
        seam_of(&hooks),
    );

    let reply = AssertUnwindSafe(call(&client, "call_answer", held.answer_args(), &[]))
        .catch_unwind()
        .await;

    let state = reply
        .map(|reply| answered(reply).0["kind"].clone())
        .map_err(|payload| defect_of(payload).cause);
    assert_eq!(state, Ok(json!("not_yet_applied")));
    assert_eq!(client.repair_counts().transient_retried, 1);
    held.drop().await;
}

#[test]
fn the_widest_legal_call_of_each_operation_fits_the_metadata_bound_of_the_wire() {
    let schemas = perennial_core_operations::operations::wire::families::sends::SCHEMAS
        .iter()
        .chain(perennial_core_operations::operations::wire::families::caller::SCHEMAS);
    for schema in schemas {
        let widest = schema.max_meta_bytes();
        eprintln!("{}: {widest} bytes", schema.name);
        assert!(
            widest <= perennial_core_operations::operations::wire::WIRE_META_MAXIMUM,
            "{} takes up to {widest} bytes",
            schema.name
        );
    }
}

/// The priority and the attempts that a stored task run holds.
async fn priority_and_attempts_of(fixture: &TaskSendFixture, run: Uuid) -> (i16, i16) {
    sql::query_as::<(i16, i16)>(
        "SELECT priority, max_attempts FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(run)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the priority and the attempts of a run")
}

#[tokio::test]
async fn a_send_that_names_no_priority_runs_at_the_priority_of_its_queue_with_the_attempts_of_its_task(
) {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item = task_item(whole(input));
    item.as_object_mut().expect("an object").remove("priority");
    let args = json!({ "task": task(RETRYING_TASK), "item": item });
    let (answer, _) = answered(call(&client, "send_task", args, input).await);
    let run = run_of(&answer["item"]);
    assert_eq!(priority_and_attempts_of(&fixture, run).await, (20, 3));
}

#[tokio::test]
async fn a_send_that_names_a_priority_keeps_it_and_one_that_names_a_queue_takes_its_priority() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut named = task_item(whole(input));
    named["priority"] = json!(7);
    let (answer, _) = answered(call(&client, "send_task", send_args(named), input).await);
    assert_eq!(
        priority_and_attempts_of(&fixture, run_of(&answer["item"])).await,
        (7, 1)
    );
    let mut on_queue = task_item(whole(input));
    on_queue
        .as_object_mut()
        .expect("an object")
        .remove("priority");
    on_queue["queue"] = json!("capped");
    let (answer, _) = answered(call(&client, "send_task", send_args(on_queue), input).await);
    assert_eq!(
        priority_and_attempts_of(&fixture, run_of(&answer["item"])).await,
        (30, 1)
    );
}

#[tokio::test]
async fn a_batch_sends_each_item_to_its_own_queue_at_the_priority_of_that_queue() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let values = b"{}{}{}";
    let mut items: Vec<Value> = (0..3).map(|index| task_item(slot(index * 2, 2))).collect();
    for item in &mut items {
        item.as_object_mut().expect("an object").remove("priority");
    }
    items[1]["queue"] = json!("secondary");
    items[2]["queue"] = json!("capped");
    let args = json!({ "task": task("plain_task"), "items": items });
    let (answer, _) = answered(call(&client, "send_task_batch", args, values).await);
    let answers = answer["items"].as_array().expect("the items");
    let priorities: Vec<i16> = {
        let mut found = Vec::new();
        for item in answers {
            found.push(priority_and_attempts_of(&fixture, run_of(item)).await.0);
        }
        found
    };
    assert_eq!(priorities, vec![50, 20, 30]);
}

#[tokio::test]
async fn a_send_of_a_task_or_a_queue_that_is_not_registered_is_a_deploy_error() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let unknown_task = json!({ "task": task("no_such_task"), "item": task_item(whole(input)) });
    let record = refused(call(&client, "send_task", unknown_task, input).await);
    assert_eq!(record["code"], "TASK_NOT_REGISTERED", "{record}");
    // No deployment registers a queue name above 255 bytes.
    for queue in ["no_such_queue".to_owned(), "q".repeat(256)] {
        let mut item = task_item(whole(input));
        item["queue"] = json!(queue);
        let record = refused(call(&client, "send_task", send_args(item), input).await);
        assert_eq!(record["code"], "QUEUE_NOT_REGISTERED", "{record}");
    }
}

/// A typed build that fails on a missing task names the task as its target,
/// on the app path and in the caller's transaction.
#[tokio::test]
async fn a_typed_build_failure_of_a_missing_task_names_its_subject_target() {
    use perennial_core_model::catalog::DeployCode;
    use perennial_core_model::refusal::{NameKind, RefusalKind, RegisteredName, SubjectTarget};
    use perennial_core_model::wire::scalars::{Int, SmallInt, UserJson};
    use perennial_core_operations::client_calls::call_form::CallForm;
    use perennial_core_operations::client_calls::give_up::CallGiveUp;
    use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
    use perennial_core_operations::operations::sends::task_send::SendTask;
    use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
    use perennial_core_operations::operations::wire::families::caller::InCaller;
    use perennial_core_operations::operations::wire::families::sends::requests::{
        SendTaskRequest, TaskItem, TaskTarget,
    };
    use perennial_core_operations::operations::wire::families::sends::values::{
        DueWire, RetentionWire, TaskSendDue,
    };
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let missing_task = SendTaskRequest {
        task: TaskTarget {
            name: RegisteredName::new("no_such_task".to_owned()).expect("a short name"),
        },
        trace: None,
        item: TaskItem {
            input: UserJson(b"{}".to_vec().into()),
            priority: Some(Int(50)),
            queue: None,
            retention: Some(RetentionWire::Days(SmallInt(14))),
            due: DueWire(TaskSendDue::Immediate),
            deadline: None,
            key: None,
            run_limit: None,
            sent_at: None,
            run: None,
        },
    };
    let expected = SubjectTarget::named(
        NameKind::Task,
        &RegisteredName::new("no_such_task".to_owned()).expect("a short name"),
    );
    let app_refused = client
        .run_request::<SendTask>(
            missing_task.clone(),
            CallForm::Async,
            CallGiveUp::AppDefault,
        )
        .await
        .expect_err("the task is not registered");
    assert_eq!(
        app_refused.kind,
        RefusalKind::Deploy(DeployCode::TaskNotRegistered)
    );
    assert_eq!(app_refused.subject.target, expected);
    let caller_refused = client
        .build_caller::<SendTaskInCaller>(
            InCaller {
                database: CallerDatabaseWire::Engine,
                call: missing_task,
            },
            CallForm::Async,
        )
        .await
        .expect_err("the task is not registered");
    assert_eq!(
        caller_refused.kind,
        RefusalKind::Deploy(DeployCode::TaskNotRegistered)
    );
    assert_eq!(caller_refused.subject.target, expected);
}

/// The first call of a program that starts its worker and sends at once can
/// come before the registration. The text names the cause and who clears it.
#[test]
fn a_name_that_no_worker_registered_says_who_registers_it() {
    use perennial_core_model::refusal::Failure;
    use perennial_core_operations::operations::wire::families::sends::resolve::{
        task_not_registered, workflow_version_not_registered,
    };
    let detail_of = |failure: Failure| match failure {
        Failure::Refused { detail, .. } => detail.as_str().to_owned(),
        Failure::Defect(defect) => panic!("a defect, not a refusal: {defect:?}"),
    };

    assert_eq!(
        detail_of(task_not_registered("greet")),
        "no worker registered the task greet; a worker registers its definitions when it starts"
    );
    assert_eq!(
        detail_of(workflow_version_not_registered("orders", 2)),
        "no worker registered version 2 of the workflow orders; a worker registers its \
         definitions when it starts"
    );
}

#[tokio::test]
async fn a_rerun_keeps_the_retention_class_of_its_source() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    let (answer, _) = answered(call(&client, "rerun_task_run", rerun_args(source), &[]).await);
    let class_of = |run: Uuid| {
        let pool = &fixture.pool;
        async move {
            sql::query_scalar::<i16>(
                "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
            )
            .bind(run)
            .fetch_one(pool)
            .await
            .expect("read the retention class of a run")
        }
    };
    assert_eq!(class_of(run_of(&answer)).await, class_of(source).await);
    assert_eq!(class_of(source).await, fixture.period_14d_class);
}

/// A deploy moved the task to another queue and gave it a retry policy and a
/// run limit. The rerun of a run from before the deploy is a run of the task as
/// it is now: a worker serves its queue, and its run limit is no refusal.
#[tokio::test]
async fn a_rerun_after_a_deploy_has_the_queue_the_attempts_and_the_run_limit_that_the_task_has_now()
{
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    let _deployed = sql::query(
        "UPDATE perennial.perennial_task_names t \
         SET queue_id = q.queue_id, options_id = o.options_id, \
             run_limit_id = l.run_limit_id, run_limit_scope = l.scope \
         FROM perennial.perennial_queues q, perennial.perennial_task_names o, \
              perennial.perennial_run_limits l \
         WHERE t.name = 'plain_task' AND q.name = 'capped' AND o.name = $1 \
           AND l.name = 'wait_whole'",
    )
    .bind(RETRYING_TASK)
    .execute(&fixture.pool)
    .await
    .expect("deploy");
    let (answer, _) = answered(call(&client, "rerun_task_run", rerun_args(source), &[]).await);
    assert_eq!(answer["kind"], "enqueued", "{answer}");
    let run = run_of(&answer);
    assert_eq!(priority_and_attempts_of(&fixture, run).await, (30, 3));
    let (queue, limit): (String, String) = sql::query_as(
        "SELECT q.name, l.name FROM perennial.perennial_task_runs r \
         JOIN perennial.perennial_claim_routes c ON c.route_id = r.route_id \
         JOIN perennial.perennial_queues q ON q.queue_id = c.queue_id \
         JOIN perennial.perennial_run_limits l ON l.run_limit_id = r.run_limit_id \
         WHERE r.id = $1",
    )
    .bind(run)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the queue and the run limit of the rerun");
    assert_eq!((queue.as_str(), limit.as_str()), ("capped", "wait_whole"));
}

#[tokio::test]
async fn a_rerun_of_a_source_that_is_not_there_is_refused_as_a_run_that_may_still_commit() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let absent = perennial_core_store::history::identity::uuid7::mint_task_id().expect("an id");
    let record = refused(call(&client, "rerun_task_run", rerun_args(absent), &[]).await);
    // The id is new, so its id window is still open.
    assert_eq!(record["class"], "RunNotFoundMayStillCommit", "{record}");
}

async fn rerun_epoch_of(fixture: &TaskSendFixture, run: Uuid) -> Option<i32> {
    sql::query_scalar::<Option<i32>>(
        "SELECT rerun_epoch FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(run)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the rerun epoch of a run")
}

#[tokio::test]
async fn a_rerun_takes_its_epoch_from_the_sequence_in_its_own_insert_and_a_send_takes_none() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    assert_eq!(rerun_epoch_of(&fixture, source).await, None);

    let (first, _) = answered(call(&client, "rerun_task_run", rerun_args(source), &[]).await);
    let (second, _) = answered(call(&client, "rerun_task_run", rerun_args(source), &[]).await);

    let first = rerun_epoch_of(&fixture, run_of(&first)).await;
    let second = rerun_epoch_of(&fixture, run_of(&second)).await;
    match (first, second) {
        (Some(first), Some(second)) => {
            assert!(first >= 1, "the first epoch of the sequence is 1 or more");
            assert!(second > first, "a later rerun has a greater epoch");
        }
        other => panic!("each rerun holds an epoch: {other:?}"),
    }
    assert_eq!(rerun_epoch_of(&fixture, source).await, None);
}

#[tokio::test]
async fn the_claim_read_gives_a_rerun_its_epoch_its_origin_and_the_origin_of_its_chain_root() {
    use perennial_core_model::core::task::{AttemptOrigin, RerunEpoch};
    use perennial_core_model::refusal::{RunId, TaskRunId};
    use perennial_core_store::broker::claims::{read_task_run_inputs, TaskRunInputKey};
    use perennial_core_store::broker::core_rows::StatementLog;

    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    let (rerun, _) = answered(call(&client, "rerun_task_run", rerun_args(source), &[]).await);
    let rerun = run_of(&rerun);
    let key = |task_run_id| TaskRunInputKey {
        task_run_id,
        retention_class_id: fixture.period_14d_class,
        attempt: 1,
        workflow_run_id: None,
    };

    let read = read_task_run_inputs(&fixture.core, StatementLog::Off, &[key(source), key(rerun)])
        .await
        .expect("the inputs read");

    let of_source = &read.found[&source].lineage;
    assert_eq!(of_source.rerun_epoch(), RerunEpoch::NotARerun);
    assert_eq!(of_source.origin(), &AttemptOrigin::SentByCaller);
    assert_eq!(of_source.root_origin(), &AttemptOrigin::SentByCaller);
    let of_rerun = &read.found[&rerun].lineage;
    let stored = rerun_epoch_of(&fixture, rerun).await;
    assert_eq!(
        of_rerun.rerun_epoch(),
        RerunEpoch::of_stored(stored).expect("an epoch")
    );
    assert_ne!(of_rerun.rerun_epoch(), RerunEpoch::NotARerun);
    assert_eq!(
        of_rerun.origin(),
        &AttemptOrigin::RerunOf {
            source: RunId::Task(TaskRunId::new(source))
        }
    );
    assert_eq!(
        of_rerun.root_origin(),
        &AttemptOrigin::RerunOf {
            source: RunId::Task(TaskRunId::new(source))
        },
        "a rerun starts a new tree: its root origin is RerunOf its direct source"
    );
}

#[tokio::test]
async fn a_send_and_a_rerun_name_their_task_and_their_run_when_the_database_does_not_answer() {
    let client = crate::client::operation_tests::wire_support::unreachable_client();
    let input = b"{\"n\":7}";
    let sent = crate::client::operation_tests::wire_support::refusal_target_of(
        &client,
        "send_task",
        send_args(task_item(whole(input))),
        input,
    )
    .await;
    assert_eq!(
        sent,
        json!({"kind": "named", "named": {"name_kind": "TASK", "name": "plain_task"}})
    );
    let source = "0192f6b0-0000-7000-8000-000000000000";
    let rerun = crate::client::operation_tests::wire_support::refusal_target_of(
        &client,
        "rerun_task_run",
        json!({"source": source, "reason": "again", "key": null, "trace": null, "run": null}),
        &[],
    )
    .await;
    assert_eq!(
        rerun,
        json!({"kind": "run", "run": {"kind": "task", "id": source}})
    );
}

/// The cluster settings are not registered. A send is refused with that cause, and nothing is
/// written: by a client that reads the registry for the send, and by one that remembers the
/// task. The row of the settings holds the digest that the statement of a send compares.
#[tokio::test]
async fn a_send_with_no_cluster_settings_is_refused_with_that_cause() {
    let fixture = TaskSendFixture::new().await;
    let (remembers, new_client) = (client_on(fixture.pool.url()), client_on(fixture.pool.url()));
    let input = b"{}";
    let send = |client| {
        call(
            client,
            "send_task",
            send_args(task_item(whole(input))),
            input,
        )
    };
    let (_sent, _) = answered(send(&remembers).await);
    sql::query("DELETE FROM perennial.perennial_cluster_settings")
        .execute(&fixture.pool)
        .await
        .expect("no cluster settings");

    for (name, client) in [("remembers", &remembers), ("new", &new_client)] {
        let refusal = refused(send(client).await);
        assert_eq!(refusal["class"], "Deploy", "{name}: {refusal}");
        assert_eq!(
            refusal["code"], "CLUSTER_SETTINGS_NOT_REGISTERED",
            "{name}: {refusal}"
        );
    }

    let runs: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fixture.pool)
        .await
        .expect("count the runs");
    assert_eq!(runs, 1, "only the send before");
}

#[tokio::test]
async fn a_send_of_a_database_step_task_is_refused_task_not_queued_before_retention_lookup() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item_unreg = task_item(whole(input));
    // TaskSendFixture registers 14d, 30d and forever — not 7d.
    item_unreg["retention"] = json!({ "kind": "days", "days": 7 });
    let single = json!({ "task": task("db_step_task"), "item": item_unreg });
    assert_eq!(
        refused(call(&client, "send_task", single, input).await)["code"],
        "TASK_NOT_QUEUED"
    );
    let batch = json!({ "task": task("db_step_task"), "items": [item_unreg] });
    assert_eq!(
        refused(call(&client, "send_task_batch", batch, input).await)["code"],
        "TASK_NOT_QUEUED"
    );
    let mut item_unset = task_item(whole(input));
    item_unset["retention"] = Value::Null;
    let single_unset = json!({ "task": task("db_step_task"), "item": item_unset });
    assert_eq!(
        refused(call(&client, "send_task", single_unset, input).await)["code"],
        "TASK_NOT_QUEUED"
    );
    let batch_unset = json!({ "task": task("db_step_task"), "items": [item_unset] });
    assert_eq!(
        refused(call(&client, "send_task_batch", batch_unset, input).await)["code"],
        "TASK_NOT_QUEUED"
    );
}

#[tokio::test]
async fn a_send_with_no_retention_uses_the_registered_task_class_and_explicit_overrides_it() {
    let fixture = TaskSendFixture::new().await;
    sql::query(
        "UPDATE perennial.perennial_task_names SET retention_class_id = $1 WHERE name = 'plain_task'",
    )
    .bind(fixture.period_30d_class)
    .execute(&fixture.pool)
    .await
    .expect("set registered default class");
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut item_default = task_item(whole(input));
    item_default["retention"] = Value::Null;
    let (answer, _) = answered(call(&client, "send_task", send_args(item_default), input).await);
    let stored_default: i16 = sql::query_scalar(
        "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(run_of(&answer["item"]))
    .fetch_one(&fixture.pool)
    .await
    .expect("read retention class");
    assert_eq!(stored_default, fixture.period_30d_class);
    let mut item_explicit = task_item(whole(input));
    item_explicit["retention"] = json!({ "kind": "forever" });
    let (answer, _) = answered(call(&client, "send_task", send_args(item_explicit), input).await);
    let stored_explicit: i16 = sql::query_scalar(
        "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(run_of(&answer["item"]))
    .fetch_one(&fixture.pool)
    .await
    .expect("read retention class");
    assert_eq!(stored_explicit, fixture.forever_class);
}
