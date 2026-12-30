//! One test for each outbox call of a caller transaction with the Perennial pool
//! unreachable: the call checks only the app's definitions and writes one
//! version 4 row (the names form) to the app database outbox.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::{json, Value};

use crate::client::operation_tests::wire_sends_test_support::{
    call_in, key, outbox_definitions, slot, task, task_item, whole, workflow_item,
};
use crate::client::operation_tests::wire_support::{answered, refused};
use crate::client::ClientCore;
use perennial_core_model::core::config::app_databases::{AppDatabaseName, AppDatabasesManifest};
use perennial_core_operations::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::call_names::{
    decode_outbox_signal_or_start, decode_outbox_start, decode_outbox_task_send, OutboxRetention,
};
use perennial_core_store::broker::outbox::{ensure_app_outbox_schema, AppOutbox};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;
use uuid::Uuid;

const APP_DATABASE: &str = "billing_app";
const WORKFLOW: &str = "wf.app";

struct OutboxFixture {
    app_db: TestDatabase,
    client: ClientCore,
}

impl OutboxFixture {
    async fn new() -> Self {
        Self::with_definitions(outbox_definitions()).await
    }

    async fn with_limit(stored_value_limit: i64) -> Self {
        let mut definitions = outbox_definitions();
        definitions.cluster_settings.stored_value_limit =
            perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                stored_value_limit,
            );
        Self::with_definitions(definitions).await
    }

    async fn with_definitions(
        definitions: perennial_core_model::core::declarations::AppDefinitions,
    ) -> Self {
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
        let name = AppDatabaseName::parse(APP_DATABASE).expect("a name");
        let outbox = AppOutbox::in_public_schema_without_notice(name);
        ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
            .await
            .expect("install the outbox");
        let manifest: AppDatabasesManifest = serde_json::from_value(json!({
            APP_DATABASE: {
                "kind": "SEPARATE",
                "database_url": app_db.url(),
                "schema": "public",
                "relay_wake": { "kind": "POLL", "every_micros": 100_000 },
            },
        }))
        .expect("the manifest reads");
        let client =
            crate::client::operation_tests::wire_sends_test_support::client_with_definitions(
                "postgresql://postgres@127.0.0.1:1/perennial_unreachable_for_tests",
                manifest,
                definitions,
            );
        Self { app_db, client }
    }

    fn on_app(&self, call: &Value) -> Value {
        json!({ "database": { "kind": "app", "name": APP_DATABASE }, "call": call })
    }

    async fn call_and_check(
        &self,
        op: &str,
        call: Value,
        values: &[u8],
        kind: i16,
        answer_kind: &str,
    ) -> Value {
        let args = self.on_app(&call);
        let mut caller = TestCallerTransaction::begin(self.app_db.url()).await;
        let (answer, _) = answered(call_in(&self.client, op, args, values, &mut caller).await);
        assert_eq!(answer["kind"], answer_kind, "{answer}");
        let command_id =
            Uuid::parse_str(answer["call"]["command_id"].as_str().expect("a command id"))
                .expect("a uuid");
        caller.commit().await;
        let row = caller
            .client()
            .query_one(
                "SELECT kind, payload FROM perennial_app_outbox WHERE command_id = $1",
                &[&command_id],
            )
            .await
            .expect("the outbox row");
        assert_eq!(row.get::<_, i16>(0), kind);
        let payload: Vec<u8> = row.get(1);
        assert_eq!(
            payload.first().copied(),
            Some(perennial_core_store::broker::outbox::call_names::OUTBOX_PAYLOAD_VERSION),
            "the first byte of the payload is the version of the names form"
        );
        answer
    }

    async fn payload_of(&self, op: &str, call: Value, values: &[u8]) -> Vec<u8> {
        let args = self.on_app(&call);
        let mut caller = TestCallerTransaction::begin(self.app_db.url()).await;
        let (answer, _) = answered(call_in(&self.client, op, args, values, &mut caller).await);
        let command_id =
            Uuid::parse_str(answer["call"]["command_id"].as_str().expect("a command id"))
                .expect("a uuid");
        caller.commit().await;
        caller
            .client()
            .query_one(
                "SELECT payload FROM perennial_app_outbox WHERE command_id = $1",
                &[&command_id],
            )
            .await
            .expect("the outbox row")
            .get(0)
    }
}

impl OutboxFixture {
    async fn row_count(&self) -> i64 {
        self.app_db
            .client()
            .query_one("SELECT count(*) FROM perennial_app_outbox", &[])
            .await
            .expect("count the outbox rows")
            .get(0)
    }

    async fn refusal(&self, op: &str, call: Value, values: &[u8]) -> Value {
        let args = self.on_app(&call);
        let mut caller = TestCallerTransaction::begin(self.app_db.url()).await;
        let record = refused(call_in(&self.client, op, args, values, &mut caller).await);
        caller.rollback().await;
        record
    }
}

fn workflow_target() -> Value {
    json!({ "name": WORKFLOW, "version": 1, "form": { "kind": "graph" } })
}

fn start_call(keyed: bool) -> Value {
    let input = b"{}";
    let mut item = workflow_item(whole(input));
    if keyed {
        item["key"] = key("wf-key");
    }
    json!({ "workflow": workflow_target(), "item": item })
}

#[tokio::test]
async fn outbox_send_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let input = b"{\"a\":1}";
    let call = json!({ "task": task("plain_task"), "item": task_item(whole(input)) });
    f.call_and_check("send_task_in_caller", call, input, 3, "queued")
        .await;
}

#[tokio::test]
async fn outbox_send_start_and_signal_or_start_with_no_retention_store_not_set() {
    let f = OutboxFixture::new().await;
    let input = b"{}";
    let mut item = task_item(whole(input));
    item["retention"] = Value::Null;
    let call = json!({ "task": task("plain_task"), "item": item });
    let payload = f.payload_of("send_task_in_caller", call, input).await;
    assert_eq!(
        decode_outbox_task_send(&payload)
            .expect("the task send payload")
            .retention,
        OutboxRetention::NotSet
    );

    let mut item = workflow_item(whole(input));
    item["retention"] = Value::Null;
    let call = json!({ "workflow": workflow_target(), "item": item });
    let payload = f.payload_of("start_workflow_in_caller", call, input).await;
    assert_eq!(
        decode_outbox_start(&payload)
            .expect("the workflow start payload")
            .retention,
        OutboxRetention::NotSet
    );

    let values = b"{}\"yes\"";
    let mut item = workflow_item(slot(0, 2));
    item["retention"] = Value::Null;
    item["key"] = key("sos-not-set");
    let call = json!({
        "workflow": workflow_target(),
        "item": item,
        "signal": { "name": "go", "payload": slot(2, 5), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    });
    let payload = f
        .payload_of("signal_or_start_workflow_in_caller", call, values)
        .await;
    assert_eq!(
        decode_outbox_signal_or_start(&payload)
            .expect("the signal-or-start payload")
            .start
            .retention,
        OutboxRetention::NotSet
    );
}

#[tokio::test]
async fn outbox_send_keyed_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let input = b"{\"a\":1}";
    let mut item = task_item(whole(input));
    item["key"] = key("send-key");
    let call = json!({ "task": task("plain_task"), "item": item });
    f.call_and_check("send_task_in_caller", call, input, 3, "queued")
        .await;
}

#[tokio::test]
async fn outbox_send_batch_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let values = b"{}[]";
    let items = vec![task_item(slot(0, 2)), task_item(slot(2, 2))];
    let call = json!({ "task": task("plain_task"), "items": items });
    f.call_and_check("send_task_batch_in_caller", call, values, 7, "queued")
        .await;
}

#[tokio::test]
async fn outbox_send_batch_keyed_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let values = b"{}[]";
    let mut first = task_item(slot(0, 2));
    first["key"] = key("batch-key-1");
    let mut second = task_item(slot(2, 2));
    second["key"] = key("batch-key-2");
    let call = json!({ "task": task("plain_task"), "items": [first, second] });
    f.call_and_check("send_task_batch_in_caller", call, values, 7, "queued")
        .await;
}

#[tokio::test]
async fn outbox_start_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    f.call_and_check(
        "start_workflow_in_caller",
        start_call(false),
        b"{}",
        1,
        "app_outbox",
    )
    .await;
}

#[tokio::test]
async fn outbox_start_keyed_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    f.call_and_check(
        "start_workflow_in_caller",
        start_call(true),
        b"{}",
        1,
        "app_outbox",
    )
    .await;
}

#[tokio::test]
async fn outbox_start_batch_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let values = b"{}[]";
    let items = vec![workflow_item(slot(0, 2)), workflow_item(slot(2, 2))];
    let call = json!({ "workflow": workflow_target(), "items": items });
    f.call_and_check(
        "start_workflow_batch_in_caller",
        call,
        values,
        6,
        "app_outbox",
    )
    .await;
}

#[tokio::test]
async fn outbox_start_batch_keyed_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let values = b"{}[]";
    let mut first = workflow_item(slot(0, 2));
    first["key"] = key("start-key-1");
    let mut second = workflow_item(slot(2, 2));
    second["key"] = key("start-key-2");
    let call = json!({ "workflow": workflow_target(), "items": [first, second] });
    f.call_and_check(
        "start_workflow_batch_in_caller",
        call,
        values,
        6,
        "app_outbox",
    )
    .await;
}

#[tokio::test]
async fn outbox_signal_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let payload = b"\"yes\"";
    let run = perennial_core_store::history::identity::uuid7::mint_workflow_id().expect("a run id");
    let call = json!({
        "run": run.to_string(),
        "workflow": WORKFLOW, "form": "GRAPH",
        "signal": { "name": "go", "payload": whole(payload), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    });
    f.call_and_check("signal_workflow_in_caller", call, payload, 2, "outboxed")
        .await;
}

#[tokio::test]
async fn outbox_signal_or_start_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let values = b"{}\"yes\"";
    let mut item = workflow_item(slot(0, 2));
    item["key"] = key("sos-key");
    let call = json!({
        "workflow": workflow_target(),
        "item": item,
        "signal": { "name": "go", "payload": slot(2, 5), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    });
    f.call_and_check(
        "signal_or_start_workflow_in_caller",
        call,
        values,
        5,
        "app_outbox",
    )
    .await;
}

#[tokio::test]
async fn outbox_task_rerun_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let source = Uuid::from_u128(7);
    let call = json!({
        "source": source.to_string(),
        "reason": "again",
        "task": "plain_task",
    });
    f.call_and_check("rerun_task_run_in_caller", call, &[], 4, "queued")
        .await;
}

#[tokio::test]
async fn outbox_workflow_rerun_writes_a_names_row_with_the_perennial_pool_unreachable() {
    let f = OutboxFixture::new().await;
    let source = Uuid::from_u128(9);
    let call = json!({
        "source": source.to_string(),
        "reason": "again",
        "workflow": workflow_target(),
    });
    f.call_and_check("rerun_workflow_run_in_caller", call, &[], 8, "deferred")
        .await;
}

#[tokio::test]
async fn outbox_calls_check_the_app_definitions_before_they_write_a_row() {
    let f = OutboxFixture::new().await;
    let input = b"{}";
    let ghost_task = json!({
        "task": task("ghost_task"),
        "item": task_item(whole(input)),
    });
    let record = f.refusal("send_task_in_caller", ghost_task, input).await;
    assert_eq!(record["class"], "InvalidCall");
    assert_eq!(record["code"], "NAME_INVALID");
    assert_eq!(record["field"], "task");
    let unknown_queue = json!({
        "task": task("plain_task"),
        "item": {
            "input": whole(input),
            "priority": 50,
            "queue": "ghost_queue",
            "retention": { "kind": "days", "days": 14 },
            "due": { "kind": "now" },
        },
    });
    let record = f.refusal("send_task_in_caller", unknown_queue, input).await;
    assert_eq!(
        (record["class"].as_str(), record["field"].as_str()),
        (Some("InvalidCall"), Some("task"))
    );
    let missing_version = json!({
        "workflow": { "name": WORKFLOW, "version": 2, "form": { "kind": "graph" } },
        "item": workflow_item(whole(input)),
    });
    let record = f
        .refusal("start_workflow_in_caller", missing_version, input)
        .await;
    assert_eq!(
        (record["code"].as_str(), record["field"].as_str()),
        (Some("NAME_INVALID"), Some("workflow"))
    );
    let run = perennial_core_store::history::identity::uuid7::mint_workflow_id().expect("a run id");
    let undeclared_signal = json!({
        "run": run.to_string(),
        "workflow": WORKFLOW, "form": "GRAPH",
        "signal": { "name": "ghost_signal", "payload": whole(input), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    });
    let record = f
        .refusal("signal_workflow_in_caller", undeclared_signal, input)
        .await;
    assert_eq!(
        (record["code"].as_str(), record["field"].as_str()),
        (Some("SIGNAL_NOT_DECLARED"), Some("payload"))
    );
    assert_eq!(f.row_count().await, 0);
}

#[tokio::test]
async fn outbox_start_batch_refuses_a_repeated_key_before_the_rows_are_written() {
    let f = OutboxFixture::new().await;
    let values = b"{}[]";
    let mut first = workflow_item(slot(0, 2));
    first["key"] = key("same-key");
    let mut second = workflow_item(slot(2, 2));
    second["key"] = key("same-key");
    let call = json!({ "workflow": workflow_target(), "items": [first, second] });
    let record = f
        .refusal("start_workflow_batch_in_caller", call, values)
        .await;
    assert_eq!(
        (
            record["class"].as_str(),
            record["code"].as_str(),
            record["field"].as_str()
        ),
        (
            Some("InvalidCall"),
            Some("KEY_REPEATED_IN_BATCH"),
            Some("items")
        ),
        "{record}"
    );
    assert_eq!(f.row_count().await, 0);
}

fn input_bytes_of(len: usize) -> Vec<u8> {
    let mut input = Vec::with_capacity(len + 2);
    input.push(b'"');
    input.extend(std::iter::repeat_n(b'a', len));
    input.push(b'"');
    input
}

#[tokio::test]
async fn outbox_start_batch_refuses_a_total_over_the_declared_stored_limit() {
    let f = OutboxFixture::with_limit(1024).await;
    let input = input_bytes_of(600);
    let values = [input.as_slice(), input.as_slice()].concat();
    let items = vec![
        workflow_item(slot(0, input.len())),
        workflow_item(slot(input.len(), input.len())),
    ];
    let call = json!({ "workflow": workflow_target(), "items": items });
    let record = f
        .refusal("start_workflow_batch_in_caller", call, &values)
        .await;
    assert_eq!(
        (record["class"].as_str(), record["code"].as_str()),
        (Some("Deploy"), Some("BATCH_TOO_LARGE")),
        "{record}"
    );
    assert_eq!(f.row_count().await, 0);
}

#[tokio::test]
async fn outbox_send_batch_refuses_a_total_over_the_declared_stored_limit() {
    let f = OutboxFixture::with_limit(1024).await;
    let input = input_bytes_of(600);
    let values = [input.as_slice(), input.as_slice()].concat();
    let items = vec![
        task_item(slot(0, input.len())),
        task_item(slot(input.len(), input.len())),
    ];
    let call = json!({ "task": task("plain_task"), "items": items });
    let record = f.refusal("send_task_batch_in_caller", call, &values).await;
    assert_eq!(
        (record["class"].as_str(), record["code"].as_str()),
        (Some("Deploy"), Some("BATCH_TOO_LARGE")),
        "{record}"
    );
    assert_eq!(f.row_count().await, 0);
}

#[tokio::test]
async fn outbox_task_rerun_without_a_task_definition_writes_a_task_by_id_row() {
    let f = OutboxFixture::new().await;
    let source = Uuid::from_u128(7);
    let call = json!({
        "source": source.to_string(),
        "reason": "again",
    });
    let answer = f
        .call_and_check("rerun_task_run_in_caller", call, &[], 4, "queued")
        .await;
    assert_eq!(
        answer["call"]["definition"],
        json!({ "kind": "task_by_id" }),
        "{answer}"
    );
    let text = answer["call"]["text"].as_str().expect("call text");
    let record =
        perennial_core_store::broker::outbox::DeferredCallRecord::parse(text).expect("parse text");
    assert_eq!(
        record.definition,
        perennial_core_store::broker::outbox::RunDefinition::TaskById
    );
}

#[tokio::test]
async fn outbox_workflow_rerun_without_a_workflow_definition_writes_a_workflow_by_id_row() {
    let f = OutboxFixture::new().await;
    let source = Uuid::from_u128(9);
    for (form_json, expected_form) in [
        (
            json!({ "kind": "graph" }),
            perennial_core_model::core::declarations::WorkflowForm::Graph,
        ),
        (
            json!({ "kind": "durable_function" }),
            perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
        ),
    ] {
        let call = json!({
            "source": source.to_string(),
            "reason": "again",
            "form": form_json,
        });
        let answer = f
            .call_and_check("rerun_workflow_run_in_caller", call, &[], 8, "deferred")
            .await;
        assert_eq!(
            answer["call"]["definition"],
            json!({ "kind": "workflow_by_id", "form": form_json }),
            "{answer}"
        );
        let text = answer["call"]["text"].as_str().expect("call text");
        let record = perennial_core_store::broker::outbox::DeferredCallRecord::parse(text)
            .expect("parse text");
        assert_eq!(
            record.definition,
            perennial_core_store::broker::outbox::RunDefinition::WorkflowById {
                form: expected_form,
            }
        );
    }
}
