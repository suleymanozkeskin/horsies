//! Tests of the calls in a caller's transaction on the wire: each through
//! `run_caller_wire` on a driver adapter transaction, from the request on the
//! wire to the answer JSON read back, and the rows after the caller commits.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::operation_tests::wire_sends_test_support::{
    call, call_in, class_code_field, client_on, client_with_definitions, failed_task_run, key,
    outbox_definitions, run_of, slot, task, task_item, task_runs_of, whole, workflow_item,
};
use crate::client::operation_tests::wire_support::{answered, refused};
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    failed_run, DURABLE, GRAPH,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::app_databases::{AppDatabaseName, AppDatabasesManifest};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_operations::client_calls::call_form::CallForm;
use perennial_core_operations::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_operations::operations::wire::WireCall;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::{ensure_app_outbox_schema, AppOutbox};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::test_support::partitions::covered_workflow_range;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_worker::worker::relay::relay_same_db_commands;

fn on_perennial(call: Value) -> Value {
    let mut args = json!({ "database": { "kind": "engine" } });
    args["call"] = call;
    args
}

fn send_call(item: Value) -> Value {
    let mut call = json!({ "task": task("plain_task") });
    call["item"] = item;
    call
}

async fn harness() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
    .with_signal("approval", 4);
    GraphTestHarness::new(
        HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph(GRAPH))
            .with_workflow(durable),
    )
    .await
}

#[tokio::test]
async fn an_unkeyed_wire_send_in_the_callers_transaction_is_written_inline_and_commits_with_it() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{\"c\":1}";
    let args = on_perennial(send_call(task_item(whole(input))));
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let (answer, _) =
        answered(call_in(&client, "send_task_in_caller", args, input, &mut caller).await);
    assert_eq!(answer["kind"], "engine");
    assert_eq!(answer["outcome"]["kind"], "written");
    assert_eq!(answer["outcome"]["call"]["app_database"], "engine");
    assert_eq!(
        answer["outcome"]["call"]["storage"]["kind"],
        "same_database_inline"
    );
    assert_eq!(answer["outcome"]["call"]["verb"]["kind"], "task_send");
    let run = run_of(&answer["outcome"]["outcome"]);
    assert_eq!(task_runs_of(&fixture, run).await, 0);
    caller.commit().await;
    assert_eq!(task_runs_of(&fixture, run).await, 1);
}

#[tokio::test]
async fn a_keyed_wire_send_in_the_callers_transaction_is_held_and_its_answer_waits_for_the_relay() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{\"c\":2}";
    let mut item = task_item(whole(input));
    item["key"] = key("held-1");
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let reply = call_in(
        &client,
        "send_task_in_caller",
        on_perennial(send_call(item)),
        input,
        &mut caller,
    );
    let (answer, _) = answered(reply.await);
    let outcome = &answer["outcome"];
    assert_eq!(outcome["kind"], "deferred");
    assert_eq!(outcome["call"]["verb"]["kind"], "task_send_keyed");
    assert_eq!(
        outcome["runs"].as_array().map(Vec::len),
        Some(1),
        "{outcome}"
    );
    assert_eq!(outcome["runs"][0], outcome["call"]["runs"][0]["run"]);
    assert!(outcome["caller_transaction_xid"].as_str().is_some());
    let text = outcome["call"]["text"]
        .as_str()
        .expect("the text form")
        .to_owned();
    caller.commit().await;
    let (state, _) = answered(call(&client, "call_answer", json!({ "call": text }), &[]).await);
    assert_eq!(state["kind"], "not_yet_applied");
}

#[tokio::test]
async fn a_wire_call_on_an_app_database_that_the_config_does_not_declare_is_refused_on_the_database(
) {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let args = json!({
        "database": { "kind": "app", "name": "billing" },
        "call": send_call(task_item(whole(input))),
    });
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let record = refused(call_in(&client, "send_task_in_caller", args, input, &mut caller).await);
    let (class, code, field) = class_code_field(&record);
    assert_eq!(
        (class.as_str(), code.as_str(), field.as_str()),
        ("InvalidCall", "APP_DATABASE_NOT_IN_CONFIG", "database")
    );
    caller.rollback().await;
}

#[tokio::test]
async fn a_wire_send_on_a_declared_app_database_is_queued_in_its_outbox() {
    let fixture = TaskSendFixture::new().await;
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
    let name = AppDatabaseName::parse("billing_app").expect("a name");
    let outbox = AppOutbox::in_public_schema_without_notice(name);
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let manifest: AppDatabasesManifest = serde_json::from_value(json!({
        "billing_app": {
            "kind": "SEPARATE",
            "database_url": app_db.url(),
            "schema": "public",
            "relay_wake": { "kind": "POLL", "every_micros": 100_000 },
        },
    }))
    .expect("the manifest reads");
    let client = client_with_definitions(fixture.pool.url(), manifest, outbox_definitions());
    let input = b"{\"q\":1}";
    let args = json!({
        "database": { "kind": "app", "name": "billing_app" },
        "call": send_call(task_item(whole(input))),
    });
    let mut caller = TestCallerTransaction::begin(app_db.url()).await;
    let (answer, _) =
        answered(call_in(&client, "send_task_in_caller", args, input, &mut caller).await);
    assert_eq!(answer["kind"], "queued");
    assert_eq!(answer["call"]["verb"]["kind"], "task_send");
    assert_eq!(
        answer["call"]["definition"],
        json!({ "kind": "task", "task_name": "plain_task" }),
        "a task call holds the name of its task"
    );
    assert_eq!(answer["runs"].as_array().map(Vec::len), Some(1), "{answer}");
    assert_eq!(answer["call"]["storage"]["kind"], "separate_app_outbox");
    let command =
        Uuid::parse_str(answer["call"]["command_id"].as_str().expect("an id")).expect("a uuid");
    caller.commit().await;
    let queued: i64 = caller
        .client()
        .query_one(
            "SELECT count(*) FROM perennial_app_outbox WHERE command_id = $1",
            &[&command],
        )
        .await
        .expect("count the queued calls")
        .get(0);
    assert_eq!(queued, 1);
}

#[tokio::test]
async fn an_unkeyed_wire_send_batch_in_the_callers_transaction_writes_every_item_inline() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let values = b"{\"i\":0}{\"i\":1}";
    let items = vec![task_item(slot(0, 7)), task_item(slot(7, 7))];
    let args = on_perennial(json!({ "task": task("plain_task"), "items": items }));
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let (answer, _) = answered(
        call_in(
            &client,
            "send_task_batch_in_caller",
            args,
            values,
            &mut caller,
        )
        .await,
    );
    let written = &answer["outcome"];
    assert_eq!(written["kind"], "written");
    let items = written["answer"]["items"].as_array().expect("the items");
    assert_eq!(items.len(), 2);
    caller.commit().await;
    for item in items {
        assert_eq!(task_runs_of(&fixture, run_of(item)).await, 1);
    }
}

#[tokio::test]
async fn an_unkeyed_wire_task_rerun_in_the_callers_transaction_is_written_with_its_lineage() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    let args = on_perennial(json!({
        "source": source.to_string(),
        "reason": "rerun in the caller",
    }));
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let (answer, _) =
        answered(call_in(&client, "rerun_task_run_in_caller", args, &[], &mut caller).await);
    let outcome = &answer["outcome"];
    assert_eq!(outcome["kind"], "written");
    assert_eq!(outcome["lineage"]["rerun_of"], source.to_string());
    caller.commit().await;
    assert_eq!(task_runs_of(&fixture, run_of(&outcome["outcome"])).await, 1);
}

#[tokio::test]
async fn a_wire_rerun_in_the_callers_transaction_that_names_another_definition_is_refused() {
    let fixture = TaskSendFixture::new().await;
    let client = client_on(fixture.pool.url());
    let source = failed_task_run(&fixture).await;
    let args = on_perennial(json!({
        "source": source.to_string(),
        "reason": "again",
        "task": "another_task",
    }));
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let record =
        refused(call_in(&client, "rerun_task_run_in_caller", args, &[], &mut caller).await);
    assert_eq!(record["class"], "RunOfAnotherDefinition", "{record}");
    assert_eq!(record["found"]["name"], "plain_task", "{record}");
    caller.rollback().await;

    let h = harness().await;
    let client = client_on(h.db.url());
    let source = failed_run(&h).await;
    let args = on_perennial(json!({
        "source": source.to_string(),
        "reason": "again",
        "workflow": { "name": GRAPH, "version": 1, "form": { "kind": "graph" } },
    }));
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let reply = call_in(
        &client,
        "rerun_workflow_run_in_caller",
        args,
        &[],
        &mut caller,
    );
    let record = refused(reply.await);
    assert_eq!(record["class"], "RunOfAnotherDefinition", "{record}");
    assert_eq!(record["found"]["name"], DURABLE, "{record}");
    caller.rollback().await;
}

/// The call of a start of the graph workflow, or of a batch of them.
fn on_graph(member: &str, value: Value) -> Value {
    let mut call = json!({
        "workflow": { "name": GRAPH, "version": 1, "form": { "kind": "graph" } },
    });
    call[member] = value;
    on_perennial(call)
}

async fn workflow_runs_of(h: &GraphTestHarness, runs: &[Uuid]) -> i64 {
    perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = ANY($1)",
            &[&runs],
        )
        .await
        .expect("count the runs")
        .get(0)
}

#[tokio::test]
async fn an_unkeyed_wire_start_in_the_callers_transaction_is_written_and_commits_with_it() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let args = on_graph("item", workflow_item(whole(b"{}")));
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let reply = call_in(
        &client,
        "start_workflow_in_caller",
        args,
        b"{}",
        &mut caller,
    );
    let (answer, _) = answered(reply.await);
    assert_eq!(answer["kind"], "written");
    let run = run_of(&answer["start"]);
    assert_eq!(workflow_runs_of(&h, &[run]).await, 0);
    caller.commit().await;
    assert_eq!(workflow_runs_of(&h, &[run]).await, 1);
}

#[tokio::test]
async fn an_unkeyed_wire_start_batch_in_the_callers_transaction_is_written_and_commits_with_it() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let values = b"{\"i\":0}{\"i\":1}";
    let items = json!([workflow_item(slot(0, 7)), workflow_item(slot(7, 7))]);
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let reply = call_in(
        &client,
        "start_workflow_batch_in_caller",
        on_graph("items", items),
        values,
        &mut caller,
    );
    let (answer, _) = answered(reply.await);
    assert_eq!(answer["kind"], "written");
    let starts = answer["starts"].as_array().expect("the written runs");
    let runs: Vec<Uuid> = starts.iter().map(run_of).collect();
    assert_eq!(runs.len(), 2);
    assert_eq!(workflow_runs_of(&h, &runs).await, 0);
    caller.commit().await;
    assert_eq!(workflow_runs_of(&h, &runs).await, 2);
}

/// The core refuses the start before the commit, and leaves the transaction able
/// only to roll back, as for a send.
#[tokio::test]
async fn a_refused_wire_start_leaves_the_callers_transaction_able_only_to_roll_back() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let mut args = on_graph("item", workflow_item(whole(b"{}")));
    args["call"]["workflow"]["version"] = json!(9);
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let reply = call_in(
        &client,
        "start_workflow_in_caller",
        args,
        b"{}",
        &mut caller,
    );
    let record = refused(reply.await);
    assert_eq!(record["code"], "WORKFLOW_VERSION_NOT_REGISTERED");
    let later = caller.client().batch_execute("SELECT 1").await;
    let error = later.expect_err("the transaction can only roll back");
    assert_eq!(error.code().map(|code| code.code()), Some("25P02"));
    caller.rollback().await;
}

#[tokio::test]
async fn a_keyed_wire_start_in_the_callers_transaction_is_held_on_the_perennial_database() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let mut item = workflow_item(whole(b"{}"));
    item["key"] = key("held-start");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let reply = call_in(
        &client,
        "start_workflow_in_caller",
        on_graph("item", item),
        b"{}",
        &mut caller,
    );
    let (answer, _) = answered(reply.await);
    let held = &answer;
    assert_eq!(held["kind"], "same_database");
    assert_eq!(held["call"]["verb"]["kind"], "workflow_start_keyed");
    assert_eq!(
        held["call"]["definition"],
        json!({ "kind": "workflow", "workflow_name": GRAPH, "version": 1, "form": { "kind": "graph" } }),
        "the call holds the definition that the client stated"
    );
    assert_eq!(held["call"]["runs"].as_array().map(Vec::len), Some(1));
    assert_eq!(held["runs"].as_array().map(Vec::len), Some(1), "{answer}");
    assert_eq!(
        held["runs"][0], held["call"]["runs"][0]["run"],
        "the pre-assigned run is the run of the call"
    );
    caller.commit().await;
}

#[tokio::test]
async fn a_keyed_wire_start_batch_in_the_callers_transaction_holds_one_call_for_every_item() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let values = b"{\"i\":0}{\"i\":1}";
    let mut items = [workflow_item(slot(0, 7)), workflow_item(slot(7, 7))];
    items[0]["key"] = key("held-0");
    items[1]["key"] = key("held-1");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let reply = call_in(
        &client,
        "start_workflow_batch_in_caller",
        on_graph("items", json!(items)),
        values,
        &mut caller,
    );
    let (answer, _) = answered(reply.await);
    let held = &answer;
    assert_eq!(held["kind"], "same_database");
    assert_eq!(held["call"]["verb"]["kind"], "workflow_start_batch_keyed");
    assert_eq!(held["call"]["runs"].as_array().map(Vec::len), Some(2));
    assert_eq!(held["runs"].as_array().map(Vec::len), Some(2), "{answer}");
    caller.commit().await;
}

#[tokio::test]
async fn an_unkeyed_wire_workflow_rerun_in_the_callers_transaction_is_written_inline() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let source = failed_run(&h).await;
    let args = on_perennial(json!({ "source": source.to_string(), "reason": "again" }));
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let (answer, _) = answered(
        call_in(
            &client,
            "rerun_workflow_run_in_caller",
            args,
            &[],
            &mut caller,
        )
        .await,
    );
    assert_eq!(answer["kind"], "written");
    caller.commit().await;
    let reader = perennial_core_store::test_support::connect(h.db.url()).await;
    let runs: i64 = reader
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run_of(&answer)],
        )
        .await
        .expect("count the runs")
        .get(0);
    assert_eq!(runs, 1);
}

#[tokio::test]
async fn a_wire_signal_in_the_callers_transaction_is_held_with_its_transaction_id() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let payload = b"\"yes\"";
    let args = on_perennial(json!({
        "run": run.to_string(),
        "workflow": DURABLE, "form": "DURABLE_FUNCTION",
        "signal": { "name": "approval", "payload": whole(payload), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    }));
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let (answer, _) = answered(
        call_in(
            &client,
            "signal_workflow_in_caller",
            args,
            payload,
            &mut caller,
        )
        .await,
    );
    assert_eq!(answer["kind"], "held");
    assert_eq!(answer["call"]["verb"]["kind"], "signal");
    assert!(
        answer.get("runs").is_none(),
        "a signal pre-assigns no run: {answer}"
    );
    assert!(answer["caller_transaction_xid"].as_str().is_some());
    caller.commit().await;
}

#[tokio::test]
async fn a_wire_signal_to_a_run_that_does_not_exist_yet_is_held_and_its_run_is_found_at_apply() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let run = perennial_core_store::history::identity::uuid7::mint_workflow_id().expect("a run id");
    let payload = b"\"yes\"";
    let args = on_perennial(json!({
        "run": run.to_string(),
        "workflow": DURABLE, "form": "DURABLE_FUNCTION",
        "signal": { "name": "approval", "payload": whole(payload), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    }));
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let (answer, _) = answered(
        call_in(
            &client,
            "signal_workflow_in_caller",
            args,
            payload,
            &mut caller,
        )
        .await,
    );
    assert_eq!(answer["kind"], "held", "{answer}");
    caller.commit().await;
    let command_id: Uuid = answer["call"]["command_id"]
        .as_str()
        .and_then(|text| text.parse().ok())
        .expect("the command id of the held call");
    let stored: Vec<u8> = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT payload FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&command_id],
        )
        .await
        .expect("the held row")
        .get(0);
    let decoded = perennial_core_store::broker::outbox::decode_held_signal_payload(
        perennial_core_store::broker::outbox::HeldSignalKind::Signal,
        &stored,
    )
    .expect("the held signal decodes");
    let perennial_core_store::broker::outbox::HeldSignalCommand::Signal {
        target,
        target_knowledge,
        ..
    } = decoded.0
    else {
        panic!("a held signal");
    };
    assert_eq!(target.workflow_run_id, run);
    assert_eq!(
        target_knowledge,
        perennial_core_store::workflow_engine::signals::SignalTargetKnowledge::NotYetLocated
    );
}

/// The id of a workflow run of an old day, whose id range retention purged.
async fn dropped_run(h: &GraphTestHarness) -> Uuid {
    let old_day = chrono::Utc::now() - chrono::TimeDelta::days(60);
    let range = covered_workflow_range(&h.pool, h.workflow_class_id, old_day).await;
    let purged = perennial_core_store::test_support::connect(h.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = perennial.perennial_now(), purged_at = perennial.perennial_now() \
             WHERE range_id = $1",
            &[&range.range_id],
        )
        .await
        .expect("purge the range");
    assert_eq!(purged, 1);
    mint_task_id_at(old_day.timestamp_millis()).expect("an id of the old day")
}

#[tokio::test]
async fn a_wire_signal_to_a_run_that_retention_dropped_is_held_and_its_answer_names_the_drop() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let run = dropped_run(&h).await;
    let payload = b"\"late\"";
    let args = on_perennial(json!({
        "run": run.to_string(),
        "workflow": DURABLE, "form": "DURABLE_FUNCTION",
        "signal": { "name": "approval", "payload": whole(payload), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    }));
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let (answer, _) = answered(
        call_in(
            &client,
            "signal_workflow_in_caller",
            args,
            payload,
            &mut caller,
        )
        .await,
    );
    assert_eq!(answer["kind"], "held", "{answer}");
    let text = answer["call"]["text"]
        .as_str()
        .expect("the text form of the held call")
        .to_owned();
    caller.commit().await;
    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("a relay pass");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let record = refused(call(&client, "call_answer", json!({ "call": text }), &[]).await);
    assert_eq!(record["class"], "RunDroppedByRetention", "{record}");
}

#[tokio::test]
async fn a_wire_signal_or_start_in_the_callers_transaction_is_held_on_the_perennial_database() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let values = b"{}\"go\"";
    let mut item = workflow_item(slot(0, 2));
    item["key"] = key("held-order");
    let args = on_perennial(json!({
        "workflow": { "name": DURABLE, "version": 1, "form": { "kind": "durable_function" } },
        "item": item,
        "signal": { "name": "approval", "payload": slot(2, 4), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    }));
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let reply = call_in(
        &client,
        "signal_or_start_workflow_in_caller",
        args,
        values,
        &mut caller,
    );
    let (answer, _) = answered(reply.await);
    assert_eq!(answer["kind"], "same_database");
    assert_eq!(answer["call"]["verb"]["kind"], "signal_or_start");
    assert_eq!(
        answer["call"]["definition"],
        json!({ "kind": "workflow", "workflow_name": DURABLE, "version": 1, "form": { "kind": "durable_function" } }),
        "a signal or start holds the definition of the run that it may start"
    );
    assert_eq!(answer["runs"].as_array().map(Vec::len), Some(1), "{answer}");
    caller.commit().await;
}

#[tokio::test]
async fn a_refused_wire_call_in_the_callers_transaction_leaves_it_able_only_to_roll_back() {
    use perennial_core_operations::operations_test_support::caller_transaction_rollback_only::{
        fixture_with_rows_table, insert, rows,
    };
    let fixture = fixture_with_rows_table().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let args = json!({
        "database": { "kind": "app", "name": "billing" },
        "call": send_call(task_item(whole(input))),
    });
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    let record = refused(call_in(&client, "send_task_in_caller", args, input, &mut caller).await);
    let (class, code, _field) = class_code_field(&record);
    assert_eq!(
        (class.as_str(), code.as_str()),
        ("InvalidCall", "APP_DATABASE_NOT_IN_CONFIG")
    );
    let later = caller.client().batch_execute("SELECT 1").await;
    let error = later.expect_err("a later statement fails in the aborted transaction");
    assert_eq!(error.code().map(|code| code.code()), Some("25P02"));
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
}

#[tokio::test]
async fn a_call_that_the_client_refused_leaves_the_callers_transaction_able_only_to_roll_back() {
    use perennial_core_operations::operations_test_support::caller_transaction_rollback_only::{
        fixture_with_rows_table, insert, rows,
    };
    let fixture = fixture_with_rows_table().await;
    let client = client_on(fixture.pool.url());
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    // Each refusal of one transaction ends in the same state.
    for call in ["SEND", "SIGNAL_OR_START"] {
        let meta = json!({ "refused_by_client": call })
            .to_string()
            .into_bytes();
        let refused_call = WireCall {
            meta,
            values: Vec::new(),
        };
        let reply = client
            .run_caller_wire(refused_call, &mut caller, CallForm::Async)
            .await;
        assert_eq!(answered(reply).0, json!({}));
    }
    let later = caller.client().batch_execute("SELECT 1").await;
    let error = later.expect_err("a later statement fails in the aborted transaction");
    assert_eq!(error.code().map(|code| code.code()), Some("25P02"));
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
}

/// The cause of a `CallerTransactionFailed` refusal record, as its class and
/// code.
fn caller_cause_of(record: &Value) -> (String, String) {
    assert_eq!(record["class"], "CallerTransactionFailed", "{record}");
    assert_eq!(record["code"], "CALLER_TRANSACTION_FAILED", "{record}");
    let text = |name: &str| record["cause"][name].as_str().unwrap_or("").to_owned();
    (text("class"), text("code"))
}

#[tokio::test]
async fn a_call_after_a_refused_call_in_the_callers_transaction_answers_transaction_already_aborted(
) {
    use perennial_core_operations::operations_test_support::caller_transaction_rollback_only::{
        fixture_with_rows_table, insert, rows,
    };
    let fixture = fixture_with_rows_table().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let refused_args = json!({
        "database": { "kind": "app", "name": "billing" },
        "call": send_call(task_item(whole(input))),
    });
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    let first = refused(
        call_in(
            &client,
            "send_task_in_caller",
            refused_args,
            input,
            &mut caller,
        )
        .await,
    );
    assert_eq!(first["class"], "InvalidCall", "{first}");
    let later_args = on_perennial(send_call(task_item(whole(input))));
    let second = refused(
        call_in(
            &client,
            "send_task_in_caller",
            later_args,
            input,
            &mut caller,
        )
        .await,
    );
    assert_eq!(
        caller_cause_of(&second),
        (
            "CallerTransaction".to_owned(),
            "TRANSACTION_ALREADY_ABORTED".to_owned()
        )
    );
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
}

#[tokio::test]
async fn a_lock_wait_timeout_on_the_callers_connection_answers_caller_transaction_failed_with_that_code(
) {
    use perennial_core_operations::operations_test_support::caller_transaction_rollback_only::{
        fixture_with_rows_table, insert, rows,
    };
    let fixture = fixture_with_rows_table().await;
    let client = client_on(fixture.pool.url());
    let input = b"{}";
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    caller
        .client()
        .batch_execute("SET LOCAL lock_timeout = '200ms'")
        .await
        .expect("set the lock timeout of the caller's transaction");
    let holder = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    holder
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("another session holds the table of the runs");
    let args = on_perennial(send_call(task_item(whole(input))));
    let record = refused(call_in(&client, "send_task_in_caller", args, input, &mut caller).await);
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("the other session releases the table");
    assert_eq!(
        caller_cause_of(&record),
        (
            "Transient".to_owned(),
            "DATABASE_LOCK_WAIT_TIMED_OUT".to_owned()
        )
    );
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
}
