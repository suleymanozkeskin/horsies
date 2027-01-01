//! Tests of the workflow starts, the workflow reruns, the signals and the
//! signal-or-start on the wire, against a database with a graph and a
//! durable function registered.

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
    assert_batch_item_refused, call, class_code_field, client_on, key, refused_item_members,
    run_of, slot, whole, with_members, workflow_item, DUE_MICROS,
};
use crate::client::operation_tests::wire_support::{answered, refused};
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    failed_run, DURABLE, GRAPH,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::wire::scalars::latest_readable_time;

/// The signal that the durable function declares.
const APPROVAL: &str = "approval";

/// A database with the graph and the durable function (which declares the
/// signal [`APPROVAL`]).
async fn harness() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
    .with_signal(APPROVAL, 4);
    GraphTestHarness::new(
        HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph(GRAPH))
            .with_workflow(durable),
    )
    .await
}

fn workflow(name: &str) -> Value {
    json!({ "name": name, "version": 1, "form": { "kind": "graph" } })
}

fn start_args(name: &str, item: Value) -> Value {
    let mut args = json!({ "workflow": workflow(name) });
    args["item"] = item;
    args
}

fn signal(payload: Value) -> Value {
    let mut signal =
        json!({ "name": APPROVAL, "match_key": { "declared": "NOT_TAKEN", "key": null } });
    signal["payload"] = payload;
    signal
}

fn deduped_signal(payload: Value, dedup_key: &str) -> Value {
    let mut signal = signal(payload);
    signal["dedup_key"] = json!(dedup_key);
    signal
}

#[tokio::test]
async fn a_wire_start_answers_started_by_the_first_copy() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let input = b"{\"n\":1}";
    let args = start_args(GRAPH, workflow_item(whole(input)));
    let (answer, _) = answered(call(&client, "start_workflow", args, input).await);
    assert_eq!(answer["copy"]["kind"], "first_copy");
    let item = &answer["answer"]["item"];
    assert_eq!(item["kind"], "started");
    assert_eq!(item["form"]["kind"], "graph");
    assert_eq!(item["version"], 1);
    assert_eq!(item["limit"]["kind"], "unlimited");
}

#[tokio::test]
async fn a_wire_start_with_no_retention_uses_the_registered_version_class() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let input = b"{}";
    let mut item = workflow_item(whole(input));
    item["retention"] = Value::Null;
    let class_id: i16 = h
        .db
        .client()
        .query_one(
            "SELECT retention_class_id FROM perennial.perennial_retention_classes WHERE family = 2 ORDER BY retention_class_id LIMIT 1",
            &[],
        )
        .await
        .expect("read workflow retention class")
        .get(0);
    h.db.client()
        .execute(
            "UPDATE perennial.perennial_workflow_versions SET retention_class_id = $1",
            &[&class_id],
        )
        .await
        .expect("set version default class");
    let (answer, _) =
        answered(call(&client, "start_workflow", start_args(GRAPH, item), input).await);
    let run = run_of(&answer["answer"]["item"]);
    let stored: i16 =
        h.db.client()
            .query_one(
                "SELECT retention_class_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("read workflow run class")
            .get(0);
    assert_eq!(stored, class_id);
}

/// The stored deadline of the run `run`.
async fn stored_deadline(h: &GraphTestHarness, run: Uuid) -> Option<chrono::DateTime<chrono::Utc>> {
    h.db.client()
        .query_one(
            "SELECT deadline FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run")
        .get(0)
}

#[tokio::test]
async fn a_wire_start_with_no_deadline_has_none_where_its_version_declares_one() {
    let declaring = WorkflowSpecConfig {
        run_deadline: perennial_core_model::core::declarations::WorkflowRunDeadline::AfterDue(
            std::time::Duration::from_secs(7_200),
        ),
        ..WorkflowSpecConfig::graph(GRAPH)
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(declaring)).await;
    let client = client_on(h.db.url());
    let input = b"{}";
    let started_with = |deadline: Value| {
        let mut item = workflow_item(whole(input));
        item["deadline"] = deadline;
        start_args(GRAPH, item)
    };
    let mut stored = Vec::new();
    for deadline in [
        json!({ "kind": "of_version" }),
        json!({ "kind": "no_deadline" }),
        json!({ "kind": "after_due", "after": 3_600_000_000_u64 }),
    ] {
        let args = started_with(deadline);
        let (started, _) = answered(call(&client, "start_workflow", args, input).await);
        assert_eq!(started["answer"]["item"]["kind"], "started");
        stored.push(stored_deadline(&h, run_of(&started["answer"]["item"])).await);
    }
    assert!(
        stored[0].is_some(),
        "of_version takes the deadline of the version"
    );
    assert_eq!(stored[1], None, "no_deadline has none");
    assert!(stored[2].is_some(), "a named deadline is stored");
    assert_ne!(stored[0], stored[2]);
}

/// The due time or the deadline of a start is later than each client can read. The one statement
/// of a start looks at it first and writes nothing, and the transaction refuses it. So the first
/// start of a client and a later one hear the same.
#[tokio::test]
async fn a_start_with_a_time_that_not_every_client_reads_hears_what_the_transaction_says() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let input = b"{}";
    let latest = latest_readable_time();
    let (due, length) = (
        latest - chrono::Duration::minutes(1),
        chrono::Duration::minutes(10),
    );
    let too_late = format!("is later than {latest}, the latest time that every client reads");
    let delay = chrono::Duration::days(240 * 365).num_microseconds();
    let cases = [
        (
            json!({ "due": { "kind": "after", "delay": delay } }),
            "delay",
            too_late.clone(),
        ),
        (
            json!({
                "due": { "kind": "at", "at": due.timestamp_micros() },
                "deadline": { "kind": "after_due", "after": length.num_microseconds() },
            }),
            "deadline",
            format!("item 0 deadline {} {too_late}", due + length),
        ),
    ];
    let start = |item| call(&client, "start_workflow", start_args(GRAPH, item), input);
    for which in ["the first start", "a later start"] {
        for (members, field, said) in &cases {
            let item = with_members(workflow_item(whole(input)), members);
            let record = refused(start(item).await);
            let named = ("InvalidCall", "DUE_TIME_OVER_MAXIMUM", *field);
            let (class, code, of_field) = class_code_field(&record);
            assert_eq!(
                (class.as_str(), code.as_str(), of_field.as_str()),
                named,
                "{which}"
            );
            let detail = record["detail"].as_str().expect("a detail");
            assert!(detail.ends_with(said), "{which}: {detail}");
        }
        let _started = answered(start(workflow_item(whole(input))).await);
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_wire_start_of_version_zero_is_refused_on_the_version() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let input = b"{}";
    let mut args = start_args(GRAPH, workflow_item(whole(input)));
    args["workflow"]["version"] = json!(0);
    let record = refused(call(&client, "start_workflow", args, input).await);
    let (class, code, field) = class_code_field(&record);
    assert_eq!(
        (class.as_str(), code.as_str(), field.as_str()),
        ("InvalidCall", "COUNT_OUT_OF_RANGE", "version")
    );
}

#[tokio::test]
async fn a_wire_start_batch_answers_one_started_item_for_each_item() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let values = b"{\"i\":0}{\"i\":1}";
    let items = vec![workflow_item(slot(0, 7)), workflow_item(slot(7, 7))];
    let args = json!({ "workflow": workflow(GRAPH), "items": items });
    let (answer, _) = answered(call(&client, "start_workflow_batch", args, values).await);
    let items = answer["answer"]["items"].as_array().expect("the items");
    assert_eq!(items.len(), 2);
    assert!(items.iter().all(|item| item["kind"] == "started"));
    assert_ne!(run_of(&items[0]), run_of(&items[1]));
}

#[tokio::test]
async fn a_wire_start_batch_with_a_refused_item_names_the_item_and_its_check_and_writes_nothing() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let input = b"{}";
    let deadline = json!({ "kind": "at", "at": DUE_MICROS });
    for (members, code, field) in refused_item_members(&deadline, "deadline") {
        let good = workflow_item(whole(input));
        let bad = with_members(good.clone(), &members);
        let args = json!({ "workflow": workflow(GRAPH), "items": [good, bad] });
        let record = refused(call(&client, "start_workflow_batch", args, input).await);
        assert_batch_item_refused(&record, 1, code, field);
    }
    let runs: i64 =
        h.db.client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_runs",
                &[],
            )
            .await
            .expect("count the runs")
            .get(0);
    assert_eq!(runs, 0);
}

#[tokio::test]
async fn a_keyed_wire_start_is_the_run_that_the_workflow_key_read_answers() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let input = b"{}";
    let mut item = workflow_item(whole(input));
    item["key"] = key("tenant-4");
    let (started, _) =
        answered(call(&client, "start_workflow", start_args(GRAPH, item), input).await);
    let args = json!({ "workflow": GRAPH, "key": "tenant-4" });
    let (found, _) = answered(call(&client, "workflow_run_for_key", args, &[]).await);
    assert_eq!(found["kind"], "found");
    assert_eq!(found["is_forever"], false);
    assert_eq!(found["version"], 1);
    assert_eq!(run_of(&found), run_of(&started["answer"]["item"]));
}

#[tokio::test]
async fn a_wire_rerun_of_a_failed_workflow_run_answers_started_by_the_first_copy() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let source = failed_run(&h).await;
    let args = json!({ "source": source.to_string(), "reason": "the fix is deployed" });
    let (answer, _) = answered(call(&client, "rerun_workflow_run", args, &[]).await);
    assert_eq!(answer["copy"]["kind"], "first_copy");
    assert_eq!(answer["answer"]["kind"], "started");
    assert_ne!(run_of(&answer["answer"]), source);
}

#[tokio::test]
async fn a_wire_rerun_that_names_another_workflow_is_refused_and_names_the_workflow_of_its_source()
{
    let h = harness().await;
    let client = client_on(h.db.url());
    let source = failed_run(&h).await;
    let args = |workflow: Value| {
        let mut args = json!({ "source": source.to_string(), "reason": "again" });
        args["workflow"] = workflow;
        args
    };
    let other = args(workflow(GRAPH));
    let record = refused(call(&client, "rerun_workflow_run", other, &[]).await);
    assert_eq!(record["class"], "RunOfAnotherDefinition", "{record}");
    assert_eq!(record["found"]["name"], DURABLE, "{record}");
    let own = args(json!({
        "name": DURABLE,
        "version": 1,
        "form": { "kind": "durable_function" },
    }));
    let (answer, _) = answered(call(&client, "rerun_workflow_run", own, &[]).await);
    assert_eq!(answer["answer"]["kind"], "started", "{answer}");
}

#[tokio::test]
async fn a_wire_rerun_by_a_ref_made_from_an_id_is_refused_for_a_source_of_the_other_form() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let source = failed_run(&h).await;
    let by_ref_of = |form: &str| {
        json!({
            "source": source.to_string(),
            "reason": "again",
            "form": { "kind": form },
        })
    };
    let graph = by_ref_of("graph");
    let record = refused(call(&client, "rerun_workflow_run", graph, &[]).await);
    assert_eq!(record["class"], "RunOfAnotherDefinition", "{record}");
    assert_eq!(record["found"]["name"], DURABLE, "{record}");
    let durable = by_ref_of("durable_function");
    let (answer, _) = answered(call(&client, "rerun_workflow_run", durable, &[]).await);
    assert_eq!(answer["answer"]["kind"], "started", "{answer}");
}

#[tokio::test]
async fn a_wire_rerun_of_a_run_whose_key_text_no_codec_reads_starts() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let source = failed_run(&h).await;
    // The key text has the header of a codec, which this client does not have: a rerun does not need the key.
    let written =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET key_digest = gen_random_uuid(), key_text = '\\x01ff'::bytea WHERE id = $1",
                &[&source],
            )
            .await
            .expect("write the key");
    assert_eq!(written, 1);
    let args = json!({ "source": source.to_string(), "reason": "again" });
    let (answer, _) = answered(call(&client, "rerun_workflow_run", args, &[]).await);
    assert_eq!(answer["answer"]["kind"], "started", "{answer}");
}

#[tokio::test]
async fn a_wire_rerun_of_a_workflow_run_that_does_not_exist_is_refused_run_not_found() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let args = json!({ "source": Uuid::from_u128(5).to_string(), "reason": "again" });
    let record = refused(call(&client, "rerun_workflow_run", args, &[]).await);
    assert_eq!(record["class"], "RunNotFound");
    assert_eq!(record["subject"]["call"], "RERUN");
}

#[tokio::test]
async fn a_wire_signal_to_a_run_answers_accepted_and_buffered() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let payload = b"\"yes\"";
    let args = json!({ "run": run.to_string(), "workflow": DURABLE, "form": "DURABLE_FUNCTION", "signal": signal(whole(payload)) });
    let (answer, _) = answered(call(&client, "signal_workflow", args, payload).await);
    assert_eq!(answer["kind"], "accepted");
    assert_eq!(answer["delivery"]["kind"], "buffered");
    assert_eq!(answer["buffered"], 1);
    assert!(answer["signal_seq"].is_string());
}

#[tokio::test]
async fn a_wire_signal_from_an_id_only_ref_with_no_workflow_name_reaches_the_run() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let payload = b"\"yes\"";
    let args = json!({ "run": run.to_string(), "workflow": null, "form": "DURABLE_FUNCTION", "signal": signal(whole(payload)) });
    let (answer, _) = answered(call(&client, "signal_workflow", args, payload).await);
    assert_eq!(answer["kind"], "accepted");
}

#[tokio::test]
async fn a_signal_payload_that_is_not_json_is_refused_payload_refused_on_the_payload() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let payload = b"yes";
    let args = json!({ "run": run.to_string(), "workflow": DURABLE, "form": "DURABLE_FUNCTION", "signal": signal(whole(payload)) });
    let record = refused(call(&client, "signal_workflow", args, payload).await);
    let (class, code, field) = class_code_field(&record);
    assert_eq!(
        (class.as_str(), code.as_str(), field.as_str()),
        ("InvalidCall", "PAYLOAD_REFUSED", "payload")
    );
}

#[tokio::test]
async fn a_wire_signal_or_start_with_no_run_of_its_key_starts_a_run_with_the_signal() {
    let h = harness().await;
    let client = client_on(h.db.url());
    let values = b"{}\"go\"";
    let mut item = workflow_item(slot(0, 2));
    item["key"] = key("order-77");
    let args = json!({
        "workflow": workflow(DURABLE),
        "item": item,
        "signal": deduped_signal(slot(2, 4), "go-1"),
    });
    let (answer, _) =
        answered(call(&client, "signal_or_start_workflow", args.clone(), values).await);
    assert_eq!(answer["kind"], "started_with_signal");
    assert_eq!(answer["limit"]["kind"], "unlimited");
    let (again, _) = answered(call(&client, "signal_or_start_workflow", args, values).await);
    assert_eq!(again["kind"], "signaled_open_run");
    assert_eq!(again["signal"]["kind"], "duplicate", "{again}");
}

/// The dedup key is optional: `repeat` repairs a lost call with none.
#[tokio::test]
async fn a_wire_signal_or_start_with_no_dedup_key_starts_a_run_and_a_second_call_signals_it() {
    let h = harness().await;
    let mut item = workflow_item(slot(0, 2));
    item["key"] = key("order-78");
    let args = json!({ "workflow": workflow(DURABLE), "item": item, "signal": signal(slot(2, 4)) });
    let client = client_on(h.db.url());
    let values = b"{}\"go\"";
    let (first, _) =
        answered(call(&client, "signal_or_start_workflow", args.clone(), values).await);
    assert_eq!(first["kind"], "started_with_signal", "{first}");
    let (second, _) = answered(call(&client, "signal_or_start_workflow", args, values).await);
    assert_eq!(second["kind"], "signaled_open_run", "{second}");
    assert_eq!(second["run"], first["run"]);
    assert_ne!(
        second["signal"]["kind"], "duplicate",
        "a second call with no dedup key is a second signal: {second}"
    );
}

#[tokio::test]
async fn a_start_names_its_workflow_when_the_database_does_not_answer() {
    let client = crate::client::operation_tests::wire_support::unreachable_client();
    let input = b"{\"n\":1}";
    let started = crate::client::operation_tests::wire_support::refusal_target_of(
        &client,
        "start_workflow",
        start_args(GRAPH, workflow_item(whole(input))),
        input,
    )
    .await;
    assert_eq!(
        started,
        json!({"kind": "named", "named": {"name_kind": "WORKFLOW", "name": GRAPH}})
    );
}
