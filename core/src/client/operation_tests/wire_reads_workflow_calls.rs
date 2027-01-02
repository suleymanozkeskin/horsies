//! The reads of a workflow run through `run_wire`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use crate::client::operation_tests::wire_reads_support::{
    id_text, invalid_call_of, publishes_one, WorkflowWorld, SHORT_WAIT_MICROS,
};
use crate::client::operation_tests::wire_support::{answered, refused, slot_bytes};
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::id_texts::ChangeTokenText;

/// The arguments of a page read of `run`: `size` items after `after`.
fn page_of(run: uuid::Uuid, size: i64, after: &Value) -> Value {
    json!({
        "run": id_text(run),
        "expected": null, "form": "ANY",
        "page": {"size": size, "after": after},
    })
}

#[tokio::test]
async fn a_workflow_state_crosses_its_form_its_state_and_its_allowed_commands() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let reply = world
        .call(
            "read_workflow_state",
            json!({"run": id_text(id), "expected": "dur.w", "form": "DURABLE_FUNCTION"}),
        )
        .await;
    let (answer, _values) = answered(reply);
    let run = &answer["run"];
    assert_eq!(run["workflow_run_id"], id_text(id));
    assert_eq!(run["workflow_name"], "dur.w");
    assert_eq!(run["form"], "DURABLE_FUNCTION");
    assert_eq!(run["state"], "ACTIVE");
    assert_eq!(run["state_code"], "ACTIVE");
    let commands = run["allowed_commands"].as_array().expect("a list");
    assert!(commands.contains(&json!("PAUSE")), "{run}");
    world.teardown().await;
}

#[tokio::test]
async fn the_definition_of_a_run_crosses_its_workflow_its_version_and_its_form() {
    let world = WorkflowWorld::new().await;
    // The graph run first: its helper runs each wake-up that waits, and it has no body for a durable function.
    let graph = world.ended_graph_run().await;
    let durable = world.h.start_graph("dur.w", 1, b"{}").await;
    for (run, name, form) in [
        (durable, "dur.w", "DURABLE_FUNCTION"),
        (graph, "wf.main", "GRAPH"),
    ] {
        let reply = world
            .call("read_workflow_definition", json!({"run": id_text(run)}))
            .await;
        let (answer, _values) = answered(reply);
        assert_eq!(
            answer,
            json!({"workflow_name": name, "version": 1, "form": form})
        );
    }
    world.teardown().await;
}

#[tokio::test]
async fn a_workflow_input_crosses_in_a_value_slot() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{\"n\":3}").await;
    let reply = world
        .call(
            "read_workflow_input",
            json!({"run": id_text(id), "expected": null, "form": "ANY"}),
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(slot_bytes(&answer, &values), b"{\"n\":3}");
    world.teardown().await;
}

#[tokio::test]
async fn a_workflow_published_value_crosses_in_a_value_slot_with_its_publish_count() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let _report = world.h.durable_turn_of("dur.w", publishes_one).await;
    let reply = world
        .call(
            "read_workflow_published",
            json!({"run": id_text(id), "expected": "dur.w", "form": "DURABLE_FUNCTION", "value": "status"}),
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(answer["kind"], "published");
    assert_eq!(slot_bytes(&answer["value"], &values), b"\"one\"");
    assert_eq!(answer["publish_count"], 1);
    world.teardown().await;
}

#[tokio::test]
async fn a_steps_page_crosses_its_steps_and_a_cursor_text_that_reads_the_next_page() {
    let world = WorkflowWorld::new().await;
    let id = world.ended_graph_run().await;
    let (first, _values) = answered(world.call("read_steps", page_of(id, 2, &json!(null))).await);
    let items = first["items"].as_array().expect("a list");
    assert_eq!(items.len(), 2, "{first}");
    assert_eq!(items[0]["step_seq"], 1);
    assert_eq!(items[0]["node_id"], "a");
    assert_eq!(items[0]["kind"], "TASK");
    assert_eq!(items[0]["state"], "SUCCEEDED");
    let cursor = first["next"].as_str().expect("a cursor text").to_owned();
    assert!(cursor.starts_with("pc_"), "{cursor}");
    let (second, _values) = answered(
        world
            .call("read_steps", page_of(id, 2, &json!(cursor)))
            .await,
    );
    let items = second["items"].as_array().expect("a list");
    assert_eq!(items.len(), 1, "{second}");
    assert_eq!(items[0]["node_id"], "c");
    assert_eq!(second["next"], Value::Null);
    world.teardown().await;
}

#[tokio::test]
async fn a_page_size_outside_one_to_the_page_maximum_is_a_count_out_of_range_of_page_size() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("wf.main", 1, b"{}").await;
    for (op, size) in [
        ("read_steps", 0),
        ("read_steps", 1_001),
        ("read_history", 0),
    ] {
        let reply = world.call(op, page_of(id, size, &json!(null))).await;
        let (code, field) = invalid_call_of(&refused(reply));
        assert_eq!(
            (code.as_str(), field.as_str()),
            ("COUNT_OUT_OF_RANGE", "page_size"),
            "{op} of {size}"
        );
    }
    world.teardown().await;
}

#[tokio::test]
async fn a_step_read_by_node_id_crosses_the_step_record_and_its_outcome_in_a_value_slot() {
    let world = WorkflowWorld::new().await;
    let id = world.ended_graph_run().await;
    let reply = world
        .call(
            "read_step",
            json!({
                "run": id_text(id),
                "expected": "wf.main", "form": "GRAPH",
                "step": {"kind": "node", "node": "a"},
                "definition": {"kind": "task", "name": "t.a"},
            }),
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(answer["node_id"], "a");
    assert_eq!(answer["state"], "SUCCEEDED");
    assert!(answer["task_run_id"].is_string(), "{answer}");
    assert_eq!(answer["outcome"]["kind"], "succeeded");
    assert_eq!(answer["outcome"]["value"]["kind"], "decoded");
    let output: Value =
        serde_json::from_slice(slot_bytes(&answer["outcome"]["value"]["value"], &values))
            .expect("the output is JSON");
    assert_eq!(output, json!({"a": 1}));
    world.teardown().await;
}

#[tokio::test]
async fn the_end_hooks_of_an_open_run_cross_as_subject_not_ended() {
    let world = WorkflowWorld::new().await;
    let id = world.h.start_graph("dur.w", 1, b"{}").await;
    let reply = world
        .call(
            "read_run_end_hooks",
            json!({"run": id_text(id), "expected": null, "form": "ANY"}),
        )
        .await;
    let (answer, _values) = answered(reply);
    assert_eq!(answer, json!({"kind": "subject_not_ended"}));
    world.teardown().await;
}

#[tokio::test]
async fn the_end_hooks_of_a_step_take_a_node_of_a_graph_and_refuse_a_node_of_a_durable_run() {
    let world = WorkflowWorld::new().await;
    let graph = world.ended_graph_run().await;
    let hooks = |run, step: Value| json!({"run": id_text(run), "expected": null, "form": "ANY", "step": step});
    let node = json!({"kind": "node", "node": "a"});
    let (answer, _values) = answered(
        world
            .call("read_step_end_hooks", hooks(graph, node.clone()))
            .await,
    );
    assert_eq!(answer, json!({"kind": "started", "runs": []}));
    let durable = world.h.start_graph("dur.w", 1, b"{}").await;
    let reply = world
        .call("read_step_end_hooks", hooks(durable, node))
        .await;
    let (code, field) = invalid_call_of(&refused(reply));
    assert_eq!(
        (code.as_str(), field.as_str()),
        ("NODE_ID_ON_DURABLE_FUNCTION_RUN", "step")
    );
    world.teardown().await;
}

#[tokio::test]
async fn a_history_page_crosses_the_events_of_the_run_in_order() {
    let world = WorkflowWorld::new().await;
    let id = world.ended_graph_run().await;
    let (answer, _values) = answered(
        world
            .call("read_history", page_of(id, 1_000, &json!(null)))
            .await,
    );
    let items = answer["items"].as_array().expect("a list");
    assert!(!items.is_empty(), "{answer}");
    let times: Vec<i64> = items
        .iter()
        .map(|event| {
            let notice = event["notice"].as_array().expect("an event document");
            assert!(notice[0].is_string(), "{event}");
            assert!(event["step_kind"].is_null() || event["step_kind"].is_string());
            event["at"].as_i64().expect("an instant in microseconds")
        })
        .collect();
    assert!(times.windows(2).all(|pair| pair[0] <= pair[1]), "{times:?}");
    assert_eq!(
        items[0]["notice"][1][1][0],
        json!("Started"),
        "the first event is the start: {}",
        items[0]
    );
    assert_eq!(answer["next"], Value::Null);
    world.teardown().await;
}

#[tokio::test]
async fn a_history_read_given_a_cursor_of_the_steps_is_a_cursor_of_another_list_of_after() {
    let world = WorkflowWorld::new().await;
    let id = world.ended_graph_run().await;
    let (steps, _values) = answered(world.call("read_steps", page_of(id, 1, &json!(null))).await);
    let cursor = steps["next"].clone();
    assert!(cursor.is_string(), "{steps}");
    let reply = world.call("read_history", page_of(id, 10, &cursor)).await;
    let (code, field) = invalid_call_of(&refused(reply));
    assert_eq!(
        (code.as_str(), field.as_str()),
        ("CURSOR_OF_ANOTHER_LIST", "after")
    );
    world.teardown().await;
}

/// The refusal that `read_step` and `read_step_end_hooks` answer for the step
/// address `step` of a graph run, as the code and the field.
async fn step_address_refusal(op: &str, step: Value) -> (String, String) {
    let world = WorkflowWorld::new().await;
    let id = world.ended_graph_run().await;
    let args = match op {
        "read_step" => json!({
            "run": id_text(id),
            "expected": "wf.main", "form": "GRAPH",
            "step": step,
            "definition": {"kind": "task", "name": "t.a"},
        }),
        _ => json!({"run": id_text(id), "expected": null, "form": "ANY", "step": step}),
    };
    let refusal = invalid_call_of(&refused(world.call(op, args).await));
    world.teardown().await;
    refusal
}

#[tokio::test]
async fn a_node_id_above_255_bytes_and_a_step_number_outside_1_to_32_bits_are_invalid_calls_on_each_step_read(
) {
    for op in ["read_step", "read_step_end_hooks"] {
        let long_node = json!({"kind": "node", "node": "n".repeat(256)});
        assert_eq!(
            step_address_refusal(op, long_node).await,
            ("TEXT_SIZE_OUT_OF_RANGE".to_owned(), "step".to_owned()),
            "{op}"
        );
        for number in [0, 2_147_483_648_i64] {
            let address = json!({"kind": "number", "number": number});
            assert_eq!(
                step_address_refusal(op, address).await,
                ("COUNT_OUT_OF_RANGE".to_owned(), "step".to_owned()),
                "{op} {number}"
            );
        }
    }
}

#[tokio::test]
async fn a_step_read_with_a_signal_is_refused_for_a_node_that_runs_a_task() {
    let world = WorkflowWorld::new().await;
    let id = world.ended_graph_run().await;
    let read = json!({
        "run": id_text(id),
        "expected": "wf.main", "form": "GRAPH",
        "step": {"kind": "node", "node": "a"},
        "definition": {"kind": "signal", "name": "t.a"},
    });
    let refusal = invalid_call_of(&refused(world.call("read_step", read).await));
    assert_eq!(
        refusal,
        ("STEP_OF_ANOTHER_DEFINITION".to_owned(), "step".to_owned())
    );
    world.teardown().await;
}

/// The arguments of each read and wait of the workflow run `run`, by a ref
/// that names no workflow and names the form `form`.
fn each_call_by_form(run: uuid::Uuid, form: &str) -> Vec<(&'static str, Value)> {
    let token = ChangeTokenText(ChangeToken::of_state_change_seq(run, 1).to_bytes().to_vec())
        .to_text()
        .expect("a token text");
    let page = json!({"size": 10, "after": null});
    let step = json!({"kind": "number", "number": 1});
    let definition = json!({"kind": "task", "name": "t.a"});
    let wait = json!(SHORT_WAIT_MICROS);
    let calls = vec![
        ("read_workflow_state", json!({})),
        ("read_workflow_input", json!({})),
        ("read_workflow_published", json!({"value": "status"})),
        ("read_steps", json!({"page": page})),
        ("read_step", json!({"step": step, "definition": definition})),
        ("read_run_end_hooks", json!({})),
        ("read_step_end_hooks", json!({"step": step})),
        ("read_history", json!({"page": page})),
        ("wait_workflow_run", json!({"max_wait": wait})),
        ("wait_change", json!({"max_wait": wait})),
        (
            "wait_change_after",
            json!({"after": token, "max_wait": wait}),
        ),
        (
            "wait_workflow_published",
            json!({"value": "status", "max_wait": wait}),
        ),
        (
            "wait_workflow_published_after",
            json!({"value": "status", "after": token, "max_wait": wait}),
        ),
    ];
    let of_ref = |mut args: Value| {
        args["run"] = json!(id_text(run));
        args["expected"] = Value::Null;
        args["form"] = json!(form);
        args
    };
    calls
        .into_iter()
        .map(|(op, args)| (op, of_ref(args)))
        .collect()
}

#[tokio::test]
async fn each_read_and_wait_by_a_ref_of_the_other_form_names_the_workflow_of_the_run() {
    let world = WorkflowWorld::new().await;
    let graph = world.ended_graph_run().await;
    let durable = world.h.start_graph("dur.w", 1, b"{}").await;
    for (run, workflow, other_form) in [
        (durable, "dur.w", "GRAPH"),
        (graph, "wf.main", "DURABLE_FUNCTION"),
    ] {
        for (op, args) in each_call_by_form(run, other_form) {
            let record = refused(world.call(op, args).await);
            assert_eq!(record["class"], "RunOfAnotherDefinition", "{op}: {record}");
            assert_eq!(record["found"]["name"], workflow, "{op}: {record}");
        }
    }
    world.teardown().await;
}

#[tokio::test]
async fn a_read_and_a_wait_by_a_ref_of_the_right_form_answer() {
    let world = WorkflowWorld::new().await;
    let graph = world.ended_graph_run().await;
    let durable = world.h.start_graph("dur.w", 1, b"{}").await;
    for (run, form) in [(durable, "DURABLE_FUNCTION"), (graph, "GRAPH")] {
        for (op, args) in each_call_by_form(run, form) {
            if !matches!(
                op,
                "read_workflow_state" | "wait_workflow_run" | "wait_change"
            ) {
                continue;
            }
            let (answer, _values) = answered(world.call(op, args).await);
            assert!(answer.is_object(), "{op}: {answer}");
        }
    }
    world.teardown().await;
}
