//! The reads and the waits of a task run through `run_wire`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;

use crate::client::operation_tests::wire_reads_support::{
    begin_attempt, end_completed, id_text, invalid_call_of, publish, register_progress,
    write_chunk, LONG_WAIT_MICROS, SHORT_WAIT_MICROS,
};
use crate::client::operation_tests::wire_support::{answered, refused, slot_bytes, WireFixture};
use perennial_core_model::core::id_texts::PageCursorText;

#[tokio::test]
async fn a_task_state_crosses_as_the_run_record_and_its_live_attempt() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let reply = fixture
        .call(
            "read_task_state",
            json!({"run": id_text(run.uuid()), "expected": "plain_task"}),
            &[],
        )
        .await;
    let (answer, _values) = answered(reply);
    assert_eq!(answer["run"]["task_run_id"], id_text(run.uuid()));
    assert_eq!(answer["run"]["task_name"], "plain_task");
    assert_eq!(answer["run"]["origin"], json!({"kind": "sent_by_caller"}));
    assert_eq!(answer["run"]["invocation"], "QUEUED");
    assert!(answer["run"]["sent_at"].is_i64(), "{answer}");
    assert_eq!(answer["state"]["kind"], "live");
    assert_eq!(answer["state"]["facts"]["state_code"], "WAITING");
    assert_eq!(answer["limit_place"], "NO_RUN_LIMIT");
}

#[tokio::test]
async fn a_task_state_of_a_ref_of_another_task_is_refused_with_the_name_found() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let reply = fixture
        .call(
            "read_task_state",
            json!({"run": id_text(run.uuid()), "expected": "another_task"}),
            &[],
        )
        .await;
    let record = refused(reply);
    assert_eq!(record["class"], "RunOfAnotherDefinition");
    assert_eq!(record["found"]["name"], "plain_task");
}

#[tokio::test]
async fn the_attempts_of_a_task_run_cross_in_order_with_the_status_of_each() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let reply = fixture
        .call(
            "read_attempts",
            json!({"run": id_text(run.uuid()), "expected": null}),
            &[],
        )
        .await;
    let (answer, _values) = answered(reply);
    assert_eq!(answer["task_run_id"], id_text(run.uuid()));
    let attempts = answer["attempts"].as_array().expect("a list");
    assert!(
        attempts.is_empty(),
        "a waiting attempt that no worker claimed is no entry: {answer}"
    );
}

#[tokio::test]
async fn a_task_published_value_crosses_in_a_value_slot_with_its_publish_count() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let value_name_id = register_progress(&fixture.fx).await;
    let generation = begin_attempt(&fixture.fx, run).await;
    publish(&fixture.fx, (run, generation), value_name_id, b"{\"p\":1}").await;
    let reply = fixture
        .call(
            "read_task_published",
            json!({"run": id_text(run.uuid()), "expected": null, "value": "progress"}),
            &[],
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(answer["kind"], "published");
    assert_eq!(slot_bytes(&answer["value"], &values), b"{\"p\":1}");
    assert_eq!(answer["publish_count"], 1);
}

#[tokio::test]
async fn a_published_read_of_a_name_the_task_does_not_declare_names_the_argument_published() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let reply = fixture
        .call(
            "read_task_published",
            json!({"run": id_text(run.uuid()), "expected": null, "value": "undeclared"}),
            &[],
        )
        .await;
    let (code, field) = invalid_call_of(&refused(reply));
    assert_eq!(
        (code.as_str(), field.as_str()),
        ("PUBLISHED_VALUE_NOT_DECLARED", "published")
    );
}

#[tokio::test]
async fn a_task_wait_ends_at_its_bound_with_the_state_of_the_open_run() {
    let fixture = WireFixture::new().await;
    fixture.connect().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let reply = fixture
        .call(
            "wait_task_run",
            json!({"run": id_text(run.uuid()), "expected": null, "max_wait": SHORT_WAIT_MICROS}),
            &[],
        )
        .await;
    let (answer, _values) = answered(reply);
    assert_eq!(
        answer,
        json!({"kind": "timed_out", "last_state": "WAITING"})
    );
}

#[tokio::test]
async fn a_task_wait_of_an_ended_run_crosses_the_end_record_and_its_result_in_a_value_slot() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let generation = begin_attempt(&fixture.fx, run).await;
    end_completed(&fixture.fx, run, generation).await;
    let reply = fixture
        .call(
            "wait_task_run",
            json!({"run": id_text(run.uuid()), "expected": null, "max_wait": LONG_WAIT_MICROS}),
            &[],
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(answer["kind"], "ended");
    let end = &answer["end"];
    assert_eq!(end["outcome"], "COMPLETED");
    assert_eq!(end["ended_by"], "WORKER");
    assert_eq!(end["final_attempt"], 1);
    assert_eq!(end["result"]["kind"], "decoded");
    assert_eq!(slot_bytes(&end["result"]["value"], &values), b"{}");
}

#[tokio::test]
async fn a_task_published_wait_crosses_the_value_and_a_token_that_the_next_wait_passes() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let value_name_id = register_progress(&fixture.fx).await;
    let generation = begin_attempt(&fixture.fx, run).await;
    publish(&fixture.fx, (run, generation), value_name_id, b"7").await;
    let wait = |after: serde_json::Value, max_wait: i64| {
        let mut args = json!({
            "run": id_text(run.uuid()),
            "expected": null,
            "value": "progress",
            "max_wait": max_wait,
        });
        if !after.is_null() {
            args["after"] = after;
        }
        args
    };
    let first = fixture
        .call(
            "wait_task_published",
            wait(json!(null), LONG_WAIT_MICROS),
            &[],
        )
        .await;
    let (answer, values) = answered(first);
    assert_eq!(answer["kind"], "published");
    assert_eq!(slot_bytes(&answer["value"], &values), b"7");
    assert_eq!(answer["skipped"], 0);
    let token = answer["token"].as_str().expect("a token text").to_owned();
    assert!(token.starts_with("ct_"), "{token}");
    let second = fixture
        .call(
            "wait_task_published_after",
            wait(json!(token), SHORT_WAIT_MICROS),
            &[],
        )
        .await;
    let (answer, _values) = answered(second);
    assert_eq!(
        answer,
        json!({"kind": "timed_out", "last_state": "RUNNING"})
    );
    end_completed(&fixture.fx, run, generation).await;
    let after_the_end = fixture
        .call(
            "wait_task_published_after",
            wait(json!(token), LONG_WAIT_MICROS),
            &[],
        )
        .await;
    let (answer, _values) = answered(after_the_end);
    assert_eq!(
        answer,
        json!({"kind": "no_more_values", "end": "COMPLETED"})
    );
}

#[tokio::test]
async fn a_published_wait_given_a_cursor_text_as_its_token_is_a_text_of_another_kind_of_after() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let cursor = PageCursorText(vec![1, 6, 0, 0, 0, 0, 0, 0, 0, 1])
        .to_text()
        .expect("a cursor text");
    let reply = fixture
        .call(
            "wait_task_published_after",
            json!({
                "run": id_text(run.uuid()),
                "expected": null,
                "value": "progress",
                "after": cursor,
                "max_wait": LONG_WAIT_MICROS,
            }),
            &[],
        )
        .await;
    let (code, field) = invalid_call_of(&refused(reply));
    assert_eq!(
        (code.as_str(), field.as_str()),
        ("TEXT_OF_ANOTHER_KIND", "after")
    );
}

#[tokio::test]
async fn an_output_wait_crosses_each_chunk_as_raw_bytes_that_are_not_json() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let generation = begin_attempt(&fixture.fx, run).await;
    let chunk: &[u8] = &[0xff, 0x00, 0xfe, b'{'];
    write_chunk(&fixture.fx, (run, generation), 1, chunk).await;
    let reply = fixture
        .call(
            "wait_output",
            json!({"run": id_text(run.uuid()), "expected": null, "after": null, "max_wait": LONG_WAIT_MICROS}),
            &[],
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(answer["kind"], "chunks");
    let chunks = answer["chunks"].as_array().expect("a list");
    assert_eq!(chunks.len(), 1, "{answer}");
    assert_eq!(chunks[0]["seq"], 1);
    assert_eq!(chunks[0]["kind"], "CHUNK");
    assert_eq!(chunks[0]["data"]["kind"], "decoded");
    assert_eq!(slot_bytes(&chunks[0]["data"]["bytes"], &values), chunk);
}

#[tokio::test]
async fn an_output_wait_from_a_negative_position_is_a_count_out_of_range_of_after() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let reply = fixture
        .call(
            "wait_output",
            json!({"run": id_text(run.uuid()), "expected": null, "after": {"attempt": 1, "number": -1}, "max_wait": LONG_WAIT_MICROS}),
            &[],
        )
        .await;
    let (code, field) = invalid_call_of(&refused(reply));
    assert_eq!(
        (code.as_str(), field.as_str()),
        ("COUNT_OUT_OF_RANGE", "after")
    );
}
