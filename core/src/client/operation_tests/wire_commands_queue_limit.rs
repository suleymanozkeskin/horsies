//! The queue and run limit operations through `run_wire`, and the clock that
//! a build mints the command id from.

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
use uuid::Uuid;

use crate::client::operation_tests::wire_commands_test_support::{
    call, client_on, invalid_call_of, REASON,
};
use crate::client::operation_tests::wire_support::{answered, refused, WireFixture};
use perennial_core_model::core::defaults::RUN_LIMIT_MAXIMUM;
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_operations::operations::commands::test_kit::sweep_operator_commands;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::uuid7_birth_at;
use perennial_core_store::test_support::sql;

/// Sends `count` runs of `wait_whole_task` to the limit `wait_whole` (two
/// places) and gives their ids in send order.
async fn send_to_the_whole_limit(fixture: &WireFixture, count: usize) -> Vec<Uuid> {
    let mut sent = Vec::new();
    for index in 0..count {
        let mut item = TaskSendItem::new(
            "wait_whole_task",
            fixture.fx.period_14d_class,
            format!(r#"{{"i":{index}}}"#).into_bytes(),
        );
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let answer = send_task(
            &fixture.fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send");
        match answer.item {
            SendItemOutcome::Sent { task_run_id, .. } => sent.push(task_run_id),
            other => panic!("expected Sent, got {other:?}"),
        }
    }
    sent
}

fn limit_runs(key: &Value, page_size: i64, after: &Value) -> Value {
    json!({"name": "wait_whole", "key": key, "role": null, "page_size": page_size, "after": after})
}

#[tokio::test]
async fn the_state_of_a_queue_counts_its_waiting_attempts_as_decimal_text() {
    let fixture = WireFixture::new().await;
    fixture.send_task_run("plain_task", b"{}").await;
    let (state, _) = answered(
        fixture
            .call("read_queue_state", json!({"name": "default"}), &[])
            .await,
    );
    assert_eq!(
        state,
        json!({"state": {"code": "CLAIMING"}, "waiting": "1", "claimed": "0"})
    );
}

#[tokio::test]
async fn a_pause_and_a_resume_of_a_queue_answer_and_the_state_reads_the_time_of_the_pause() {
    let fixture = WireFixture::new().await;
    let args = json!({"name": "default", "reason": REASON});
    let (paused, _) = answered(fixture.call("pause_queue", args.clone(), &[]).await);
    assert_eq!(paused["effect"], "APPLIED");
    let (state, _) = answered(
        fixture
            .call("read_queue_state", json!({"name": "default"}), &[])
            .await,
    );
    assert_eq!(state["state"]["code"], "PAUSED");
    assert_eq!(state["state"]["paused_at"], paused["applied_at"]);
    let (resumed, _) = answered(fixture.call("resume_queue", args, &[]).await);
    assert_eq!(resumed["effect"], "APPLIED");
}

#[tokio::test]
async fn an_empty_queue_name_is_refused_with_name_invalid_on_the_argument_name() {
    let fixture = WireFixture::new().await;
    let record = refused(
        fixture
            .call("pause_queue", json!({"name": "", "reason": REASON}), &[])
            .await,
    );
    assert_eq!(invalid_call_of(&record), ("NAME_INVALID", "name"));
}

#[tokio::test]
async fn a_set_max_open_answers_the_new_bound_and_the_holders_above_it() {
    let fixture = WireFixture::new().await;
    send_to_the_whole_limit(&fixture, 2).await;
    let args = json!({"name": "wait_whole", "max_open": 1, "reason": REASON});
    let (changed, _) = answered(fixture.call("set_max_open", args, &[]).await);
    assert_eq!(changed["max_open"], 1);
    assert_eq!(changed["holders_above"], "1");
    assert_eq!(changed["effect"], "APPLIED");
}

#[tokio::test]
async fn a_max_open_of_zero_or_above_the_maximum_is_refused_on_the_argument_max_open() {
    let fixture = WireFixture::new().await;
    let above = i64::from(RUN_LIMIT_MAXIMUM) + 1;
    for max_open in [0, above, -1, i64::from(u32::MAX) + 1] {
        let args = json!({"name": "wait_whole", "max_open": max_open, "reason": REASON});
        let record = refused(fixture.call("set_max_open", args, &[]).await);
        assert_eq!(invalid_call_of(&record), ("COUNT_OUT_OF_RANGE", "max_open"));
    }
}

#[tokio::test]
async fn the_state_of_a_run_limit_answers_its_live_bound_and_what_a_full_key_does() {
    let fixture = WireFixture::new().await;
    let (state, _) = answered(
        fixture
            .call("read_limit_state", json!({"name": "refuse_whole"}), &[])
            .await,
    );
    assert_eq!(
        state,
        json!({"max_open": 1, "initial_max_open": 1, "when_full": "REFUSE"})
    );
}

#[tokio::test]
async fn the_runs_under_a_limit_page_by_the_cursor_text_with_each_summary_and_standing() {
    let fixture = WireFixture::new().await;
    let sent = send_to_the_whole_limit(&fixture, 3).await;
    let every_key = json!({"kind": "every_key"});
    let (first, _) = answered(
        fixture
            .call(
                "list_limit_runs",
                limit_runs(&every_key, 2, &Value::Null),
                &[],
            )
            .await,
    );
    let runs = first["runs"].as_array().expect("a list");
    assert_eq!(runs.len(), 2);
    assert_eq!(
        runs[0]["summary"]["run"],
        json!({"kind": "task", "id": sent[0].to_string()})
    );
    assert_eq!(runs[0]["summary"]["name"], "wait_whole_task");
    assert_eq!(runs[0]["summary"]["state"]["kind"], "task");
    assert_eq!(runs[0]["standing"]["kind"], "holds_place");
    assert!(first["position"].is_string(), "{first}");
    let cursor = first["next"].clone();
    assert!(cursor.is_string(), "{first}");
    let (second, _) = answered(
        fixture
            .call("list_limit_runs", limit_runs(&every_key, 2, &cursor), &[])
            .await,
    );
    let runs = second["runs"].as_array().expect("a list");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["summary"]["run"]["id"], sent[2].to_string());
    assert_eq!(runs[0]["standing"]["kind"], "waits_for_place");
    assert_eq!(second["next"], Value::Null);
}

#[tokio::test]
async fn a_limit_key_value_is_read_from_its_slot_as_a_user_value() {
    let fixture = WireFixture::new().await;
    let key = json!({"kind": "input_value", "value": {"offset": 0, "length": 4}});
    let mut args = limit_runs(&key, 10, &Value::Null);
    args["name"] = json!("wait_per_field");
    let (page, _) = answered(
        fixture
            .call("list_limit_runs", args.clone(), b"\"t1\"")
            .await,
    );
    assert_eq!(page["runs"], json!([]));
    let record = refused(fixture.call("list_limit_runs", args, b"[12]").await);
    assert_eq!(invalid_call_of(&record), ("INPUT_REFUSED", "key"));
    let record = refused(
        fixture
            .call(
                "list_limit_runs",
                limit_runs(&key, 10, &Value::Null),
                b"\"t1\"",
            )
            .await,
    );
    assert_eq!(
        invalid_call_of(&record),
        ("RUN_LIMIT_HAS_NO_KEY_FIELD", "key")
    );
}

#[tokio::test]
async fn a_client_on_the_database_clock_mints_its_command_ids_at_the_database_time() {
    let fixture = WireFixture::new().await;
    let ahead = fixture.fx.advance_clock(Duration::from_secs(86_400)).await;
    let client = client_on(fixture.fx.pool.url(), IdClock::DatabaseClock);
    let args = json!({"name": "default", "reason": REASON});
    let (paused, _) = answered(call(&client, "pause_queue", args, &[]).await);
    assert_eq!(paused["effect"], "APPLIED");
    let command_id: Uuid = sql::query_scalar(
        "SELECT command_id FROM perennial.perennial_operator_commands WHERE kind = 17",
    )
    .fetch_one(&fixture.fx.pool)
    .await
    .expect("the pause is recorded");
    let minted_at = uuid7_birth_at(command_id).expect("a UUIDv7");
    assert!(
        minted_at >= ahead - chrono::Duration::seconds(5),
        "minted at {minted_at}, the database clock is at {ahead}"
    );
}

#[tokio::test]
async fn a_first_command_from_a_clock_behind_the_swept_records_is_refused_for_its_clock() {
    let fixture = WireFixture::new().await;
    sweep_operator_commands(fixture.fx.pool.url()).await;
    let args = json!({"name": "default", "reason": REASON});
    let raised = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(fixture.call(
        "pause_queue",
        args,
        &[],
    )))
    .await;
    let reply = match raised {
        Ok(reply) => reply,
        Err(payload) => {
            let defect = perennial_core_model::refusal::defect_of_panic(
                payload,
                perennial_core_model::refusal::DefectSubject::Component(
                    perennial_core_model::refusal::CoreComponent::Dispatch,
                ),
            );
            panic!("the call raised a defect: {defect}");
        }
    };
    let record = refused(reply);
    assert_eq!(record["class"], "Deploy", "{record}");
    assert_eq!(record["code"], "CLIENT_CLOCK_SKEW_TOO_LARGE", "{record}");
}
