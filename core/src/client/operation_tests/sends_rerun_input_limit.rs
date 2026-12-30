//! Tests of the size of the input that a rerun takes from its source. The
//! registered `stored_value_limit` decides it in each form of the call: the
//! call of an app, and in the caller's transaction the unkeyed call, which is
//! written there, and the keyed call, which is held.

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

use crate::client::operation_tests::wire_sends_test_support::{call, call_in, client_on, key};
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    harness, DURABLE,
};
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_operations::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_operations::operations::wire::WireReply;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::test_support::failed_run::failed_run_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};

const MEBIBYTE: usize = 1_048_576;

/// Bytes of the input of the source: above the default limit of 8 MiB.
const INPUT_BYTES: usize = 9 * MEBIBYTE;

/// Registers `bytes` as the stored value limit of the database at `url`.
async fn register_limit(url: &str, bytes: usize) {
    let bytes = i64::try_from(bytes).expect("a limit fits bigint");
    let client = perennial_core_store::test_support::connect(url).await;
    let changed = client
        .execute(
            "UPDATE perennial.perennial_cluster_settings SET stored_value_limit = $1",
            &[&bytes],
        )
        .await
        .expect("register the limit");
    assert_eq!(changed, 1, "one row of cluster settings");
}

/// A JSON text of [`INPUT_BYTES`] letters.
fn large_input() -> Vec<u8> {
    let mut json = vec![b'"'];
    json.resize(INPUT_BYTES, b'a');
    json.push(b'"');
    json
}

/// The replies of the three forms of the rerun `op` of `source`: from the app,
/// unkeyed in the caller's transaction, and keyed there. A refused call leaves
/// the caller's transaction to its rollback.
async fn every_form(url: &str, op: &str, source: Uuid) -> Vec<WireReply> {
    let client = client_on(url);
    let request =
        |once: Value| json!({ "source": source.to_string(), "reason": "again", "key": once });
    let mut replies = vec![call(&client, op, request(Value::Null), &[]).await];
    for once in [Value::Null, key("large input")] {
        let args = json!({ "database": { "kind": "engine" }, "call": request(once) });
        let mut caller = TestCallerTransaction::begin(url).await;
        let in_caller = format!("{op}_in_caller");
        let reply = call_in(&client, &in_caller, args, &[], &mut caller).await;
        match &reply {
            WireReply::Answered { .. } => caller.commit().await,
            WireReply::Refused { .. } => caller.rollback().await,
        }
        replies.push(reply);
    }
    replies
}

fn text_of(reply: &WireReply) -> String {
    match reply {
        WireReply::Answered { meta, .. } | WireReply::Refused { meta } => {
            String::from_utf8_lossy(meta).into_owned()
        }
    }
}

/// Each form of the rerun `op` of `source` takes the input under a registered
/// limit of 16 MiB, and refuses it under one of 4 MiB with that limit in the
/// text of the refusal.
async fn assert_the_registered_limit_decides(url: &str, op: &str, source: Uuid) {
    for reply in every_form(url, op, source).await {
        assert!(
            matches!(reply, WireReply::Answered { .. }),
            "{op} of an input below the registered limit: {}",
            text_of(&reply)
        );
    }
    register_limit(url, 4 * MEBIBYTE).await;
    for reply in every_form(url, op, source).await {
        let text = text_of(&reply);
        assert!(
            matches!(reply, WireReply::Refused { .. })
                && text.contains("VALUE_OVER_REGISTERED_LIMIT")
                && text.contains("4194304"),
            "{op} of an input above the registered limit: {text}"
        );
    }
}

#[tokio::test]
async fn the_registered_limit_decides_the_input_size_of_a_task_rerun_in_each_form() {
    let fixture = TaskSendFixture::new().await;
    let url = fixture.pool.url();
    register_limit(url, 16 * MEBIBYTE).await;
    let item = TaskSendItem::new("plain_task", fixture.period_14d_class, large_input());
    let source = failed_run_of(&fixture, &item).await;
    assert_the_registered_limit_decides(url, "rerun_task_run", source).await;
}

/// A failed durable run with the input [`large_input`].
async fn failed_large_run(h: &GraphTestHarness) -> Uuid {
    let item = WorkflowStartItem::new(DURABLE, Some(1), h.workflow_class_id, large_input());
    let config =
        PrepareWorkflowStartConfig::default().with_stored_value_limit(STORED_VALUE_MAXIMUM);
    let prepared = prepare_workflow_start(&item, &config).expect("a valid start");
    let _started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("the source starts");
    let report = h
        .durable_turn_of(DURABLE, |_ctx| {
            Box::pin(async {
                Ok(DurableBodyResult::Failed {
                    error_code: "USER_ERR".to_owned(),
                    error_message: None,
                    error_data: None,
                })
            })
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Failed { .. }),
        "got {:?}",
        report.outcome
    );
    prepared.workflow_run_id
}

#[tokio::test]
async fn the_registered_limit_decides_the_input_size_of_a_workflow_rerun_in_each_form() {
    let h = harness().await;
    register_limit(h.db.url(), 16 * MEBIBYTE).await;
    let source = failed_large_run(&h).await;
    assert_the_registered_limit_decides(h.db.url(), "rerun_workflow_run", source).await;
    h.teardown().await;
}
