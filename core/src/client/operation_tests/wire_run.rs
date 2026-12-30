//! The steps of a call of the app before its first try: a passing fault of
//! the connect or of the build is tried again inside `give_up_after`, for a
//! wire call and for a typed call, and a call that needs no schema answers on
//! a database that was never installed.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;

use crate::client::operation_tests::wire_sends_test_support::{
    call, call_giving_up_soon, client_on, run_of, task, task_item, whole,
};
use crate::client::operation_tests::wire_support::{
    answered, connect, refused, unreachable_client,
};
use crate::client::ClientCore;
use perennial_core_model::refusal::{RefusalCode, RegisteredName};
use perennial_core_operations::client_calls::call_form::CallForm;
use perennial_core_operations::client_calls::give_up::{CallGiveUp, GiveUpAfter};
use perennial_core_operations::operations::commands::queues::ReadQueueState;
use perennial_core_operations::operations::wire::families::commands::NameArgs;
use perennial_core_store::test_support::fault_proxy::TaskFaultProxy;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;

/// The longest wait for the first fault of a call: less than the
/// `give_up_after` of the test clients, so the call has time left after it.
const FIRST_FAULT_BOUND: Duration = Duration::from_secs(3);

/// Lets connections through `proxy` again when a call of `client` met its first
/// passing fault. Panics when it met none within [`FIRST_FAULT_BOUND`].
async fn restore_after_the_first_fault(proxy: &TaskFaultProxy, client: &ClientCore) {
    let met_a_fault = async {
        while client.repair_counts().transient_retried == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(FIRST_FAULT_BOUND, met_a_fault)
        .await
        .expect("a try of the call meets the cut");
    proxy.restore_connections();
}

#[tokio::test]
async fn a_wire_call_to_a_database_that_does_not_answer_connects_again_until_it_gives_up() {
    let client = unreachable_client();
    let input = b"{}";
    let args = json!({ "task": task("plain_task"), "item": task_item(whole(input)) });

    let record = refused(call_giving_up_soon(&client, "send_task", args, input).await);

    assert_eq!(record["code"], "DATABASE_UNREACHABLE", "{record}");
    let counts = client.repair_counts();
    assert!(counts.transient_retried >= 1, "{counts:?}");
    assert_eq!(counts.gave_up_nothing_written, 1, "{counts:?}");
}

#[tokio::test]
async fn a_typed_call_to_a_database_that_does_not_answer_connects_again_until_it_gives_up() {
    let client = unreachable_client();
    let request = NameArgs {
        name: RegisteredName::new("default".to_owned()).expect("a short name"),
    };

    let refused = client
        .run_request::<ReadQueueState>(
            request,
            CallForm::Async,
            CallGiveUp::Own(GiveUpAfter::from_micros(300_000)),
        )
        .await
        .expect_err("no server answers");

    assert_eq!(refused.code(), RefusalCode::DatabaseUnreachable);
    let counts = client.repair_counts();
    assert!(counts.transient_retried >= 1, "{counts:?}");
    assert_eq!(counts.gave_up_nothing_written, 1, "{counts:?}");
}

/// A send reads the registered names of its task before its first try. The
/// first read meets a connection that the server closed.
#[tokio::test]
async fn a_send_whose_build_meets_a_passing_fault_is_built_again_and_writes_one_run() {
    let fixture = TaskSendFixture::new().await;
    let proxy = TaskFaultProxy::start_for_url(fixture.pool.url()).await;
    let client = client_on(&proxy.proxy_url_for(fixture.pool.url()));
    connect(&client).await;
    let input = b"{\"n\":7}";
    let args = json!({ "task": task("plain_task"), "item": task_item(whole(input)) });

    proxy.cut_connections();
    let (reply, ()) = tokio::join!(
        call(&client, "send_task", args, input),
        restore_after_the_first_fault(&proxy, &client),
    );

    let (answer, _) = answered(reply);
    assert_eq!(answer["item"]["kind"], "sent", "{answer}");
    let runs: Vec<uuid::Uuid> = sql::query_scalar("SELECT id FROM perennial.perennial_task_runs")
        .fetch_all(&fixture.pool)
        .await
        .expect("read the task runs");
    assert_eq!(runs, [run_of(&answer["item"])]);
}

#[tokio::test]
async fn a_replay_test_on_a_database_that_was_never_installed_answers_a_report_of_no_run() {
    let database = TestDatabase::create_empty().await;
    let client = client_on(database.url());

    let reply = call(&client, "replay_test", json!({ "max_runs": 10 }), &[]).await;

    let (report, _) = answered(reply);
    assert_eq!(
        report,
        json!({ "tested": 0, "not_tested": 0, "groups": [], "could_not_test": [] })
    );
    let args = json!({ "name": "default" });
    let record = refused(call(&client, "read_queue_state", args, &[]).await);
    assert_eq!(record["code"], "DATABASE_SCHEMA_OBJECT_MISSING", "{record}");
    let _closed = client.close().await;
    database.drop().await;
}
