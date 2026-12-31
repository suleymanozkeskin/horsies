//! What the close of a client does with a send that runs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use crate::client::operation_tests::wire_sends_test_support as wire;
use perennial_core_operations::operations::wire::WireReply;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// Longer than a close with no write takes, and far below the bound of its wait for a write.
const HELD: Duration = Duration::from_secs(2);

/// How long the test waits for a state that is due at once.
const BOUND: Duration = Duration::from_secs(20);

/// Waits until a statement of another session waits for the lock of the test.
async fn until_a_statement_waits(holder: &tokio_postgres::Client) {
    tokio::time::timeout(BOUND, async {
        loop {
            let row = holder
                .query_one(
                    "SELECT count(*) FROM pg_locks l \
                     WHERE NOT l.granted AND pg_backend_pid() = ANY(pg_blocking_pids(l.pid))",
                    &[],
                )
                .await
                .expect("read the waiting locks");
            if row.get::<_, i64>(0) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the send waits for the lock of the test");
}

/// A send whose statement runs in the database: the close returns after its end, and the send
/// gets its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_close_of_a_client_waits_for_a_send_that_runs() {
    let fx = TaskSendFixture::new().await;
    let client = Arc::new(wire::client_on(fx.pool.url()));
    let send = |client: Arc<crate::client::ClientCore>| async move {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
        });
        wire::call(&client, "send_task", args, b"1").await
    };
    assert!(matches!(
        send(Arc::clone(&client)).await,
        WireReply::Answered { .. }
    ));
    let (holder, connection) = tokio_postgres::connect(fx.pool.url(), tokio_postgres::NoTls)
        .await
        .expect("connect the holder of the lock");
    let _driver = tokio::spawn(connection);
    holder
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_attempt_queue IN EXCLUSIVE MODE")
        .await
        .expect("hold the queue");
    let running = tokio::spawn(send(Arc::clone(&client)));
    until_a_statement_waits(&holder).await;

    let closing = tokio::spawn({
        let client = Arc::clone(&client);
        async move { client.close().await }
    });
    tokio::time::sleep(HELD).await;
    let closed_first = closing.is_finished();
    holder
        .batch_execute("COMMIT")
        .await
        .expect("let the send go on");
    let outcome = tokio::time::timeout(BOUND, closing)
        .await
        .expect("the close ends")
        .expect("the close does not panic");
    let answer = tokio::time::timeout(BOUND, running)
        .await
        .expect("the send ends");
    let answered = match &answer {
        Ok(WireReply::Answered { .. }) => "answered".to_owned(),
        Ok(WireReply::Refused { meta }) => format!("refused {}", String::from_utf8_lossy(meta)),
        Err(defect) => format!("a defect {defect}"),
    };
    let owed: i64 = holder
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox",
            &[],
        )
        .await
        .expect("count the owed notices")
        .get(0);
    eprintln!("CLOSE closed_first={closed_first} outcome={outcome:?} send={answered} owed={owed}");
    assert!(!closed_first, "the close returned while a send ran");
    assert_eq!(answered, "answered");
    assert_eq!(
        owed, 0,
        "the notice of the send went out before the pools closed"
    );
}
