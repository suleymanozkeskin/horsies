//! A run limit keyed by an input field on a live v0.9 worker: a sent run and a durable step of one key value share the
//! one place of the key, `limits.list_runs` by the key value finds both, and the step starts when the holder ends.
//! Before, a durable step hashed the text of the key under the field name "key": it took a key of its own, ran beside
//! the holder, and the list by key did not see it.

use std::time::Duration;

use perennial::{CancelScope, DurableFunction, LimitKey, LimitRole, PageRequest, RunId, Task};
use perennial_test_support::poll;
use perennial_test_worker::harness::{Must, Suite, succeeded, wait_running};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::limits::{KeyedInput, KeyedStepFlow, KeyedWork, TENANT_LIMIT};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(60);
const KEY: &str = "acme";
/// Every run of the key fits one page: the test makes two.
const PAGE_SIZE: u32 = 10;

fn input(reference: &str, hold: bool) -> KeyedInput {
    KeyedInput {
        tenant: KEY.to_owned(),
        reference: reference.to_owned(),
        hold,
    }
}

/// The runs that hold or wait for a place of `KEY`, in list order, as text.
async fn runs_at(suite: &Suite, role: LimitRole) -> Vec<String> {
    let page = suite
        .app
        .limits()
        .list_runs(
            TENANT_LIMIT.name(),
            LimitKey::Text(KEY),
            Some(role),
            PageRequest::first(PAGE_SIZE),
        )
        .await
        .must("list the runs of the key");
    page.items
        .iter()
        .map(|item| item.run_id().to_string())
        .collect()
}

/// The limit keys that the task runs of [`KeyedWork`] store, one row per run.
async fn stored_keys(suite: &Suite) -> Vec<String> {
    let client = suite.client().await;
    client
        .query(
            "SELECT t.limit_key_digest::text FROM perennial.perennial_task_runs t \
             JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id \
             WHERE n.name = $1",
            &[&KeyedWork::NAME],
        )
        .await
        .expect("read the task runs")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
#[serial]
async fn a_sent_run_and_a_durable_step_of_one_key_share_its_place_and_the_list_by_key_finds_both() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    let sent = suite
        .app
        .send(KeyedWork::call(input("sent", true)))
        .await
        .must("send the holder");
    wait_running(&suite.app, &sent.run, RESULT_WAIT).await;
    let sent_id = RunId::Task(sent.run.id().clone()).to_string();
    assert_eq!(
        runs_at(&suite, LimitRole::HoldsPlace).await,
        vec![sent_id.clone()]
    );

    let flow = suite
        .app
        .start(KeyedStepFlow::call(input("step", false)))
        .await
        .must("start the durable step");
    let waiting = poll::poll_until(
        RESULT_WAIT,
        "the durable step waits for the place of the key",
        async || {
            let found = runs_at(&suite, LimitRole::WaitsForPlace).await;
            (found.len() == 1).then_some(found)
        },
    )
    .await;
    let step_id = waiting[0].clone();
    assert_ne!(step_id, sent_id);
    assert_eq!(
        runs_at(&suite, LimitRole::HoldsPlace).await,
        vec![sent_id.clone()]
    );
    let keys = stored_keys(&suite).await;
    assert_eq!(keys.len(), 2, "the sent run and the step");
    assert_eq!(keys[0], keys[1], "one key value, one stored key");

    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "free the place")
        .await
        .must("cancel the holder");
    assert_eq!(succeeded(&suite.app, &flow.run, RESULT_WAIT).await, "step");
    poll::poll_until(
        RESULT_WAIT,
        "the key is free after its last run ended",
        async || {
            runs_at(&suite, LimitRole::HoldsPlace)
                .await
                .is_empty()
                .then_some(())
        },
    )
    .await;
}
