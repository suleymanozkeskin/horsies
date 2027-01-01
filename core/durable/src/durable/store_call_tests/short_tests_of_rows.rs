//! The rows that the engine writes most pass a short test of their table (`COMMON_ROWS` of
//! `tools/row-rules/generate.py`): the row rule function returns after it and does not read
//! every rule. A row that fails it is as right, and it costs the server more at each write.

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use crate::durable::claim_fence_tests::database_target;
use crate::durable::end_statement_tests::turn;
use crate::durable::tests::DurableFixture;
use crate::durable::{DatabaseStepConfig, DurableBodyResult, InlineStepConfig};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, BeginAttemptItem, ClaimAttemptsRequest, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::schema_rules::short_test_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

const LOG: StatementLog = StatementLog::Off;
/// The kinds of the task runs, as their short tests name them.
const RUN_OF_A_SEND: &str = "the task run of a send of an app with no run limit";
const RUN_OF_A_STEP: &str = "the task run of a workflow step with no run limit";
/// The owners of the queue entries, as the short tests of the entries name them.
const SEND: &str = "a send of an app";
const STEP: &str = "a workflow step";

/// Checks that the row of `table` with `id` in `id_column` passes the short test for `kind`.
async fn assert_passes(client: &Client, (table, id_column): (&str, &str), id: Uuid, kind: &str) {
    let short_test = short_test_of(client, table, kind).await;
    let passes: Option<bool> = client
        .query_one(
            &format!("SELECT {short_test} FROM perennial.{table} WHERE {id_column} = $1"),
            &[&id],
        )
        .await
        .unwrap_or_else(|cause| panic!("the row of {kind}: {cause:?}"))
        .get(0);
    assert_eq!(passes, Some(true), "{kind} fails `{short_test}`");
}

/// Checks the entry of each task run of `entries` at `stage`, with the owner of the entry.
async fn assert_entries_pass(client: &Client, stage: &str, entries: [(Uuid, &str); 2]) {
    for (task_run, owner) in entries {
        let table = ("perennial_attempt_queue", "task_run_id");
        let kind = format!("the {stage} entry of {owner}");
        assert_passes(client, table, task_run, &kind).await;
    }
}

/// A graph of one task step.
fn one_step() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

/// A task run that an app sent, and the task run of a queued step.
async fn a_send_and_a_step(h: &mut GraphTestHarness, client: &Client) -> (Uuid, Uuid) {
    h.register_builder("wf.main", 1, |_| Ok(one_step()));
    let _run = h.start_graph("wf.main", 1, b"{}").await;
    let _started = h.pump_one_wake_up(None).await.expect("the wake-up");
    let item = TaskSendItem::new("t.a", h.task_class_id, b"{}".to_vec());
    let sent = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let drain = NoticeDrain::LeaveInOutbox;
    let _answer = send_task(&h.pool, LOG, drain, &sent, SendMode::Fresh)
        .await
        .expect("the send");
    let step = client
        .query_one(
            "SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE origin = 4",
            &[],
        )
        .await
        .expect("the entry of the step")
        .get(0);
    (sent.task_run_id, step)
}

/// The statements of a worker write the claim and the begin.
#[tokio::test]
async fn a_send_and_a_queued_step_pass_their_short_tests_from_the_insert_to_the_begin() {
    let mut h = GraphTestHarness::default_harness().await;
    let client = h.db.connect().await;
    let (sent, step) = a_send_and_a_step(&mut h, &client).await;
    let entries = [(sent, SEND), (step, STEP)];
    let runs = ("perennial_task_runs", "id");
    assert_passes(&client, runs, sent, RUN_OF_A_SEND).await;
    assert_passes(&client, runs, step, RUN_OF_A_STEP).await;
    assert_entries_pass(&client, "waiting", entries).await;

    let request = ClaimAttemptsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_attempt_routes(),
        limit: ClaimLimit::from_constant(2),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_attempts(&h.pool, LOG, &request)
        .await
        .expect("the claim")
        .claimed;
    assert_entries_pass(&client, "claimed", entries).await;

    let begins: Vec<BeginAttemptItem> = claimed
        .iter()
        .map(|attempt| BeginAttemptItem::from_claimed(attempt, None))
        .collect();
    let drain = NoticeDrain::LeaveInOutbox;
    let _begun = begin_attempt_batch(&h.pool, LOG, h.ids.worker_id, &begins, drain)
        .await
        .expect("the begin");
    assert_entries_pass(&client, "begun", entries).await;
    h.teardown().await;
}

#[tokio::test]
async fn the_run_of_an_inline_step_and_of_a_database_step_pass_the_short_test_of_a_step() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let target = database_target(&fx);

    let ended = turn(&fx, move |ctx| {
        Box::pin(async move {
            let (input, config) = (b"{}".to_vec(), InlineStepConfig::default());
            let _inline = ctx
                .inline_step("work.inline", input.clone(), config, &[], |_input| {
                    std::future::ready(Ok(b"1".to_vec()))
                })
                .await?;
            let config = DatabaseStepConfig::default();
            let _stored = ctx
                .database_step(&target, "work.db", input, config, &[], |_tx| {
                    Box::pin(async { Ok(b"1".to_vec()) })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;

    assert!(ended.is_ok(), "{ended:?}");
    let client = fx.db.connect().await;
    let runs = client
        .query(
            "SELECT id, invocation FROM perennial.perennial_task_runs WHERE origin = 4 \
             ORDER BY invocation",
            &[],
        )
        .await
        .expect("the runs of the steps");
    let invocations: Vec<i16> = runs.iter().map(|run| run.get(1)).collect();
    assert_eq!(invocations, [2, 3], "an inline step and a database step");
    for run in &runs {
        assert_passes(
            &client,
            ("perennial_task_runs", "id"),
            run.get(0),
            RUN_OF_A_STEP,
        )
        .await;
    }
}
