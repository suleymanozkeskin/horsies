//! The lock entries of the batches and passes that take one limit key lock
//! per item: a start batch and a send batch of limited items on distinct
//! keys, the arrival pass of delayed limited sends, and an end batch of
//! limited attempts. The lock census notes each transaction at its commit;
//! no phase fills the shared lock table (each takes at most about 2,000 of
//! its slots, and the test refuses to start on a busy server).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;

use super::support::{
    database_clock, install_lock_census, noted_transactions, print_census_by_phase, Phase,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{AttemptEndedBy, SeatEndCode};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::lifecycle::attempt::AttemptFence;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task_batch, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::run_limits::run_arrival_pass;
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendBatch,
    TaskSendDue, TaskSendItem,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start_batch, PrepareWorkflowStartConfig, WorkflowStartBatch, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow_batch, StartMode, StartWorkflowItemOutcome,
};

/// The run limit: one place per key, a full key waits.
const PER_KEY: &str = "measure.per_key";
/// The input field that keys [`PER_KEY`].
const KEY_FIELD: &str = "tenant";
/// A task of [`PER_KEY`].
const KEYED_TASK: &str = "t.keyed";
/// A graph workflow of [`PER_KEY`].
const KEYED_GRAPH: &str = "wf.keyed";
/// The sizes of the start batches and the send batches.
const BATCH_SIZES: [usize; 4] = [1, 10, 100, 1_000];
/// The sizes of the arrival passes.
const ARRIVAL_SIZES: [usize; 3] = [1, 10, 100];
/// The attempts of the end batch.
const END_BATCH_ATTEMPTS: usize = 64;
/// The delay of the delayed sends that the arrival pass arrives.
const ARRIVAL_DELAY: Duration = Duration::from_millis(1_000);
/// The wait after the delayed sends before their arrival pass.
const ARRIVAL_WAIT: Duration = Duration::from_millis(1_500);
/// The tables whose writes the census notes.
const NOTED_TABLES: [&str; 6] = [
    "perennial_workflow_runs",
    "perennial_wake_up_queue",
    "perennial_attempt_queue",
    "perennial_task_runs",
    "perennial_task_run_ends",
    "perennial_run_limit_keys",
];
/// The entries of the server's lock table above which the test does not
/// start: it may take about 2,000 more.
const LOCK_TABLE_BUSY: i64 = 4_000;

fn per_key() -> RunLimitBinding {
    RunLimitBinding {
        limit_name: PER_KEY.to_owned(),
        scope: RunLimitScope::InputField,
    }
}

async fn keyed_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_task(KEYED_TASK, Some(per_key()))
        .with_run_limit(RunLimitDeclaration {
            name: PER_KEY.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: Some("tenant".to_owned()),
            scope: RunLimitScope::InputField,
        })
        .with_workflow(
            WorkflowSpecConfig::graph(KEYED_GRAPH)
                .with_run_limit(per_key())
                .with_step_definitions(vec![]),
        );
    GraphTestHarness::new(cfg).await
}

/// The input of one item and its key: `{"tenant": "<key>"}`.
fn keyed_input(key: &str) -> (Vec<u8>, DeclaredRunLimitBinding) {
    let field = format!("\"{key}\"");
    let input = format!("{{\"{KEY_FIELD}\":{field}}}").into_bytes();
    (
        input,
        DeclaredRunLimitBinding::input_field(PER_KEY, KEY_FIELD, field.as_bytes()),
    )
}

async fn start_batch(h: &GraphTestHarness, size: usize) {
    let items = (0..size)
        .map(|index| {
            let (input, limit) = keyed_input(&format!("start-{size}-{index}"));
            let mut item = WorkflowStartItem::new(KEYED_GRAPH, None, h.workflow_class_id, input);
            item.declared_run_limit = Some(limit);
            item
        })
        .collect();
    let batch = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a start batch");
    let answer = start_workflow_batch(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        StartMode::Fresh,
    )
    .await
    .expect("the start batch");
    assert!(
        answer
            .items
            .iter()
            .all(|item| matches!(item, StartWorkflowItemOutcome::Started { .. })),
        "every item starts a run"
    );
}

async fn send_batch(h: &GraphTestHarness, size: usize, tag: &str, due: TaskSendDue) {
    let items = (0..size)
        .map(|index| {
            let (input, limit) = keyed_input(&format!("{tag}-{size}-{index}"));
            let mut item = TaskSendItem::new(KEYED_TASK, h.task_class_id, input);
            item.declared_run_limit = Some(limit);
            item.due = due;
            item
        })
        .collect();
    let batch = prepare_task_send_batch(&TaskSendBatch::new(items), &PrepareSendConfig::default())
        .expect("a send batch");
    let answer = send_task_batch(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        SendMode::Fresh,
    )
    .await
    .expect("the send batch");
    assert!(
        answer
            .items
            .iter()
            .all(|item| matches!(item, SendItemOutcome::Sent { .. })),
        "every item sends a run"
    );
}

async fn arrival_pass(h: &GraphTestHarness, size: usize) {
    tokio::time::sleep(ARRIVAL_WAIT).await;
    let batch_size = i32::try_from(size).expect("a pass size");
    let report = run_arrival_pass(&h.pool, StatementLog::Off, batch_size)
        .await
        .expect("the arrival pass");
    assert_eq!(
        report.admitted_waiting, size,
        "the pass arrives every delayed send at its free key: {report:?}"
    );
}

async fn end_batch(h: &GraphTestHarness, size: usize) {
    let mut items = Vec::with_capacity(size);
    for _ in 0..size {
        let running = h
            .claim_and_begin_one_task()
            .await
            .expect("a limited attempt to run");
        items.push(EndTaskRunItem {
            task_run_id: running.claimed.task_run_id,
            retention_class_id: running.claimed.retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(AttemptFence {
                task_run_id: running.claimed.task_run_id,
                claim_generation: running.claimed.claim_generation,
                worker_id: h.ids.worker_id,
                attempt: running.claimed.attempt,
            }),
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            key: perennial_core_store::broker::terminalization::RunKey::NoKey,
            codec_root: Some(running.ctx.tree_root),
            kind: EndTaskRunKind::Completed {
                result: Some(
                    perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"1"),
                ),
            },
        });
    }
    let _outcome = end_task_run_batch(
        &h.pool,
        StatementLog::Off,
        None,
        &items,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the end batch");
}

async fn lock_table_entries(observer: &Client) -> i64 {
    observer
        .query_one("SELECT count(*) FROM pg_locks", &[])
        .await
        .expect("count the server's lock entries")
        .get(0)
}

async fn begin_phase(observer: &Client, phases: &mut Vec<Phase>, label: String) {
    let entries = lock_table_entries(observer).await;
    assert!(
        entries < LOCK_TABLE_BUSY,
        "the server's lock table holds {entries} entries: the phase {label} would add about 2,000"
    );
    let began_at = database_clock(observer).await;
    phases.push(Phase { label, began_at });
}

#[tokio::test]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn batches_and_passes_of_limited_items_take_one_limit_key_lock_per_distinct_key() {
    let h = keyed_fixture().await;
    let observer = h.db.connect().await;
    install_lock_census(&observer, &NOTED_TABLES).await;
    let mut phases = Vec::new();
    for size in BATCH_SIZES {
        begin_phase(&observer, &mut phases, format!("start batch of {size}")).await;
        start_batch(&h, size).await;
    }
    for size in BATCH_SIZES {
        begin_phase(&observer, &mut phases, format!("send batch of {size}")).await;
        send_batch(&h, size, "send", TaskSendDue::Immediate).await;
    }
    for size in ARRIVAL_SIZES {
        begin_phase(
            &observer,
            &mut phases,
            format!("delayed send batch of {size}"),
        )
        .await;
        send_batch(&h, size, "delayed", TaskSendDue::AfterDelay(ARRIVAL_DELAY)).await;
        begin_phase(&observer, &mut phases, format!("arrival pass of {size}")).await;
        arrival_pass(&h, size).await;
    }
    begin_phase(
        &observer,
        &mut phases,
        format!("claims, begins and an end batch of {END_BATCH_ATTEMPTS}"),
    )
    .await;
    end_batch(&h, END_BATCH_ATTEMPTS).await;
    let noted = noted_transactions(&observer).await;
    print_census_by_phase("lock_entries", &phases, &noted);
    h.teardown().await;
}
