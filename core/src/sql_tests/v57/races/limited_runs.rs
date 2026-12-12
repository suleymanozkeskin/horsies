//! Races at the limit key of a run limit with one place that a task and a
//! graph workflow share: a send that holds the key's lock against a durable
//! function's frontier that sends to the same key, and a start batch that
//! holds the key's lock against an arrival and the end of the key's holder.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use uuid::Uuid;

use super::harness::{
    in_flight_tables_written, wait_until_blocked_by, wait_until_blocked_count, LockWait,
};
use super::support::{checkout_statement, durable, pid_in};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::{
    apply_send_items_on_tx, send_task, NoticeDrain, SendItemOutcome, SendLimitDisposition,
    SendMode, SendTxPolicy,
};
use crate::broker::registries::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use crate::core::history::enqueue::{
    prepare_task_send, DeclaredRunLimit, PrepareSendConfig, TaskSendItem,
};
use crate::db::IsolationLevel;
use crate::workflow_engine::durable::recorded_calls::{RecordedLimit, RecordedSend};
use crate::workflow_engine::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{
    apply_start_items_on_tx, StartLimitDisposition, StartMode, StartWorkflowItemOutcome,
};

/// The run limit of the races: one place, a full key waits.
const ONE_PLACE: &str = "races.one_place";
/// A task of [`ONE_PLACE`].
const LIMITED_TASK: &str = "t.limited";
/// A graph workflow of [`ONE_PLACE`] that runs no step definition.
const LIMITED_GRAPH: &str = "wf.limited";
/// A durable function with no run limit that sends [`LIMITED_TASK`].
const SENDER: &str = "dur.sender";

fn one_place_binding() -> RunLimitBinding {
    RunLimitBinding {
        limit_name: ONE_PLACE.to_owned(),
        scope: RunLimitScope::WholeLimit,
    }
}

async fn limited_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_task(LIMITED_TASK, Some(one_place_binding()))
        .with_run_limit(RunLimitDeclaration {
            name: ONE_PLACE.to_owned(),
            initial_max_open: 1,
            place_reuse_after: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(
            WorkflowSpecConfig::graph(LIMITED_GRAPH)
                .with_run_limit(one_place_binding())
                .with_step_definitions(vec![]),
        )
        .with_workflow(durable(SENDER))
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

fn limited_item(h: &GraphTestHarness, tag: &str) -> TaskSendItem {
    let mut item = TaskSendItem::new(
        LIMITED_TASK,
        h.task_class_id,
        format!("\"{tag}\"").into_bytes(),
    );
    item.declared_run_limit = Some(DeclaredRunLimit::whole(ONE_PLACE));
    item
}

/// Sends the limited task; returns its disposition.
async fn send_limited(h: &GraphTestHarness, tag: &str) -> SendLimitDisposition {
    let prepared =
        prepare_task_send(&limited_item(h, tag), &PrepareSendConfig::default()).expect("a send");
    match send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send")
    .item
    {
        SendItemOutcome::Sent { limit, .. } => limit,
        other @ SendItemOutcome::Replayed { .. } => {
            panic!("expected a new task run, got {other:?}")
        }
    }
}

/// A body that sends the limited task once and completes.
fn sends_limited(
    item: TaskSendItem,
    seen: Arc<Mutex<Option<RecordedSend>>>,
) -> impl for<'a> FnOnce(&'a mut crate::workflow_engine::durable::DurableContext) -> DurableBodyFuture<'a>
{
    move |ctx| {
        Box::pin(async move {
            let sent = ctx.send(item).await?;
            *seen.lock().expect("seen") = Some(sent);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

#[tokio::test]
async fn a_frontier_that_sends_to_a_held_limit_key_waits_for_its_lock_before_any_in_flight_write() {
    let h = limited_fixture().await;
    let _sender = h.start_graph(SENDER, 1, b"{}").await;
    let observer = h.db.connect().await;
    let held = prepare_task_send(&limited_item(&h, "held"), &PrepareSendConfig::default())
        .expect("a send");
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let holder = pid_in(&mut tx, deadline).await;
    let _applied = apply_send_items_on_tx(
        &mut tx,
        StatementLog::Off,
        std::slice::from_ref(&held),
        SendMode::Fresh,
        SendTxPolicy::EngineTransaction,
        deadline,
    )
    .await
    .expect("a send that holds the key's lock and its route pair");
    let seen = Arc::new(Mutex::new(None));
    let body = sends_limited(limited_item(&h, "sent by the run"), Arc::clone(&seen));
    let (report, written_before_the_lock) = tokio::join!(h.durable_turn_of(SENDER, body), async {
        let frontier = wait_until_blocked_by(&observer, holder, LockWait::Advisory).await;
        let written = in_flight_tables_written(&observer, frontier).await;
        tx.commit(deadline).await.expect("commit the send");
        written
    });
    assert_eq!(
        written_before_the_lock,
        Vec::<String>::new(),
        "the frontier waits for the limit key lock before its first in-flight write"
    );
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        report.outcome
    );
    let sent = seen.lock().expect("seen").take();
    assert!(
        matches!(
            sent,
            Some(RecordedSend::Sent {
                limit: RecordedLimit::WaitingForPlace { .. },
                ..
            })
        ),
        "the run's send waits behind the held send: {sent:?}"
    );
    h.teardown().await;
}

/// A start of one run of [`LIMITED_GRAPH`].
fn limited_start(h: &GraphTestHarness) -> crate::workflow_engine::start::PreparedWorkflowStart {
    let mut item = WorkflowStartItem::new(LIMITED_GRAPH, None, h.workflow_class_id, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimit::whole(ONE_PLACE));
    prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start")
}

/// The holder of the place of [`ONE_PLACE`] and its kind (1 task run, 2
/// workflow run).
async fn place_holder(h: &GraphTestHarness) -> (Uuid, i16) {
    let observer = h.db.connect().await;
    let row = observer
        .query_one(
            "SELECT p.holder_id, p.holder_kind FROM horsies.horsies_run_limit_places p \
             JOIN horsies.horsies_run_limits l ON l.run_limit_id = p.run_limit_id \
             WHERE l.name = $1 AND p.holder_id IS NOT NULL",
            &[&ONE_PLACE],
        )
        .await
        .expect("one held place");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn a_start_batch_holds_its_limit_key_lock_to_its_commit_and_the_holders_end_then_promotes_the_batch_item(
) {
    let h = limited_fixture().await;
    let observer = h.db.connect().await;
    let holds = send_limited(&h, "holder").await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "got {holds:?}"
    );
    let running = h.claim_and_begin_one_task().await.expect("the holder runs");
    let start = limited_start(&h);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let batch = pid_in(&mut tx, deadline).await;
    let applied = apply_start_items_on_tx(
        &mut tx,
        StatementLog::Off,
        std::slice::from_ref(&start),
        StartMode::Fresh,
        deadline,
    )
    .await
    .expect("the start batch");
    assert!(
        matches!(
            applied.answer.items.as_slice(),
            [StartWorkflowItemOutcome::Started {
                limit: StartLimitDisposition::WaitingForPlace { .. },
                ..
            }]
        ),
        "the batch item waits behind the holder: {:?}",
        applied.answer
    );
    let (arrival, (), ()) = tokio::join!(
        send_limited(&h, "arrival"),
        h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"1".to_vec()), None),
        async {
            let _both_wait =
                wait_until_blocked_count(&observer, batch, LockWait::Advisory, 2).await;
            tx.commit(deadline).await.expect("commit the start batch");
        }
    );
    assert!(
        matches!(arrival, SendLimitDisposition::WaitingForPlace { .. }),
        "the arrival comes after the batch item in the line: {arrival:?}"
    );
    assert_eq!(
        place_holder(&h).await,
        (start.workflow_run_id, 2),
        "the end of the holder moves the place to the batch item, the oldest waiter"
    );
    h.teardown().await;
}
