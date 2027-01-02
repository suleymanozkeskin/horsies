//! Tests of the end of a durable run and of its commands: the open steps at
//! the return, the run limits of steps, children and runs, pause, resume and
//! the deadline of a paused run, the source of a rerun, and the held range
//! of a live tree.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use super::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext,
    DurableRunOptions, DurableStepOutcome, DurableTaskBatch, DurableTaskBatchItem,
    DurableTaskRequest, DurableTurnOutcome, DurableWakeUpReport,
};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
};
use crate::durable_test_support::run_end::{
    durable_spec, queue_entry_of, send_test_signal, try_begin_wake_up_of,
};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::catalog::{BuiltInCode, WorkflowEventKind, WorkflowRunState};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{
    EndHookDeadline, HookTargetSpec, PlaceReuse, RunLimitBinding, RunLimitDeclaration,
    RunLimitScope, RunLimitWhenFull, WaitTarget,
};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_operations::operations::caller::database::CallerDatabase;
use perennial_core_operations::operations::caller::workflow_start::RerunWorkflowRunInCaller;
use perennial_core_operations::operations::dispatch_caller;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::run_limits::run_workflow_arrival_pass;
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::history::rerun::{
    rerun_workflow_run, CallerWorkflowRerunOutcome, RerunKey, WorkflowRerunRequest,
};
use perennial_core_store::workflow_engine::graph_runtime::GraphBuildUserError;
use perennial_core_store::workflow_engine::lifecycle::{
    CommandAnswer, CommandError, CommandRefusal, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::quarantine::{CodePlace, QuarantineDetail};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartDeadline, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartLimitDisposition, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepState;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

type Seen<T> = Arc<Mutex<Vec<T>>>;

const MAIN: &str = "dur.main";
/// Tasks and children that the main function may start.
const MAIN_TASKS: [&str; 5] = ["t.echo", "t.slow", "t.refuse", "t.wait", "t.fan"];
/// The tasks of the creating-run limit with a REFUSE place.
const CREATING_REFUSE_TASK: &str = "t.creating_refuse";
/// Steps started by the fan-out test; the limit has two places.
const FAN_OUT: usize = 4;
/// The most wake-ups that one drain runs.
const DRAIN_BOUND: usize = 8;
const REUSE_DELAY: Duration = Duration::from_secs(3);
/// A wait that outlasts the reuse delay.
const PAST_REUSE_DELAY: Duration = Duration::from_millis(3_300);

fn limit(
    name: &str,
    places: i32,
    reuse: Option<Duration>,
    when_full: RunLimitWhenFull,
) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: places,
        place_reuse: reuse.map(PlaceReuse::from_take),
        when_full,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

fn bound(name: &str, scope: RunLimitScope) -> Option<RunLimitBinding> {
    Some(RunLimitBinding {
        limit_name: name.to_owned(),
        scope,
    })
}

fn main_steps() -> Vec<WaitTarget> {
    let mut steps: Vec<WaitTarget> = MAIN_TASKS
        .iter()
        .chain([&CREATING_REFUSE_TASK])
        .map(|name| WaitTarget::Task((*name).to_owned()))
        .collect();
    steps.push(WaitTarget::Workflow("dur.wait_child".to_owned()));
    steps.push(WaitTarget::Workflow("dur.child".to_owned()));
    steps
}

/// A database with the limits and workflows of these tests.
async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_run_limit(limit("lim.refuse_task", 1, None, RunLimitWhenFull::Refuse))
        .with_run_limit(limit("lim.wait_one", 1, None, RunLimitWhenFull::Wait))
        .with_run_limit(RunLimitDeclaration {
            scope: RunLimitScope::CreatingRun,
            ..limit("lim.fan", 2, None, RunLimitWhenFull::Wait)
        })
        .with_run_limit(RunLimitDeclaration {
            scope: RunLimitScope::CreatingRun,
            ..limit("lim.creating", 1, None, RunLimitWhenFull::Refuse)
        })
        .with_run_limit(RunLimitDeclaration {
            key_field: Some("tenant".to_owned()),
            scope: RunLimitScope::InputField,
            ..limit("lim.keyed", 1, None, RunLimitWhenFull::Wait)
        })
        .with_run_limit(limit(
            "lim.reuse",
            1,
            Some(REUSE_DELAY),
            RunLimitWhenFull::Wait,
        ))
        .with_run_limit(limit(
            "lim.reuse_refuse",
            1,
            Some(REUSE_DELAY),
            RunLimitWhenFull::Refuse,
        ))
        .with_run_limit(limit("lim.rerun", 1, None, RunLimitWhenFull::Refuse))
        .with_task(
            "t.refuse",
            bound("lim.refuse_task", RunLimitScope::WholeLimit),
        )
        .with_task("t.wait", bound("lim.wait_one", RunLimitScope::WholeLimit))
        .with_task("t.fan", bound("lim.fan", RunLimitScope::CreatingRun))
        .with_task(
            CREATING_REFUSE_TASK,
            bound("lim.creating", RunLimitScope::CreatingRun),
        )
        .with_workflow(
            durable_spec(MAIN)
                .with_signal("approval", 4)
                .with_published_value("status")
                .with_step_definitions(main_steps()),
        )
        .with_workflow(durable_spec("dur.child"))
        .with_workflow(
            durable_spec("dur.wait_child")
                .with_run_limit(bound("lim.wait_one", RunLimitScope::WholeLimit).expect("binding"))
                .with_step_definitions(vec![]),
        )
        .with_workflow(limited("dur.keyed", "lim.keyed", RunLimitScope::InputField))
        .with_workflow(limited("dur.reuse", "lim.reuse", RunLimitScope::WholeLimit))
        .with_workflow(limited(
            "dur.reuse_refuse",
            "lim.reuse_refuse",
            RunLimitScope::WholeLimit,
        ))
        .with_workflow(limited("dur.rerun", "lim.rerun", RunLimitScope::WholeLimit));
    GraphTestHarness::new(cfg).await
}

fn limited(
    name: &str,
    limit_name: &str,
    scope: RunLimitScope,
) -> crate::durable_test_support::graph_harness::WorkflowSpecConfig {
    durable_spec(name)
        .with_run_limit(bound(limit_name, scope).expect("binding"))
        .with_step_definitions(vec![])
}

async fn run_begun<F>(h: &GraphTestHarness, begun: &BegunWakeUp, body: F) -> DurableWakeUpReport
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("durable wake-up")
}

fn completes(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
}

fn fails(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        Ok(DurableBodyResult::Failed {
            error_code: "USER_ERR".to_owned(),
            error_message: None,
            error_data: None,
        })
    })
}

/// Claims, begins and completes the next claimable task attempt.
async fn finish_next_attempt(h: &GraphTestHarness) -> Uuid {
    let running = begin_next_attempt(h).await;
    h.finish_running_attempt(
        &running,
        TaskHandlerOutcome::ok_json(&serde_json::json!("done")),
        None,
    )
    .await;
    running.claimed.task_run_id
}

async fn begin_next_attempt(h: &GraphTestHarness) -> RunningTestAttempt {
    h.claim_and_begin_one_task()
        .await
        .expect("a claimable task attempt")
}

async fn scalar_i64(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&run]).await.expect("count").get(0)
}

/// The state of the wake-up entry of a run; `None` with no entry.
async fn wake_up_entry_state(h: &GraphTestHarness, run: Uuid) -> Option<i16> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the wake-up entry")
        .map(|row| row.get(0))
}

async fn state_of(h: &GraphTestHarness, run: Uuid) -> WorkflowRunState {
    h.read_run(run, None).await.run.state
}

async fn start_item(
    h: &GraphTestHarness,
    item: &WorkflowStartItem,
) -> Result<StartWorkflowItemOutcome, StartWorkflowError> {
    let prepared = prepare_workflow_start(item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    start_workflow(
        &h.pool,
        StatementLog::Off,
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .map(|answer| answer.item)
}

fn item_with_limit(
    h: &GraphTestHarness,
    workflow: &str,
    limit: DeclaredRunLimitBinding,
) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.declared_run_limit = Some(limit);
    item
}

fn disposition_of(outcome: &StartWorkflowItemOutcome) -> (Uuid, StartLimitDisposition) {
    match outcome {
        StartWorkflowItemOutcome::Started {
            workflow_run_id,
            limit,
            ..
        } => (*workflow_run_id, *limit),
        other @ StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("expected a started run, got {other:?}")
        }
    }
}

// ---------------------------------------------------------------------------
// The source of a rerun
// ---------------------------------------------------------------------------

/// The rows of a run, its steps and its published values, as text.
async fn source_snapshot(h: &GraphTestHarness, run: Uuid) -> (String, String, String) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT \
               (SELECT to_jsonb(r)::text FROM perennial.perennial_workflow_runs r WHERE r.id = $1), \
               (SELECT coalesce(jsonb_agg(to_jsonb(s) ORDER BY s.step_seq), '[]')::text \
                  FROM perennial.perennial_workflow_run_steps s WHERE s.workflow_run_id = $1), \
               (SELECT coalesce(jsonb_agg(to_jsonb(p) ORDER BY p.value_name_id), '[]')::text \
                  FROM perennial.perennial_workflow_run_published_values p WHERE p.workflow_run_id = $1)",
            &[&run],
        )
        .await
        .expect("snapshot");
    (row.get(0), row.get(1), row.get(2))
}

#[tokio::test]
async fn a_workflow_rerun_leaves_its_source_run_unchanged() {
    let h = harness().await;
    let source = h.start_graph(MAIN, 1, b"{\"n\":1}").await;
    let report = h
        .durable_turn_of(MAIN, |ctx| {
            Box::pin(async move {
                ctx.now().await?;
                ctx.publish("status", b"\"half\"").await?;
                Ok(DurableBodyResult::Failed {
                    error_code: "USER_ERR".to_owned(),
                    error_message: Some("failed after two steps".to_owned()),
                    error_data: None,
                })
            })
        })
        .await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    let before = source_snapshot(&h, source).await;
    assert_ne!(before.1, "[]", "the source has recorded steps");
    assert_ne!(before.2, "[]", "the source has a published value");

    let request = WorkflowRerunRequest {
        command_id: mint_workflow_id().expect("command id"),
        source: perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: source,
            retention_class_id: h.workflow_class_id,
        },
        operator_reason: "rerun after the fix".to_owned(),
        key: RerunKey::Unkeyed,
        trace: None,
    };
    rerun_workflow_run(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &request,
        StartMode::Fresh,
    )
    .await
    .expect("the rerun");

    assert_eq!(source_snapshot(&h, source).await, before);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// Open steps at the return of the function
// ---------------------------------------------------------------------------

/// Starts one task step, then sleeps a minute: the wake-up that follows
/// finds the step begun.
async fn starts_a_step_and_sleeps(
    ctx: &mut DurableContext,
    task: &'static str,
    returns_at_the_end: bool,
) -> Result<DurableBodyResult, DurableBodyError> {
    let _step = ctx
        .start_task(DurableTaskRequest::new(task, b"1".to_vec()))
        .await?;
    ctx.sleep(super::DurableSleepRequest::after(Duration::from_secs(60)))
        .await?;
    if returns_at_the_end {
        return Ok(DurableBodyResult::Completed(b"null".to_vec()));
    }
    Ok(DurableBodyResult::Failed {
        error_code: "USER_ERR".to_owned(),
        error_message: None,
        error_data: None,
    })
}

#[tokio::test]
async fn a_return_with_a_running_step_requests_its_stop() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let parked = h
        .durable_turn_of(MAIN, |ctx| {
            Box::pin(starts_a_step_and_sleeps(ctx, "t.slow", true))
        })
        .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    let running = begin_next_attempt(&h).await;
    h.advance_clock(61).await;

    let returned = h
        .durable_turn_of(MAIN, |ctx| {
            Box::pin(starts_a_step_and_sleeps(ctx, "t.slow", true))
        })
        .await;
    assert!(
        matches!(
            returned.outcome,
            DurableTurnOutcome::Ending {
                open_steps_remaining: 1,
                ..
            }
        ),
        "the run waits for the stopped step, got {:?}",
        returned.outcome
    );
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Ending);
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let entry = client
        .query_one(
            "SELECT state, stop_cause FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&running.claimed.task_run_id],
        )
        .await
        .expect("the entry of the running step");
    assert_eq!(entry.get::<_, i16>("state"), 5, "stop requested");
    assert_eq!(entry.get::<_, Option<i16>>("stop_cause"), Some(4));

    let late = TaskHandlerOutcome::ok_json(&serde_json::json!("late"));
    h.finish_running_attempt(&running, late, None).await;
    let drained = h
        .durable_turn_of(MAIN, |_ctx| {
            Box::pin(async move { unreachable!("an ending run never replays its body") })
        })
        .await;
    assert!(matches!(
        drained.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    h.teardown().await;
}

async fn sends_a_run_and_returns_with_an_open_step(
    ctx: &mut DurableContext,
    class: i16,
    sent: Seen<Uuid>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let item =
        perennial_core_store::history::enqueue::TaskSendItem::new("t.echo", class, b"1".to_vec());
    let super::recorded_calls::RecordedSend::Sent { task_run_id, .. } = ctx.send(item).await?
    else {
        panic!("expected a sent task run");
    };
    sent.lock().expect("sent").push(task_run_id);
    let _open = ctx
        .start_task(DurableTaskRequest::new("t.slow", b"1".to_vec()))
        .await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_return_leaves_a_sent_run_running() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let sent: Seen<Uuid> = Arc::new(Mutex::new(Vec::new()));
    let class = h.task_class_id;
    let body_sent = Arc::clone(&sent);
    let report = h
        .durable_turn_of(MAIN, move |ctx| {
            Box::pin(sends_a_run_and_returns_with_an_open_step(
                ctx, class, body_sent,
            ))
        })
        .await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Completed { .. } | DurableTurnOutcome::Ending { .. }
        ),
        "got {:?}",
        report.outcome
    );
    if state_of(&h, run).await == WorkflowRunState::Ending {
        let _drained = h
            .durable_turn_of(MAIN, |_ctx| {
                Box::pin(async move { unreachable!("a drain") })
            })
            .await;
    }
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);

    let sent_run = sent.lock().expect("sent")[0];
    let entry = queue_entry_of(&h, sent_run)
        .await
        .expect("the sent run keeps its entry");
    assert_eq!(entry.state, 1, "the sent run still waits to run");
    let ends = "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1";
    assert_eq!(
        scalar_i64(&h, ends, sent_run).await,
        0,
        "the sent run has no end"
    );
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The members of a `stop_steps`
// ---------------------------------------------------------------------------

/// Stops the step `t.slow` and opens a new segment, which needs every step of
/// the segment ended.
fn stops_and_goes_on(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let step = ctx
            .start_task(DurableTaskRequest::new("t.slow", b"1".to_vec()))
            .await?;
        ctx.stop_steps(&[step]).await?;
        ctx.new_segment(b"{}".to_vec(), None)
    })
}

/// The attempt of a member can end while the body runs. Its end then waits in
/// the inbox, and the member is open in the journal: `stop_steps` waits for it.
#[tokio::test]
async fn a_stop_of_a_step_whose_end_waits_in_the_inbox_waits_until_the_step_ended() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let begun = try_begin_wake_up_of(&h, MAIN)
        .await
        .expect("the first wake-up of the run");
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let first_turn = run_begun(&h, &begun, move |ctx| {
        Box::pin(async move {
            let step = ctx
                .start_task(DurableTaskRequest::new("t.slow", b"1".to_vec()))
                .await?;
            let _ = started_tx.send(());
            let _ = release_rx.await;
            ctx.stop_steps(&[step]).await?;
            ctx.new_segment(b"{}".to_vec(), None)
        })
    });
    let (report, _ended) = tokio::join!(first_turn, async {
        started_rx.await.expect("the step is started");
        let ended = finish_next_attempt(&h).await;
        release_tx.send(()).expect("release the body");
        ended
    });
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "the stop waits for the end in the inbox: {:?}",
        report.outcome
    );

    let second = h.durable_turn_of(MAIN, stops_and_goes_on).await;
    assert!(
        matches!(
            second.outcome,
            DurableTurnOutcome::NewSegment { new_segment: 2, .. }
        ),
        "the new segment opens after the stop: {:?}",
        second.outcome
    );
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Active);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// Run limits of steps and children
// ---------------------------------------------------------------------------

async fn limit_counts(h: &GraphTestHarness, limit_name: &str) -> (i32, i32) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT coalesce(sum(k.holders), 0)::int, coalesce(sum(k.waiters), 0)::int \
             FROM perennial.perennial_run_limit_keys k \
             JOIN perennial.perennial_run_limits l ON l.run_limit_id = k.run_limit_id \
             WHERE l.name = $1",
            &[&limit_name],
        )
        .await
        .expect("the key counts of the limit");
    (row.get(0), row.get(1))
}

async fn fans_out(
    ctx: &mut DurableContext,
    started: Seen<Uuid>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut handles = Vec::with_capacity(FAN_OUT);
    for index in 0..FAN_OUT {
        let input = index.to_string().into_bytes();
        let handle = ctx
            .start_task(DurableTaskRequest::new("t.fan", input))
            .await?;
        let task_run_id = handle
            .task_run_id
            .expect("a step with a place or a wait has a task run");
        let mut ids = started.lock().expect("started");
        if ids.len() < FAN_OUT {
            ids.push(task_run_id);
        }
        drop(ids);
        handles.push(handle);
    }
    for handle in handles {
        ctx.await_step(handle)?;
    }
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn fan_turn(
    started: &Seen<Uuid>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let started = Arc::clone(started);
    move |ctx| Box::pin(fans_out(ctx, started))
}

async fn entry_state(h: &GraphTestHarness, task_run_id: Uuid) -> i16 {
    queue_entry_of(h, task_run_id)
        .await
        .expect("the step has its queue entry")
        .state
}

#[tokio::test]
async fn a_per_creating_run_limit_keeps_at_most_its_places_open_in_input_order_and_hands_each_place_over_in_the_end_transaction(
) {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let started: Seen<Uuid> = Arc::new(Mutex::new(Vec::new()));
    let parked = h.durable_turn_of(MAIN, fan_turn(&started)).await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    let ids = started.lock().expect("started").clone();
    assert_eq!(ids.len(), FAN_OUT);
    let states = [
        entry_state(&h, ids[0]).await,
        entry_state(&h, ids[1]).await,
        entry_state(&h, ids[2]).await,
        entry_state(&h, ids[3]).await,
    ];
    assert_eq!(
        states,
        [1, 1, 6, 6],
        "two places, then the wait line in input order"
    );
    assert_eq!(limit_counts(&h, "lim.fan").await, (2, 2));

    let first = finish_next_attempt(&h).await;
    assert_eq!(first, ids[0], "the claim follows the input order");
    assert_eq!(
        entry_state(&h, ids[2]).await,
        1,
        "the end hands its place to the first waiter"
    );
    assert_eq!(entry_state(&h, ids[3]).await, 6);
    assert_eq!(limit_counts(&h, "lim.fan").await, (2, 1));

    let _second = finish_next_attempt(&h).await;
    assert_eq!(
        entry_state(&h, ids[3]).await,
        1,
        "the next end hands over to the next waiter"
    );
    assert_eq!(limit_counts(&h, "lim.fan").await.1, 0);
    let _third = finish_next_attempt(&h).await;
    let _fourth = finish_next_attempt(&h).await;
    let done = h.durable_turn_of(MAIN, fan_turn(&started)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    h.teardown().await;
}

async fn refuses_the_second_step(
    ctx: &mut DurableContext,
    seen: Seen<DurableStepOutcome>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let first = ctx
        .start_task(DurableTaskRequest::new("t.refuse", b"1".to_vec()))
        .await?;
    let second = ctx
        .run_task(DurableTaskRequest::new("t.refuse", b"2".to_vec()))
        .await?;
    seen.lock().expect("seen").push(second);
    ctx.await_step(first)?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_queued_step_at_a_full_refuse_limit_fails_run_limit_full_and_replays_it() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let seen: Seen<DurableStepOutcome> = Arc::new(Mutex::new(Vec::new()));
    let first_seen = Arc::clone(&seen);
    let parked = h
        .durable_turn_of(MAIN, move |ctx| {
            Box::pin(refuses_the_second_step(ctx, first_seen))
        })
        .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));

    let _holder = finish_next_attempt(&h).await;
    assert_eq!(
        limit_counts(&h, "lim.refuse_task").await,
        (0, 0),
        "the place is free again"
    );
    let replay_seen = Arc::clone(&seen);
    let done = h
        .durable_turn_of(MAIN, move |ctx| {
            Box::pin(refuses_the_second_step(ctx, replay_seen))
        })
        .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));

    let outcomes = seen.lock().expect("seen").clone();
    assert_eq!(outcomes.len(), 2, "the first turn and the replay");
    assert_eq!(
        outcomes[0], outcomes[1],
        "the replay answers what the first turn recorded"
    );
    assert!(matches!(
        &outcomes[0],
        DurableStepOutcome::Failed { error_code, .. }
            if error_code == BuiltInCode::RunLimitFull.as_str()
    ));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    let step_changes: Vec<(Option<i32>, Option<i16>)> = h
        .read_events(run)
        .await
        .into_iter()
        .filter(|event| event.kind == WorkflowEventKind::NonTaskStepChange)
        .map(|event| (event.step_seq, event.code))
        .collect();
    assert_eq!(
        step_changes,
        [(Some(2), Some(DurableStepState::Failed.to_db_code()))],
        "no task run tells the end of the refused step, so the run does, once"
    );
    h.teardown().await;
}

/// The items of a batch start with the inputs 1 to `count`, each with one end hook.
fn hooked_items(count: usize) -> Vec<DurableTaskBatchItem> {
    (1..=count)
        .map(|number| DurableTaskBatchItem {
            plain_input: number.to_string().into_bytes().into(),
            priority_override: None,
            limit_key_json: None,
            end_hooks: vec![HookTargetSpec::Task {
                task_name: "t.echo".to_owned(),
                deadline: EndHookDeadline::NoDeadline,
            }],
            deadline: None,
        })
        .collect()
}

fn batch_turn(
    task_name: &'static str,
    count: usize,
    seen: &Seen<DurableStepOutcome>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let seen = Arc::clone(seen);
    move |ctx| {
        Box::pin(async move {
            let batch = DurableTaskBatch {
                task_name: task_name.to_owned(),
                items: hooked_items(count),
                items_after: 0,
                candidates: perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
            };
            let handles = ctx.start_tasks(batch).await?;
            // The last step first: a refused one has its end at once.
            for handle in handles.into_iter().rev() {
                let outcome = ctx.await_step(handle)?;
                seen.lock().expect("seen").push(outcome);
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// One of three items gets the place. Each of the others ends `RUN_LIMIT_FULL` with a
/// rank, an event and its hook, and the replay reads the same ends.
#[tokio::test]
async fn the_items_of_a_batch_that_a_full_limit_refuses_fail_alone_and_replay() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let seen: Seen<DurableStepOutcome> = Arc::new(Mutex::new(Vec::new()));
    let parked = h
        .durable_turn_of(MAIN, batch_turn("t.refuse", 3, &seen))
        .await;
    assert!(
        matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        parked.outcome
    );
    assert_eq!(limit_counts(&h, "lim.refuse_task").await, (1, 0));
    let hook_runs = "SELECT count(*) FROM perennial.perennial_task_runs \
                     WHERE hook_index IS NOT NULL AND $1::uuid IS NOT NULL";
    assert_eq!(scalar_i64(&h, hook_runs, run).await, 2, "a hook of each");
    let ranks = format!(
        "SELECT count(DISTINCT ended_rank) FROM perennial.perennial_workflow_run_steps \
         WHERE workflow_run_id = $1 AND state = {}",
        DurableStepState::Failed.to_db_code()
    );
    assert_eq!(scalar_i64(&h, &ranks, run).await, 2, "a rank of each");
    let changes = h
        .read_events(run)
        .await
        .into_iter()
        .filter(|event| event.kind == WorkflowEventKind::NonTaskStepChange)
        .filter_map(|event| event.step_seq)
        .collect::<Vec<i32>>();
    assert_eq!(changes, [2, 3], "an event of each");

    let first = seen.lock().expect("seen").clone();
    assert_eq!(first.len(), 2, "the body read the two ends and then waited");
    assert!(first.iter().all(|outcome| matches!(
        outcome,
        DurableStepOutcome::Failed { error_code, .. }
            if error_code == BuiltInCode::RunLimitFull.as_str()
    )));
    let open = "SELECT count(*) FROM perennial.perennial_task_runs \
                WHERE workflow_run_id = $1 AND hook_index IS NULL";
    assert_eq!(scalar_i64(&h, open, run).await, 1, "one step has a run");
    h.teardown().await;
}

/// Four items at a limit of two places: the first two have the places, and the others
/// wait in item order, as four single starts do.
#[tokio::test]
async fn the_items_of_a_batch_at_a_waiting_limit_take_its_places_in_item_order() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let seen: Seen<DurableStepOutcome> = Arc::new(Mutex::new(Vec::new()));
    let parked = h
        .durable_turn_of(MAIN, batch_turn("t.fan", FAN_OUT, &seen))
        .await;
    assert!(
        matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        parked.outcome
    );
    assert_eq!(limit_counts(&h, "lim.fan").await, (2, 2));
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let entries: Vec<(i32, i16)> = client
        .query(
            "SELECT t.step_seq, q.state FROM perennial.perennial_attempt_queue q \
             JOIN perennial.perennial_task_runs t ON t.id = q.task_run_id \
             WHERE t.workflow_run_id = $1 AND t.step_seq IS NOT NULL \
             ORDER BY q.limit_wait_seq NULLS FIRST, t.step_seq",
            &[&run],
        )
        .await
        .expect("read the entries")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(entries, [(1, 1), (2, 1), (3, 6), (4, 6)]);
    h.teardown().await;
}

async fn queues_two_steps_and_a_child(
    ctx: &mut DurableContext,
    ids: Seen<(Option<Uuid>, Option<Uuid>)>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let first = ctx
        .start_task(DurableTaskRequest::new("t.wait", b"1".to_vec()))
        .await?;
    let second = ctx
        .start_task(DurableTaskRequest::new("t.wait", b"2".to_vec()))
        .await?;
    let child = ctx
        .start_child(DurableChildRequest::new("dur.wait_child", b"{}".to_vec()))
        .await?;
    let mut recorded = ids.lock().expect("ids");
    if recorded.is_empty() {
        recorded.extend([
            (first.task_run_id, None),
            (second.task_run_id, None),
            (None, child.child_workflow_run_id),
        ]);
    }
    drop(recorded);
    for handle in [first, second, child] {
        ctx.await_step(handle)?;
    }
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_step_and_a_child_at_a_full_wait_limit_wait_in_line_and_start_in_order() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let ids: Seen<(Option<Uuid>, Option<Uuid>)> = Arc::new(Mutex::new(Vec::new()));
    let body_ids = Arc::clone(&ids);
    let parked = h
        .durable_turn_of(MAIN, move |ctx| {
            Box::pin(queues_two_steps_and_a_child(ctx, body_ids))
        })
        .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    let recorded = ids.lock().expect("ids").clone();
    let first = recorded[0].0.expect("first step");
    let second = recorded[1].0.expect("second step");
    let child = recorded[2].1.expect("the child run");
    assert_eq!(
        entry_state(&h, first).await,
        1,
        "the first step holds the place"
    );
    assert_eq!(
        entry_state(&h, second).await,
        6,
        "the second step waits in line"
    );
    assert_eq!(
        wake_up_entry_state(&h, child).await,
        Some(6),
        "the child waits behind it"
    );

    assert_eq!(finish_next_attempt(&h).await, first);
    assert_eq!(
        entry_state(&h, second).await,
        1,
        "the place goes to the next in line"
    );
    assert_eq!(wake_up_entry_state(&h, child).await, Some(6));
    assert_eq!(finish_next_attempt(&h).await, second);
    assert_eq!(
        wake_up_entry_state(&h, child).await,
        Some(1),
        "then to the child run"
    );

    let child_report = h.durable_turn_of("dur.wait_child", completes).await;
    assert!(matches!(
        child_report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let ids_again = Arc::clone(&ids);
    let done = h
        .durable_turn_of(MAIN, move |ctx| {
            Box::pin(queues_two_steps_and_a_child(ctx, ids_again))
        })
        .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The scopes of a run limit
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_per_key_limit_of_a_workflow_keeps_one_line_per_key_value() {
    let h = harness().await;
    // The key field that `lim.keyed` registers: a send under another field is
    // refused (`RUN_LIMIT_OF_DEFINITION_DIFFERS`).
    let key = |value: &[u8]| DeclaredRunLimitBinding::input_field("lim.keyed", "tenant", value);
    let first_eu = start_item(&h, &item_with_limit(&h, "dur.keyed", key(b"\"eu\""))).await;
    let second_eu = start_item(&h, &item_with_limit(&h, "dur.keyed", key(b"\"eu\""))).await;
    let first_us = start_item(&h, &item_with_limit(&h, "dur.keyed", key(b"\"us\""))).await;

    let (_, first_eu) = disposition_of(&first_eu.expect("the first eu run"));
    let (_, second_eu) = disposition_of(&second_eu.expect("the second eu run"));
    let (_, first_us) = disposition_of(&first_us.expect("the first us run"));
    assert!(matches!(first_eu, StartLimitDisposition::HoldsPlace { .. }));
    assert!(matches!(
        second_eu,
        StartLimitDisposition::WaitingForPlace { .. }
    ));
    assert!(
        matches!(first_us, StartLimitDisposition::HoldsPlace { .. }),
        "another key value has its own place"
    );
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let keys: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_run_limit_keys",
            &[],
        )
        .await
        .expect("keys")
        .get(0);
    assert_eq!(keys, 2, "one key row per key value");
    h.teardown().await;
}

async fn starts_a_creating_run_pair(
    ctx: &mut DurableContext,
    seen: Seen<Option<Uuid>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let first = ctx
        .start_task(DurableTaskRequest::new(CREATING_REFUSE_TASK, b"1".to_vec()))
        .await?;
    let second = ctx
        .start_task(DurableTaskRequest::new(CREATING_REFUSE_TASK, b"2".to_vec()))
        .await?;
    let mut recorded = seen.lock().expect("seen");
    recorded.push(first.task_run_id);
    recorded.push(second.task_run_id);
    drop(recorded);
    ctx.await_step(first)?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_per_creating_run_limit_of_a_step_task_counts_per_creating_run() {
    let h = harness().await;
    let _first_run = h.start_graph(MAIN, 1, b"{}").await;
    let _second_run = h.start_graph(MAIN, 1, b"{}").await;
    let seen: Seen<Option<Uuid>> = Arc::new(Mutex::new(Vec::new()));
    for _creating_run in 0..2 {
        let body_seen = Arc::clone(&seen);
        let report = h
            .durable_turn_of(MAIN, move |ctx| {
                Box::pin(starts_a_creating_run_pair(ctx, body_seen))
            })
            .await;
        assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    }
    let recorded = seen.lock().expect("seen").clone();
    let [a_first, a_second, b_first, b_second] = recorded.as_slice() else {
        panic!("four recorded steps, got {recorded:?}");
    };
    assert!(
        a_first.is_some() && b_first.is_some(),
        "each creating run has its own place"
    );
    assert!(
        a_second.is_none() && b_second.is_none(),
        "a second step of the same creating run is refused with no task run"
    );
    assert_eq!(limit_counts(&h, "lim.creating").await, (2, 0));
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The reuse delay of a place
// ---------------------------------------------------------------------------

/// Starts a run of `workflow` on its whole limit and ends it completed.
async fn start_and_complete(
    h: &GraphTestHarness,
    workflow: &str,
    limit_name: &str,
) -> Result<Uuid, StartWorkflowError> {
    let item = item_with_limit(h, workflow, DeclaredRunLimitBinding::whole(limit_name));
    let (run, _) = disposition_of(&start_item(h, &item).await?);
    let begun = try_begin_wake_up_of(h, workflow)
        .await
        .expect("a due wake-up");
    assert_eq!(begun.workflow_run_id, run);
    let report = run_begun(h, &begun, completes).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    Ok(run)
}

#[tokio::test]
async fn a_workflow_limit_with_a_place_reuse_delay_frees_the_place_only_after_the_delay() {
    let h = harness().await;
    let first = start_and_complete(&h, "dur.reuse", "lim.reuse")
        .await
        .expect("first run");
    let first_end = h
        .read_run(first, None)
        .await
        .run
        .ended_at
        .expect("the end of the first run");

    let item = item_with_limit(&h, "dur.reuse", DeclaredRunLimitBinding::whole("lim.reuse"));
    let started = start_item(&h, &item)
        .await
        .expect("a WAIT limit admits the run");
    let StartWorkflowItemOutcome::Started { due_at, .. } = started else {
        panic!("expected a started run");
    };
    let delay = chrono::TimeDelta::from_std(REUSE_DELAY).expect("delay");
    assert!(
        due_at >= first_end + delay - chrono::TimeDelta::seconds(1),
        "the second run may run only from {first_end} + the delay, not from {due_at}"
    );
    assert!(
        try_begin_wake_up_of(&h, "dur.reuse").await.is_none(),
        "no wake-up before the delay"
    );
    tokio::time::sleep(PAST_REUSE_DELAY).await;
    assert!(
        try_begin_wake_up_of(&h, "dur.reuse").await.is_some(),
        "claimable after the delay"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_refuse_limit_with_a_place_reuse_delay_refuses_until_the_delay_passes() {
    let h = harness().await;
    let _first = start_and_complete(&h, "dur.reuse_refuse", "lim.reuse_refuse")
        .await
        .expect("first run");
    let item = item_with_limit(
        &h,
        "dur.reuse_refuse",
        DeclaredRunLimitBinding::whole("lim.reuse_refuse"),
    );
    let refused = start_item(&h, &item).await;
    assert!(
        matches!(refused, Err(StartWorkflowError::RunLimitFull { .. })),
        "the place is not reusable yet, got {refused:?}"
    );
    tokio::time::sleep(PAST_REUSE_DELAY).await;
    let admitted = start_item(&h, &item).await.expect("the place is reusable");
    let (_, disposition) = disposition_of(&admitted);
    assert!(matches!(
        disposition,
        StartLimitDisposition::HoldsPlace { .. }
    ));
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A paused run: its deadline, its signals, and the refusals of its commands
// ---------------------------------------------------------------------------

/// Parks the run on a sleep of an hour.
fn sleeps_an_hour(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.sleep(super::DurableSleepRequest::after(Duration::from_secs(3600)))
            .await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// Runs every due wake-up of `workflow` as a drain: the body is never replayed.
async fn drain_due_wake_ups(h: &GraphTestHarness, workflow: &str) -> usize {
    let mut drained = 0;
    while drained < DRAIN_BOUND {
        let Some(begun) = try_begin_wake_up_of(h, workflow).await else {
            break;
        };
        let _report = run_begun(h, &begun, |_ctx| {
            Box::pin(async move { unreachable!("a run past its deadline never replays its body") })
        })
        .await;
        drained += 1;
    }
    drained
}

async fn start_with_deadline(h: &GraphTestHarness, workflow: &str, seconds: u64) -> Uuid {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(seconds));
    disposition_of(&start_item(h, &item).await.expect("the start")).0
}

#[tokio::test]
async fn a_paused_run_whose_deadline_passes_ends_expired() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_with_deadline(&h, MAIN, 60).await;
    let parked = h.durable_turn_of(MAIN, sleeps_an_hour).await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Paused);
    let _pause_follow_up = drain_due_wake_ups(&h, MAIN).await;
    assert_eq!(
        drain_due_wake_ups(&h, MAIN).await,
        0,
        "nothing is due before the deadline"
    );
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Paused);

    h.advance_clock(61).await;
    let drained = drain_due_wake_ups(&h, MAIN).await;
    let ended = h.read_run(run, None).await;
    assert!(
        (1..DRAIN_BOUND).contains(&drained),
        "the deadline makes a wake-up due and the drain ends, ran {drained}, state {:?}",
        ended.run.state
    );
    assert_eq!(ended.run.state, WorkflowRunState::Expired);
    assert!(ended.run.ended_at.is_some());
    h.teardown().await;
}

#[tokio::test]
async fn an_active_durable_run_whose_deadline_passes_during_a_long_sleep_ends_expired() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_with_deadline(&h, MAIN, 60).await;
    let parked = h.durable_turn_of(MAIN, sleeps_an_hour).await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    h.advance_clock(61).await;
    assert!(
        drain_due_wake_ups(&h, MAIN).await >= 1,
        "the deadline makes a wake-up due"
    );
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Expired);
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_to_a_paused_run_is_buffered() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let parked = h.durable_turn_of(MAIN, sleeps_an_hour).await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;

    let answer = send_test_signal(&h, run, MAIN, "approval", b"1")
        .await
        .expect("a paused run accepts a signal");
    assert!(matches!(
        answer,
        perennial_core_store::workflow_engine::signals::SignalSendAnswer::Accepted {
            delivery: perennial_core_store::workflow_engine::signals::SignalDelivery::Buffered,
            buffered: 1,
            ..
        }
    ));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Paused);
    let buffered = "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
                    WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NULL";
    assert_eq!(scalar_i64(&h, buffered, run).await, 1);
    h.teardown().await;
}

async fn waits_for_approval(
    ctx: &mut DurableContext,
    seen: Seen<super::waits::WaitFirstAnswer>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let member = super::waits::WaitMember::Signal(super::waits::SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: perennial_core_store::workflow_engine::signals::SignalMatchKey::NoKey,
    });
    let until = super::waits::WaitUntil::Bound(
        perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget::after_duration(
            Duration::from_secs(3600),
        ),
    );
    let answer = ctx.wait_first(&[member], until).await?;
    seen.lock().expect("seen").push(answer);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_signal_resolves_the_open_wait_of_a_paused_run() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let seen: Seen<super::waits::WaitFirstAnswer> = Arc::new(Mutex::new(Vec::new()));
    let first = Arc::clone(&seen);
    let parked = h
        .durable_turn_of(MAIN, move |ctx| Box::pin(waits_for_approval(ctx, first)))
        .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;

    let answer = send_test_signal(&h, run, MAIN, "approval", b"1")
        .await
        .expect("a paused run accepts a signal");
    assert!(matches!(
        answer,
        perennial_core_store::workflow_engine::signals::SignalSendAnswer::Accepted {
            delivery: perennial_core_store::workflow_engine::signals::SignalDelivery::Delivered,
            ..
        }
    ));
    let second = Arc::clone(&seen);
    let paused_turn = h
        .durable_turn_of(MAIN, move |ctx| Box::pin(waits_for_approval(ctx, second)))
        .await;
    assert!(matches!(
        paused_turn.outcome,
        DurableTurnOutcome::Suspend { .. }
    ));
    assert!(
        seen.lock().expect("seen").is_empty(),
        "a paused run does not replay its code"
    );
    let consumed = "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
                    WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NOT NULL";
    assert_eq!(
        scalar_i64(&h, consumed, run).await,
        1,
        "the wait fact is resolved"
    );

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let third = Arc::clone(&seen);
    let resumed = h
        .durable_turn_of(MAIN, move |ctx| Box::pin(waits_for_approval(ctx, third)))
        .await;
    assert!(matches!(
        resumed.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let answers = seen.lock().expect("seen").clone();
    assert!(
        matches!(
            answers.as_slice(),
            [super::waits::WaitFirstAnswer::SignalReceived { member: 0, .. }]
        ),
        "the code continues at the resume with the signal, got {answers:?}"
    );
    h.teardown().await;
}

/// What a command on `run` answers, as the refusal state or the answer.
async fn answer_of(h: &GraphTestHarness, run: Uuid, action: WorkflowRunCommandAction) -> String {
    match h.command(run, action).await {
        Ok(CommandAnswer::AlreadyInTargetState { state }) => format!("in target state {state:?}"),
        Ok(
            other @ (CommandAnswer::Applied { .. }
            | CommandAnswer::AlreadyApplied { .. }
            | CommandAnswer::VersionMoveRecorded { .. }),
        ) => format!("answered {other:?}"),
        Err(CommandError::Refused(CommandRefusal::NotAllowedInState { state })) => {
            format!("not allowed in {state:?}")
        }
        Err(other) => format!("failed {other:?}"),
    }
}

#[tokio::test]
async fn a_pause_or_resume_of_a_quarantined_or_ending_run_is_refused_not_allowed_in_state_and_a_resume_of_an_active_run_answers_its_target_state(
) {
    let mut h = harness().await;
    h.register_builder("wf.main", 1, |_| {
        Err(GraphBuildUserError::new("simulated builder exception"))
    });
    let quarantined = h.start_graph("wf.main", 1, b"{}").await;
    let _built = crate::durable_test_support::run_end::pump_graph_of(&h, "wf.main")
        .await
        .expect("the wake-up that quarantines the run");
    assert_eq!(
        state_of(&h, quarantined).await,
        WorkflowRunState::Quarantined
    );

    let ending = h.start_graph(MAIN, 1, b"{}").await;
    let parked = h
        .durable_turn_of(MAIN, |ctx| {
            Box::pin(starts_a_step_and_sleeps(ctx, "t.slow", true))
        })
        .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    let _running = begin_next_attempt(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: perennial_core_model::catalog::EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(ending, cancel).await;
    assert_eq!(state_of(&h, ending).await, WorkflowRunState::Ending);

    let active = h.start_graph(MAIN, 1, b"{}").await;
    let pause = WorkflowRunCommandAction::Pause;
    let resume = WorkflowRunCommandAction::Resume;
    assert_eq!(
        answer_of(&h, quarantined, pause).await,
        "not allowed in Quarantined"
    );
    assert_eq!(
        answer_of(&h, quarantined, resume).await,
        "not allowed in Quarantined"
    );
    assert_eq!(answer_of(&h, ending, pause).await, "not allowed in Ending");
    assert_eq!(answer_of(&h, ending, resume).await, "not allowed in Ending");
    assert_eq!(
        answer_of(&h, active, resume).await,
        "in target state Active"
    );
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A rerun that arrives at a full REFUSE limit
// ---------------------------------------------------------------------------

static CALLER_CHECKOUT: TypedStatement =
    TypedStatement::new("run_end_tests_caller_checkout", "SELECT 1", &[]);

/// Reruns `source` in a caller's transaction and commits it.
async fn rerun_inline(h: &GraphTestHarness, source: Uuid) -> (Uuid, StartLimitDisposition) {
    let request = WorkflowRerunRequest {
        command_id: mint_workflow_id().expect("command id"),
        source: perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: source,
            retention_class_id: h.workflow_class_id,
        },
        operator_reason: "rerun in the caller's transaction".to_owned(),
        key: RerunKey::Unkeyed,
        trace: None,
    };
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &CALLER_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let database = AppDatabaseName::parse("main").expect("database name");
    let on = Connected::for_test_url(h.db.url()).await;
    let op = RerunWorkflowRunInCaller::new(request, CallerDatabase::Engine, database);
    let outcome = {
        let mut own = OwnTransaction::new(&mut tx, deadline);
        dispatch_caller(&on, op, &mut own, &FaultSeam::Production)
            .await
            .expect("the rerun in the caller's transaction")
    };
    tx.commit(deadline).await.expect("commit");
    match outcome {
        CallerWorkflowRerunOutcome::Written {
            workflow_run_id,
            limit,
            ..
        } => (workflow_run_id, limit),
        other @ (CallerWorkflowRerunOutcome::Held { .. }
        | CallerWorkflowRerunOutcome::Deferred { .. }) => {
            panic!("an unkeyed rerun is written inline, got {other:?}")
        }
    }
}

#[tokio::test]
async fn an_inline_rerun_of_a_limited_workflow_that_arrives_at_a_full_refuse_key_ends_cancelled_refused_by_run_limit(
) {
    let h = harness().await;
    let source = start_with_limit_and_fail(&h).await;
    let holder = item_with_limit(&h, "dur.rerun", DeclaredRunLimitBinding::whole("lim.rerun"));
    let (_, held) = disposition_of(&start_item(&h, &holder).await.expect("the holder starts"));
    assert!(matches!(held, StartLimitDisposition::HoldsPlace { .. }));

    let (rerun, disposition) = rerun_inline(&h, source).await;
    assert!(
        matches!(disposition, StartLimitDisposition::ArrivesWhenDue { .. }),
        "an inline limited run arrives when due, got {disposition:?}"
    );
    let report = run_workflow_arrival_pass(&h.pool, StatementLog::Off, 16)
        .await
        .expect("the arrival pass");
    assert_eq!(report.refused_ended, 1);

    let ended = h.read_run(rerun, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Cancelled);
    let refused = h.read_events(rerun).await.into_iter().any(|event| {
        event.code
            == Some(
                perennial_core_model::catalog::WorkflowStateChangeCause::RefusedByRunLimit
                    .to_db_code(),
            )
    });
    assert!(refused, "the end event names the refusal by the run limit");
    h.teardown().await;
}

/// A run of `dur.rerun` that fails and so frees its place.
async fn start_with_limit_and_fail(h: &GraphTestHarness) -> Uuid {
    let item = item_with_limit(h, "dur.rerun", DeclaredRunLimitBinding::whole("lim.rerun"));
    let (run, _) = disposition_of(&start_item(h, &item).await.expect("the source starts"));
    let report = h.durable_turn_of("dur.rerun", fails).await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    run
}

#[tokio::test]
async fn a_raising_wake_up_of_an_ending_run_keeps_the_ending_and_ends_cancelled() {
    let h = harness().await;
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let begun = try_begin_wake_up_of(&h, MAIN)
        .await
        .expect("the first wake-up of the run");
    assert_eq!(begun.workflow_run_id, run);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let report_future = run_begun(&h, &begun, move |_ctx| {
        Box::pin(async move {
            let _ = started_tx.send(());
            let _ = release_rx.await;
            Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                CodePlace::DurableFunctionBody,
                "the body raised while the run was ending",
            )))
        })
    });
    let cancel_future = async {
        started_rx.await.expect("the body started");
        h.command_applies(
            run,
            WorkflowRunCommandAction::Cancel {
                running_steps: perennial_core_model::catalog::EndingTaskPolicy::IncludeRunning,
            },
        )
        .await;
        assert_eq!(state_of(&h, run).await, WorkflowRunState::Ending);
        release_tx.send(()).expect("release the body");
    };
    let (report, ()) = tokio::join!(report_future, cancel_future);
    assert!(
        !matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
        "a raise while ending quarantined the run: {:?}",
        report.outcome
    );
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Cancelled);
    let detail = h.read_run(run, None).await.run;
    assert_eq!(detail.quarantine_reason, None);
    h.teardown().await;
}
