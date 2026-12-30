//! Tests that a replay or a repeated wake-up writes each fact once: the task
//! run of a queued step, a published value, a child start, a timer, and the
//! wake of a set of steps that end at once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::join_all;
use uuid::Uuid;

use super::waits::{WaitAllAnswer, WaitMember, WaitUntil};
use super::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext,
    DurableRunOptions, DurableSleepRequest, DurableStepOutcome, DurableTaskRequest,
    DurableTurnOutcome,
};
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::durable::wake_up::{yield_wake_up, BeginWakeUpOutcome, YieldWakeUpRequest};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::try_begin_wake_up_of;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::history::reads::DecodedValue;
use perennial_core_store::workflow_engine::graph_runtime::{
    mint_child_workflow_run_id, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// A durable function with the published value [`STATUS`].
const DURABLE: &str = "dur.once";
/// A durable function that fans out [`FAN_WIDTH`] queued steps.
const FAN: &str = "dur.once_fan";
/// A graph of one sleep node.
const SLEEPING_GRAPH: &str = "wf.once_sleeping";
/// A graph of one child workflow node.
const PARENT_GRAPH: &str = "wf.once_parent";
const STATUS: &str = "status";
/// The steps that end at once in the fan-out tests. A count of one thousand
/// is a measure for a performance server, not a test of this suite.
const FAN_WIDTH: usize = 100;
/// The steps that a stop reaches.
const STOPPED_STEPS: usize = 3;
/// The finishes that run at the same time.
const CONCURRENT_ENDS: usize = 8;
/// The bound of the wake-ups that one drain of a test runs.
const TURN_BOUND: usize = 50;
const HOUR: Duration = Duration::from_secs(3_600);

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

fn until_hour() -> WaitUntil {
    WaitUntil::Bound(GraphTimerTarget::after_duration(HOUR))
}

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(durable(DURABLE).with_published_value(STATUS))
        .with_workflow(durable(FAN))
        .with_workflow(WorkflowSpecConfig::graph(SLEEPING_GRAPH))
        .with_workflow(WorkflowSpecConfig::graph(PARENT_GRAPH))
        .observing_all_definitions();
    let mut h = GraphTestHarness::new(cfg).await;
    h.install_test_clock().await;
    h.register_builder(SLEEPING_GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::sleep(1, "nap", GraphTimerTarget::after_duration(HOUR), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_the_nap",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    h.register_builder(PARENT_GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "child",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

async fn count_of(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let observer = h.db.connect().await;
    observer
        .query_one(sql, &[&run])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

/// One queued step, awaited; completes with its result.
fn runs_one_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let outcome = ctx
            .run_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
            .await?;
        match outcome {
            DurableStepOutcome::Succeeded(bytes) => Ok(DurableBodyResult::Completed(bytes)),
            other @ (DurableStepOutcome::Failed { .. }
            | DurableStepOutcome::Cancelled { .. }
            | DurableStepOutcome::KeptRunning { .. }) => {
                panic!("the step did not succeed: {other:?}")
            }
        }
    })
}

const CHANGE_NOTICES: &str =
    "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = 'run_change'";

async fn total_of(h: &GraphTestHarness, sql: &str) -> i64 {
    let observer = h.db.connect().await;
    observer
        .query_one(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

const TASK_RUNS: &str =
    "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1";
/// The feed events of kind 1 (task run sent) that name a task run of the run.
const TASK_RUN_EVENTS: &str = "SELECT count(*) FROM perennial.perennial_task_runs t, \
     perennial.perennial_feed_pending f WHERE t.workflow_run_id = $1 \
     AND position(int2send(1::smallint) || uuid_send(t.id) in f.events) > 0";

#[tokio::test]
async fn a_replayed_queued_step_writes_no_second_task_run() {
    let h = fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let first = h.durable_turn_of(DURABLE, runs_one_task).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(count_of(&h, TASK_RUNS, run).await, 1);
    let running = h.claim_and_begin_one_task().await.expect("the step runs");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"2".to_vec()), None)
        .await;
    let replay = h.durable_turn_of(DURABLE, runs_one_task).await;
    assert!(
        matches!(replay.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        replay.outcome
    );
    assert_eq!(
        count_of(&h, TASK_RUNS, run).await,
        1,
        "the replay wrote no second task run"
    );
    assert_eq!(
        count_of(&h, TASK_RUN_EVENTS, run).await,
        1,
        "and no second feed event of a task run"
    );
    h.teardown().await;
}

/// Publishes [`STATUS`], then sleeps for an hour.
fn publishes_then_sleeps(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish(STATUS, b"\"first\"").await?;
        ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// The row of the published value of `run`: its row version and its facts.
async fn published_row(h: &GraphTestHarness, run: Uuid) -> (String, i32, String) {
    let observer = h.db.connect().await;
    let row = observer
        .query_one(
            "SELECT xmin::text, step_seq, set_at::text \
             FROM perennial.perennial_workflow_run_published_values WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the published value row");
    (row.get(0), row.get(1), row.get(2))
}

#[tokio::test]
async fn a_replayed_publish_writes_no_row_and_owes_no_notice() {
    let h = fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let first = h.durable_turn_of(DURABLE, publishes_then_sleeps).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let written = published_row(&h, run).await;
    let owed_before = total_of(&h, CHANGE_NOTICES).await;
    h.advance_clock(3_601).await;
    let replay = h.durable_turn_of(DURABLE, publishes_then_sleeps).await;
    assert!(matches!(
        replay.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(
        published_row(&h, run).await,
        written,
        "the replay wrote no row: its version, step and time are those of the first write"
    );
    let owed_after = total_of(&h, CHANGE_NOTICES).await;
    assert_eq!(
        owed_after,
        owed_before + 1,
        "and owed no change notice of its own: the one notice is the end of the run, a state change"
    );
    h.teardown().await;
}

/// Counts its runs; sleeps for an hour, records a value, then waits for an
/// hour on a time bound.
fn sleeps_then_records(
    runs: &Arc<AtomicUsize>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let runs = Arc::clone(runs);
    move |ctx| {
        Box::pin(async move {
            ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
            let _recorded = ctx
                .record(|| {
                    runs.fetch_add(1, Ordering::SeqCst);
                    b"1".to_vec()
                })
                .await?;
            ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

const STEP_ROWS: &str = "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
     WHERE workflow_run_id = $1 AND ended_at IS NOT NULL";

#[tokio::test]
async fn a_sleep_whose_due_wake_up_runs_twice_completes_once() {
    let h = fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let calls = Arc::new(AtomicUsize::new(0));
    let first = h
        .durable_turn_of(DURABLE, sleeps_then_records(&calls))
        .await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    assert!(
        h.claim_and_begin_wake_up(None).await.is_none(),
        "a sleep never wakes its run early"
    );
    h.advance_clock(3_601).await;
    let Some(BeginWakeUpOutcome::Begun(begun)) = h.claim_and_begin_wake_up(None).await else {
        panic!("the due wake-up begins");
    };
    let mut ended_after = Vec::new();
    for _copy in 0..2 {
        let report = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            sleeps_then_records(&calls),
        )
        .await
        .expect("the wake-up");
        ended_after.push((report.outcome, count_of(&h, STEP_ROWS, run).await));
    }
    assert!(
        matches!(ended_after[0].0, DurableTurnOutcome::Suspend { .. }),
        "the first copy: {:?}",
        ended_after[0].0
    );
    assert!(
        matches!(ended_after[1].0, DurableTurnOutcome::LostClaim),
        "the second copy finds the claim gone: {:?}",
        ended_after[1].0
    );
    assert_eq!(ended_after[0].1, ended_after[1].1, "the copy wrote no step");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the record ran once");
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_sleep_node_completes_once_when_its_due_wake_up_runs_twice() {
    let h = fixture().await;
    let run = h.start_graph(SLEEPING_GRAPH, 1, b"{}").await;
    let _build = h.pump_one_wake_up(None).await.expect("the build wake-up");
    assert!(
        h.claim_and_begin_wake_up(None).await.is_none(),
        "a sleep node never wakes its run early"
    );
    h.advance_clock(3_601).await;
    let entries =
        h.db.client()
            .query(
                "SELECT q.state, q.due_at::text, perennial.perennial_now()::text, r.state \
             FROM perennial.perennial_workflow_runs r \
             LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id WHERE r.id = $1",
                &[&run],
            )
            .await
            .expect("read the entry");
    let facts: Vec<String> = entries
        .iter()
        .map(|row| {
            format!(
                "entry state {:?} due {:?} now {:?} run state {:?}",
                row.get::<_, Option<i16>>(0),
                row.get::<_, Option<String>>(1),
                row.get::<_, Option<String>>(2),
                row.get::<_, Option<i16>>(3)
            )
        })
        .collect();
    assert!(!facts.is_empty(), "the run exists");
    let Some(BeginWakeUpOutcome::Begun(begun)) = h.claim_and_begin_wake_up(None).await else {
        panic!("the due wake-up begins: {facts:?}");
    };
    let outcomes = execute_twice(&h, &begun).await;
    assert!(
        !matches!(
            outcomes[0],
            GraphWakeUpOutcome::LostClaim | GraphWakeUpOutcome::RunAbsent
        ),
        "the first copy ran: {:?}",
        outcomes[0]
    );
    assert!(
        matches!(outcomes[1], GraphWakeUpOutcome::LostClaim),
        "the second copy writes nothing: {:?}",
        outcomes[1]
    );
    assert_eq!(
        count_of(&h, TASK_RUNS, run).await,
        1,
        "the step after the sleep started once"
    );
    let ends = "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
                WHERE workflow_run_id = $1 AND step_seq = 1 AND state = 4";
    assert_eq!(count_of(&h, ends, run).await, 1, "the sleep ended once");
    a_stale_generation_is_refused_by_the_claim_fence(&h, run, &begun).await;
    h.teardown().await;
}

/// Two guards hold a repeated wake-up: the step row that is already ended,
/// and the claim fence. This sees the fence alone: the entry of the run is
/// armed and claimed again (a newer generation), and a yield with the
/// generation of the first claim is refused and leaves the newer claim as it
/// was.
async fn a_stale_generation_is_refused_by_the_claim_fence(
    h: &GraphTestHarness,
    run: Uuid,
    stale: &BegunWakeUp,
) {
    let route_id = h
        .all_wake_up_routes()
        .into_iter()
        .find(|route| route.workflow_version_id == stale.workflow_version_id)
        .expect("the wake-up route of the run")
        .route_id;
    let armed_at = chrono::Utc::now();
    let no_run_limit_id: Option<i32> = None;
    let no_limit_key_digest: Option<Uuid> = None;
    let _armed: String =
        h.db.client()
            .query_one(
                "SELECT perennial.perennial_arm_wake_up($1, $2, $3, $4, $5, $6, $7)",
                &[
                    &run,
                    &stale.retention_class_id,
                    &route_id,
                    &50_i16,
                    &armed_at,
                    &no_run_limit_id,
                    &no_limit_key_digest,
                ],
            )
            .await
            .expect("arm the wake-up again")
            .get(0);
    let Some(BeginWakeUpOutcome::Begun(newer)) = h.claim_and_begin_wake_up(None).await else {
        panic!("the armed wake-up begins again");
    };
    assert!(newer.claim_generation > stale.claim_generation);
    let refused = yield_wake_up(
        &h.pool,
        StatementLog::Off,
        &YieldWakeUpRequest {
            workflow_run_id: run,
            retention_class_id: stale.retention_class_id,
            worker_id: stale.worker_id,
            claim_generation: stale.claim_generation,
            steps_recorded: 0,
            next_route_id: None,
        },
    )
    .await
    .expect("the stale yield");
    assert_eq!(
        refused,
        WakeUpReleaseOutcome::LostClaim,
        "the generation check refuses the older claim"
    );
    let held: (i16, i64) = {
        let row =
            h.db.client()
                .query_one(
                    "SELECT state, claim_generation FROM perennial.perennial_wake_up_queue \
                 WHERE workflow_run_id = $1",
                    &[&run],
                )
                .await
                .expect("the entry");
        (row.get(0), row.get(1))
    };
    assert_eq!(
        held,
        (2, newer.claim_generation),
        "the newer claim stays as it was"
    );
}

#[tokio::test]
async fn a_graph_child_start_run_twice_makes_one_child_run() {
    let h = fixture().await;
    let run = h.start_graph(PARENT_GRAPH, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(PARENT_GRAPH).await;
    let outcomes = execute_twice(&h, &begun).await;
    assert!(
        matches!(outcomes[1], GraphWakeUpOutcome::LostClaim),
        "the second copy finds the claim gone: {:?}",
        outcomes[1]
    );
    let children = "SELECT count(*) FROM perennial.perennial_workflow_runs \
                    WHERE parent_workflow_run_id = $1";
    assert_eq!(count_of(&h, children, run).await, 1, "one child run");
    let observer = h.db.connect().await;
    let stored: Uuid = observer
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the child run")
        .get(0);
    let minted = mint_child_workflow_run_id(run, run, 1).expect("a minted child id");
    assert_eq!(
        stored, minted,
        "the child id is minted from the run and the step"
    );
    h.teardown().await;
}

/// The member counts that a durable body read from a finished wait for all.
type AnswerCounts = Arc<Mutex<Vec<usize>>>;

/// Starts [`FAN_WIDTH`] queued steps and waits for all of them. Records the
/// member count of the answer in `answers` when the wait is complete.
async fn fans_out(
    ctx: &mut DurableContext,
    answers: AnswerCounts,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut members = Vec::with_capacity(FAN_WIDTH);
    for n in 0..FAN_WIDTH {
        let request = DurableTaskRequest::new("t.a", n.to_string().into_bytes());
        members.push(WaitMember::Step(ctx.start_task(request).await?));
    }
    match ctx.wait_all(&members, &[], until_hour()).await? {
        WaitAllAnswer::AllEnded { members } => {
            answers.lock().expect("answers").push(members.len());
            Ok(DurableBodyResult::Completed(
                members.len().to_string().into_bytes(),
            ))
        }
        other @ (WaitAllAnswer::EarlySignal { .. }
        | WaitAllAnswer::EarlyEndRequest { .. }
        | WaitAllAnswer::TimeReached { .. }) => {
            panic!("expected every member to end: {other:?}")
        }
    }
}

/// Claims and begins every queued step of the fixture's run.
async fn running_steps(h: &GraphTestHarness, count: usize) -> Vec<RunningTestAttempt> {
    let mut running = Vec::with_capacity(count);
    for _step in 0..count {
        running.push(h.claim_and_begin_one_task().await.expect("a queued step"));
    }
    running
}

/// Finishes `steps` with `outcome`, [`CONCURRENT_ENDS`] at the same time.
async fn finish_together(
    h: &GraphTestHarness,
    steps: &[RunningTestAttempt],
    outcome: &TaskHandlerOutcome,
) {
    for chunk in steps.chunks(CONCURRENT_ENDS) {
        join_all(
            chunk
                .iter()
                .map(|step| h.finish_running_attempt(step, outcome.clone(), None)),
        )
        .await;
    }
}

/// The turns of every due wake-up of `workflow`, each run with the code that
/// `body_of` builds. A turn that only records facts (a bookkeeping slice)
/// suspends again.
async fn run_due_turns<B>(
    h: &GraphTestHarness,
    workflow: &str,
    body_of: B,
) -> Vec<DurableTurnOutcome>
where
    B: Fn() -> Box<dyn for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send>,
{
    let mut outcomes = Vec::new();
    while outcomes.len() < TURN_BOUND {
        let Some(begun) = try_begin_wake_up_of(h, workflow).await else {
            return outcomes;
        };
        let report = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            body_of(),
        )
        .await
        .expect("durable wake-up");
        outcomes.push(report.outcome);
    }
    panic!("more than {TURN_BOUND} wake-ups are due for {workflow}");
}

fn completed_turns(outcomes: &[DurableTurnOutcome]) -> usize {
    outcomes
        .iter()
        .filter(|outcome| matches!(outcome, DurableTurnOutcome::Completed { .. }))
        .count()
}

#[tokio::test]
async fn a_wait_all_of_one_hundred_steps_that_end_at_once_resumes_the_code_once_with_every_outcome()
{
    let h = fixture().await;
    let run = h.start_graph(FAN, 1, b"{}").await;
    let answers: AnswerCounts = Arc::default();
    let fan_body = || {
        let answers = Arc::clone(&answers);
        let body: Box<dyn for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send> =
            Box::new(move |ctx| Box::pin(fans_out(ctx, answers)));
        body
    };
    let first = run_due_turns(&h, FAN, &fan_body).await;
    assert!(matches!(first[0], DurableTurnOutcome::Suspend { .. }));
    let running = running_steps(&h, FAN_WIDTH).await;
    let ok = TaskHandlerOutcome::Completed(b"1".to_vec());

    finish_together(&h, &running[..FAN_WIDTH - 1], &ok).await;
    let while_one_is_open = run_due_turns(&h, FAN, &fan_body).await;
    assert_eq!(completed_turns(&while_one_is_open), 0);
    assert!(
        answers.lock().expect("answers").is_empty(),
        "the code reads no answer while one step is open"
    );

    finish_together(&h, &running[FAN_WIDTH - 1..], &ok).await;
    let when_complete = run_due_turns(&h, FAN, &fan_body).await;
    assert_eq!(completed_turns(&when_complete), 1, "the run ends once");
    assert_eq!(
        *answers.lock().expect("answers"),
        vec![FAN_WIDTH],
        "the code resumes once, with every outcome"
    );
    assert!(run_due_turns(&h, FAN, &fan_body).await.is_empty());
    let result = h.read_run(run, None).await;
    assert_eq!(
        result.result_or_error,
        Some(DecodedValue::Decoded(FAN_WIDTH.to_string().into_bytes())),
        "the wake-up read every outcome"
    );
    h.teardown().await;
}

/// Starts [`STOPPED_STEPS`] queued steps and one more; waits for the more;
/// then stops the first ones and waits for all of them. Records the member
/// count of the last answer in `answers`.
async fn stops_then_waits(
    ctx: &mut DurableContext,
    answers: AnswerCounts,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut stopped = Vec::with_capacity(STOPPED_STEPS);
    for n in 0..STOPPED_STEPS {
        let request = DurableTaskRequest::new("t.a", n.to_string().into_bytes());
        stopped.push(ctx.start_task(request).await?);
    }
    let gate = ctx
        .start_task(DurableTaskRequest::new("t.b", b"1".to_vec()))
        .await?;
    ctx.wait_first(&[WaitMember::Step(gate)], until_hour())
        .await?;
    ctx.stop_steps(&stopped).await?;
    let members: Vec<WaitMember> = stopped.into_iter().map(WaitMember::Step).collect();
    if let WaitAllAnswer::AllEnded { members } = ctx.wait_all(&members, &[], until_hour()).await? {
        answers.lock().expect("answers").push(members.len());
    }
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_stop_steps_resumes_the_code_once_when_the_stopped_steps_end() {
    let h = fixture().await;
    let run = h.start_graph(FAN, 1, b"{}").await;
    let answers: AnswerCounts = Arc::default();
    let stop_body = || {
        let answers = Arc::clone(&answers);
        let body: Box<dyn for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send> =
            Box::new(move |ctx| Box::pin(stops_then_waits(ctx, answers)));
        body
    };
    let first = run_due_turns(&h, FAN, &stop_body).await;
    assert!(matches!(first[0], DurableTurnOutcome::Suspend { .. }));
    let running = running_steps(&h, STOPPED_STEPS + 1).await;
    let gate = running
        .iter()
        .find(|step| step.claimed.task_name == "t.b")
        .expect("the gate step");
    h.finish_running_attempt(gate, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let stopping = run_due_turns(&h, FAN, &stop_body).await;
    assert_eq!(completed_turns(&stopping), 0);
    let stopped: Vec<&RunningTestAttempt> = running
        .iter()
        .filter(|step| step.claimed.task_name == "t.a")
        .collect();
    let stop_requests = "SELECT count(*) FROM perennial.perennial_attempt_queue \
                         WHERE workflow_run_id = $1 AND state = 5";
    assert_eq!(
        count_of(&h, stop_requests, run).await,
        i64::try_from(STOPPED_STEPS).expect("a count"),
        "each stopped step has its stop requested"
    );
    let cancelled = TaskHandlerOutcome::fail("TASK_CANCELLED", "stopped");
    for step in &stopped[..STOPPED_STEPS - 1] {
        h.finish_running_attempt(step, cancelled.clone(), None)
            .await;
    }
    let while_one_is_open = run_due_turns(&h, FAN, &stop_body).await;
    assert_eq!(completed_turns(&while_one_is_open), 0);
    assert!(
        answers.lock().expect("answers").is_empty(),
        "the code reads no answer while one stopped step is open"
    );
    h.finish_running_attempt(stopped[STOPPED_STEPS - 1], cancelled, None)
        .await;
    let when_complete = run_due_turns(&h, FAN, &stop_body).await;
    assert_eq!(completed_turns(&when_complete), 1, "the run ends once");
    assert_eq!(
        *answers.lock().expect("answers"),
        vec![STOPPED_STEPS],
        "the code resumes once, with the exact count"
    );
    assert!(run_due_turns(&h, FAN, &stop_body).await.is_empty());
    h.teardown().await;
}

/// Executes the wake-up `begun` as two copies, one after the other.
async fn execute_twice(h: &GraphTestHarness, begun: &BegunWakeUp) -> Vec<GraphWakeUpOutcome> {
    let mut outcomes = Vec::new();
    for _copy in 0..2 {
        outcomes.push(
            execute_graph_wake_up(
                &h.pool,
                StatementLog::Off,
                None,
                begun,
                &h.builders,
                h.wake_up_options.clone(),
                None,
            )
            .await
            .expect("the wake-up"),
        );
    }
    outcomes
}

/// The resume of a paused durable run unparks its step tasks, which wait on
/// one route, and owes one notice on that route, not one per step task.
#[tokio::test]
async fn a_resume_that_unparks_the_step_tasks_of_a_durable_run_owes_one_notice_per_route() {
    use perennial_core_store::test_support::LogCapture;
    use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
    use perennial_core_store::workflow_engine::started_entries::ROOT_ROUTE_NOTICES_OWE;
    let h = fixture().await;
    let run = h.start_graph(FAN, 1, b"{}").await;
    let answers: AnswerCounts = Arc::default();
    let fan_body = || {
        let answers = Arc::clone(&answers);
        let body: Box<dyn for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send> =
            Box::new(move |ctx| Box::pin(fans_out(ctx, answers)));
        body
    };
    let _first = run_due_turns(&h, FAN, &fan_body).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let _pause_follow_up = run_due_turns(&h, FAN, &fan_body).await;
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let begun = try_begin_wake_up_of(&h, FAN)
        .await
        .expect("the resume wake-up");
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let _report = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Info,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            fan_body(),
        )
        .await
        .expect("the resume wake-up");
    }
    let notices = capture
        .events()
        .iter()
        .filter(|event| event.field("statement") == Some(ROOT_ROUTE_NOTICES_OWE))
        .count();
    assert_eq!(
        notices, 1,
        "one notice statement for {FAN_WIDTH} step tasks"
    );
    h.teardown().await;
}
