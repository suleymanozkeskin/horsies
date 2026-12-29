//! Live PostgreSQL tests of the calls that name a step task run or a hook task
//! run by its id: the reads, the wait and the cancel of a durable function,
//! and the rerun. Such a run is in the retention class of its workflow run.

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

use serde_json::json;
use uuid::Uuid;

use super::tests::harness;
use crate::broker::client_family::ClientFamily;
use crate::broker::task_run_cancel::CancelScope;
use crate::catalog::RunEndKind;
use crate::core::config::app_databases::AppDatabaseName;
use crate::operations::reads::public_state::{PublicTaskRunLifecycle, PublicTaskRunState};
use crate::operations::wire::families::sends::test_support::{call, client_on};
use crate::operations::wire::{WireCall, WireReply};
use crate::workflow_engine::change_waiters::{ObservedFact, SeenToken, TaskEndOutcome};
use crate::workflow_engine::durable::expected_run::RefDefinition;
use crate::workflow_engine::durable::recorded_calls::{
    RecordedRead, RecordedReadTargetRequest, RecordedReadWhat, RecordedTaskRunCancel, TaskRunTarget,
};
use crate::workflow_engine::durable::waits::{
    AfterOfMember, ChangeAnswer, ChangeOfMemberRequest, TaskFactOfMember, WaitFirstAnswer,
    WaitMemberRequest, WaitUntil, WatchedFactRequest,
};
use crate::workflow_engine::durable::{
    DatabaseStepConfig, DatabaseStepTarget, DurableBodyResult, DurableContext, DurableTurnOutcome,
};
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::port_tests::support::{
    plain_stored, DurableBodyFuture, GraphTestHarness, TaskHandlerOutcome,
};

/// The harness of the hook tests: see [`harness`].
pub(crate) async fn hooked_harness() -> GraphTestHarness {
    harness().await
}

/// The step task run and the hook task run of one run of `wf.with_hooks`.
pub(crate) struct EndedRuns {
    pub(crate) step: Uuid,
    pub(crate) hook: Uuid,
}

fn failure() -> TaskHandlerOutcome {
    TaskHandlerOutcome::fail("BOOM", "it broke")
}

/// Runs `wf.with_hooks` to its end. Its one step ends as `step`, and its hook
/// task run fails.
pub(crate) async fn ended_runs(h: &GraphTestHarness, step: TaskHandlerOutcome) -> EndedRuns {
    let _run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let step_run = h.claim_and_begin_one_task().await.expect("the step run");
    h.finish_running_attempt(&step_run, step, None).await;
    let _ended = h.pump_one_wake_up(None).await.expect("end wake-up");
    let hook_run = h.claim_and_begin_one_task().await.expect("the hook run");
    assert_eq!(hook_run.claimed.origin, 6, "a run hook");
    h.finish_running_attempt(&hook_run, failure(), None).await;
    EndedRuns {
        step: step_run.claimed.task_run_id,
        hook: hook_run.claimed.task_run_id,
    }
}

/// The failed hook task run of a run of `wf.with_hooks`.
pub(crate) async fn failed_hook_run(h: &GraphTestHarness) -> Uuid {
    let completed = TaskHandlerOutcome::Completed(b"7".to_vec());
    ended_runs(h, completed).await.hook
}

/// Runs a new run of the durable function `dur.main` with `body`, to its
/// completed end.
async fn run_durable<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let _run = h.start_graph("dur.main", 1, b"{}").await;
    let report = h.durable_turn_of("dur.main", body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        report.outcome
    );
}

/// Whether `state` is the state of the run `run`, which ended as `outcome`.
fn ended_as(state: &PublicTaskRunState, run: Uuid, outcome: RunEndKind) -> bool {
    matches!(
        &state.state,
        PublicTaskRunLifecycle::Ended(end) if end.task_run_id == run && end.outcome == outcome
    )
}

#[tokio::test]
async fn a_durable_function_reads_the_state_of_a_step_run_and_of_a_hook_run_by_their_ids() {
    let h = harness().await;
    let completed = TaskHandlerOutcome::Completed(b"7".to_vec());
    let EndedRuns { step, hook } = ended_runs(&h, completed).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let reads = Arc::clone(&seen);
    run_durable(&h, move |ctx| {
        Box::pin(async move {
            for (run, task_name) in [(step, "t.a"), (hook, "t.hook")] {
                let target = RecordedReadTargetRequest::TaskRun {
                    run: TaskRunTarget::NotKnown(run),
                    expected: RefDefinition::Named(task_name.to_owned()),
                };
                let read = ctx
                    .read_other_run_at_target(target, RecordedReadWhat::State)
                    .await?;
                reads.lock().expect("the reads").push(read);
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let seen = std::mem::take(&mut *seen.lock().expect("the reads"));
    assert!(
        matches!(
            seen.as_slice(),
            [RecordedRead::TaskState { state: of_step }, RecordedRead::TaskState { state: of_hook }]
                if ended_as(of_step, step, RunEndKind::Completed)
                    && ended_as(of_hook, hook, RunEndKind::Failed)
        ),
        "the step run {step} completed and the hook run {hook} failed: {seen:?}"
    );
    h.teardown().await;
}

/// The end row of a step run holds no result: the outcome row of the step
/// does.
#[tokio::test]
async fn a_durable_wait_for_the_end_of_a_step_run_by_its_id_answers_the_result_of_the_step() {
    let h = harness().await;
    let completed = TaskHandlerOutcome::Completed(b"7".to_vec());
    let step = ended_runs(&h, completed).await.step;
    let seen = Arc::new(Mutex::new(None));
    let answer = Arc::clone(&seen);
    run_durable(&h, move |ctx| {
        Box::pin(async move {
            let end_of_step = WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
                watched: WatchedFactRequest::TaskRun {
                    run: TaskRunTarget::NotKnown(step),
                    expected: RefDefinition::NotKnown,
                    fact: TaskFactOfMember::End,
                },
                after: AfterOfMember::Seen(SeenToken::NotSeenYet),
            });
            let hour = GraphTimerTarget::after_duration(Duration::from_secs(3_600));
            let first = ctx
                .wait_first_at_target(
                    &[end_of_step],
                    WaitUntil::Bound(hour),
                    crate::workflow_engine::durable::waits::OtherMembers::LetRun,
                )
                .await?;
            *answer.lock().expect("the answer") = Some(first);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let seen = seen.lock().expect("the answer").take();
    let result = match &seen {
        Some(WaitFirstAnswer::Changed {
            answer:
                ChangeAnswer::Observed(ObservedFact::TaskEnded {
                    outcome: TaskEndOutcome::Completed,
                    stored_result,
                    ..
                }),
            ..
        }) => stored_result.clone(),
        _ => None,
    };
    assert_eq!(
        result,
        Some(plain_stored(b"7")),
        "the step run {step} completed with 7: {seen:?}"
    );
    h.teardown().await;
}

/// Cancels the task run `run` by its id from a new durable run, and gives the
/// recorded answer.
async fn cancelled_by_id(h: &GraphTestHarness, run: Uuid) -> Option<RecordedTaskRunCancel> {
    let seen = Arc::new(Mutex::new(None));
    let answer = Arc::clone(&seen);
    run_durable(h, move |ctx| {
        Box::pin(async move {
            let target = TaskRunTarget::NotKnown(run);
            let recorded = ctx
                .cancel_task_run_at_target(target.into(), CancelScope::StopIfRunning, "not needed")
                .await?;
            *answer.lock().expect("the answer") = Some(recorded);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let mut answer = seen.lock().expect("the answer");
    answer.take()
}

/// The task run of the workflow run `run` with the origin `origin` (4 a step
/// run, 6 a run hook).
async fn task_run_of(h: &GraphTestHarness, run: Uuid, origin: i16) -> Uuid {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND origin = $2",
            &[&run, &origin],
        )
        .await
        .expect("one task run of the origin")
        .get(0)
}

#[tokio::test]
async fn a_durable_cancel_by_id_names_the_workflow_run_of_a_step_run_and_cancels_a_hook_run() {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let step = task_run_of(&h, run, 4).await;
    assert_eq!(
        cancelled_by_id(&h, step).await,
        Some(RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun {
            workflow_run_id: run
        }),
        "the workflow run {run} commands its step run {step}"
    );

    let running = h.claim_and_begin_one_task().await.expect("the step run");
    let completed = TaskHandlerOutcome::Completed(b"7".to_vec());
    h.finish_running_attempt(&running, completed, None).await;
    let _ended = h.pump_one_wake_up(None).await.expect("end wake-up");
    let hook = task_run_of(&h, run, 6).await;
    let cancelled = cancelled_by_id(&h, hook).await;
    assert!(
        matches!(cancelled, Some(RecordedTaskRunCancel::Applied { .. })),
        "the hook run {hook} waits for its attempt: {cancelled:?}"
    );
    h.teardown().await;
}

/// The retention class of the one rerun of `source`; `None` when no rerun of
/// it was written.
async fn class_of_rerun(h: &GraphTestHarness, source: Uuid) -> Option<i16> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE rerun_of_task_run_id = $1",
            &[&source],
        )
        .await
        .expect("read the rerun")
        .map(|row| row.get(0))
}

fn text_of(reply: &WireReply) -> String {
    match reply {
        WireReply::Answered { meta, .. } | WireReply::Refused { meta } => {
            String::from_utf8_lossy(meta).into_owned()
        }
    }
}

/// The new run of a rerun has no workflow run, so it cannot be in the class
/// of its source.
#[tokio::test]
async fn a_rerun_of_a_failed_step_run_and_of_a_failed_hook_run_takes_the_class_of_its_task() {
    let h = harness().await;
    let EndedRuns { step, hook } = ended_runs(&h, failure()).await;
    let client = client_on(h.db.url());
    for source in [hook, step] {
        let args = json!({ "source": source.to_string(), "reason": "the fix is deployed" });
        let reply = call(&client, "rerun_task_run", args, &[]).await;
        assert_eq!(
            class_of_rerun(&h, source).await,
            Some(h.task_class_id),
            "the rerun of {source}: {}",
            text_of(&reply)
        );
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_rerun_of_a_failed_hook_run_in_a_database_step_takes_the_class_of_its_task() {
    let h = harness().await;
    let hook = failed_hook_run(&h).await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&h.pool),
        app_database: AppDatabaseName::parse("main_db").expect("a database name"),
        ids: crate::client::IdClock::Wall,
    };
    let seen = Arc::new(Mutex::new(None));
    let answer = Arc::clone(&seen);
    run_durable(&h, move |ctx| {
        Box::pin(async move {
            let _step = ctx
                .database_step(
                    &target,
                    "db.write",
                    b"1".to_vec(),
                    DatabaseStepConfig::default(),
                    &[],
                    move |mut tx| {
                        let answer = Arc::clone(&answer);
                        Box::pin(async move {
                            let rerun = json!({ "source": hook.to_string(), "reason": "again" });
                            let args = json!({ "database": { "kind": "engine" }, "call": rerun });
                            let meta = json!({ "op": "rerun_task_run_in_caller", "args": args });
                            let call = WireCall {
                                meta: meta.to_string().into_bytes(),
                                values: Vec::new(),
                            };
                            let reply = tx.run_caller_wire(call, ClientFamily::Rust).await;
                            *answer.lock().expect("the reply") = Some(text_of(&reply));
                            Ok(b"2".to_vec())
                        })
                    },
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let reply = seen.lock().expect("the reply").take();
    assert_eq!(
        class_of_rerun(&h, hook).await,
        Some(h.task_class_id),
        "the rerun of {hook}: {reply:?}"
    );
    h.teardown().await;
}
