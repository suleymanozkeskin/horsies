//! Tests of what a wait for first does with its other members: they go on, or
//! they are stopped before the wait answers.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use super::{OtherMembers, SignalArrival, WaitFirstAnswer, WaitMemberRequest, WaitUntil};
use crate::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext,
    DurableHandle, DurableRunOptions, DurableSleepRequest, DurableStepOutcome, DurableTaskRequest,
    DurableTurnOutcome, DurableWakeUpReport,
};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use perennial_core_model::catalog::{CancelCause, QuarantineReason, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const RACE: &str = "dur.race";
const CHILD: &str = "dur.race_child";
const BOUND: Duration = Duration::from_secs(60);
const PAST_BOUND_SECONDS: i64 = 61;
const HOUR: Duration = Duration::from_secs(3_600);

/// The kinds of the journal (`perennial_workflow_run_steps.kind`).
const QUEUED_TASK: i16 = 1;
const WAIT_FIRST: i16 = 13;
const STOP_STEPS: i16 = 15;

type Answers = Arc<Mutex<Vec<String>>>;

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

async fn fixture() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_workflow(durable(RACE))
        .with_workflow(durable(CHILD));
    let harness = GraphTestHarness::new(config).await;
    harness.install_test_clock().await;
    harness
}

fn until_bound() -> WaitUntil {
    WaitUntil::Bound(GraphTimerTarget::after_duration(BOUND))
}

fn step(handle: DurableHandle) -> WaitMemberRequest {
    WaitMemberRequest::Step(handle)
}

fn word(answer: &WaitFirstAnswer) -> String {
    match answer {
        WaitFirstAnswer::StepEnded { member, .. } => format!("step {member}"),
        WaitFirstAnswer::SignalReceived { member, .. } => format!("signal {member}"),
        WaitFirstAnswer::EndRequested { member, .. } => format!("end request {member}"),
        WaitFirstAnswer::Changed { member, .. } => format!("change {member}"),
        WaitFirstAnswer::TimeReached { .. } => "time".to_owned(),
    }
}

/// Starts two task steps, waits for the first of them with `others`, notes the
/// answer, and completes.
async fn races(
    ctx: &mut DurableContext,
    others: OtherMembers,
    answers: Answers,
) -> Result<DurableBodyResult, DurableBodyError> {
    let first = ctx
        .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
        .await?;
    let second = ctx
        .start_task(DurableTaskRequest::new("t.b", b"2".to_vec()))
        .await?;
    let members = [step(first), step(second)];
    let answer = ctx
        .wait_first_at_target(&members, until_bound(), others)
        .await?;
    answers.lock().expect("answers").push(word(&answer));
    match others {
        OtherMembers::Stop => {
            let outcome = ctx.await_step(second)?;
            assert!(
                matches!(
                    outcome,
                    DurableStepOutcome::Cancelled {
                        cancel_cause: Some(CancelCause::StoppedByWorkflowCode),
                        ..
                    } | DurableStepOutcome::Failed { .. }
                ),
                "the wait answers after the other member ended, got {outcome:?}"
            );
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        }
        OtherMembers::LetRun => {
            ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        }
    }
}

async fn race_turn(
    h: &GraphTestHarness,
    others: OtherMembers,
    answers: &Answers,
) -> DurableTurnOutcome {
    let answers = Arc::clone(answers);
    let report = h
        .durable_turn_of(RACE, move |ctx| Box::pin(races(ctx, others, answers)))
        .await;
    report.outcome
}

async fn run_begun<F>(h: &GraphTestHarness, begun: &BegunWakeUp, body: F) -> DurableWakeUpReport
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let options = DurableRunOptions::for_test_url(h.db.url());
    let pool = Arc::clone(&h.pool);
    run_durable_wake_up(pool, StatementLog::Off, begun, &options, body)
        .await
        .expect("durable wake-up")
}

/// Claims and begins the next task attempt of the queue.
async fn begin(h: &GraphTestHarness) -> RunningTestAttempt {
    h.claim_and_begin_one_task()
        .await
        .expect("a claimable task attempt")
}

async fn complete(h: &GraphTestHarness, running: &RunningTestAttempt) {
    h.finish_running_attempt(running, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
}

/// The kind of each step of the journal of `run`, in order, and whether it ended.
async fn journal(h: &GraphTestHarness, run: Uuid) -> Vec<(i16, bool)> {
    h.db.connect()
        .await
        .query(
            "SELECT kind, ended_at IS NOT NULL FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("the journal")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The states of the queue entries of the steps of `run`: 1 waits, 3 runs, 5 is
/// asked to stop.
async fn queue_states(h: &GraphTestHarness, run: Uuid) -> Vec<i16> {
    h.db.connect()
        .await
        .query(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the queue entries")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn a_wait_that_stops_its_other_members_cancels_the_step_that_did_not_come_first() {
    let h = fixture().await;
    let run = h.start_graph(RACE, 1, b"{}").await;
    let answers = Answers::default();
    let first = race_turn(&h, OtherMembers::Stop, &answers).await;
    assert!(matches!(first, DurableTurnOutcome::Suspend { .. }));

    let winner = begin(&h).await;
    assert_eq!(winner.claimed.task_name, "t.a");
    complete(&h, &winner).await;
    let second = race_turn(&h, OtherMembers::Stop, &answers).await;
    assert!(
        matches!(second, DurableTurnOutcome::Completed { .. }),
        "the body goes on with no open step: {second:?}"
    );
    assert_eq!(*answers.lock().expect("answers"), vec!["step 0"]);
    assert_eq!(
        journal(&h, run).await,
        vec![
            (QUEUED_TASK, true),
            (QUEUED_TASK, true),
            (WAIT_FIRST, true),
            (STOP_STEPS, true)
        ]
    );
    assert_eq!(queue_states(&h, run).await, Vec::<i16>::new());
    h.teardown().await;
}

#[tokio::test]
async fn a_wait_that_lets_its_other_members_run_records_no_stop() {
    let h = fixture().await;
    let run = h.start_graph(RACE, 1, b"{}").await;
    let answers = Answers::default();
    let _first = race_turn(&h, OtherMembers::LetRun, &answers).await;
    let winner = begin(&h).await;
    complete(&h, &winner).await;
    let _second = race_turn(&h, OtherMembers::LetRun, &answers).await;
    assert_eq!(*answers.lock().expect("answers"), vec!["step 0"]);
    let kinds: Vec<i16> = journal(&h, run).await.iter().map(|step| step.0).collect();
    assert!(!kinds.contains(&STOP_STEPS), "got {kinds:?}");
    assert_eq!(queue_states(&h, run).await, vec![1], "the other step waits");
    h.teardown().await;
}

/// The time bound stops every step member. The body does not go on beside an
/// attempt that runs: the wait answers when the stopped attempt has ended.
#[tokio::test]
async fn a_wait_whose_time_passes_answers_when_the_running_members_that_it_stopped_have_ended() {
    let h = fixture().await;
    let run = h.start_graph(RACE, 1, b"{}").await;
    let answers = Answers::default();
    let _first = race_turn(&h, OtherMembers::Stop, &answers).await;
    let running = [begin(&h).await, begin(&h).await];
    h.advance_clock(PAST_BOUND_SECONDS).await;

    let at_the_bound = race_turn(&h, OtherMembers::Stop, &answers).await;
    assert!(matches!(at_the_bound, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(queue_states(&h, run).await, vec![5, 5]);
    assert!(
        answers.lock().expect("answers").is_empty(),
        "the body gets no answer while a stopped attempt runs"
    );

    for attempt in &running {
        let stopped = TaskHandlerOutcome::fail("TASK_CANCELLED", "stopped");
        h.finish_running_attempt(attempt, stopped, None).await;
    }
    let after = race_turn(&h, OtherMembers::Stop, &answers).await;
    assert!(
        matches!(after, DurableTurnOutcome::Completed { .. }),
        "got {after:?}"
    );
    assert_eq!(*answers.lock().expect("answers"), vec!["time"]);
    h.teardown().await;
}

/// A process that dies between the record of the end of the wait and the record
/// of the stop: the other step is still open, and the next execution of the
/// wake-up replays the wait and stops it before the body goes on.
#[tokio::test]
async fn a_crash_between_the_end_of_the_wait_and_the_stop_is_repaired_by_the_replay() {
    let h = fixture().await;
    let run = h.start_graph(RACE, 1, b"{}").await;
    let answers = Answers::default();
    let _first = race_turn(&h, OtherMembers::Stop, &answers).await;
    let winner = begin(&h).await;
    complete(&h, &winner).await;

    let begun = h.begin_next_wake_up_of(RACE).await;
    let (started, in_the_body) = tokio::sync::oneshot::channel::<()>();
    let dies = run_begun(&h, &begun, move |_ctx| {
        Box::pin(async move {
            started.send(()).expect("the test waits for the body");
            std::future::pending::<()>().await;
            Ok(DurableBodyResult::Yield)
        })
    });
    tokio::select! {
        ended = dies => panic!("the body waits for ever, and the wake-up ended: {ended:?}"),
        seen = in_the_body => seen.expect("the body started"),
    }
    assert_eq!(
        journal(&h, run).await,
        vec![
            (QUEUED_TASK, true),
            (QUEUED_TASK, false),
            (WAIT_FIRST, true)
        ],
        "the wait ended, and no stop is recorded"
    );
    assert_eq!(queue_states(&h, run).await, vec![1]);

    let again_answers = Arc::clone(&answers);
    let again = run_begun(&h, &begun, move |ctx| {
        Box::pin(races(ctx, OtherMembers::Stop, again_answers))
    })
    .await;
    assert!(
        matches!(again.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        again.outcome
    );
    assert_eq!(*answers.lock().expect("answers"), vec!["step 0"]);
    assert_eq!(queue_states(&h, run).await, Vec::<i16>::new());
    assert_eq!(journal(&h, run).await.len(), 4);
    h.teardown().await;
}

#[tokio::test]
async fn a_changed_option_in_a_replay_is_a_changed_call() {
    let h = fixture().await;
    let run = h.start_graph(RACE, 1, b"{}").await;
    let answers = Answers::default();
    let _first = race_turn(&h, OtherMembers::LetRun, &answers).await;
    let winner = begin(&h).await;
    complete(&h, &winner).await;
    let changed = race_turn(&h, OtherMembers::Stop, &answers).await;
    assert!(
        matches!(
            changed,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::JournalMismatch | QuarantineReason::StepInputChanged,
                ..
            }
        ),
        "got {changed:?}"
    );
    assert_eq!(queue_states(&h, run).await, vec![1], "nothing was stopped");
    h.teardown().await;
}

/// A child run gets its cancel, and the wait answers after the child ended.
#[tokio::test]
async fn a_wait_whose_time_passes_cancels_its_child_run() {
    let h = fixture().await;
    let _run = h.start_graph(RACE, 1, b"{}").await;
    let child: Arc<Mutex<Option<Uuid>>> = Arc::default();
    let answers = Answers::default();
    let body = || {
        let (child, answers) = (Arc::clone(&child), Arc::clone(&answers));
        let body: Box<dyn for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send> =
            Box::new(move |ctx| {
                Box::pin(async move {
                    let started = ctx
                        .start_child(DurableChildRequest::new(CHILD, b"{}".to_vec()))
                        .await?;
                    *child.lock().expect("child") = started.child_workflow_run_id;
                    let answer = ctx
                        .wait_first_at_target(&[step(started)], until_bound(), OtherMembers::Stop)
                        .await?;
                    answers.lock().expect("answers").push(word(&answer));
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                })
            });
        body
    };
    let _first = h.durable_turn_of(RACE, body()).await;
    h.advance_clock(PAST_BOUND_SECONDS).await;
    let stopping = h.durable_turn_of(RACE, body()).await;
    assert!(
        matches!(stopping.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        stopping.outcome
    );
    // The cancel waits in the inbox of the child, and the child ends at its own wake-up.
    let _child_turn = h
        .durable_turn_of(CHILD, |_ctx| {
            Box::pin(async { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
        })
        .await;
    let child_run = child.lock().expect("child").expect("a child run");
    let ended = h.read_run(child_run, None).await.run.state;
    assert_eq!(ended, WorkflowRunState::Cancelled);
    let after = h.durable_turn_of(RACE, body()).await;
    assert!(
        matches!(after.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        after.outcome
    );
    assert_eq!(*answers.lock().expect("answers"), vec!["time"]);
    h.teardown().await;
}

/// A wait with no step member has nothing to stop: it records no stop.
#[tokio::test]
async fn a_wait_with_no_step_member_records_no_stop() {
    let h = fixture().await;
    let run = h.start_graph(RACE, 1, b"{}").await;
    let _first = h.durable_turn_of(RACE, waits_for_the_end_request).await;
    h.advance_clock(PAST_BOUND_SECONDS).await;
    let after = h.durable_turn_of(RACE, waits_for_the_end_request).await;
    assert!(matches!(
        after.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(journal(&h, run).await, vec![(WAIT_FIRST, true)]);
    h.teardown().await;
}

fn waits_for_the_end_request(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let member = WaitMemberRequest::Signal(SignalArrival::EndRequest);
        let answer = ctx
            .wait_first_at_target(&[member], until_bound(), OtherMembers::Stop)
            .await?;
        assert!(matches!(answer, WaitFirstAnswer::TimeReached { .. }));
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}
