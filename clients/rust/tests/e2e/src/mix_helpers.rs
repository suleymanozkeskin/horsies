//! Helpers of the mode-mix scenarios (MIX-01, MIX-02, MIX-03) that are not in [`crate::mix`]: the pid of a recorded
//! body start, the wait for a workflow state change, the common stop-and-thread-body path, and the attempt reads.

use std::fmt::Debug;
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    Client, CommandOutcome, PerennialError, Reason, ReasonCode, RunDeadline, RunningSteps,
    StateChangeCause, StepFacts, StepKind, TaskRunFacts, TaskRunOpenCode, TaskRunRef, TaskRunState,
    WaitAnswer, WaitError, WorkflowRunEvent, WorkflowRunStateCode,
};
use serde::Serialize;

use crate::flt_helpers::task_status_within;
use crate::harness::wait_until;
use crate::invariants::{self, StepAddress, Waited};
use crate::ledger;
use crate::liveness::STEP_BOUND;
use crate::mix;
use crate::programs::claims::{self, Claim, IntakeRef};

/// The pid of the process that ran start `number` (1-based) of `body` for `key`.
pub async fn start_pid(url: &str, body: &str, key: &str, number: usize) -> u32 {
    let starts: Vec<ledger::BodyStart> = invariants::ledger_starts(url, Some(body))
        .await
        .into_iter()
        .filter(|start| start.key == key)
        .collect();
    assert!(
        starts.len() >= number,
        "{body} {key}: {} starts, start {number} wanted",
        starts.len()
    );
    starts[number - 1].pid
}

/// Start `intake` for `claim_id`; wait until the isolated scan and the thread score stand at their gates. Gives the
/// run and the two task runs of its steps.
pub async fn claim_at_its_gates(
    url: &str,
    app: &Client,
    claim_id: &str,
    hold_record: bool,
    deadline: Option<Duration>,
) -> (IntakeRef, claims::ScanRef, claims::ScoreRef) {
    let call = claims::intake_call(Claim {
        claim_id: claim_id.to_owned(),
        hold_record,
    });
    let root = match deadline {
        Some(deadline) => {
            mix::start_run(app, || call.clone().deadline(RunDeadline::After(deadline))).await
        }
        None => mix::start_run(app, || call.clone()).await,
    };
    let scan_id = mix::task_step_run_id(app, &root, claims::SCAN_STEP).await;
    let score_id = mix::task_step_run_id(app, &root, claims::SCORE_STEP).await;
    let scan_run = claims::scan_ref(scan_id);
    let score_run = claims::score_ref(score_id);
    let _scan_starts = mix::wait_body_starts(url, "scan", claim_id, 1).await;
    let _score_starts = mix::wait_body_starts(url, "score", claim_id, 1).await;
    (root, scan_run, score_run)
}

/// The common path of the cancel event and the deadline event: each `(gate, effect)` of `finished` opens and its
/// effect is applied, then the run is stopped (an operator cancel, or its own deadline, which the caller gave at the
/// start) while the thread body stands at `thread_gate`. The run is then ending and has not ended, and the stop
/// request reached `thread_run`; then the gate opens. Gives the time of the ENDING state change and the end of the run.
///
/// The next wake-up of the run writes the stop request, after the command wrote ENDING. A body that returns between the
/// two completes its step.
#[allow(clippy::too_many_arguments)]
pub async fn stop_run_while_thread_body_runs<W, In, T, E>(
    url: &str,
    app: &Client,
    root: &W,
    key: &str,
    by_cancel: bool,
    finished: &[(&str, &str)],
    thread_run: &TaskRunRef<In, T, E>,
    thread_gate: &str,
    thread_effect: &str,
) -> (DateTime<Utc>, Waited<W>)
where
    W: perennial::WorkflowRef,
    W::Output: Serialize,
    W::StateCode: Debug,
    W::Error: PerennialError,
    W::EndReason: Reason,
    W::CancelHow: Clone + From<RunningSteps>,
    TaskRunRef<In, T, E>: perennial::RunRef<Facts = TaskRunFacts>,
{
    for (gate, effect) in finished {
        match ledger::open_gate(url, gate).await {
            Ok(()) => {}
            Err(error) => panic!("open gate {gate}: {error}"),
        }
        mix::wait_effect(url, effect, key).await;
    }
    let cause = if by_cancel {
        let cancelled = app
            .cancel(
                root,
                W::CancelHow::from(RunningSteps::StopRunningSteps),
                "operator stops the run",
            )
            .await;
        assert!(
            matches!(cancelled, CommandOutcome::Applied { .. }),
            "the cancel: {cancelled:?}"
        );
        StateChangeCause::EndingByOperatorCancel
    } else {
        StateChangeCause::EndingByDeadline
    };
    let ending_at = mix::wait_state_change(app, root, WorkflowRunStateCode::Ending, cause).await;
    let stopping =
        task_status_within(app, thread_run, TaskRunOpenCode::Cancelling, STEP_BOUND).await;
    assert!(
        matches!(&stopping, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Cancelling),
        "no stop request reached the thread step: {stopping:?}"
    );
    mix::wait_not_ended(app, root).await;
    let applied = ledger::effects(url).await.expect("the ledger effects");
    assert!(
        !applied.iter().any(|effect| effect.effect == thread_effect),
        "the thread body ended before its gate opened"
    );
    match ledger::open_gate(url, thread_gate).await {
        Ok(()) => {}
        Err(error) => panic!("open gate {thread_gate}: {error}"),
    }
    (ending_at, app.wait(root, STEP_BOUND).await)
}

/// history_matches_effects: the thread body applied its effect `effect` of `key` after the run began to end; its
/// attempt ended after that and before the run's end event; the step ended cancelled.
pub async fn check_thread_step_ended_between<W, In, T, E>(
    url: &str,
    app: &Client,
    root: &W,
    thread_run: &TaskRunRef<In, T, E>,
    effect: &str,
    key: &str,
    ending_at: DateTime<Utc>,
) where
    W: perennial::WorkflowRef,
    TaskRunRef<In, T, E>: perennial::RunRef,
    <TaskRunRef<In, T, E> as perennial::RunRef>::EndReason: Reason,
{
    let events = invariants::history(app, root).await;
    let ended_at = mix::end_event_time(&events);
    let applied_at = mix::effect_time(url, effect, key).await;
    let attempts = invariants::attempts(app, thread_run).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    let attempt_ended_at = mix::attempt_ended_at(&attempts[0]);
    assert!(
        ending_at <= applied_at && applied_at <= attempt_ended_at && attempt_ended_at <= ended_at,
        "order broken: ending {ending_at}, effect {applied_at}, attempt end {attempt_ended_at}, run end {ended_at}"
    );
    let outcome = app.wait(thread_run, Duration::ZERO).await;
    match &outcome {
        Err(WaitError::NotCompleted(not_completed)) => {
            assert_eq!(
                Reason::code(&not_completed.reason),
                ReasonCode::CancelledByWorkflowEnding,
                "the thread step outcome"
            );
        }
        Ok(_) | Err(WaitError::Failed(_)) | Err(WaitError::NotRead(_)) => {
            panic!("the thread step outcome is not NotCompleted CancelledByWorkflowEnding")
        }
    }
}

/// The task run of the step or node `address` of `root`, once the step made it.
pub async fn wait_step_run_id<W: perennial::WorkflowRef>(
    app: &Client,
    root: &W,
    address: StepAddress<'_>,
    what: &str,
) -> perennial::RunId {
    wait_until(
        async || invariants::step_run_id(app, root, address).await,
        STEP_BOUND,
        what,
    )
    .await
}

/// Wait until `steps` holds an open step of `kind`.
pub async fn wait_open_step<W: perennial::WorkflowRef>(
    app: &Client,
    run: &W,
    kind: StepKind,
    what: &str,
) {
    wait_until(
        async || {
            let open = invariants::steps(app, run)
                .await
                .iter()
                .any(|step| matches!(step, StepFacts::Open(open) if open.kind == kind));
            open.then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

/// The end of `run` read as a completed value, or a panic with the wait answer.
pub async fn completed<W>(app: &Client, run: &W, bound: Duration) -> W::Output
where
    W: perennial::WorkflowRef,
    W::Output: Serialize,
    W::StateCode: Debug,
    W::Error: PerennialError,
    W::EndReason: Reason,
{
    match app.wait(run, bound).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!(
            "{}: did not complete within {} s: {}",
            run.id(),
            bound.as_secs(),
            invariants::wait_text::<W>(&other)
        ),
    }
}

/// Re-checks the reason code of a wait error against `code`.
pub fn has_reason_code<R>(waited: &Waited<R>, code: ReasonCode) -> bool
where
    R: perennial::RunRef,
    R::EndReason: Reason,
{
    match waited {
        Err(WaitError::NotCompleted(not_completed)) => Reason::code(&not_completed.reason) == code,
        Ok(_) | Err(WaitError::Failed(_)) | Err(WaitError::NotRead(_)) => false,
    }
}

/// The wake-up ends of a run as `(ended_at, steps_recorded, ended_how)`.
pub fn wake_up_ends(
    events: &[perennial::HistoryRow],
) -> Vec<(DateTime<Utc>, u32, perennial::WakeUpEndCode)> {
    events
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded {
                ended_at,
                steps_recorded,
                ended_how,
                ..
            } => Some((*ended_at, *steps_recorded, *ended_how)),
            _ => None,
        })
        .collect()
}
