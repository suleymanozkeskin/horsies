//! Scenario DUR-03, the other members of a first wait: `Unfinished::Stop` answers when the slow step has ended,
//! after the signal, after the time bound, and through the kill of two workers; with `Unfinished::LetRun` the body goes on beside
//! the slow step.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptEnded, AttemptFacts, CancelCause, Client, RunEndKind, SignalOutcome,
    StepError, StepFacts, StepKind, TaskRunState, WaitAnswer, WaitError,
    sets::{NodeEndCancel, NodeEndReason, TaskRunEndCancel, TaskRunEndReason},
};
use perennial_e2e::flt_helpers::{RECOVERED_WORK_BOUND, check_fresh_read, start_run};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, child_run, wait_body_keys, wait_effect_keys,
    wait_for_end,
};
use perennial_e2e::invariants::{
    self, LostWakeUpExpectation, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::raced_waits::{
    self as program, DECIDED, Decided, EndsBy, FOLLOW, Others, RaceIn, RaceRef, Raced, SAW_STOP,
    SHORT_WINDOW, SLOW, StepRef, WIND_DOWN,
};
use perennial_e2e::programs::reviews::{Done, gate_name};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::sch_helpers::pass_database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const LABEL: &str = "R1";

/// The key of the effect `saw_stop`: the slow body saw a stop request with the cause of a step that workflow code
/// stopped.
const STOP_SEEN: &str = "R1:STOPPED_BY_WORKFLOW_CODE";
const SLOW_STEP: u32 = 1;

/// How long the slow step is held at one place while the test looks at the body. The step `follow` starts within a claim
/// of the queue after the wait answers, so a body that does not wait for the end of the slow step starts it in this time.
const STILL_SPAN: chrono::Duration = chrono::Duration::seconds(3);

const STOPPED_JOURNAL: [StepKind; 4] = [
    StepKind::Task,
    StepKind::WaitForFirst,
    StepKind::StopSteps,
    StepKind::Task,
];
const LET_RUN_JOURNAL: [StepKind; 3] = [StepKind::Task, StepKind::WaitForFirst, StepKind::Task];

fn answer_of(ends_by: EndsBy) -> &'static str {
    match ends_by {
        EndsBy::Signal => "SIGNAL go",
        EndsBy::Time => "TIME",
    }
}

fn kinds_of(steps: &[StepFacts]) -> Vec<StepKind> {
    steps.iter().map(StepFacts::kind).collect()
}

fn has_ended(step: &StepFacts) -> bool {
    matches!(step, StepFacts::Ended(_))
}

async fn open_gate(url: &str, stage: &str) {
    ledger::open_gate(url, &gate_name(stage, LABEL))
        .await
        .unwrap_or_else(|error| panic!("open the gate of {stage}: {error}"));
}

/// Starts the race, waits until the slow body stands at its gate, and sends the signal when the signal ends the wait.
async fn start_race(
    app: &Client,
    url: &str,
    mode: Mode,
    ends_by: EndsBy,
    others: Others,
) -> RaceRef {
    let run = start_run(app, || {
        program::race_call(
            mode,
            RaceIn {
                label: LABEL.to_owned(),
                ends_by,
                others,
            },
        )
    })
    .await;
    wait_body_keys(url, SLOW, &[LABEL], 1).await;
    match ends_by {
        EndsBy::Signal => {
            let go = DECIDED.with(Decided {
                choice: "go".to_owned(),
            });
            let signaled = app.signal(&run, go).await;
            assert!(
                matches!(signaled, SignalOutcome::Signaled(_)),
                "the signal: {signaled:?}"
            );
        }
        EndsBy::Time => {}
    }
    run
}

/// The slow body saw its stop request and has not ended: the wait has ended, its stop is recorded and open, and the body
/// did not go on.
async fn check_body_waits_for_the_stopped_step(app: &Client, run: &RaceRef, url: &str) {
    wait_effect_keys(url, SAW_STOP, &[STOP_SEEN]).await;
    let steps = invariants::steps(app, run).await;
    assert_eq!(kinds_of(&steps), STOPPED_JOURNAL[..3], "{steps:?}");
    assert!(
        has_ended(&steps[1]),
        "the wait has not ended when its stop is recorded: {:?}",
        steps[1]
    );
    assert!(
        matches!(steps[2], StepFacts::Open(_)),
        "the stop ended while the stopped body runs: {:?}",
        steps[2]
    );
    let went_on = invariants::ledger_starts(url, Some(FOLLOW)).await;
    assert!(went_on.is_empty(), "the body went on: {went_on:?}");
}

async fn step_run(app: &Client, run: &RaceRef, number: u32) -> perennial::TaskRunId {
    let what = format!("the run of step {number}");
    task_id(
        child_run(app, run, StepAddress::Number(number), &what).await,
        &what,
    )
}

async fn slow_ref(app: &Client, run: &RaceRef) -> StepRef {
    program::slow_ref(step_run(app, run, SLOW_STEP).await)
}

/// The step read, the wait and the state of the slow step all say: cancelled by workflow code.
async fn check_slow_reads_cancelled(app: &Client, run: &RaceRef, slow: &StepRef) {
    let step = app
        .step(run, SLOW_STEP, program::slow_definition())
        .await
        .unwrap_or_else(|reason| panic!("the slow step: {reason}"));
    match step.outcome {
        Some(Err(StepError::NotCompleted(end))) => match end.reason {
            NodeEndReason::Cancelled(cancelled) => {
                assert_eq!(cancelled.code, NodeEndCancel::StoppedByWorkflowCode)
            }
            other => panic!("the slow step: reason {other:?}"),
        },
        other => panic!("the slow step: outcome {other:?}"),
    }
    match app.wait(slow, Duration::ZERO).await {
        Err(WaitError::NotCompleted(end)) => match &end.reason {
            TaskRunEndReason::Cancelled(cancelled) => {
                assert_eq!(cancelled.code, TaskRunEndCancel::StoppedByWorkflowCode)
            }
            other => panic!("the slow run: reason {other:?}"),
        },
        other => panic!("the slow run: {other:?}"),
    }
    let state = app
        .state(slow)
        .await
        .unwrap_or_else(|reason| panic!("the state of the slow run: {reason}"));
    match state.state {
        TaskRunState::Ended(ended) => assert_eq!(ended.end, RunEndKind::Cancelled),
        other => panic!("the slow run: state {other}"),
    }
}

/// The slow step ended cancelled by workflow code, by every read, in one attempt that ended before `follow` started. Gives
/// that attempt.
async fn check_slow_step_stopped(app: &Client, run: &RaceRef, url: &str) -> AttemptEnded {
    let slow = slow_ref(app, run).await;
    check_slow_reads_cancelled(app, run, &slow).await;
    let attempts = invariants::attempts(app, &slow).await;
    let [AttemptFacts::Ended(attempt)] = attempts.as_slice() else {
        panic!("the slow step has one ended attempt: {attempts:?}");
    };
    let AttemptEnd::Cancelled { cause, ended_at } = &attempt.end else {
        panic!("the slow attempt was not cancelled: {attempt:?}");
    };
    assert_eq!(*cause, CancelCause::StoppedByWorkflowCode, "{attempt:?}");
    let follows = invariants::ledger_starts(url, Some(FOLLOW)).await;
    let went_on = follows.first().expect("the body went on").started_at;
    assert!(
        *ended_at <= went_on,
        "the body went on at {went_on}, before the slow step ended: {attempt:?}"
    );
    attempt.clone()
}

/// What the end of a race must be.
struct ExpectedEnd<'a> {
    answer: &'a str,
    journal: &'a [StepKind],
    /// The longest time until the end, from this check.
    bound: Duration,
}

/// The race ended with the expected answer and steps, each of them ended; its attempts are the body starts of the ledger.
/// Gives the attempts of `follow`.
async fn check_end(
    app: &Client,
    mode: Mode,
    run: &RaceRef,
    url: &str,
    expected: ExpectedEnd<'_>,
) -> Vec<AttemptFacts> {
    let raced = Raced {
        answer: expected.answer.to_owned(),
    };
    match wait_for_end(app, run, expected.bound).await {
        Ok(end) => assert_eq!(end, raced),
        Err(failure) => panic!("the end of the race: {failure}"),
    }
    let text = completed_text(&raced);
    invariants::check_workflow_end(app, run, RunEndKind::Completed, &text).await;
    check_fresh_read(program::definitions(mode), url, run, &text).await;
    let steps = invariants::steps(app, run).await;
    assert_eq!(kinds_of(&steps), expected.journal, "{steps:?}");
    assert!(steps.iter().all(has_ended), "{steps:?}");
    let last = u32::try_from(expected.journal.len()).expect("a count of steps");
    let follow = program::follow_ref(step_run(app, run, last).await);
    let follow_attempts = invariants::attempts(app, &follow).await;
    let runs = [
        AttemptsOfBody {
            label: body_key(SLOW, LABEL),
            attempts: invariants::attempts(app, &slow_ref(app, run).await).await,
        },
        AttemptsOfBody {
            label: body_key(FOLLOW, LABEL),
            attempts: follow_attempts.clone(),
        },
    ];
    check_attempts_match_ledger(url, &runs, &[]).await;
    invariants::check_no_stuck_run(app).await;
    follow_attempts
}

async fn check_starts(url: &str, follow_starts: usize) {
    let expected = BTreeMap::from([
        (body_key(SLOW, LABEL), 1),
        (body_key(FOLLOW, LABEL), follow_starts),
    ]);
    invariants::check_body_starts(url, &expected).await;
}

async fn stops_the_others(mode: Mode, ends_by: EndsBy) {
    let mut scenario = Scenario::start(WORKER, "dur03_raced_stop")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::RacedWaits, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = start_race(&app, &url, mode, ends_by, Others::Stop).await;

    // The stopped body still runs, so the body of the race stands in its wait.
    check_body_waits_for_the_stopped_step(&app, &run, &url).await;
    let _now = pass_database_time(&app, STILL_SPAN, "the stopped body winds down").await;
    check_body_waits_for_the_stopped_step(&app, &run, &url).await;

    // The stopped body ends: the wait answers, and the body goes on. The gate of the slow effect opens too late.
    open_gate(&url, WIND_DOWN).await;
    wait_body_keys(&url, FOLLOW, &[LABEL], 1).await;
    open_gate(&url, SLOW).await;
    open_gate(&url, FOLLOW).await;
    let expected = ExpectedEnd {
        answer: answer_of(ends_by),
        journal: &STOPPED_JOURNAL,
        bound: STEP_BOUND,
    };
    let _follow_attempts = check_end(&app, mode, &run, &url, expected).await;
    let _attempt = check_slow_step_stopped(&app, &run, &url).await;
    match (&invariants::steps(&app, &run).await[1], ends_by) {
        (StepFacts::Ended(wait), EndsBy::Time) => assert!(
            wait.ended_at >= wait.recorded_at + SHORT_WINDOW,
            "the wait ended before its bound: {wait:?}"
        ),
        (StepFacts::Ended(_), EndsBy::Signal) => {}
        (other, _) => panic!("the wait has not ended: {other:?}"),
    }
    invariants::check_effects_once(
        &url,
        &effect_set(&[(SAW_STOP, &[STOP_SEEN]), (FOLLOW, &[LABEL])]),
    )
    .await;
    check_starts(&url, 1).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn stops_the_others_after_the_signal(mode: Mode) {
    stops_the_others(mode, EndsBy::Signal).await;
}

async fn stops_the_others_after_the_time(mode: Mode) {
    stops_the_others(mode, EndsBy::Time).await;
}

async fn lets_the_others_run(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur03_raced_let_run")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::RacedWaits, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = start_race(&app, &url, mode, EndsBy::Signal, Others::LetRun).await;

    // The body goes on while the slow step stands at its gate, and nothing asks the step to stop.
    wait_body_keys(&url, FOLLOW, &[LABEL], 1).await;
    let _now = pass_database_time(&app, STILL_SPAN, "the slow step runs beside the body").await;
    let steps = invariants::steps(&app, &run).await;
    assert_eq!(kinds_of(&steps), LET_RUN_JOURNAL, "{steps:?}");
    let ended: Vec<bool> = steps.iter().map(has_ended).collect();
    assert_eq!(
        ended,
        [false, true, false],
        "only the wait has ended: {steps:?}"
    );
    invariants::check_effects_once(&url, &effect_set(&[])).await;

    // The slow step applies its effect and completes while `follow` still stands at its gate.
    open_gate(&url, SLOW).await;
    let slow_end = app.wait(&slow_ref(&app, &run).await, STEP_BOUND).await;
    let completed = Done {
        stage: SLOW.to_owned(),
        label: LABEL.to_owned(),
    };
    assert!(
        matches!(&slow_end, Ok(WaitAnswer::Completed(value)) if *value == completed),
        "the slow step: {slow_end:?}"
    );
    invariants::check_effects_once(&url, &effect_set(&[(SLOW, &[LABEL])])).await;

    open_gate(&url, FOLLOW).await;
    let expected = ExpectedEnd {
        answer: answer_of(EndsBy::Signal),
        journal: &LET_RUN_JOURNAL,
        bound: STEP_BOUND,
    };
    let _follow_attempts = check_end(&app, mode, &run, &url, expected).await;
    invariants::check_effects_once(&url, &effect_set(&[(SLOW, &[LABEL]), (FOLLOW, &[LABEL])]))
        .await;
    check_starts(&url, 1).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The first kill is after the end of the wait and before its answer: the stopped body winds down. The second kill is after
/// the answer and before the end of the body.
async fn keeps_its_answer_and_its_stop_through_worker_kills(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur03_raced_kills")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::RacedWaits, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let first_id = live_worker_id(&app, scenario.workers.pid(first)).await;
    let run = start_race(&app, &url, mode, EndsBy::Signal, Others::Stop).await;
    check_body_waits_for_the_stopped_step(&app, &run, &url).await;
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");

    // Another worker ends the lost attempt as stopped, with no retry, and only then the body goes on. The gates of the slow
    // body are open, so an attempt that ran again would apply its effect.
    open_gate(&url, SLOW).await;
    open_gate(&url, WIND_DOWN).await;
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_id = live_worker_id(&app, scenario.workers.pid(second)).await;
    let follow_pid = wait_until(
        async || {
            let starts = invariants::ledger_starts(&url, Some(FOLLOW)).await;
            starts.first().map(|start| start.pid)
        },
        RECOVERED_WORK_BOUND,
        "the body goes on with the second worker",
    )
    .await;
    let second_pids = scenario
        .workers
        .get(second)
        .descendants()
        .expect("the children of the second worker");
    assert!(
        second_pids.contains(&follow_pid),
        "follow runs in {follow_pid}, the second worker has {second_pids:?}"
    );
    let lost = check_slow_step_stopped(&app, &run, &url).await;
    assert_eq!(lost.worker, first_id, "{lost:?}");
    let _exit = scenario
        .workers
        .get(second)
        .kill_tree()
        .expect("the kill of the second worker");

    // The third worker replays the ended wait and its ended stop, runs `follow` again, and ends the run.
    let third = scenario
        .workers
        .start(selection, "w3", &[])
        .expect("the third worker starts");
    let third_id = live_worker_id(&app, scenario.workers.pid(third)).await;
    open_gate(&url, FOLLOW).await;
    let expected = ExpectedEnd {
        answer: answer_of(EndsBy::Signal),
        journal: &STOPPED_JOURNAL,
        bound: RECOVERED_WORK_BOUND,
    };
    let attempts = check_end(&app, mode, &run, &url, expected).await;
    assert_eq!(check_slow_step_stopped(&app, &run, &url).await, lost);
    let lost_follows = invariants::check_lost_then_retried(&attempts, &second_id, FOLLOW, true);
    assert_eq!(lost_follows, 1, "{attempts:?}");
    assert!(
        matches!(attempts.as_slice(), [_, AttemptFacts::Ended(retry)] if retry.worker == third_id),
        "{attempts:?}"
    );
    let by_key = BTreeMap::from([(LABEL.to_owned(), attempts)]);
    invariants::check_tokens_grow_with_keys(&url, FOLLOW, &[], &by_key).await;
    let _lost_wake_ups = invariants::check_lost_wake_ups_on(
        &app,
        &run,
        &HashSet::from([first_id, second_id]),
        LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[(SAW_STOP, &[STOP_SEEN]), (FOLLOW, &[LABEL])]),
    )
    .await;
    check_starts(&url, 2).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    stops_the_others_after_the_signal,
    [
        Isolated => dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended_signal_isolated,
        SharedAsync => dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended_signal_shared_async,
        SharedThread => dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended_signal_shared_thread,
    ]
);

scenario_per_mode!(
    stops_the_others_after_the_time,
    [
        Isolated => dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended_time_isolated,
        SharedAsync => dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended_time_shared_async,
        SharedThread => dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended_time_shared_thread,
    ]
);

scenario_per_mode!(
    lets_the_others_run,
    [
        Isolated => dur_03_a_first_wait_that_lets_the_others_run_goes_on_beside_the_slow_step_isolated,
        SharedAsync => dur_03_a_first_wait_that_lets_the_others_run_goes_on_beside_the_slow_step_shared_async,
        SharedThread => dur_03_a_first_wait_that_lets_the_others_run_goes_on_beside_the_slow_step_shared_thread,
    ]
);

scenario_per_mode!(
    keeps_its_answer_and_its_stop_through_worker_kills,
    [
        Isolated => dur_03_a_first_wait_that_stops_the_others_keeps_its_answer_and_its_stop_through_worker_kills_isolated,
        SharedAsync => dur_03_a_first_wait_that_stops_the_others_keeps_its_answer_and_its_stop_through_worker_kills_shared_async,
        SharedThread => dur_03_a_first_wait_that_stops_the_others_keeps_its_answer_and_its_stop_through_worker_kills_shared_thread,
    ]
);
