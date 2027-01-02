//! Scenario MOD-04, the linger and the suspend: a wake-up takes the quick ends of its steps, and past its linger it gives
//! back its claim. A step end that meets the suspend starts the next wake-up, in both orders of the two writes.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    Client, CommandOutcome, NoError, RunEndKind, WakeUpEndCode, WorkerId, WorkflowRunEvent,
};
use perennial_e2e::harness::{Scenario, Signal, WorkerRef, live_worker_id, producer, wait_until};
use perennial_e2e::held_wake_up_end::{
    HeldEnd, HeldRow, WAKE_UP_END, hold, statements_waiting, waiting_statement, waiting_step_end,
};
use perennial_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, describe_run, last_wake_up_suspended,
};
use perennial_e2e::invariants::{
    self, BodyKey, attempt_end_time, body_key, completed_text, effect_set, wait_text,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::attempts_of_run;
use perennial_e2e::programs::linger_and_suspend::{
    self as program, HELD_STEPS, QUICK_STEPS, Ran, RanRef, RunIn, SHORT_LINGER, StepRef, Stepped,
    held_gate, quick_key,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const RUN: &str = "r";

/// How long the suspend may take to begin after its step began: the linger, and the time of a loaded machine.
const SUSPEND_BOUND: Duration = Duration::from_secs(SHORT_LINGER.as_secs() + STEP_BOUND.as_secs());

/// Below the death span of a worker with the default liveness (185 s, see the program): a claim that the first worker
/// still had would come free only after it.
const OTHER_WORKER_BOUND: Duration = Duration::from_secs(60);

fn run_in() -> RunIn {
    RunIn {
        run: RUN.to_owned(),
    }
}

/// The call whose run is suspended. Its definition has no deadline, so the run has no queue entry after its suspend; in
/// one mode the start gives a deadline, and the run has an entry that is due at it. A step end must start the next
/// wake-up from both.
fn suspended_run_call(
    mode: Mode,
) -> perennial::DurableFunctionCall<program::RunIn, program::Ran, NoError> {
    let call = program::run_held_step_call(mode, run_in());
    match mode {
        Mode::Isolated | Mode::SharedThread => call,
        Mode::SharedAsync => call.deadline(Duration::from_secs(15 * 60)),
    }
}

/// An ended wake-up of a run, as its history tells it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EndedWakeUp {
    ended_how: WakeUpEndCode,
    generation: u64,
    worker: WorkerId,
    began_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
}

/// The ended wake-ups of `run`, in order; no two of them overlap.
async fn ended_wake_ups(app: &Client, run: &RanRef) -> Vec<EndedWakeUp> {
    let rows = invariants::history(app, run).await;
    let _generations = invariants::check_wake_ups_serial(&rows, run);
    rows.into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded {
                ended_how,
                generation,
                worker,
                began_at,
                ended_at,
                ..
            } => Some(EndedWakeUp {
                ended_how,
                generation,
                worker,
                began_at,
                ended_at,
            }),
            _ => None,
        })
        .collect()
}

/// Start the worker `name` of the program `program`, and wait until it is live; gives its handle and its id.
async fn start_worker(
    scenario: &mut Scenario,
    app: &Client,
    selection: Selection,
    name: &str,
) -> (WorkerRef, WorkerId) {
    let worker = scenario
        .workers
        .start(selection, name, &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    (worker, live_worker_id(app, pid).await)
}

/// Start a run whose one step stands at its gate: the next write of its wake-up is the suspend after the linger.
async fn start_with_held_step(app: &Client, url: &str, mode: Mode) -> RanRef {
    let run = mix::start_run(app, || suspended_run_call(mode)).await;
    let _starts = mix::wait_body_starts(url, "held_step", RUN, 1).await;
    run
}

/// The held end was the suspend of the first wake-up, the two ends wrote in the order that the held row gives, and a
/// second wake-up ended the run. Nothing but the step end can start the second wake-up: the wait has no time bound, and
/// the run has no deadline or a far one.
async fn check_step_end_started_the_next_wake_up(
    app: &Client,
    url: &str,
    run: &RanRef,
    held: HeldEnd,
) {
    let completed = completed_text(&Ran {
        run: RUN.to_owned(),
        steps: 1,
    });
    let end = wait_text::<RanRef>(&app.wait(run, STEP_BOUND).await);
    // guarantee: D56p
    assert_eq!(
        end,
        completed,
        "the step end woke no wake-up: {}",
        describe_run(app, run).await
    );
    let wake_ups = ended_wake_ups(app, run).await;
    let ended: Vec<WakeUpEndCode> = wake_ups.iter().map(|wake_up| wake_up.ended_how).collect();
    // guarantee: D56p
    assert_eq!(
        ended,
        [WakeUpEndCode::Suspended, WakeUpEndCode::WorkflowRunEnded],
        "{wake_ups:?}"
    );
    let (suspended, last) = (&wake_ups[0], &wake_ups[1]);
    assert_eq!(
        suspended.generation, held.generation,
        "the held end is not the suspend: {wake_ups:?}"
    );
    let step = program::held_step_ref(mix::task_step_run_id(app, run, 1).await);
    let attempts = attempts_of_run(app, &step).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    let step_ended_at = attempt_end_time(&attempts[0].end);
    // Each of the two ends reads its time after it has the lock of the run, so the times give the order of the writes.
    let in_order = match held.row {
        HeldRow::WakeUpEntry => [suspended.ended_at, step_ended_at, last.began_at],
        HeldRow::Run => [step_ended_at, suspended.ended_at, last.began_at],
    };
    assert!(
        in_order.is_sorted(),
        "the two ends wrote in the other order: {held:?}, {wake_ups:?}, {attempts:?}"
    );
    invariants::check_workflow_end(app, run, RunEndKind::Completed, &completed).await;
    invariants::check_effects_once(url, &effect_set(&[("held_step", &[RUN])])).await;
    invariants::check_body_starts(url, &BTreeMap::from([(body_key("held_step", RUN), 1)])).await;
    invariants::check_no_stuck_run(app).await;
}

/// The suspend has the lock of the run and has written nothing yet; the step end waits for that lock. So the suspend
/// commits without the step end, and the step end must put a wake-up in the queue again.
async fn step_end_waits_for_the_suspend(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod04_suspend_first")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let selection = Selection::standard(Program::ShortLinger, mode);
    let _worker = start_worker(&mut scenario, &app, selection, "w1").await;
    let run = start_with_held_step(&app, &url, mode).await;

    let held = hold(&url, run.id(), HeldRow::WakeUpEntry).await;
    let suspend = waiting_statement(&url, WAKE_UP_END, held.backend_pid(), SUSPEND_BOUND).await;
    ledger::open_gate(&url, &held_gate(RUN))
        .await
        .expect("the gate opens");
    let _step_end = waiting_step_end(&url, suspend, STEP_BOUND).await;
    let held = held.release().await;

    check_step_end_started_the_next_wake_up(&app, &url, &run, held).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// The statement of the suspend has begun and waits for the row of the run; the step end commits meanwhile. The step end
/// still finds a claimed wake-up, so the suspend must see the end and put the wake-up in the queue again.
async fn step_end_commits_while_the_suspend_waits(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod04_step_first")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let selection = Selection::standard(Program::ShortLinger, mode);
    let _worker = start_worker(&mut scenario, &app, selection, "w1").await;
    let run = start_with_held_step(&app, &url, mode).await;
    let step = program::held_step_ref(mix::task_step_run_id(&app, &run, 1).await);

    let held = hold(&url, run.id(), HeldRow::Run).await;
    let suspend = waiting_statement(&url, WAKE_UP_END, held.backend_pid(), SUSPEND_BOUND).await;
    ledger::open_gate(&url, &held_gate(RUN))
        .await
        .expect("the gate opens");
    let step_end = wait_text::<StepRef>(&app.wait(&step, STEP_BOUND).await);
    assert_eq!(
        step_end,
        completed_text(&Stepped {
            key: RUN.to_owned()
        })
    );
    let still_waiting = statements_waiting(&url, WAKE_UP_END, held.backend_pid()).await;
    assert_eq!(
        still_waiting,
        [suspend],
        "the suspend went on before the step end committed"
    );
    let held = held.release().await;

    check_step_end_started_the_next_wake_up(&app, &url, &run, held).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn one_lingering_wake_up_takes_every_step_end(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod04_quick_steps")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let selection = Selection::standard(Program::LongLinger, mode);
    let _worker = start_worker(&mut scenario, &app, selection, "w1").await;
    let run = mix::start_run(&app, || program::run_quick_steps_call(mode, run_in())).await;
    let completed = completed_text(&Ran {
        run: RUN.to_owned(),
        steps: QUICK_STEPS,
    });
    let end = wait_text::<RanRef>(&app.wait(&run, STEP_BOUND).await);
    assert_eq!(end, completed, "{}", describe_run(&app, &run).await);

    let wake_ups = ended_wake_ups(&app, &run).await;
    let ended: Vec<WakeUpEndCode> = wake_ups.iter().map(|wake_up| wake_up.ended_how).collect();
    // Each step works far longer than its wake-up needs to reach the wait, so each step ended while the wake-up waited.
    // guarantee: D54p
    assert_eq!(
        ended,
        [WakeUpEndCode::WorkflowRunEnded],
        "a step end began a new wake-up: {wake_ups:?}"
    );
    let wake_up = &wake_ups[0];
    let keys: Vec<String> = (1..=QUICK_STEPS)
        .map(|number| quick_key(RUN, number))
        .collect();
    let mut step_runs = Vec::new();
    for (number, key) in (1..=QUICK_STEPS).zip(&keys) {
        let step = program::quick_step_ref(mix::task_step_run_id(&app, &run, number).await);
        let attempts = attempts_of_run(&app, &step).await;
        assert_eq!(attempts.len(), 1, "{attempts:?}");
        let began_at = attempts[0].began_at.expect("the attempt began");
        assert!(
            wake_up.began_at <= began_at && attempt_end_time(&attempts[0].end) <= wake_up.ended_at,
            "step {number} ran outside the wake-up: {attempts:?}, {wake_up:?}"
        );
        step_runs.push(AttemptsOfBody {
            label: body_key("quick_step", key),
            attempts: invariants::attempts(&app, &step).await,
        });
    }
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(&url, &effect_set(&[("quick_step", &key_refs)])).await;
    let starts: BTreeMap<BodyKey, usize> = keys
        .iter()
        .map(|key| (body_key("quick_step", key), 1))
        .collect();
    invariants::check_body_starts(&url, &starts).await;
    check_attempts_match_ledger(&url, &step_runs, &[]).await;
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &completed).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn a_suspended_run_wakes_on_another_worker(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod04_other_worker")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    ledger::open_gate(&url, &held_gate(RUN))
        .await
        .expect("the gate opens");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let selection = Selection::standard(Program::ShortLinger, mode);
    let (first, first_id) = start_worker(&mut scenario, &app, selection, "w1").await;
    // The queue of the step is paused: the step waits, due, while the wake-up lingers and then suspends.
    let paused = app.queues().pause(HELD_STEPS.name(), "scenario").await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    let run = mix::start_run(&app, || program::run_held_step_call(mode, run_in())).await;
    wait_until(
        async || last_wake_up_suspended(&app, &run).await.then_some(()),
        SUSPEND_BOUND,
        "the wake-up of the first worker suspended",
    )
    .await;
    let lingered = ended_wake_ups(&app, &run).await;
    assert_eq!(lingered.len(), 1, "{lingered:?}");
    assert_eq!(lingered[0].worker, first_id, "{lingered:?}");
    assert!(
        lingered[0].ended_at >= lingered[0].began_at + SHORT_LINGER,
        "{lingered:?}"
    );

    let (_second, second_id) = start_worker(&mut scenario, &app, selection, "w2").await;
    scenario
        .workers
        .get(first)
        .signal_tree(Signal::Stop)
        .expect("the freeze of the first worker");
    let resumed = app.queues().resume(HELD_STEPS.name(), "scenario").await;
    assert!(
        matches!(resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );
    let step = program::held_step_ref(mix::task_step_run_id(&app, &run, 1).await);
    let step_end = wait_text::<StepRef>(&app.wait(&step, STEP_BOUND).await);
    assert_eq!(
        step_end,
        completed_text(&Stepped {
            key: RUN.to_owned()
        })
    );
    let completed = completed_text(&Ran {
        run: RUN.to_owned(),
        steps: 1,
    });
    let end = wait_text::<RanRef>(&app.wait(&run, OTHER_WORKER_BOUND).await);
    // guarantee: D55p
    assert_eq!(
        end,
        completed,
        "the frozen worker kept the claim of its suspended wake-up: {}",
        describe_run(&app, &run).await
    );
    let wake_ups: Vec<(WorkerId, WakeUpEndCode)> = ended_wake_ups(&app, &run)
        .await
        .into_iter()
        .map(|wake_up| (wake_up.worker, wake_up.ended_how))
        .collect();
    assert_eq!(
        wake_ups,
        [
            (first_id, WakeUpEndCode::Suspended),
            (second_id, WakeUpEndCode::WorkflowRunEnded),
        ]
    );
    scenario
        .workers
        .get(first)
        .signal_tree(Signal::Continue)
        .expect("the continuation of the first worker");
    invariants::check_effects_once(&url, &effect_set(&[("held_step", &[RUN])])).await;
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &completed).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    step_end_waits_for_the_suspend,
    [
        Isolated => mod_04_a_step_end_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up_isolated,
        SharedAsync => mod_04_a_step_end_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up_shared_async,
        SharedThread => mod_04_a_step_end_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up_shared_thread,
    ]
);

scenario_per_mode!(
    step_end_commits_while_the_suspend_waits,
    [
        Isolated => mod_04_a_step_end_that_commits_while_the_suspend_of_its_run_waits_starts_the_next_wake_up_isolated,
        SharedAsync => mod_04_a_step_end_that_commits_while_the_suspend_of_its_run_waits_starts_the_next_wake_up_shared_async,
        SharedThread => mod_04_a_step_end_that_commits_while_the_suspend_of_its_run_waits_starts_the_next_wake_up_shared_thread,
    ]
);

scenario_per_mode!(
    one_lingering_wake_up_takes_every_step_end,
    [
        Isolated => mod_04_one_lingering_wake_up_takes_every_quick_step_end_isolated,
        SharedAsync => mod_04_one_lingering_wake_up_takes_every_quick_step_end_shared_async,
        SharedThread => mod_04_one_lingering_wake_up_takes_every_quick_step_end_shared_thread,
    ]
);

scenario_per_mode!(
    a_suspended_run_wakes_on_another_worker,
    [
        Isolated => mod_04_a_run_suspended_past_its_linger_wakes_on_another_worker_while_its_first_worker_is_frozen_isolated,
        SharedAsync => mod_04_a_run_suspended_past_its_linger_wakes_on_another_worker_while_its_first_worker_is_frozen_shared_async,
        SharedThread => mod_04_a_run_suspended_past_its_linger_wakes_on_another_worker_while_its_first_worker_is_frozen_shared_thread,
    ]
);
