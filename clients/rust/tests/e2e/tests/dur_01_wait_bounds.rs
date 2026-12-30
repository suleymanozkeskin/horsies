//! Scenario DUR-01 (durable): a wait for an event outside its run returns at its `until` bound when nothing comes: on a
//! worker that other work wakes, on an idle one, and on one whose wake-ups linger for longer. There the deadline of the
//! run holds too.

use std::collections::HashMap;
use std::time::Duration;

use perennial::{
    PublishedReadAnswer, ReasonCode, RequestEndOutcome, RunDeadline, RunEndKind, SendOutcome,
    SignalOutcome, StartOutcome, StateChangeCause, StepFacts, Task, WaitAnswer, WorkflowRunEvent,
};
use perennial_e2e::harness::{
    Scenario, producer, try_wait_until, wait_for_workers, wait_until, when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, StepAddress};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::wait_bounds::{
    self as program, Awaited, CALL, COURIER_GATE, Call, DeskIn, DeskOut, DeskRef, OfDesk, POSITION,
    SHORT_BOUND, TIME_REACHED, Tick,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

/// The time allowed from a due time to its effect when something wakes the claim loop of the worker at that time: the
/// claim of the wake-up, its begin and the replay of the body. Measured from the bound to the end of the wait in the
/// Python form of this test, with a task sent at each read: at most 0.27 s in nine waits (three modes) on 16 cores at a
/// load of about 40, three test processes at a time. The limit is seven times that, for a slower machine, and below one
/// claim poll.
const CLAIM_AND_REPLAY: Duration = Duration::from_secs(2);

/// The latest end of a wait with the short bound, after its call.
const LATEST_RETURN: Duration =
    Duration::from_secs(SHORT_BOUND.as_secs() + CLAIM_AND_REPLAY.as_secs());

/// The longest time between two claim passes of a worker that nothing wakes (`CLAIM_POLL_INTERVAL` of
/// `core/worker/src/worker/config.rs`). A time that comes sends no notice.
const CLAIM_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// A run deadline after `LATEST_RETURN`: the desk is in its second wait by then, whose own bound is far away, so only the
/// deadline makes the run due. It is far below the long linger time (20 s).
const RUN_DEADLINE: Duration = Duration::from_secs(6);

/// The step of the wait with the short bound: the end request desk opens `stand` before it, the published value desk
/// sends the courier before it.
fn bounded_wait_step(awaited: Awaited) -> u32 {
    match awaited {
        Awaited::Signal => 1,
        Awaited::EndRequest | Awaited::PublishedValue => 2,
    }
}

/// What each desk gets when its event comes: the answer of its second wait.
fn second_answer(awaited: Awaited) -> &'static str {
    match awaited {
        Awaited::Signal | Awaited::PublishedValue => "CALL at last",
        Awaited::EndRequest => "END_REQUESTED",
    }
}

async fn step_facts(app: &perennial::Client, desk: &DeskRef, number: u32) -> Option<StepFacts> {
    invariants::steps(app, desk)
        .await
        .into_iter()
        .find(|step| step.number() == number)
}

/// The facts of the short wait of each desk, once each has ended or has not ended by `LATEST_RETURN`.
///
/// Each read sends a task. Its notice starts a claim pass of the worker at once, so a wake-up that is due before its bound
/// also runs before it, and one that is due at its bound runs right after it.
async fn ring_until_the_waits_return(
    app: &perennial::Client,
    desks: &HashMap<Awaited, DeskRef>,
) -> HashMap<Awaited, StepFacts> {
    let read = async || {
        let sent = app
            .send(Tick::call(OfDesk {
                desk: "tick".to_owned(),
            }))
            .await;
        assert!(matches!(sent, SendOutcome::Sent(_)), "tick: {sent:?}");
        let now = database_time(app).await;
        let mut waits = HashMap::new();
        for (awaited, desk) in desks {
            let wait = step_facts(app, desk, bounded_wait_step(*awaited)).await?;
            let is_late = now > wait.recorded_at() + LATEST_RETURN;
            if !matches!(wait, StepFacts::Ended(_)) && !is_late {
                return None;
            }
            let _previous = waits.insert(*awaited, wait);
        }
        Some(waits)
    };
    wait_until(read, STEP_BOUND, "the short wait of every desk").await
}

/// The facts of the desk's wait with the short bound once it ended, or those that it has after `STEP_BOUND` (`None`: the
/// desk did not call it).
async fn returned_wait(
    app: &perennial::Client,
    desk: &DeskRef,
    awaited: Awaited,
) -> Option<StepFacts> {
    let number = bounded_wait_step(awaited);
    let ended = async || {
        step_facts(app, desk, number)
            .await
            .filter(|step| matches!(step, StepFacts::Ended(_)))
    };
    match try_wait_until(ended, STEP_BOUND).await {
        Some(ended) => Some(ended),
        None => step_facts(app, desk, number).await,
    }
}

/// The time from the call of the wait to its end; `None` for a wait that did not end.
fn time_to_end(wait: Option<&StepFacts>) -> Option<Duration> {
    match wait {
        Some(StepFacts::Ended(ended)) => Some(
            (ended.ended_at - ended.recorded_at)
                .to_std()
                .expect("a step ends after its record"),
        ),
        _ => None,
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur01_wait_bounds")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(Selection::standard(Program::WaitBounds, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;

    let mut desks: HashMap<Awaited, DeskRef> = HashMap::new();
    for awaited in Awaited::ALL {
        let started = when_range_open(async || {
            app.start(program::desk_call(mode, DeskIn { awaited }))
                .await
        })
        .await;
        match started {
            StartOutcome::Started(started) => {
                let _previous = desks.insert(awaited, started.run);
            }
            other => panic!("the start of the {awaited} desk: {other:?}"),
        }
    }

    for (awaited, wait) in ring_until_the_waits_return(&app, &desks).await {
        let took = time_to_end(Some(&wait));
        // guarantee: P8-2
        assert!(
            took.is_some(),
            "the {awaited} wait did not return at its bound: {wait:?}"
        );
        // guarantee: P8-2
        assert!(
            took.is_some_and(|took| (SHORT_BOUND..=LATEST_RETURN).contains(&took)),
            "the {awaited} wait with the bound {SHORT_BOUND:?} returned after {took:?}"
        );
    }

    // Nothing came up to here, so only the bounds ended the waits: no signal, no end request, no position, and the open
    // step of the end request desk still stands at its gate.
    let signal_events = invariants::history(&app, &desks[&Awaited::Signal]).await;
    assert!(
        !signal_events
            .iter()
            .any(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. })),
        "{signal_events:?}"
    );
    let end_request_events = invariants::history(&app, &desks[&Awaited::EndRequest]).await;
    assert!(
        !end_request_events
            .iter()
            .any(|row| matches!(row.event, WorkflowRunEvent::EndRequested { .. })),
        "{end_request_events:?}"
    );
    let stand = step_facts(&app, &desks[&Awaited::EndRequest], 1).await;
    assert!(matches!(stand, Some(StepFacts::Open(_))), "{stand:?}");
    let courier_id = wait_until(
        async || {
            invariants::step_run_id(
                &app,
                &desks[&Awaited::PublishedValue],
                StepAddress::Number(1),
            )
            .await
        },
        STEP_BOUND,
        "the courier run",
    )
    .await;
    let courier = program::courier_ref(invariants::task_id(courier_id, "the courier"));
    let position = app.published(&courier, POSITION).await;
    assert!(
        matches!(position, Ok(PublishedReadAnswer::NotPublishedYet)),
        "{position:?}"
    );

    // The second waits get their events; the courier goes on, so that no run stays open.
    for awaited in [Awaited::Signal, Awaited::PublishedValue] {
        let called = app
            .signal(
                &desks[&awaited],
                CALL.with(Call {
                    note: "at last".to_owned(),
                }),
            )
            .await;
        assert!(matches!(called, SignalOutcome::Signaled(_)), "{called:?}");
    }
    let requested = app
        .request_end(&desks[&Awaited::EndRequest], STEP_BOUND, "the desk closes")
        .await;
    assert!(
        matches!(requested, RequestEndOutcome::EndRequestRecorded { .. }),
        "{requested:?}"
    );
    ledger::open_gate(&url, COURIER_GATE)
        .await
        .expect("the courier gate opens");
    for awaited in Awaited::ALL {
        let end = wait_for_end(&app, &desks[&awaited], STEP_BOUND).await;
        let expected = DeskOut {
            awaited,
            first_wait: TIME_REACHED.to_owned(),
            second_wait: second_answer(awaited).to_owned(),
        };
        // guarantee: P8-2
        assert_eq!(end.as_ref().ok(), Some(&expected), "{awaited}: {end:?}");
    }
    let courier_end = app.wait(&courier, STEP_BOUND).await;
    assert!(
        matches!(courier_end, Ok(WaitAnswer::Completed(_))),
        "{courier_end:?}"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(scenario, [
    Isolated => dur_01_waits_for_events_outside_the_run_return_at_their_until_bound_isolated,
    SharedAsync => dur_01_waits_for_events_outside_the_run_return_at_their_until_bound_shared_async,
    SharedThread => dur_01_waits_for_events_outside_the_run_return_at_their_until_bound_shared_thread,
]);

/// One suspended desk and nothing else: no send and no end wakes the claim loop at the bound, only its poll does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_01_an_idle_worker_finds_a_due_wait_with_its_own_poll() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "dur01_idle_worker")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(Selection::standard(Program::WaitBounds, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let awaited = Awaited::Signal;
    let started = when_range_open(async || {
        app.start(program::desk_call(mode, DeskIn { awaited }))
            .await
    })
    .await;
    let desk = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the {awaited} desk: {other:?}"),
    };
    let wait = returned_wait(&app, &desk, awaited).await;
    let took = time_to_end(wait.as_ref());
    // guarantee: P8-2
    assert!(
        took.is_some_and(
            |took| (SHORT_BOUND..=LATEST_RETURN + CLAIM_POLL_INTERVAL).contains(&took)
        ),
        "the idle worker answered the wait with the bound {SHORT_BOUND:?} after {took:?}: {wait:?}"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The wake-up of the end request desk keeps its seat for the linger time, because the open step of its wait runs. It
/// gives the seat back at the bound, and a free seat wakes the claim loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_01_a_wait_with_an_open_step_returns_at_its_bound_on_a_worker_that_lingers_for_longer()
{
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "dur01_long_linger")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(
            Selection::standard(Program::WaitBoundsLongLinger, mode),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let awaited = Awaited::EndRequest;
    let started = when_range_open(async || {
        app.start(program::desk_call(mode, DeskIn { awaited }))
            .await
    })
    .await;
    let desk = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the {awaited} desk: {other:?}"),
    };
    let wait = returned_wait(&app, &desk, awaited).await;
    let took = time_to_end(wait.as_ref());
    // guarantee: P8-2
    assert!(
        took.is_some_and(|took| (SHORT_BOUND..=LATEST_RETURN).contains(&took)),
        "the wait with the bound {SHORT_BOUND:?} returned after {took:?}: {wait:?}"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The deadline comes while the wake-up of the end request desk keeps its seat in the second wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_01_a_run_ends_at_its_deadline_on_a_worker_that_lingers_for_longer() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "dur01_linger_end")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(
            Selection::standard(Program::WaitBoundsLongLinger, mode),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let awaited = Awaited::EndRequest;
    let started = when_range_open(async || {
        app.start(
            program::desk_call(mode, DeskIn { awaited }).deadline(RunDeadline::After(RUN_DEADLINE)),
        )
        .await
    })
    .await;
    let desk = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the {awaited} desk: {other:?}"),
    };
    let _end = wait_for_end(&app, &desk, STEP_BOUND).await;
    invariants::check_workflow_not_completed(
        &app,
        &desk,
        RunEndKind::DeadlinePassed,
        ReasonCode::WorkflowRunDeadlinePassed,
    )
    .await;
    let state = app.state(&desk).await.expect("the state of the desk");
    let deadline = state.due_at + RUN_DEADLINE;
    // guarantee: R52p
    assert_eq!(state.deadline, Some(deadline), "{state:?}");
    let ending_at = invariants::history(&app, &desk)
        .await
        .iter()
        .find_map(|row| match &row.event {
            WorkflowRunEvent::StateChanged { cause, .. }
                if *cause == StateChangeCause::EndingByDeadline =>
            {
                Some(row.at)
            }
            _ => None,
        })
        .expect("the run has an ending by its deadline");
    // guarantee: R52p
    assert!(
        (deadline..=deadline + CLAIM_AND_REPLAY).contains(&ending_at),
        "the run with its deadline at {deadline} began to end at {ending_at}"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
