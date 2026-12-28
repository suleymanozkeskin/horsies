//! Scenario CTL-06: a fleet supervisor commands other runs through recorded calls across a worker kill.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    AttemptFacts, FeedEvent, Origin, PauseReason, RunEndKind, RunId, SignalOutcome, StartOutcome,
    StateChangeCause, StepFacts, StepKind, StepRun, WaitAnswer, WaitError, WakeUpEndCode,
    WorkflowRef, WorkflowRunEvent, WorkflowRunState,
    sets::{DurableRunEndReason, WorkflowRunEndCancel},
};
use perennial_e2e::harness::{
    Scenario, live_worker_id, producer, wait_for_workers, wait_until, when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, task_id, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::lost_sessions::HeldWrites;
use perennial_e2e::obs_ver_helpers::{feed_event_run_text, feed_since, watch_feed};
use perennial_e2e::programs::fleet::{
    self as program, Done, Label, MemberRef, Supervised, SupervisorRef, Wake,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const LABEL: &str = "S1";
const SWEEPER: &str = "S1:sweeper";
const LISTENER: &str = "S1:listener";

fn selection(mode: Mode, supervisor_signals: bool, inline_checkpoint: bool) -> Selection {
    let chosen = match (supervisor_signals, inline_checkpoint) {
        (false, false) => Program::FleetCallerQueued,
        (true, false) => Program::FleetSupervisorQueued,
        (false, true) => Program::FleetCallerInline,
        (true, true) => panic!("no selection for supervisor signals with an inline checkpoint"),
    };
    Selection::standard(chosen, mode)
}

async fn start_supervisor(
    app: &perennial::Client,
    mode: Mode,
    supervisor_signals: bool,
    inline_checkpoint: bool,
) -> SupervisorRef {
    let started = when_range_open(async || {
        app.start(program::supervisor_call(
            mode,
            supervisor_signals,
            inline_checkpoint,
            Label {
                label: LABEL.to_owned(),
            },
        ))
        .await
    })
    .await;
    match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start supervisor: {other:?}"),
    }
}

async fn member_ref(
    app: &perennial::Client,
    root: &SupervisorRef,
    number: u32,
    make: fn(perennial::WorkflowRunId) -> MemberRef,
) -> MemberRef {
    let run = wait_until(
        async || invariants::step_run_id(app, root, StepAddress::Number(number)).await,
        STEP_BOUND,
        &format!("the run of step {number} of {}", root.id()),
    )
    .await;
    make(workflow_id(run, "member run"))
}

async fn wait_for_checkpoint(app: &perennial::Client, url: &str, root: &SupervisorRef) {
    wait_until(
        async || {
            if invariants::ledger_starts(url, Some("checkpoint"))
                .await
                .iter()
                .any(|start| start.key == LABEL)
            {
                return Some(());
            }
            match app.wait(root, Duration::ZERO).await {
                Ok(WaitAnswer::StillOpen(_)) => None,
                other => panic!("the supervisor ended before its checkpoint: {other:?}"),
            }
        },
        STEP_BOUND,
        "the checkpoint standing at its gate",
    )
    .await;
}

async fn wait_for_starts(
    app: &perennial::Client,
    root: &SupervisorRef,
    url: &str,
    body: &str,
    key: &str,
    count: usize,
) {
    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, Some(body))
                .await
                .iter()
                .filter(|start| start.key == key)
                .count();
            if starts >= count {
                return Some(());
            }
            match app.wait(root, Duration::ZERO).await {
                Ok(WaitAnswer::StillOpen(_)) => None,
                other => {
                    panic!("the supervisor ended before {count} starts of {body} {key}: {other:?}")
                }
            }
        },
        RECOVERY_BOUND,
        &format!("{count} starts of {body} {key}"),
    )
    .await;
}

async fn check_cancelled_by_reads(
    app: &perennial::Client,
    run: &MemberRef,
    cause: WorkflowRunEndCancel,
) {
    match app.wait(run, Duration::ZERO).await {
        Err(WaitError::NotCompleted(not_completed)) => match &not_completed.reason {
            DurableRunEndReason::Cancelled(cancelled) => {
                // guarantee: P8-6
                assert_eq!(cancelled.code, cause, "{}: {cancelled:?}", run.id())
            }
            other => panic!("{}: reason {other:?}", run.id()),
        },
        other => panic!("{}: wait {other:?}", run.id()),
    }
    let state = app
        .state(run)
        .await
        .unwrap_or_else(|reason| panic!("state of {}: {reason}", run.id()));
    match state.state {
        WorkflowRunState::Ended(ended) => {
            // guarantee: B62
            assert_eq!(
                ended.end,
                RunEndKind::Cancelled,
                "{}: state {:?}",
                run.id(),
                ended.end
            )
        }
        other => panic!("{}: state {other}", run.id()),
    }
}

fn expected_step_kinds(supervisor_signals: bool, inline_checkpoint: bool) -> Vec<StepKind> {
    let mut kinds = vec![StepKind::Start, StepKind::Start, StepKind::Start];
    kinds.push(StepKind::RecordedCommand);
    if supervisor_signals {
        // A recorded signal records its client UUIDv7 request id as a value step before the signal step.
        kinds.push(StepKind::RecordedValue);
        kinds.push(StepKind::Signal);
    }
    kinds.push(if inline_checkpoint {
        StepKind::InlineTask
    } else {
        StepKind::Task
    });
    kinds.extend([
        StepKind::RecordedCommand,
        StepKind::RecordedCommand,
        StepKind::RecordedRead,
        StepKind::RecordedRead,
        StepKind::RecordedCommand,
    ]);
    kinds
}

async fn wait_state_paused_run<W: WorkflowRef>(app: &perennial::Client, run: &W, what: &str) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => matches!(
                &state.state,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Run
            )
            .then_some(()),
            Err(reason) => panic!("state of {}: {reason}", run.id()),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn run_fleet(mode: Mode, supervisor_signals: bool, inline_checkpoint: bool) {
    let label = match (supervisor_signals, inline_checkpoint) {
        (false, false) => "ctl06main",
        (true, false) => "ctl06sig",
        (false, true) => "ctl06inl",
        (true, true) => panic!("no test variant"),
    };
    let mut scenario = Scenario::start(WORKER, label)
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let first = scenario
        .workers
        .start(
            selection(mode, supervisor_signals, inline_checkpoint),
            "w1",
            &[],
        )
        .expect("the first worker starts");
    let app = producer(
        program::definitions(mode, supervisor_signals, inline_checkpoint),
        &url,
    )
    .expect("the app");
    let killed_worker = live_worker_id(&app, scenario.workers.pid(first)).await;
    let feed_start = watch_feed(&app, "ctl06").await;
    let root = start_supervisor(&app, mode, supervisor_signals, inline_checkpoint).await;
    let sweeper = member_ref(&app, &root, program::SWEEPER_STEP, program::sweeper_ref).await;
    let listener = member_ref(&app, &root, program::LISTENER_STEP, program::listener_ref).await;
    let idler = member_ref(&app, &root, program::IDLER_STEP, program::idler_ref).await;
    if !supervisor_signals {
        let sent = app
            .signal(
                &listener,
                program::WAKE.with(Wake {
                    note: "caller".to_owned(),
                }),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(_) => {}
            other => panic!("caller Wake signal: {other:?}"),
        }
    }
    wait_for_checkpoint(&app, &url, &root).await;
    wait_until(
        async || {
            invariants::ledger_starts(&url, Some("hold"))
                .await
                .iter()
                .any(|start| start.key == LISTENER)
                .then_some(())
        },
        STEP_BOUND,
        "the listener step standing at its gate",
    )
    .await;
    wait_state_paused_run(&app, &sweeper, "the sweeper paused by the supervisor").await;
    // guarantee: D04p
    assert!(
        !invariants::ledger_starts(&url, Some("tidy"))
            .await
            .iter()
            .any(|start| start.key == SWEEPER),
        "tidy started while paused"
    );

    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("kill the first worker");
    let second = scenario
        .workers
        .start(
            selection(mode, supervisor_signals, inline_checkpoint),
            "w2",
            &[],
        )
        .expect("the second worker starts");
    let _id = live_worker_id(&app, scenario.workers.pid(second)).await;
    wait_for_starts(&app, &root, &url, "checkpoint", LABEL, 2).await;
    wait_for_starts(&app, &root, &url, "hold", LISTENER, 2).await;
    ledger::open_gate(&url, &format!("checkpoint:{LABEL}"))
        .await
        .expect("open checkpoint gate");

    let expected = Supervised {
        label: LABEL.to_owned(),
        listener_status: "woken".to_owned(),
    };
    let end = wait_for_end(&app, &root, RECOVERY_BOUND).await;
    match end {
        Ok(actual) => {
            // guarantee: R41p
            assert_eq!(actual, expected, "supervisor end")
        }
        Err(failure) => panic!("supervisor end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let swept = wait_for_end(&app, &sweeper, RECOVERY_BOUND).await;
    let tidy_done = Done {
        stage: "tidy".to_owned(),
        label: SWEEPER.to_owned(),
    };
    match swept {
        Ok(actual) => assert_eq!(actual, tidy_done, "sweeper end"),
        Err(failure) => panic!("sweeper end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &sweeper,
        RunEndKind::Completed,
        &completed_text(&tidy_done),
    )
    .await;
    let _ = wait_for_end(&app, &listener, RECOVERY_BOUND).await;
    check_cancelled_by_reads(&app, &listener, WorkflowRunEndCancel::CancelledByRun).await;
    ledger::open_gate(&url, &format!("hold:{LISTENER}"))
        .await
        .expect("open hold gate");
    let _ = wait_for_end(&app, &idler, RECOVERY_BOUND).await;
    check_cancelled_by_reads(&app, &idler, WorkflowRunEndCancel::EndWindowPassed).await;

    // Each command appears once in the history of its target, with the cause of a command of a run.
    let sweeper_causes = invariants::state_causes(&app, &sweeper).await;
    let wanted = [
        StateChangeCause::PausedByRun,
        StateChangeCause::ResumedByRun,
    ];
    let kept: Vec<StateChangeCause> = sweeper_causes
        .iter()
        .copied()
        .filter(|cause| wanted.contains(cause))
        .collect();
    assert_eq!(
        kept,
        wanted.to_vec(),
        "sweeper state changes: {sweeper_causes:?}"
    );
    let commands = invariants::history(&app, &sweeper)
        .await
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::CommandApplied { .. }))
        .count();
    assert_eq!(commands, 0, "a command that changed state");

    // The steps read of the supervisor: one step of each recorded kind, all ended.
    let facts = invariants::steps(&app, &root).await;
    let kinds: Vec<StepKind> = facts.iter().map(StepFacts::kind).collect();
    assert_eq!(
        kinds,
        expected_step_kinds(supervisor_signals, inline_checkpoint),
        "{facts:?}"
    );
    let numbers: Vec<u32> = facts.iter().map(StepFacts::number).collect();
    let wanted_numbers: Vec<u32> = (1..=facts.len() as u32).collect();
    assert_eq!(numbers, wanted_numbers, "step numbers");
    for step in &facts {
        assert!(
            matches!(step, StepFacts::Ended(_) | StepFacts::Open(_)),
            "step facts: {step}"
        );
    }

    let fed = feed_since(&app, "ctl06", &feed_start).await;
    let watched = |event: &WorkflowRunEvent| {
        matches!(
            event,
            WorkflowRunEvent::StateChanged { .. }
                | WorkflowRunEvent::CommandApplied { .. }
                | WorkflowRunEvent::EndRequested { .. }
        )
    };
    let histories = [
        (root.id(), invariants::history(&app, &root).await),
        (sweeper.id(), invariants::history(&app, &sweeper).await),
        (listener.id(), invariants::history(&app, &listener).await),
        (idler.id(), invariants::history(&app, &idler).await),
    ];
    for (run, history) in &histories {
        let in_feed: Vec<&WorkflowRunEvent> = fed
            .iter()
            .filter_map(|event| match event {
                FeedEvent::WorkflowRun(event) if watched(event) => Some(event),
                _ => None,
            })
            .filter(|event| {
                feed_event_run_text(&FeedEvent::WorkflowRun((*event).clone()))
                    == Some(run.to_string())
            })
            .collect();
        let in_history: Vec<&WorkflowRunEvent> = history
            .iter()
            .map(|row| &row.event)
            .filter(|event| watched(event))
            .collect();
        // Each kind keeps its order in both; the feed has no order between kinds that the history must share.
        for kind in ["StateChanged", "CommandApplied", "EndRequested"] {
            let of_kind = |events: &[&WorkflowRunEvent]| -> Vec<WorkflowRunEvent> {
                events
                    .iter()
                    .filter(|event| format!("{event:?}").starts_with(kind))
                    .map(|event| (*event).clone())
                    .collect()
            };
            // guarantee: E11p
            assert_eq!(
                of_kind(&in_feed),
                of_kind(&in_history),
                "feed fleet records: {run} {kind}"
            );
        }
    }
    let end_requests: Vec<String> = fed
        .iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::EndRequested { run_id: run, .. }) => {
                Some(run.to_string())
            }
            _ => None,
        })
        .collect();
    // guarantee: E11p
    assert_eq!(
        end_requests,
        vec![idler.id().to_string()],
        "feed fleet records"
    );
    // crash_traceable: the wake-up that held the inline step was lost with the killed worker.
    let lost = invariants::history(&app, &root)
        .await
        .iter()
        .filter(|row| {
            matches!(
                &row.event,
                WorkflowRunEvent::WakeUpEnded {
                    ended_how: WakeUpEndCode::WorkerLost,
                    ..
                }
            )
        })
        .count();
    assert_eq!(lost, 1, "the supervisor lost {lost} wake-ups, expected 1");
    let _lost_wake = invariants::check_lost_wake_ups(&app, &root, &killed_worker).await;
    let hold_step = invariants::steps(&app, &listener)
        .await
        .into_iter()
        .find(|step| step.kind() == StepKind::Task)
        .expect("the hold task step");
    let hold_id = match &hold_step {
        StepFacts::Ended(ended) => match &ended.run {
            StepRun::StepHasRun(made) => task_id(made.run_id.clone(), "hold"),
            StepRun::StepHasNoRun => panic!("hold step has no run"),
        },
        other => panic!("hold step facts: {other}"),
    };
    let hold_run = program::hold_ref(hold_id);
    let attempts = invariants::attempts(&app, &hold_run).await;
    assert_eq!(attempts.len(), 2, "hold attempts: {attempts:?}");
    assert_eq!(
        invariants::check_lost_then_retried(&attempts, &killed_worker, "hold", false),
        1
    );

    // effects_once, bodies_bounded, no_overlap, lineage, outcome_everywhere on a fresh app, no_stuck_run.
    let sweeper_keys = [SWEEPER];
    let label_keys = [LABEL];
    invariants::check_effects_once(
        &url,
        &effect_set(&[("tidy", &sweeper_keys), ("checkpoint", &label_keys)]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    let _previous = starts.insert(body_key("tidy", SWEEPER), 1);
    let _previous = starts.insert(body_key("checkpoint", LABEL), 2);
    let _previous = starts.insert(body_key("hold", LISTENER), 2);
    invariants::check_body_starts(&url, &starts).await;
    let mut hold_attempts: BTreeMap<String, Vec<AttemptFacts>> = BTreeMap::new();
    let _previous = hold_attempts.insert(LISTENER.to_owned(), attempts.clone());
    invariants::check_tokens_grow_with_keys(&url, "hold", &[], &hold_attempts).await;
    if !inline_checkpoint {
        let checkpoint_step = facts
            .iter()
            .find(|step| step.kind() == StepKind::Task)
            .expect("the checkpoint task step");
        let checkpoint_id = match checkpoint_step {
            StepFacts::Ended(ended) => match &ended.run {
                StepRun::StepHasRun(made) => task_id(made.run_id.clone(), "checkpoint"),
                StepRun::StepHasNoRun => panic!("checkpoint step has no run"),
            },
            other => panic!("checkpoint step facts: {other}"),
        };
        let checkpoint_run = program::checkpoint_ref(checkpoint_id);
        let checkpoint_attempts = invariants::attempts(&app, &checkpoint_run).await;
        let mut checkpoint_by_key: BTreeMap<String, Vec<AttemptFacts>> = BTreeMap::new();
        let _previous = checkpoint_by_key.insert(LABEL.to_owned(), checkpoint_attempts);
        invariants::check_tokens_grow_with_keys(&url, "checkpoint", &[], &checkpoint_by_key).await;
    }
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    for (role, member, number) in [
        ("sweeper", &sweeper, program::SWEEPER_STEP),
        ("listener", &listener, program::LISTENER_STEP),
        ("idler", &idler, program::IDLER_STEP),
    ] {
        invariants::check_origin(
            &app,
            member,
            &Origin::SentByRun {
                run_id: RunId::Workflow(root.id().clone()),
                step: Some(number),
            },
        )
        .await;
        let _ = role;
    }
    let fresh = producer(
        program::definitions(mode, supervisor_signals, inline_checkpoint),
        &url,
    )
    .expect("the fresh app");
    invariants::check_workflow_end(
        &fresh,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    invariants::check_workflow_end(
        &fresh,
        &sweeper,
        RunEndKind::Completed,
        &completed_text(&tidy_done),
    )
    .await;
    fresh.close().await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn scenario_main(mode: Mode) {
    run_fleet(mode, false, false).await;
}

async fn scenario_signals(mode: Mode) {
    run_fleet(mode, true, false).await;
}

async fn scenario_inline(mode: Mode) {
    run_fleet(mode, false, true).await;
}

scenario_per_mode!(
    scenario_main,
    [
        Isolated => ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill_isolated,
        SharedAsync => ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill_shared_async,
    ]
);

scenario_per_mode!(
    scenario_signals,
    [
        Isolated => ctl_06_the_supervisor_signals_the_listener_through_a_recorded_call_isolated,
        SharedAsync => ctl_06_the_supervisor_signals_the_listener_through_a_recorded_call_shared_async,
    ]
);

scenario_per_mode!(
    scenario_inline,
    [
        Isolated => ctl_06_the_worker_dies_while_the_checkpoint_is_an_inline_step_isolated,
        SharedAsync => ctl_06_the_worker_dies_while_the_checkpoint_is_an_inline_step_shared_async,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_06_the_history_of_a_run_that_another_run_commanded_is_readable() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "ctl06hist")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(selection(mode, false, false), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode, false, false), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let root = start_supervisor(&app, mode, false, false).await;
    let listener = member_ref(&app, &root, program::LISTENER_STEP, program::listener_ref).await;
    let idler = member_ref(&app, &root, program::IDLER_STEP, program::idler_ref).await;
    let sent = app
        .signal(
            &listener,
            program::WAKE.with(Wake {
                note: "caller".to_owned(),
            }),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("Wake signal: {other:?}"),
    }
    wait_for_checkpoint(&app, &url, &root).await;
    ledger::open_gate(&url, &format!("checkpoint:{LABEL}"))
        .await
        .expect("open checkpoint gate");
    let _ = wait_for_end(&app, &root, RECOVERY_BOUND).await;
    let _ = wait_for_end(&app, &listener, RECOVERY_BOUND).await;
    let _ = wait_for_end(&app, &idler, RECOVERY_BOUND).await;
    ledger::open_gate(&url, &format!("hold:{LISTENER}"))
        .await
        .expect("open hold gate");
    let causes = invariants::state_causes(&app, &listener).await;
    assert_eq!(
        causes
            .iter()
            .filter(|cause| **cause == StateChangeCause::EndingByRunCancel)
            .count(),
        1,
        "listener state changes: {causes:?}"
    );
    let events = invariants::history(&app, &listener).await;
    let accepted = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
        .count();
    let consumed = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
        .count();
    assert_eq!(accepted, 1, "listener SignalAccepted events");
    assert_eq!(consumed, 1, "listener SignalConsumed events");
    let idler_events = invariants::history(&app, &idler).await;
    let requested = idler_events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::EndRequested { .. }))
        .count();
    assert_eq!(requested, 1, "the end request was recorded more than once");
    let idler_causes = invariants::state_causes(&app, &idler).await;
    assert_eq!(
        idler_causes
            .iter()
            .filter(|cause| **cause == StateChangeCause::EndingByEndWindow)
            .count(),
        1,
        "idler state changes: {idler_causes:?}"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The write of the end request of the supervisor waits for a lock that the test holds; then the server ends its
/// session. The next wake-up requests the end again. The child process of the broken wake-up lives on: the step of the
/// listener, which stands in the same process, keeps its attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_06_a_connection_that_breaks_while_an_end_request_is_written_costs_only_that_wake_up() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "ctl06endreq")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(selection(mode, false, false), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode, false, false), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let root = start_supervisor(&app, mode, false, false).await;
    let listener = member_ref(&app, &root, program::LISTENER_STEP, program::listener_ref).await;
    let idler = member_ref(&app, &root, program::IDLER_STEP, program::idler_ref).await;
    let sent = app
        .signal(
            &listener,
            program::WAKE.with(Wake {
                note: "caller".to_owned(),
            }),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("Wake signal: {other:?}"),
    }
    wait_for_checkpoint(&app, &url, &root).await;
    wait_for_starts(&app, &root, &url, "hold", LISTENER, 1).await;
    // The end request is the only signal that is written from here on.
    let held = HeldWrites::hold(&url, "perennial_workflow_run_signals").await;
    ledger::open_gate(&url, &format!("checkpoint:{LABEL}"))
        .await
        .expect("open checkpoint gate");
    held.end_waiting_session("perennial_workflow_run_signals")
        .await;
    held.release().await;

    let end = wait_for_end(&app, &root, STEP_BOUND).await;
    let expected = Supervised {
        label: LABEL.to_owned(),
        listener_status: "woken".to_owned(),
    };
    // The supervisor returns this only when its end request was answered.
    // guarantee: O11p
    assert_eq!(
        end.as_ref().ok(),
        Some(&expected),
        "supervisor end: {end:?}"
    );
    let requested = invariants::history(&app, &idler)
        .await
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::EndRequested { .. }))
        .count();
    // guarantee: O11p
    assert_eq!(
        requested, 1,
        "the end request was recorded {requested} times"
    );
    let history = invariants::history(&app, &root).await;
    let _generations = invariants::check_wake_ups_serial(&history, &root);
    // guarantee: O11p
    assert!(
        history.iter().all(|row| !matches!(
            row.event,
            WorkflowRunEvent::WakeUpEnded {
                exit_kind: Some(_),
                ..
            }
        )),
        "a lost connection ended a child process: {history:?}"
    );
    let holds = invariants::ledger_starts(&url, Some("hold")).await;
    // guarantee: O11p
    assert_eq!(
        holds.iter().filter(|start| start.key == LISTENER).count(),
        1,
        "the listener lost its step with the connection of another run: {holds:?}"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
