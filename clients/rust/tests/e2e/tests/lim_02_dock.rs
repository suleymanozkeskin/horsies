//! Scenario LIM-02: warehouse dock slots, wait limits, deadlines, a live bound change, a reuse delay, per-key
//! limits and a quarantined holder.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    Client, CommandOutcome, LimitKey, LimitPlace, LimitRole, LimitSetMaxOpenOutcome, PageRequest,
    Reason, ReasonCode, RunDeadline, RunEndKind, RunSummary, RunningSteps, StartBy, WaitAnswer,
    WaitError, WorkflowRunState,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::invariants::{
    self, BodyKey, StepAddress, Waited, body_key, completed_text, effect_set,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mix_helpers::wait_step_run_id;
use perennial_e2e::mod_helpers::wait_completed;
use perennial_e2e::obs_ver_helpers::check_fresh_app_reads;
use perennial_e2e::programs::dock::{
    self as program, COOL_NAME, COOL_REUSE_DELAY, CoolIn, Cooled, DOCK_NAME, DOCK_RAISED_MAX_OPEN,
    DOOR_NAME, DockGraphRef, DockParentRef, DockSessionRef, DoorIn, DoorOut, ParentIn, SessionIn,
    SessionOut, UnloadIn, UnloadRef, dock_gate, door_gate,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::sch_helpers::pass_database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const START_BY: Duration = Duration::from_secs(1);

/// How long the paused run must keep its place. The body of the waiting run begins 0.07 to 0.11 s after a place comes
/// free (Python client, 16 cores, three test processes at once).
const PAUSED_FOR: chrono::Duration = chrono::Duration::seconds(2);

trait HasPlace {
    fn place(&self) -> LimitPlace;
}

impl HasPlace for perennial::TaskRunFacts {
    fn place(&self) -> LimitPlace {
        self.limit_place
    }
}

impl HasPlace for perennial::WorkflowRunFacts {
    fn place(&self) -> LimitPlace {
        self.limit_place
    }
}

async fn place_of<R>(app: &Client, run: &R) -> LimitPlace
where
    R: perennial::RunRef,
    R::Facts: HasPlace,
{
    let state = app.state(run).await.expect("the state read");
    HasPlace::place(&state)
}

async fn holders(
    app: &Client,
    name: &str,
    role: LimitRole,
    key: Option<&str>,
) -> Vec<perennial::RunId> {
    let limit_key = match key {
        Some(key) => LimitKey::Text(key),
        None => LimitKey::All,
    };
    let page = app
        .limits()
        .list_runs(
            name,
            limit_key,
            Some(role),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("limits().list_runs");
    page.items.iter().map(RunSummary::run_id).collect()
}

async fn wait_places(
    app: &Client,
    name: &str,
    holding: &[perennial::RunId],
    waiting: &[perennial::RunId],
    key: Option<&str>,
    what: &str,
) {
    let holding: Vec<String> = holding.iter().map(ToString::to_string).collect();
    let waiting: Vec<String> = waiting.iter().map(ToString::to_string).collect();
    wait_until(
        async || {
            let held: Vec<String> = holders(app, name, LimitRole::HoldsPlace, key)
                .await
                .iter()
                .map(ToString::to_string)
                .collect();
            let waits: Vec<String> = holders(app, name, LimitRole::WaitsForPlace, key)
                .await
                .iter()
                .map(ToString::to_string)
                .collect();
            let mut held_sorted = held.clone();
            let mut holding_sorted = holding.clone();
            held_sorted.sort();
            holding_sorted.sort();
            (held_sorted == holding_sorted && waits == waiting).then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_starts(url: &str, body: &str, count: usize, what: &str) {
    wait_until(
        async || (invariants::ledger_starts(url, Some(body)).await.len() >= count).then_some(()),
        STEP_BOUND,
        what,
    )
    .await;
}

async fn began(url: &str, body: &str, key: &str) -> bool {
    invariants::ledger_starts(url, Some(body))
        .await
        .iter()
        .any(|start| start.key == key)
}

fn check_deadline_code<R>(outcome: &Waited<R>, code: ReasonCode, subject: &str)
where
    R: perennial::RunRef,
    R::EndReason: Reason,
{
    match outcome {
        Err(WaitError::NotCompleted(failure)) => {
            // guarantee: R08p
            assert_eq!(
                Reason::code(&failure.reason),
                code,
                "{subject}: deadline reason"
            )
        }
        other => panic!(
            "{subject}: not NotCompleted {code}: {}",
            match other {
                Ok(WaitAnswer::Completed(_)) => "Completed",
                Ok(WaitAnswer::StillOpen(_)) => "StillOpen",
                Err(WaitError::Failed(_)) => "Failed",
                Err(WaitError::NotRead(_)) => "NotRead",
                Err(WaitError::NotCompleted(_)) => "NotCompleted",
            }
        ),
    }
}

async fn open_gate(url: &str, gate: &str) {
    match ledger::open_gate(url, gate).await {
        Ok(()) => {}
        Err(error) => panic!("open gate {gate}: {error}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "lim02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Dock, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;

    // limit_where wait|caller_send: five unloads, a limit of two: the first two hold, the other three wait.
    let mut unloads: Vec<UnloadRef> = Vec::new();
    for number in 1..=5 {
        let sent = perennial_e2e::harness::when_range_open(async || {
            app.send(program::unload_call(
                mode,
                UnloadIn {
                    r#ref: format!("u{number}"),
                },
            ))
            .await
        })
        .await;
        match sent {
            perennial::SendOutcome::Sent(sent) => unloads.push(sent.run),
            other => panic!("unload u{number}: {other:?}"),
        }
    }
    let unload_ids: Vec<perennial::RunId> = unloads
        .iter()
        .map(|run| perennial::RunId::Task(run.id().clone()))
        .collect();
    wait_places(
        &app,
        DOCK_NAME,
        &unload_ids[..2],
        &unload_ids[2..],
        None,
        "two holders and three waiting unloads",
    )
    .await;
    wait_starts(&url, "unload", 2, "two unload bodies at the gate").await;
    let keys: BTreeSet<String> = invariants::ledger_starts(&url, Some("unload"))
        .await
        .into_iter()
        .map(|start| start.key)
        .collect();
    // guarantee: R09p
    assert_eq!(
        keys,
        ["u1".to_owned(), "u2".to_owned()].into_iter().collect(),
        "the unload bodies at their gates"
    );
    // guarantee: R10p
    assert_eq!(place_of(&app, &unloads[0]).await, LimitPlace::HoldsPlace);
    // guarantee: R12p
    assert_eq!(place_of(&app, &unloads[2]).await, LimitPlace::WaitsForPlace);

    // limit_where set_max_open|caller_send: a live bound of three lets the next waiting unload begin at once.
    let raised = app
        .limits()
        .set_max_open(DOCK_NAME, DOCK_RAISED_MAX_OPEN, "scenario")
        .await;
    match raised {
        LimitSetMaxOpenOutcome::MaxOpenChanged(changed) => {
            // guarantee: C11
            assert_eq!(changed.max_open, DOCK_RAISED_MAX_OPEN);
            // guarantee: R33p
            assert_eq!(changed.holders_above, 0);
        }
        other => panic!("set_max_open: {other:?}"),
    }
    wait_places(
        &app,
        DOCK_NAME,
        &unload_ids[..3],
        &unload_ids[3..],
        None,
        "three holders after the bound change",
    )
    .await;
    wait_starts(&url, "unload", 3, "the third unload at the gate").await;
    let keys: BTreeSet<String> = invariants::ledger_starts(&url, Some("unload"))
        .await
        .into_iter()
        .map(|start| start.key)
        .collect();
    assert_eq!(
        keys,
        ["u1", "u2", "u3"].into_iter().map(str::to_owned).collect()
    );
    let state = app.limits().state(DOCK_NAME).await.expect("limit state");
    assert_eq!(state.max_open, DOCK_RAISED_MAX_OPEN);

    // limit_where deadline_waiting|caller_send and |caller_start: a run whose deadline passes while it waits.
    let late_unload = app
        .send(
            program::unload_call(
                mode,
                UnloadIn {
                    r#ref: "late".to_owned(),
                },
            )
            .start_by(StartBy::FirstAttempt(START_BY)),
        )
        .await;
    let late_unload = match late_unload {
        perennial::SendOutcome::Sent(sent) => sent.run,
        other => panic!("late unload: {other:?}"),
    };
    let late_session = app
        .start(
            program::dock_session_call(
                mode,
                SessionIn {
                    r#ref: "late".to_owned(),
                    raises: false,
                },
            )
            .deadline(RunDeadline::After(START_BY)),
        )
        .await;
    let late_session = match late_session {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("late session: {other:?}"),
    };
    let late_unload_end = app.wait(&late_unload, STEP_BOUND).await;
    check_deadline_code::<UnloadRef>(
        &late_unload_end,
        ReasonCode::DeadlinePassedWaitingForLimitPlace,
        "late unload",
    );
    let late_session_end = app.wait(&late_session, STEP_BOUND).await;
    check_deadline_code::<DockSessionRef>(
        &late_session_end,
        ReasonCode::WorkflowRunDeadlinePassedWaitingForLimitPlace,
        "late session",
    );
    assert_eq!(
        place_of(&app, &late_unload).await,
        LimitPlace::PlaceReleased
    );

    // limit_where wait|child_start and wait|graph_child_node: a durable and a graph start a dock_session each.
    let parent = app
        .start(program::dock_parent_call(
            mode,
            ParentIn {
                r#ref: "pd".to_owned(),
            },
        ))
        .await;
    let parent: DockParentRef = match parent {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("parent start: {other:?}"),
    };
    wait_until(
        async || {
            (holders(&app, DOCK_NAME, LimitRole::WaitsForPlace, None)
                .await
                .len()
                == 3)
                .then_some(())
        },
        STEP_BOUND,
        "the durable parent's child waiting for a place",
    )
    .await;
    let graph = app
        .start(program::dock_graph_call(
            mode,
            ParentIn {
                r#ref: "pg".to_owned(),
            },
        ))
        .await;
    let graph: DockGraphRef = match graph {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("graph start: {other:?}"),
    };
    wait_until(
        async || {
            (holders(&app, DOCK_NAME, LimitRole::WaitsForPlace, None)
                .await
                .len()
                == 4)
                .then_some(())
        },
        STEP_BOUND,
        "the graph's child node waiting for a place",
    )
    .await;
    let waiting = holders(&app, DOCK_NAME, LimitRole::WaitsForPlace, None).await;
    let first_two: Vec<String> = waiting[..2].iter().map(ToString::to_string).collect();
    let expected_first: Vec<String> = unload_ids[3..].iter().map(ToString::to_string).collect();
    // guarantee: G08p
    assert_eq!(
        first_two, expected_first,
        "the waiting unloads are first, in arrival order"
    );

    // The gates open one at a time: each place that frees goes to the next waiting run in arrival order.
    open_gate(&url, &dock_gate("u1")).await;
    wait_until(
        async || began(&url, "unload", "u4").await.then_some(()),
        STEP_BOUND,
        "u4 begins when u1 ends",
    )
    .await;
    assert!(!began(&url, "unload", "u5").await && !began(&url, "session", "pd").await);
    open_gate(&url, &dock_gate("u2")).await;
    wait_until(
        async || began(&url, "unload", "u5").await.then_some(()),
        STEP_BOUND,
        "u5 begins when u2 ends",
    )
    .await;
    // guarantee: G08p
    assert!(!began(&url, "session", "pd").await && !began(&url, "session", "pg").await);
    open_gate(&url, &dock_gate("u3")).await;
    wait_until(
        async || began(&url, "session", "pd").await.then_some(()),
        STEP_BOUND,
        "the parent child session begins when u3 ends",
    )
    .await;
    wait_until(
        async || began(&url, "session", "pg").await.then_some(()),
        STEP_BOUND,
        "the graph child session begins after it",
    )
    .await;
    open_gate(&url, &dock_gate("u4")).await;
    open_gate(&url, &dock_gate("u5")).await;
    let parent_end = match app.wait(&parent, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the parent end: {other:?}"),
    };
    let graph_end = match app.wait(&graph, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the graph end: {other:?}"),
    };
    assert_eq!(
        parent_end,
        SessionOut {
            r#ref: "pd".to_owned()
        }
    );
    assert_eq!(
        graph_end,
        SessionOut {
            r#ref: "pg".to_owned()
        }
    );
    for run in &unloads {
        assert!(
            matches!(
                app.wait(run, STEP_BOUND).await,
                Ok(WaitAnswer::Completed(_))
            ),
            "unload {} did not complete",
            run.id()
        );
    }
    let session_starts = ledger::start_times(&url, "session")
        .await
        .expect("session start times");
    assert!(
        session_starts["pd"][0] < session_starts["pg"][0],
        "{session_starts:?}"
    );
    assert_eq!(
        holders(&app, DOCK_NAME, LimitRole::HoldsPlace, None).await,
        Vec::new()
    );

    // limit_where per_key|caller_start: door A twice and door B: B and the first A run, the second A waits.
    let mut doors: BTreeMap<String, perennial::DurableRunRef<DoorIn, DoorOut, perennial::NoError>> =
        BTreeMap::new();
    for (door, number) in [("A", 1_u32), ("A", 2_u32), ("B", 1_u32)] {
        let started = app
            .start(program::door_session_call(
                mode,
                DoorIn {
                    door: door.to_owned(),
                    number,
                },
            ))
            .await;
        let run = match started {
            perennial::StartOutcome::Started(started) => started.run,
            other => panic!("door {door}:{number}: {other:?}"),
        };
        let _previous = doors.insert(format!("{door}:{number}"), run);
    }
    let door_a1 = vec![perennial::RunId::Workflow(doors["A:1"].id().clone())];
    let door_a2 = vec![perennial::RunId::Workflow(doors["A:2"].id().clone())];
    let door_b1 = vec![perennial::RunId::Workflow(doors["B:1"].id().clone())];
    wait_places(
        &app,
        DOOR_NAME,
        &door_a1,
        &door_a2,
        Some("A"),
        "door A: one holder, one waiting",
    )
    .await;
    wait_places(
        &app,
        DOOR_NAME,
        &door_b1,
        &[],
        Some("B"),
        "door B holds its own place",
    )
    .await;
    wait_starts(&url, "door", 2, "the first run of each door at its gate").await;
    let door_keys: BTreeSet<String> = invariants::ledger_starts(&url, Some("door"))
        .await
        .into_iter()
        .map(|start| start.key)
        .collect();
    assert_eq!(
        door_keys,
        ["A:1".to_owned(), "B:1".to_owned()].into_iter().collect()
    );
    open_gate(&url, &door_gate("A", 1)).await;
    wait_starts(
        &url,
        "door",
        3,
        "the second run of door A begins after the first ended",
    )
    .await;
    open_gate(&url, &door_gate("A", 2)).await;
    open_gate(&url, &door_gate("B", 1)).await;
    for (label, run) in &doors {
        let mut parts = label.split(':');
        let door = parts.next().expect("a door");
        let number: u32 = parts.next().expect("a number").parse().expect("an integer");
        let end = match app.wait(run, STEP_BOUND).await {
            Ok(WaitAnswer::Completed(value)) => value,
            other => panic!("door {label}: {other:?}"),
        };
        assert_eq!(
            end,
            DoorOut {
                door: door.to_owned(),
                number,
            }
        );
    }

    // limit_where held_by_quarantined|caller_start: a session that raises is quarantined and keeps its place.
    let bad = app
        .start(program::dock_session_call(
            mode,
            SessionIn {
                r#ref: "bad".to_owned(),
                raises: true,
            },
        ))
        .await;
    let bad: DockSessionRef = match bad {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("bad session start: {other:?}"),
    };
    wait_until(
        async || match app.state(&bad).await {
            Ok(state) => matches!(state.state, WorkflowRunState::Quarantined(_)).then_some(()),
            Err(_) => None,
        },
        STEP_BOUND,
        "the raising session quarantined",
    )
    .await;
    assert_eq!(
        holders(&app, DOCK_NAME, LimitRole::HoldsPlace, None).await,
        vec![perennial::RunId::Workflow(bad.id().clone())]
    );
    let cancelled = app
        .cancel(&bad, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let bad_end = app.wait(&bad, STEP_BOUND).await;
    check_deadline_code::<DockSessionRef>(&bad_end, ReasonCode::CancelledByOperator, "bad session");
    assert_eq!(
        holders(&app, DOCK_NAME, LimitRole::HoldsPlace, None).await,
        Vec::new()
    );
    assert_eq!(place_of(&app, &bad).await, LimitPlace::PlaceReleased);

    // limit_where reuse_delay|caller_send: the second cool_down begins no earlier than the reuse delay after the
    // first run took its place.
    let first_cool = app
        .send(program::cool_down_call(
            mode,
            CoolIn {
                r#ref: "c1".to_owned(),
            },
        ))
        .await;
    let first_cool = match first_cool {
        perennial::SendOutcome::Sent(sent) => sent.run,
        other => panic!("first cool: {other:?}"),
    };
    let second_cool = app
        .send(program::cool_down_call(
            mode,
            CoolIn {
                r#ref: "c2".to_owned(),
            },
        ))
        .await;
    let second_cool = match second_cool {
        perennial::SendOutcome::Sent(sent) => sent.run,
        other => panic!("second cool: {other:?}"),
    };
    let first_end = match app.wait(&first_cool, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("first cool end: {other:?}"),
    };
    assert_eq!(
        first_end,
        Cooled {
            r#ref: "c1".to_owned()
        }
    );
    let second_end = match app.wait(&second_cool, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("second cool end: {other:?}"),
    };
    assert_eq!(
        second_end,
        Cooled {
            r#ref: "c2".to_owned()
        }
    );
    let first_state = app.state(&first_cool).await.expect("first cool state");
    let cool_starts = ledger::start_times(&url, "cool")
        .await
        .expect("cool start times");
    let gap = cool_starts["c2"][0] - first_state.sent_at;
    let gap = gap.to_std().expect("a positive gap");
    assert!(
        gap >= COOL_REUSE_DELAY,
        "the second cool_down began {gap:?} after the first run took its place"
    );
    assert_eq!(
        holders(&app, COOL_NAME, LimitRole::HoldsPlace, None).await,
        Vec::new()
    );

    // Place progression: every limited run that ended released its place.
    for run in &unloads {
        assert_eq!(
            place_of(&app, run).await,
            LimitPlace::PlaceReleased,
            "{}",
            run.id()
        );
    }
    for run in doors.values() {
        assert_eq!(
            place_of(&app, run).await,
            LimitPlace::PlaceReleased,
            "{}",
            run.id()
        );
    }
    assert_eq!(place_of(&app, &first_cool).await, LimitPlace::PlaceReleased);
    assert_eq!(
        place_of(&app, &second_cool).await,
        LimitPlace::PlaceReleased
    );
    assert_eq!(
        place_of(&app, &late_unload).await,
        LimitPlace::PlaceReleased
    );
    assert_eq!(
        place_of(&app, &late_session).await,
        LimitPlace::PlaceReleased
    );
    assert_eq!(place_of(&app, &bad).await, LimitPlace::PlaceReleased);
    let pd_id = invariants::workflow_id(
        wait_step_run_id(
            &app,
            &parent,
            StepAddress::Number(1),
            "the parent child session",
        )
        .await,
        "parent child",
    );
    let pg_id = invariants::workflow_id(
        wait_step_run_id(
            &app,
            &graph,
            StepAddress::Node("session"),
            "the graph child session",
        )
        .await,
        "graph child",
    );
    for run in [
        program::dock_session_ref(pd_id),
        program::dock_session_ref(pg_id),
    ] {
        assert_eq!(
            place_of(&app, &run).await,
            LimitPlace::PlaceReleased,
            "{}",
            run.id()
        );
    }

    // outcome_everywhere and lineage.
    invariants::check_workflow_end(
        &app,
        &parent,
        RunEndKind::Completed,
        &completed_text(&parent_end),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &graph,
        RunEndKind::Completed,
        &completed_text(&graph_end),
    )
    .await;
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[(parent, completed_text(&parent_end))],
    )
    .await;
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[(graph, completed_text(&graph_end))],
    )
    .await;

    // effects_once and bodies_bounded: every begun run ran once; the late runs never began.
    let unload_keys = ["u1", "u2", "u3", "u4", "u5"];
    let session_keys = ["pd", "pg"];
    let door_effect_keys = ["A:1", "A:2", "B:1"];
    let cool_keys = ["c1", "c2"];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("unload", &unload_keys),
            ("session", &session_keys),
            ("door", &door_effect_keys),
            ("cool", &cool_keys),
        ]),
    )
    .await;
    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for key in unload_keys {
        let _previous = expected_starts.insert(body_key("unload", key), 1);
    }
    for key in session_keys {
        let _previous = expected_starts.insert(body_key("session", key), 1);
    }
    for key in cool_keys {
        let _previous = expected_starts.insert(body_key("cool", key), 1);
    }
    for key in door_effect_keys {
        let _previous = expected_starts.insert(body_key("door", key), 1);
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// A run of door A with the number `number`.
fn door_a(number: u32) -> DoorIn {
    DoorIn {
        door: "A".to_owned(),
        number,
    }
}

async fn paused_holder(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "lim02_paused_holder")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::Dock, mode), "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let holder = mix::start_run(&app, || program::door_session_call(mode, door_a(1))).await;
    wait_starts(&url, "door", 1, "the step of the first run at its gate").await;
    let waiter = mix::start_run(&app, || program::door_session_call(mode, door_a(2))).await;
    let holder_id = perennial::RunId::Workflow(holder.id().clone());
    let waiter_id = perennial::RunId::Workflow(waiter.id().clone());
    wait_places(
        &app,
        DOOR_NAME,
        std::slice::from_ref(&holder_id),
        std::slice::from_ref(&waiter_id),
        Some("A"),
        "one holder, one waiting run",
    )
    .await;
    let paused = app.pause(&holder, "scenario").await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );

    // The step of the paused run ends, so the run has no open work left: it stays open by its pause alone.
    open_gate(&url, &door_gate("A", 1)).await;
    let step = program::door_hold_ref(mix::task_step_run_id(&app, &holder, 1).await);
    let first_done = DoorOut {
        door: "A".to_owned(),
        number: 1,
    };
    assert_eq!(wait_completed(&app, &step, STEP_BOUND).await, first_done);
    let _passed = pass_database_time(&app, PAUSED_FOR, "the pause").await;
    let state = app.state(&holder).await.expect("the state of the holder");
    assert!(
        matches!(state.state, WorkflowRunState::Paused(_)),
        "{state:?}"
    );
    let held = holders(&app, DOOR_NAME, LimitRole::HoldsPlace, Some("A")).await;
    let waiting = holders(&app, DOOR_NAME, LimitRole::WaitsForPlace, Some("A")).await;
    // guarantee: R09p
    assert_eq!(
        (held, waiting),
        (vec![holder_id], vec![waiter_id.clone()]),
        "the paused run lost its place"
    );
    let begun: Vec<String> = invariants::ledger_starts(&url, Some("door"))
        .await
        .into_iter()
        .map(|start| start.key)
        .collect();
    // guarantee: R09p
    assert_eq!(begun, ["A:1"], "the waiting run began");

    let resumed = app.resume(&holder, "scenario").await;
    assert!(
        matches!(resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );
    assert_eq!(wait_completed(&app, &holder, STEP_BOUND).await, first_done);
    wait_places(
        &app,
        DOOR_NAME,
        &[waiter_id],
        &[],
        Some("A"),
        "the place goes to the waiting run",
    )
    .await;
    open_gate(&url, &door_gate("A", 2)).await;
    let second_done = DoorOut {
        door: "A".to_owned(),
        number: 2,
    };
    assert_eq!(wait_completed(&app, &waiter, STEP_BOUND).await, second_done);
    invariants::check_effects_once(&url, &effect_set(&[("door", &["A:1", "A:2"])])).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => lim_02_isolated,
        SharedAsync => lim_02_shared_async,
    ]
);

scenario_per_mode!(
    paused_holder,
    [
        Isolated => lim_02_a_paused_run_keeps_its_place_and_the_run_that_waits_for_it_does_not_begin_isolated,
        SharedAsync => lim_02_a_paused_run_keeps_its_place_and_the_run_that_waits_for_it_does_not_begin_shared_async,
    ]
);
