//! Scenario QUE-01: workflow steps claimed by queue priority and step priority on one seat, a paused queue that lets
//! a step's deadline pass, a queue cap over wake-ups and steps, a cluster cap, and the queue of a child graph's tasks.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use horsies::{
    Client, CommandOutcome, PageRequest, RunEndKind, RunFilter, RunSummary, StartOutcome,
    StepFacts, StepKind, TaskRunId, TaskRunQueue, TaskRunState, WaitAnswer, WorkflowRef,
    WorkflowRunEvent,
};
use horsies_e2e::flt_helpers::{check_queue_state, max_overlap};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::invariants::{self, BodyKey, StepAddress, body_key, completed_text, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::mix_helpers::wait_step_run_id;
use horsies_e2e::obs_ver_helpers::check_fresh_app_reads;
use horsies_e2e::programs::queues::{
    self as program, BLOCKER_GATE, BULK_CAP, BULK_QUEUE, CAPPED_FAN_STEPS, CLUSTER_CAP,
    CLUSTER_FAN_BULK, CLUSTER_FAN_URGENT, CLUSTER_GATE, FAN_GATE, REPORT_NODES, REPORTS_QUEUE, Ran,
    ReportGraphRef, RunIn, SINGLE_HOLD_GATE, SWEEP_PRIORITIES, StepIn, Stepped, TaskRef,
    URGENT_QUEUE, URGENT_STEPS,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

fn expected_claim_groups() -> Vec<(&'static str, BTreeSet<String>)> {
    vec![
        (
            "urgent",
            (1..=URGENT_STEPS).map(|n| format!("u{n}")).collect(),
        ),
        (
            "report",
            ["rush-1".to_owned(), "rush-2".to_owned()]
                .into_iter()
                .collect(),
        ),
    ]
}

fn expected_bulk_order() -> Vec<(&'static str, String)> {
    let mut priorities = SWEEP_PRIORITIES.to_vec();
    priorities.sort_unstable();
    priorities
        .into_iter()
        .map(|priority| ("bulk", format!("p{priority}")))
        .collect()
}

async fn queued_task_steps<W: WorkflowRef>(app: &Client, run: &W, count: usize) -> bool {
    let open = invariants::steps(app, run)
        .await
        .iter()
        .filter(|step| step.kind() == StepKind::Task)
        .count();
    open >= count
}

async fn queue_of<W: WorkflowRef>(
    app: &Client,
    run: &W,
    number: u32,
    make_ref: fn(TaskRunId) -> TaskRef,
) -> String {
    let made = wait_step_run_id(app, run, StepAddress::Number(number), "step run").await;
    let task_id = invariants::task_id(made, "step run");
    let task_run = make_ref(task_id);
    let state = app.state(&task_run).await.expect("task state");
    match state.queue {
        TaskRunQueue::OnQueue(on) => on.name,
        TaskRunQueue::InlineStepRun | TaskRunQueue::DatabaseStepRun => {
            panic!("step {number}: queue {:?}", state.queue)
        }
    }
}

async fn report_graphs(app: &Client) -> Vec<ReportGraphRef> {
    let page = app
        .ops()
        .list_runs(
            RunFilter::workflow_runs().definition(program::report_graph_definition()),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("list report graphs");
    page.items
        .iter()
        .map(|item| {
            let run = invariants::workflow_id(RunSummary::run(item), "report graph");
            program::report_graph_ref(run)
        })
        .collect()
}

async fn pass_database_time(app: &Client, span: Duration, what: &str) {
    let start = app.ops().database_time().await.expect("database time");
    let until = start + chrono::Duration::from_std(span).expect("a chrono span");
    wait_until(
        async || {
            let now = app.ops().database_time().await.ok()?;
            (now >= until).then_some(())
        },
        span + STEP_BOUND,
        what,
    )
    .await;
}

async fn standing(url: &str, body: &str, keys: &BTreeSet<String>) -> usize {
    invariants::ledger_starts(url, Some(body))
        .await
        .iter()
        .filter(|start| keys.contains(&start.key))
        .count()
}

fn wake_up_spans(events: &[horsies::HistoryRow]) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
    events
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded {
                began_at, ended_at, ..
            } => Some((*began_at, *ended_at)),
            _ => None,
        })
        .collect()
}

fn as_refs(keys: &[String]) -> Vec<&str> {
    keys.iter().map(String::as_str).collect()
}

fn completed_ran(label: &str, count: usize) -> Ran {
    Ran {
        label: label.to_owned(),
        detail: vec!["COMPLETED"; count].join(","),
    }
}

async fn started_run(
    _app: &Client,
    outcome: StartOutcome<program::RunRefAlias>,
) -> program::RunRefAlias {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("a workflow start: {other:?}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "que01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let one_selection = Selection {
        program: Program::Queues,
        mode,
        build: Build::QueOneSeat,
    };
    let one_seat = scenario
        .workers
        .start(one_selection, "w-one-seat", &[])
        .expect("the one-seat worker starts");
    let one_seat_pid = scenario.workers.pid(one_seat);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, one_seat_pid).await;

    // queue_priority, step_priority, child_queue_binding: the one task seat is held; every step is queued; then the
    // seat is freed and claims in order.
    let blocker = when_range_open(async || {
        app.send(program::blocker_call(
            mode,
            StepIn {
                key: "blocker".to_owned(),
                gate: BLOCKER_GATE.to_owned(),
            },
        ))
        .await
    })
    .await;
    let _blocker = match blocker {
        horsies::SendOutcome::Sent(sent) => sent.run,
        other => panic!("the blocker: {other:?}"),
    };
    wait_until(
        async || {
            (!invariants::ledger_starts(&url, Some("blocker"))
                .await
                .is_empty())
            .then_some(())
        },
        STEP_BOUND,
        "the blocker holding the only task seat",
    )
    .await;
    let sweep = started_run(
        &app,
        app.start(program::sweep_call(
            mode,
            RunIn {
                label: "sweep".to_owned(),
            },
        ))
        .await,
    )
    .await;
    let rush = started_run(
        &app,
        app.start(program::rush_call(
            mode,
            RunIn {
                label: "rush".to_owned(),
            },
        ))
        .await,
    )
    .await;

    wait_until(
        async || {
            if !queued_task_steps(&app, &sweep, SWEEP_PRIORITIES.len()).await {
                return None;
            }
            if !queued_task_steps(&app, &rush, URGENT_STEPS as usize).await {
                return None;
            }
            let graphs = report_graphs(&app).await;
            if graphs.len() != 1 {
                return None;
            }
            let nodes = invariants::steps(&app, &graphs[0])
                .await
                .iter()
                .filter(|step| step.kind() == StepKind::Task)
                .count();
            (nodes >= REPORT_NODES as usize).then_some(())
        },
        STEP_BOUND,
        "every step and node queued behind the blocker",
    )
    .await;
    let not_blocker: Vec<ledger::BodyStart> = invariants::ledger_starts(&url, None)
        .await
        .into_iter()
        .filter(|start| start.body != "blocker")
        .collect();
    // guarantee: C2
    assert!(
        not_blocker.is_empty(),
        "a step began on the held seat: {not_blocker:?}"
    );
    match ledger::open_gate(&url, BLOCKER_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open blocker gate: {error}"),
    }
    let sweep_end = match app.wait(&sweep, STEP_BOUND * 2).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the sweep end: {other:?}"),
    };
    let rush_end = match app.wait(&rush, STEP_BOUND * 2).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the rush end: {other:?}"),
    };
    let order: Vec<(String, String)> = invariants::ledger_starts(&url, None)
        .await
        .into_iter()
        .filter(|start| start.body != "blocker")
        .map(|start| (start.body, start.key))
        .collect();
    let mut position = 0usize;
    for (body, keys) in expected_claim_groups() {
        let group = &order[position..position + keys.len()];
        let group_keys: BTreeSet<String> = group.iter().map(|(_, key)| key.clone()).collect();
        // guarantee: C4
        assert_eq!(group_keys, keys, "claim order {order:?}");
        // guarantee: D62p
        assert!(
            group.iter().all(|(name, _)| name == body),
            "claim order {order:?}"
        );
        position += keys.len();
    }
    let remaining: Vec<(&str, String)> = order[position..]
        .iter()
        .map(|(body, key)| (body.as_str(), key.clone()))
        .collect();
    // guarantee: C11
    assert_eq!(remaining, expected_bulk_order(), "claim order {order:?}");
    // guarantee: D12p
    assert_eq!(sweep_end, completed_ran("sweep", SWEEP_PRIORITIES.len()));
    assert_eq!(rush_end, completed_ran("rush", URGENT_STEPS as usize + 1));

    // TaskRunState.queue names each step's queue, the child graph's tasks on their own queue.
    let sweep_numbers: Vec<u32> = invariants::steps(&app, &sweep)
        .await
        .iter()
        .filter(|step| step.kind() == StepKind::Task)
        .map(StepFacts::number)
        .collect();
    for number in sweep_numbers {
        assert_eq!(
            queue_of(&app, &sweep, number, program::bulk_step_ref).await,
            BULK_QUEUE
        );
    }
    let urgent_numbers: Vec<u32> = invariants::steps(&app, &rush)
        .await
        .iter()
        .filter(|step| step.kind() == StepKind::Task)
        .map(StepFacts::number)
        .collect();
    for number in urgent_numbers {
        assert_eq!(
            queue_of(&app, &rush, number, program::urgent_step_ref).await,
            URGENT_QUEUE
        );
    }
    let graphs = report_graphs(&app).await;
    assert_eq!(graphs.len(), 1, "the report graph count");
    let child = graphs[0].clone();
    for node_id in ["first", "second"] {
        let made = wait_step_run_id(&app, &child, StepAddress::Node(node_id), node_id).await;
        let task_id = invariants::task_id(made, node_id);
        let state: TaskRunState = app
            .state(&program::report_task_ref(task_id))
            .await
            .expect("report task state");
        check_queue_state(&state, REPORTS_QUEUE, node_id);
    }

    // queue_pause, compose_end durable>task|deadline_passed: a paused queue lets the deadline of a waiting step
    // pass; the bulk work that was running goes on and finishes.
    let single = app
        .send(program::hold_bulk_call(
            mode,
            StepIn {
                key: "single".to_owned(),
                gate: SINGLE_HOLD_GATE.to_owned(),
            },
        ))
        .await;
    let single = match single {
        horsies::SendOutcome::Sent(sent) => sent.run,
        other => panic!("the single bulk task: {other:?}"),
    };
    wait_until(
        async || {
            let started = invariants::ledger_starts(&url, Some("hold_bulk"))
                .await
                .iter()
                .any(|start| start.key == "single");
            started.then_some(())
        },
        STEP_BOUND,
        "the running bulk task at its gate",
    )
    .await;
    let paused = app.queues().pause(BULK_QUEUE, "scenario").await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "queue pause: {paused:?}"
    );
    let watch = started_run(
        &app,
        app.start(program::pause_watch_call(
            mode,
            RunIn {
                label: "watch".to_owned(),
            },
        ))
        .await,
    )
    .await;
    let watch_end = match app.wait(&watch, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the watch end: {other:?}"),
    };
    assert_eq!(
        watch_end,
        Ran {
            label: "watch".to_owned(),
            detail: "DEADLINE_PASSED_WHILE_QUEUE_PAUSED".to_owned(),
        }
    );
    let paused_started = invariants::ledger_starts(&url, Some("bulk"))
        .await
        .iter()
        .any(|start| start.key == "paused");
    assert!(!paused_started, "a paused queue began a step");
    let effects = ledger::effects(&url).await.expect("the ledger effects");
    assert!(
        !effects.iter().any(|effect| effect.key == "single"),
        "the running task ended before its gate"
    );
    match ledger::open_gate(&url, SINGLE_HOLD_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open single hold gate: {error}"),
    }
    let single_end = match app.wait(&single, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the single end: {other:?}"),
    };
    assert_eq!(
        single_end,
        Stepped {
            key: "single".to_owned()
        }
    );
    let resumed = app.queues().resume(BULK_QUEUE, "scenario").await;
    assert!(
        matches!(resumed, CommandOutcome::Applied { .. }),
        "queue resume: {resumed:?}"
    );
    scenario
        .workers
        .get(one_seat)
        .terminate()
        .expect("the one-seat worker stops");

    // queue_cap_wake_ups: the wake-ups and the steps of a bulk durable together never exceed the bulk cap.
    let many_selection = Selection {
        program: Program::Queues,
        mode,
        build: Build::QueManySeat,
    };
    let many = scenario
        .workers
        .start(many_selection, "w-many", &[])
        .expect("the many-seat worker starts");
    let many_pid = scenario.workers.pid(many);
    let _many_id = live_worker_id(&app, many_pid).await;
    let capped = started_run(
        &app,
        app.start(program::capped_fan_call(
            mode,
            RunIn {
                label: "capped".to_owned(),
            },
        ))
        .await,
    )
    .await;
    let c_keys: BTreeSet<String> = (1..=CAPPED_FAN_STEPS).map(|n| format!("c{n}")).collect();
    wait_until(
        async || (standing(&url, "hold_bulk", &c_keys).await >= BULK_CAP as usize).then_some(()),
        STEP_BOUND,
        "the bulk cap reached",
    )
    .await;
    pass_database_time(&app, Duration::from_secs(2), "the bulk cap held").await;
    assert_eq!(
        standing(&url, "hold_bulk", &c_keys).await,
        BULK_CAP as usize,
        "more bulk steps than the bulk cap run at once"
    );
    match ledger::open_gate(&url, FAN_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open fan gate: {error}"),
    }
    let capped_end = match app.wait(&capped, STEP_BOUND * 2).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the capped end: {other:?}"),
    };
    assert_eq!(
        capped_end,
        completed_ran("capped", CAPPED_FAN_STEPS as usize)
    );
    let capped_wake_ups = wake_up_spans(&invariants::history(&app, &capped).await);
    let capped_effects = ledger::effect_times(&url, "hold_bulk")
        .await
        .expect("hold_bulk effect times");
    let capped_spans: Vec<(DateTime<Utc>, DateTime<Utc>)> =
        invariants::ledger_starts(&url, Some("hold_bulk"))
            .await
            .into_iter()
            .filter(|start| c_keys.contains(&start.key) && capped_effects.contains_key(&start.key))
            .map(|start| (start.started_at, capped_effects[&start.key]))
            .collect();
    assert_eq!(capped_spans.len(), CAPPED_FAN_STEPS as usize);
    let mut combined = capped_wake_ups.clone();
    combined.extend(capped_spans.iter().copied());
    let overlap = max_overlap(&combined);
    assert!(
        overlap <= BULK_CAP as usize,
        "{overlap} bulk wake-ups and steps ran at once: wake-ups {capped_wake_ups:?}, steps {capped_spans:?}"
    );

    // cluster_cap_steps: with the gate closed, three steps run in the whole cluster, two of them bulk at most.
    let fan = started_run(
        &app,
        app.start(program::cluster_fan_call(
            mode,
            RunIn {
                label: "cluster".to_owned(),
            },
        ))
        .await,
    )
    .await;
    let fan_keys: BTreeSet<String> = (1..=CLUSTER_FAN_URGENT)
        .map(|n| format!("h{n}"))
        .chain((1..=CLUSTER_FAN_BULK).map(|n| format!("b{n}")))
        .collect();
    let standing_fan = || async {
        let mut total = 0usize;
        for body in ["hold_urgent", "hold_bulk"] {
            total += standing(&url, body, &fan_keys).await;
        }
        total
    };
    wait_until(
        async || (standing_fan().await >= CLUSTER_CAP as usize).then_some(()),
        STEP_BOUND,
        "the cluster cap reached",
    )
    .await;
    pass_database_time(&app, Duration::from_secs(2), "the cluster cap held").await;
    assert_eq!(
        standing_fan().await,
        CLUSTER_CAP as usize,
        "more steps than the cluster cap run at once"
    );
    let bulk_standing = invariants::ledger_starts(&url, Some("hold_bulk"))
        .await
        .iter()
        .filter(|start| start.key.starts_with('b'))
        .count();
    assert!(
        bulk_standing <= BULK_CAP as usize,
        "{bulk_standing} bulk steps ran at once"
    );
    match ledger::open_gate(&url, CLUSTER_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open cluster gate: {error}"),
    }
    let fan_end = match app.wait(&fan, STEP_BOUND * 3).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the fan end: {other:?}"),
    };
    assert_eq!(
        fan_end,
        completed_ran("cluster", (CLUSTER_FAN_URGENT + CLUSTER_FAN_BULK) as usize)
    );
    let fan_wake_ups = wake_up_spans(&invariants::history(&app, &fan).await);
    let mut fan_spans: Vec<(DateTime<Utc>, DateTime<Utc>)> = Vec::new();
    for body in ["hold_urgent", "hold_bulk"] {
        let ended_body = ledger::effect_times(&url, body)
            .await
            .expect("effect times");
        fan_spans.extend(
            invariants::ledger_starts(&url, Some(body))
                .await
                .into_iter()
                .filter(|start| {
                    fan_keys.contains(&start.key) && ended_body.contains_key(&start.key)
                })
                .map(|start| (start.started_at, ended_body[&start.key])),
        );
    }
    assert_eq!(
        fan_spans.len(),
        (CLUSTER_FAN_URGENT + CLUSTER_FAN_BULK) as usize
    );
    let mut fan_combined = fan_wake_ups.clone();
    fan_combined.extend(fan_spans.iter().copied());
    let fan_overlap = max_overlap(&fan_combined);
    assert!(
        fan_overlap <= CLUSTER_CAP as usize,
        "{fan_overlap} cluster wake-ups and steps ran at once: wake-ups {fan_wake_ups:?}, steps {fan_spans:?}"
    );

    // No moment had more steps running than a cap allows (from the ledger's start and end times).
    let starts = BTreeMap::from([
        (
            "hold_bulk",
            ledger::start_times(&url, "hold_bulk")
                .await
                .expect("hold_bulk start times"),
        ),
        (
            "hold_urgent",
            ledger::start_times(&url, "hold_urgent")
                .await
                .expect("hold_urgent start times"),
        ),
    ]);
    let ended = BTreeMap::from([
        (
            "hold_bulk",
            ledger::effect_times(&url, "hold_bulk")
                .await
                .expect("hold_bulk effect times"),
        ),
        (
            "hold_urgent",
            ledger::effect_times(&url, "hold_urgent")
                .await
                .expect("hold_urgent effect times"),
        ),
    ]);
    let bulk_spans: Vec<(DateTime<Utc>, DateTime<Utc>)> = ended["hold_bulk"]
        .iter()
        .filter(|(key, _)| c_keys.contains(*key))
        .map(|(key, end)| (starts["hold_bulk"][key][0], *end))
        .collect();
    let bulk_overlap = max_overlap(&bulk_spans);
    assert_eq!(
        bulk_overlap, BULK_CAP as usize,
        "{bulk_overlap} bulk steps ran at once"
    );
    let mut cluster_spans: Vec<(DateTime<Utc>, DateTime<Utc>)> = Vec::new();
    for body in starts.keys() {
        for (key, end) in &ended[body] {
            if fan_keys.contains(key) {
                cluster_spans.push((starts[body][key][0], *end));
            }
        }
    }
    let cluster_overlap = max_overlap(&cluster_spans);
    assert_eq!(
        cluster_overlap, CLUSTER_CAP as usize,
        "{cluster_overlap} steps ran at once in the cluster"
    );

    // effects_once and bodies_bounded.
    let urgent_keys: Vec<String> = (1..=URGENT_STEPS).map(|n| format!("u{n}")).collect();
    let report_keys = ["rush-1".to_owned(), "rush-2".to_owned()];
    let bulk_keys: Vec<String> = (1..=6).map(|n| format!("p{n}")).collect();
    let hold_urgent_keys: Vec<String> = (1..=CLUSTER_FAN_URGENT).map(|n| format!("h{n}")).collect();
    let mut hold_bulk_keys = vec!["single".to_owned()];
    hold_bulk_keys.extend(c_keys.iter().cloned());
    hold_bulk_keys.extend((1..=CLUSTER_FAN_BULK).map(|n| format!("b{n}")));
    let expected_effects = effect_set(&[
        ("blocker", &["blocker"]),
        ("urgent", &as_refs(&urgent_keys)),
        ("report", &as_refs(&report_keys)),
        ("bulk", &as_refs(&bulk_keys)),
        ("hold_urgent", &as_refs(&hold_urgent_keys)),
        ("hold_bulk", &as_refs(&hold_bulk_keys)),
    ]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for (body, keys) in &expected_effects {
        for key in keys {
            let _previous = expected_starts.insert(body_key(body, key), 1);
        }
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    let child_end = match app.wait(&child, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the child end: {other:?}"),
    };
    assert_eq!(
        child_end,
        Stepped {
            key: "rush-2".to_owned()
        }
    );
    for (run, end) in [
        (&sweep, &sweep_end),
        (&rush, &rush_end),
        (&watch, &watch_end),
        (&capped, &capped_end),
        (&fan, &fan_end),
    ] {
        invariants::check_workflow_end(&app, run, RunEndKind::Completed, &completed_text(end))
            .await;
    }
    let fresh_reads: Vec<(program::RunRefAlias, String)> = [
        (&sweep, &sweep_end),
        (&rush, &rush_end),
        (&watch, &watch_end),
        (&capped, &capped_end),
        (&fan, &fan_end),
    ]
    .into_iter()
    .map(|(run, end)| (run.clone(), completed_text(end)))
    .collect();
    check_fresh_app_reads(program::definitions(mode), &url, &fresh_reads).await;
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[(child.clone(), completed_text(&child_end))],
    )
    .await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => que_01_isolated,
        SharedAsync => que_01_shared_async,
    ]
);
