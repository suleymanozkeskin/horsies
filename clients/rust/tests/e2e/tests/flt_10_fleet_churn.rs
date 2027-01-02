//! Scenario FLT-10 fleet churn: ten durable runs each fan out twenty queued steps under a per-creating-run limit and
//! a queue cap, wait for two signals, and survive three worker kills across a four-worker fleet.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, Client, LimitKey, LimitRole, PageRequest, RunEndKind, RunFilter,
    SignalDelivery, SignalOutcome, StartOutcome, WorkerId, WorkflowRunEvent,
};
use perennial_e2e::harness::{
    Scenario, WorkerRef, live_worker_id, producer, try_wait_until, wait_until, when_range_open,
};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use perennial_e2e::invariants::{
    self, SignalResolution, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::fleet_churn::{
    self as program, ChurnIn, ChurnOut, ChurnRef, FLEET_SIGNAL, FleetSignal, RUNS,
    STEP_LIMIT_MAX_OPEN, STEP_LIMIT_NAME, STEP_QUEUE_CAP, STEP_TASK_NAME, STEPS_PER_RUN,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(RECOVERY_BOUND.as_secs() + 300);
const SIGNAL_AMOUNTS: [i32; 2] = [5, 7];

fn labels() -> Vec<String> {
    (0..RUNS).map(|number| format!("r{number}")).collect()
}

fn tree_pids(scenario: &mut Scenario, worker: WorkerRef) -> BTreeSet<u32> {
    let mut pids = scenario
        .workers
        .get(worker)
        .descendants()
        .expect("children");
    let _inserted = pids.insert(scenario.workers.pid(worker));
    pids
}

async fn active_counts(url: &str) -> BTreeMap<String, usize> {
    let applied: BTreeSet<String> = ledger::effects(url)
        .await
        .expect("effects read")
        .into_iter()
        .filter(|item| item.effect == "step")
        .map(|item| item.key)
        .collect();
    let mut latest = BTreeSet::new();
    for start in invariants::ledger_starts(url, Some("step")).await {
        if !applied.contains(&start.key) {
            let _inserted = latest.insert(start.key);
        }
    }
    let mut counts = BTreeMap::new();
    for key in latest {
        let label = key.split(':').next().unwrap_or("").to_owned();
        *counts.entry(label).or_insert(0) += 1;
    }
    counts
}

/// What a failed wait for a step in the processes `pids` of a worker needs for
/// its cause. The health report has each worker with its state, its last beat,
/// its seats by kind, and its child processes with their pid and kind.
async fn fleet_facts(app: &Client, url: &str, pids: &BTreeSet<u32>) -> String {
    let applied: BTreeSet<String> = ledger::effects(url)
        .await
        .expect("effects read")
        .into_iter()
        .filter(|item| item.effect == "step")
        .map(|item| item.key)
        .collect();
    let starts = invariants::ledger_starts(url, Some("step")).await;
    let started: BTreeSet<&String> = starts.iter().map(|start| &start.key).collect();
    let active: Vec<String> = starts
        .iter()
        .filter(|start| !applied.contains(&start.key))
        .map(|start| {
            format!(
                "{} attempt {} in pid {}",
                start.key, start.attempt, start.pid
            )
        })
        .collect();
    format!(
        "the worker and its children: {pids:?}\n{} steps never started; started and without an \
         effect: {active:?}\nplacement of the step task: {:?}\n{:#?}",
        RUNS * STEPS_PER_RUN as usize - started.len(),
        app.tasks().state(STEP_TASK_NAME).await,
        app.ops().health().await,
    )
}

/// Waits until a process of `pids` runs a step. The queue has more places than
/// the other workers have seats for the steps, so a live worker gets one while
/// steps wait.
async fn wait_active_on(app: &Client, url: &str, pids: &BTreeSet<u32>, what: &str) {
    let found = try_wait_until(
        async || {
            let applied: BTreeSet<String> = ledger::effects(url)
                .await
                .expect("effects read")
                .into_iter()
                .filter(|item| item.effect == "step")
                .map(|item| item.key)
                .collect();
            invariants::ledger_starts(url, Some("step"))
                .await
                .iter()
                .any(|start| start.pid == 0 && !applied.contains(&start.key)) // DIAGNOSTIC: the wait must fail
                .then_some(())
        },
        STEP_BOUND,
    )
    .await;
    if found.is_none() {
        let facts = fleet_facts(app, url, pids).await;
        panic!("{what}: not reached within {STEP_BOUND:?}\n{facts}");
    }
}

async fn wait_recovered(url: &str, victim_pids: &BTreeSet<u32>, what: &str) {
    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, Some("step")).await;
            let mut by_key: BTreeMap<String, Vec<u32>> = BTreeMap::new();
            for start in starts {
                by_key.entry(start.key).or_default().push(start.pid);
            }
            by_key
                .values()
                .any(|pids| {
                    pids.iter().any(|pid| victim_pids.contains(pid))
                        && pids.iter().any(|pid| !victim_pids.contains(pid))
                })
                .then_some(())
        },
        RECOVERY_BOUND,
        what,
    )
    .await
}

async fn check_bounds(app: &Client, roots: &BTreeMap<String, ChurnRef>) {
    let page = app
        .ops()
        .list_runs(
            RunFilter::open_task_runs().states(&[perennial::TaskRunOpenCode::Running]),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("list running task runs");
    // guarantee: C1
    assert!(
        page.items.len() <= STEP_QUEUE_CAP as usize,
        "{} step task runs RUNNING, the queue cap is {STEP_QUEUE_CAP}",
        page.items.len()
    );
    for (label, root) in roots {
        let held = app
            .limits()
            .list_runs(
                STEP_LIMIT_NAME,
                LimitKey::CreatingRun(perennial::RunId::Workflow(root.id().clone())),
                Some(LimitRole::HoldsPlace),
                PageRequest::first(invariants::PAGE_SIZE),
            )
            .await
            .expect("limits list_runs");
        // guarantee: D17p
        assert!(
            held.items.len() <= STEP_LIMIT_MAX_OPEN as usize,
            "{label}: {} steps hold a place, the per-creating-run limit is {STEP_LIMIT_MAX_OPEN}",
            held.items.len()
        );
    }
}

async fn signal_all(
    app: &Client,
    roots: &BTreeMap<String, ChurnRef>,
    labels: &[String],
    amount: i32,
    deliveries: &mut BTreeMap<String, Vec<SignalDelivery>>,
) {
    for label in labels {
        let sent = app
            .signal(
                &roots[label],
                FLEET_SIGNAL.with_match_key(FleetSignal { amount }, label),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(signaled) => {
                let delivery = signaled.delivery;
                assert!(
                    matches!(
                        delivery,
                        SignalDelivery::Delivered | SignalDelivery::Buffered
                    ),
                    "{label}: {delivery:?}"
                );
                deliveries.entry(label.clone()).or_default().push(delivery);
            }
            other => panic!("{label}: signal {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_10_a_four_worker_fleet_loses_three_workers_while_ten_runs_fan_out_two_hundred_steps() {
    let mut scenario = Scenario::start(WORKER, "flt10_fleet")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = |program: Program| Selection::standard(program, Mode::SharedAsync);
    let mixed1 = scenario
        .workers
        .start(selection(Program::FleetChurnMixed), "mixed1", &[])
        .expect("mixed1");
    let mixed2 = scenario
        .workers
        .start(selection(Program::FleetChurnMixed), "mixed2", &[])
        .expect("mixed2");
    let isolated = scenario
        .workers
        .start(selection(Program::FleetChurnIsolated), "isolated", &[])
        .expect("isolated");
    let shared = scenario
        .workers
        .start(selection(Program::FleetChurnShared), "shared", &[])
        .expect("shared");
    let app = producer(program::definitions(), &url).expect("the producer");
    let mut ids: BTreeMap<&'static str, WorkerId> = BTreeMap::new();
    for (name, worker) in [
        ("mixed1", mixed1),
        ("mixed2", mixed2),
        ("isolated", isolated),
        ("shared", shared),
    ] {
        let _previous = ids.insert(
            name,
            live_worker_id(&app, scenario.workers.pid(worker)).await,
        );
    }
    let labels = labels();
    let mut roots: BTreeMap<String, ChurnRef> = BTreeMap::new();
    for label in &labels {
        let started = when_range_open(async || {
            app.start(program::churn_call(ChurnIn {
                label: label.clone(),
            }))
            .await
        })
        .await;
        let run = match started {
            StartOutcome::Started(started) => started.run,
            other => panic!("start {label}: {other:?}"),
        };
        let _previous = roots.insert(label.clone(), run);
    }
    wait_until(
        async || {
            let counts = active_counts(&url).await;
            (counts.values().sum::<usize>() >= STEP_QUEUE_CAP as usize).then_some(())
        },
        STEP_BOUND,
        "the queue cap reached",
    )
    .await;
    let early = active_counts(&url).await;
    // guarantee: C4
    assert_eq!(
        early.values().sum::<usize>(),
        STEP_QUEUE_CAP as usize,
        "{early:?}"
    );
    // guarantee: C5
    assert!(
        *early.values().max().unwrap_or(&0) <= STEP_LIMIT_MAX_OPEN as usize,
        "{early:?}"
    );
    check_bounds(&app, &roots).await;
    let mut deliveries: BTreeMap<String, Vec<SignalDelivery>> = labels
        .iter()
        .map(|label| (label.clone(), Vec::new()))
        .collect();
    let mut killed_ids: Vec<WorkerId> = Vec::new();

    // Round 1: kill one mixed worker that holds a running step body.
    let victim_pids1 = tree_pids(&mut scenario, mixed1);
    wait_active_on(&app, &url, &victim_pids1, "mixed1 holding a step body").await;
    killed_ids.push(ids["mixed1"].clone());
    let _exit = scenario
        .workers
        .get(mixed1)
        .kill_tree()
        .expect("kill mixed1");
    let replacement1 = scenario
        .workers
        .start(selection(Program::FleetChurnMixed), "mixed1r", &[])
        .expect("mixed1r");
    let replacement1_id = live_worker_id(&app, scenario.workers.pid(replacement1)).await;
    signal_all(&app, &roots, &labels, SIGNAL_AMOUNTS[0], &mut deliveries).await;
    wait_recovered(
        &url,
        &victim_pids1,
        "a step body of mixed1 retried on another worker",
    )
    .await;

    // Round 2: kill a worker that holds a running step body while round 1 recovery continues.
    let starts_now = invariants::ledger_starts(&url, Some("step")).await;
    let applied_now: BTreeSet<String> = ledger::effects(&url)
        .await
        .expect("effects read")
        .into_iter()
        .filter(|item| item.effect == "step")
        .map(|item| item.key)
        .collect();
    let mut victim_name = "mixed2";
    for (name, worker) in [
        ("mixed2", mixed2),
        ("isolated", isolated),
        ("shared", shared),
    ] {
        let pids = tree_pids(&mut scenario, worker);
        if starts_now
            .iter()
            .any(|start| pids.contains(&start.pid) && !applied_now.contains(&start.key))
        {
            victim_name = name;
            break;
        }
    }
    let victim = match victim_name {
        "mixed2" => mixed2,
        "isolated" => isolated,
        _ => shared,
    };
    let victim_pids2 = tree_pids(&mut scenario, victim);
    wait_active_on(
        &app,
        &url,
        &victim_pids2,
        &format!("{victim_name} holding a step body"),
    )
    .await;
    check_bounds(&app, &roots).await;
    killed_ids.push(ids[victim_name].clone());
    let _exit = scenario
        .workers
        .get(victim)
        .kill_tree()
        .expect("kill round 2 victim");
    let replacement_program = if victim_name.starts_with("mixed") {
        Program::FleetChurnMixed
    } else if victim_name == "isolated" {
        Program::FleetChurnIsolated
    } else {
        Program::FleetChurnShared
    };
    let replacement2 = scenario
        .workers
        .start(
            selection(replacement_program),
            &format!("{victim_name}r"),
            &[],
        )
        .expect("round 2 replacement starts");
    let _replacement2_id = live_worker_id(&app, scenario.workers.pid(replacement2)).await;
    signal_all(&app, &roots, &labels, SIGNAL_AMOUNTS[1], &mut deliveries).await;
    wait_recovered(
        &url,
        &victim_pids2,
        &format!("a step body of {victim_name} retried on another worker"),
    )
    .await;

    // Round 3: kill the replacement of the first killed worker.
    let replacement_pids = tree_pids(&mut scenario, replacement1);
    wait_active_on(
        &app,
        &url,
        &replacement_pids,
        "the first replacement holding a step body",
    )
    .await;
    assert!(
        scenario
            .workers
            .get(replacement1)
            .alive()
            .expect("poll replacement1"),
        "the replacement worker died before its kill"
    );
    check_bounds(&app, &roots).await;
    killed_ids.push(replacement1_id);
    let _exit = scenario
        .workers
        .get(replacement1)
        .kill_tree()
        .expect("kill replacement1");
    let replacement3 = scenario
        .workers
        .start(selection(Program::FleetChurnMixed), "mixed1r2", &[])
        .expect("mixed1r2");
    let _replacement3_id = live_worker_id(&app, scenario.workers.pid(replacement3)).await;

    let expected_steps_sum = program::expected_steps_sum();
    let expected_signals = SIGNAL_AMOUNTS.iter().sum::<i32>();
    for label in &labels {
        let root = &roots[label];
        let end = match wait_for_end(&app, root, END_BOUND).await {
            Ok(end) => end,
            Err(failure) => panic!("{label}: {failure}"),
        };
        assert_eq!(
            end,
            ChurnOut {
                label: label.clone(),
                steps: expected_steps_sum,
                signals: expected_signals
            },
            "{label}"
        );
        invariants::check_workflow_end(&app, root, RunEndKind::Completed, &completed_text(&end))
            .await;
    }

    let killed_set: HashSet<WorkerId> = killed_ids.iter().cloned().collect();
    for label in &labels {
        let root = &roots[label];
        let history = invariants::history(&app, root).await;
        assert!(
            !history
                .iter()
                .any(|row| matches!(row.event, WorkflowRunEvent::Quarantined { .. })),
            "{label}: a run of the fleet was quarantined"
        );
        let expected_signals: Vec<(SignalDelivery, SignalResolution)> = deliveries[label]
            .iter()
            .map(|delivery| (*delivery, SignalResolution::Consumed))
            .collect();
        invariants::check_signals_once(&app, root, &expected_signals).await;
        invariants::check_origin(&app, root, &perennial::Origin::SentByCaller).await;
        invariants::check_lost_wake_ups_on(
            &app,
            root,
            &killed_set,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
    }

    let mut all_runs: BTreeMap<(String, String), Vec<AttemptFacts>> = BTreeMap::new();
    let mut bodies: Vec<AttemptsOfBody> = Vec::new();
    let mut expected_starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    let mut attempts_by_key: BTreeMap<String, Vec<AttemptFacts>> = BTreeMap::new();
    let mut loss_count = 0usize;
    for label in &labels {
        let root = &roots[label];
        let steps = invariants::steps(&app, root).await;
        let task_steps: Vec<_> = steps
            .into_iter()
            .filter(|step| step.kind() == perennial::StepKind::Task)
            .collect();
        assert_eq!(task_steps.len(), STEPS_PER_RUN as usize, "{label}");
        for step in task_steps {
            let number = step.number();
            let made = invariants::step_run_id(&app, root, StepAddress::Number(number))
                .await
                .unwrap_or_else(|| panic!("{label}: step {number} made no run"));
            let ref_ = program::step_ref(task_id(made, "step"));
            let key = format!("{label}:{number}");
            let attempts = invariants::attempts(&app, &ref_).await;
            assert!(!attempts.is_empty(), "{key}: no attempts");
            // guarantee: R7
            // guarantee: L2
            assert!(
                matches!(attempts.last(), Some(AttemptFacts::Ended(ended)) if matches!(ended.end, AttemptEnd::Completed { .. })),
                "{key}: {attempts:?}"
            );
            let mut loss_here = 0usize;
            for attempt in &attempts[..attempts.len() - 1] {
                match attempt {
                    AttemptFacts::Ended(ended) => match &ended.end {
                        AttemptEnd::EndedByEngine { code, ended_by, .. } => {
                            assert_eq!(
                                *code,
                                perennial::AttemptEndCode::BuiltIn(
                                    perennial::BuiltInCode::AttemptLostWithWorker
                                ),
                                "{key}: {ended:?}"
                            );
                            assert_eq!(*ended_by, perennial::EndedBy::Recovery, "{key}: {ended:?}");
                            // guarantee: D60p
                            assert!(
                                killed_ids.contains(&ended.worker),
                                "{key}: loss on worker {}, not a killed worker",
                                ended.worker
                            );
                        }
                        other => panic!("{key}: {other:?}"),
                    },
                    other => panic!("{key}: {other:?}"),
                }
                loss_here += 1;
            }
            loss_count += loss_here;
            let _ = attempts_by_key.insert(key.clone(), attempts.clone());
            let _ = expected_starts.insert(body_key("step", &key), attempts.len());
            let _ = all_runs.insert(("step".to_owned(), key), attempts);
            invariants::check_task_origin(
                &app,
                &ref_,
                &perennial::Origin::SentByRun {
                    run_id: perennial::RunId::Workflow(root.id().clone()),
                    step: Some(number),
                },
            )
            .await;
        }
    }
    let all_keys: Vec<(String, String)> = all_runs.keys().cloned().collect();
    for ((body, key), attempts) in &all_runs {
        bodies.push(AttemptsOfBody {
            label: body_key(body, key),
            attempts: attempts.clone(),
        });
    }
    let key_refs: Vec<&str> = all_keys.iter().map(|(_, key)| key.as_str()).collect();
    invariants::check_effects_once(&url, &effect_set(&[("step", &key_refs)])).await;
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_tokens_grow_with_keys(&url, "step", &[], &attempts_by_key).await;
    check_attempts_match_ledger(&url, &bodies, &[]).await;
    assert!(
        ledger::refusals(&url)
            .await
            .expect("refusals read")
            .is_empty()
    );
    assert!(
        ledger::repeats(&url)
            .await
            .expect("repeats read")
            .is_empty()
    );
    // guarantee: RR5
    assert!(
        loss_count >= 1,
        "the three killed workers lost no step attempt"
    );
    check_bounds(&app, &roots).await;
    for role in [LimitRole::HoldsPlace, LimitRole::WaitsForPlace] {
        let left = app
            .limits()
            .list_runs(
                STEP_LIMIT_NAME,
                LimitKey::All,
                Some(role),
                PageRequest::first(invariants::PAGE_SIZE),
            )
            .await
            .expect("left places");
        assert!(left.items.is_empty(), "{role:?}: {left:?}");
    }
    invariants::check_no_stuck_run(&app).await;
    for active in [
        mixed1,
        mixed2,
        isolated,
        shared,
        replacement1,
        replacement2,
        replacement3,
    ] {
        if scenario.workers.get(active).alive().expect("poll") {
            let exit = scenario.workers.get(active).terminate().expect("terminate");
            match exit {
                perennial_e2e::harness::WorkerExit::Code(0) => {}
                other => panic!("worker exit {other:?}"),
            }
        }
    }
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
