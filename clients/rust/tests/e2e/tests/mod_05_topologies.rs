//! Scenario MOD-05: worker topologies: isolated-only, shared-only and mixed, one after the other on one database.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use horsies::{
    CheckProblemCode, Client, LiveCheckAnswer, TaskRunOpenCode, TaskRunStateCode, TaskRunStatus,
    WaitAnswer,
};
use horsies_e2e::harness::{
    Scenario, WORKER_BOOT_BOUND, WorkerExit, live_worker_id, producer, try_wait_until,
};
use horsies_e2e::invariants;
use horsies_e2e::ledger;
use horsies_e2e::mix;
use horsies_e2e::mod_helpers::{
    DEATH_BOUND, check_fresh_completed, children_modes, fresh_producer, run_states, send_task,
    stop_worker, wait_completed,
};
use horsies_e2e::programs::topologies::{
    self as program, Done, HOLD_GATE, Job, TOPOLOGY_VARIABLE, body_name, task_name,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
/// The subject that `ops.check_live` gives a waiting route of the isolated class on the default queue.
const UNSERVED_ISOLATED_ROUTE: &str = "queue default ISOLATED";

#[derive(Debug, Clone)]
enum AnyRun {
    Task(program::JobTaskRef),
    Durable(program::JobDurableRef),
    Graph(program::JobGraphRef),
}

struct Completed {
    key: String,
    run: AnyRun,
}

async fn send_family(
    app: &Client,
    family_mode: Mode,
    tag: &str,
    hold: bool,
) -> BTreeMap<String, AnyRun> {
    let mut runs = BTreeMap::new();
    let key = format!("{}-{tag}-task", family_mode.name());
    let task = send_task(app, || {
        program::task_call(
            family_mode,
            Job {
                key: key.clone(),
                hold,
            },
        )
    })
    .await;
    let _previous = runs.insert(key, AnyRun::Task(task));
    let key = format!("{}-{tag}-durable", family_mode.name());
    let durable = mix::start_run(app, || {
        program::durable_call(
            family_mode,
            Job {
                key: key.clone(),
                hold,
            },
        )
    })
    .await;
    let _previous = runs.insert(key, AnyRun::Durable(durable));
    let key = format!("{}-{tag}-graph", family_mode.name());
    let graph = mix::start_run(app, || {
        program::graph_call(
            family_mode,
            Job {
                key: key.clone(),
                hold,
            },
        )
    })
    .await;
    let _previous = runs.insert(key, AnyRun::Graph(graph));
    runs
}

async fn wait_any_completed(app: &Client, run: &AnyRun) -> Done {
    match run {
        AnyRun::Task(run) => wait_completed(app, run, DEATH_BOUND).await,
        AnyRun::Durable(run) => wait_completed(app, run, DEATH_BOUND).await,
        AnyRun::Graph(run) => wait_completed(app, run, DEATH_BOUND).await,
    }
}

async fn check_all_completed(app: &Client, runs: &BTreeMap<String, AnyRun>) -> Vec<Completed> {
    let mut outcomes = Vec::new();
    for (key, run) in runs {
        let end = wait_any_completed(app, run).await;
        // guarantee: L14
        assert_eq!(end, Done { key: key.clone() }, "{key}: {end:?}");
        outcomes.push(Completed {
            key: key.clone(),
            run: run.clone(),
        });
    }
    outcomes
}

async fn check_fresh_all(fresh: &Client, outcomes: &[Completed]) {
    for outcome in outcomes {
        let expected = Done {
            key: outcome.key.clone(),
        };
        match &outcome.run {
            AnyRun::Task(run) => check_fresh_completed(fresh, run, &expected, &outcome.key).await,
            AnyRun::Durable(run) => {
                check_fresh_completed(fresh, run, &expected, &outcome.key).await
            }
            AnyRun::Graph(run) => check_fresh_completed(fresh, run, &expected, &outcome.key).await,
        }
    }
}

async fn is_still_open(app: &Client, run: &AnyRun) -> bool {
    match run {
        AnyRun::Task(run) => {
            matches!(
                app.wait(run, Duration::ZERO).await,
                Ok(WaitAnswer::StillOpen(_))
            )
        }
        AnyRun::Durable(run) => {
            matches!(
                app.wait(run, Duration::ZERO).await,
                Ok(WaitAnswer::StillOpen(_))
            )
        }
        AnyRun::Graph(run) => {
            matches!(
                app.wait(run, Duration::ZERO).await,
                Ok(WaitAnswer::StillOpen(_))
            )
        }
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod05")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let mut expected_effects = invariants::EffectSet::new();
    for family in Mode::ALL {
        let _previous = expected_effects.insert(body_name(family), BTreeSet::new());
    }
    let mut outcomes: Vec<Completed> = Vec::new();
    let selection = Selection::standard(Program::Topologies, mode);

    // 1. Isolated-only worker: every family completes, the shared families on isolated seats.
    let isolated_env = [(TOPOLOGY_VARIABLE, "isolated_only")];
    let worker = scenario
        .workers
        .start(selection, "isolated-only", &isolated_env)
        .expect("the isolated-only worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    // guarantee: X2
    assert_eq!(
        children_modes(&app, worker_pid).await,
        BTreeSet::from(["Isolated".to_owned()]),
        "isolated-only worker children"
    );
    let runs = send_family(&app, mode, "a", false).await;
    outcomes.extend(check_all_completed(&app, &runs).await);
    expected_effects
        .entry(body_name(mode))
        .or_default()
        .extend(runs.keys().cloned());
    stop_worker(&app, scenario.workers.get(worker)).await;

    // 2. Shared-only worker: the shared families complete; the isolated family waits on a route that no live worker
    // serves.
    let shared_env = [(TOPOLOGY_VARIABLE, "shared_only")];
    let worker = scenario
        .workers
        .start(selection, "shared-only", &shared_env)
        .expect("the shared-only worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    // guarantee: B10
    assert_eq!(
        children_modes(&app, worker_pid).await,
        BTreeSet::from(["SharedAsync".to_owned(), "SharedThread".to_owned()]),
        "shared-only worker children"
    );
    let runs = send_family(&app, mode, "b", false).await;
    let mut waiting: BTreeMap<String, AnyRun> = BTreeMap::new();
    match mode {
        Mode::SharedAsync | Mode::SharedThread => {
            outcomes.extend(check_all_completed(&app, &runs).await);
            expected_effects
                .entry(body_name(mode))
                .or_default()
                .extend(runs.keys().cloned());
            let live = app.ops().check_live().await.expect("the live check");
            let found: Vec<CheckProblemCode> = match &live {
                LiveCheckAnswer::LiveCheckReport {
                    problems, findings, ..
                } => problems
                    .iter()
                    .chain(findings.iter())
                    .map(|problem| problem.code)
                    .collect(),
                LiveCheckAnswer::LiveCheckPassed { .. } => Vec::new(),
            };
            // guarantee: C4
            assert!(
                !found.contains(&CheckProblemCode::WaitingWorkOnUnservedRoute),
                "{live:?}"
            );
        }
        Mode::Isolated => {
            // A shared job sent after the isolated ones completes: the worker has claimed again since, and it left
            // them.
            let control = Mode::SharedAsync;
            let control_runs = send_family(&app, control, "ctl", false).await;
            outcomes.extend(check_all_completed(&app, &control_runs).await);
            expected_effects
                .entry(body_name(control))
                .or_default()
                .extend(control_runs.keys().cloned());
            for (key, run) in &runs {
                assert!(is_still_open(&app, run).await, "{key}");
            }
            let started_in_b: Vec<String> =
                invariants::ledger_starts(&url, Some(&body_name(Mode::Isolated)))
                    .await
                    .into_iter()
                    .filter(|start| start.key.contains("-b-"))
                    .map(|start| start.key)
                    .collect();
            assert!(
                started_in_b.is_empty(),
                "isolated bodies of the waiting family started: {started_in_b:?}"
            );
            let live = app.ops().check_live().await.expect("the live check");
            match &live {
                LiveCheckAnswer::LiveCheckReport {
                    problems, findings, ..
                } => {
                    let subjects: BTreeSet<&str> = problems
                        .iter()
                        .chain(findings.iter())
                        .filter(|problem| {
                            problem.code == CheckProblemCode::WaitingWorkOnUnservedRoute
                        })
                        .map(|problem| problem.subject.text.as_str())
                        .collect();
                    assert!(subjects.contains(UNSERVED_ISOLATED_ROUTE), "{live:?}");
                }
                LiveCheckAnswer::LiveCheckPassed { .. } => panic!("{live:?}"),
            }
            // The control runs show that the worker made claim passes while the isolated task waited.
            let task_key = format!("{}-b-task", mode.name());
            let Some(AnyRun::Task(task_run)) = runs.get(&task_key) else {
                panic!("{task_key} is not a task run");
            };
            let state = app.state(task_run).await.expect("the waiting task state");
            let attempts = invariants::attempts(&app, task_run).await;
            // guarantee: L14
            assert!(
                matches!(&state.state, TaskRunStatus::Open(open) if open.code == TaskRunOpenCode::Waiting)
                    && attempts.is_empty(),
                "{task_key}: {state:?} {attempts:?}"
            );
            waiting = runs;
        }
    }
    stop_worker(&app, scenario.workers.get(worker)).await;

    // 3. Mixed worker with one seat per mode: the waiting isolated family completes; claims fill each mode's seat.
    let mixed_env = [(TOPOLOGY_VARIABLE, "mixed")];
    let worker = scenario
        .workers
        .start(selection, "mixed", &mixed_env)
        .expect("the mixed worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    assert_eq!(
        children_modes(&app, worker_pid).await,
        BTreeSet::from([
            "Isolated".to_owned(),
            "SharedAsync".to_owned(),
            "SharedThread".to_owned(),
        ]),
        "mixed worker children"
    );
    outcomes.extend(check_all_completed(&app, &waiting).await);
    expected_effects
        .entry(body_name(mode))
        .or_default()
        .extend(waiting.keys().cloned());
    let mut held: BTreeMap<String, program::JobTaskRef> = BTreeMap::new();
    for index in 0..3 {
        let key = format!("{}-held-{index}", mode.name());
        let run = send_task(&app, || {
            program::task_call(
                mode,
                Job {
                    key: key.clone(),
                    hold: true,
                },
            )
        })
        .await;
        let _previous = held.insert(key, run);
    }
    let others: Vec<Mode> = Mode::ALL
        .into_iter()
        .filter(|other| *other != mode)
        .collect();
    for other in &others {
        let key = format!("{}-held-0", other.name());
        let run = send_task(&app, || {
            program::task_call(
                *other,
                Job {
                    key: key.clone(),
                    hold: true,
                },
            )
        })
        .await;
        let _previous = held.insert(key, run);
    }
    let first_held = format!("{}-held-0", mode.name());
    let _starts = mix::wait_body_starts(&url, &body_name(mode), &first_held, 1).await;
    for other in &others {
        let key = format!("{}-held-0", other.name());
        let _starts = mix::wait_body_starts(&url, &body_name(*other), &key, 1).await;
    }
    // One seat of each mode, and five runs: each seat runs one body, nothing is claimed ahead, and the two extra
    // runs of `mode` wait. A claim that counted the sum of the seats would hold more of one mode.
    let mut running_names = vec![task_name(mode).to_owned()];
    running_names.extend(others.iter().map(|other| task_name(*other).to_owned()));
    running_names.sort();
    assert_eq!(
        run_states(&app, horsies::TaskRunOpenCode::Running).await,
        running_names,
        "running task runs"
    );
    assert_eq!(
        run_states(&app, horsies::TaskRunOpenCode::Claimed).await,
        Vec::<String>::new(),
        "claimed task runs"
    );
    assert_eq!(
        run_states(&app, horsies::TaskRunOpenCode::Waiting).await,
        vec![task_name(mode).to_owned(), task_name(mode).to_owned()],
        "waiting task runs"
    );
    ledger::open_gate(&url, HOLD_GATE)
        .await
        .expect("the hold gate opens");
    for (key, run) in &held {
        let end = wait_completed(&app, run, DEATH_BOUND).await;
        assert_eq!(end, Done { key: key.clone() }, "{key}: {end:?}");
        outcomes.push(Completed {
            key: key.clone(),
            run: AnyRun::Task(run.clone()),
        });
    }
    for key in held.keys() {
        let body_mode = key
            .split("-held-")
            .next()
            .expect("a held key has a body mode");
        let _inserted = expected_effects
            .entry(format!("top_{body_mode}"))
            .or_default()
            .insert(key.clone());
    }

    // outcome_everywhere, effects_once, bodies_bounded, no_stuck_run
    let fresh = fresh_producer(program::definitions(mode), &url);
    check_fresh_all(&fresh, &outcomes).await;
    fresh.close().await;
    invariants::check_effects_once(&url, &expected_effects).await;
    let mut counted: BTreeMap<(String, String), usize> = BTreeMap::new();
    for start in invariants::ledger_starts(&url, None).await {
        *counted.entry((start.body, start.key)).or_insert(0) += 1;
    }
    let distinct: BTreeSet<usize> = counted.values().copied().collect();
    assert_eq!(
        distinct,
        BTreeSet::from([1]),
        "a body started more than once: {counted:?}"
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => mod_05_isolated,
        SharedAsync => mod_05_shared_async,
        SharedThread => mod_05_shared_thread,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mod_05_a_worker_without_isolated_children_refuses_definitions_with_an_isolated_task() {
    let mut scenario = Scenario::start(WORKER, "mod05refusal")
        .await
        .expect("the scenario starts");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::Topologies, Mode::Isolated),
            "no-isolated-seat",
            &[(TOPOLOGY_VARIABLE, "shared_only_every_mode")],
        )
        .expect("the worker starts");
    let stopped = try_wait_until(
        async || {
            let alive = scenario
                .workers
                .get(worker)
                .alive()
                .expect("poll the worker");
            (!alive).then_some(())
        },
        WORKER_BOOT_BOUND,
    )
    .await;
    // A worker that did not stop is stopped here: it then exits with code 0.
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the exit of the worker");
    let log = std::fs::read(scenario.workers.get(worker).log_path()).expect("read the worker log");
    let log = String::from_utf8_lossy(&log);
    // guarantee: L14
    assert!(
        stopped.is_some()
            && exit != WorkerExit::Code(0)
            && log.contains("WorkerHasNoSeatForTaskMode"),
        "the worker did not refuse its definitions: stopped by itself {stopped:?}, {exit:?}: {}",
        scenario.workers.get(worker).log_tail()
    );
    scenario.finish().expect("the scenario finishes clean");
}
