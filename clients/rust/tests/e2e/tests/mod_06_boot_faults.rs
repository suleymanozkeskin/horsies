//! Scenario MOD-06: boot faults of child processes while a durable run and a task wait for their first seat.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use perennial::{AttemptEnd, Client, WaitAnswer, WakeUpEndCode, WorkerExitCode};
use perennial_e2e::harness::{
    Scenario, WORKER_BOOT_BOUND, WorkerExit, WorkerRef, live_worker_id, producer, try_wait_until,
};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use perennial_e2e::invariants;
use perennial_e2e::liveness::BEAT_INTERVAL;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{
    DEATH_BOUND, attempts_of_run, check_fresh_completed, drain_worker, fresh_producer,
    process_alive, send_task, stop_worker, task_waiting, wait_completed, wake_up_ends,
};
use perennial_e2e::programs::boot_faults::{
    self as program, BUDGET_VARIABLE, BootFault, Done, FAULT_VARIABLE, HANG_SECONDS, Job,
    hook_pid_path,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CHILD_BOOT_ATTEMPTS: u32 = 3;
/// The counted failed boots after which a worker with no other slot that can serve stops.
const EVERY_BOOT_FAILS: u32 = 100;
/// The public worker exit code `DEPLOYMENT_PROBLEM_MAY_CLEAR`, because the cause of a failed boot can pass: the `e2e-worker` binary maps a refused serve with
/// `WorkerExitCode::of_serve_reason`.
const MAY_CLEAR_EXIT_CODE: i32 = WorkerExitCode::DeploymentProblemMayClear.number() as i32;

struct Pair {
    tag: String,
    task: program::BootTaskRef,
    durable: program::BootDurableRef,
}

impl Pair {
    fn keys(&self) -> (String, String) {
        (
            format!("{}-task", self.tag),
            format!("{}-durable", self.tag),
        )
    }
}

fn worker_env(budget: &Path, fault: BootFault, failures: u32) -> Vec<(String, String)> {
    std::fs::write(budget, failures.to_string()).expect("write the boot budget");
    vec![
        (FAULT_VARIABLE.to_owned(), fault.value().to_owned()),
        (
            BUDGET_VARIABLE.to_owned(),
            budget.to_string_lossy().into_owned(),
        ),
    ]
}

fn start_worker(
    scenario: &mut Scenario,
    selection: Selection,
    name: &str,
    budget: &Path,
    fault: BootFault,
    failures: u32,
) -> WorkerRef {
    let env = worker_env(budget, fault, failures);
    let env_refs: Vec<(&str, &str)> = env
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    scenario
        .workers
        .start(selection, name, &env_refs)
        .expect("the worker starts")
}

async fn send_pair(app: &Client, mode: Mode, tag: &str) -> Pair {
    let task_key = format!("{tag}-task");
    let durable_key = format!("{tag}-durable");
    let task = send_task(app, || {
        program::boot_task_call(
            mode,
            Job {
                key: task_key.clone(),
            },
        )
    })
    .await;
    let durable = mix::start_run(app, || {
        program::boot_durable_call(
            mode,
            Job {
                key: durable_key.clone(),
            },
        )
    })
    .await;
    Pair {
        tag: tag.to_owned(),
        task,
        durable,
    }
}

fn read_budget(budget: &Path) -> String {
    std::fs::read_to_string(budget).expect("read the boot budget")
}

/// The lines of the worker log, less the traceback lines of a child.
fn log_lines(scenario: &mut Scenario, worker: WorkerRef) -> Vec<String> {
    let text = scenario.workers.get(worker).log_tail();
    text.lines()
        .filter(|line| !line.starts_with("  ") && !line.starts_with("Traceback"))
        .map(str::to_owned)
        .collect()
}

/// The exit code of a worker that must stop by itself, and the seconds that it took.
async fn wait_for_exit(scenario: &mut Scenario, worker: WorkerRef) -> (i32, f64) {
    let began = Instant::now();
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
    if stopped.is_none() {
        let name = scenario.workers.get(worker).name().to_owned();
        let lines = log_lines(scenario, worker);
        panic!(
            "{name} did not stop within {:?}: {lines:?}",
            WORKER_BOOT_BOUND
        );
    }
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the exit of the worker");
    let code = match exit {
        WorkerExit::Code(code) => code,
        WorkerExit::Signal(signal) => -signal,
    };
    (code, began.elapsed().as_secs_f64())
}

async fn check_nothing_claimed(app: &Client, url: &str, pair: &Pair) {
    let state = app.state(&pair.task).await.expect("the task state");
    // guarantee: X13
    assert!(task_waiting(&state), "{}: {state:?}", pair.tag);
    let attempts = invariants::attempts(app, &pair.task).await;
    // guarantee: L13
    assert!(
        attempts.is_empty(),
        "{}: the task run was claimed",
        pair.tag
    );
    let wake_ups = wake_up_ends(app, &pair.durable).await;
    assert!(
        wake_ups.is_empty(),
        "{}: the durable run had a wake-up: {wake_ups:?}",
        pair.tag
    );
    let waited = app.wait(&pair.durable, Duration::ZERO).await;
    assert!(
        matches!(&waited, Ok(WaitAnswer::StillOpen(_))),
        "{}: {waited:?}",
        pair.tag
    );
    let (task_key, durable_key) = pair.keys();
    let started: Vec<_> = invariants::ledger_starts(url, None)
        .await
        .into_iter()
        .filter(|start| start.key == task_key || start.key == durable_key)
        .collect();
    assert!(started.is_empty(), "{}: a body started", pair.tag);
}

async fn check_served_with_one_attempt(app: &Client, pair: &Pair) {
    let (task_key, durable_key) = pair.keys();
    let task_end = wait_completed(app, &pair.task, DEATH_BOUND).await;
    assert_eq!(
        task_end,
        Done {
            key: task_key.clone()
        },
        "{task_key}: {task_end:?}"
    );
    let durable_end = wait_completed(app, &pair.durable, DEATH_BOUND).await;
    assert_eq!(
        durable_end,
        Done {
            key: durable_key.clone()
        },
        "{durable_key}: {durable_end:?}"
    );
    let attempts = attempts_of_run(app, &pair.task).await;
    assert_eq!(attempts.len(), 1, "{}: {attempts:?}", pair.tag);
    let attempt = &attempts[0];
    assert_eq!(attempt.number, 1, "{}: {attempt:?}", pair.tag);
    assert_eq!(attempt.claims, 1, "{}: {attempt:?}", pair.tag);
    assert!(
        matches!(&attempt.end, AttemptEnd::Completed { .. }),
        "{}: {attempt:?}",
        pair.tag
    );
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod06")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::BootFaults, mode);
    let budget = std::env::temp_dir().join(format!(
        "perennial-mod06-budget-{}-{}",
        std::process::id(),
        mode.name()
    ));
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let mut pairs: BTreeMap<String, Pair> = BTreeMap::new();

    // A healthy worker opens the id range of the fresh database and stops: the next runs wait for no worker.
    let primer = start_worker(
        &mut scenario,
        selection,
        "primer",
        &budget,
        BootFault::None,
        0,
    );
    let primer_pid = scenario.workers.pid(primer);
    let _primer_id = live_worker_id(&app, primer_pid).await;
    stop_worker(&app, scenario.workers.get(primer)).await;

    // A start hook that raises, and one that runs past its bound: the worker refuses to serve and stops, at the bound
    // of the hook (not after its sleep), before it claims anything.
    for (tag, fault) in [("raise", BootFault::Raise), ("hang", BootFault::Hang)] {
        let pair = send_pair(&app, mode, tag).await;
        let worker = start_worker(&mut scenario, selection, tag, &budget, fault, 1);
        let (code, seconds) = wait_for_exit(&mut scenario, worker).await;
        assert_ne!(code, 0, "{tag}: the worker stopped with exit code 0");
        let lines = log_lines(&mut scenario, worker);
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("worker refused (CHILD_START_HOOK_FAILED): ")),
            "{tag}: {lines:?}"
        );
        assert_eq!(read_budget(&budget), "0", "{tag}: the hook did not run");
        assert!(
            seconds < HANG_SECONDS / 2.0,
            "{tag}: the worker waited {seconds:.1} s: the hook was not cut at its bound"
        );
        let hook_pid: u32 = std::fs::read_to_string(hook_pid_path(&budget))
            .expect("read the pid of the hook process")
            .parse()
            .expect("the pid of the hook process");
        // The docs give no order between the exit of the worker and the end of the child. On Linux the kernel kills a
        // child when its worker ends (PR_SET_PDEATHSIG); one `BEAT_INTERVAL` covers the delivery on a loaded host.
        tokio::time::sleep(BEAT_INTERVAL).await;
        // guarantee: L13
        assert!(
            !process_alive(hook_pid),
            "{tag}: the child of the failed start hook {hook_pid} is alive"
        );
        // guarantee: L13
        assert_eq!(
            code, MAY_CLEAR_EXIT_CODE,
            "{tag}: exit code {code}: {lines:?}"
        );
        check_nothing_claimed(&app, &url, &pair).await;
        let _previous = pairs.insert(tag.to_owned(), pair);
    }

    // A loop that fails once at the boot of a child: the boot is counted and repeated, the runs are served.
    let pair = send_pair(&app, mode, "loop1").await;
    let worker = start_worker(
        &mut scenario,
        selection,
        "loop1",
        &budget,
        BootFault::Loop,
        1,
    );
    check_served_with_one_attempt(&app, &pair).await;
    let alive = scenario
        .workers
        .get(worker)
        .alive()
        .expect("poll the loop1 worker");
    let lines = log_lines(&mut scenario, worker);
    assert!(alive, "loop1: the worker stopped: {lines:?}");
    assert_eq!(read_budget(&budget), "0", "loop1: the loop did not fail");
    // The budget file shows that exactly one boot failed.
    let _previous = pairs.insert("loop1".to_owned(), pair);
    drain_worker(scenario.workers.get(worker));

    // A loop that fails at every boot: after CHILD_BOOT_ATTEMPTS counted boots the worker stops, before any claim.
    let pair = send_pair(&app, mode, "loopall").await;
    let worker = start_worker(
        &mut scenario,
        selection,
        "loopall",
        &budget,
        BootFault::Loop,
        EVERY_BOOT_FAILS,
    );
    let (code, _seconds) = wait_for_exit(&mut scenario, worker).await;
    let lines = log_lines(&mut scenario, worker);
    assert_eq!(
        code, MAY_CLEAR_EXIT_CODE,
        "loopall: exit code {code}: {lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("worker refused (CHILD_BOOT_ATTEMPTS_EXHAUSTED): ")),
        "loopall: {lines:?}"
    );
    assert_eq!(
        read_budget(&budget),
        (EVERY_BOOT_FAILS - CHILD_BOOT_ATTEMPTS).to_string(),
        "a boot that was not counted"
    );
    check_nothing_claimed(&app, &url, &pair).await;
    let _previous = pairs.insert("loopall".to_owned(), pair);

    // A healthy worker serves every run that waited: no attempt was charged to any of them.
    let final_worker = start_worker(
        &mut scenario,
        selection,
        "final",
        &budget,
        BootFault::None,
        0,
    );
    let final_pid = scenario.workers.pid(final_worker);
    let _final_id = live_worker_id(&app, final_pid).await;
    for tag in ["raise", "hang", "loopall"] {
        let pair = pairs.get(tag).expect("a pair of the tag");
        check_served_with_one_attempt(&app, pair).await;
    }

    // outcome_everywhere, effects_once, bodies_bounded, history_matches_effects, no_stuck_run
    let fresh = fresh_producer(program::definitions(mode), &url);
    for pair in pairs.values() {
        let (task_key, durable_key) = pair.keys();
        check_fresh_completed(
            &fresh,
            &pair.task,
            &Done {
                key: task_key.clone(),
            },
            &task_key,
        )
        .await;
        check_fresh_completed(
            &fresh,
            &pair.durable,
            &Done {
                key: durable_key.clone(),
            },
            &durable_key,
        )
        .await;
    }
    fresh.close().await;
    let every_key: Vec<String> = pairs
        .values()
        .flat_map(|pair| {
            let (task_key, durable_key) = pair.keys();
            [task_key, durable_key]
        })
        .collect();
    let key_refs: Vec<&str> = every_key.iter().map(String::as_str).collect();
    let expected_effects = invariants::effect_set(&[("boot", &key_refs)]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let expected_starts: BTreeMap<invariants::BodyKey, usize> = every_key
        .iter()
        .map(|key| (invariants::body_key("boot", key), 1))
        .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    let mut ledger_runs = Vec::new();
    for pair in pairs.values() {
        let (task_key, _durable_key) = pair.keys();
        ledger_runs.push(AttemptsOfBody {
            label: invariants::body_key("boot", &task_key),
            attempts: invariants::attempts(&app, &pair.task).await,
        });
    }
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    for pair in pairs.values() {
        let codes = wake_up_ends(&app, &pair.durable).await;
        assert!(
            !codes.contains(&WakeUpEndCode::WorkerLost)
                && !codes.contains(&WakeUpEndCode::SeatDefect),
            "{codes:?}"
        );
    }
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn scenario_hook_exit(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod06hook")
        .await
        .expect("the scenario starts");
    let selection = Selection::standard(Program::BootFaults, mode);
    let budget = std::env::temp_dir().join(format!(
        "perennial-mod06-hook-budget-{}-{}",
        std::process::id(),
        mode.name()
    ));
    let worker = start_worker(
        &mut scenario,
        selection,
        "raise",
        &budget,
        BootFault::Raise,
        1,
    );
    let (code, _seconds) = wait_for_exit(&mut scenario, worker).await;
    let lines = log_lines(&mut scenario, worker);
    // A refused serve exits with the public code `DEPLOYMENT_PROBLEM_MAY_CLEAR`; the refusal names `CHILD_START_HOOK_FAILED`.
    assert_eq!(code, MAY_CLEAR_EXIT_CODE, "exit code {code}: {lines:?}");
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("worker refused (CHILD_START_HOOK_FAILED): ")),
        "exit code {code}: {lines:?}"
    );
    scenario.finish().expect("the scenario finishes clean");
}

async fn scenario_loop_cause(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod06loop")
        .await
        .expect("the scenario starts");
    let selection = Selection::standard(Program::BootFaults, mode);
    let budget = std::env::temp_dir().join(format!(
        "perennial-mod06-loop-budget-{}-{}",
        std::process::id(),
        mode.name()
    ));
    let worker = start_worker(
        &mut scenario,
        selection,
        "loop",
        &budget,
        BootFault::Loop,
        EVERY_BOOT_FAILS,
    );
    let _ = wait_for_exit(&mut scenario, worker).await;
    let boots: Vec<String> = log_lines(&mut scenario, worker)
        .into_iter()
        .filter(|line| line.contains("Child boot attempt"))
        .collect();
    assert_eq!(boots.len(), CHILD_BOOT_ATTEMPTS as usize, "{boots:?}");
    let causes = ["EMFILE", "event loop for async tasks"];
    assert!(
        boots
            .iter()
            .all(|line| causes.iter().any(|cause| line.contains(*cause))),
        "{boots:?}"
    );
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => mod_06_isolated,
        SharedAsync => mod_06_shared_async,
    ]
);

scenario_per_mode!(
    scenario_hook_exit,
    [
        Isolated => mod_06_bug_worker_whose_start_hook_fails_exits_may_clear_isolated,
        SharedAsync => mod_06_bug_worker_whose_start_hook_fails_exits_may_clear_shared_async,
    ]
);

// Python strict xfail: a child that cannot create its event loop at boot reports its cause. The Rust worker writes
// the core's log lines (the other scenarios of this file read its `Child boot attempt` lines), but the Rust client has
// no child event loop failure hook: the loop fault ends the child through the start hook, and the worker log of that
// fault holds no `Child boot attempt` line.
perennial_e2e::scenario_per_mode_ignored!(
    scenario_loop_cause,
    ignore = "the Rust client has no child event loop failure hook: the loop fault ends the child through the start hook and the worker log holds no `Child boot attempt` line that names the loop cause",
    [
        Isolated => mod_06_bug_child_that_cannot_create_its_loop_reports_the_loop_as_the_cause_isolated,
        SharedAsync => mod_06_bug_child_that_cannot_create_its_loop_reports_the_loop_as_the_cause_shared_async,
    ]
);
