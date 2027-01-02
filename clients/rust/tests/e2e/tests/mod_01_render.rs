//! Scenario MOD-01: a page body kills its own child process, inside a durable function and beside the nodes of a graph.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{
    AttemptEnd, AttemptEnded, AttemptFacts, ChildProcessExitKind, RunEndKind, WakeUpEndCode,
    WorkerId,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use perennial_e2e::invariants::{self, BodyKey, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{
    DEATH_BOUND, check_fresh_completed, ended_attempt, fresh_producer, helper_pids, starts_of,
    wait_completed, wait_node_run_id, wait_process_gone,
};
use perennial_e2e::programs::render_jobs::{
    self as program, HELPER_FOLDER_VARIABLE, HELPER_LIFETIME, KILL_GATE, KILLING_PAGE,
    NODES_PER_SHEET, NodeDone, PAGES_PER_JOB, RELEASE_GATE, RenderIn, Rendered, SheetIn, node_key,
    page_key,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const JOB: &str = "job-7";
/// The most from the kill of a child to the end of its attempts. The worker sees the exit at once, then reads the channel
/// of the dead child to its end for at most 5 s (`DRAIN_DEADLINE` of `core/worker/src/worker/executor/supervisor/channel.rs`);
/// the helper holds that channel open. 3 s more cover the write of the end on a loaded host.
const DEAD_CHILD_END_BOUND: std::time::Duration = std::time::Duration::from_secs(8);

fn expected_rendered() -> Rendered {
    Rendered {
        job: JOB.to_owned(),
        pages: (1..=PAGES_PER_JOB).collect(),
    }
}

fn expected_sheet() -> NodeDone {
    NodeDone {
        job: JOB.to_owned(),
        node: NODES_PER_SHEET,
    }
}

fn all_keys() -> Vec<BodyKey> {
    let mut keys: Vec<BodyKey> = (1..=PAGES_PER_JOB)
        .map(|page| body_key("page", &page_key(JOB, page)))
        .collect();
    keys.extend((1..=NODES_PER_SHEET).map(|node| body_key("node", &node_key(JOB, node))));
    keys
}

fn lost_with_the_child(mode: Mode) -> BTreeSet<BodyKey> {
    match mode {
        Mode::Isolated => BTreeSet::from([body_key("page", &page_key(JOB, KILLING_PAGE))]),
        Mode::SharedAsync | Mode::SharedThread => all_keys().into_iter().collect(),
    }
}

fn check_first_attempt_end(mode: Mode, key: &BodyKey, attempt: &AttemptEnded, worker: &WorkerId) {
    // guarantee: R14
    assert_eq!(
        &attempt.worker, worker,
        "{}: ended on {}, the worker is {worker}",
        key.1, attempt.worker
    );
    let expected = match mode {
        Mode::Isolated => perennial::BuiltInCode::AttemptCrashedItsChildProcess,
        Mode::SharedAsync | Mode::SharedThread => {
            perennial::BuiltInCode::AttemptLostWithSharedChildProcess
        }
    };
    match &attempt.end {
        AttemptEnd::EndedByEngine { code, .. } => {
            // guarantee: R10
            assert_eq!(
                *code,
                perennial::AttemptEndCode::BuiltIn(expected),
                "{}: ended {code}, expected {expected}",
                key.1
            )
        }
        other => panic!("{}: {other:?}", key.1),
    }
    // guarantee: X1
    assert_eq!(
        attempt.exit_kind,
        Some(ChildProcessExitKind::OsSignal),
        "{}: exit kind {:?}",
        key.1,
        attempt.exit_kind
    );
    // guarantee: X2
    assert_eq!(
        attempt.exit_value,
        Some(libc::SIGKILL),
        "{}: exit value {:?}",
        key.1,
        attempt.exit_value
    );
}

fn check_lost_wake_up_codes(mode: Mode, codes: &[WakeUpEndCode], subject: &str) {
    match mode {
        Mode::Isolated => {
            // guarantee: R15
            assert!(
                codes.is_empty(),
                "{subject}: an isolated wake-up was lost: {codes:?}"
            )
        }
        Mode::SharedAsync | Mode::SharedThread => assert!(
            codes
                .iter()
                .all(|code| *code == WakeUpEndCode::LostWithSharedChildProcess),
            "{subject}: {codes:?}"
        ),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "mod01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let helpers = std::env::temp_dir().join(format!(
        "perennial-mod01-helpers-{}-{}",
        std::process::id(),
        mode.name()
    ));
    let _ = std::fs::remove_dir_all(&helpers);
    std::fs::create_dir_all(&helpers).expect("the helper folder");
    let helpers_text = helpers.to_str().expect("the helper folder path").to_owned();
    let selection = Selection::standard(Program::RenderJobs, mode);
    let worker = scenario
        .workers
        .start(
            selection,
            "w1",
            &[(HELPER_FOLDER_VARIABLE, helpers_text.as_str())],
        )
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let worker_id = live_worker_id(&app, worker_pid).await;
    let job = mix::start_run(&app, || {
        program::render_job_call(
            mode,
            RenderIn {
                job: JOB.to_owned(),
            },
        )
    })
    .await;
    let sheet = mix::start_run(&app, || {
        program::render_sheet_call(
            mode,
            SheetIn {
                job: JOB.to_owned(),
            },
        )
    })
    .await;
    let keys = all_keys();
    for (body, key) in &keys {
        let _starts = mix::wait_body_starts(&url, body, key, 1).await;
    }

    let mut page_runs = BTreeMap::new();
    for page in 1..=PAGES_PER_JOB {
        let id = mix::task_step_run_id(&app, &job, page).await;
        let _previous = page_runs.insert(page_key(JOB, page), program::render_page_ref(id));
    }
    let mut node_runs = BTreeMap::new();
    for node in 1..=NODES_PER_SHEET {
        let node_id = format!("node_{node}");
        let id = wait_node_run_id(&app, &sheet, &node_id, &format!("{node_id} of the sheet")).await;
        let _previous = node_runs.insert(node_key(JOB, node), program::render_node_ref(id));
    }

    let mut first_pids: BTreeMap<BodyKey, u32> = BTreeMap::new();
    for (body, key) in &keys {
        let starts = starts_of(&url, body, key).await;
        let pid = starts.first().expect("a body has a first start").pid;
        let _previous = first_pids.insert(body_key(body, key), pid);
    }
    let distinct_first: BTreeSet<u32> = first_pids.values().copied().collect();
    match mode {
        Mode::Isolated => assert_eq!(
            distinct_first.len(),
            first_pids.len(),
            "isolated bodies share a process: {first_pids:?}"
        ),
        Mode::SharedAsync | Mode::SharedThread => assert_eq!(
            distinct_first.len(),
            1,
            "shared bodies did not share one child: {first_pids:?}"
        ),
    }

    ledger::open_gate(&url, KILL_GATE)
        .await
        .expect("the kill gate opens");
    let lost = lost_with_the_child(mode);
    // With no watch of the exit, the death shows only when the helper ends: this wait is longer than its life.
    let mut first_ends: Vec<(&BodyKey, AttemptEnded)> = Vec::new();
    for lost_key in &lost {
        let (body, key) = lost_key;
        let ended = wait_until(
            async || {
                let attempts = match body.as_str() {
                    "page" => {
                        invariants::attempts(&app, page_runs.get(key).expect("a page run")).await
                    }
                    "node" => {
                        invariants::attempts(&app, node_runs.get(key).expect("a node run")).await
                    }
                    other => panic!("the scenario has no body {other}"),
                };
                match attempts.first() {
                    Some(AttemptFacts::Ended(ended)) => Some(ended.clone()),
                    Some(AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_)) | None => None,
                }
            },
            HELPER_LIFETIME + STEP_BOUND,
            &format!("the end of the first attempt of {key}"),
        )
        .await;
        first_ends.push((lost_key, ended));
    }
    let marker_name = helper_pids(&helpers)[0].to_string();
    let marker =
        std::fs::read_to_string(helpers.join(marker_name)).expect("read the helper marker");
    let killed_at = marker.lines().nth(1).expect("the time of the kill");
    let killed_at = chrono::DateTime::parse_from_rfc3339(killed_at)
        .expect("the time of the kill is a timestamp")
        .to_utc();
    for ((_body, key), ended) in &first_ends {
        // The helper holds the channel of the dead child open, so only the exit of the child can end the attempt before
        // the helper ends.
        let ended_after = invariants::attempt_end_time(&ended.end) - killed_at;
        // guarantee: R14
        assert!(
            ended_after
                .to_std()
                .is_ok_and(|after| after < DEAD_CHILD_END_BOUND),
            "exit of the child seen at once: {key}: ended {ended_after} after the kill: {ended:?}"
        );
    }
    for (body, key) in &keys {
        let count = if lost.contains(&body_key(body, key)) {
            2
        } else {
            1
        };
        let _starts = mix::wait_body_starts(&url, body, key, count).await;
    }
    let helper = helper_pids(&helpers);
    assert_eq!(helper.len(), 1, "one helper process was forked: {helper:?}");
    wait_process_gone(helper[0], "the helper process after the death of its child").await;

    let mut retry_pids: BTreeMap<BodyKey, u32> = BTreeMap::new();
    for (body, key) in &keys {
        let label = body_key(body, key);
        if !lost.contains(&label) {
            continue;
        }
        let starts = starts_of(&url, body, key).await;
        let pid = starts.last().expect("a lost body has a retry start").pid;
        let _previous = retry_pids.insert(label, pid);
    }
    let distinct_retry: BTreeSet<u32> = retry_pids.values().copied().collect();
    assert_eq!(
        distinct_retry.len(),
        retry_pids.len(),
        "retries share a process: {retry_pids:?}"
    );
    assert!(
        distinct_retry.is_disjoint(&distinct_first),
        "a retry ran in the child that died"
    );

    ledger::open_gate(&url, RELEASE_GATE)
        .await
        .expect("the release gate opens");
    let rendered = wait_completed(&app, &job, DEATH_BOUND).await;
    let drawn = wait_completed(&app, &sheet, DEATH_BOUND).await;
    assert_eq!(rendered, expected_rendered());
    assert_eq!(drawn, expected_sheet());

    // outcome_everywhere
    invariants::check_workflow_end(
        &app,
        &job,
        RunEndKind::Completed,
        &completed_text(&expected_rendered()),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &sheet,
        RunEndKind::Completed,
        &completed_text(&expected_sheet()),
    )
    .await;
    let fresh = fresh_producer(program::definitions(mode), &url);
    check_fresh_completed(&fresh, &job, &rendered, "render_job").await;
    check_fresh_completed(&fresh, &sheet, &drawn, "render_sheet").await;
    fresh.close().await;

    // effects_once, bodies_bounded
    let page_keys: Vec<String> = (1..=PAGES_PER_JOB)
        .map(|page| page_key(JOB, page))
        .collect();
    let node_keys: Vec<String> = (1..=NODES_PER_SHEET)
        .map(|node| node_key(JOB, node))
        .collect();
    let page_refs: Vec<&str> = page_keys.iter().map(String::as_str).collect();
    let node_refs: Vec<&str> = node_keys.iter().map(String::as_str).collect();
    let expected_effects = effect_set(&[("page", &page_refs), ("node", &node_refs)]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let mut expected_starts = BTreeMap::new();
    for (body, key) in &keys {
        let label = body_key(body, key);
        let count = if lost.contains(&label) { 2 } else { 1 };
        let _previous = expected_starts.insert(label, count);
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_tokens_grow(&url, "page", &[]).await;
    invariants::check_tokens_grow(&url, "node", &[]).await;

    // history_matches_effects, crash_traceable
    let mut ledger_runs = Vec::new();
    let mut attempts_by_key: BTreeMap<BodyKey, Vec<AttemptFacts>> = BTreeMap::new();
    for (body, key) in &keys {
        let label = body_key(body, key);
        let raw = match body.as_str() {
            "page" => {
                let run = page_runs.get(key).expect("a page run");
                invariants::attempts(&app, run).await
            }
            "node" => {
                let run = node_runs.get(key).expect("a node run");
                invariants::attempts(&app, run).await
            }
            other => panic!("the scenario has no body {other}"),
        };
        let _previous = attempts_by_key.insert(label.clone(), raw.clone());
        ledger_runs.push(AttemptsOfBody {
            label,
            attempts: raw,
        });
    }
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    for (body, key) in &keys {
        let label = body_key(body, key);
        let found = attempts_by_key.get(&label).expect("attempts of a body key");
        let attempts: Vec<AttemptEnded> = found
            .iter()
            .map(|attempt| ended_attempt(attempt, key))
            .collect();
        if lost.contains(&label) {
            assert_eq!(attempts.len(), 2, "{key}: {attempts:?}");
            check_first_attempt_end(mode, &label, &attempts[0], &worker_id);
        } else {
            assert_eq!(
                attempts.len(),
                1,
                "{key}: a body that no death touched has {attempts:?}"
            );
        }
        let last = attempts.last().expect("a body has an attempt");
        assert!(
            matches!(&last.end, AttemptEnd::Completed { .. }),
            "{key}: {last:?}"
        );
    }
    let job_codes = mix::lost_wake_up_codes(&app, &job).await;
    check_lost_wake_up_codes(mode, &job_codes, &job.id().to_string());
    let sheet_codes = mix::lost_wake_up_codes(&app, &sheet).await;
    check_lost_wake_up_codes(mode, &sheet_codes, &sheet.id().to_string());
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    let _ = std::fs::remove_dir_all(&helpers);
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => mod_01_isolated,
        SharedAsync => mod_01_shared_async,
        SharedThread => mod_01_shared_thread,
    ]
);
