//! Scenario MIX-01: claims intake across the three seat kinds.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptEnded, BuiltInCode, Client, ReasonCode, RunEndKind, WaitAnswer,
    WakeUpEndCode,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::invariants::{self, BodyKey, Waited, body_key, completed_text, effect_set};
use perennial_e2e::mix;
use perennial_e2e::mix_helpers::{
    check_thread_step_ended_between, claim_at_its_gates, has_reason_code, start_pid,
    stop_run_while_thread_body_runs,
};
use perennial_e2e::mod_helpers::{end_code, ended_attempt, send_task};
use perennial_e2e::programs::claims::{
    self as program, BlockIn, Blocked, IntakeRef, RECORD_GATE, RECORD_STEP, Recorded, SCAN_GATE,
    SCORE_GATE,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CLAIM_DEADLINE: Duration = Duration::from_secs(6);
const BLOCK_SECONDS: f64 = 30.0;

fn expected_recorded(claim_id: &str) -> Recorded {
    Recorded {
        claim_id: claim_id.to_owned(),
        documents: program::DOCUMENTS_PER_CLAIM,
        score: program::SCORE_OF_CLAIM,
    }
}

fn cancelled_by_operator(waited: &Waited<IntakeRef>) -> bool {
    has_reason_code::<IntakeRef>(waited, ReasonCode::CancelledByOperator)
}

fn deadline_passed(waited: &Waited<IntakeRef>) -> bool {
    has_reason_code::<IntakeRef>(waited, ReasonCode::WorkflowRunDeadlinePassed)
}

fn starts_for(claim_id: &str, entries: &[(&str, usize)]) -> BTreeMap<BodyKey, usize> {
    entries
        .iter()
        .map(|(body, count)| (body_key(body, claim_id), *count))
        .collect()
}

async fn scenario() -> (Scenario, String, Client, Mode) {
    let scenario = Scenario::start(WORKER, "mix01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let app = producer(program::definitions(mode), &url).expect("the producer");
    (scenario, url, app, mode)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_01_intake_waiting_on_isolated_and_thread_steps_survives_a_worker_kill() {
    let (mut scenario, url, app, mode) = scenario().await;
    let claim_id = "claim-k";
    let selection = Selection::standard(Program::Claims, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let killed = live_worker_id(&app, first_pid).await;
    let (root, scan_run, score_run) = claim_at_its_gates(&url, &app, claim_id, false, None).await;
    scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let _second_id = live_worker_id(&app, second_pid).await;
    match perennial_e2e::ledger::open_gate(&url, SCAN_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open scan gate: {error}"),
    }
    match perennial_e2e::ledger::open_gate(&url, SCORE_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open score gate: {error}"),
    }
    let end = match app.wait(&root, mix::RECOVERY_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the intake did not complete: {}",
            invariants::wait_text::<IntakeRef>(&other)
        ),
    };
    // guarantee: X1
    assert_eq!(end, expected_recorded(claim_id));
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_recorded(claim_id)),
    )
    .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("scan", &[claim_id]),
            ("score", &[claim_id]),
            ("record", &[claim_id]),
        ]),
    )
    .await;
    invariants::check_body_starts(
        &url,
        &starts_for(claim_id, &[("scan", 2), ("score", 2), ("record", 1)]),
    )
    .await;
    invariants::check_tokens_grow(&url, "scan", &[]).await;
    invariants::check_tokens_grow(&url, "score", &[]).await;
    for (name, attempts) in [
        ("scan", invariants::attempts(&app, &scan_run).await),
        ("score", invariants::attempts(&app, &score_run).await),
    ] {
        let lost = invariants::check_lost_then_retried(&attempts, &killed, name, true);
        // guarantee: X2
        assert_eq!(
            lost, 1,
            "{name} stood at its gate at the kill and lost {lost} attempts"
        );
    }
    let _lost = invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &killed,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_01_intake_survives_the_kill_of_the_isolated_child_of_its_scan() {
    let (mut scenario, url, app, mode) = scenario().await;
    let claim_id = "claim-c";
    let selection = Selection::standard(Program::Claims, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let worker_id = live_worker_id(&app, worker_pid).await;
    let (root, scan_run, score_run) = claim_at_its_gates(&url, &app, claim_id, false, None).await;
    let scan_pid = start_pid(&url, "scan", claim_id, 1).await;
    let score_pid = start_pid(&url, "score", claim_id, 1).await;
    // guarantee: X5
    assert_ne!(
        scan_pid, score_pid,
        "the isolated scan and the thread score ran in one process"
    );
    mix::kill_child(scenario.workers.get(worker), scan_pid);
    let _starts = mix::wait_body_starts(&url, "scan", claim_id, 2).await;
    match perennial_e2e::ledger::open_gate(&url, SCAN_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open scan gate: {error}"),
    }
    match perennial_e2e::ledger::open_gate(&url, SCORE_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open score gate: {error}"),
    }
    let end = match app.wait(&root, perennial_e2e::liveness::STEP_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the intake did not complete: {}",
            invariants::wait_text::<IntakeRef>(&other)
        ),
    };
    // guarantee: X7
    assert_eq!(end, expected_recorded(claim_id));
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_recorded(claim_id)),
    )
    .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("scan", &[claim_id]),
            ("score", &[claim_id]),
            ("record", &[claim_id]),
        ]),
    )
    .await;
    invariants::check_body_starts(
        &url,
        &starts_for(claim_id, &[("scan", 2), ("score", 1), ("record", 1)]),
    )
    .await;
    invariants::check_tokens_grow(&url, "scan", &[]).await;
    let scan_attempts = invariants::attempts(&app, &scan_run).await;
    // guarantee: C16
    assert_eq!(scan_attempts.len(), 2, "{scan_attempts:?}");
    let lost = ended_attempt(&scan_attempts[0], "scan");
    // guarantee: R31p
    assert_eq!(
        end_code(&lost),
        BuiltInCode::AttemptCrashedItsChildProcess,
        "{lost:?}"
    );
    // guarantee: D60p
    assert_eq!(lost.worker, worker_id, "the loss is on {}", lost.worker);
    // guarantee: R14
    assert_eq!(
        invariants::attempts(&app, &score_run).await.len(),
        1,
        "the thread step of the neighbour mode lost an attempt"
    );
    let wake_up_losses = mix::lost_wake_up_codes(&app, &root).await;
    // guarantee: RR4
    assert_eq!(
        wake_up_losses,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of intake was lost"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_01_a_cancel_while_the_thread_step_runs_ends_the_run_after_the_thread_body_returns() {
    let (mut scenario, url, app, mode) = scenario().await;
    let claim_id = "claim-x";
    let selection = Selection::standard(Program::Claims, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let (root, _scan_run, score_run) = claim_at_its_gates(&url, &app, claim_id, false, None).await;
    let (ending_at, end) = stop_run_while_thread_body_runs(
        &url,
        &app,
        &root,
        claim_id,
        true,
        &[(SCAN_GATE, "scan")],
        &score_run,
        SCORE_GATE,
        "score",
    )
    .await;
    let _waited = invariants::check_end_reads(
        &app,
        &root,
        RunEndKind::Cancelled,
        cancelled_by_operator,
        "root",
    )
    .await;
    // guarantee: RR5
    // guarantee: R32p
    assert!(cancelled_by_operator(&end), "{end:?}");
    check_thread_step_ended_between(&url, &app, &root, &score_run, "score", claim_id, ending_at)
        .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[("scan", &[claim_id]), ("score", &[claim_id])]),
    )
    .await;
    invariants::check_body_starts(&url, &starts_for(claim_id, &[("scan", 1), ("score", 1)])).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_01_a_deadline_while_the_thread_step_runs_ends_the_run_after_the_thread_body_returns() {
    let (mut scenario, url, app, mode) = scenario().await;
    let claim_id = "claim-d";
    let selection = Selection::standard(Program::Claims, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let (root, _scan_run, score_run) =
        claim_at_its_gates(&url, &app, claim_id, false, Some(CLAIM_DEADLINE)).await;
    let (ending_at, end) = stop_run_while_thread_body_runs(
        &url,
        &app,
        &root,
        claim_id,
        false,
        &[(SCAN_GATE, "scan")],
        &score_run,
        SCORE_GATE,
        "score",
    )
    .await;
    let _waited = invariants::check_end_reads(
        &app,
        &root,
        RunEndKind::DeadlinePassed,
        deadline_passed,
        "root",
    )
    .await;
    assert!(deadline_passed(&end), "{end:?}");
    check_thread_step_ended_between(&url, &app, &root, &score_run, "score", claim_id, ending_at)
        .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[("scan", &[claim_id]), ("score", &[claim_id])]),
    )
    .await;
    invariants::check_body_starts(&url, &starts_for(claim_id, &[("scan", 1), ("score", 1)])).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

struct BlockedLoopRun {
    culprit_first_attempt: AttemptEnded,
    neighbour_first_attempt: AttemptEnded,
    wake_up_losses: Vec<WakeUpEndCode>,
}

async fn run_blocked_loop_event(claim_id: &str) -> BlockedLoopRun {
    let (mut scenario, url, app, mode) = scenario().await;
    let selection = Selection::standard(Program::Claims, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let (root, scan_run, score_run) = claim_at_its_gates(&url, &app, claim_id, true, None).await;
    match perennial_e2e::ledger::open_gate(&url, SCAN_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open scan gate: {error}"),
    }
    match perennial_e2e::ledger::open_gate(&url, SCORE_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open score gate: {error}"),
    }
    let _record_starts = mix::wait_body_starts(&url, "record", claim_id, 1).await;
    let record_run = program::record_ref(mix::task_step_run_id(&app, &root, RECORD_STEP).await);
    let culprit = send_task(&app, || {
        program::blocker_call(BlockIn {
            claim_id: claim_id.to_owned(),
            seconds: BLOCK_SECONDS,
        })
    })
    .await;
    let _block_starts = mix::wait_body_starts(&url, "block", claim_id, 1).await;
    let _record_retry = mix::wait_body_starts(&url, "record", claim_id, 2).await;
    match perennial_e2e::ledger::open_gate(&url, RECORD_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open record gate: {error}"),
    }
    let end = match app.wait(&root, mix::LOOP_BLOCK_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the intake did not complete: {}",
            invariants::wait_text::<IntakeRef>(&other)
        ),
    };
    let culprit_end = match app.wait(&culprit, mix::LOOP_BLOCK_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the culprit did not complete: {}",
            invariants::wait_text::<program::BlockerRef>(&other)
        ),
    };
    assert_eq!(end, expected_recorded(claim_id));
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_recorded(claim_id)),
    )
    .await;
    assert_eq!(
        culprit_end,
        Blocked {
            claim_id: claim_id.to_owned()
        }
    );
    let culprit_attempts = invariants::attempts(&app, &culprit).await;
    let record_attempts = invariants::attempts(&app, &record_run).await;
    for (name, attempts) in [("culprit", &culprit_attempts), ("record", &record_attempts)] {
        assert_eq!(attempts.len(), 2, "{name}: {attempts:?}");
        let _first = ended_attempt(&attempts[0], name);
        let second = ended_attempt(&attempts[1], name);
        assert!(
            matches!(second.end, AttemptEnd::Completed { .. }),
            "{name}: {second:?}"
        );
    }
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("scan", &[claim_id]),
            ("score", &[claim_id]),
            ("record", &[claim_id]),
            ("block", &[claim_id]),
        ]),
    )
    .await;
    invariants::check_body_starts(
        &url,
        &starts_for(
            claim_id,
            &[("scan", 1), ("score", 1), ("record", 2), ("block", 2)],
        ),
    )
    .await;
    invariants::check_tokens_grow(&url, "record", &[]).await;
    invariants::check_tokens_grow(&url, "block", &[]).await;
    assert_eq!(
        invariants::attempts(&app, &scan_run).await.len(),
        1,
        "scan of another mode lost an attempt"
    );
    assert_eq!(
        invariants::attempts(&app, &score_run).await.len(),
        1,
        "score of another mode lost an attempt"
    );
    invariants::check_no_stuck_run(&app).await;
    let wake_up_losses = mix::lost_wake_up_codes(&app, &root).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    BlockedLoopRun {
        culprit_first_attempt: ended_attempt(&culprit_attempts[0], "culprit"),
        neighbour_first_attempt: ended_attempt(&record_attempts[0], "record"),
        wake_up_losses,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_01_a_blocked_shared_loop_costs_only_its_own_child_and_intake_completes() {
    let found = run_blocked_loop_event("claim-b").await;
    let culprit_end = &found.culprit_first_attempt;
    assert_eq!(
        end_code(culprit_end),
        BuiltInCode::TaskBlockedEventLoop,
        "{culprit_end:?}"
    );
    let neighbour_end = &found.neighbour_first_attempt;
    assert_eq!(
        end_code(neighbour_end),
        BuiltInCode::NeighbourBlockedLoop,
        "{neighbour_end:?}"
    );
    assert!(
        found
            .wake_up_losses
            .iter()
            .all(|code| *code == WakeUpEndCode::KilledAsNeighbourOfBlockedLoop),
        "{:?}",
        found.wake_up_losses
    );
    assert!(
        found.wake_up_losses.len() <= 1,
        "{:?}",
        found.wake_up_losses
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_01_a_blocked_shared_loop_names_the_culprit_and_the_neighbour() {
    let found = run_blocked_loop_event("claim-n").await;
    let culprit_end = &found.culprit_first_attempt;
    assert_eq!(
        end_code(culprit_end),
        BuiltInCode::TaskBlockedEventLoop,
        "{culprit_end:?}"
    );
    let neighbour_end = &found.neighbour_first_attempt;
    assert_eq!(
        end_code(neighbour_end),
        BuiltInCode::NeighbourBlockedLoop,
        "{neighbour_end:?}"
    );
}
