//! Scenario MIX-02: the nightly ledger graph across the three seat kinds.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptEnded, BuiltInCode, Client, ReasonCode, RunDeadline, RunEndKind, StepFacts,
    WaitAnswer, WakeUpEndCode,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::invariants::{
    self, BodyKey, StepAddress, Waited, body_key, completed_text, effect_set,
};
use perennial_e2e::ledger;
use perennial_e2e::mix;
use perennial_e2e::mix_helpers::{
    check_thread_step_ended_between, has_reason_code, start_pid, stop_run_while_thread_body_runs,
    wait_step_run_id,
};
use perennial_e2e::mod_helpers::{end_code, ended_attempt};
use perennial_e2e::programs::books::{
    self as program, Books, CloseBooksRef, Closed, EXTRACT_GATE, ExtractRef, LOAD_GATE, LoadRef,
    ROWS_DROPPED, ROWS_EXTRACTED, ROWS_LOADED_PER_ROW, TRANSFORM_GATE, TransformRef,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const BOOKS_DEADLINE: Duration = Duration::from_secs(6);
const BLOCK_SECONDS: f64 = 30.0;
const BOOKS_NODES: [&str; 3] = ["extract", "transform", "load"];

struct BooksRuns {
    extract: ExtractRef,
    transform: TransformRef,
    load: LoadRef,
}

fn expected_closed(period: &str) -> Closed {
    Closed {
        period: period.to_owned(),
        rows_kept: (ROWS_EXTRACTED - ROWS_DROPPED) * ROWS_LOADED_PER_ROW,
    }
}

fn all_books_effects(period: &str) -> perennial_e2e::invariants::EffectSet {
    effect_set(&[
        ("extract", &[period]),
        ("transform", &[period]),
        ("load", &[period]),
        ("reconcile", &[period]),
    ])
}

fn starts_for(period: &str, entries: &[(&str, usize)]) -> BTreeMap<BodyKey, usize> {
    entries
        .iter()
        .map(|(body, count)| (body_key(body, period), *count))
        .collect()
}

async fn open_gate(url: &str, gate: &str) {
    match ledger::open_gate(url, gate).await {
        Ok(()) => {}
        Err(error) => panic!("open gate {gate}: {error}"),
    }
}

async fn books_node_runs(app: &Client, root: &CloseBooksRef) -> BooksRuns {
    let extract = invariants::task_id(
        wait_step_run_id(app, root, StepAddress::Node("extract"), "node extract").await,
        "node extract",
    );
    let transform = invariants::task_id(
        wait_step_run_id(app, root, StepAddress::Node("transform"), "node transform").await,
        "node transform",
    );
    let load = invariants::task_id(
        wait_step_run_id(app, root, StepAddress::Node("load"), "node load").await,
        "node load",
    );
    BooksRuns {
        extract: program::extract_ref(extract),
        transform: program::transform_ref(transform),
        load: program::load_ref(load),
    }
}

async fn books_at_their_gates(
    url: &str,
    app: &Client,
    period: &str,
    block_seconds: f64,
    deadline: Option<Duration>,
) -> (CloseBooksRef, BooksRuns) {
    let input = Books {
        period: period.to_owned(),
        block_seconds,
    };
    let root = match deadline {
        Some(deadline) => {
            mix::start_run(app, || {
                program::close_books_call(input.clone()).deadline(RunDeadline::After(deadline))
            })
            .await
        }
        None => mix::start_run(app, || program::close_books_call(input.clone())).await,
    };
    let runs = books_node_runs(app, &root).await;
    for node in BOOKS_NODES {
        let _starts = mix::wait_body_starts(url, node, period, 1).await;
    }
    (root, runs)
}

async fn check_unstarted_reconcile(app: &Client, url: &str, root: &CloseBooksRef, period: &str) {
    let skipped: Vec<StepFacts> = invariants::steps(app, root)
        .await
        .into_iter()
        .filter(|step| step.node() == Some("reconcile"))
        .collect();
    // guarantee: X1
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    // guarantee: X5
    assert!(matches!(skipped[0], StepFacts::Skipped(_)), "{skipped:?}");
    let ran: Vec<ledger::BodyStart> = invariants::ledger_starts(url, Some("reconcile"))
        .await
        .into_iter()
        .filter(|start| start.key == period)
        .collect();
    // guarantee: X7
    assert!(ran.is_empty(), "reconcile ran: {ran:?}");
}

fn cancelled_by_operator(waited: &Waited<CloseBooksRef>) -> bool {
    has_reason_code::<CloseBooksRef>(waited, ReasonCode::CancelledByOperator)
}

fn deadline_passed(waited: &Waited<CloseBooksRef>) -> bool {
    has_reason_code::<CloseBooksRef>(waited, ReasonCode::WorkflowRunDeadlinePassed)
}

async fn scenario() -> (Scenario, String, Client, Mode) {
    let scenario = Scenario::start(WORKER, "mix02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let app = producer(program::definitions(mode), &url).expect("the producer");
    (scenario, url, app, mode)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_02_the_ledger_graph_with_nodes_on_three_seat_kinds_survives_a_worker_kill() {
    let (mut scenario, url, app, mode) = scenario().await;
    let period = "2026-11";
    let selection = Selection::standard(Program::Books, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let killed = live_worker_id(&app, first_pid).await;
    let (root, runs) = books_at_their_gates(&url, &app, period, 0.0, None).await;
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
    for gate in [EXTRACT_GATE, TRANSFORM_GATE, LOAD_GATE] {
        open_gate(&url, gate).await;
    }
    let end = match app.wait(&root, mix::RECOVERY_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the graph did not complete: {}",
            invariants::wait_text::<CloseBooksRef>(&other)
        ),
    };
    // guarantee: G4
    assert_eq!(end, expected_closed(period));
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_closed(period)),
    )
    .await;
    invariants::check_effects_once(&url, &all_books_effects(period)).await;
    invariants::check_body_starts(
        &url,
        &starts_for(
            period,
            &[
                ("extract", 2),
                ("transform", 2),
                ("load", 2),
                ("reconcile", 1),
            ],
        ),
    )
    .await;
    for (node, attempts) in [
        ("extract", invariants::attempts(&app, &runs.extract).await),
        (
            "transform",
            invariants::attempts(&app, &runs.transform).await,
        ),
        ("load", invariants::attempts(&app, &runs.load).await),
    ] {
        let lost = invariants::check_lost_then_retried(&attempts, &killed, node, true);
        // guarantee: G9
        assert_eq!(
            lost, 1,
            "{node} stood at its gate at the kill and lost {lost} attempts"
        );
        invariants::check_tokens_grow(&url, node, &[]).await;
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
async fn mix_02_the_kill_of_the_shared_async_child_costs_only_its_node() {
    let (mut scenario, url, app, mode) = scenario().await;
    let period = "2026-10";
    let selection = Selection::standard(Program::Books, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let worker_id = live_worker_id(&app, worker_pid).await;
    let (root, runs) = books_at_their_gates(&url, &app, period, 0.0, None).await;
    let mut pids = BTreeMap::new();
    for node in BOOKS_NODES {
        let _previous = pids.insert(node, start_pid(&url, node, period, 1).await);
    }
    let distinct: std::collections::BTreeSet<u32> = pids.values().copied().collect();
    // guarantee: C16
    assert_eq!(
        distinct.len(),
        pids.len(),
        "two nodes ran in one process: {pids:?}"
    );
    mix::kill_child(scenario.workers.get(worker), pids["transform"]);
    let _starts = mix::wait_body_starts(&url, "transform", period, 2).await;
    for gate in [EXTRACT_GATE, TRANSFORM_GATE, LOAD_GATE] {
        open_gate(&url, gate).await;
    }
    let end = match app.wait(&root, perennial_e2e::liveness::STEP_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the graph did not complete: {}",
            invariants::wait_text::<CloseBooksRef>(&other)
        ),
    };
    // guarantee: R14
    assert_eq!(end, expected_closed(period));
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_closed(period)),
    )
    .await;
    invariants::check_effects_once(&url, &all_books_effects(period)).await;
    invariants::check_body_starts(
        &url,
        &starts_for(
            period,
            &[
                ("extract", 1),
                ("transform", 2),
                ("load", 1),
                ("reconcile", 1),
            ],
        ),
    )
    .await;
    invariants::check_tokens_grow(&url, "transform", &[]).await;
    let attempts = invariants::attempts(&app, &runs.transform).await;
    // guarantee: RR4
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    let lost = ended_attempt(&attempts[0], "transform");
    assert!(
        matches!(
            end_code(&lost),
            BuiltInCode::AttemptCrashedItsChildProcess
                | BuiltInCode::AttemptLostWithSharedChildProcess
        ),
        "{lost:?}"
    );
    assert_eq!(lost.worker, worker_id, "the loss is on {}", lost.worker);
    assert_eq!(
        invariants::attempts(&app, &runs.extract).await.len(),
        1,
        "extract of another mode lost an attempt"
    );
    assert_eq!(
        invariants::attempts(&app, &runs.load).await.len(),
        1,
        "load of another mode lost an attempt"
    );
    assert_eq!(
        mix::lost_wake_up_codes(&app, &root).await,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of the graph was lost"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_02_a_cancel_while_the_thread_node_runs_ends_the_graph_after_the_thread_body_returns() {
    let (mut scenario, url, app, mode) = scenario().await;
    let period = "2026-09-x";
    let selection = Selection::standard(Program::Books, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let (root, runs) = books_at_their_gates(&url, &app, period, 0.0, None).await;
    let (ending_at, end) = stop_run_while_thread_body_runs(
        &url,
        &app,
        &root,
        period,
        true,
        &[(EXTRACT_GATE, "extract"), (TRANSFORM_GATE, "transform")],
        &runs.load,
        LOAD_GATE,
        "load",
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
    assert!(cancelled_by_operator(&end), "{end:?}");
    check_thread_step_ended_between(&url, &app, &root, &runs.load, "load", period, ending_at).await;
    check_unstarted_reconcile(&app, &url, &root, period).await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("extract", &[period]),
            ("transform", &[period]),
            ("load", &[period]),
        ]),
    )
    .await;
    invariants::check_body_starts(
        &url,
        &starts_for(period, &[("extract", 1), ("transform", 1), ("load", 1)]),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_02_a_deadline_while_the_thread_node_runs_ends_the_graph_after_the_thread_body_returns()
{
    let (mut scenario, url, app, mode) = scenario().await;
    let period = "2026-09-d";
    let selection = Selection::standard(Program::Books, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let (root, runs) = books_at_their_gates(&url, &app, period, 0.0, Some(BOOKS_DEADLINE)).await;
    let (ending_at, end) = stop_run_while_thread_body_runs(
        &url,
        &app,
        &root,
        period,
        false,
        &[(EXTRACT_GATE, "extract"), (TRANSFORM_GATE, "transform")],
        &runs.load,
        LOAD_GATE,
        "load",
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
    check_thread_step_ended_between(&url, &app, &root, &runs.load, "load", period, ending_at).await;
    check_unstarted_reconcile(&app, &url, &root, period).await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("extract", &[period]),
            ("transform", &[period]),
            ("load", &[period]),
        ]),
    )
    .await;
    invariants::check_body_starts(
        &url,
        &starts_for(period, &[("extract", 1), ("transform", 1), ("load", 1)]),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn run_blocked_books_event(period: &str) -> AttemptEnded {
    let (mut scenario, url, app, mode) = scenario().await;
    let selection = Selection::standard(Program::Books, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let root = mix::start_run(&app, || {
        program::close_books_call(Books {
            period: period.to_owned(),
            block_seconds: BLOCK_SECONDS,
        })
    })
    .await;
    let runs = books_node_runs(&app, &root).await;
    for node in BOOKS_NODES {
        let _starts = mix::wait_body_starts(&url, node, period, 1).await;
    }
    for gate in [EXTRACT_GATE, TRANSFORM_GATE, LOAD_GATE] {
        open_gate(&url, gate).await;
    }
    let end = match app.wait(&root, mix::LOOP_BLOCK_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the graph did not complete: {}",
            invariants::wait_text::<CloseBooksRef>(&other)
        ),
    };
    assert_eq!(end, expected_closed(period));
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_closed(period)),
    )
    .await;
    invariants::check_effects_once(&url, &all_books_effects(period)).await;
    invariants::check_body_starts(
        &url,
        &starts_for(
            period,
            &[
                ("extract", 1),
                ("transform", 2),
                ("load", 1),
                ("reconcile", 1),
            ],
        ),
    )
    .await;
    invariants::check_tokens_grow(&url, "transform", &[]).await;
    let attempts = invariants::attempts(&app, &runs.transform).await;
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    let first = ended_attempt(&attempts[0], "transform");
    let second = ended_attempt(&attempts[1], "transform");
    assert!(
        matches!(second.end, AttemptEnd::Completed { .. }),
        "{second:?}"
    );
    assert_eq!(
        invariants::attempts(&app, &runs.extract).await.len(),
        1,
        "extract of another mode lost an attempt"
    );
    assert_eq!(
        invariants::attempts(&app, &runs.load).await.len(),
        1,
        "load of another mode lost an attempt"
    );
    assert_eq!(
        mix::lost_wake_up_codes(&app, &root).await,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of the graph was lost"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    first
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_02_a_blocked_shared_loop_costs_only_the_node_that_blocks_it() {
    let first = run_blocked_books_event("2026-08").await;
    assert_eq!(
        end_code(&first),
        BuiltInCode::TaskBlockedEventLoop,
        "{first:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_02_a_blocked_shared_loop_names_the_node_that_blocked_it() {
    let first = run_blocked_books_event("2026-07").await;
    assert_eq!(
        end_code(&first),
        BuiltInCode::TaskBlockedEventLoop,
        "{first:?}"
    );
}
