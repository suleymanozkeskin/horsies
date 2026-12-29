//! Scenario DUR-03, the route of a retry: the second attempt of a step waits on the queue of the first one, with the
//! priority of its call, and runs on a seat of the same kind, after a declared error and after the loss of its worker.

use perennial::{AttemptEnd, CommandOutcome, RunEndKind};
use perennial_e2e::flt_helpers::RECOVERED_WORK_BOUND;
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::describe_run;
use perennial_e2e::invariants::{self, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{attempts_of_run, send_task, wait_completed};
use perennial_e2e::programs::retry_route::{
    self as program, FIRST_ATTEMPT_GATE, ROUTED, Routed, SIBLING_PRIORITY, STEP_PRIORITY,
};
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::waiting_entry::{waiting_due_at, waiting_since};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const KEY: &str = "r";

/// How the first attempt of the step ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstAttemptEnds {
    WithADeclaredError,
    WithItsWorker,
}

fn routed(key: &str) -> Routed {
    Routed {
        key: key.to_owned(),
    }
}

async fn retry_route(label: &str, ends: FirstAttemptEnds) {
    let mut scenario = Scenario::start(WORKER, label)
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::RetryRoute, Mode::SharedAsync);
    let mut worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = mix::start_run(&app, || program::run_routed_call(KEY)).await;
    let _starts = mix::wait_body_starts(&url, "routed", KEY, 1).await;
    let step = program::routed_ref(mix::task_step_run_id(&app, &run, 1).await);
    let pause = app.queues().pause(ROUTED.name(), "scenario").await;
    assert!(matches!(pause, CommandOutcome::Applied { .. }), "{pause:?}");
    match ends {
        FirstAttemptEnds::WithADeclaredError => ledger::open_gate(&url, FIRST_ATTEMPT_GATE)
            .await
            .expect("the gate opens"),
        FirstAttemptEnds::WithItsWorker => {
            let _exit = scenario
                .workers
                .get(worker)
                .kill_tree()
                .expect("the kill of the first worker");
            worker = scenario
                .workers
                .start(selection, "w2", &[])
                .expect("the second worker starts");
            let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
        }
    }
    let retry_due = wait_until(
        async || waiting_since(&url, step.id(), 2).await,
        RECOVERED_WORK_BOUND,
        "the second attempt waiting",
    )
    .await;
    let sibling = send_task(&app, || {
        program::sibling_call("sibling").priority(SIBLING_PRIORITY)
    })
    .await;
    let sibling_due = waiting_due_at(&url, sibling.id(), 1).await;
    assert!(
        sibling_due < retry_due,
        "the sibling is due {sibling_due}, the retry {retry_due}"
    );
    wait_until(
        async || (database_time(&app).await > retry_due).then_some(()),
        STEP_BOUND,
        "the due time of the retry passed",
    )
    .await;

    // The worker claims on: a later run on the default queue, with a priority after the one of the step, completes.
    let unrouted = send_task(&app, || program::unrouted_call("unrouted")).await;
    let unrouted_end = wait_completed(&app, &unrouted, STEP_BOUND).await;
    assert_eq!(unrouted_end, routed("unrouted"));
    let routed_attempts: Vec<u32> = invariants::ledger_starts(&url, Some("routed"))
        .await
        .iter()
        .map(|start| start.attempt)
        .collect();
    // guarantee: R2
    assert_eq!(
        routed_attempts,
        [1],
        "the retry left the paused queue {}",
        ROUTED.name()
    );

    let resume = app.queues().resume(ROUTED.name(), "scenario").await;
    assert!(
        matches!(resume, CommandOutcome::Applied { .. }),
        "{resume:?}"
    );
    let end = wait_completed(&app, &run, STEP_BOUND).await;
    assert_eq!(end, routed(KEY), "{}", describe_run(&app, &run).await);
    let sibling_end = wait_completed(&app, &sibling, STEP_BOUND).await;
    assert_eq!(sibling_end, routed("sibling"));
    let starts = invariants::ledger_starts(&url, None).await;
    let order: Vec<(&str, u32)> = starts
        .iter()
        .map(|start| (start.body.as_str(), start.attempt))
        .collect();
    // guarantee: R2
    assert_eq!(
        order,
        [
            ("routed", 1),
            ("unrouted", 1),
            ("routed", 2),
            ("sibling", 1)
        ],
        "the retry of priority {STEP_PRIORITY} went after the sibling of priority {SIBLING_PRIORITY}"
    );
    let shared_child = starts[1].pid;
    let children = scenario
        .workers
        .get(worker)
        .descendants()
        .expect("the children of the worker");
    assert!(children.contains(&shared_child), "{starts:?}");
    // guarantee: R2
    assert_eq!(
        starts[2].pid, shared_child,
        "the retry left its shared seat (process {shared_child}): {starts:?}"
    );

    let attempts = attempts_of_run(&app, &step).await;
    let numbers: Vec<u32> = attempts.iter().map(|attempt| attempt.number).collect();
    assert_eq!(numbers, [1, 2], "{attempts:?}");
    assert!(
        matches!(attempts[1].end, AttemptEnd::Completed { .. }),
        "{attempts:?}"
    );
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("routed", &[KEY]),
            ("sibling", &["sibling"]),
            ("unrouted", &["unrouted"]),
        ]),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&routed(KEY)),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_03_a_retry_keeps_the_queue_the_priority_and_the_seat_kind_of_its_step_declared_error()
{
    retry_route("dur03_route_error", FirstAttemptEnds::WithADeclaredError).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_03_a_retry_keeps_the_queue_the_priority_and_the_seat_kind_of_its_step_lost_worker() {
    retry_route("dur03_route_loss", FirstAttemptEnds::WithItsWorker).await;
}
