//! Scenario ADP-01, the task timeout: Perennial writes the timeout of a task only after its child process exited.

use std::collections::BTreeSet;

use perennial::{AttemptFacts, Reason, ReasonCode, WaitError};
use perennial_e2e::exit_watch::ExitWatch;
use perennial_e2e::flt_helpers::wait_body_starts;
use perennial_e2e::harness::{Scenario, WorkerExit, live_worker_id, producer};
use perennial_e2e::invariants::{self, attempt_end_time};
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mod_helpers::send_task;
use perennial_e2e::programs::task_timeout::{self as program, HoldIn};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CLEAN_EXIT: i32 = 0;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_01_a_timeout_is_written_only_after_the_child_process_exited() {
    let mut scenario = Scenario::start(WORKER, "adp01_timeout")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::TaskTimeout, Mode::Isolated),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = send_task(&app, || {
        program::hold_memory_call(HoldIn {
            key: "m".to_owned(),
        })
    })
    .await;
    let starts = wait_body_starts(&url, "hold_memory", "m", 1).await;
    let child = ExitWatch::start(&url, BTreeSet::from([starts[0].pid])).await;
    let end = app.wait(&run, STEP_BOUND).await;
    let running = child.still_running();
    let exits = child.stop().await;
    match end {
        Err(WaitError::NotCompleted(failure)) => assert_eq!(
            Reason::code(&failure.reason),
            ReasonCode::TaskTimeout,
            "{:?}",
            failure.reason
        ),
        other => panic!("the end of the held task: {other:?}"),
    }
    // guarantee: R15
    assert!(
        running.is_empty(),
        "the timed-out child ran when the caller read the timeout: {running:?}"
    );
    let attempts = invariants::attempts(&app, &run).await;
    let ended = match attempts.as_slice() {
        [AttemptFacts::Ended(ended)] => ended,
        other => panic!("the attempts of the held task: {other:?}"),
    };
    let ended_at = attempt_end_time(&ended.end);
    let ran_after = exits.last_ran_after();
    // guarantee: R15
    assert!(
        ended_at >= ran_after,
        "the timeout ended at {ended_at}, the timed-out child ran after {ran_after}"
    );
    let worker_exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the exit status of the worker");
    assert_eq!(
        worker_exit,
        WorkerExit::Code(CLEAN_EXIT),
        "{}",
        scenario.workers.get(worker).log_tail()
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
