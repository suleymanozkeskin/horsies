//! Scenario FLT-04, a late end that the worker itself sends: it lost the answer to the commit of an end, so it sends the
//! end again, and the retry already runs on another worker.

use std::collections::BTreeMap;

use perennial::{AttemptEnd, AttemptFacts, SendOutcome, WaitAnswer};
use perennial_e2e::claim_writes::{attempt_claim, find_attempt_claim};
use perennial_e2e::flt_helpers::wait_body_starts;
use perennial_e2e::harness::{Scenario, WorkerExit, live_worker_id, producer, when_range_open};
use perennial_e2e::invariants::{self, body_key, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::queue_claims::{self as program, ClaimIn, Claimed, attempt_gate};
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::worker_outage::{CommitAnswer, WorkerOutage};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CLEAN_EXIT: i32 = 0;
/// The SQL function that a worker calls for the end of an attempt (`core/store/src/broker/terminalization.rs`).
const END_FUNCTION: &str = "perennial_end_task_run_batch";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_04_an_end_sent_again_after_a_lost_answer_does_not_touch_the_retry() {
    let mut scenario = Scenario::start(WORKER, "flt04_late_end")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let outage = WorkerOutage::create(&url).await;
    let first_end = outage.watch_commit(END_FUNCTION, CommitAnswer::Lost);
    // Both workers have this timing, so neither stops itself nor declares the other dead in the outage of some seconds.
    let selection = Selection::standard(Program::QueueClaimPrefetchTwoPatient, Mode::Isolated);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[("DATABASE_URL", outage.url())])
        .expect("the first worker starts");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let run = match when_range_open(async || {
        app.send(program::gated_retry_call(ClaimIn {
            key: "r".to_owned(),
        }))
        .await
    })
    .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send gated_retry: {other:?}"),
    };
    let _first = wait_body_starts(&url, "gated_retry", "r", 1).await;
    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let w2_id = live_worker_id(&app, scenario.workers.pid(w2)).await;

    // Attempt 1 fails. The database commits its end, and W1 loses the answer together with every connection.
    ledger::open_gate(&url, &attempt_gate("r", 1))
        .await
        .expect("the gate of attempt 1 opens");
    first_end.wait(STEP_BOUND).await;
    let _second = wait_body_starts(&url, "gated_retry", "r", 2).await;
    let attempts = invariants::attempts(&app, &run).await;
    let (first, second) = match attempts.as_slice() {
        [AttemptFacts::Ended(first), AttemptFacts::Open(second)] => (first, second),
        other => panic!("the attempts of the run: {other:?}"),
    };
    assert_eq!(first.worker, w1_id, "{attempts:?}");
    assert!(
        matches!(first.end, AttemptEnd::Failed { .. }),
        "{attempts:?}"
    );
    assert_eq!(second.worker, w2_id, "{attempts:?}");
    let claim_of_w2 = attempt_claim(&url, run.id()).await;

    // W1 reaches the database again and sends the end once more. Attempt 2 stands at its gate on W2.
    let second_end = outage.watch_commit(END_FUNCTION, CommitAnswer::Forwarded);
    outage.end();
    second_end.wait(STEP_BOUND).await;
    let after_late_end = invariants::attempts(&app, &run).await;
    // guarantee: C20
    // guarantee: E1
    assert_eq!(
        after_late_end, attempts,
        "the end that W1 sent again changed an attempt"
    );
    // guarantee: C20
    // guarantee: E1
    assert_eq!(
        find_attempt_claim(&url, run.id()).await,
        Some(claim_of_w2),
        "the end that W1 sent again took the claim of W2"
    );

    ledger::open_gate(&url, &attempt_gate("r", 2))
        .await
        .expect("the gate of attempt 2 opens");
    match app.wait(&run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Claimed {
                key: "r".to_owned()
            }
        ),
        other => panic!("the end of the run: {other:?}"),
    }
    let at_end = invariants::attempts(&app, &run).await;
    match at_end.as_slice() {
        [first_at_end, AttemptFacts::Ended(second_at_end)] => {
            assert_eq!(first_at_end, &attempts[0]);
            assert_eq!(second_at_end.worker, w2_id, "{second_at_end:?}");
            assert!(
                matches!(second_at_end.end, AttemptEnd::Completed { .. }),
                "{second_at_end:?}"
            );
        }
        other => panic!("the attempts at the end: {other:?}"),
    }
    invariants::check_effects_once(&url, &effect_set(&[("gated_retry", &["r"])])).await;
    invariants::check_body_starts(&url, &BTreeMap::from([(body_key("gated_retry", "r"), 2)])).await;
    for (worker, name) in [(w1, "W1"), (w2, "W2")] {
        let exit = scenario
            .workers
            .get(worker)
            .terminate()
            .expect("the worker stops");
        assert_eq!(exit, WorkerExit::Code(CLEAN_EXIT), "{name}");
    }
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
