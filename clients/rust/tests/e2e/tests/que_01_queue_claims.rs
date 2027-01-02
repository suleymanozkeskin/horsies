//! Scenario QUE-01 extra queue tasks: retry claim order, a claim that no seat began, a late release, and a claim that its
//! worker lost in an outage.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use perennial::{
    AttemptEnd, AttemptFacts, Client, NoError, SendOutcome, TaskRunFacts, TaskRunOpenCode,
    TaskRunRef, TaskRunState, WorkerId, WorkerStateCode,
};
use perennial_e2e::claim_writes::{
    AttemptClaim, ClaimState, WriteAnswer, attempt_claim, find_attempt_claim, release_attempt,
    release_function,
};
use perennial_e2e::flt_helpers::{
    state_at_next_beat, task_status_within, wait_body_starts, worker_beat,
};
use perennial_e2e::function_calls::{count_calls_of_new_sessions, counted_calls};
use perennial_e2e::harness::{
    POLL, Scenario, Signal, WorkerExit, WorkerRef, live_worker_id, producer, wait_until,
    when_range_open,
};
use perennial_e2e::invariants::{self, body_key, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::send_task;
use perennial_e2e::programs::queue_claims::{
    self as program, ClaimIn, Claimed, HoldIn, RETRY_GATE, hold_gate, quick_gate,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::worker_outage::WorkerOutage;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CLEAN_EXIT: i32 = 0;
/// The longest time between two claims of a worker (`CLAIM_POLL_INTERVAL` of `core/worker/src/worker/config.rs`).
const CLAIM_POLL_INTERVAL: Duration = Duration::from_secs(5);

async fn wait_body(url: &str, body: &str, key: &str, what: &str) -> Vec<ledger::BodyStart> {
    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, Some(body)).await;
            starts
                .iter()
                .any(|start| start.key == key)
                .then_some(starts)
        },
        STEP_BOUND,
        what,
    )
    .await
}

async fn wait_task_code<E>(
    app: &Client,
    run: &TaskRunRef<ClaimIn, Claimed, E>,
    code: TaskRunOpenCode,
    what: &str,
) where
    TaskRunRef<ClaimIn, Claimed, E>: perennial::RunRef<Facts = TaskRunFacts>,
{
    wait_until(
        async || match app.state(run).await {
            Ok(state) => {
                matches!(&state.state, TaskRunState::Open(open) if open.code == code).then_some(())
            }
            Err(reason) => panic!("state of task run: {reason}"),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

fn assert_exit(exit: WorkerExit, expected: i32, subject: &str) {
    match exit {
        WorkerExit::Code(code) => assert_eq!(code, expected, "{subject} exit code {code}"),
        other => panic!("{subject} exit {other:?}"),
    }
}

async fn scenario_retry_order(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "que01_retry_order")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::QueueClaimOneSeat, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let first = match when_range_open(async || {
        app.send(program::ordered_retry_call(ClaimIn {
            key: "a".to_owned(),
        }))
        .await
    })
    .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send a: {other:?}"),
    };
    wait_until(
        async || {
            let starts = invariants::ledger_starts(&url, Some("claim_order")).await;
            starts
                .iter()
                .any(|start| start.key == "a" && start.attempt == 1)
                .then_some(())
        },
        STEP_BOUND,
        "the first attempt of task a at its gate",
    )
    .await;
    let second = match app
        .send(program::ordered_ok_call(ClaimIn {
            key: "b".to_owned(),
        }))
        .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send b: {other:?}"),
    };
    wait_task_code(
        &app,
        &second,
        TaskRunOpenCode::Waiting,
        "task b waiting behind the one seat",
    )
    .await;
    ledger::open_gate(&url, RETRY_GATE)
        .await
        .expect("the retry gate opens");
    match app.wait(&first, STEP_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Claimed {
                key: "a".to_owned()
            }
        ),
        other => panic!("first end: {other:?}"),
    }
    match app.wait(&second, STEP_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Claimed {
                key: "b".to_owned()
            }
        ),
        other => panic!("second end: {other:?}"),
    }
    let order: Vec<(String, u32)> = invariants::ledger_starts(&url, Some("claim_order"))
        .await
        .into_iter()
        .map(|start| (start.key, start.attempt))
        .collect();
    // guarantee: R5
    assert_eq!(
        order,
        vec![
            ("a".to_owned(), 1),
            ("b".to_owned(), 1),
            ("a".to_owned(), 2)
        ],
        "{order:?}"
    );
    invariants::check_effects_once(&url, &effect_set(&[("claim_order", &["a", "b"])])).await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([
            (body_key("claim_order", "a"), 2),
            (body_key("claim_order", "b"), 1),
        ]),
    )
    .await;
    assert_exit(
        scenario
            .workers
            .get(worker)
            .terminate()
            .expect("worker stops"),
        CLEAN_EXIT,
        "worker",
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn scenario_claimed_child(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "que01_claimed_child")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::QueueClaimPrefetch, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let hold = match when_range_open(async || {
        app.send(program::hold_call(program::HoldIn {
            key: "h".to_owned(),
        }))
        .await
    })
    .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send hold: {other:?}"),
    };
    let hold_starts = wait_body(&url, "hold", "h", "the hold body on the only child").await;
    let quick = match app
        .send(program::quick_call(ClaimIn {
            key: "q".to_owned(),
        }))
        .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send quick: {other:?}"),
    };
    wait_task_code(
        &app,
        &quick,
        TaskRunOpenCode::Claimed,
        "the quick task claimed ahead behind the busy seat",
    )
    .await;
    let before = invariants::attempts(&app, &quick).await;
    let claimed_at = match before.as_slice() {
        [AttemptFacts::Open(open)] if open.began_at.is_none() => open.claimed_at,
        other => panic!("the claim of the quick task: {other:?}"),
    };
    mix::kill_child(scenario.workers.get(worker), hold_starts[0].pid);
    match app.wait(&quick, STEP_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Claimed {
                key: "q".to_owned()
            }
        ),
        other => panic!("quick end: {other:?}"),
    }
    assert!(
        scenario.workers.get(worker).alive().expect("poll worker"),
        "the worker parent died with its isolated child"
    );
    let attempts = invariants::attempts(&app, &quick).await;
    let ended = match attempts.as_slice() {
        [AttemptFacts::Ended(ended)] => ended,
        other => panic!("the attempts of the quick task: {other:?}"),
    };
    assert!(
        matches!(ended.end, AttemptEnd::Completed { .. }),
        "{ended:?}"
    );
    // guarantee: R8
    assert_eq!(
        ended.claimed_at, claimed_at,
        "the kill of another child took the claim away"
    );
    let quick_starts: Vec<(String, u32)> = invariants::ledger_starts(&url, Some("quick"))
        .await
        .into_iter()
        .map(|start| (start.key, start.attempt))
        .collect();
    assert_eq!(quick_starts, vec![("q".to_owned(), 1)], "{quick_starts:?}");
    invariants::check_effects_once(&url, &effect_set(&[("quick", &["q"])])).await;
    ledger::open_gate(&url, &hold_gate("h"))
        .await
        .expect("the hold gate opens");
    match app.wait(&hold, STEP_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            program::Held {
                key: "h".to_owned()
            }
        ),
        other => panic!("hold end: {other:?}"),
    }
    invariants::check_effects_once(&url, &effect_set(&[("quick", &["q"]), ("hold", &["h"])])).await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([(body_key("quick", "q"), 1), (body_key("hold", "h"), 2)]),
    )
    .await;
    assert_exit(
        scenario
            .workers
            .get(worker)
            .terminate()
            .expect("worker stops"),
        CLEAN_EXIT,
        "worker",
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// Why the worker that claimed a task no longer holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimLoss {
    WorkerStopped,
    LeaseEnded,
    WorkerDeclaredDead,
}

/// Take the claim of `holder` away in the way of `loss`; gives the state that `ops().health()` then reads of the holder.
/// The peer takes no work of the scenario, so the task keeps the state that the loss of the claim gives it.
async fn lose_claim(
    loss: ClaimLoss,
    app: &Client,
    scenario: &mut Scenario,
    holder: WorkerRef,
) -> WorkerStateCode {
    match loss {
        ClaimLoss::WorkerStopped => {
            let exit = scenario.workers.get(holder).terminate();
            assert_exit(exit.expect("the holder stops"), CLEAN_EXIT, "the holder");
            WorkerStateCode::Stopped
        }
        ClaimLoss::LeaseEnded => {
            let _peer = start_live(app, scenario, Program::QueueClaimPeerPatient, "peer").await;
            scenario
                .workers
                .get(holder)
                .signal_tree(Signal::Stop)
                .expect("the freeze of the holder");
            WorkerStateCode::Live
        }
        ClaimLoss::WorkerDeclaredDead => {
            let _peer = start_live(app, scenario, Program::QueueClaimPeer, "peer").await;
            let _exit = scenario
                .workers
                .get(holder)
                .kill_parent()
                .expect("the kill of the holder");
            WorkerStateCode::DeclaredDead
        }
    }
}

/// Start a worker of `served` and wait until it is live.
async fn start_live(
    app: &Client,
    scenario: &mut Scenario,
    served: Program,
    name: &str,
) -> (WorkerRef, WorkerId) {
    let worker = scenario
        .workers
        .start(Selection::standard(served, Mode::Isolated), name, &[])
        .expect("the worker starts");
    let id = live_worker_id(app, scenario.workers.pid(worker)).await;
    (worker, id)
}

/// The run completed with the value of `key`, in one attempt with the number 1, on `worker`.
async fn check_completed_in_one_attempt(
    app: &Client,
    run: &TaskRunRef<ClaimIn, Claimed, NoError>,
    key: &str,
    worker: &WorkerId,
) {
    let expected = Claimed {
        key: key.to_owned(),
    };
    match app.wait(run, RECOVERY_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(value, expected),
        other => panic!("the end of {key}: {other:?}"),
    }
    let attempts = invariants::attempts(app, run).await;
    let ended = match attempts.as_slice() {
        [AttemptFacts::Ended(ended)] => ended,
        other => panic!("the attempts of {key}: {other:?}"),
    };
    // guarantee: R8
    assert_eq!(ended.number, 1, "{key}: {ended:?}");
    assert!(
        matches!(ended.end, AttemptEnd::Completed { .. }),
        "{key}: {ended:?}"
    );
    assert_eq!(&ended.worker, worker, "{key}: {ended:?}");
}

async fn scenario_claim_loss(loss: ClaimLoss) {
    let mut scenario = Scenario::start(WORKER, "que01_claim_loss")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let served = match loss {
        ClaimLoss::WorkerStopped | ClaimLoss::WorkerDeclaredDead => {
            Program::QueueClaimPrefetchLongLease
        }
        ClaimLoss::LeaseEnded => Program::QueueClaimPrefetchTwoPatient,
    };
    let (holder, holder_id) = start_live(&app, &mut scenario, served, "holder").await;
    let _hold = send_task(&app, || {
        program::hold_call(HoldIn {
            key: "h".to_owned(),
        })
    })
    .await;
    let _held = wait_body_starts(&url, "hold", "h", 1).await;
    let quick = send_task(&app, || {
        program::quick_call(ClaimIn {
            key: "q".to_owned(),
        })
    })
    .await;
    wait_task_code(
        &app,
        &quick,
        TaskRunOpenCode::Claimed,
        "quick claimed ahead of the busy seat",
    )
    .await;
    let claimed = invariants::attempts(&app, &quick).await;
    // guarantee: R8
    assert!(
        matches!(claimed.as_slice(), [AttemptFacts::Open(open)] if open.began_at.is_none()),
        "{claimed:?}"
    );

    let holder_state = lose_claim(loss, &app, &mut scenario, holder).await;
    let status = task_status_within(&app, &quick, TaskRunOpenCode::Waiting, STEP_BOUND).await;
    // guarantee: R8
    // guarantee: R7
    assert!(
        matches!(&status, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Waiting),
        "{loss:?}: {status}"
    );
    // The state of the holder tells the causes apart: only the reaper needs a dead worker, only the lease a live one.
    assert_eq!(
        worker_beat(&app, &holder_id).await.state,
        holder_state,
        "{loss:?}: another cause gave the task back"
    );
    let after_loss = invariants::attempts(&app, &quick).await;
    // guarantee: R8
    // guarantee: R7
    assert!(
        after_loss.is_empty(),
        "{loss:?}: the claim is read as an attempt: {after_loss:?}"
    );
    if scenario
        .workers
        .get(holder)
        .alive()
        .expect("poll the holder")
    {
        let _exit = scenario
            .workers
            .get(holder)
            .kill_parent()
            .expect("the kill of the holder");
    }

    let (_last, last_id) =
        start_live(&app, &mut scenario, Program::QueueClaimOneSeat, "last").await;
    ledger::open_gate(&url, &hold_gate("h"))
        .await
        .expect("the hold gate opens");
    check_completed_in_one_attempt(&app, &quick, "q", &last_id).await;
    let starts: Vec<(String, u32)> = invariants::ledger_starts(&url, Some("quick"))
        .await
        .into_iter()
        .map(|start| (start.key, start.attempt))
        .collect();
    assert_eq!(starts, [("q".to_owned(), 1)]);
    let effects: Vec<(String, u32)> = ledger::effects(&url)
        .await
        .expect("effects read")
        .into_iter()
        .filter(|effect| effect.effect == "quick")
        .map(|effect| (effect.key, effect.attempt))
        .collect();
    assert_eq!(effects, [("q".to_owned(), 1)]);
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_claimed_task_that_no_seat_began_waits_again_after_its_worker_stopped() {
    scenario_claim_loss(ClaimLoss::WorkerStopped).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_claimed_task_that_no_seat_began_waits_again_after_its_lease_ended() {
    scenario_claim_loss(ClaimLoss::LeaseEnded).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_claimed_task_that_no_seat_began_waits_again_after_its_worker_was_declared_dead() {
    scenario_claim_loss(ClaimLoss::WorkerDeclaredDead).await;
}

/// W1 holds two claims ahead of its busy seat when an outage cuts it off. Their leases end and W2 claims both rows. W1
/// comes back, still holds the two lost claims, and releases them at its stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_late_release_does_not_touch_a_row_that_another_worker_claimed() {
    let mut scenario = Scenario::start(WORKER, "que01_late_release")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let outage = WorkerOutage::create(&url).await;
    let selection = Selection::standard(Program::QueueClaimPrefetchTwoPatient, Mode::Isolated);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[("DATABASE_URL", outage.url())])
        .expect("the first worker starts");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let hold = send_task(&app, || {
        program::hold_call(HoldIn {
            key: "h".to_owned(),
        })
    })
    .await;
    let _held = wait_body_starts(&url, "hold", "h", 1).await;
    let gated = |key: &'static str| {
        move || {
            program::quick_gated_call(ClaimIn {
                key: key.to_owned(),
            })
        }
    };
    let begun = send_task(&app, gated("begun")).await;
    let claimed = send_task(&app, gated("claimed")).await;
    for run in [&begun, &claimed] {
        wait_task_code(&app, run, TaskRunOpenCode::Claimed, "a task claimed by W1").await;
    }
    let begun_by_w1 = attempt_claim(&url, begun.id()).await;
    let claimed_by_w1 = attempt_claim(&url, claimed.id()).await;
    assert_eq!(
        [begun_by_w1.state, claimed_by_w1.state],
        [ClaimState::Claimed, ClaimState::Claimed]
    );

    // W2 takes both rows once their leases ended: one begins on its free seat, the other stays claimed behind it.
    let (w2, w2_id) = start_live(
        &app,
        &mut scenario,
        Program::QueueClaimPrefetchTwoPatient,
        "w2",
    )
    .await;
    outage.begin().await;
    let _begun = wait_body_starts(&url, "quick_gated", "begun", 1).await;
    let claimed_by_w2 = wait_until(
        async || {
            let claim = find_attempt_claim(&url, claimed.id()).await?;
            (claim.worker_id != claimed_by_w1.worker_id).then_some(claim)
        },
        STEP_BOUND,
        "the second row claimed by W2",
    )
    .await;
    let begun_by_w2 = attempt_claim(&url, begun.id()).await;
    assert_eq!(
        [begun_by_w2.state, claimed_by_w2.state],
        [ClaimState::Begun, ClaimState::Claimed]
    );

    // W1 reaches the database again and stops. Its sessions after the outage are new, so their calls are counted: both late
    // releases ran before the rows are read.
    let last_beat = worker_beat(&app, &w1_id).await.last_beat_at;
    count_calls_of_new_sessions(&url).await;
    outage.end();
    assert_eq!(
        state_at_next_beat(&app, &w1_id, last_beat).await,
        WorkerStateCode::Live
    );
    let w1_exit = scenario.workers.get(w1).terminate();
    assert_exit(w1_exit.expect("W1 stops"), CLEAN_EXIT, "W1");
    let release = release_function(&url).await;
    wait_until(
        async || (counted_calls(&url, release).await >= 2).then_some(()),
        STEP_BOUND,
        "the two late releases of W1",
    )
    .await;
    // guarantee: R9
    assert_eq!(
        find_attempt_claim(&url, claimed.id()).await,
        Some(claimed_by_w2),
        "the late release changed a claimed row"
    );
    // guarantee: R9
    assert_eq!(
        find_attempt_claim(&url, begun.id()).await,
        Some(begun_by_w2),
        "the late release changed a begun row"
    );

    for gate in [hold_gate("h"), quick_gate("begun"), quick_gate("claimed")] {
        ledger::open_gate(&url, &gate)
            .await
            .expect("the gate opens");
    }
    check_completed_in_one_attempt(&app, &begun, "begun", &w2_id).await;
    check_completed_in_one_attempt(&app, &claimed, "claimed", &w2_id).await;
    match app.wait(&hold, RECOVERY_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            program::Held {
                key: "h".to_owned()
            }
        ),
        other => panic!("the end of the held task: {other:?}"),
    }
    let expected_effects = effect_set(&[("quick_gated", &["begun", "claimed"]), ("hold", &["h"])]);
    invariants::check_effects_once(&url, &expected_effects).await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([
            (body_key("quick_gated", "begun"), 1),
            (body_key("quick_gated", "claimed"), 1),
            (body_key("hold", "h"), 2),
        ]),
    )
    .await;
    let w2_exit = scenario.workers.get(w2).terminate();
    assert_exit(w2_exit.expect("W2 stops"), CLEAN_EXIT, "W2");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// Cut `worker`, which claimed `run` ahead of its busy seats, from the database until its claim lease ended and another
/// worker gave the task back. Then let it reach the database again. Gives the lost claim.
///
/// The worker may claim the task again at once, or only when a seat is free. So this waits until the worker claimed it
/// again or two claim polls passed, whichever comes first, and it does not tell which one it was.
///
/// The scenario needs a peer that recovers claims and has no seat for `run`.
async fn lose_claim_in_outage(
    app: &Client,
    url: &str,
    outage: &WorkerOutage,
    worker: &WorkerId,
    run: &TaskRunRef<ClaimIn, Claimed, NoError>,
) -> AttemptClaim {
    let lost = attempt_claim(url, run.id()).await;
    assert_eq!(lost.state, ClaimState::Claimed, "{lost:?}");
    outage.begin().await;
    let status = task_status_within(app, run, TaskRunOpenCode::Waiting, STEP_BOUND).await;
    assert!(
        matches!(&status, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Waiting),
        "the claim did not end: {status}"
    );
    let last_beat = worker_beat(app, worker).await.last_beat_at;
    outage.end();
    assert_eq!(
        state_at_next_beat(app, worker, last_beat).await,
        WorkerStateCode::Live
    );
    let polls_end = Instant::now() + 2 * CLAIM_POLL_INTERVAL;
    while find_attempt_claim(url, run.id()).await.is_none() && Instant::now() < polls_end {
        tokio::time::sleep(POLL).await;
    }
    lost
}

async fn check_value_of_claimed(
    app: &Client,
    run: &TaskRunRef<ClaimIn, Claimed, NoError>,
    key: &str,
) {
    match app.wait(run, STEP_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(value.key, key),
        other => panic!("the end of {key}: {other:?}"),
    }
}

async fn check_value_of_held(
    app: &Client,
    run: &TaskRunRef<HoldIn, program::Held, NoError>,
    key: &str,
) {
    match app.wait(run, STEP_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(value)) => assert_eq!(value.key, key),
        other => panic!("the end of the hold {key}: {other:?}"),
    }
}

/// The keys and attempt numbers of the starts of `body`, oldest first.
async fn starts_of_body(url: &str, body: &str) -> Vec<(String, u32)> {
    invariants::ledger_starts(url, Some(body))
        .await
        .into_iter()
        .map(|start| (start.key, start.attempt))
        .collect()
}

/// W1 claimed a task ahead of its busy seat and lost the claim in an outage. It claims the task again, at once or when
/// its seat gets free. Both claims name the same worker, so only the claim generation can refuse a release under the
/// lost one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_worker_that_claims_a_task_again_uses_only_its_new_claim() {
    let mut scenario = Scenario::start(WORKER, "que01_claim_again")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let outage = WorkerOutage::create(&url).await;
    let selection = Selection::standard(Program::QueueClaimPrefetchTwoPatient, Mode::Isolated);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[("DATABASE_URL", outage.url())])
        .expect("the first worker starts");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let (peer, _peer_id) =
        start_live(&app, &mut scenario, Program::QueueClaimPeerPatient, "peer").await;
    let hold = send_task(&app, || {
        program::hold_call(HoldIn {
            key: "h".to_owned(),
        })
    })
    .await;
    let _held = wait_body_starts(&url, "hold", "h", 1).await;
    let task = send_task(&app, || {
        program::quick_gated_call(ClaimIn {
            key: "q".to_owned(),
        })
    })
    .await;
    wait_task_code(
        &app,
        &task,
        TaskRunOpenCode::Claimed,
        "the task claimed ahead of the busy seat",
    )
    .await;
    let lost = lose_claim_in_outage(&app, &url, &outage, &w1_id, &task).await;

    // The release of the lost claim while the seat of W1 is busy: the task waits, or W1 holds it again.
    let release = release_attempt(&url, &lost).await;
    // guarantee: R9
    assert_eq!(
        release.answer,
        WriteAnswer::LostClaim,
        "the release was not refused"
    );
    // guarantee: R9
    assert_eq!(
        release.after, release.before,
        "the refused release changed the row"
    );

    // The seat gets free, and the body stands at its gate under the new claim. The same release once more.
    ledger::open_gate(&url, &hold_gate("h"))
        .await
        .expect("the hold gate opens");
    let _started = wait_body_starts(&url, "quick_gated", "q", 1).await;
    let held = attempt_claim(&url, task.id()).await;
    assert_eq!(
        (held.state, held.worker_id),
        (ClaimState::Begun, lost.worker_id),
        "{lost:?} {held:?}"
    );
    assert!(
        held.claim_generation > lost.claim_generation,
        "{lost:?} {held:?}"
    );
    let release = release_attempt(&url, &lost).await;
    // guarantee: R9
    assert_eq!(
        release.answer,
        WriteAnswer::LostClaim,
        "the release was not refused while the body ran"
    );
    // guarantee: R9
    assert_eq!(
        release.after, release.before,
        "the refused release changed the row while the body ran"
    );

    ledger::open_gate(&url, &quick_gate("q"))
        .await
        .expect("the gate of the task opens");
    check_value_of_claimed(&app, &task, "q").await;
    let starts = starts_of_body(&url, "quick_gated").await;
    assert_eq!(
        starts,
        [("q".to_owned(), 1)],
        "the body of the task ran {} times",
        starts.len()
    );
    let attempts = invariants::attempts(&app, &task).await;
    let ended = match attempts.as_slice() {
        [AttemptFacts::Ended(ended)] => ended,
        other => panic!("the attempts of the task: {other:?}"),
    };
    assert_eq!(ended.worker, w1_id, "{ended:?}");
    assert_eq!((ended.number, ended.claims), (1, 2), "{ended:?}");
    assert!(
        matches!(ended.end, AttemptEnd::Completed { .. }),
        "{ended:?}"
    );
    check_value_of_held(&app, &hold, "h").await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[("quick_gated", &["q"]), ("hold", &["h"])]),
    )
    .await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([
            (body_key("quick_gated", "q"), 1),
            (body_key("hold", "h"), 1),
        ]),
    )
    .await;
    assert!(
        scenario.workers.get(w1).alive().expect("poll W1"),
        "{}",
        scenario.workers.get(w1).log_tail()
    );
    for (worker, name) in [(w1, "W1"), (peer, "the peer")] {
        let exit = scenario.workers.get(worker).terminate();
        assert_exit(exit.expect("the worker stops"), CLEAN_EXIT, name);
    }
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// W1 claimed a task ahead of its busy seat and lost the claim in an outage. W2 claimed the task, also behind a busy
/// seat. When the seat of W1 gets free, W1 begins the task under its lost claim. The row is claimed and not begun, so
/// only the claim fence of the begin can refuse that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_worker_does_not_begin_a_task_that_another_worker_claimed_from_it() {
    let mut scenario = Scenario::start(WORKER, "que01_lost_begin")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(), &url).expect("the producer");
    let outage = WorkerOutage::create(&url).await;
    let selection = Selection::standard(Program::QueueClaimPrefetchTwoPatient, Mode::Isolated);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[("DATABASE_URL", outage.url())])
        .expect("the first worker starts");
    let w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
    let hold = |key: &'static str| {
        move || {
            program::hold_call(HoldIn {
                key: key.to_owned(),
            })
        }
    };
    let quick = |key: &'static str| {
        move || {
            program::quick_call(ClaimIn {
                key: key.to_owned(),
            })
        }
    };
    let hold_of_w1 = send_task(&app, hold("w1")).await;
    let _held = wait_body_starts(&url, "hold", "w1", 1).await;
    let task = send_task(&app, quick("q")).await;
    wait_task_code(
        &app,
        &task,
        TaskRunOpenCode::Claimed,
        "the task claimed by W1",
    )
    .await;
    let lost = attempt_claim(&url, task.id()).await;

    // W1 is cut off, and W2 starts with two tasks to claim: one for its seat, one for the first of its two places. No
    // other worker lives, so only the first recovery pass of W2 gives the task of W1 back, and it takes the last place
    // of W2.
    outage.begin().await;
    let hold_of_w2 = send_task(&app, hold("w2")).await;
    let filler = send_task(&app, quick("filler")).await;
    let (w2, w2_id) = start_live(
        &app,
        &mut scenario,
        Program::QueueClaimPrefetchTwoPatient,
        "w2",
    )
    .await;
    let _held = wait_body_starts(&url, "hold", "w2", 1).await;
    let claim_of_w2 = wait_until(
        async || {
            let claim = find_attempt_claim(&url, task.id()).await?;
            (claim.worker_id != lost.worker_id).then_some(claim)
        },
        STEP_BOUND,
        "the task claimed by W2",
    )
    .await;
    assert_eq!(claim_of_w2.state, ClaimState::Claimed, "{claim_of_w2:?}");

    // W1 is back. W2 has no place left, so W1 claims the next task, behind its lost claim.
    let last_beat = worker_beat(&app, &w1_id).await.last_beat_at;
    outage.end();
    assert_eq!(
        state_at_next_beat(&app, &w1_id, last_beat).await,
        WorkerStateCode::Live
    );
    let next_task = send_task(&app, quick("next")).await;
    wait_task_code(
        &app,
        &next_task,
        TaskRunOpenCode::Claimed,
        "the next task claimed by W1",
    )
    .await;
    assert_eq!(
        attempt_claim(&url, next_task.id()).await.worker_id,
        lost.worker_id
    );

    // The seat of W1 gets free. W1 begins its oldest claim first, the lost one, so the database answered that begin when
    // the next task runs.
    ledger::open_gate(&url, &hold_gate("w1"))
        .await
        .expect("the gate of the hold on W1 opens");
    let _started = wait_body_starts(&url, "quick", "next", 1).await;
    // guarantee: C7
    assert_eq!(
        find_attempt_claim(&url, task.id()).await,
        Some(claim_of_w2),
        "W1 began a task that W2 holds"
    );
    let keys: Vec<String> = starts_of_body(&url, "quick")
        .await
        .into_iter()
        .map(|(key, _attempt)| key)
        .collect();
    // guarantee: C9
    assert_eq!(keys, ["next"], "W1 ran the body of W2");

    ledger::open_gate(&url, &hold_gate("w2"))
        .await
        .expect("the gate of the hold on W2 opens");
    for (run, key) in [(&task, "q"), (&filler, "filler"), (&next_task, "next")] {
        check_value_of_claimed(&app, run, key).await;
    }
    for (run, key) in [(&hold_of_w1, "w1"), (&hold_of_w2, "w2")] {
        check_value_of_held(&app, run, key).await;
    }
    let attempts = invariants::attempts(&app, &task).await;
    let ended = match attempts.as_slice() {
        [AttemptFacts::Ended(ended)] => ended,
        other => panic!("the attempts of the task: {other:?}"),
    };
    assert_eq!(ended.worker, w2_id, "{ended:?}");
    assert_eq!((ended.number, ended.claims), (1, 2), "{ended:?}");
    invariants::check_effects_once(
        &url,
        &effect_set(&[("quick", &["q", "filler", "next"]), ("hold", &["w1", "w2"])]),
    )
    .await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([
            (body_key("quick", "q"), 1),
            (body_key("quick", "filler"), 1),
            (body_key("quick", "next"), 1),
            (body_key("hold", "w1"), 1),
            (body_key("hold", "w2"), 1),
        ]),
    )
    .await;
    for (worker, name) in [(w1, "W1"), (w2, "W2")] {
        let exit = scenario.workers.get(worker).terminate();
        assert_exit(exit.expect("the worker stops"), CLEAN_EXIT, name);
    }
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario_retry_order,
    [Isolated => que_01_a_retry_joins_the_claim_order_at_its_new_due_time_isolated]
);
scenario_per_mode!(
    scenario_claimed_child,
    [Isolated => que_01_a_claimed_task_of_a_killed_child_runs_once_with_no_lost_attempt_isolated]
);
