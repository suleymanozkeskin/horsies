//! Scenario QUE-01 extra queue tasks: retry claim order, a claim ahead across child death, and a stale release.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies::{
    AttemptEnd, AttemptFacts, Client, SendOutcome, StartOutcome, TaskRunOpenCode, TaskRunRef,
    TaskRunState, TaskRunStateCode, TaskRunStatus, WorkflowRef,
};
use horsies_e2e::harness::{
    Scenario, Signal, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use horsies_e2e::invariants::{self, body_key, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::programs::queue_claims::{
    self as program, ClaimIn, Claimed, RETRY_GATE, hold_gate,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const WORKER_STOP_BOUND: Duration = Duration::from_secs(30);
const SELF_STOPPED_BY_LIVENESS_EXIT: i32 = 5;
const CLEAN_EXIT: i32 = 0;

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
    TaskRunRef<ClaimIn, Claimed, E>: horsies::RunRef<State = TaskRunState>,
{
    wait_until(
        async || match app.state(run).await {
            Ok(state) => {
                matches!(&state.state, TaskRunStatus::Open(open) if open.code == code).then_some(())
            }
            Err(reason) => panic!("state of task run: {reason}"),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_worker_exit(
    scenario: &mut Scenario,
    worker: horsies_e2e::harness::WorkerRef,
    bound: Duration,
) -> WorkerExit {
    let _wait = wait_until(
        async || {
            let alive = scenario.workers.get(worker).alive().expect("poll worker");
            (!alive).then_some(())
        },
        bound,
        "the exit of the worker",
    )
    .await;
    scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the exit status of the worker")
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
        Ok(horsies::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Claimed {
                key: "a".to_owned()
            }
        ),
        other => panic!("first end: {other:?}"),
    }
    match app.wait(&second, STEP_BOUND).await {
        Ok(horsies::WaitAnswer::Completed(value)) => assert_eq!(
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
    assert_eq!(before.len(), 1, "{before:?}");
    assert!(
        matches!(&before[0], AttemptFacts::Open(open) if open.began_at.is_none()),
        "{before:?}"
    );
    let pid = hold_starts[0].pid;
    let sent = unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    assert_eq!(sent, 0, "kill the hold child {pid}");
    match app.wait(&quick, STEP_BOUND).await {
        Ok(horsies::WaitAnswer::Completed(value)) => assert_eq!(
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
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    // guarantee: R8
    assert!(
        matches!(&attempts[0], AttemptFacts::Ended(ended) if matches!(ended.end, AttemptEnd::Completed { .. })),
        "{attempts:?}"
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
        Ok(horsies::WaitAnswer::Completed(value)) => assert_eq!(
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

async fn scenario_stale_release(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "que01_stale_release")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let w1 = scenario
        .workers
        .start(
            Selection::standard(Program::QueueClaimPrefetch, mode),
            "w1",
            &[],
        )
        .expect("the first worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _w1_id = live_worker_id(&app, scenario.workers.pid(w1)).await;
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
    let hold_starts = wait_body(&url, "hold", "h", "the hold body of W1 on the only child").await;
    let quick = match app
        .send(program::quick_call(ClaimIn {
            key: "t".to_owned(),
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
        "task t claimed ahead by W1",
    )
    .await;
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Stop)
        .expect("the freeze of W1");
    let w2 = scenario
        .workers
        .start(
            Selection::standard(Program::QueueClaimOneSeat, mode),
            "w2",
            &[],
        )
        .expect("the second worker starts");
    let w2_pid = scenario.workers.pid(w2);
    let w2_id = live_worker_id(&app, w2_pid).await;
    let mut w2_pids = scenario
        .workers
        .get(w2)
        .descendants()
        .expect("children of w2");
    let _inserted = w2_pids.insert(w2_pid);
    match app.wait(&quick, RECOVERY_BOUND).await {
        Ok(horsies::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Claimed {
                key: "t".to_owned()
            }
        ),
        other => panic!("quick end: {other:?}"),
    }
    let attempts = invariants::attempts(&app, &quick).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert!(
        matches!(&attempts[0], AttemptFacts::Ended(ended)
            if matches!(ended.end, AttemptEnd::Completed { .. }) && ended.worker == w2_id),
        "{attempts:?}"
    );
    let quick_starts = invariants::ledger_starts(&url, Some("quick")).await;
    assert_eq!(quick_starts.len(), 1, "{quick_starts:?}");
    assert!(w2_pids.contains(&quick_starts[0].pid), "{quick_starts:?}");
    let pid = hold_starts[0].pid;
    let sent = unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    assert_eq!(sent, 0, "kill the hold child {pid}");
    let state_before = app.state(&quick).await.expect("state before");
    let attempts_before = invariants::attempts(&app, &quick).await;
    let effects_before = ledger::effects(&url).await.expect("effects");
    let starts_before = invariants::ledger_starts(&url, None).await;
    scenario
        .workers
        .get(w1)
        .signal_tree(Signal::Continue)
        .expect("the continuation of W1");
    let exit = wait_worker_exit(&mut scenario, w1, WORKER_STOP_BOUND).await;
    assert_exit(exit, SELF_STOPPED_BY_LIVENESS_EXIT, "W1");
    let leaked = scenario
        .workers
        .get(w1)
        .leaked_children()
        .expect("leaked children");
    assert!(leaked.is_empty(), "W1 left child processes: {leaked:?}");
    let state_after = app.state(&quick).await.expect("state after");
    assert_eq!(
        state_after, state_before,
        "the stale release changed the re-claimed row"
    );
    // guarantee: R9
    assert_eq!(
        invariants::attempts(&app, &quick).await,
        attempts_before,
        "the stale release changed its attempt"
    );
    assert_eq!(
        ledger::effects(&url).await.expect("effects"),
        effects_before,
        "the stale release applied an effect"
    );
    assert_eq!(
        invariants::ledger_starts(&url, None).await,
        starts_before,
        "the stale release started a body"
    );
    ledger::open_gate(&url, &hold_gate("h"))
        .await
        .expect("the hold gate opens");
    match app.wait(&hold, RECOVERY_BOUND).await {
        Ok(horsies::WaitAnswer::Completed(value)) => assert_eq!(
            value,
            program::Held {
                key: "h".to_owned()
            }
        ),
        other => panic!("hold end: {other:?}"),
    }
    invariants::check_effects_once(&url, &effect_set(&[("quick", &["t"]), ("hold", &["h"])])).await;
    invariants::check_body_starts(
        &url,
        &BTreeMap::from([(body_key("quick", "t"), 1), (body_key("hold", "h"), 2)]),
    )
    .await;
    assert_exit(
        scenario.workers.get(w2).terminate().expect("worker stops"),
        CLEAN_EXIT,
        "W2",
    );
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
scenario_per_mode!(
    scenario_stale_release,
    [Isolated => que_01_a_stale_release_does_not_touch_a_reclaimed_and_completed_row_isolated]
);
