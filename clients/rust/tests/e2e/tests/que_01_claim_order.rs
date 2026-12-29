//! Scenario QUE-01, the claim order of one queue: the due time and then the id decide between runs of one priority, a
//! retry waits at its new due time, and the options of a step call decide although its input has fields of the same names.

use std::fmt::Debug;
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    Client, NoError, PerennialError, Reason, RunEndKind, RunRef, SendOutcome, TaskRunRef,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::invariants::{self, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix;
use perennial_e2e::mod_helpers::{send_task, wait_completed};
use perennial_e2e::programs::claim_order::{
    self as program, NamedLikeOptions, OPTION_PRIORITY, OPTION_START_BY, OrderIn, Ordered,
    RETRY_GATE, hold_gate,
};
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::waiting_entry::{task_run_uuid, waiting_due_at};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

/// The key of the `hold` run that has the one task seat while the other runs wait.
const SEAT: &str = "seat";

/// From the read of the database clock to the first due time. The five sends take 0.3 s (Python client, 16 cores,
/// three test processes at once).
const FIRST_DUE_AFTER: Duration = Duration::from_secs(2);

type OrderedRef = TaskRunRef<OrderIn, Ordered, NoError>;

/// A scenario with one live worker, which has one task seat, and the producer of the scenario.
async fn started(label: &str) -> (Scenario, Client) {
    let mut scenario = Scenario::start(WORKER, label)
        .await
        .expect("the scenario starts");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::ClaimOrder, Mode::Isolated),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &scenario.url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    (scenario, app)
}

/// Send the `hold` run and wait until its body has the one task seat.
async fn take_the_seat(app: &Client, url: &str) {
    let _seat = send_task(app, || program::hold_call(SEAT)).await;
    let _starts = mix::wait_body_starts(url, "hold", SEAT, 1).await;
}

async fn open_gate(url: &str, gate: &str) {
    ledger::open_gate(url, gate).await.expect("the gate opens");
}

/// Wait until the database clock is past `moment`.
async fn wait_past(app: &Client, moment: DateTime<Utc>, what: &str) {
    wait_until(
        async || (database_time(app).await > moment).then_some(()),
        STEP_BOUND,
        what,
    )
    .await;
}

async fn check_completed<R>(app: &Client, run: &R, key: &str)
where
    R: RunRef<Output = Ordered>,
    R::Error: PerennialError + Debug,
    R::EndReason: Reason,
{
    let done = wait_completed(app, run, STEP_BOUND).await;
    assert_eq!(done.key, key);
}

/// The key and the attempt of each body start on the one task seat, in the order of the claims.
async fn claim_order(url: &str) -> Vec<(String, u32)> {
    invariants::ledger_starts(url, Some("ordered"))
        .await
        .into_iter()
        .map(|start| (start.key, start.attempt))
        .collect()
}

fn order_of(claims: &[(&str, u32)]) -> Vec<(String, u32)> {
    claims
        .iter()
        .map(|(key, attempt)| ((*key).to_owned(), *attempt))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_runs_of_one_priority_are_claimed_by_due_time_and_then_by_id() {
    let (scenario, app) = started("que01_due_times").await;
    let url = scenario.url.clone();
    take_the_seat(&app, &url).await;
    let earlier = database_time(&app).await + FIRST_DUE_AFTER;
    let later = earlier + Duration::from_secs(1);
    // The runs that are sent first have the lower ids and the later due time: an order by id alone puts them first.
    let due_of = [
        ("late-1", later),
        ("late-2", later),
        ("early-1", earlier),
        ("early-2", earlier),
        ("early-3", earlier),
    ];
    let mut runs: Vec<(&str, DateTime<Utc>, OrderedRef)> = Vec::new();
    for (key, due) in due_of {
        match app.send(program::ordered_call(key).delay(due)).await {
            SendOutcome::Sent(sent) => runs.push((key, due, sent.run)),
            other => panic!("send {key}: {other:?}"),
        }
    }
    let ids: Vec<uuid::Uuid> = runs
        .iter()
        .map(|(_, _, run)| task_run_uuid(run.id()))
        .collect();
    assert!(ids.is_sorted(), "the ids do not follow the sends: {ids:?}");
    wait_past(&app, later, "every due time passed").await;
    for (key, due, run) in &runs {
        assert_eq!(waiting_due_at(&url, run.id(), 1).await, *due, "{key}");
    }
    open_gate(&url, &hold_gate(SEAT)).await;
    for (key, _, run) in &runs {
        check_completed(&app, run, key).await;
    }
    // guarantee: C2
    assert_eq!(
        claim_order(&url).await,
        order_of(&[
            ("early-1", 1),
            ("early-2", 1),
            ("early-3", 1),
            ("late-1", 1),
            ("late-2", 1),
        ])
    );
    let keys = ["late-1", "late-2", "early-1", "early-2", "early-3"];
    invariants::check_effects_once(&url, &effect_set(&[("hold", &[SEAT]), ("ordered", &keys)]))
        .await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_retry_is_claimed_between_the_runs_sent_before_and_after_its_new_due_time() {
    let (scenario, app) = started("que01_retry_due").await;
    let url = scenario.url.clone();
    let retried = send_task(&app, || program::ordered_retry_call("retried")).await;
    let _starts = mix::wait_body_starts(&url, "ordered", "retried", 1).await;
    let seat = send_task(&app, || program::hold_call(SEAT)).await;
    let before = send_task(&app, || program::ordered_call("before")).await;
    let before_due = waiting_due_at(&url, before.id(), 1).await;
    assert!(waiting_due_at(&url, seat.id(), 1).await < before_due);
    // The first attempt fails; `hold` takes the seat, so the retry and the others wait past the new due time.
    open_gate(&url, RETRY_GATE).await;
    let _starts = mix::wait_body_starts(&url, "hold", SEAT, 1).await;
    let retry_due = waiting_due_at(&url, retried.id(), 2).await;
    wait_past(&app, retry_due, "the due time of the retry passed").await;
    let after = send_task(&app, || program::ordered_call("after")).await;
    let after_due = waiting_due_at(&url, after.id(), 1).await;
    assert_eq!(waiting_due_at(&url, retried.id(), 2).await, retry_due);
    assert_eq!(waiting_due_at(&url, before.id(), 1).await, before_due);
    assert!(
        before_due < retry_due && retry_due < after_due,
        "{before_due}, {retry_due}, {after_due}"
    );
    open_gate(&url, &hold_gate(SEAT)).await;
    check_completed(&app, &before, "before").await;
    check_completed(&app, &retried, "retried").await;
    check_completed(&app, &after, "after").await;
    // guarantee: R5
    assert_eq!(
        claim_order(&url).await,
        order_of(&[("retried", 1), ("before", 1), ("retried", 2), ("after", 1)])
    );
    let keys = ["retried", "before", "after"];
    invariants::check_effects_once(&url, &effect_set(&[("hold", &[SEAT]), ("ordered", &keys)]))
        .await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_the_options_of_a_step_call_apply_beside_input_fields_of_the_same_names() {
    let (scenario, app) = started("que01_step_options").await;
    let url = scenario.url.clone();
    let value = NamedLikeOptions {
        key: "named".to_owned(),
        priority: 99,
        start_by: "the start_by field".to_owned(),
        end_hooks: "the end_hooks field".to_owned(),
    };
    take_the_seat(&app, &url).await;
    let sibling = send_task(&app, || program::ordered_call("sibling")).await;
    let run = mix::start_run(&app, || program::call_with_options_call(value.clone())).await;
    let step = program::named_like_options_ref(mix::task_step_run_id(&app, &run, 1).await);
    let sibling_due = waiting_due_at(&url, sibling.id(), 1).await;
    assert!(sibling_due < waiting_due_at(&url, step.id(), 1).await);
    let state = app.state(&step).await.expect("the state of the step");
    // guarantee: D12p
    assert_eq!(
        state.priority, OPTION_PRIORITY,
        "the step has priority {}, not its option",
        state.priority
    );
    // guarantee: D12p
    assert_eq!(
        state.start_by,
        Some(state.due_at + OPTION_START_BY),
        "the step has another start bound: {state:?}"
    );
    open_gate(&url, &hold_gate(SEAT)).await;
    let echoed = wait_completed(&app, &run, STEP_BOUND).await;
    // guarantee: D12p
    assert_eq!(echoed, value, "the step got another input");
    check_completed(&app, &sibling, "sibling").await;
    // guarantee: D12p
    assert_eq!(
        claim_order(&url).await,
        order_of(&[("named", 1), ("sibling", 1)]),
        "the priority option did not decide the claim"
    );
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &completed_text(&value))
        .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
