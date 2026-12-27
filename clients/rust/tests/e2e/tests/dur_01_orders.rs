//! Scenario DUR-01 (durable): order fulfilment on live workers, a worker killed while one order sleeps and another
//! ships.

use chrono::Utc;
use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, DurableFunction, EndedBy, Origin, ReasonCode,
    ReplyWaitAnswer, RunEndKind, RunId, SignalDelivery, SignalOutcome, Signaled, StartOutcome,
    StepError, StepKind, StepStateCode, TaskRunOpenCode, TaskRunState, WaitError, WorkerId,
    WorkerStateCode, WorkflowRunEvent,
};
use perennial_e2e::flt_helpers::{task_status_within, worker_beat};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, open_step_of_kind, step_numbers_of_kind,
    step_record_times, suspended_in_step_of_kind, wait_for_end, wait_for_open_step,
};
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, failed_text, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::mix;
use perennial_e2e::mix::{start_run, wait_body_starts};
use perennial_e2e::mod_helpers::send_task;
use perennial_e2e::programs::orders::{
    self as program, COOL_OFF, OrderError, OrderInput, PAID_ORDER_WINDOW, PAYMENT_CONFIRMED,
    PAYMENT_WINDOW, PaymentAck, PaymentConfirmed, Shipment, ship_gate,
};
use perennial_e2e::programs::queue_claims::{self, ClaimIn, HoldIn};
use perennial_e2e::programs::signal_window::{
    self as win, AllVsSignal, ChildVsSignal, Nudge, StepVsSignal, TimerVsSignal, WindowOut, Winner,
};
use perennial_e2e::run_lock::{HeldRunLock, run_uuid, wait_for_step_at_rest};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Mode, Program, Selection};
use std::collections::BTreeMap;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

/// A ships after one `INVENTORY_BUSY`; B is rejected by the carrier; C never gets a payment; D's ship attempt is lost.
fn orders() -> Vec<(&'static str, OrderInput)> {
    let order = |order_id: &str, inventory_busy_once, carrier_rejects, payment_window| OrderInput {
        order_id: order_id.to_owned(),
        inventory_busy_once,
        carrier_rejects,
        payment_window,
    };
    vec![
        ("A", order("A", true, false, PAID_ORDER_WINDOW)),
        ("B", order("B", false, true, PAID_ORDER_WINDOW)),
        ("C", order("C", false, false, PAYMENT_WINDOW)),
        ("D", order("D", false, false, PAID_ORDER_WINDOW)),
    ]
}

// The specification of DUR-01, written out from the scenario (not read from the program under test).

fn expected_effects() -> invariants::EffectSet {
    effect_set(&[
        ("reserve", &["A", "B", "C", "D"]),
        ("release", &["B", "C", "D"]),
        ("refund", &["B", "D"]),
        ("ship", &["A"]),
    ])
}

fn expected_body_starts() -> BTreeMap<invariants::BodyKey, usize> {
    [
        (("reserve", "A"), 2),
        (("reserve", "B"), 1),
        (("reserve", "C"), 1),
        (("reserve", "D"), 1),
        (("ship", "A"), 1),
        (("ship", "B"), 1),
        (("ship", "D"), 1),
        (("release", "B"), 1),
        (("release", "C"), 1),
        (("release", "D"), 1),
        (("refund", "B"), 1),
        (("refund", "D"), 1),
    ]
    .into_iter()
    .map(|((body, key), count)| (body_key(body, key), count))
    .collect()
}

/// The task steps of each order, by position in the program: reserve, then ship, then the compensations.
fn layout(order_id: &str) -> &'static [&'static str] {
    match order_id {
        "A" => &["reserve", "ship"],
        "B" | "D" => &["reserve", "ship", "release", "refund"],
        "C" => &["reserve", "release"],
        other => panic!("the scenario has no order {other}"),
    }
}

/// Signal PaymentConfirmed once the order waits for it (so it is delivered, never buffered); give the reply handle.
async fn signal_payment(
    app: &Client,
    mode: Mode,
    run: &program::OrderRunRef,
    order_id: &str,
) -> Signaled<PaymentAck> {
    let _mode = mode;
    wait_for_open_step(
        app,
        run,
        StepKind::WaitForFirst,
        &format!("order {order_id} waiting for its payment"),
    )
    .await;
    let call = PAYMENT_CONFIRMED.with_match_key(
        PaymentConfirmed {
            payment_id: format!("pay-{order_id}"),
        },
        order_id,
    );
    match app.signal(run, call).await {
        SignalOutcome::Signaled(signaled) => signaled,
        other => panic!("signal to {order_id}: {other:?}"),
    }
}

async fn read_ack(app: &Client, handle: &Signaled<PaymentAck>, order_id: &str) -> PaymentAck {
    match app.wait_reply(handle, STEP_BOUND).await {
        Ok(ReplyWaitAnswer::Replied(ack)) => ack,
        other => panic!("order {order_id}: reply read {other:?}"),
    }
}

/// crash_traceable: the one attempt ended `AttemptLostWithWorker`, ended by recovery, on the killed worker.
fn lost_attempt_is_recovered(facts: &[AttemptFacts], worker: &WorkerId, subject: &str) {
    // guarantee: D01p
    assert_eq!(
        facts.len(),
        1,
        "{subject}: {} attempts, expected one: {facts:?}",
        facts.len()
    );
    match &facts[0] {
        AttemptFacts::Ended(ended) => {
            match &ended.end {
                AttemptEnd::EndedByEngine { code, ended_by, .. } => {
                    // guarantee: D21p
                    assert_eq!(
                        *code,
                        perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                        "{subject}: {:?}",
                        ended.end
                    );
                    // guarantee: D22p
                    assert_eq!(*ended_by, EndedBy::Recovery, "{subject}: {:?}", ended.end);
                }
                other => panic!("{subject}: {other:?}"),
            }
            // guarantee: D05p
            assert_eq!(
                &ended.worker, worker,
                "{subject}: lost on {}, the killed worker is {worker}",
                ended.worker
            );
        }
        other => panic!("{subject}: {other}"),
    }
}

/// The attempts of the task run `id` of the body `body`.
async fn attempts_of(app: &Client, body: &str, id: perennial::TaskRunId) -> Vec<AttemptFacts> {
    match body {
        "reserve" => invariants::attempts(app, &program::reserve_task_ref(id)).await,
        "ship" => invariants::attempts(app, &program::ship_task_ref(id)).await,
        "release" => invariants::attempts(app, &program::release_task_ref(id)).await,
        "refund" => invariants::attempts(app, &program::refund_task_ref(id)).await,
        other => panic!("the scenario has no task step {other}"),
    }
}

async fn task_origin(app: &Client, body: &str, id: perennial::TaskRunId, expected: &Origin) {
    match body {
        "reserve" => {
            invariants::check_task_origin(app, &program::reserve_task_ref(id), expected).await
        }
        "ship" => invariants::check_task_origin(app, &program::ship_task_ref(id), expected).await,
        "release" => {
            invariants::check_task_origin(app, &program::release_task_ref(id), expected).await
        }
        "refund" => {
            invariants::check_task_origin(app, &program::refund_task_ref(id), expected).await
        }
        other => panic!("the scenario has no task step {other}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Orders, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed_worker = live_worker_id(&app, first_pid).await;
    let mut runs: BTreeMap<&str, program::OrderRunRef> = BTreeMap::new();
    for (order_id, order) in orders() {
        let started =
            when_range_open(async || app.start(program::process_call(mode, order.clone())).await)
                .await;
        match started {
            StartOutcome::Started(started) => {
                let _previous = runs.insert(order_id, started.run);
            }
            other => panic!("the start of order {order_id}: {other:?}"),
        }
    }

    // D is paid first: its cool-off ends while A and B are paid, so the kill finds D's ship body at its gate while A and B
    // sleep.
    let mut handles: BTreeMap<&str, Signaled<PaymentAck>> = BTreeMap::new();
    let _previous = handles.insert("D", signal_payment(&app, mode, &runs["D"], "D").await);
    let d_ship_stands = async || {
        invariants::ledger_starts(&url, Some("ship"))
            .await
            .iter()
            .any(|start| start.key == "D")
            .then_some(())
    };
    wait_until(
        d_ship_stands,
        std::time::Duration::from_secs(STEP_BOUND.as_secs() + COOL_OFF.as_secs()),
        "D's ship body at its gate",
    )
    .await;
    for order_id in ["A", "B"] {
        let _previous = handles.insert(
            order_id,
            signal_payment(&app, mode, &runs[order_id], order_id).await,
        );
    }
    let cooling_off = async || {
        for order_id in ["A", "B"] {
            if !suspended_in_step_of_kind(&app, &runs[order_id], StepKind::Sleep).await {
                return None;
            }
        }
        Some(())
    };
    wait_until(cooling_off, STEP_BOUND, "A and B asleep in their cool-off").await;
    let mut killed_pids = scenario
        .workers
        .get(first)
        .descendants()
        .expect("the children of the first worker");
    killed_pids.insert(first_pid);
    let kill_time = Utc::now();
    scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let ship_starts_at_kill = invariants::ledger_starts(&url, Some("ship")).await;
    let keys: Vec<&str> = ship_starts_at_kill
        .iter()
        .map(|start| start.key.as_str())
        .collect();
    // guarantee: R14p
    assert_eq!(
        keys,
        vec!["D"],
        "only the ship body of D may have started at the kill (the cool-off of A or B ended before it): {ship_starts_at_kill:?}"
    );
    // guarantee: D24p
    assert!(
        killed_pids.contains(&ship_starts_at_kill[0].pid),
        "the ship body of D did not run in the killed worker: {ship_starts_at_kill:?}"
    );

    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_id = live_worker_id(&app, scenario.workers.pid(second)).await;
    for (order_id, _) in orders() {
        // D's gate opens too: its attempt is gone, no body starts.
        perennial_e2e::ledger::open_gate(&url, &ship_gate(order_id))
            .await
            .expect("a gate opens");
    }

    let mut ends = BTreeMap::new();
    for (order_id, run) in &runs {
        let _previous = ends.insert(*order_id, wait_for_end(&app, run, RECOVERY_BOUND).await);
    }

    // The outcomes, from the scenario's specification.
    match ends.remove("A") {
        Some(Ok(shipment)) => {
            // guarantee: D25p
            assert_eq!(
                shipment,
                Shipment {
                    order_id: "A".to_owned()
                }
            )
        }
        other => panic!("order A: {other:?}"),
    }
    match ends.remove("B") {
        Some(Err(WaitError::Failed(error))) => {
            // guarantee: D36p
            assert_eq!(
                error,
                OrderError::ShippingFailed {
                    order_id: "B".to_owned()
                }
            )
        }
        other => panic!("order B: {other:?}"),
    }
    match ends.remove("C") {
        Some(Err(WaitError::Failed(error))) => {
            // guarantee: P8-2
            assert_eq!(
                error,
                OrderError::PaymentExpired {
                    order_id: "C".to_owned()
                }
            )
        }
        other => panic!("order C: {other:?}"),
    }
    match ends.remove("D") {
        Some(Err(WaitError::NotCompleted(lost))) => match lost.reason {
            // The body returned the lost ship step (`RunStop::from(lost)`): its cause is the failed outcome of the
            // step.
            perennial::sets::DurableRunEndReason::FailedOutcomeReturned(returned) => {
                // guarantee: RR4
                assert!(
                    matches!(
                        *returned.cause,
                        perennial::ReturnedOutcome::FailedOutcome(_)
                    ),
                    "order D: {returned:?}"
                );
            }
            other => panic!("order D: {other:?}"),
        },
        other => panic!("order D: {other:?}"),
    }

    // outcome_everywhere: wait, state, history end event, the step of each run, and a fresh app.
    let expected_kinds = [
        ("A", RunEndKind::Completed),
        ("B", RunEndKind::Failed),
        ("C", RunEndKind::Failed),
        ("D", RunEndKind::Failed),
    ];
    let mut texts: BTreeMap<&str, String> = BTreeMap::new();
    let _previous = texts.insert(
        "A",
        completed_text(&Shipment {
            order_id: "A".to_owned(),
        }),
    );
    let _previous = texts.insert(
        "B",
        failed_text(&OrderError::ShippingFailed {
            order_id: "B".to_owned(),
        }),
    );
    let _previous = texts.insert(
        "C",
        failed_text(&OrderError::PaymentExpired {
            order_id: "C".to_owned(),
        }),
    );
    let _previous = texts.insert("D", invariants::read_text(&app, &runs["D"]).await);
    for (order_id, kind) in expected_kinds {
        invariants::check_workflow_end(&app, &runs[order_id], kind, &texts[order_id]).await;
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    for (order_id, text) in &texts {
        assert_eq!(
            &invariants::read_text(&fresh, &runs[order_id]).await,
            text,
            "order {order_id}: a fresh app read another outcome"
        );
    }
    fresh.close().await;

    // The step runs of each order, by position in the program: reserve, then ship, then the compensations.
    let mut task_steps: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
    for (order_id, run) in &runs {
        let _previous = task_steps.insert(
            *order_id,
            step_numbers_of_kind(&app, run, StepKind::Task).await,
        );
    }
    let counts: Vec<usize> = ["A", "B", "C", "D"]
        .iter()
        .map(|order_id| task_steps[order_id].len())
        .collect();
    assert_eq!(counts, vec![2, 4, 2, 4], "{task_steps:?}"); // A: reserve, ship; B: + release, refund
    let mut task_runs: BTreeMap<(&str, &str), perennial::TaskRunId> = BTreeMap::new();
    let mut attempts: Vec<AttemptsOfBody> = Vec::new();
    for (order_id, steps) in &task_steps {
        assert_eq!(steps.len(), layout(order_id).len(), "{order_id}: {steps:?}");
        for (number, body) in steps.iter().zip(layout(order_id)) {
            let made =
                invariants::step_run_id(&app, &runs[order_id], StepAddress::Number(*number)).await;
            let made = match made {
                Some(made) => made,
                None => panic!("{order_id} step {number} ({body}) made no run"),
            };
            let id = task_id(made, &format!("{order_id} step {number}"));
            attempts.push(AttemptsOfBody {
                label: body_key(body, order_id),
                attempts: attempts_of(&app, body, id.clone()).await,
            });
            let _previous = task_runs.insert((*body, *order_id), id);
        }
    }

    // effects_once, bodies_bounded, history_matches_effects, no_overlap.
    invariants::check_effects_once(&url, &expected_effects()).await;
    invariants::check_body_starts(&url, &expected_body_starts()).await;
    check_attempts_match_ledger(&url, &attempts, &[]).await;
    let reserve_attempts: BTreeMap<String, Vec<AttemptFacts>> = attempts
        .iter()
        .filter(|run| run.label.0 == "reserve")
        .map(|run| (run.label.1.clone(), run.attempts.clone()))
        .collect();
    let ship_attempts: BTreeMap<String, Vec<AttemptFacts>> = attempts
        .iter()
        .filter(|run| run.label.0 == "ship")
        .map(|run| (run.label.1.clone(), run.attempts.clone()))
        .collect();
    invariants::check_tokens_grow_with_keys(&url, "reserve", &[], &reserve_attempts).await;
    invariants::check_tokens_grow_with_keys(&url, "ship", &[], &ship_attempts).await;

    // crash_traceable: D's ship attempt; no wake-up end names another worker than the killed one.
    let ship_d = attempts_of(&app, "ship", task_runs[&("ship", "D")].clone()).await;
    lost_attempt_is_recovered(&ship_d, &killed_worker, "ship D");
    let ship_step = app
        .step(&runs["D"], task_steps["D"][1], program::ship_definition())
        .await
        .expect("the ship step of D");
    match &ship_step.outcome {
        Some(Err(StepError::NotCompleted(cause))) => {
            assert_eq!(
                perennial::Reason::code(&cause.reason),
                ReasonCode::AttemptLostWithWorker,
                "{cause:?}"
            );
        }
        other => panic!("the outcome of the ship step of D: {other:?}"),
    }
    for run in runs.values() {
        invariants::check_lost_wake_ups_with(
            &app,
            run,
            &killed_worker,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
    }

    // A: reserve attempt 1 ended by the declared error INVENTORY_BUSY, attempt 2 completed.
    let reserve_a = attempts_of(&app, "reserve", task_runs[&("reserve", "A")].clone()).await;
    assert_eq!(reserve_a.len(), 2, "{reserve_a:?}");
    match (&reserve_a[0], &reserve_a[1]) {
        (AttemptFacts::Ended(first_attempt), AttemptFacts::Ended(second_attempt)) => {
            match &first_attempt.end {
                AttemptEnd::Failed { error, .. } => {
                    assert_eq!(error.code, "INVENTORY_BUSY", "{first_attempt:?}")
                }
                other => panic!("the first reserve attempt of A: {other:?}"),
            }
            assert!(
                matches!(second_attempt.end, AttemptEnd::Completed { .. }),
                "{second_attempt:?}"
            );
        }
        other => panic!("the reserve attempts of A: {other:?}"),
    }

    // A: the cool-off is one SLEEP step that ran at least COOL_OFF, and it ended after the recovery of the worker.
    let records = step_record_times(&app, &runs["A"], StepKind::Sleep).await;
    let started_at: Vec<_> = records
        .iter()
        .filter(|(_, state)| *state == StepStateCode::Started)
        .map(|(at, _)| *at)
        .collect();
    let succeeded_at: Vec<_> = records
        .iter()
        .filter(|(_, state)| *state == StepStateCode::Succeeded)
        .map(|(at, _)| *at)
        .collect();
    assert!(
        started_at.len() == 1 && succeeded_at.len() == 1,
        "{records:?}"
    );
    let slept = succeeded_at[0] - started_at[0];
    let cool_off = chrono::Duration::from_std(COOL_OFF).expect("the cool-off fits");
    assert!(
        slept >= cool_off,
        "A slept {slept}, the cool-off is {COOL_OFF:?}"
    );
    assert!(
        succeeded_at[0] >= kill_time,
        "{:?} {kill_time}",
        succeeded_at[0]
    );
    assert!(!open_step_of_kind(&app, &runs["A"], StepKind::Sleep).await);

    // signals_once, and the reply of each paid order (the ack carries a time between the signal and the end).
    for order_id in ["A", "B", "D"] {
        invariants::check_signals_once(
            &app,
            &runs[order_id],
            &[(
                SignalDelivery::Delivered,
                invariants::SignalResolution::Consumed,
            )],
        )
        .await;
        let ack = read_ack(&app, &handles[order_id], order_id).await;
        let events = invariants::history(&app, &runs[order_id]).await;
        let accepted_at = events
            .iter()
            .find(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
            .map(|row| row.at);
        let ended_at = events
            .iter()
            .find(|row| matches!(row.event, WorkflowRunEvent::Ended { .. }))
            .map(|row| row.at);
        match (accepted_at, ended_at) {
            (Some(accepted_at), Some(ended_at)) => {
                assert!(
                    accepted_at <= ack.recorded_at && ack.recorded_at <= ended_at,
                    "{order_id}: {accepted_at} {ack:?} {ended_at}"
                );
            }
            other => {
                panic!("{order_id}: the history holds no accepted signal or no end: {other:?}")
            }
        }
        let consumed = events
            .iter()
            .filter(|row| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
            .count();
        assert_eq!(consumed, 1, "{order_id}: {consumed} consumed signals");
        let unconsumed = events
            .iter()
            .filter(|row| matches!(row.event, WorkflowRunEvent::SignalNotConsumedAtEnd { .. }))
            .count();
        assert_eq!(
            unconsumed, 0,
            "{order_id}: {unconsumed} signals not consumed at the end"
        );
    }
    invariants::check_signals_once(&app, &runs["C"], &[]).await;

    // lineage and no_stuck_run.
    for run in runs.values() {
        invariants::check_origin(&app, run, &Origin::SentByCaller).await;
    }
    for ((body, order_id), id) in &task_runs {
        let position = layout(order_id)
            .iter()
            .position(|name| name == body)
            .expect("the body is in the layout");
        let number = task_steps[order_id][position];
        let origin = Origin::SentByRun {
            run_id: RunId::Workflow(runs[order_id].id().clone()),
            step: Some(number),
        };
        task_origin(&app, body, id.clone(), &origin).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => dur_01_orders_pay_cool_off_and_ship_through_a_kill_with_compensation_isolated,
        SharedAsync => dur_01_orders_pay_cool_off_and_ship_through_a_kill_with_compensation_shared_async,
        SharedThread => dur_01_orders_pay_cool_off_and_ship_through_a_kill_with_compensation_shared_thread,
    ]
);

type WindowRef = perennial::DurableRunRef<win::Label, WindowOut, perennial::NoError>;

/// The time of the wait of the tie. The test takes the lock of the run before it passes, and reads that it did. Measured
/// in the Python client with three test files at a time: the test has the lock 2.8 s before it.
const TIE_TIMEOUT_MS: u64 = 3_000;

/// The positions in the history of `run` of the end of its first wait of `kind` and of its one consumed signal.
async fn end_of_wait_and_consumed_signal(
    app: &Client,
    run: &WindowRef,
    kind: StepKind,
) -> (usize, usize) {
    let events = invariants::history(app, run).await;
    let ended = events.iter().position(|row| {
        matches!(
            row.event,
            WorkflowRunEvent::StepRecorded {
                kind: recorded,
                state: StepStateCode::Succeeded,
                ..
            } if recorded == kind
        )
    });
    let consumed: Vec<usize> = events
        .iter()
        .enumerate()
        .filter(|(_, row)| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
        .map(|(index, _)| index)
        .collect();
    match (ended, consumed.as_slice()) {
        (Some(ended), [consumed]) => (ended, *consumed),
        other => panic!("the end of the wait and one consumed signal: {other:?}"),
    }
}

fn nudge(value: &str) -> perennial::SignalCall<Nudge, std::convert::Infallible> {
    win::NUDGE.with(Nudge {
        value: value.to_owned(),
    })
}

fn is_buffered<R>(answer: &SignalOutcome<R>) -> bool {
    matches!(answer, SignalOutcome::Signaled(sent) if sent.delivery == SignalDelivery::Buffered)
}

/// Starts the scenario `name` with one worker of the window program.
async fn window_scenario(name: &str) -> (Scenario, Client) {
    let mut scenario = Scenario::start(WORKER, name)
        .await
        .expect("the scenario starts");
    let selection = Selection::standard(Program::SignalWindow, Mode::SharedAsync);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(win::definitions(), &scenario.url).expect("the app");
    let _worker = live_worker_id(&app, pid).await;
    (scenario, app)
}

/// The end of the last member of the wait of `run` stands at the lock of the run, and then a signal; both pass before
/// the next wake-up, which finds them together. The member end wins the wait, and the signal stays in the buffer: the
/// next wait takes it.
async fn check_a_member_end_wins(
    app: &Client,
    url: &str,
    label: &str,
    run: WindowRef,
    kind: StepKind,
) {
    // The begin of the member needs the lock too: it has passed when the body stands at its gate.
    let _standing = wait_body_starts(url, win::STAGE, label, 1).await;
    wait_for_step_at_rest(app, &run, kind, &format!("{label}: the open wait")).await;
    let lock = HeldRunLock::take(url, &run).await;
    ledger::open_gate(url, &win::gate_name(label))
        .await
        .expect("open the gate of the member");
    lock.wait_for_waiters(1, &format!("{label}: the end of the member"))
        .await;
    let sent = lock
        .free_behind(
            app.signal(&run, nudge(label)),
            &format!("{label}: the signal behind it"),
        )
        .await;
    // guarantee: R14p
    // guarantee: D24p
    assert!(is_buffered(&sent), "{label}: {sent:?}");
    let end = wait_for_end(app, &run, STEP_BOUND).await;
    let expected = WindowOut {
        winner: Winner::Member,
        first_nudge: None,
        second_nudge: Some(label.to_owned()),
    };
    // guarantee: R14p
    // guarantee: D24p
    assert!(
        matches!(&end, Ok(out) if *out == expected),
        "{label}: {end:?}"
    );
    let (ended, consumed) = end_of_wait_and_consumed_signal(app, &run, kind).await;
    // guarantee: D24p
    assert!(
        ended < consumed,
        "{label}: the signal was consumed at {consumed}, the wait ended at {ended}"
    );
    let taken = [(
        SignalDelivery::Buffered,
        invariants::SignalResolution::Consumed,
    )];
    invariants::check_signals_once(app, &run, &taken).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_01_a_member_end_wins_over_a_signal_in_the_same_window() {
    let (scenario, app) = window_scenario("dur01_window").await;
    let url = scenario.url.clone();
    let label = |text: &str| win::Label {
        label: text.to_owned(),
    };
    let run = start_run(&app, || ChildVsSignal::call(label("child"))).await;
    check_a_member_end_wins(&app, &url, "child", run, StepKind::WaitForFirst).await;
    let run = start_run(&app, || StepVsSignal::call(label("step"))).await;
    check_a_member_end_wins(&app, &url, "step", run, StepKind::WaitForFirst).await;
    let run = start_run(&app, || AllVsSignal::call(label("all"))).await;
    check_a_member_end_wins(&app, &url, "all", run, StepKind::WaitForAll).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The time of a wait passes, and its wake-up stands at the lock of the run; two signals stand behind it. The signals
/// pass before the wake-up answers the wait. The timer wins the wait and the first signal stays in the buffer; the
/// buffer of one is full, so the second signal is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_01_a_timer_wins_a_tie_with_a_signal() {
    let (scenario, app) = window_scenario("dur01_tie").await;
    let url = scenario.url.clone();
    let run = start_run(&app, || {
        TimerVsSignal::call(win::TimerIn {
            label: "tie".to_owned(),
            timeout_ms: TIE_TIMEOUT_MS,
        })
    })
    .await;
    wait_for_step_at_rest(
        &app,
        &run,
        StepKind::WaitForFirst,
        "the open wait with a time",
    )
    .await;
    let due: chrono::DateTime<Utc> = ledger::connect(&url)
        .await
        .expect("a session for the wait step")
        .query_one(
            "SELECT due_at FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 AND kind = 13",
            &[&run_uuid(&run)],
        )
        .await
        .expect("the time of the wait")
        .get(0);
    let lock = HeldRunLock::take(&url, &run).await;
    assert!(
        database_time(&app).await < due,
        "the test held the lock after the time of the wait {due}"
    );
    lock.wait_for_waiters(1, "the wake-up at the time of the wait")
        .await;
    assert!(
        database_time(&app).await >= due,
        "a wake-up stood at the lock before the time of the wait {due}"
    );
    let (buffered, refused) = lock
        .free_behind_both(
            app.signal(&run, nudge("first")),
            app.signal(&run, nudge("second")),
        )
        .await;
    // guarantee: D24p
    assert!(is_buffered(&buffered), "{buffered:?}");
    // guarantee: D24p
    assert!(
        matches!(
            &refused,
            SignalOutcome::NotSignaled(perennial::sets::SignalReason::SignalBufferFull(_))
        ),
        "the full buffer took a second signal: {refused:?}"
    );
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    // guarantee: D24p
    assert!(
        matches!(&end, Ok(out) if out.winner == Winner::Timer),
        "{end:?}"
    );
    invariants::check_signals_once(
        &app,
        &run,
        &[(
            SignalDelivery::Buffered,
            invariants::SignalResolution::NotConsumedAtEnd,
        )],
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_01_a_queued_step_that_a_killed_worker_claimed_and_never_began_waits_again_and_runs_once()
 {
    let mut scenario = Scenario::start(WORKER, "dur01_claimed_step")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(queue_claims::definitions(), &url).expect("the producer");
    let holder = scenario
        .workers
        .start(
            Selection::standard(Program::QueueClaimPrefetchLongLease, Mode::Isolated),
            "holder",
            &[],
        )
        .expect("the holder starts");
    let holder_id = live_worker_id(&app, scenario.workers.pid(holder)).await;
    let _hold = send_task(&app, || {
        queue_claims::hold_call(HoldIn {
            key: "h".to_owned(),
        })
    })
    .await;
    let _held = mix::wait_body_starts(&url, "hold", "h", 1).await;
    let quick = || ClaimIn {
        key: "q".to_owned(),
    };
    let run = mix::start_run(&app, || queue_claims::run_quick_call(quick())).await;
    let step = queue_claims::quick_ref(mix::task_step_run_id(&app, &run, 1).await);
    let status = task_status_within(&app, &step, TaskRunOpenCode::Claimed, STEP_BOUND).await;
    assert!(
        matches!(&status, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Claimed),
        "{status}"
    );
    let claimed = invariants::attempts(&app, &step).await;
    assert!(
        matches!(claimed.as_slice(), [AttemptFacts::Open(open)] if open.began_at.is_none()),
        "{claimed:?}"
    );

    // The peer recovers the work of the killed worker and takes none of it, so the step keeps the state that the recovery
    // gives it.
    let peer = scenario
        .workers
        .start(
            Selection::standard(Program::QueueClaimPeer, Mode::Isolated),
            "peer",
            &[],
        )
        .expect("the peer starts");
    let _peer_id = live_worker_id(&app, scenario.workers.pid(peer)).await;
    let _exit = scenario
        .workers
        .get(holder)
        .kill_parent()
        .expect("the kill of the holder");
    let status = task_status_within(&app, &step, TaskRunOpenCode::Waiting, STEP_BOUND).await;
    // guarantee: D05p
    assert!(
        matches!(&status, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Waiting),
        "{status}"
    );
    assert_eq!(
        worker_beat(&app, &holder_id).await.state,
        WorkerStateCode::DeclaredDead
    );
    let after_kill = invariants::attempts(&app, &step).await;
    // guarantee: D05p
    assert!(
        after_kill.is_empty(),
        "the claim of the killed worker is read as an attempt of the step: {after_kill:?}"
    );

    let last = scenario
        .workers
        .start(
            Selection::standard(Program::QueueClaimOneSeat, Mode::Isolated),
            "last",
            &[],
        )
        .expect("the last worker starts");
    let last_id = live_worker_id(&app, scenario.workers.pid(last)).await;
    ledger::open_gate(&url, &queue_claims::hold_gate("h"))
        .await
        .expect("the hold gate opens");
    let end = match wait_for_end(&app, &run, RECOVERY_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the run of the step did not complete: {failure}"),
    };
    let expected = queue_claims::Claimed {
        key: "q".to_owned(),
    };
    assert_eq!(end, expected, "the value of the step");
    let expected_text = completed_text(&expected);
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &expected_text).await;
    let attempts = invariants::attempts(&app, &step).await;
    let ended = match attempts.as_slice() {
        [AttemptFacts::Ended(ended)] => ended,
        other => panic!("the attempts of the step: {other:?}"),
    };
    // guarantee: D05p
    assert_eq!(ended.number, 1, "{ended:?}");
    assert!(
        matches!(ended.end, AttemptEnd::Completed { .. }),
        "{ended:?}"
    );
    assert_eq!(ended.worker, last_id, "{ended:?}");
    let starts: Vec<(String, u32)> = invariants::ledger_starts(&url, Some("quick"))
        .await
        .into_iter()
        .map(|start| (start.key, start.attempt))
        .collect();
    assert_eq!(starts, [("q".to_owned(), 1)]);
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_01_an_err_return_stops_the_open_steps_before_the_run_fails() {
    use perennial::sets::{TaskRunEndCancel, TaskRunEndReason};
    use perennial_e2e::ledger;
    use perennial_e2e::programs::orders::OrderKey;

    let mut scenario = Scenario::start(WORKER, "dur01_err_stops_open")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::Orders, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(Mode::SharedAsync), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = match when_range_open(async || {
        app.start(program::err_after_start_call(
            Mode::SharedAsync,
            OrderKey {
                order_id: "E1".to_owned(),
            },
        ))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start err_after_start: {other:?}"),
    };
    wait_until(
        async || {
            invariants::ledger_starts(&url, Some("open_step"))
                .await
                .iter()
                .any(|start| start.key == "E1")
                .then_some(())
        },
        STEP_BOUND,
        "open_step standing at its gate",
    )
    .await;
    match app
        .signal(
            &run,
            PAYMENT_CONFIRMED.with_match_key(
                PaymentConfirmed {
                    payment_id: "pay-E1".to_owned(),
                },
                "E1",
            ),
        )
        .await
    {
        SignalOutcome::Signaled(_) => {}
        other => panic!("signal E1: {other:?}"),
    }
    match wait_for_end(&app, &run, STEP_BOUND).await {
        Err(WaitError::Failed(OrderError::ShippingFailed { order_id })) => {
            // guarantee: D36p
            assert_eq!(order_id, "E1")
        }
        other => panic!("err_after_start end: {other:?}"),
    }
    let step_id = invariants::step_run_id(&app, &run, StepAddress::Number(1))
        .await
        .expect("open_step run id");
    let step_ref = program::open_step_ref(task_id(step_id, "open_step"));
    match app.wait(&step_ref, STEP_BOUND).await {
        Err(WaitError::NotCompleted(not_completed)) => match &not_completed.reason {
            TaskRunEndReason::Cancelled(cancelled) => {
                // guarantee: D36p
                assert_eq!(
                    cancelled.code,
                    TaskRunEndCancel::CancelledByWorkflowEnding,
                    "{cancelled:?}"
                );
            }
            other => panic!("open_step reason: {other:?}"),
        },
        other => panic!("open_step end: {other:?}"),
    }
    let effects: Vec<(String, String)> = ledger::effects(&url)
        .await
        .expect("effects")
        .into_iter()
        .map(|row| (row.effect, row.key))
        .collect();
    assert!(
        !effects.iter().any(|(e, k)| e == "open_step" && k == "E1"),
        "{effects:?}"
    );
    assert!(
        effects
            .iter()
            .any(|(e, k)| e == "open_step_stop" && k == "E1:WORKFLOW_RUN_ENDING"),
        "{effects:?}"
    );
    let run_events = invariants::history(&app, &run).await;
    let run_ended_at = run_events
        .iter()
        .find_map(|row| match &row.event {
            WorkflowRunEvent::Ended { .. } => Some(row.at),
            _ => None,
        })
        .expect("WorkflowRunEndedEvent");
    let step_attempts = invariants::attempts(&app, &step_ref).await;
    assert_eq!(step_attempts.len(), 1, "{step_attempts:?}");
    match &step_attempts[0] {
        AttemptFacts::Ended(ended) => {
            // guarantee: D36p
            assert!(
                invariants::attempt_end_time(&ended.end) <= run_ended_at,
                "{:?} > {run_ended_at:?}",
                ended.end
            );
        }
        other => panic!("open_step attempt: {other:?}"),
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
