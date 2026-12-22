//! Scenario DUR-01 (durable): order fulfilment on live workers, a worker killed while one order sleeps and another
//! ships.

use std::collections::BTreeMap;

use chrono::Utc;
use horsies::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, EndedBy, Origin, ReasonCode, ReplyWaitAnswer,
    RunEndKind, RunId, SignalDelivery, SignalOutcome, Signaled, StartOutcome, StepError, StepKind,
    StepStateCode, WaitError, WorkerId, WorkflowRunEvent,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, open_step_of_kind, step_numbers_of_kind,
    step_record_times, suspended_in_step_of_kind, wait_for_end, wait_for_open_step,
};
use horsies_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, failed_text, task_id,
};
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::programs::orders::{
    self as program, COOL_OFF, OrderError, OrderInput, PAID_ORDER_WINDOW, PAYMENT_CONFIRMED,
    PAYMENT_WINDOW, PaymentAck, PaymentConfirmed, Shipment, ship_gate,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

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
    let call = PAYMENT_CONFIRMED
        .with(PaymentConfirmed {
            payment_id: format!("pay-{order_id}"),
        })
        .match_key(order_id);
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
                AttemptEnd::EndedByHorsies { code, ended_by, .. } => {
                    // guarantee: D21p
                    assert_eq!(
                        *code,
                        horsies::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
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
async fn attempts_of(app: &Client, body: &str, id: horsies::TaskRunId) -> Vec<AttemptFacts> {
    match body {
        "reserve" => invariants::attempts(app, &program::reserve_task_ref(id)).await,
        "ship" => invariants::attempts(app, &program::ship_task_ref(id)).await,
        "release" => invariants::attempts(app, &program::release_task_ref(id)).await,
        "refund" => invariants::attempts(app, &program::refund_task_ref(id)).await,
        other => panic!("the scenario has no task step {other}"),
    }
}

async fn task_origin(app: &Client, body: &str, id: horsies::TaskRunId, expected: &Origin) {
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
        horsies_e2e::ledger::open_gate(&url, &ship_gate(order_id))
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
            horsies::DurableRunEndReason::FailedOutcomeReturned(returned) => {
                // guarantee: RR4
                assert!(
                    matches!(returned.cause, horsies::ReturnedOutcome::FailedOutcome(_)),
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
    let mut task_runs: BTreeMap<(&str, &str), horsies::TaskRunId> = BTreeMap::new();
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
                horsies::Reason::code(&cause.reason),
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
            run: RunId::Workflow(runs[order_id].id().clone()),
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
