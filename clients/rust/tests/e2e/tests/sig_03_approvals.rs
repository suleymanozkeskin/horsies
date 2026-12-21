//! Scenario SIG-03: signal-wait nodes take buffered signals by match key and time out.

use horsies::{
    CommandOutcome, RunEndKind, RunningSteps, SignalDelivery, SignalOutcome, SignalReason,
    StepFacts, StepStateCode, WaitError, WorkflowRunEvent,
};
use horsies_e2e::harness::{Scenario, producer, wait_for_workers};
use horsies_e2e::helpers::{wait_body_keys, wait_for_end};
use horsies_e2e::invariants::{self, body_key, completed_text, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::mix;
use horsies_e2e::programs::approvals::{
    self as program, COOL_OFF, Expense, FINANCE_APPROVAL, FinanceApproval, MANAGER_APPROVAL,
    ManagerApproval, Payment,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const FIRST_EXPENSE: &str = "E1";
const SECOND_EXPENSE: &str = "E2";
const EB: &str = "EB";

async fn node_facts(app: &horsies::Client, run: &program::ExpenseRef, node: &str) -> StepFacts {
    let facts: Vec<StepFacts> = invariants::steps(app, run)
        .await
        .into_iter()
        .filter(|step| step.node() == Some(node))
        .collect();
    // guarantee: G03p
    assert_eq!(facts.len(), 1, "{node}: {facts:?}");
    facts.into_iter().next().expect("one node fact")
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "sig03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Approvals, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = horsies_e2e::harness::live_worker_id(&app, pid).await;
    wait_for_workers(&app, 1).await;
    let run = mix::start_run(&app, || {
        program::expense_call(
            mode,
            Expense {
                expense_id: FIRST_EXPENSE.to_owned(),
            },
        )
    })
    .await;
    wait_body_keys(&url, "submit", &[FIRST_EXPENSE], 1).await;

    // 1. Signals before the manager node is ready are buffered; the same dedup key is a duplicate; a signal of
    // another match key stays in the buffer.
    let approval = ManagerApproval {
        approver: "manager-a".to_owned(),
    };
    let sent = app
        .signal(
            &run,
            MANAGER_APPROVAL
                .with(approval.clone())
                .match_key(FIRST_EXPENSE)
                .dedup_key("m1"),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(signaled) => {
            // guarantee: G05p
            assert_eq!(signaled.delivery, SignalDelivery::Buffered)
        }
        other => panic!("first manager approval: {other:?}"),
    }
    let again = app
        .signal(
            &run,
            MANAGER_APPROVAL
                .with(approval)
                .match_key(FIRST_EXPENSE)
                .dedup_key("m1"),
        )
        .await;
    match again {
        SignalOutcome::Signaled(signaled) => {
            // guarantee: G01p
            assert_eq!(signaled.delivery, SignalDelivery::Duplicate)
        }
        other => panic!("duplicate manager approval: {other:?}"),
    }
    let other = app
        .signal(
            &run,
            MANAGER_APPROVAL
                .with(ManagerApproval {
                    approver: "manager-b".to_owned(),
                })
                .match_key(SECOND_EXPENSE),
        )
        .await;
    match other {
        SignalOutcome::Signaled(signaled) => {
            // guarantee: G02p
            assert_eq!(signaled.delivery, SignalDelivery::Buffered)
        }
        other => panic!("other-key manager approval: {other:?}"),
    }

    // 2. A second run: the finance buffer of one holds one signal; the second is refused.
    let second = mix::start_run(&app, || {
        program::expense_call(
            mode,
            Expense {
                expense_id: EB.to_owned(),
            },
        )
    })
    .await;
    wait_body_keys(&url, "submit", &[EB], 1).await;
    let first_finance = app
        .signal(
            &second,
            FINANCE_APPROVAL.with(FinanceApproval {
                approver: "finance-a".to_owned(),
            }),
        )
        .await;
    match first_finance {
        SignalOutcome::Signaled(signaled) => {
            // guarantee: R14p
            assert_eq!(signaled.delivery, SignalDelivery::Buffered)
        }
        other => panic!("first finance approval: {other:?}"),
    }
    let full = app
        .signal(
            &second,
            FINANCE_APPROVAL.with(FinanceApproval {
                approver: "finance-b".to_owned(),
            }),
        )
        .await;
    match full {
        SignalOutcome::NotSignaled(reason) => {
            // guarantee: R15p
            assert!(
                matches!(reason, SignalReason::SignalBufferFull(_)),
                "{reason:?}"
            )
        }
        other => panic!("full finance buffer: {other:?}"),
    }

    // 3. Open the first run; it ends. The second run is cancelled (its submit never ran).
    ledger::open_gate(&url, &program::gate_name("submit", FIRST_EXPENSE))
        .await
        .expect("the submit FIRST_EXPENSE gate opens");
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    let expected = Payment {
        expense_id: FIRST_EXPENSE.to_owned(),
        approver: "manager-a".to_owned(),
    };
    match end {
        // guarantee: E06p
        Ok(actual) => assert_eq!(actual, expected, "expense_approval end"),
        Err(failure) => panic!("expense_approval end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let cancelled = app
        .cancel(&second, RunningSteps::StopRunningSteps, "buffer test done")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "cancel second: {cancelled:?}"
    );
    let second_end = wait_for_end(&app, &second, STEP_BOUND).await;
    assert!(
        matches!(second_end, Err(WaitError::NotCompleted(_))),
        "{second_end:?}"
    );
    ledger::open_gate(&url, &program::gate_name("submit", EB))
        .await
        .expect("the submit EB gate opens");

    // Nodes: finance timed out, book skipped, the sleep node waited its length, audit ran after both ends.
    let finance_facts = node_facts(&app, &run, "finance").await;
    match finance_facts {
        StepFacts::Ended(ended) => assert_eq!(ended.end, RunEndKind::Failed),
        other => panic!("finance facts: {other}"),
    }
    match node_facts(&app, &run, "book").await {
        StepFacts::Skipped(_) => {}
        other => panic!("book facts: {other}"),
    }
    let sleep_number = node_facts(&app, &run, "cool_off").await.number();
    let events = invariants::history(&app, &run).await;
    let records: Vec<(chrono::DateTime<chrono::Utc>, StepStateCode)> = events
        .iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::StepRecorded { step, state, .. } if step == sleep_number => {
                Some((row.at, state))
            }
            _ => None,
        })
        .collect();
    let began = records
        .iter()
        .map(|(at, _)| *at)
        .min()
        .expect("a sleep step record");
    let ended = records
        .iter()
        .filter(|(_, state)| *state == StepStateCode::Succeeded)
        .map(|(at, _)| *at)
        .max()
        .expect("the sleep step succeeded");
    assert!(
        ended.signed_duration_since(began)
            >= chrono::Duration::from_std(COOL_OFF).expect("the cool off duration"),
        "the sleep node ended after {}",
        ended.signed_duration_since(began)
    );

    // signals_once: the accepted signals of the first run, the consumed one, the one of the other key left over.
    let accepted: Vec<SignalDelivery> = events
        .iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::SignalAccepted { delivery, .. } => Some(delivery),
            _ => None,
        })
        .collect();
    assert_eq!(
        accepted,
        vec![SignalDelivery::Buffered, SignalDelivery::Buffered]
    );
    let consumed = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
        .count();
    assert_eq!(consumed, 1);
    let left = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalNotConsumedAtEnd { .. }))
        .count();
    assert_eq!(left, 1);

    // outcome_everywhere, effects_once, bodies_bounded, no_stuck_run.
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    assert_eq!(
        invariants::read_text(&fresh, &run).await,
        invariants::read_text(&app, &run).await,
        "a fresh app read another outcome"
    );
    fresh.close().await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("submit", &[FIRST_EXPENSE]),
            ("pay", &[FIRST_EXPENSE]),
            ("audit", &[FIRST_EXPENSE]),
        ]),
    )
    .await;
    let starts = [
        (body_key("submit", FIRST_EXPENSE), 1),
        (body_key("submit", EB), 1),
        (body_key("pay", FIRST_EXPENSE), 1),
        (body_key("audit", FIRST_EXPENSE), 1),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => sig_03_signal_wait_nodes_take_buffered_signals_by_match_key_and_time_out_isolated,
        SharedAsync => sig_03_signal_wait_nodes_take_buffered_signals_by_match_key_and_time_out_shared_async,
    ]
);
